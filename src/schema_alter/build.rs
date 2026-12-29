use super::*;

// ---------------------------------------------------------------------------
// Filesystem helpers
// ---------------------------------------------------------------------------

/// Partition roots of `table` across every tier holding a date,
/// ascending by date (the single tier-aware partition iterator used by
/// build/publish/recovery — N1).
pub(super) fn scan_partitions(root: &Path, table: &str) -> Vec<(Date, PathBuf)> {
    crate::tiering::live_table_partition_dirs_on_disk(root, table)
}

/// Row count of a storage dir: min over the schema files present
/// (a missing file contributes nothing here — builds treat it as
/// implicit repair; a fully absent partition reads 0). Widths come
/// from the definitions via `require_fixed_width`, so a
/// variable-tier numeric column fails cleanly with `Unsupported`
/// instead of dividing by a width of 0; fixed-tier numeric widths
/// still derive a row count for byte-preserving (hardlink) paths,
/// while materialising paths reject numeric via
/// [`require_materialisable_width`].
pub(super) fn rows_in_storage(dir: &Path, schema: &[ColumnDef]) -> Result<usize> {
    // R1: a compressed generation reports its manifest rows (its
    // encoded columns have no raw file to measure).
    if let Ok(Some(plan)) = crate::partition::CompressionPlan::load(dir, schema) {
        return Ok(plan.rows_usize());
    }
    let mut min = usize::MAX;
    for def in schema {
        // Missing or empty files need no width: an absent column
        // (e.g. a freshly ADDed NUMERIC column) contributes nothing,
        // and an empty file reads as 0 rows even for a variable-tier
        // numeric column, so a never-populated partition can be
        // ALTERed without requiring fixed-width storage for it.
        if let Ok(meta) = fs::metadata(dir.join(crate::types::column_file_name(&def.name))) {
            if meta.len() == 0 {
                min = 0;
                continue;
            }
            if def.is_var_blob_storage() {
                // Offsets hold `rows + 1` u64 entries, not `rows ×
                // width`. Dividing by a fixed width here made ALTER of
                // an unrelated column fail on any table with a
                // variable numeric column.
                if !meta.len().is_multiple_of(8) {
                    return Err(crate::Error::CorruptColumnFile(format!(
                        "{}: numeric-var offsets length {} is not a multiple of 8",
                        dir.join(crate::types::column_file_name(&def.name))
                            .display(),
                        meta.len()
                    )));
                }
                min = min.min((meta.len() / 8).saturating_sub(1) as usize);
            } else {
                let width = def.require_fixed_width()? as u64;
                min = min.min((meta.len() / width) as usize);
            }
        }
    }
    Ok(if min == usize::MAX { 0 } else { min })
}

/// Name of the generation `CURRENT` points at (`""` for a legacy
/// root-resident partition).
fn current_gen_name(part_root: &Path) -> String {
    match fs::read_to_string(part_root.join(crate::partition::CURRENT_FILE)) {
        Ok(text) => {
            let name = text.trim();
            if crate::partition::is_generation_name(name) {
                name.to_string()
            } else {
                String::new()
            }
        }
        Err(_) => String::new(),
    }
}

/// Hardlink (falling back to a copy where hardlinks are refused,
/// e.g. some Windows configurations) `src` → `dst`.
fn link_or_copy(src: &Path, dst: &Path) -> Result<()> {
    match fs::hard_link(src, dst) {
        Ok(()) => Ok(()),
        Err(_) => {
            fs::copy(src, dst)?;
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// `.attrs` recomputation (design §4.3.1)
// ---------------------------------------------------------------------------

/// Final sorted/grouped flag maps (keyed by final column name) and
/// the `.attrs` cluster line for one partition being published
/// from `basis_schema` to `final_schema`. Lines are carried by
/// column id; SET/DROP ops override; the cluster line survives
/// only when the cluster column id is unchanged AND its values
/// are untouched (Link) — otherwise the body stays physically
/// clustered but unindexed until resealed, and the new `.cluster`
/// config line appears at the next seal (§4.3.1).
fn compute_attrs(
    part_root: &Path,
    basis_schema: &[ColumnDef],
    final_schema: &[ColumnDef],
    ops: &[AlterOp],
    actions: &[ColAction],
    final_cluster_by: Option<&str>,
) -> (
    BTreeMap<String, bool>,
    BTreeMap<String, bool>,
    Option<String>,
) {
    let id_of = |schema: &[ColumnDef], name: &str| -> Option<u32> {
        schema
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
            .map(|c| c.id)
    };
    let basis_sorted: HashMap<u32, bool> = attributes::read_attrs(part_root)
        .unwrap_or_default()
        .iter()
        .filter_map(|(name, v)| id_of(basis_schema, name).map(|id| (id, *v)))
        .collect();
    let basis_grouped: HashMap<u32, bool> = attributes::read_grouped(part_root)
        .unwrap_or_default()
        .iter()
        .filter_map(|(name, v)| id_of(basis_schema, name).map(|id| (id, *v)))
        .collect();
    let set_s = set_sorted_ids(ops);
    let clear_s = clear_sorted_ids(ops);
    let set_g = set_grouped_ids(ops);
    let clear_g = clear_grouped_ids(ops);

    let mut sorted = BTreeMap::new();
    let mut grouped = BTreeMap::new();
    for f in final_schema {
        if clear_s.contains(&f.id) {
            sorted.insert(f.name.clone(), false);
        } else if set_s.contains(&f.id) {
            sorted.insert(f.name.clone(), true);
        } else if let Some(v) = basis_sorted.get(&f.id) {
            sorted.insert(f.name.clone(), *v);
        }
        if clear_g.contains(&f.id) {
            grouped.insert(f.name.clone(), false);
        } else if set_g.contains(&f.id) {
            grouped.insert(f.name.clone(), true);
        } else if let Some(v) = basis_grouped.get(&f.id) {
            grouped.insert(f.name.clone(), *v);
        }
    }

    let basis_cluster_name = attributes::read_cluster(part_root);
    let basis_cluster_id = basis_cluster_name
        .as_deref()
        .and_then(|n| id_of(basis_schema, n));
    let final_cluster_id = final_cluster_by.and_then(|n| id_of(final_schema, n));
    let cluster_line = match (basis_cluster_id, final_cluster_id, final_cluster_by) {
        (Some(b), Some(f), Some(name)) if b == f => {
            let untouched = final_schema
                .iter()
                .position(|c| c.id == f)
                .is_some_and(|idx| matches!(actions.get(idx), Some(ColAction::Link { .. })));
            if untouched {
                Some(name.to_string())
            } else {
                None
            }
        }
        _ => None,
    };
    (sorted, grouped, cluster_line)
}

fn write_attrs_for(
    part_root: &Path,
    basis_schema: &[ColumnDef],
    final_schema: &[ColumnDef],
    ops: &[AlterOp],
    actions: &[ColAction],
    final_cluster_by: Option<&str>,
) -> Result<()> {
    let (sorted, grouped, cluster) = compute_attrs(
        part_root,
        basis_schema,
        final_schema,
        ops,
        actions,
        final_cluster_by,
    );
    attributes::write_attrs_atomic_full(part_root, &sorted, &grouped, cluster.as_deref())
}

// ---------------------------------------------------------------------------
// Disk build (unlocked) + publish (locked)
// ---------------------------------------------------------------------------

/// A built (but unpublished) tmp generation for one partition.
pub(super) struct BuiltPartition {
    rows0: usize,
    /// Live generation the build snapshot was taken against
    /// (recorded for diagnostics; reuse validity is decided
    /// inside `build_partition` against the marker).
    #[allow(dead_code)]
    live_gen: String,
    linked: Vec<bool>,
    /// True when the build's end-of-build syncs of the linked
    /// column files + sidecars completed (fresh builds set it
    /// directly; reuse reads the marker's `linked_synced=1` line,
    /// appended only after those syncs returned). Publish may
    /// skip its re-sync of those files when no rows were appended
    /// since the build snapshot (#402): the bytes are already
    /// durable, and re-syncing them under the commit guard is
    /// pure latency under disk saturation.
    linked_synced: bool,
    pub(super) tmp: PathBuf,
}

/// Parse a `.alter-built` marker (`rows0=`/`gen=`/`linked=` lines,
/// plus the optional `linked_synced=1` completion line).
fn parse_built_marker(text: &str) -> Option<(usize, String, Vec<bool>, bool)> {
    let (mut rows0, mut gen, mut linked, mut linked_synced) = (None, None, None, false);
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("rows0=") {
            rows0 = v.trim().parse().ok();
        } else if let Some(v) = line.strip_prefix("gen=") {
            gen = Some(v.trim().to_string());
        } else if let Some(v) = line.strip_prefix("linked=") {
            linked = Some(
                v.trim()
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .map(|s| s.trim() == "1")
                    .collect(),
            );
        } else if line.trim() == "linked_synced=1" {
            linked_synced = true;
        }
    }
    Some((rows0?, gen?, linked?, linked_synced))
}

/// Fsync one file and, under test/fault-inject sync recording,
/// note it (the publish-path sync count is the #402 regression
/// signal: under disk saturation every sync under the commit
/// guard costs a journal commit).
fn sync_recorded(path: &Path) -> Result<()> {
    OpenOptions::new().write(true).open(path)?.sync_all()?;
    crate::table::record_synced_file(path);
    Ok(())
}

/// Append the converted/copied/filled bytes for rows
/// `[start, start+count)` of one final column to `out`.
/// `live_dir` is the CURRENT live generation; the basis (old)
/// schema names the source files there.
fn append_converted_range(
    ctx: &AlterCtx,
    out: &mut File,
    action: &ColAction,
    final_def: &ColumnDef,
    old_schema: &[ColumnDef],
    live_dir: &Path,
    start: usize,
    count: usize,
    using_plans: &HashMap<u32, crate::sql::expr::Expr>,
    fill_plans: &HashMap<u32, crate::sql::expr::Expr>,
) -> Result<()> {
    // Zero-row vacuous materialisation: with no rows to convert,
    // no value bytes are produced — in particular a fixed-tier
    // NUMERIC target (whose materialisation is otherwise
    // unsupported) needs no NULL-sentinel bytes for an empty range.
    if count == 0 {
        return Ok(());
    }
    match action {
        ColAction::Fill { default } => {
            let row = default_row_bytes(final_def, default, &ctx.interner)?;
            write_repeated(out, &row, count)
        }
        ColAction::FillEval => {
            let expr = fill_plans.get(&final_def.id).ok_or_else(|| {
                Error::TypeError(format!(
                    "missing fill expression for column {:?}",
                    final_def.name
                ))
            })?;
            // statement-constant fill — evaluate once under
            // this statement's zone/now and repeat the row bytes,
            // exactly the per-row path's value for every row.
            if !final_def.is_variable_numeric() && fill_expr_statement_constant(expr) {
                let now_ns = crate::sql::exec::wall_now_ns();
                let chunk = ChunkView {
                    base_row: 0,
                    deleted: None,
                    slices: Vec::new(),
                    len: 1,
                    dict: &ctx.dict,
                    now_ns,
                };
                let vec = eval_expr(expr, &chunk)?;
                let v = vec.get_value(0, &ctx.dict);
                let raw = RawScalar::from_value_typed(&v, expr.ty());
                let mut col = empty_column_for_def(final_def);
                push_typed(&mut col, final_def, &raw)?;
                let row = column_data_to_bytes(&col, &ctx.interner)?;
                return write_repeated(out, &row, count);
            }
            let now_ns = crate::sql::exec::wall_now_ns();
            let src_ty = expr.ty();
            let mut pos = start;
            let end = start + count;
            while pos < end {
                let n = CHUNK_ROWS.min(end - pos);
                let mut chunks: Vec<TypedChunk> = Vec::with_capacity(old_schema.len());
                for c in old_schema {
                    chunks.push(read_typed_range(
                        &live_dir.join(crate::types::column_file_name(&c.name)),
                        c,
                        pos,
                        n,
                    )?);
                }
                let slices: Vec<Option<ChunkCol<'_>>> = chunks
                    .iter()
                    .map(|tc| Some(ChunkCol::Storage(tc.as_slice())))
                    .collect();
                let chunk = ChunkView {
                    base_row: 0,
                    deleted: None,
                    slices,
                    len: n,
                    dict: &ctx.dict,
                    now_ns,
                };
                let vec = eval_expr(expr, &chunk)?;
                let mut col = empty_column_for_def(final_def);
                for i in 0..n {
                    let v = vec.get_value(i, &ctx.dict);
                    let raw = RawScalar::from_value_typed(&v, src_ty);
                    push_typed(&mut col, final_def, &raw)?;
                }

                let bytes = column_data_to_bytes(&col, &ctx.interner)?;
                out.write_all(&bytes)?;
                pos += n;
            }
            Ok(())
        }
        ColAction::Link { .. } => {
            // Only reached for a delta whose hardlink fell back to a
            // NULL fill at build time (missing source file): the
            // delta rows are NULLs of the final type.
            write_repeated(out, &null_bytes(final_def)?, count)
        }
        ColAction::Copy { src_old_idx } => {
            let src_def = &old_schema[*src_old_idx];
            // Raw byte copy is only sound when source and COPY
            // destination share type and typmod (the planner
            // guarantees this; hand-built WAL schemas might not).
            // The width comes from `require_fixed_width`, so a
            // variable-tier source fails cleanly instead of
            // dividing by a width of 0 below.
            if src_def.ty != final_def.ty || src_def.typmod != final_def.typmod {
                return Err(type_err(format!(
                    "implicit conversion from {} to {} requires USING",
                    src_def.ty.as_str(),
                    final_def.ty.as_str()
                )));
            }
            let width = src_def.require_fixed_width()?;
            let path = live_dir.join(crate::types::column_file_name(&src_def.name));
            if !path.exists() {
                return write_repeated(out, &null_bytes(final_def)?, count);
            }
            let mut f = File::open(&path)?;
            f.seek(SeekFrom::Start((start * width) as u64))?;
            let mut buf = vec![0u8; count * width];
            let mut got = 0usize;
            while got < buf.len() {
                match f.read(&mut buf[got..]) {
                    Ok(0) => break,
                    Ok(n) => got += n,
                    Err(e) => return Err(Error::Io(e)),
                }
            }
            out.write_all(&buf[..got])?;
            let missing = (count * width).saturating_sub(got) / width;
            if missing > 0 {
                write_repeated(out, &null_bytes(final_def)?, missing)?;
            }
            Ok(())
        }
        ColAction::Convert { old_idx, using_sql } => {
            let old_def = &old_schema[*old_idx];
            let src_path = live_dir.join(crate::types::column_file_name(&old_def.name));
            if let Some(expr) = using_sql
                .as_ref()
                .and_then(|_| using_plans.get(&final_def.id))
            {
                // USING: evaluate chunk-wise over the old generation.
                let src_ty = expr.ty();
                let mut pos = start;
                let end = start + count;
                while pos < end {
                    let n = CHUNK_ROWS.min(end - pos);
                    // Missing files still pad with NULL sentinels
                    // inside `read_typed_range`; conversion errors
                    // propagate instead of being masked as a fill.
                    let mut chunks: Vec<TypedChunk> = Vec::with_capacity(old_schema.len());
                    for c in old_schema {
                        chunks.push(read_typed_range(
                            &live_dir.join(crate::types::column_file_name(&c.name)),
                            c,
                            pos,
                            n,
                        )?);
                    }
                    let slices: Vec<Option<ChunkCol<'_>>> = chunks
                        .iter()
                        .map(|tc| Some(ChunkCol::Storage(tc.as_slice())))
                        .collect();
                    let chunk = ChunkView {
                        // Rewrites see every physical row: positions must not move, and
                        // tombstones are carried by the DELETE pointer, not applied here.
                        base_row: 0,
                        deleted: None,
                        slices,
                        len: n,
                        dict: &ctx.dict,
                        now_ns: 0,
                    };
                    let vec = eval_expr(expr, &chunk)?;
                    let mut col = empty_column_for_def(final_def);
                    for i in 0..n {
                        let v = vec.get_value(i, &ctx.dict);
                        let raw = RawScalar::from_value_typed(&v, src_ty);
                        push_typed(&mut col, final_def, &raw)?;
                    }
                    let bytes = column_data_to_bytes(&col, &ctx.interner)?;
                    out.write_all(&bytes)?;
                    pos += n;
                }
                Ok(())
            } else {
                // Implicit matrix conversion. The destination
                // width is required up front so a variable-tier
                // target fails cleanly even for an empty range.
                let out_width = require_materialisable_width(final_def)?;
                if !src_path.exists() {
                    return write_repeated(out, &null_bytes(final_def)?, count);
                }
                let mut pos = start;
                let end = start + count;
                while pos < end {
                    let n = CHUNK_ROWS.min(end - pos);
                    let tc = read_typed_range(&src_path, old_def, pos, n)?;
                    debug_assert_eq!(tc.len(), n);
                    let mut bytes = Vec::with_capacity(n * out_width);
                    for i in 0..n {
                        let s = scalar_at(&tc, i);
                        emit_scalar(final_def, &s, &mut bytes)?;
                    }
                    out.write_all(&bytes)?;
                    pos += n;
                }
                Ok(())
            }
        }
    }
}

/// Materialise a variable-tier numeric target's values for rows
/// `[start, start+count)` (task N7). Shared by the initial generation
/// build and the post-snapshot delta copy so both apply exactly the
/// §8.4 cast matrix (including USING and PG typmod rounding) rather
/// than silently NULL-filling rewritten rows.
fn variable_values_for_range(
    ctx: &AlterCtx,
    action: &ColAction,
    final_def: &ColumnDef,
    old_schema: &[ColumnDef],
    live_dir: &Path,
    start: usize,
    count: usize,
    using_plans: &HashMap<u32, crate::sql::expr::Expr>,
    fill_plans: &HashMap<u32, crate::sql::expr::Expr>,
) -> Result<Vec<Option<Decimal>>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(count);
    match action {
        ColAction::FillEval => {
            let expr = fill_plans.get(&final_def.id).ok_or_else(|| {
                Error::TypeError(format!(
                    "missing fill expression for column {:?}",
                    final_def.name
                ))
            })?;
            // statement-constant fill — evaluate once and
            // repeat the value (see `append_converted_range`).
            if fill_expr_statement_constant(expr) {
                let now_ns = crate::sql::exec::wall_now_ns();
                let chunk = ChunkView {
                    base_row: 0,
                    deleted: None,
                    slices: Vec::new(),
                    len: 1,
                    dict: &ctx.dict,
                    now_ns,
                };
                let vec = eval_expr(expr, &chunk)?;
                let v = vec.get_value(0, &ctx.dict);
                let raw = RawScalar::from_value_typed(&v, expr.ty());
                let mut col = ColumnData::NumericVar(Vec::new());
                push_typed(&mut col, final_def, &raw)?;
                let ColumnData::NumericVar(values) = col else {
                    unreachable!("variable target builds a NumericVar column")
                };
                let value = values.into_iter().next().unwrap_or(None);
                out.extend(std::iter::repeat_n(value, count));
            } else {
                let now_ns = crate::sql::exec::wall_now_ns();
                let src_ty = expr.ty();
                let mut pos = start;
                let end = start + count;
                while pos < end {
                    let n = CHUNK_ROWS.min(end - pos);
                    let mut chunks: Vec<TypedChunk> = Vec::with_capacity(old_schema.len());
                    for c in old_schema {
                        chunks.push(read_typed_range(
                            &live_dir.join(crate::types::column_file_name(&c.name)),
                            c,
                            pos,
                            n,
                        )?);
                    }
                    let slices: Vec<Option<ChunkCol<'_>>> = chunks
                        .iter()
                        .map(|tc| Some(ChunkCol::Storage(tc.as_slice())))
                        .collect();
                    let chunk = ChunkView {
                        base_row: 0,
                        deleted: None,
                        slices,
                        len: n,
                        dict: &ctx.dict,
                        now_ns,
                    };
                    let vec = eval_expr(expr, &chunk)?;
                    let mut col = ColumnData::NumericVar(Vec::new());
                    for i in 0..n {
                        let v = vec.get_value(i, &ctx.dict);
                        let raw = RawScalar::from_value_typed(&v, src_ty);
                        push_typed(&mut col, final_def, &raw)?;
                    }
                    let ColumnData::NumericVar(values) = col else {
                        unreachable!("variable target builds a NumericVar column")
                    };
                    out.extend(values);
                    pos += n;
                }
            }
        }
        ColAction::Fill { default } => {
            let value = match default {
                None => None,
                Some(ColumnDefault::Numeric(d)) => {
                    Some(decimal_for_var_target(final_def, d.clone())?)
                }
                Some(other) => {
                    return Err(type_err(format!(
                        "default for column {:?} has type {}, expected NUMERIC",
                        final_def.name,
                        other.ty().as_str()
                    )))
                }
            };
            out.extend(std::iter::repeat_n(value, count));
        }
        ColAction::Link { old_idx }
        | ColAction::Copy {
            src_old_idx: old_idx,
        } => {
            let src_def = &old_schema[*old_idx];
            if src_def.ty != ColumnType::Numeric || src_def.typmod != final_def.typmod {
                return Err(type_err(format!(
                    "implicit conversion from {} to {} requires USING",
                    src_def.ty.as_str(),
                    final_def.ty.as_str()
                )));
            }
            let tc = read_typed_range(
                &live_dir.join(crate::types::column_file_name(&src_def.name)),
                src_def,
                start,
                count,
            )?;
            for i in 0..count {
                let d = scalar_to_decimal_opt(&scalar_at(&tc, i))?;
                out.push(
                    d.map(|d| decimal_for_var_target(final_def, d))
                        .transpose()?,
                );
            }
        }
        ColAction::Convert { old_idx, using_sql } => {
            if let Some(expr) = using_sql
                .as_ref()
                .and_then(|_| using_plans.get(&final_def.id))
            {
                let src_ty = expr.ty();
                let mut pos = start;
                let end = start + count;
                while pos < end {
                    let n = CHUNK_ROWS.min(end - pos);
                    let mut chunks: Vec<TypedChunk> = Vec::with_capacity(old_schema.len());
                    for c in old_schema {
                        chunks.push(read_typed_range(
                            &live_dir.join(crate::types::column_file_name(&c.name)),
                            c,
                            pos,
                            n,
                        )?);
                    }
                    let slices: Vec<Option<ChunkCol<'_>>> = chunks
                        .iter()
                        .map(|tc| Some(ChunkCol::Storage(tc.as_slice())))
                        .collect();
                    let chunk = ChunkView {
                        // Rewrites see every physical row: tombstones are
                        // carried by the DELETE pointer, not applied here.
                        base_row: 0,
                        deleted: None,
                        slices,
                        len: n,
                        dict: &ctx.dict,
                        now_ns: 0,
                    };
                    let vec = eval_expr(expr, &chunk)?;
                    let mut col = ColumnData::NumericVar(Vec::new());
                    for i in 0..n {
                        let v = vec.get_value(i, &ctx.dict);
                        let raw = RawScalar::from_value_typed(&v, src_ty);
                        push_typed(&mut col, final_def, &raw)?;
                    }
                    let ColumnData::NumericVar(values) = col else {
                        unreachable!("variable target builds a NumericVar column")
                    };
                    out.extend(values);
                    pos += n;
                }
            } else {
                let old_def = &old_schema[*old_idx];
                let path = live_dir.join(crate::types::column_file_name(&old_def.name));
                let mut pos = start;
                let end = start + count;
                while pos < end {
                    let n = CHUNK_ROWS.min(end - pos);
                    let tc = read_typed_range(&path, old_def, pos, n)?;
                    for i in 0..n {
                        let d = scalar_to_decimal_opt(&scalar_at(&tc, i))?;
                        out.push(
                            d.map(|d| decimal_for_var_target(final_def, d))
                                .transpose()?,
                        );
                    }
                    pos += n;
                }
            }
        }
    }
    Ok(out)
}

/// Build (or reuse) the `.alter-tmp-<txid>` generation for one
/// partition at snapshot rows `R0` = rows present in the live
/// generation right now. Reuse requires a `.alter-built` marker
/// whose live generation still matches `CURRENT` and whose final
/// schema text matches — anything else discards and rebuilds.
/// Runs WITHOUT `commit_lock`: live appends only grow the files
/// being prefix-read (fixed-width rows), and hardlinked columns
/// track those appends by construction.
pub(super) fn build_partition(
    ctx: &AlterCtx,
    spec: &AlterSpec,
    table_id: u64,
    basis_schema: &[ColumnDef],
    final_schema: &[ColumnDef],
    actions: &[ColAction],
    using_plans: &HashMap<u32, crate::sql::expr::Expr>,
    fill_plans: &HashMap<u32, crate::sql::expr::Expr>,
    part_root: &Path,
    date: Date,
    handle: Option<&TableHandle>,
) -> Result<BuiltPartition> {
    if let Some(h) = handle {
        // Flush buffered writers so the snapshot row count and the
        // prefix bytes are the durable ones. Brief writers-lock
        // hold only; INSERTs are not blocked behind the build.
        h.flush_disk_date(date)?;
    }
    // Compressed source: materialise a decoded raw mirror and build
    // from it (Link actions hardlink raw files; an encoded column
    // has none, and a missing source would fill NULLs — data loss).
    // The ALTER output generation is raw; re-compression is a later
    // sweep. `live_gen`/`live_rows` still describe the real live
    // generation (rows via the manifest, R1).
    let live_dir_real = resolve_storage_dir(part_root);
    let decoded_mirror: Option<PathBuf> =
        if crate::compression::generation_is_compressed(&live_dir_real) {
            let mirror = part_root.join(format!(".alter-decoded-{}", spec.txid));
            crate::compression::materialize_decoded_generation(
                &live_dir_real,
                part_root,
                basis_schema,
                &mirror,
            )?;
            Some(mirror)
        } else {
            None
        };
    let live_dir = decoded_mirror
        .clone()
        .unwrap_or_else(|| live_dir_real.clone());
    let live_gen = current_gen_name(part_root);
    let live_rows = rows_in_storage(&live_dir, basis_schema)?;
    let tmp = alter_tmp_dir(part_root, spec.txid);
    let final_text = format_schema_with_header(final_schema, table_id, spec.final_version());

    if tmp.is_dir() {
        let reusable = (|| -> Option<BuiltPartition> {
            let marker = fs::read_to_string(tmp.join(".alter-built")).ok()?;
            let schema_ok = fs::read_to_string(tmp.join(".alter-schema")).ok()? == final_text;
            let (rows0, gen, linked, linked_synced) = parse_built_marker(&marker)?;
            if schema_ok
                && gen == live_gen
                && rows0 <= live_rows
                && linked.len() == final_schema.len()
            {
                Some(BuiltPartition {
                    rows0,
                    live_gen: gen,
                    linked,
                    linked_synced,
                    tmp: tmp.clone(),
                })
            } else {
                None
            }
        })();
        if let Some(built) = reusable {
            if let Some(mirror) = &decoded_mirror {
                let _ = fs::remove_dir_all(mirror);
            }
            // Restore the staged symbols this tmp was baked with, so
            // publish flushes exactly the provisional ids in its files.
            if let Some((base, symbols)) = read_alter_symbols_marker(&tmp.join(ALTER_SYMBOLS_FILE))?
            {
                ctx.interner.restore_staged(base, &symbols)?;
            }
            fault_checkpoint(ALTER_FAULT_MID_BUILD)?;
            return Ok(built);
        }
        let _ = fs::remove_dir_all(&tmp);
    }
    fs::create_dir_all(&tmp)?;
    let rows0 = live_rows;
    let mut linked = vec![false; final_schema.len()];
    for (i, (fdef, action)) in final_schema.iter().zip(actions).enumerate() {
        let dst = tmp.join(crate::types::column_file_name(&fdef.name));
        if fdef.is_var_blob_storage() {
            // A variable column is a file pair. A `Link` hardlinks both
            // files (and stays delta-shared via the inode); every other
            // action materialises the §8.4 cast result into a fresh
            // (offsets, blob) pair (task N7). Text-var columns
            // (issue #226) support Link and constant Fill here;
            // rewrites INTO text storage are gated Unsupported.
            if fdef.is_text_var_column() {
                match action {
                    ColAction::Link { old_idx } => {
                        let src = live_dir
                            .join(crate::types::column_file_name(&basis_schema[*old_idx].name));
                        if src.exists() {
                            link_or_copy(&src, &dst)?;
                            let src_blob = crate::types::var_blob_path(&src);
                            let dst_blob = crate::types::var_blob_path(&dst);
                            if src_blob.exists() {
                                link_or_copy(&src_blob, &dst_blob)?;
                            }
                            linked[i] = true;
                        } else {
                            write_empty_var_pair(&dst, rows0)?;
                        }
                    }
                    ColAction::Fill { default } => {
                        let value: Option<String> = match default {
                            None => None,
                            Some(ColumnDefault::Symbol(s)) => Some(s.clone()),
                            Some(other) => {
                                return Err(type_err(format!(
                                    "default for column {:?} has type {}, expected TEXT",
                                    fdef.name,
                                    other.ty().as_str()
                                )));
                            }
                        };
                        write_filled_text_var_pair(&dst, rows0, value.as_deref())?;
                    }
                    _ => {
                        return Err(Error::Unsupported(format!(
                            "ALTER rewrite into TEXT/VARCHAR storage for column {:?} \
                             is not supported yet (only unchanged columns and \
                             constant-default ADD COLUMN are)",
                            fdef.name
                        )));
                    }
                }
                continue;
            }
            match action {
                ColAction::Link { old_idx } => {
                    let src =
                        live_dir.join(crate::types::column_file_name(&basis_schema[*old_idx].name));
                    if src.exists() {
                        link_or_copy(&src, &dst)?;
                        let src_blob = crate::types::var_blob_path(&src);
                        let dst_blob = crate::types::var_blob_path(&dst);
                        if src_blob.exists() {
                            link_or_copy(&src_blob, &dst_blob)?;
                        }
                        linked[i] = true;
                    } else {
                        write_empty_var_pair(&dst, rows0)?;
                    }
                }
                _ => {
                    let values = variable_values_for_range(
                        ctx,
                        action,
                        fdef,
                        basis_schema,
                        &live_dir,
                        0,
                        rows0,
                        using_plans,
                        fill_plans,
                    )?;
                    write_var_pair(&dst, &values)?;
                }
            }
            continue;
        }
        match action {
            ColAction::Link { old_idx } => {
                let src =
                    live_dir.join(crate::types::column_file_name(&basis_schema[*old_idx].name));
                if src.exists() {
                    link_or_copy(&src, &dst)?;
                    linked[i] = true;
                } else {
                    let mut f = File::create(&dst)?;
                    // Zero rows: no NULL bytes to write (and none
                    // exist for NUMERIC); the empty file is the
                    // correct materialisation.
                    if rows0 > 0 {
                        write_repeated(&mut f, &null_bytes(fdef)?, rows0)?;
                    }
                    f.sync_all()?;
                }
            }
            _ => {
                let mut f = File::create(&dst)?;
                append_converted_range(
                    ctx,
                    &mut f,
                    action,
                    fdef,
                    basis_schema,
                    &live_dir,
                    0,
                    rows0,
                    using_plans,
                    fill_plans,
                )?;
                f.sync_all()?;
            }
        }
    }
    // `.gidx` hardlinks for value-identical columns whose grouped
    // flag survives (final grouped state read back through the
    // ops: SET GROUPED rebuilds below, CLEAR omits).
    let clear_g = clear_grouped_ids(&spec.ops);
    let basis_grouped_ids: HashSet<u32> = attributes::read_grouped(part_root)
        .unwrap_or_default()
        .iter()
        .filter_map(|(name, v)| {
            if *v {
                basis_schema
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .map(|c| c.id)
            } else {
                None
            }
        })
        .collect();
    for (fdef, action) in final_schema.iter().zip(actions) {
        let ColAction::Link { old_idx } = action else {
            continue;
        };
        if !basis_grouped_ids.contains(&fdef.id) || clear_g.contains(&fdef.id) {
            continue;
        }
        let old_gidx = GroupIndex::file_path(&live_dir, &basis_schema[*old_idx].name);
        if old_gidx.exists() {
            let _ = link_or_copy(&old_gidx, &GroupIndex::file_path(&tmp, &fdef.name));
        }
    }
    // SET GROUPED: build + persist the grouped index for the
    // snapshot rows (delta rows rebuild it again at publish).
    for id in set_grouped_ids(&spec.ops) {
        if let Some(idx) = final_schema.iter().position(|c| c.id == id) {
            let fdef = &final_schema[idx];
            if fdef.ty == ColumnType::Symbol {
                let symbols = read_symbol_values(
                    &tmp.join(crate::types::column_file_name(&fdef.name)),
                    rows0,
                )?;
                GroupIndex::build(&symbols)?.save(&tmp, &fdef.name)?;
            }
        }
    }
    // `.parted` hardlink iff the cluster column id is unchanged
    // and its values are untouched (Link) — §4.3.1.
    {
        let basis_cluster = attributes::read_cluster(part_root);
        let final_cluster = spec.final_cluster_by.as_deref();
        let basis_id = basis_cluster.as_deref().and_then(|n| {
            basis_schema
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(n))
                .map(|c| c.id)
        });
        let final_id = final_cluster.and_then(|n| {
            final_schema
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(n))
                .map(|c| c.id)
        });
        if let (Some(b), Some(f), Some(fname), Some(bname)) =
            (basis_id, final_id, final_cluster, basis_cluster.as_deref())
        {
            if b == f {
                let untouched = final_schema
                    .iter()
                    .position(|c| c.id == f)
                    .is_some_and(|idx| matches!(actions.get(idx), Some(ColAction::Link { .. })));
                if untouched {
                    let src =
                        live_dir.join(format!("{}.parted", crate::types::column_file_name(bname)));
                    if src.exists() {
                        let _ = link_or_copy(
                            &src,
                            &tmp.join(format!("{}.parted", crate::types::column_file_name(fname))),
                        );
                    }
                }
            }
        }
    }
    // Reuse markers + fsyncs (files already synced above; the
    // marker write itself + tmp dir entry must be durable before
    // any WAL/journal marker may reference this build).
    {
        let mut f = File::create(tmp.join(".alter-schema"))?;
        f.write_all(final_text.as_bytes())?;
        f.sync_all()?;
        let linked_str = linked
            .iter()
            .map(|l| if *l { "1" } else { "0" })
            .collect::<Vec<_>>()
            .join(",");
        let mut m = File::create(tmp.join(".alter-built"))?;
        m.write_all(format!("rows0={rows0}\ngen={live_gen}\nlinked={linked_str}\n").as_bytes())?;
        m.sync_all()?;
        // Staged symbols baked into this tmp (replicated builds):
        // persisted beside the reuse markers so tmp reuse and
        // crash replay flush the same provisional ids.
        write_alter_symbols_marker(&tmp, &ctx.interner)?;
    }
    // Durability (fix 3), paid HERE while unlocked: fsync every
    // hardlinked column file (shared inode — its contents may
    // exist only as page-cache appends) and every `.gidx` /
    // `.parted` sidecar created in the tmp generation.
    // Materialised columns were fsynced right after their final
    // write above. Publish re-syncs the linked files + sidecars
    // to flush the small append tail since this sync, keeping
    // the bulk writeback out of the commit-lock window (fix 4).
    for (i, fdef) in final_schema.iter().enumerate() {
        if linked[i] {
            let path = tmp.join(crate::types::column_file_name(&fdef.name));
            if path.exists() {
                sync_recorded(&path)?;
            }
        }
    }
    if let Ok(rd) = fs::read_dir(&tmp) {
        for entry in rd.flatten() {
            let path = entry.path();
            let is_sidecar = path
                .extension()
                .is_some_and(|e| e == "gidx" || e == "parted");
            if is_sidecar && path.is_file() {
                sync_recorded(&path)?;
            }
        }
    }
    // Record that the linked-file syncs above completed, so a
    // later publish (possibly after a crash, reusing this tmp)
    // may skip re-syncing them when no rows were appended since
    // the snapshot (#402). Appending to the marker and fsyncing
    // it makes the claim durable only together with the syncs:
    // a crash before this point leaves the marker without the
    // line and publish re-syncs conservatively.
    {
        let mut m = OpenOptions::new()
            .append(true)
            .open(tmp.join(".alter-built"))?;
        m.write_all(b"linked_synced=1\n")?;
        m.sync_all()?;
    }
    // F5: strict — the generation must be durable before the
    // publish flip (strict CURRENT sync) points readers at it.
    crate::partition::sync_dir(&tmp)?;
    crate::partition::sync_dir(part_root)?;
    if let Some(mirror) = &decoded_mirror {
        let _ = fs::remove_dir_all(mirror);
    }
    fault_checkpoint(ALTER_FAULT_MID_BUILD)?;
    Ok(BuiltPartition {
        rows0,
        live_gen,
        linked,
        linked_synced: true,
        tmp,
    })
}

/// Publish one partition (caller holds `commit_lock` +
/// `repl_write_lock` on the engine path; recovery is
/// single-threaded). Idempotent per §5.2: already-final
/// partitions redo only `.attrs`; expected-version partitions
/// delta-copy + flip + schema/attrs; a flipped gen with a
/// pending `.schema` (`.alter-complete` marker) redoes the
/// schema/attrs writes.
pub(super) fn publish_partition(
    ctx: &AlterCtx,
    spec: &AlterSpec,
    table_id: u64,
    part_root: &Path,
    date: Date,
    handle: Option<&TableHandle>,
) -> Result<()> {
    // Writer guard (#264) for the whole per-partition publish:
    // the build reads the live files, so an append on any handle
    // either completes before the build reads them or waits until
    // after the flip + schema writes. (The engine path already
    // holds commit + publish gate; this guard is what a stale or
    // replication handle — neither of which takes those — shares
    // with appends.)
    let _writer_entry = crate::partition::writer_guard_entry(part_root);
    let _writer_guard = _writer_entry.mutex.lock();
    // #331 decision 5 (ALTER replay safety): a staging-only
    // partition (`.seg-*`/`.copy-tmp-*`/`.alter-tmp-*` entries, no
    // usable `.schema`) is skipped, never read and never removed —
    // its `.schema` is written at COPY commit from the then-current
    // table schema, and dead-transaction staging is the #303 boot
    // recovery's job. Reading the missing `.schema` here is what
    // poisoned WAL/Raft replay when an ALTER record met an
    // in-flight segment COPY. Only this ALTER's own tmp dir (built
    // by the leader prebuild for this publish) is discarded.
    let own_tmp = alter_tmp_dir(part_root, spec.txid);
    let own_tmp_name = own_tmp
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    if !part_root.join(".schema").is_file()
        && crate::partition::partition_has_staging_entries_excluding(part_root, Some(&own_tmp_name))
    {
        crate::log_line!(
            "[esuyo] skipping ALTER publish for staging-only partition {} (pending COPY recovery; left untouched)",
            part_root.display()
        );
        if own_tmp.exists() {
            let _ = fs::remove_dir_all(&own_tmp);
        }
        return Ok(());
    }
    // Schema-less with no foreign staging: this publish's own tmp
    // is dead weight (the partition is removed by the provably-
    // empty skip below or fails loudly) — drop it first so the
    // staging scan inside that check sees the partition as it is.
    if !part_root.join(".schema").is_file() && own_tmp.exists() {
        let _ = fs::remove_dir_all(&own_tmp);
    }
    // #307 defensive ALTER apply: a provably empty schema-less
    // partition (the old empty-date SEAL skeleton: `CURRENT` +
    // zero-length column files, layout pinning 0 body rows) is
    // skipped and removed instead of failing the read below — that
    // failure poisoned the node in WAL mode and bricked the data
    // dir on replay. A schema-less partition holding data falls
    // through to the loud read error.
    if crate::partition::schema_less_partition_is_provably_empty(part_root) {
        crate::log_line!(
            "[esuyo] skipping ALTER publish for provably empty schema-less partition {} (removed)",
            part_root.display()
        );
        let _ = fs::remove_dir_all(part_root);
        if let Some(parent) = part_root.parent() {
            let _ = crate::partition::sync_dir(parent);
        }
        return Ok(());
    }
    let parsed: ParsedSchema = read_schema_file_full(&part_root.join(".schema"))?;
    let table_id = parsed.table_id.unwrap_or(table_id);
    let final_version = spec.final_version();

    if parsed.version == final_version && parsed.columns == spec.final_schema {
        // Crash replay of a publish that died before its staged
        // flush: the live generation's marker named the symbols its
        // files reference — flush them before anything reads them.
        flush_alter_symbols_from_gen(ctx, &resolve_storage_dir(part_root))?;
        let actions = classify(&parsed.columns, &spec.final_schema, &spec.ops);
        write_attrs_for(
            part_root,
            &parsed.columns,
            &spec.final_schema,
            &spec.ops,
            &actions,
            spec.final_cluster_by.as_deref(),
        )?;
        // Idempotent-complete replay: a crash may have left this
        // partition at final schema before the tombstone pointer was
        // rebound; finish it from this ALTER's live-gen marker.
        carry_forward_alter_tombstones(part_root, spec.txid)?;
        carry_forward_alter_updated(part_root, spec.txid)?;
        // #308: a crash between the `.schema` write and the
        // post-flip re-certification replays here (schema already
        // final); finish the certification idempotently.
        certify_alter_generation(part_root, &spec.final_schema)?;
        return Ok(());
    }

    // Flipped-but-schema-pending detection: the live generation
    // carries this txid's `.alter-complete` marker (which also
    // embeds the basis schema, so `.attrs` names still resolve
    // after a crash between the flip and the `.schema` write —
    // rebuilding from the flipped generation would read final
    // file names against basis names and corrupt renames).
    let live_dir = resolve_storage_dir(part_root);
    let complete_marker = fs::read_to_string(live_dir.join(".alter-complete")).ok();
    // The marker's txid alone does not prove this generation was
    // built for THIS alter: a previous alter's `.alter-complete`
    // rides along in its generation forever, so the same txid
    // must never be recycled for a different alter (real WAL
    // txids are unique). Require every final-schema column file
    // to be present in the live generation (a gen built by
    // `build_partition` always carries all of them); a stale
    // marker from an earlier alter whose generation lacks a
    // newly added column then falls through to the normal
    // build+publish path instead of stranding the column.
    let flipped_pending = complete_marker.as_deref().is_some_and(|t| {
        t.lines().any(|l| {
            l.strip_prefix("txid=")
                .is_some_and(|v| v.trim().parse::<u64>().ok() == Some(spec.txid))
        })
    }) && spec.final_schema.iter().all(|c| {
        live_dir
            .join(crate::types::column_file_name(&c.name))
            .exists()
    });
    if flipped_pending {
        // Same staged-flush replay as the already-final branch: the
        // flipped generation's files may reference symbols the live
        // dictionary does not have yet.
        flush_alter_symbols_from_gen(ctx, &live_dir)?;
        write_schema_file_with_header(
            &part_root.join(".schema"),
            &spec.final_schema,
            table_id,
            final_version,
        )?;
        let basis = complete_marker
            .as_deref()
            .and_then(|t| t.split_once("basis---\n"))
            .and_then(|(_, text)| parse_schema_text(text).ok())
            .unwrap_or_else(|| parsed.columns.clone());
        let actions = classify(&basis, &spec.final_schema, &spec.ops);
        write_attrs_for(
            part_root,
            &basis,
            &spec.final_schema,
            &spec.ops,
            &actions,
            spec.final_cluster_by.as_deref(),
        )?;
        // #308: certify from the final schema (the flip-time
        // sidecar used the basis schema if the crash landed
        // between flip and re-certification).
        certify_alter_generation(part_root, &spec.final_schema)?;
        // The live generation carries THIS ALTER's marker (with the
        // pre-flip tombstone decision), so finish the carry-forward
        // even when the crash happened after the flip.
        carry_forward_alter_tombstones(part_root, spec.txid)?;
        carry_forward_alter_updated(part_root, spec.txid)?;
        fault_checkpoint(ALTER_FAULT_MID_SCHEMA)?;
        return Ok(());
    }
    if parsed.version != spec.expected_version {
        return Err(Error::CorruptLog(format!(
            "ALTER partition {} is at schema version {} (expected {} or final {})",
            part_root.display(),
            parsed.version,
            spec.expected_version,
            final_version
        )));
    }

    // Basis = this partition's own pre-ALTER schema.
    let basis = parsed.columns.clone();
    let actions = classify(&basis, &spec.final_schema, &spec.ops);
    let using_plans = build_using_plans(ctx.planner, &basis, &spec.ops)?;
    let fill_plans = build_fill_plans(ctx.planner, &basis, &spec.ops)?;

    // UPDATE §4.6: refuse shape changes over live sparse patches
    // (unchanged columns carry forward below).
    validate_alter_against_updated(
        ctx.planner,
        part_root,
        &basis,
        &spec.final_schema,
        &spec.ops,
    )?;

    // Per-partition DROP discriminator (#192/#200): a DROP is
    // metadata-only on this partition unless its live generation
    // names the dropped column in schema-validated state (a
    // compressed manifest / codec-fenced layout). Decided here,
    // per partition, under the caller's commit lock + publish
    // gate — the same lock COMPRESS publishes under — so a
    // COMPRESS that landed after the leader prebuild check is
    // honoured (rebuild) and none can land before the `.schema`
    // write below.
    if is_metadata_only(&actions, &basis, &spec.final_schema)
        && !partition_live_gen_names_dropped(part_root, &basis, &spec.final_schema)
    {
        // Metadata-only ALTER (§4.3): no generation build; the
        // commit is the `.schema` rewrite (atomic per partition),
        // plus `.attrs`. SET GROUPED materialises `.gidx` into the
        // live generation first so a crash before the schema write
        // simply rebuilds it on roll-forward.
        let storage = resolve_storage_dir(part_root);
        let rows = rows_in_storage(&storage, &spec.final_schema)?;
        for id in set_grouped_ids(&spec.ops) {
            if let Some(fdef) = spec.final_schema.iter().find(|c| c.id == id) {
                if fdef.ty == ColumnType::Symbol
                    && storage
                        .join(crate::types::column_file_name(&fdef.name))
                        .exists()
                {
                    let symbols = read_symbol_values(
                        &storage.join(crate::types::column_file_name(&fdef.name)),
                        rows,
                    )?;
                    GroupIndex::build(&symbols)?.save(&storage, &fdef.name)?;
                }
            }
        }
        for id in clear_grouped_ids(&spec.ops) {
            if let Some(fdef) = spec.final_schema.iter().find(|c| c.id == id) {
                let _ = fs::remove_file(GroupIndex::file_path(&storage, &fdef.name));
            }
        }
        let _ = handle;
        write_schema_file_with_header(
            &part_root.join(".schema"),
            &spec.final_schema,
            table_id,
            final_version,
        )?;
        write_attrs_for(
            part_root,
            &basis,
            &spec.final_schema,
            &spec.ops,
            &actions,
            spec.final_cluster_by.as_deref(),
        )?;
        fault_checkpoint(ALTER_FAULT_MID_SCHEMA)?;
        return Ok(());
    }

    // Data ALTER: obtain the built tmp (reuse or fresh build),
    // delta-copy rows appended since R0, mark complete, rename,
    // flip, then schema/attrs.
    let mut seg = std::time::Instant::now();
    let mut built = build_partition(
        ctx,
        spec,
        table_id,
        &basis,
        &spec.final_schema,
        &actions,
        &using_plans,
        &fill_plans,
        part_root,
        date,
        handle,
    )?;
    let live_dir = resolve_storage_dir(part_root);
    let mut r1 = rows_in_storage(&live_dir, &basis)?;
    if r1 < built.rows0 {
        // Live generation shrank under the build (seal permutation
        // or a truncate): the snapshot prefix is not a prefix of
        // the live rows any more — discard and rebuild against
        // the current live generation (delta becomes empty).
        let _ = fs::remove_dir_all(&built.tmp);
        built = build_partition(
            ctx,
            spec,
            table_id,
            &basis,
            &spec.final_schema,
            &actions,
            &using_plans,
            &fill_plans,
            part_root,
            date,
            handle,
        )?;
        r1 = built.rows0;
    }
    let build_elapsed = seg.elapsed();
    seg = std::time::Instant::now();
    if r1 > built.rows0 {
        let start = built.rows0;
        let count = r1 - start;
        for (i, (fdef, action)) in spec.final_schema.iter().zip(actions.iter()).enumerate() {
            if built.linked[i] {
                continue; // shared inode already carries the delta
            }
            if fdef.is_text_var_column() {
                // Delta rows for a constant-fill text column (issue
                // #226); Link columns were skipped above via the
                // shared inode, and other rewrites into text were
                // gated Unsupported at build time.
                let value: Option<String> = match action {
                    ColAction::Fill { default } => match default {
                        None => None,
                        Some(ColumnDefault::Symbol(s)) => Some(s.clone()),
                        Some(other) => {
                            return Err(type_err(format!(
                                "default for column {:?} has type {}, expected TEXT",
                                fdef.name,
                                other.ty().as_str()
                            )));
                        }
                    },
                    _ => {
                        return Err(Error::Unsupported(format!(
                            "ALTER rewrite into TEXT/VARCHAR storage for column {:?} \
                             is not supported yet",
                            fdef.name
                        )));
                    }
                };
                append_text_var_pair(
                    &built.tmp.join(crate::types::column_file_name(&fdef.name)),
                    start,
                    &vec![value; count],
                )?;
                continue;
            }
            if fdef.is_variable_numeric() {
                // Convert the rows appended since the snapshot with
                // the same cast matrix as the prefix (task N7); a
                // bare zero-offset append would silently NULL them.
                let values = variable_values_for_range(
                    ctx,
                    action,
                    fdef,
                    &basis,
                    &live_dir,
                    start,
                    count,
                    &using_plans,
                    &fill_plans,
                )?;
                append_var_pair(
                    &built.tmp.join(crate::types::column_file_name(&fdef.name)),
                    start,
                    &values,
                )?;
                continue;
            }
            let mut f = OpenOptions::new()
                .append(true)
                .open(built.tmp.join(crate::types::column_file_name(&fdef.name)))?;
            append_converted_range(
                ctx,
                &mut f,
                action,
                fdef,
                &basis,
                &live_dir,
                start,
                count,
                &using_plans,
                &fill_plans,
            )?;
            f.sync_all()?;
        }
        // SET GROUPED indexes must cover the delta rows too.
        for id in set_grouped_ids(&spec.ops) {
            if let Some(fdef) = spec.final_schema.iter().find(|c| c.id == id) {
                if fdef.ty == ColumnType::Symbol {
                    let symbols = read_symbol_values(
                        &built.tmp.join(crate::types::column_file_name(&fdef.name)),
                        r1,
                    )?;
                    GroupIndex::build(&symbols)?.save(&built.tmp, &fdef.name)?;
                }
            }
        }
    }
    // Refresh the staged-symbols marker with any symbols the delta
    // copy materialised, so the renamed generation carries the full
    // pending list its files reference. With no delta rows the
    // staged list is exactly the one the build persisted beside
    // its tmp (fresh build) or restored from that marker (reuse),
    // so the rewrite would only re-fsync identical bytes (#402).
    let delta_empty = r1 == built.rows0;
    if !delta_empty {
        write_alter_symbols_marker(&built.tmp, &ctx.interner)?;
    }
    // Completion marker INSIDE the tmp gen (it travels with the
    // rename, so a flipped-but-schema-pending partition is
    // recognisable after a crash — see the branch above). The
    // `carry_deleted` line records whether a LIVE tombstone pointer
    // was bound to the pre-flip generation: carry-forward after the
    // flip (and on crash replay) is gated on this, so an inert
    // pointer is never resurrected and a pointer whose layout the
    // flip invalidated is rebound before readers resume.
    {
        let carry_deleted = tombstone_live_before_alter(part_root, &basis)?;
        let carry_updated = updated_live_before_alter(part_root, &basis)?;
        let mut m = File::create(built.tmp.join(".alter-complete"))?;
        m.write_all(
            format!(
                "txid={}\nrows1={r1}\ncarry_deleted={}\ncarry_updated={}\nbasis---\n{}",
                spec.txid,
                u8::from(carry_deleted),
                u8::from(carry_updated),
                format_schema(&basis)
            )
            .as_bytes(),
        )?;
        m.sync_all()?;
    }
    // Commit point: the completion marker travels with the rename,
    // so its directory entry must be journaled before the flip can
    // acknowledge the ALTER. Best-effort syncing here could lose the
    // whole generation on power loss after ENOSPC.
    crate::partition::sync_dir(&built.tmp)?;
    fault_checkpoint(ALTER_FAULT_AFTER_MARKER)?;
    // Deterministic post-commit kill point (test/fault-inject
    // only): marker durable, rename/flip not yet done.
    alter_publish_pause_hook();
    let delta_elapsed = seg.elapsed();
    seg = std::time::Instant::now();

    // Durability (fix 3): before the rename + CURRENT flip, every
    // file of the new generation must be durable. Materialised
    // columns were fsynced after their final write (build and
    // delta-copy above) and the markers at creation; what remains
    // is flushes for files others may have written since:
    // hardlinked columns (live appends during the build window
    // share the inode) and `.gidx`/`.parted` sidecars. The bulk
    // writeback already happened at build end (unlocked); this
    // loop flushes only the append tail since then.
    {
        // Linked files (and their sidecars) were fsynced at build
        // end — `linked_synced` proves it, including across a
        // crash-reuse via the marker line. The only bytes that
        // can have landed since are appends through the shared
        // inode, i.e. delta rows; with none, re-syncing them here
        // (under commit_lock + publish gate + writer guard) only
        // re-pays journal commits the build already paid (#402).
        // Variable-blob pair files were not covered by the
        // build-end syncs, so they are always synced here.
        let skip_linked_syncs = delta_empty && built.linked_synced;
        let mut entries: Vec<PathBuf> = Vec::new();
        for (i, fdef) in spec.final_schema.iter().enumerate() {
            if built.linked[i] {
                let path = built.tmp.join(crate::types::column_file_name(&fdef.name));
                if path.exists() {
                    if fdef.is_var_blob_storage() {
                        if !skip_linked_syncs {
                            entries.push(path.clone());
                        }
                        let blob = crate::types::var_blob_path(&path);
                        if blob.exists() {
                            entries.push(blob);
                        }
                    } else if !skip_linked_syncs {
                        entries.push(path.clone());
                    }
                }
            }
        }
        if !skip_linked_syncs {
            if let Ok(rd) = fs::read_dir(&built.tmp) {
                for entry in rd.flatten() {
                    let path = entry.path();
                    if path.is_file()
                        && path
                            .extension()
                            .is_some_and(|e| e == "gidx" || e == "parted")
                    {
                        entries.push(path);
                    }
                }
            }
        }
        entries.sort();
        entries.dedup();
        for path in &entries {
            sync_recorded(path)?;
        }
        // No second `sync_dir(tmp)` here: the completion-marker
        // sync above already journaled every entry the rename
        // carries (delta sidecars are written before it), and
        // the file syncs just done create no entries (#402).
    }

    // #308: stamp the staging generation's `.checksums` from the
    // FINAL schema before the rename/flip — the flip-time writer
    // reads the pre-ALTER `.schema` and would miss renamed files.
    // Hardlinked files with no delta appends reuse the basis
    // sidecar's certified CRCs (same inode bytes); everything else
    // is CRC'd here, once. The stamp fsyncs the sidecar file;
    // its rename is journaled by the generation-dir sync after
    // the rename below (#402: no third tmp-dir sync).
    {
        let mut reuse: HashMap<crate::types::FileStem, crate::types::FileStem> = HashMap::new();
        if delta_empty {
            for (i, (fdef, action)) in spec.final_schema.iter().zip(actions.iter()).enumerate() {
                if !built.linked[i] {
                    continue;
                }
                if let ColAction::Link { old_idx } = action {
                    let old = &basis[*old_idx];
                    reuse.insert(
                        crate::types::column_file_name(&fdef.name),
                        crate::types::column_file_name(&old.name),
                    );
                    if fdef.is_var_blob_storage() && old.is_var_blob_storage() {
                        reuse.insert(
                            crate::types::FileStem::from_encoded(
                                &crate::types::var_blob_file_name(&crate::types::column_file_name(
                                    &fdef.name,
                                )),
                            ),
                            crate::types::FileStem::from_encoded(
                                &crate::types::var_blob_file_name(&crate::types::column_file_name(
                                    &old.name,
                                )),
                            ),
                        );
                    }
                }
            }
        }
        let basis_entries: HashMap<crate::types::FileStem, (u64, u32)> =
            match fs::read(resolve_storage_dir(part_root).join(".checksums")) {
                Ok(bytes) => crate::partition::parse_checksums(&bytes)
                    .map(|es| es.into_iter().map(|(n, l, c)| (n, (l, c))).collect())
                    .unwrap_or_default(),
                Err(_) => HashMap::new(),
            };
        crate::partition::stamp_generation_checksums(
            &built.tmp,
            &spec.final_schema,
            &reuse,
            &basis_entries,
        )?;
    }

    let fsync_elapsed = seg.elapsed();
    seg = std::time::Instant::now();
    let gen_name = next_generation_name(part_root);
    fs::rename(&built.tmp, part_root.join(&gen_name))?;
    // Journal the `.checksums` rename the stamp made inside the
    // staging dir: syncing the renamed generation dir (same
    // inode) before the flip makes the certified sidecar durable
    // with the generation it certifies (#308 durability, #402
    // sync budget: this replaces the stamp's tmp-dir sync; main
    // pays the same generation-dir sync in its flip-time certify).
    crate::partition::sync_dir(&part_root.join(&gen_name))?;
    // Journal the generation rename before CURRENT can be flipped.
    crate::partition::sync_dir(part_root)?;
    fault_checkpoint(ALTER_FAULT_PRE_FLIP)?;
    // #308: the generation arrives pre-certified (stamped above);
    // the flip must not re-certify from the basis `.schema`.
    crate::partition::flip_current_no_certify(part_root, &gen_name)?;
    fault_checkpoint(ALTER_FAULT_AFTER_FLIP)?;
    let flip_elapsed = seg.elapsed();
    seg = std::time::Instant::now();
    write_schema_file_with_header(
        &part_root.join(".schema"),
        &spec.final_schema,
        table_id,
        final_version,
    )?;
    write_attrs_for(
        part_root,
        &basis,
        &spec.final_schema,
        &spec.ops,
        &actions,
        spec.final_cluster_by.as_deref(),
    )?;
    // §22.2: rebind the live pointer to the generation we just
    // flipped to and its layout descriptor. Bitmap bytes and row
    // positions are untouched — deleted rows stay masked, live
    // rows stay visible. Rollback (if a later partition fails)
    // restores the pre-ALTER pointer bytes.
    carry_forward_alter_tombstones(part_root, spec.txid)?;
    carry_forward_alter_updated(part_root, spec.txid)?;
    fault_checkpoint(ALTER_FAULT_MID_SCHEMA)?;
    if alter_timing_enabled() {
        crate::log_line!(
            "[esuyo-alter-timing] partition {date} build={build_elapsed:?} \
             delta={delta_elapsed:?} fsync={fsync_elapsed:?} flip={flip_elapsed:?} \
             schema={:?}",
            seg.elapsed()
        );
    }
    Ok(())
}

/// #308: certify the just-published generation's column files in
/// its `.checksums` sidecar from the FINAL schema. `flip_current`
/// writes the sidecar from the pre-ALTER `.schema` still on disk
/// at flip time, so any alter that changes the sidecar file list
/// (rename, add, drop-rebuild, var-storage change) leaves the new
/// names uncertified until the next checkpoint. The trusted form
/// is right here: this ALTER itself built the generation's bytes
/// in the staging dir, so the bytes are provenance-known, not
/// checkpoint-verified. Compressed generations carry a manifest
/// instead and are skipped.
fn certify_alter_generation(part_root: &Path, final_schema: &[ColumnDef]) -> Result<()> {
    let storage = resolve_storage_dir(part_root);
    if !storage.is_dir() || crate::compression::generation_is_compressed(&storage) {
        return Ok(());
    }
    // Batch-56 round 2: in the common crash cuts the pre-flip
    // stamp already certified this generation from the final
    // schema. Rewriting the sidecar anyway (full CRC re-read +
    // temp write + file fsync + rename + dir fsync, per partition)
    // made replaying boots measurably slower than main (extra
    // fsyncs at 0.5-2.0 s each under load) and tripped the
    // crashtest boot-refusal timeout. Skip only when the
    // sidecar already covers the final columns BY NAME (the
    // #308 invariant; length/CRC freshness remains the
    // checkpoint's prefix-verified job, as on main); a basis-name
    // or missing-entry sidecar still takes the full trusted
    // rewrite below.
    if crate::partition::partition_checksums_cover_final_columns(&storage, final_schema) {
        return Ok(());
    }
    crate::partition::write_partition_checksums_trusted(&storage, final_schema)
}

/// Undo one partition's publish: flip `CURRENT` back first (so
/// readers and reopened writers see the old generation), restore
/// `.schema`/`.attrs` and the live generation's `.gidx` sidecars
/// byte-for-byte, then delete generations the failed publish
/// created (never the one `CURRENT` was flipped back to).
/// Best-effort per step: the first error is returned after all
/// steps ran.
pub(super) fn rollback_partition(snap: &PartitionRollback) -> Result<()> {
    // Writer guard (#264) across flip-back/removal + new-generation
    // deletion: no append can be mid-write into the generation
    // being discarded (or the one being restored) across the flip.
    let _writer_entry = crate::partition::writer_guard_entry(&snap.part_root);
    let _writer_guard = _writer_entry.mutex.lock();
    let mut first_err: Option<Error> = None;
    let mut note = |r: Result<()>| {
        if let Err(e) = r {
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
    };
    note(match &snap.current {
        Some(gen) => flip_current(&snap.part_root, gen),
        None => crate::partition::remove_current(&snap.part_root),
    });
    note(restore_file_bytes(
        &snap.part_root.join(".schema"),
        snap.schema.as_deref(),
    ));
    note(restore_file_bytes(
        &snap.part_root.join(".attrs"),
        snap.attrs.as_deref(),
    ));
    note(restore_file_bytes(
        &snap.part_root.join(crate::partition::DELETED_POINTER_FILE),
        snap.deleted_pointer.as_deref(),
    ));
    note(restore_file_bytes(
        &snap.part_root.join(crate::partition::UPDATED_POINTER_FILE),
        snap.updated_pointer.as_deref(),
    ));
    note(restore_file_bytes(
        &snap.part_root.join(crate::partition::LAYOUT_FILE),
        snap.layout.as_deref(),
    ));
    note(restore_gidx_sidecars(snap));
    note(remove_new_generations(snap));
    match first_err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

#[cfg(test)]
mod writer_guard_alter_tests {
    use super::super::*;
    use crate::table::{
        arm_mid_append_pause_for, mid_append_pause_reached, release_mid_append_pause,
    };
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    struct ReleaseOnDrop;
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            release_mid_append_pause();
        }
    }

    fn wait_mid_append_parked() {
        let deadline = Instant::now() + Duration::from_secs(15);
        while !mid_append_pause_reached() {
            assert!(Instant::now() < deadline, "mid-append pause never reached");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn assert_open<T>(rx: &std::sync::mpsc::Receiver<T>, what: &str) {
        let deadline = Instant::now() + Duration::from_millis(600);
        while Instant::now() < deadline {
            match rx.try_recv() {
                Ok(_) => {
                    panic!("{what} completed while append parked mid-append (#264 guard missing)")
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    std::thread::sleep(Duration::from_millis(5))
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => panic!("{what} thread died"),
            }
        }
    }

    fn direct_table(root: &Path, name: &str) -> crate::Table {
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("n", ColumnType::Long).expect("n"),
        ];
        crate::table::Table::new(
            root.to_path_buf(),
            name.to_string(),
            schema,
            Arc::new(std::sync::Mutex::new(
                crate::SymbolDictionary::open(root).expect("dict"),
            )),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
        )
    }

    /// Switch #5 (ALTER publish): a direct-handle append (the
    /// replication/stale-handle shape — it takes neither the commit
    /// lock nor the publish gate, and its writers cache is NOT the
    /// one `drop_disk_writers` flushes) is parked mid-append.
    /// The engine ALTER must block on the writer guard in
    /// `publish_partition`; after release the ALTER build includes
    /// the parked row. Pre-fix the ALTER flipped + deleted the old
    /// generation mid-append and the row was lost.
    #[test]
    fn writer_guard_alter_mid_append_no_row_loss() {
        let _serial = crate::table::writer_guard_test_serial();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = Arc::new(crate::Engine::open(&root).expect("open"));
        engine
            .execute("CREATE TABLE wgalt (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO wgalt VALUES ('2026-12-11 10:00:00', 1), \
                 ('2026-12-11 11:00:00', 2)",
            )
            .expect("seed");
        let date = Date::new(2026, 12, 11).expect("date");
        let mut direct = direct_table(&root, "wgalt");
        arm_mid_append_pause_for("wgalt");
        let _release = ReleaseOnDrop;
        let (tx_append, rx_append) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let r = direct.append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![3]),
                    ColumnData::Long(vec![3]),
                ]),
            );
            // Flush before signalling: the ALTER build reads files.
            let r = r.and_then(|n| direct.flush_buffers().map(|()| n));
            let _ = tx_append.send(r);
        });
        wait_mid_append_parked();
        let (tx_alter, rx_alter) = std::sync::mpsc::channel();
        let engine2 = Arc::clone(&engine);
        std::thread::spawn(move || {
            let _ = tx_alter.send(engine2.execute("ALTER TABLE wgalt ADD COLUMN m LONG DEFAULT 7"));
        });
        assert_open(&rx_alter, "ALTER publisher");
        release_mid_append_pause();
        let appended = rx_append
            .recv_timeout(Duration::from_secs(20))
            .expect("append wedged (deadlock watchdog)")
            .expect("parked append");
        assert_eq!(appended, 1);
        let altered = rx_alter
            .recv_timeout(Duration::from_secs(20))
            .expect("ALTER wedged (deadlock watchdog)")
            .expect("ALTER must succeed");
        let _ = altered;
        // The direct handle bypasses the catalog visible-row
        // watermark (by design — it simulates a replication append),
        // so assert on the physical live generation: the parked row
        // must be in the ALTER-published files.
        let part_root = root.join("2026.12.11").join("wgalt");
        let storage = crate::partition::resolve_storage_dir(&part_root);
        let n_bytes = fs::read(storage.join("n")).expect("live n file");
        let ns: Vec<i64> = n_bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect();
        assert_eq!(ns, vec![1, 2, 3], "parked row must survive ALTER");
    }

    /// Switch #6 (ALTER rollback): `rollback_partition` flips
    /// `CURRENT` back and deletes generations the failed publish
    /// created. Parked mid-append on the restored generation, the
    /// rollback must block on the writer guard (pre-fix it flipped
    /// and deleted mid-append). After release the rollback completes,
    /// the new generation is gone and the parked row is in the
    /// restored generation.
    #[test]
    fn writer_guard_alter_rollback_mid_append() {
        let _serial = crate::table::writer_guard_test_serial();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = Date::new(2026, 12, 11).expect("date");
        let mut direct = direct_table(&root, "wgroll");
        direct
            .append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![1, 2]),
                    ColumnData::Long(vec![1, 2]),
                ]),
            )
            .expect("seed");
        direct.flush_buffers().expect("flush seed");
        let part_root = root.join("2026.12.11").join("wgroll");
        let gen1 = part_root.join("gen-000001");
        fs::create_dir_all(&gen1).expect("gen1");
        for col in ["ts", "n"] {
            fs::rename(part_root.join(col), gen1.join(col)).expect("move col");
        }
        crate::partition::flip_current(&part_root, "gen-000001").expect("flip1");
        // Failed-publish generation gen-000002 (copy of gen-000001).
        let gen2 = part_root.join("gen-000002");
        fs::create_dir_all(&gen2).expect("gen2");
        for col in ["ts", "n"] {
            fs::copy(gen1.join(col), gen2.join(col)).expect("copy col");
        }
        let snap = PartitionRollback {
            part_root: part_root.clone(),
            live_dir: gen1.clone(),
            schema: fs::read(part_root.join(".schema")).ok(),
            attrs: None,
            deleted_pointer: None,
            updated_pointer: None,
            layout: None,
            current: Some("gen-000001".to_string()),
            gens: vec![gen1.clone()],
            gidx: Vec::new(),
        };
        arm_mid_append_pause_for("wgroll");
        let _release = ReleaseOnDrop;
        let (tx_append, rx_append) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let r = direct.append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![3]),
                    ColumnData::Long(vec![3]),
                ]),
            );
            let r = r.and_then(|n| direct.flush_buffers().map(|()| n));
            let _ = tx_append.send(r);
        });
        wait_mid_append_parked();
        let (tx_rb, rx_rb) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx_rb.send(rollback_partition(&snap));
        });
        assert_open(&rx_rb, "ALTER rollback");
        release_mid_append_pause();
        let appended = rx_append
            .recv_timeout(Duration::from_secs(15))
            .expect("append wedged (deadlock watchdog)")
            .expect("parked append");
        assert_eq!(appended, 1);
        rx_rb
            .recv_timeout(Duration::from_secs(15))
            .expect("rollback wedged (deadlock watchdog)")
            .expect("rollback");
        assert!(!gen2.exists(), "failed-publish generation deleted");
        let ts_bytes = fs::read(gen1.join("ts")).expect("restored ts");
        let vals: Vec<i64> = ts_bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect();
        assert_eq!(vals, vec![1, 2, 3]);
    }
}
