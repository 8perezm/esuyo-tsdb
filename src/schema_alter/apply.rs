use super::*;

/// Engine-path ALTER publish: commit_lock + publish gate,
/// writers flushed+dropped, per-partition publish in ascending
/// date order, `.cluster` rewrite, catalog handle swap.
/// NOTE (the delete design notes §4.6 hook): the `.layout` descriptor epoch
/// bump belongs at the `flip_current` call inside
/// [`publish_partition`] — the single generation-flip path.
fn publish_and_swap(
    engine: &crate::Engine,
    ctx: &AlterCtx,
    spec: &AlterSpec,
    old_handle: &Arc<TableHandle>,
) -> Result<()> {
    // Layout guard before commit guard: MOVE waits until the ALTER
    // rebuilds every tier's partition artefacts (N1).
    let _layouts = engine.layout_guards_for_table(&spec.table);
    let _commit = old_handle.commit_guard();
    // Fence (#382 follow-up), in documented lock order
    // commit -> seal_publish -> publish_gate: a DELETE/UPDATE
    // commit closure holds seal_publish from its recheck through
    // its flips, so this publish either lands before that recheck
    // (the writer fails pre-marker, correctly retryable) or waits
    // out the whole publication and then carries the committed
    // tombstones/patches into the rebuilt generations exactly.
    let _seal_pub = crate::cluster::seal_publish_guard();
    let _gate = old_handle.publish_write_guard();
    alter_publish_pause_after_gate(old_handle.name());
    let table_id = if old_handle.table_id() != 0 {
        old_handle.table_id()
    } else {
        stable_table_id(old_handle.name())
    };
    let root = match engine.backend() {
        Backend::Disk { db } => db.root().to_path_buf(),
        Backend::Mem { .. } => {
            return Err(Error::Unsupported(
                "disk ALTER publish on a mem engine".to_string(),
            ))
        }
    };
    let partitions = scan_partitions(&root, &spec.table);
    // DELETE md §22.2: committed tombstones are carried into each
    // rewritten generation inside `publish_partition` (rebound
    // pointer + layout, under this commit_guard + publish gate).
    // Rollback restores the pre-ALTER pointer bytes, so a failed
    // publish never strands a rewritten pointer. A DELETE racing
    // the ALTER still aborts via its own gen/layout recheck.
    for (date, _) in &partitions {
        old_handle.flush_disk_date(*date)?;
    }
    // Writers hold old-generation paths; drop them before any
    // rename/flip (Windows would block the renames, and a stale
    // writer could otherwise append into a superseded gen).
    old_handle.drop_disk_writers();
    // Build the replacement handle BEFORE converting any partition
    // (pure construction; partition dirs are scanned read-only), so
    // the post-publish tail below (seed + swap) cannot fail and
    // strand converted partitions behind the old catalog handle.
    // The PRIMARY KEY survives ALTER by stable column id (key
    // columns cannot be dropped/renamed/retyped — plan-time guards);
    // remap ids to names in the final schema.
    let pk_names = crate::sql::keyed::primary_key_names(
        &spec.final_schema,
        &crate::sql::keyed::primary_key_ids(old_handle.schema(), old_handle.primary_key())
            .unwrap_or_default(),
    );
    let new_handle = engine.make_table_handle_cluster_versioned_unpersisted_pk_index(
        spec.table.clone(),
        spec.final_schema.clone(),
        spec.final_cluster_by.clone(),
        pk_names,
        table_id,
        spec.final_version(),
        Some(old_handle.pk_index().clone()),
    )?;
    // Capture rollback state before converting anything (fix 1):
    // a failure on partition k of n must undo partitions < k while
    // this function still holds commit_lock + publish gate.
    let snaps: Vec<PartitionRollback> = partitions
        .iter()
        .map(|(_, part_root)| capture_partition_rollback(part_root))
        .collect();
    let cluster_path = root.join(format!(
        "{}.cluster",
        crate::types::column_file_name(&spec.table)
    ));
    let cluster_before = fs::read(&cluster_path).ok();
    let run_publish = || -> Result<()> {
        for (date, part_root) in &partitions {
            publish_partition(ctx, spec, table_id, part_root, *date, Some(old_handle))?;
        }
        write_cluster_config(&root, &spec.table, spec.final_cluster_by.as_deref())
    };
    let publish_started = std::time::Instant::now();
    let mut result = run_publish();
    if alter_timing_enabled() {
        crate::log_line!(
            "[esuyo-alter-timing] publish table={} txid={} elapsed={:?} ok={}",
            spec.table,
            spec.txid,
            publish_started.elapsed(),
            result.is_ok()
        );
    }
    if result.is_err() {
        match rollback_all(&snaps, &cluster_path, cluster_before.as_deref()) {
            Ok(()) => {
                // Clean failure: every partition is back on its
                // pre-ALTER generation/schema and the catalog still
                // holds the old handle; INSERTs keep flowing.
                return result;
            }
            Err(rb_err) => {
                crate::log_line!(
                    "[esuyo] ALTER publish rollback failed for {:?} ({rb_err:?}); \
                     attempting roll-forward",
                    spec.table
                );
                result = run_publish();
                if result.is_err() {
                    crate::log_line!(
                        "[esuyo] ALTER publish roll-forward also failed for {:?}; \
                         the table may be partially converted — restart required",
                        spec.table
                    );
                    return result;
                }
            }
        }
    }
    // Publish committed on every partition: flush the staged
    // symbols into the live dictionary (replicated builds) BEFORE
    // the handle swap makes the new columns readable. Each symbol
    // must land on the provisional id its tmp files were baked
    // with; a mismatch is a loud divergence error, never a remap.
    ctx.interner.flush_staged()?;
    // Visible watermarks carry over verbatim (row counts never
    // change under ALTER); seeding from the old handle — not the
    // constructor's physical scan — keeps any unpublished tail
    // invisible exactly as before.
    new_handle.seed_visible_map(old_handle.visible_map_snapshot());
    // Tombstone states carry over verbatim too (row positions and
    // bits are unchanged by the conversion; `deleted_state_for`
    // revalidates gen/layout on use). Without this the replacement
    // handle's `live_row_count_fast` counts deleted rows as live
    // until its first snapshot (#249 follow-up).
    new_handle.seed_deleted_map(old_handle.deleted_map_snapshot());
    // Constraint state is keyed by stable column ids and survives
    // the handle swap (ALTER that changes it republishes afterwards).
    new_handle.set_enforcement_state(old_handle.enforcement());
    // `_gate` above holds old_handle's publish write guard; retire the
    // superseded handle through the pre-gated variant so `mark_retired`
    // does not re-acquire the same non-reentrant gate and self-deadlock.
    engine.swap_table_handle_pregated(&spec.table, new_handle, old_handle);
    // The publish is complete and visible: drop the superseded
    // pre-ALTER generations deterministically (the seal/vacuum
    // post-publish GC pattern), so every node that applied this
    // ALTER — restarted or not — holds the same generation set
    // (and the same `.layout` sidecars). Best-effort like seal:
    // a generation a live reader still mmaps is left for the
    // next recovery cleanup. Captured-at-publish generations
    // only: nothing created during publish is touched.
    for snap in &snaps {
        // Superseded-generation deletion under the writer guard
        // (#264): the new handle is already installed, so an append
        // through it must not be mid-open into a superseded tree
        // while it is unlinked.
        let _writer_entry = crate::partition::writer_guard_entry(&snap.part_root);
        let _writer_guard = _writer_entry.mutex.lock();
        let live = resolve_storage_dir(&snap.part_root);
        for gen in &snap.gens {
            if *gen != live {
                let _ = fs::remove_dir_all(gen);
            }
        }
        sync_dir_best_effort(&snap.part_root);
    }
    Ok(())
}

/// Whether every on-disk partition of `table` is at schema
/// `version` (vacuously true when the table has no partition
/// dirs). Used by the repl layer after a failed ALTER apply to
/// prove the publish rollback was clean before truncating the
/// leader WAL record (see `rollback_failed_leader_record`).
pub(crate) fn alter_partitions_at_version(root: &Path, table: &str, version: u64) -> bool {
    for (_, part_root) in scan_partitions(root, table) {
        match read_schema_file_full(&part_root.join(".schema")) {
            Ok(parsed) => {
                if parsed.version != version {
                    return false;
                }
            }
            Err(_) => return false,
        }
    }
    true
}

/// Whether a failed table rename left no trace under `new`:
/// no date dir holds a `new` partition (the rollback in
/// [`rename_table_fs`] restored every dir it renamed).
pub(crate) fn rename_fully_undone(root: &Path, new: &str) -> bool {
    scan_partitions(root, new).is_empty()
}

/// Filesystem-only ALTER publish (journal recovery): per-partition
/// publish + `.cluster`, no catalog (discovery reads the result).
/// A partway failure rolls back to the pre-ALTER state (the
/// journal stays, so the next open retries the roll-forward from
/// a clean base instead of a mixed one).
pub(super) fn publish_fs(root: &Path, ctx: &AlterCtx, spec: &AlterSpec) -> Result<()> {
    let table_id = stable_table_id(&spec.table);
    let partitions = scan_partitions(root, &spec.table);
    let snaps: Vec<PartitionRollback> = partitions
        .iter()
        .map(|(_, part_root)| capture_partition_rollback(part_root))
        .collect();
    let cluster_path = root.join(format!(
        "{}.cluster",
        crate::types::column_file_name(&spec.table)
    ));
    let cluster_before = fs::read(&cluster_path).ok();
    let result = (|| {
        for (date, part_root) in &partitions {
            // Carry-forward (design §22.2) happens inside
            // `publish_partition`, gated on this ALTER's live-gen
            // `.alter-complete` marker. That marker is durable
            // before the flip, so a crash at any fault point —
            // including after the flip but before the pointer
            // rebind — replays idempotently and never resurrects
            // rows a seal had already vacuumed.
            publish_partition(ctx, spec, table_id, part_root, *date, None)?;
        }
        write_cluster_config(root, &spec.table, spec.final_cluster_by.as_deref())
    })();
    if result.is_err() {
        if let Err(rb_err) = rollback_all(&snaps, &cluster_path, cluster_before.as_deref()) {
            crate::log_line!(
                "[esuyo] ALTER recovery rollback failed for {:?} ({rb_err:?}); \
                 the ALTER journal is retained and will be retried",
                spec.table
            );
        }
        return result;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Leader pre-build / validation (before logging/proposing, §5.4)
// ---------------------------------------------------------------------------

/// Validate `SET SORTED` by scanning ( leader-side, §4.4: fails
/// 22023 when actually unsorted — never log a poison record) and
/// run the unlocked disk build (or a mem dry-transform) so
/// USING/conversion errors abort BEFORE the marker. The built
/// tmp generations are reused by apply (same txid).
pub(crate) fn leader_prebuild_alter(
    engine: &crate::Engine,
    txid: u64,
    table: &str,
    expected_version: u64,
    final_schema: &[ColumnDef],
    final_cluster_by: Option<&str>,
    ops: &[AlterOp],
) -> Result<()> {
    let handle = engine.lookup_table(table)?;
    if handle.schema_version() != expected_version {
        return Err(Error::SchemaChanged(format!(
            "table {table:?} is at schema version {} (expected {expected_version}); retry the statement",
            handle.schema_version()
        )));
    }
    // Exclude MOVE of any partition while build/validation scans it.
    let _layouts = engine.layout_guards_for_table(table);
    let spec = AlterSpec {
        txid,
        table: table.to_string(),
        expected_version,
        final_schema: final_schema.to_vec(),
        final_cluster_by: final_cluster_by.map(str::to_string),
        ops: ops.to_vec(),
        target_version: None,
    };
    // Heal any staged symbol the live generation still records but
    // the dictionary file lacks (kill after the previous ALTER
    // applied, before its symbols were flushed) BEFORE the ctx
    // below snapshots the provisional base — otherwise this
    // leader bakes ids against a short dictionary and the
    // mismatch surfaces only as silent divergence at publish.
    flush_live_generation_alter_symbols(engine, table)?;
    let ctx = AlterCtx::for_engine(engine);

    // SET SORTED scan validation.
    for id in set_sorted_ids(ops) {
        let Some(col) = handle.schema().iter().find(|c| c.id == id) else {
            continue;
        };
        validate_sorted(engine, &handle, col)?;
    }

    let actions = classify(handle.schema(), final_schema, ops);
    // Variable-tier numeric columns are file pairs: altering an
    // UNRELATED column must keep them (the build links both files).
    // A variable column that is itself a rewrite target is converted
    // through `variable_values_for_range` / the mem pair path (N7),
    // never by a width-0 division.
    if handle.is_in_memory() {
        // Dry transform: USING/conversion errors surface here.
        let mem = handle.mem_table_arc().expect("mem handle");
        let snapshot = mem.read().clone();
        let mem_symbols = engine
            .mem_symbols()
            .ok_or_else(|| Error::Unsupported("mem ALTER without a mem dictionary".into()))?;
        transform_mem_partitions(
            &ctx,
            handle.schema(),
            final_schema,
            ops,
            &snapshot,
            &mem_symbols,
        )?;
        return Ok(());
    }
    // UPDATE §4.6 pre-log refusal: a shape-changing ALTER over live
    // sparse patches must fail here, before any WAL record exists.
    if let Backend::Disk { db } = engine.backend() {
        for (_, part_root) in scan_partitions(db.root(), table) {
            validate_alter_against_updated(engine, &part_root, handle.schema(), final_schema, ops)?;
        }
    }
    let root = match engine.backend() {
        Backend::Disk { db } => db.root().to_path_buf(),
        Backend::Mem { .. } => unreachable!("mem handled above"),
    };
    let table_id = if handle.table_id() != 0 {
        handle.table_id()
    } else {
        stable_table_id(table)
    };
    let using_plans = build_using_plans(engine, handle.schema(), ops)?;
    let fill_plans = build_fill_plans(engine, handle.schema(), ops)?;
    let build_started = std::time::Instant::now();
    for (date, part_root) in scan_partitions(&root, table) {
        // Per-partition decision (#192/#200): a partition whose
        // live generation does not name a dropped column (and
        // whose actions are all Link) is metadata-only — build
        // nothing for it; `publish_partition` re-decides under the
        // commit lock, so a COMPRESS landing after this check
        // still forces the rebuild there (and the tmp-reuse
        // generation check in `build_partition` discards any
        // build a racing COMPRESS flip made stale).
        if is_metadata_only(&actions, handle.schema(), final_schema)
            && !partition_live_gen_names_dropped(&part_root, handle.schema(), final_schema)
        {
            continue;
        }
        build_partition(
            &ctx,
            &spec,
            table_id,
            handle.schema(),
            final_schema,
            &actions,
            &using_plans,
            &fill_plans,
            &part_root,
            date,
            Some(&handle),
        )?;
    }
    // Deterministic kill-point hook (test/fault-inject only): the
    // build is complete and durable, the ALTER is not yet proposed.
    alter_prebuild_pause_hook();
    if alter_timing_enabled() {
        crate::log_line!(
            "[esuyo-alter-timing] prebuild table={table} txid={txid} elapsed={:?}",
            build_started.elapsed()
        );
    }
    Ok(())
}

/// Opt-in phase timing for ALTER (build vs publish) — set
/// `ESUYO_ALTER_TIMING` to report per-ALTER phase durations.
pub(super) fn alter_timing_enabled() -> bool {
    std::env::var_os("ESUYO_ALTER_TIMING").is_some()
}

/// Streaming sortedness scan of one column (raw `i64` order,
/// matching `attributes::check_sorted` semantics chunk-wise).
fn validate_sorted(engine: &crate::Engine, handle: &TableHandle, col: &ColumnDef) -> Result<()> {
    let unsorted = |date: Date| {
        Error::InvalidName(format!(
            "SET SORTED column {:?} is not sorted in partition {date} (22023)",
            col.name
        ))
    };
    if let Some(mem) = handle.mem_table_arc() {
        let idx = handle
            .schema()
            .iter()
            .position(|c| c.id == col.id)
            .expect("column in schema");
        let parts = mem.read();
        for (date, cols) in parts.iter() {
            if let Some(MemColumn::Timestamp(v)) = cols.get(idx) {
                if !attributes::check_sorted(v) {
                    return Err(unsorted(*date));
                }
            }
        }
        return Ok(());
    }
    let _ = engine;
    let root = match engine.backend() {
        Backend::Disk { db } => db.root(),
        Backend::Mem { .. } => return Ok(()),
    };
    for (date, part_root) in scan_partitions(root, handle.name()) {
        let storage = resolve_storage_dir(&part_root);
        if crate::compression::generation_is_compressed(&storage) {
            // Validate through decoded slices: file-length derivation
            // would see a missing raw file and silently skip the gate.
            let part = crate::partition::Partition::new(
                part_root.clone(),
                date,
                handle.name().to_string(),
                handle.schema().to_vec(),
            );
            let vals = match part.column(&col.name)? {
                crate::types::ColumnSlice::Timestamp(v) => v,
                crate::types::ColumnSlice::Long(v) => v,
                _ => continue,
            };
            let mut prev: Option<i64> = None;
            for &v in vals {
                if let Some(p) = prev {
                    if v < p {
                        return Err(unsorted(date));
                    }
                }
                prev = Some(v);
            }
            continue;
        }
        let path = storage.join(crate::types::column_file_name(&col.name));
        if !path.exists() || col.is_var_blob_storage() {
            continue;
        }
        let width = col.require_fixed_width()? as u64;
        let total = (fs::metadata(&path)?.len() / width) as usize;
        let mut prev: Option<i64> = None;
        let mut pos = 0usize;
        while pos < total {
            let n = CHUNK_ROWS.min(total - pos);
            let tc = read_typed_range(&path, col, pos, n)?;
            let vals: &[i64] = match &tc {
                TypedChunk::Timestamp(v) | TypedChunk::Long(v) => v,
                TypedChunk::Bool(_)
                | TypedChunk::Short(_)
                | TypedChunk::Int(_)
                | TypedChunk::Real(_)
                | TypedChunk::Float(_)
                | TypedChunk::Symbol(_)
                | TypedChunk::Numeric8 { .. }
                | TypedChunk::Numeric16 { .. }
                | TypedChunk::NumericVar { .. }
                | TypedChunk::TextVar { .. }
                | TypedChunk::Uuid(_) => {
                    return Err(Error::Unsupported(format!(
                        "SET SORTED validation is only supported on the designated timestamp column, not {:?}",
                        col.name
                    )))
                }
            };
            for &v in vals {
                if let Some(p) = prev {
                    if v < p {
                        return Err(unsorted(date));
                    }
                }
                prev = Some(v);
            }
            pos += n;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// In-memory transform (§4.6)
// ---------------------------------------------------------------------------

fn mem_fill(
    def: &ColumnDef,
    default: &Option<ColumnDefault>,
    interner: &Interner,
    n: usize,
) -> Result<MemColumn> {
    // A variable numeric column is an owned `(offsets, blob)` pair:
    // an ADD with no default is an all-NULL pair, exactly like the
    // disk path's `write_empty_var_pair`. A numeric default is
    // materialised once (typmod rounded/checked) and repeated (task
    // N7); a disk ADD with a default uses the matching pair path.
    if def.is_variable_numeric() {
        let value = match default {
            None => None,
            Some(ColumnDefault::Numeric(d)) => Some(decimal_for_var_target(def, d.clone())?),
            Some(other) => {
                return Err(type_err(format!(
                    "default for column {:?} has type {}, expected NUMERIC",
                    def.name,
                    other.ty().as_str()
                )))
            }
        };
        return Ok(MemColumn::NumericVar {
            values: vec![value; n],
            pair: std::sync::OnceLock::new(),
        });
    }
    // Fixed-tier numeric fills materialise at the column scale;
    // the variable tier was handled above. Text-var columns on
    // in-memory tables fill through the interned mem representation
    // (issue #226), so they need no fixed width either.
    if !def.is_text_var_column() {
        require_materialisable_width(def)?;
    }
    Ok(match default {
        None => MemColumn::filled(def, n, None),
        Some(d) => {
            if d.ty() != def.ty {
                return Err(type_err(format!(
                    "default for column {:?} has type {}, expected {}",
                    def.name,
                    d.ty().as_str(),
                    def.ty.as_str()
                )));
            }
            match d {
                ColumnDefault::Bool(b) => MemColumn::Bool(vec![u8::from(*b); n]),
                ColumnDefault::Short(v) => {
                    if *v == SHORT_NULL {
                        return Err(Error::Overflow("smallint out of range".to_string()));
                    }
                    MemColumn::Short(vec![*v; n])
                }
                ColumnDefault::Int(v) => {
                    if *v == INT_NULL {
                        return Err(Error::Overflow("integer out of range".to_string()));
                    }
                    MemColumn::Int(vec![*v; n])
                }
                ColumnDefault::Long(v) => {
                    if *v == LONG_NULL {
                        return Err(Error::Overflow("bigint out of range".to_string()));
                    }
                    MemColumn::Long(vec![*v; n])
                }
                ColumnDefault::Real(v) => MemColumn::Real(vec![*v; n]),
                ColumnDefault::Float(v) => MemColumn::Float(vec![*v; n]),
                ColumnDefault::Symbol(s) => MemColumn::Symbol(vec![interner.intern(s)?; n]),
                ColumnDefault::Timestamp(v) => MemColumn::Timestamp(vec![*v; n]),
                ColumnDefault::Uuid(v) => {
                    if v.is_null() {
                        return Err(Error::Overflow(
                            "uuid all-zero value is reserved for NULL".to_string(),
                        ));
                    }
                    MemColumn::Uuid(vec![*v; n])
                }
                ColumnDefault::Numeric(d) => {
                    let scale = i32::from(def.scale());
                    match d.to_fixed_coeff(def.typmod)? {
                        FixedCoeff::F8(c) => MemColumn::Numeric8 {
                            coeff: vec![c; n],
                            scale,
                        },
                        FixedCoeff::F16(c) => MemColumn::Numeric16 {
                            coeff: vec![c; n],
                            scale,
                        },
                    }
                }
                ColumnDefault::NextVal(_) => {
                    return Err(Error::Unsupported(
                        "ADD COLUMN with a serial default is not supported".to_string(),
                    ));
                }
            }
        }
    })
}

/// Transform every partition of a mem table per the op list.
/// USING expressions evaluate over chunk views of the old mem
/// columns; implicit conversions go through the scalar matrix.
fn transform_mem_partitions(
    ctx: &AlterCtx,
    old_schema: &[ColumnDef],
    final_schema: &[ColumnDef],
    ops: &[AlterOp],
    partitions: &BTreeMap<Date, Vec<MemColumn>>,
    mem_symbols: &MemSymbols,
) -> Result<BTreeMap<Date, Vec<MemColumn>>> {
    // Variable-tier numeric columns are owned `MemColumn::NumericVar`
    // values and need no fixed width: `mem_fill` / `mem_column_from_scalars`
    // / `push_typed` all handle them as sources and targets (task N7).
    let actions = classify(old_schema, final_schema, ops);
    let using_plans = build_using_plans(ctx.planner, old_schema, ops)?;
    let fill_plans = build_fill_plans(ctx.planner, old_schema, ops)?;
    let mut out: BTreeMap<Date, Vec<MemColumn>> = BTreeMap::new();
    for (date, cols) in partitions {
        let n = cols.first().map(MemColumn::len).unwrap_or(0);
        let mut new_cols: Vec<MemColumn> = Vec::with_capacity(final_schema.len());
        for (fdef, action) in final_schema.iter().zip(actions.iter()) {
            let col = match action {
                ColAction::Link { old_idx } => cols[*old_idx].clone(),
                ColAction::Fill { default } => mem_fill(fdef, default, &ctx.interner, n)?,
                ColAction::FillEval => {
                    let expr = fill_plans.get(&fdef.id).ok_or_else(|| {
                        Error::TypeError(format!(
                            "missing fill expression for column {:?}",
                            fdef.name
                        ))
                    })?;
                    let now_ns = crate::sql::exec::wall_now_ns();
                    let mut accumulated = empty_column_for_def(fdef);
                    // statement-constant fill — evaluate
                    // once and push the same value per row (see
                    // `append_converted_range`).
                    if fill_expr_statement_constant(expr) {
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
                        for _ in 0..n {
                            push_typed(&mut accumulated, fdef, &raw)?;
                        }
                    } else {
                        let src_ty = expr.ty();
                        let mut pos = 0usize;
                        while pos < n {
                            let len = CHUNK_ROWS.min(n - pos);
                            let range = pos..pos + len;
                            let slices: Vec<Option<ChunkCol<'_>>> = cols
                                .iter()
                                .map(|c| {
                                    Some(ChunkCol::Storage(crate::sql::expr::sub_slice(
                                        c.as_slice(),
                                        range.clone(),
                                    )))
                                })
                                .collect();
                            let chunk = ChunkView {
                                base_row: 0,
                                deleted: None,
                                slices,
                                len,
                                dict: &ctx.dict,
                                now_ns,
                            };
                            let vec = eval_expr(expr, &chunk)?;
                            for i in 0..len {
                                let v = vec.get_value(i, &ctx.dict);
                                let raw = RawScalar::from_value_typed(&v, src_ty);
                                push_typed(&mut accumulated, fdef, &raw)?;
                            }
                            pos += len;
                        }
                    }
                    crate::sql::catalog::data_to_mem_columns(
                        std::slice::from_ref(fdef),
                        vec![accumulated],
                        mem_symbols,
                    )?
                    .into_iter()
                    .next()
                    .expect("one column in, one out")
                }
                ColAction::Copy { src_old_idx } => {
                    let src_def = &old_schema[*src_old_idx];
                    if src_def.ty != fdef.ty || src_def.typmod != fdef.typmod {
                        return Err(type_err(format!(
                            "implicit conversion from {} to {} requires USING",
                            src_def.ty.as_str(),
                            fdef.ty.as_str()
                        )));
                    }
                    cols[*src_old_idx].clone()
                }
                ColAction::Convert { old_idx, using_sql } => {
                    // A variable rewrite target is materialised by
                    // `push_typed` into `ColumnData::NumericVar` (USING)
                    // or `mem_column_from_scalars` (implicit); both apply
                    // the §8.4 cast matrix and typmod (task N7).
                    if let Some(expr) = using_sql.as_ref().and_then(|_| using_plans.get(&fdef.id)) {
                        let mut accumulated = empty_column_for_def(fdef);
                        let src_ty = expr.ty();
                        let mut pos = 0usize;
                        while pos < n {
                            let len = CHUNK_ROWS.min(n - pos);
                            let range = pos..pos + len;
                            let slices: Vec<Option<ChunkCol<'_>>> = cols
                                .iter()
                                .map(|c| {
                                    Some(ChunkCol::Storage(crate::sql::expr::sub_slice(
                                        c.as_slice(),
                                        range.clone(),
                                    )))
                                })
                                .collect();
                            let chunk = ChunkView {
                                // Rewrites see every physical row: positions must not move, and
                                // tombstones are carried by the DELETE pointer, not applied here.
                                base_row: 0,
                                deleted: None,
                                slices,
                                len,
                                dict: &ctx.dict,
                                now_ns: 0,
                            };
                            let vec = eval_expr(expr, &chunk)?;
                            for i in 0..len {
                                let v = vec.get_value(i, &ctx.dict);
                                let raw = RawScalar::from_value_typed(&v, src_ty);
                                push_typed(&mut accumulated, fdef, &raw)?;
                            }
                            pos += len;
                        }
                        crate::sql::catalog::data_to_mem_columns(
                            std::slice::from_ref(fdef),
                            vec![accumulated],
                            mem_symbols,
                        )?
                        .into_iter()
                        .next()
                        .expect("one column in, one out")
                    } else {
                        let scalars: Vec<Scalar> =
                            (0..n).map(|i| scalar_at_mem(&cols[*old_idx], i)).collect();
                        mem_column_from_scalars(fdef, &scalars)?
                    }
                }
            };
            new_cols.push(col);
        }
        out.insert(*date, new_cols);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Apply entry points (kind 14/15/16 — called from repl/apply.rs
// under repl_write_lock + snapshot gate)
// ---------------------------------------------------------------------------

/// Apply one `ALTER_TABLE` record (§5.2 version rules):
/// `cur == expected+1` with matching schema/cluster → no-op,
/// mismatch → `CorruptLog`; `cur > expected+1` → superseded
/// ancestor no-op (multi-ALTER replay reaches intermediate
/// records whose effect a later ALTER already subsumed);
/// `cur < expected` → `CorruptLog`; `cur == expected` → publish.
pub(crate) fn apply_alter_table_record(
    engine: &crate::Engine,
    _txid: u64,
    table: &str,
    expected_version: u64,
    final_schema: &[ColumnDef],
    final_cluster_by: Option<&str>,
    ops: &[AlterOp],
    record_seq: u64,
) -> Result<()> {
    // WAL/standalone-journal records always carry assigned ids, but a
    // hand-built or legacy-v1-derived record may still have id 0.
    // Normalise a private copy so the idempotence comparison below and
    // the newly built handle agree with the catalog (ids are positional
    // for unassigned columns, matching `make_table_handle_*`).
    let mut final_schema_owned = final_schema.to_vec();
    crate::types::normalize_column_ids(&mut final_schema_owned);
    let final_schema = final_schema_owned.as_slice();
    let handle = match engine.lookup_table(table) {
        Ok(handle) => handle,
        Err(_) => {
            // The table can be missing for two reasons: (a) a genuine
            // gap — this node never saw the CREATE and has no snapshot,
            // in which case failing loudly is the only honest answer;
            // (b) idempotent replay of a suffix that starts after this
            // ALTER but before the later DROP that removed the table.
            // The WAL tells the two apart (see table_lifecycle_known).
            if crate::repl::apply::table_lifecycle_known(engine, table, 0, record_seq) {
                return Ok(());
            }
            return Err(Error::LogGap(format!(
                "ALTER_TABLE for unknown table {table:?}: no CREATE in this node's log"
            )));
        }
    };
    // Exclude MOVE across the apply/replay (tier-aware partition scans
    // and schema rewrites must not race a location switch). Acquired
    // before any commit guard inside publish_and_swap.
    let _layouts = engine.layout_guards_for_table(table);
    let cur = handle.schema_version();
    let new_version = expected_version + 1;
    // Index definitions follow the alter (DROP/RENAME/RETYPE
    // COLUMN): reconciled by column id before any handle swap
    // publishes, and re-run idempotently on complete replay, so
    // catalog, persisted `.indexes/` files, and the registry agree
    // on every node and a reopen never meets a stale definition.
    let retyped_ids: Vec<u32> = ops
        .iter()
        .filter_map(|op| match op {
            AlterOp::RetypeColumn { id, .. } => Some(*id),
            _ => None,
        })
        .collect();
    if cur == new_version {
        if handle.schema() == final_schema && handle.cluster_by() == final_cluster_by {
            let mut old_schema = handle.schema().to_vec();
            engine.adjust_indexes_for_alter(table, &mut old_schema, final_schema, &retyped_ids);
            // Idempotent-complete replay, finished PER PARTITION via
            // `publish_partition` (the same roll-forward the journal
            // recovery path uses). The catalog being at the final
            // version does NOT prove every partition is: a kill
            // between partition publishes (or a staged-flush failure
            // after the flips) leaves lagging partitions at the
            // expected version — or flipped but schema-pending —
            // while the catalog handle already carries the final
            // schema. Those partitions must be published here;
            // merely sweeping superseded generations strands them,
            // and the NEXT alter then fail-stops permanently on the
            // version mismatch. `publish_partition` is idempotent
            // per partition (already-final partitions redo only
            // attrs/tombstones/marker flush, flipped-pending ones
            // redo schema/attrs, expected-version ones build+flip),
            // so replaying it for every partition converges the
            // dictionary, `.schema`, `.layout` set and tombstones.
            if !handle.is_in_memory() {
                if let Backend::Disk { db } = engine.backend() {
                    // Heal every live generation's staged marker
                    // (fresh interner per marker) before any ctx
                    // snapshots a provisional base, and before the
                    // sweep below can delete a superseded generation.
                    flush_live_generation_alter_symbols(engine, table)?;
                    for (date, _) in scan_partitions(db.root(), table) {
                        handle.flush_disk_date(date)?;
                    }
                    handle.drop_disk_writers();
                    let spec = AlterSpec {
                        txid: _txid,
                        table: table.to_string(),
                        expected_version,
                        final_schema: final_schema.to_vec(),
                        final_cluster_by: final_cluster_by.map(str::to_string),
                        ops: ops.to_vec(),
                        target_version: None,
                    };
                    let ctx = AlterCtx::for_engine(engine);
                    let partitions = scan_partitions(db.root(), table);
                    for (date, part_root) in &partitions {
                        publish_partition(&ctx, &spec, handle.table_id(), part_root, *date, None)?;
                    }
                    // Durable before the sweep deletes the markers'
                    // generations, exactly as in `publish_and_swap`.
                    // A failure here (e.g. the staged `sym` fsync)
                    // propagates: the next replay re-runs this branch
                    // and completes the same publishes, so a node
                    // whose flush failed transiently converges on
                    // restart instead of wedging behind the others.
                    ctx.interner.flush_staged()?;
                    for (_, part_root) in &partitions {
                        let live = resolve_storage_dir(part_root);
                        if let Ok(rd) = fs::read_dir(part_root) {
                            for entry in rd.flatten() {
                                let path = entry.path();
                                let is_gen = path
                                    .file_name()
                                    .and_then(|n| n.to_str())
                                    .is_some_and(crate::partition::is_generation_name);
                                if is_gen && path != live {
                                    let _ = fs::remove_dir_all(&path);
                                }
                            }
                        }
                        sync_dir_best_effort(part_root);
                    }
                }
            }
            return Ok(()); // already applied (idempotent-complete)
        }
        return Err(Error::CorruptLog(format!(
            "ALTER_TABLE for {table:?} at version {new_version} does not match catalog schema"
        )));
    }
    if cur > new_version {
        return Ok(()); // superseded ancestor record
    }
    if cur < expected_version {
        return Err(Error::CorruptLog(format!(
            "ALTER_TABLE for {table:?} expected version {expected_version}, catalog is at {cur}"
        )));
    }
    // cur == expected_version: build + publish. Variable-tier
    // numeric columns are file pairs and are carried through the
    // generation build; a variable rewrite target still fails
    // cleanly in the build rather than dividing by a width of 0.
    let spec = AlterSpec {
        txid: _txid,
        table: table.to_string(),
        expected_version,
        final_schema: final_schema.to_vec(),
        final_cluster_by: final_cluster_by.map(str::to_string),
        ops: ops.to_vec(),
        target_version: None,
    };
    {
        let mut old_schema = handle.schema().to_vec();
        engine.adjust_indexes_for_alter(table, &mut old_schema, final_schema, &retyped_ids);
    }
    if handle.is_in_memory() {
        let ctx = AlterCtx::for_engine(engine);
        let mem = handle.mem_table_arc().expect("mem handle");
        let snapshot = mem.read().clone();
        let mem_symbols = engine
            .mem_symbols()
            .ok_or_else(|| Error::Unsupported("mem ALTER without a mem dictionary".into()))?;
        let new_partitions = transform_mem_partitions(
            &ctx,
            handle.schema(),
            final_schema,
            ops,
            &snapshot,
            &mem_symbols,
        )?;
        let new_mem = MemTable::from_partitions(final_schema, new_partitions);
        if ops
            .iter()
            .any(|op| matches!(op, AlterOp::ClearSortedCol { .. }))
        {
            new_mem.set_sorted_flags(false);
        }
        let pk_names = crate::sql::keyed::primary_key_names(
            final_schema,
            &crate::sql::keyed::primary_key_ids(handle.schema(), handle.primary_key())
                .unwrap_or_default(),
        );
        let new_handle = engine.make_table_handle_with_mem_pk_index(
            table.to_string(),
            final_schema.to_vec(),
            final_cluster_by.map(str::to_string),
            pk_names,
            handle.table_id(),
            new_version,
            Arc::new(new_mem),
            Some(handle.pk_index().clone()),
        )?;
        new_handle.set_enforcement_state(handle.enforcement());
        engine.swap_table_handle(table, new_handle);
        return Ok(());
    }
    // Same heal as the leader prebuild, on the apply path: a
    // restarted follower whose dictionary file lost the previous
    // ALTER's staged symbols (its record already applied, so it
    // is never replayed) re-flushes them from the live-generation
    // markers BEFORE this ALTER's ctx snapshots its provisional
    // base. Without this the base is short by the missing count
    // and the flush verification passes against the wrong base.
    flush_live_generation_alter_symbols(engine, table)?;
    // #397 Step 1c (ALTER hole — advice-424, plan "Open before Step
    // 1c"): certify the table's partitions BEFORE the schema rewrite
    // publishes. The checkpoint is scoped to dirty partitions; the
    // manifest writer captures lsn from the apply lock sample, which
    // at this point is still the pre-ALTER applied seq (the record's
    // seq lands in `applied_seq` only after this apply returns), and
    // it defers entirely during WAL replay (rule 6), so replaying
    // this very record certifies nothing. After a crash around the
    // publish, the surviving manifest's lsn covers every pre-ALTER
    // Append piece: boot piece-skip (§5.2 step 5) then skips those
    // pieces whole against the new schema instead of the
    // discard-or-refuse poison guard (seed 3019). WAL modes only —
    // the manifest programme covers WAL first (Step 0 decision);
    // no-WAL engines have no replication state and skip this.
    if let Some(state) = engine.replication() {
        if !state.replay_in_progress() {
            engine.checkpoint_applied()?;
        }
    }
    let ctx = AlterCtx::for_engine(engine);
    publish_and_swap(engine, &ctx, &spec, &handle)
}

/// Apply one `RENAME_TABLE` record (§4.8 existence-checked resume).
pub(crate) fn apply_rename_table_record(
    engine: &crate::Engine,
    _txid: u64,
    table_id: u64,
    old_name: &str,
    new_name: &str,
    record_seq: u64,
) -> Result<()> {
    let old_handle = engine.lookup_table(old_name).ok();
    let new_handle = engine.lookup_table(new_name).ok();
    // A missing/mismatched handle can be an idempotent replay of a
    // table the WAL proves this node created, or a genuine gap. The
    // same tie-breaker as the other schema records applies.
    let lifecycle_known = || {
        crate::repl::apply::table_lifecycle_known(engine, old_name, table_id, record_seq)
            || crate::repl::apply::table_lifecycle_known(engine, new_name, table_id, record_seq)
    };
    match (old_handle, new_handle) {
        (Some(oh), None) => {
            // A different id under old_name means this record's target
            // was renamed away and the name later reused; renaming that
            // handle would corrupt the newer table. Stale generations
            // are already skipped at the apply entry point via the
            // durable epoch map; this id check is a second guard.
            if table_id != 0 && oh.table_id() != 0 && oh.table_id() != table_id && lifecycle_known()
            {
                return Ok(());
            }
            if oh.is_in_memory() {
                fault_checkpoint(ALTER_FAULT_MID_RENAME)?;
            } else {
                let root = match engine.backend() {
                    Backend::Disk { db } => db.root().to_path_buf(),
                    Backend::Mem { .. } => unreachable!(),
                };
                // Layout guard before commit guard: MOVE must wait for
                // the tier-aware partition directory rename.
                let _layouts = engine.layout_guards_for_table(old_name);
                let _commit = oh.commit_guard();
                let _gate = oh.publish_write_guard();
                oh.drop_disk_writers();
                rename_table_fs(&root, old_name, new_name)?;
            }
            let new_handle = if let Some(mem) = oh.mem_table_arc() {
                engine.make_table_handle_with_mem_pk_index(
                    new_name.to_string(),
                    oh.schema().to_vec(),
                    oh.cluster_by().map(str::to_string),
                    oh.primary_key().to_vec(),
                    oh.table_id(),
                    oh.schema_version(),
                    mem,
                    Some(oh.pk_index().clone()),
                )?
            } else {
                engine.make_table_handle_cluster_versioned_unpersisted_pk_index(
                    new_name.to_string(),
                    oh.schema().to_vec(),
                    oh.cluster_by().map(str::to_string),
                    oh.primary_key().to_vec(),
                    oh.table_id(),
                    oh.schema_version(),
                    Some(oh.pk_index().clone()),
                )?
            };
            // A table rename does not rename its constraints in PostgreSQL:
            // `kr_pkey` stays `kr_pkey` after `ALTER TABLE kr RENAME TO x`.
            // The freshly built handle starts with an empty ConstraintStore,
            // so carry the old declared constraints over, retargeting only
            // the `table` field (the names, including generated ones like
            // `<old>_pkey`, are preserved verbatim).
            let mut carried: Vec<crate::sql::catalog_meta::TableConstraint> = oh
                .constraints()
                .into_iter()
                .map(|mut c| {
                    c.table = new_name.to_string();
                    c
                })
                .collect();
            // Keyed tables often have no stored constraint: the catalog view
            // generates `<table>_pkey` on the fly from `primary_key()`. Seed
            // it here using the OLD name so the generated name is preserved.
            if oh.is_keyed()
                && !carried.iter().any(|c| {
                    c.table == new_name
                        && c.kind == crate::sql::catalog_meta::ConstraintKind::PrimaryKey
                })
            {
                let mut pk = crate::sql::catalog_meta::TableConstraint::new(
                    oh.name(),
                    crate::sql::catalog_meta::ConstraintKind::PrimaryKey,
                    oh.primary_key().to_vec(),
                );
                pk.table = new_name.to_string();
                carried.push(pk);
            }
            if !carried.is_empty() {
                new_handle.set_constraints(carried);
            }
            new_handle.seed_visible_map(oh.visible_map_snapshot());
            new_handle.seed_deleted_map(oh.deleted_map_snapshot());
            // Constraint enforcement state is keyed by stable column ids
            // and must survive the handle swap just like the schema; the
            // sidecar file was renamed on disk above, so a restart would
            // restore it, but the live handle needs it immediately.
            new_handle.set_enforcement_state(oh.enforcement());
            // Subscription cursor horizon carries over the rename
            // (see `swap_table_handle`): without this a LIVE
            // resubscribe on the new name replays from seq 0.
            new_handle.advance_publish_seq(oh.publish_seq());
            if let Some(retired) = engine.remove_table(old_name) {
                retired.mark_retired();
            }
            engine.register_table(new_handle);
            Ok(())
        }
        (None, Some(nh)) => {
            // Already renamed (replay): verify identity when known and
            // resume the `.cluster` rename best-effort. A different id
            // here means new_name belongs to a later table and this
            // record's target was renamed then dropped — a replay
            // no-op, but a genuine gap must still fail loudly.
            if table_id != 0 && nh.table_id() != 0 && nh.table_id() != table_id {
                return if lifecycle_known() {
                    Ok(())
                } else {
                    Err(Error::LogGap(format!(
                        "RENAME_TABLE {old_name:?}->{new_name:?}: catalog id {} != record id \
                         {table_id} and no CREATE for this table in this node's log",
                        nh.table_id()
                    )))
                };
            }
            if !nh.is_in_memory() {
                if let Backend::Disk { db } = engine.backend() {
                    let _ = rename_cluster_file(db.root(), old_name, new_name);
                    let _ = rename_primary_key_file(db.root(), old_name, new_name);
                    let _ = crate::sql::constraints::rename_constraints_file(
                        db.root(),
                        old_name,
                        new_name,
                    );
                }
            }
            Ok(())
        }
        (Some(oh), Some(nh)) => {
            // Both names exist. This is always a replay: a live SQL
            // rename is preflighted to reject both-names. A stale
            // generation (name reused later) is skipped at the apply
            // entry point via the durable epoch map. If old_name now
            // holds a different table, it is a later generation —
            // keep both rather than deleting the newer handle.
            if table_id != 0 && oh.table_id() != 0 && oh.table_id() != table_id {
                return Ok(());
            }
            if table_id != 0 && nh.table_id() != 0 && nh.table_id() != table_id {
                return if lifecycle_known() {
                    Ok(())
                } else {
                    Err(Error::LogGap(format!(
                        "RENAME_TABLE {old_name:?}->{new_name:?}: both names exist with \
                         mismatched ids and no CREATE for this table in this node's log"
                    )))
                };
            }
            if !oh.is_in_memory() {
                let _layouts = engine.layout_guards_for_table(old_name);
                oh.drop_disk_writers();
                if let Backend::Disk { db } = engine.backend() {
                    let root = db.root().to_path_buf();
                    oh.remove_disk_partitions(&root)?;
                    let _ = fs::remove_file(root.join(format!(
                        "{}.cluster",
                        crate::types::column_file_name(old_name)
                    )));
                    let _ = fs::remove_file(root.join(format!(
                        "{}.primarykey",
                        crate::types::column_file_name(old_name)
                    )));
                    crate::sql::constraints::remove_constraints_file(&root, old_name);
                    sync_dir_best_effort(&root);
                }
            }
            if let Some(retired) = engine.remove_table(old_name) {
                retired.mark_retired();
            }
            Ok(())
        }
        (None, None) => {
            // Neither name exists. Two possibilities, with opposite
            // correct answers:
            //  * idempotent replay — the table was created, renamed and
            //    later dropped, and this committed record is being
            //    re-applied from an earlier log position. The post-rename
            //    state (no old name, no new name) already holds: no-op.
            //    Treating this as a fatal LogGap fail-stopped the Raft
            //    core of a healthy follower during the Raft soak (node3),
            //    leaving it in ServerState::Shutdown with its listeners
            //    alive and destroying quorum.
            //  * genuine gap — this node never saw the CREATE and has no
            //    snapshot. Silently ignoring it would keep the node
            //    alive but permanently divergent, which is worse than a
            //    loud failure.
            // The retained WAL is the tie-breaker; a forward SQL rename
            // of a missing table is rejected by preflight in exec.rs, so
            // this arm is only reached when applying a committed record.
            if crate::repl::apply::table_lifecycle_known(engine, old_name, table_id, record_seq)
                || crate::repl::apply::table_lifecycle_known(engine, new_name, table_id, record_seq)
            {
                Ok(())
            } else {
                Err(Error::LogGap(format!(
                    "RENAME_TABLE {old_name:?}->{new_name:?}: neither name exists \
                     and no CREATE for this table in this node's log"
                )))
            }
        }
    }
}
