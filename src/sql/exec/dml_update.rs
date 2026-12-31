use super::*;

// UPDATE deterministic pause point (mirrors the DELETE pause above):
// snapshot + holds in place, scan not started.
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_PAUSE_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_PAUSE_TABLE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_update_pause_for(table: &str) {
    UPDATE_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    UPDATE_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    *crate::lock(&UPDATE_PAUSE_TABLE) = Some(table.to_string());
    UPDATE_PAUSE_ARMED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn update_pause_reached() -> bool {
    UPDATE_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_update_pause() {
    UPDATE_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn update_pause_after_snapshot(cancel: Option<&CancelToken>, table: &str) {
    if !UPDATE_PAUSE_ARMED.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&UPDATE_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !UPDATE_PAUSE_ARMED.swap(false, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    UPDATE_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !UPDATE_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
        if check_token(cancel).is_err() {
            break;
        }
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    UPDATE_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn update_pause_after_snapshot(_cancel: Option<&CancelToken>, _table: &str) {}

// Post-journal pause (#382 round 15, DELETE twin): parks a standalone
// UPDATE after its journal marker is durable but before any pointer
// flip. Post-marker the statement is committed: poll release only.
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_JOURNAL_PAUSE_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_JOURNAL_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_JOURNAL_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_JOURNAL_PAUSE_TABLE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_update_pause_after_journal_for(table: &str) {
    UPDATE_JOURNAL_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    UPDATE_JOURNAL_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    *crate::lock(&UPDATE_JOURNAL_PAUSE_TABLE) = Some(table.to_string());
    UPDATE_JOURNAL_PAUSE_ARMED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn update_pause_after_journal_reached() -> bool {
    UPDATE_JOURNAL_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_update_pause_after_journal() {
    UPDATE_JOURNAL_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn update_pause_after_journal(table: &str) {
    if !UPDATE_JOURNAL_PAUSE_ARMED.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&UPDATE_JOURNAL_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !UPDATE_JOURNAL_PAUSE_ARMED.swap(false, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    UPDATE_JOURNAL_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !UPDATE_JOURNAL_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    UPDATE_JOURNAL_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn update_pause_after_journal(_table: &str) {}

// ---------------------------------------------------------------------------
// UPDATE crash-injection hooks (UPDATE design §6; mirrors DELETE §18).
// ---------------------------------------------------------------------------

/// Arm point: the replicated UPDATE's WAL commit marker is durable, but
/// apply (patch/pointer writes + publish) has not run. Restart replays.
pub const UPDATE_FAULT_AFTER_LOG: u32 = 1;
/// Arm point: before the replicated UPDATE logs anything.
pub const UPDATE_FAULT_BEFORE_LOG: u32 = 2;
/// Standalone: staging patch files durable, marker not written.
pub const UPDATE_FAULT_AFTER_STAGING: u32 = 3;
/// Standalone: journal record written, not yet fsynced.
pub const UPDATE_FAULT_BEFORE_JOURNAL_FSYNC: u32 = 4;
/// Standalone: marker fsynced, before any pointer flip.
pub const UPDATE_FAULT_AFTER_JOURNAL: u32 = 5;
/// Standalone: first pointer flipped, others pending.
pub const UPDATE_FAULT_BETWEEN_FLIPS: u32 = 6;
/// Standalone: all pointers flipped, in-memory map not swapped.
pub const UPDATE_FAULT_AFTER_FLIPS: u32 = 7;
/// Standalone: map swapped, journal not yet deleted.
pub const UPDATE_FAULT_AFTER_PUBLISH: u32 = 8;
/// Applied `UpdateCommit`: patch/pointer writes done, publish pending.
pub const UPDATE_FAULT_BEFORE_APPLY_PUBLISH: u32 = 9;

#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_FAULT_POINT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Arm a one-shot UPDATE fault (0 = disarms). Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn set_update_fault(point: u32) {
    UPDATE_FAULT_POINT.store(point, std::sync::atomic::Ordering::SeqCst);
}

/// Disarm any armed UPDATE fault. Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn update_fault_checkpoint_disarm() {
    UPDATE_FAULT_POINT.store(0, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn update_fault_checkpoint(point: u32) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        if UPDATE_FAULT_POINT.load(std::sync::atomic::Ordering::SeqCst) == point {
            UPDATE_FAULT_POINT.store(0, std::sync::atomic::Ordering::SeqCst);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected UPDATE fault at checkpoint {point}"),
            )));
        }
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    let _ = point;
    Ok(())
}

/// Post-marker faults surface as outcome-unknown (UPDATE design §6).
pub(crate) fn update_fault_after_marker(point: u32, txid: u64) -> Result<()> {
    update_fault_checkpoint(point).map_err(|e| {
        Error::OutcomeUnknown(format!(
            "UPDATE tx {txid} committed but was interrupted at checkpoint {point} ({e}); \
             recovery will complete the update on next open"
        ))
    })
}

struct StagedUpdateScan {
    pub(super) matched: Vec<u32>,
    pub(super) new_values: BTreeMap<usize, BTreeMap<u32, Value>>,
    old_columns: Vec<ColumnData>,
    pub(super) replacement: Vec<ColumnData>,
    pub(super) captured: Option<Vec<ColumnData>>,
}

/// Scan one staged-insert partition for an in-block UPDATE on a disk
/// table, evaluate SET assignments over its Mem rows, and build both the
/// rewritten staged column image and (when RETURNING is present) the
/// captured post-update row values.
fn scan_staged_update_partition(
    engine: &crate::Engine,
    handle: &TableHandle,
    schema: &[ColumnDef],
    cols: &[ColumnData],
    assignments: &[(usize, Expr)],
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    capture_cols: &BTreeSet<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
    batch: Option<&BatchConflictUpdate>,
) -> Result<Option<StagedUpdateScan>> {
    let n = cols.first().map_or(0, ColumnData::len);
    if n == 0 {
        return Ok(None);
    }
    let mem_cols = engine.staged_columns_to_mem(handle, cols.to_vec())?;
    let source = PartitionSource::Mem {
        columns: &mem_cols,
        row_count: n,
    };
    let mut matched: Vec<u32> = Vec::new();
    let mut new_values: BTreeMap<usize, BTreeMap<u32, Value>> = BTreeMap::new();
    let mut start = 0usize;
    // GENERATED recompute reads arbitrary source columns: widen to
    // every column when the table has generated columns (mirrors
    // execute_update); otherwise keep the narrow referenced set.
    let widen_all = !handle.enforcement().generated.is_empty();
    while start < n {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(n);
        let mut slices: Vec<Option<ChunkCol<'_>>> = (0..schema.len()).map(|_| None).collect();
        let slice_cols: Vec<usize> = if widen_all {
            (0..schema.len()).collect()
        } else {
            referenced_cols.iter().copied().collect()
        };
        for idx in slice_cols {
            let slice = source.column_slice(schema, idx)?;
            slices[idx] = Some(ChunkCol::Storage(sub_slice(slice, start..end)));
        }
        let chunk = ChunkView {
            slices,
            len: end - start,
            deleted: None,
            base_row: start,
            dict,
            now_ns,
        };
        let (matched_local, per_assignment): (Vec<usize>, Vec<(usize, Vec<Value>)>) =
            if let Some(batch) = batch {
                let phys: Vec<u32> = (start as u32..end as u32).collect();
                match batch_chunk_hits(batch, &chunk, schema, dict, &phys, &|_| false)? {
                    None => {
                        start = end;
                        continue;
                    }
                    Some((phys_matched, per_assignment)) => (
                        phys_matched
                            .iter()
                            .map(|p| (*p - start as u32) as usize)
                            .collect(),
                        per_assignment,
                    ),
                }
            } else {
                let tri = match where_expr {
                    None => vec![1i8; end - start],
                    Some(expr) => eval_tri(expr, &chunk)?,
                };
                let matched_local: Vec<usize> = tri
                    .iter()
                    .enumerate()
                    .filter(|(_, t)| **t == 1)
                    .map(|(i, _)| i)
                    .collect();
                if matched_local.is_empty() {
                    start = end;
                    continue;
                }
                let per_assignment = eval_update_assignments(
                    engine,
                    schema,
                    handle,
                    assignments,
                    &chunk,
                    &matched_local,
                    dict,
                    now_ns,
                )?;
                (matched_local, per_assignment)
            };
        let phys_matched: Vec<u32> = matched_local.iter().map(|&i| (start + i) as u32).collect();
        for (col_idx, values) in &per_assignment {
            let map = new_values.entry(*col_idx).or_default();
            for (&pos, v) in phys_matched.iter().zip(values.iter()) {
                map.insert(pos, v.clone());
            }
        }
        matched.extend(phys_matched);
        start = end;
    }
    if matched.is_empty() {
        return Ok(None);
    }
    let mut replacement = cols.to_vec();
    for (&col_idx, map) in &new_values {
        let def = &schema[col_idx];
        let slice = source.column_slice(schema, col_idx)?;
        let mut new_col = empty_like_column_data(&cols[col_idx]);
        for row in 0..n {
            let v = match map.get(&(row as u32)) {
                Some(v) => v.clone(),
                None => slice_value_at(slice, row, dict, def),
            };
            push_typed(&mut new_col, def, &RawScalar::from_value_for_def(&v, def))?;
        }
        replacement[col_idx] = new_col;
    }
    // Constraints x transactional DML: a staged UPDATE's post-rows in
    // an explicit block obey NOT NULL / CHECK exactly like a committed
    // UPDATE (validate_post_update), at statement time.
    if !handle.enforcement().is_empty() {
        let post_rows: Vec<Vec<Value>> = matched
            .iter()
            .map(|&pos| {
                schema
                    .iter()
                    .enumerate()
                    .map(|(i, def)| {
                        super::super::constraints::column_data_value_at(
                            &replacement[i],
                            def,
                            pos as usize,
                            dict,
                        )
                    })
                    .collect()
            })
            .collect();
        super::super::constraints::validate_post_update(
            engine, schema, handle, &post_rows, dict, now_ns,
        )?;
    }
    let captured = if capture_cols.is_empty() {
        None
    } else {
        let mut captured: Vec<ColumnData> = schema.iter().map(empty_column_for_def).collect();
        for &idx in capture_cols {
            let def = &schema[idx];
            let slice = source.column_slice(schema, idx)?;
            for &pos in &matched {
                let p = pos as usize;
                let v = match new_values.get(&idx).and_then(|m| m.get(&pos)) {
                    Some(v) => v.clone(),
                    None => slice_value_at(slice, p, dict, def),
                };
                push_typed(
                    &mut captured[idx],
                    def,
                    &RawScalar::from_value_for_def(&v, def),
                )?;
            }
        }
        Some(captured)
    };
    Ok(Some(StagedUpdateScan {
        matched,
        new_values,
        old_columns: cols.to_vec(),
        replacement,
        captured,
    }))
}

// ---------------------------------------------------------------------------
// UPDATE execution (UPDATE design §§2-8; mirrors DELETE §§5-8)
// ---------------------------------------------------------------------------

/// Documented hard cap on rows one `UPDATE... RETURNING` may
/// materialise (env `ESUYO_UPDATE_RETURNING_MAX_ROWS` overrides).
pub const UPDATE_RETURNING_MAX_ROWS: usize = 1_000_000;

pub fn update_returning_max_rows() -> usize {
    std::env::var("ESUYO_UPDATE_RETURNING_MAX_ROWS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(UPDATE_RETURNING_MAX_ROWS)
}

pub(crate) fn check_update_returning_limit(returning: &[ProjectionItem], rows: u64) -> Result<()> {
    if !returning.is_empty() && rows > update_returning_max_rows() as u64 {
        return Err(Error::ResultTooLarge(format!(
            "UPDATE ... RETURNING would return {rows} rows, above the \
             documented limit of {}; nothing was updated (narrow the \
             WHERE clause or omit RETURNING)",
            update_returning_max_rows()
        )));
    }
    Ok(())
}

fn update_final_result(returning_rows: Option<ResultSet>, rows_affected: u64) -> QueryResult {
    match returning_rows {
        Some(rs) => QueryResult::Rows(rs),
        None => QueryResult::Command {
            tag: "UPDATE".to_string(),
            rows_affected,
        },
    }
}

fn update_zero_result(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    returning: &[ProjectionItem],
    now_ns: i64,
) -> Result<QueryResult> {
    if returning.is_empty() {
        Ok(QueryResult::Command {
            tag: "UPDATE".to_string(),
            rows_affected: 0,
        })
    } else {
        Ok(QueryResult::Rows(empty_returning_result(
            engine, schema, returning, now_ns,
        )?))
    }
}

/// One partition's staged UPDATE successor: sparse `(col_idx,
/// positions, values)` merged over any predecessor overlay, ready for
/// the WAL `UpdateCommit` (replicated) or patch-file + journal commit
/// (standalone).
pub(super) struct StagedUpdate {
    pub(super) date: Date,
    pub(super) part_root: std::path::PathBuf,
    pub(super) gen_name: String,
    pub(super) layout: crate::partition::LayoutDesc,
    pub(super) snapshot_end: usize,
    /// Value-tier successor for the replicated `UpdateCommit`
    /// record; empty on the standalone path.
    pub(super) successor: Vec<(usize, Vec<u32>, ColumnData)>,
    /// Byte-tier successor patches for the standalone commit
    /// (predecessor cells reused verbatim); empty when replicated.
    successor_patches: Vec<crate::partition::UpdatedColumnPatch>,
    pub(super) prev_txid: Option<u64>,
    /// Predecessor DeletedPointer txid at scan time (advice-382b
    /// race A, UPDATE twin): the commit recheck compares BOTH
    /// pointers, so a concurrent DELETE flip after our snapshot
    /// fails us retryable instead of patching deleted rows.
    pub(super) prev_deleted_txid: Option<u64>,
}

/// Reject an explicit `NULL` into a serial column (mirrors INSERT's
/// not-null rule for `nextval` columns).
pub(super) fn check_update_serial_null(def: &ColumnDef, v: &Value) -> Result<()> {
    if matches!(def.default, Some(ColumnDefault::NextVal(_))) && matches!(v, Value::Null) {
        return Err(Error::NotNull(format!(
            "null value in column {:?} violates not-null constraint",
            def.name
        )));
    }
    Ok(())
}

/// Evaluate every SET expression over one chunk's matched rows:
/// returns, per target column, the new [`Value`]s aligned with
/// `matched_local`. `Expr::Default` resolves the column default per
/// row (serial allocation included). GENERATED ALWAYS AS (...) STORED
/// columns are recomputed here from the post-assignment row and
/// appended to the result, exactly like an assignment.
fn eval_update_assignments(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    handle: &TableHandle,
    assignments: &[(usize, Expr)],
    chunk: &ChunkView<'_>,
    matched_local: &[usize],
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<Vec<(usize, Vec<Value>)>> {
    let sequences = engine.sequences();
    let mut out: Vec<(usize, Vec<Value>)> = Vec::with_capacity(assignments.len());
    let generated_ids = handle.enforcement().generated_col_ids();
    for (col_idx, expr) in assignments {
        let def = &schema[*col_idx];
        // `SET <generated col> = DEFAULT` is accepted (execute_update
        // rejects any non-DEFAULT assignment) and means "recompute":
        // skip the assignment output so the recompute block below
        // appends exactly one fresh value per row. Emitting a NULL
        // output here would prepend a bogus assignment vector.
        if generated_ids.contains(&def.id) {
            continue;
        }
        let mut values = Vec::with_capacity(matched_local.len());
        if matches!(expr, Expr::Default) {
            // expression defaults (now, CURRENT_DATE, and
            // zone-sensitive literal defaults stored as expressions)
            // evaluate per row here too, with the assignment cast —
            // previously they silently produced NULL on UPDATE.
            let expr_default = {
                let state = handle.enforcement();
                if state.expr_defaults.iter().any(|(id, _)| *id == def.id) {
                    let compiled =
                        super::super::constraints::compile_enforcement(engine, schema, &state)?;
                    compiled.expr_defaults[*col_idx].clone()
                } else {
                    None
                }
            };
            for _ in matched_local {
                let scalar = resolve_default_scalar(schema, Some(&sequences), *col_idx)?;
                let v = match scalar {
                    Some(s) => raw_scalar_to_value(s),
                    None => match &expr_default {
                        Some(e) => convert_temporal_assignment(
                            &eval_row_default(e, dict, now_ns)?,
                            e.ty(),
                            def,
                        )
                        .into_owned(),
                        None => Value::Null,
                    },
                };
                check_update_serial_null(def, &v)?;
                values.push(v);
            }
        } else {
            let vector = eval_expr(expr, chunk)?;
            let src_ty = expr.ty();
            // Hoist the temporal assignment-cast decision out of the
            // per-row loop. The cast is a pure function of the
            // planned source type and the target column (the arms of
            // `convert_temporal_assignment`), so decide once per
            // assignment whether a row can need it at all:
            //
            // - `Skip`: the cast borrows every value unchanged. That
            //   is exact for a source outside {Timestamp, Date,
            //   TimestampTz} (no cast arm matches it) and for a
            //   TimestampTz source into a non-temporal column (every
            //   arm needs a timestamptz/date/time/timestamp target).
            // - `WallToUtc`: a plain TIMESTAMP or DATE source into a
            //   TIMESTAMPTZ column — the one arm that converts
            //   through the session zone. The zone is looked up once
            //   and the converted value memoised by input ns (one
            //   entry), so a constant SET expression converts once
            //   per chunk; varying inputs simply miss and convert
            //   exactly as before.
            // - `Generic`: every remaining temporal pairing, still
            //   applied through `convert_temporal_assignment`.
            //
            // Non-temporal runtime values (NULL, text, numbers)
            // borrow unchanged in every mode, and the NULL sentinel
            // passes through untouched, exactly as in the cast.
            #[derive(Clone, Copy, PartialEq)]
            enum TemporalMode {
                Skip,
                WallToUtc,
                Generic,
            }
            let mode = match src_ty {
                SqlType::Timestamp if def.is_timestamptz() => TemporalMode::WallToUtc,
                SqlType::Date if def.is_timestamptz() => TemporalMode::WallToUtc,
                SqlType::Timestamp | SqlType::Date => TemporalMode::Generic,
                SqlType::TimestampTz
                    if def.is_timestamptz()
                        || def.is_date()
                        || def.is_time()
                        || def.is_timestamp_column() =>
                {
                    TemporalMode::Generic
                }
                _ => TemporalMode::Skip,
            };
            // The serial NULL check can only fire for a serial
            // target column; decide that once too.
            let serial_null_check = matches!(def.default, Some(ColumnDefault::NextVal(_)));
            let zone = (mode == TemporalMode::WallToUtc).then(super::super::tz::current_zone);
            let temporal_ns = |value: &Value| match value {
                Value::Timestamp(ns)
                | Value::TimestampTz(ns)
                | Value::Date(ns)
                | Value::Time(ns) => Some(*ns),
                _ => None,
            };
            if let Some(scalar) = vector.const_scalar() {
                // A broadcast vector yields the same scalar on every
                // row: materialise and convert once, then clone the
                // result into each row's slot.
                let v = scalar.to_value(dict);
                if serial_null_check {
                    check_update_serial_null(def, &v)?;
                }
                let converted = match (mode, temporal_ns(&v)) {
                    (TemporalMode::WallToUtc, Some(ns)) if ns != TIMESTAMP_NULL => {
                        Value::TimestampTz(
                            zone.as_ref()
                                .expect("wall-to-utc mode holds the zone")
                                .wall_to_utc(ns),
                        )
                    }
                    (TemporalMode::Generic, Some(ns)) if ns != TIMESTAMP_NULL => {
                        convert_temporal_assignment(&v, src_ty, def).into_owned()
                    }
                    _ => v,
                };
                values = vec![converted; matched_local.len()];
            } else if mode == TemporalMode::Skip {
                for &li in matched_local {
                    let v = vector.get_scalar(li, dict).to_value(dict);
                    if serial_null_check {
                        check_update_serial_null(def, &v)?;
                    }
                    values.push(v);
                }
            } else if mode == TemporalMode::WallToUtc {
                let zone = zone.as_ref().expect("wall-to-utc mode holds the zone");
                // The sentinel doubles as "cache empty": it never
                // reaches the conversion branch below.
                let mut cache_ns = TIMESTAMP_NULL;
                let mut cache_value = Value::Null;
                for &li in matched_local {
                    let v = vector.get_scalar(li, dict).to_value(dict);
                    if serial_null_check {
                        check_update_serial_null(def, &v)?;
                    }
                    match temporal_ns(&v) {
                        Some(ns) if ns != TIMESTAMP_NULL => {
                            if ns == cache_ns {
                                values.push(cache_value.clone());
                            } else {
                                let converted = Value::TimestampTz(zone.wall_to_utc(ns));
                                cache_ns = ns;
                                cache_value = converted.clone();
                                values.push(converted);
                            }
                        }
                        _ => values.push(v),
                    }
                }
            } else {
                for &li in matched_local {
                    let v = vector.get_scalar(li, dict).to_value(dict);
                    if serial_null_check {
                        check_update_serial_null(def, &v)?;
                    }
                    let v = match temporal_ns(&v) {
                        Some(ns) if ns != TIMESTAMP_NULL => {
                            convert_temporal_assignment(&v, src_ty, def).into_owned()
                        }
                        _ => v,
                    };
                    values.push(v);
                }
            }
        }
        out.push((*col_idx, values));
    }
    if handle.enforcement().generated.is_empty() {
        return Ok(out);
    }
    // Recompute every generated column from the post-assignment row.
    // `referenced_cols` has been widened by the caller so every column
    // the generated expressions read is present in `chunk.slices`.
    let state = handle.enforcement();
    let compiled = super::super::constraints::compile_enforcement(engine, schema, &state)?;
    for (j, &li) in matched_local.iter().enumerate() {
        let mut row_values: Vec<Value> = (0..schema.len())
            .map(|i| match chunk.slices.get(i).and_then(|s| s.as_ref()) {
                Some(super::super::expr::ChunkCol::Storage(slice)) => {
                    slice_value_at(*slice, li, dict, &schema[i])
                }
                _ => Value::Null,
            })
            .collect();
        for (col_idx, values) in &out {
            if let Some(v) = values.get(j) {
                row_values[*col_idx] = v.clone();
            }
        }
        super::super::constraints::compute_generated_row(
            &compiled.generated,
            &mut row_values,
            dict,
            now_ns,
        )?;
        for (i, gen) in compiled.generated.iter().enumerate() {
            if gen.is_some() {
                // Initialise this generated column's output vector on
                // the first matched row, then append one value per row.
                if j == 0 {
                    out.push((i, Vec::with_capacity(matched_local.len())));
                }
                if let Some((_, values)) = out.iter_mut().find(|(idx, _)| *idx == i) {
                    // assignment cast from the generated
                    // expression's planned type, as for assignments.
                    let gen_ty = gen.as_ref().expect("checked is_some").0.ty();
                    let gv = convert_temporal_assignment(&row_values[i], gen_ty, &schema[i])
                        .into_owned();
                    values.push(gv);
                }
            }
        }
    }
    Ok(out)
}

/// Matched rows of one UPDATE scan, grouped by partition:
/// `(date, positions, col_idx -> row -> new value)`.
type UpdateMatchedByDate = Vec<(Date, Vec<u32>, BTreeMap<usize, BTreeMap<u32, Value>>)>;

/// One UPDATE chunk task's matched physical rows and, per assignment,
/// their new values (aligned with the positions).
pub(super) type UpdateTaskHits = Option<(Vec<u32>, Vec<(usize, Vec<Value>)>)>;

/// Per-partition output of an UPDATE scan, before commit staging.
struct UpdatePartitionScan {
    pub(super) date: Date,
    pub(super) part_root: std::path::PathBuf,
    pub(super) gen_name: String,
    pub(super) layout: crate::partition::LayoutDesc,
    pub(super) snapshot_end: usize,
    pub(super) successor: Vec<(usize, Vec<u32>, ColumnData)>,
    /// Byte-tier successor patches for the standalone commit
    /// (predecessor cells reused verbatim); empty when replicated.
    successor_patches: Vec<crate::partition::UpdatedColumnPatch>,
    pub(super) prev_txid: Option<u64>,
    pub(super) prev_deleted_txid: Option<u64>,
    pub(super) new_values: BTreeMap<usize, BTreeMap<u32, Value>>,
    pub(super) matched: Vec<u32>,
    skipped_ts: u64,
    skipped_index: u64,
}

/// Scan one partition for UPDATE. Partitions are independent (each owns
/// its snapshot, layout fence and predecessor overlay), so the caller
/// runs several of these in parallel and merges in date order.
fn scan_update_partition(
    engine: &crate::Engine,
    handle: &TableHandle,
    table: &str,
    date: Date,
    snap: &super::super::catalog::DiskSnapshot,
    schema: &[ColumnDef],
    assignments: &[(usize, Expr)],
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    cancel: Option<&CancelToken>,
    designated: Option<usize>,
    pruning: &Pruning,
    conjuncts: &[Expr],
    explicit_tx_active: bool,
    batch: Option<&BatchConflictUpdate>,
) -> Result<Option<UpdatePartitionScan>> {
    use crate::partition::{current_layout_desc, live_generation_name};

    let snapshot_end = snap.row_count;
    if snapshot_end == 0 {
        return Ok(None);
    }
    check_token(cancel)?;
    let part_root = snap.partition.path().to_path_buf();
    let gen_name = snap.partition.generation_name();
    let layout = current_layout_desc(&part_root)?;
    let prev_updated = snap.updated.clone();
    let prev_txid = prev_updated.as_ref().map(|s| s.txid);
    let deleted = snap.deleted.clone();

    // Replicated commits need the successor as typed `ColumnData`
    // for the WAL record (built from the decoded `Value` merge);
    // standalone commits merge predecessor patch bytes verbatim in
    // `successor_patches_standalone` below, so the predecessor is
    // never decoded to `Value` s. Explicit transactions always build
    // the typed successor over the overlay predecessor so a second
    // UPDATE in the same block merges cleanly and COMMIT can ship
    // portable values.
    let replicated = engine.replication().is_some() || explicit_tx_active;
    // Successor merge map seeded from the predecessor overlay
    // (replicated path only).
    let mut merged: BTreeMap<usize, BTreeMap<u32, Value>> = match (&prev_updated, replicated) {
        (Some(prev), true) => prev_patch_values(schema, prev, dict)?,
        _ => BTreeMap::new(),
    };
    let mut new_values: BTreeMap<usize, BTreeMap<u32, Value>> = BTreeMap::new();
    let mut matched: Vec<u32> = Vec::new();

    let source = PartitionSource::Disk {
        partition: &snap.partition,
        row_count: snapshot_end,
        deleted: None,
    };
    // Serial allocation (`DEFAULT` / `nextval`) is order-sensitive:
    // keep the original sequential evaluation so results are identical
    // to the pre-parallel executor. The legacy knob forces the same.
    let legacy = mutation_legacy_scan()
        || assignments.iter().any(|(_, e)| expr_uses_sequence(e))
        || where_expr.is_some_and(expr_uses_sequence);
    let use_index = !legacy && engine.use_attributes();
    let sel = mutation_selection(
        engine, handle, date, schema, &source, designated, pruning, conjuncts, dict, now_ns,
        use_index,
    );
    let (skipped_ts, skipped_index) = selection_skipped(snapshot_end, &sel);
    let tasks = mutation_tasks(&sel, snapshot_end);

    let scan_task = |task: &MutationTask<'_>| -> Result<UpdateTaskHits> {
        check_token(cancel)?;
        with_mutation_chunk(
            &source,
            schema,
            referenced_cols,
            &task.kind,
            dict,
            now_ns,
            |chunk, phys| {
                if let Some(batch) = batch {
                    return batch_chunk_hits(batch, chunk, schema, dict, phys, &|pos| {
                        deleted.as_ref().is_some_and(|d| d.is_deleted(pos as usize))
                    });
                }
                let tri = match where_expr {
                    None => vec![1i8; chunk.len],
                    Some(expr) => eval_tri_for_rows(expr, chunk, &|_| true)?,
                };
                let matched_local: Vec<usize> = tri
                    .iter()
                    .enumerate()
                    .filter(|(i, t)| {
                        **t == 1
                            && !deleted
                                .as_ref()
                                .is_some_and(|d| d.is_deleted(phys[*i] as usize))
                    })
                    .map(|(i, _)| i)
                    .collect();
                if matched_local.is_empty() {
                    return Ok(None);
                }
                let per_assignment = eval_update_assignments(
                    engine,
                    schema,
                    handle,
                    assignments,
                    chunk,
                    &matched_local,
                    dict,
                    now_ns,
                )?;
                let phys_matched: Vec<u32> = matched_local.iter().map(|&i| phys[i]).collect();
                Ok(Some((phys_matched, per_assignment)))
            },
        )
        .map_err(|e| {
            if live_generation_name(&part_root) == gen_name {
                e
            } else {
                Error::SchemaChanged(format!(
                    "table {table:?} partition {date} changed layout during UPDATE \
                     (a seal raced the scan); retry the statement"
                ))
            }
        })
    };
    let hits: Vec<UpdateTaskHits> = tasks.iter().map(scan_task).collect::<Result<Vec<_>>>()?;
    for (phys_matched, per_assignment) in hits.into_iter().flatten() {
        for (col_idx, values) in per_assignment {
            let col_new = new_values.entry(col_idx).or_default();
            let mut col_merged = if replicated {
                Some(merged.entry(col_idx).or_default())
            } else {
                None
            };
            for (&pos, v) in phys_matched.iter().zip(values.iter()) {
                col_new.insert(pos, v.clone());
                if let Some(col_merged) = col_merged.as_deref_mut() {
                    col_merged.insert(pos, v.clone());
                }
            }
        }
        matched.extend(phys_matched);
    }
    if matched.is_empty() {
        return Ok(None);
    }
    // Successor build validates every new value (push_typed) here,
    // pre-marker: a type/overflow error aborts the whole statement.
    // Replicated: typed successor over the decoded merge.
    // Standalone: byte merge over the predecessor patch cells (only
    // this statement's new values go through push_typed).
    let (successor, successor_patches) = if replicated {
        (
            successor_columns(schema, &merged, schema.len())?,
            Vec::new(),
        )
    } else {
        let new_successor = successor_columns(schema, &new_values, schema.len())?;
        let patches =
            successor_patches_standalone(engine, schema, prev_updated.as_deref(), new_successor)?;
        (Vec::new(), patches)
    };
    Ok(Some(UpdatePartitionScan {
        date,
        part_root,
        gen_name,
        layout,
        snapshot_end,
        successor,
        successor_patches,
        prev_txid,
        prev_deleted_txid: deleted.as_ref().map(|s| s.txid),
        new_values,
        matched,
        skipped_ts,
        skipped_index,
    }))
}

/// Execute `UPDATE` on a disk table (UPDATE design §§4-7). Mirrors
/// `execute_delete`: `delete_guard` serialises UPDATE vs UPDATE/DELETE,
/// the grouped snapshot pins `(row_count, deleted, updated)` per
/// partition, INSERT/COPY/SELECT flow throughout (rows appended past
/// `snapshot_end` survive untouched), and the commit is one marker —
/// a standalone `.tx/update-<txid>` journal after durable patch files,
/// or one WAL `UpdateCommit`. SET expressions evaluate over the
/// pre-update row (the snapshot's pinned overlay included); matched
/// rows exclude tombstoned positions. Any type/overflow error during
/// the scan or successor build aborts before the marker: nothing changes.
/// UNIQUE enforcement for one UPDATE statement (shared by the
/// disk and mem paths): `pairs` holds, per matched row, the old
/// and new values of `def`'s columns aligned to `def.columns`.
/// Live keys are scanned once into a multiset; matched rows' old
/// keys are subtracted first (so key swaps within one statement
/// are legal), then each new key must be absent — a present key
/// is 23505 and the statement stages nothing. NULL-component
/// old/new keys are exempt (NULLS DISTINCT).
fn enforce_unique_update(
    engine: &crate::Engine,
    handle: &TableHandle,
    def: &super::super::indexes::IndexDef,
    pairs: &[(Vec<Value>, Vec<Value>)],
) -> Result<()> {
    // Index-accelerated path when built (see indexes.rs); the
    // scan-based multiset check below is the not-ready fallback.
    if let Some(result) = super::super::indexes::update_unique_via_index(engine, handle, def, pairs)
    {
        return result;
    }
    let rows = super::super::keyed::scan_rows(engine, handle.name(), &def.columns)?;
    let proj: Vec<usize> = (0..def.columns.len()).collect();
    let mut counts: std::collections::HashMap<Vec<u8>, usize> =
        std::collections::HashMap::with_capacity(rows.len());
    for row in &rows {
        if super::super::indexes::has_null_component(row, &proj) {
            continue;
        }
        *counts
            .entry(super::super::keyed::encode_key(row, &proj))
            .or_insert(0) += 1;
    }
    let key_of = |vals: &[Value]| -> Option<Vec<u8>> {
        if vals.iter().any(|v| v.is_null()) {
            None
        } else {
            Some(super::super::keyed::encode_key(vals, &proj))
        }
    };
    for (old, _) in pairs {
        if let Some(k) = key_of(old) {
            if let Some(c) = counts.get_mut(&k) {
                *c -= 1;
                if *c == 0 {
                    counts.remove(&k);
                }
            }
        }
    }
    for (_, new) in pairs {
        if let Some(k) = key_of(new) {
            if counts.get(&k).copied().unwrap_or(0) > 0 {
                return Err(super::super::indexes::unique_violation_index(def));
            }
            *counts.entry(k).or_insert(0) += 1;
        }
    }
    Ok(())
}

pub(super) fn execute_update(
    engine: &crate::Engine,
    table: &str,
    assignments: &[(usize, Expr)],
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    returning: &[ProjectionItem],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
    batch: Option<&BatchConflictUpdate>,
) -> Result<QueryResult> {
    // #465 twin of `execute_delete`: a layout-only maintenance publish
    // racing the scan/commit recheck is retried internally against the
    // new layout (see `LAYOUT_RACE_MAX_RETRIES`); a real schema change
    // keeps the retryable error client-visible.
    let before = layout_race_identity(engine, table);
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let stats_before = stats.clone();
        match execute_update_once(
            engine,
            table,
            assignments,
            where_expr,
            referenced_cols,
            returning,
            dict,
            now_ns,
            stats,
            batch,
        ) {
            Err(Error::SchemaChanged(ref msg))
                if attempt <= LAYOUT_RACE_MAX_RETRIES
                    && schema_changed_is_layout_race(msg)
                    && layout_race_schema_unchanged(engine, table, &before) =>
            {
                *stats = stats_before;
                if let Some(token) = stats.cancel_token.as_deref() {
                    check_token(Some(token))?;
                }
                std::thread::sleep(std::time::Duration::from_millis(u64::from(attempt.min(8))));
                continue;
            }
            other => return other,
        }
    }
}

fn execute_update_once(
    engine: &crate::Engine,
    table: &str,
    assignments: &[(usize, Expr)],
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    returning: &[ProjectionItem],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
    batch: Option<&BatchConflictUpdate>,
) -> Result<QueryResult> {
    use crate::partition::{
        current_layout_desc, encode_updated_patches, live_generation_name, updated_patch_file_name,
        updated_patch_staging_name, UpdateJournalPartition, UpdatedColumnPatch, UpdatedPointer,
        UpdatedState,
    };

    let handle = engine.lookup_table(table)?;
    // A generated column cannot be assigned an explicit value
    // (PostgreSQL 428C9); `SET col = DEFAULT` recomputes it.
    {
        let state = handle.enforcement();
        if !state.generated.is_empty() {
            let schema = handle.schema();
            for (idx, expr) in assignments {
                let def = &schema[*idx];
                if state.generated.iter().any(|(id, _)| *id == def.id)
                    && !matches!(expr, Expr::Default)
                {
                    return Err(Error::GeneratedColumn(format!(
                        "cannot assign to generated column \"{}\"",
                        def.name
                    )));
                }
            }
        }
    }
    // Generated expressions read their source columns through the
    // chunk slices, so widen the referenced set to every column when
    // any generated column exists. Constraint-free tables keep the
    // original pruned set (no extra work).
    let expanded_refs: Option<BTreeSet<usize>> = if handle.enforcement().generated.is_empty() {
        None
    } else {
        let mut s = referenced_cols.clone();
        s.extend(0..handle.schema().len());
        Some(s)
    };
    let referenced_cols = expanded_refs.as_ref().unwrap_or(referenced_cols);
    if handle.is_in_memory() {
        return execute_update_mem(
            engine,
            &handle,
            table,
            assignments,
            where_expr,
            referenced_cols,
            returning,
            dict,
            now_ns,
            stats,
            batch,
        );
    }
    let schema = handle.schema();
    // Own the token so pruning counters can be recorded after the scan.
    let cancel_owned = stats.cancel_token.clone();
    let cancel = cancel_owned.as_deref();
    // Settle in-flight bg seal/vacuum jobs BEFORE the delete
    // guard (#348, parity with `execute_delete`): the old
    // unbounded wait under `_delete_lock` re-gathered jobs
    // scheduled while waiting, starving this UPDATE and the
    // writers queued behind it. Jobs scheduled after this
    // snapshot are fenced by the gen/layout commit recheck.
    if let Some(root) = engine.root() {
        // Cancellable settle (#382 round 8, DELETE twin): a
        // cancelled / statement-timed-out UPDATE abandons the
        // wait here, before the delete guard.
        crate::bg_seal::wait_inflight_settled_cancellable(root, &|| check_token(cancel))?;
        crate::bg_vacuum::wait_inflight_settled_cancellable(root, &|| check_token(cancel))?;
    }
    // Serialize UPDATE vs UPDATE/DELETE (§5.1); INSERT/COPY/SELECT never take it.
    // advice-382b §3 (DELETE twin): a non-keyed autocommit
    // standalone UPDATE that assigns no unique-indexed column
    // defers the guard to the commit closure (try-lock, recheck,
    // journal — a small constant number of syncs under it);
    // scan/stage/sync run unguarded, fenced by the dispatch
    // WriterUpdate lock (held for the whole statement) plus the
    // closure recheck of gen/layout and BOTH predecessor
    // pointers. #382 remainder (a): keyed tables and
    // unique-column assignments take the same bounded closure —
    // the delete guard is held continuously from the closure
    // recheck through the flips (and, on the manual-WAL path,
    // the pipelined apply + PK rebuild), which is the window
    // race B and the unique check fence; appends landing in the
    // guard-free scan/stage window are caught by the
    // both-pointer recheck (publishes) and, for unique-column
    // assignments, by a total-row-count append recheck that
    // fails the statement retryably pre-marker so uniqueness is
    // revalidated on the retry (see closure). Raft and
    // explicit-tx executions keep the early guard unchanged.
    let assigned_cols: BTreeSet<usize> = assignments.iter().map(|(c, _)| *c).collect();
    let explicit_tx_active = engine.explicit_tx_is_active_current();
    let assigns_unique_col = unique_index_defs(engine, handle.name()).iter().any(|def| {
        def.column_indexes(schema)
            .is_some_and(|cols| cols.iter().any(|c| assigned_cols.contains(c)))
    });
    // Deferred also on the manual-WAL leader path (DELETE twin):
    // presync unguarded, guard around the log+apply commit. Raft
    // cluster leaders keep the early guard (out of scope).
    let is_raft = engine
        .replication()
        .is_some_and(|state| state.is_raft_mode());
    // Keyed / unique-assigning: closure guard held through the
    // flips (+ finish on the manual path) — see decl comment.
    let fence_through_publish = handle.is_keyed() || assigns_unique_col;
    let deferred_guard = !explicit_tx_active && !is_raft;
    let _delete_lock = if deferred_guard {
        None
    } else {
        Some(handle.delete_guard(cancel)?)
    };
    check_token(cancel)?;
    let schema_version = handle.schema_version();
    let layout_generation = handle.layout_generation();
    let designated = handle.designated_ts_index();
    let capture_cols = returning_columns(returning);

    let pruning = prune_from_where(where_expr, designated, dict, now_ns);
    if pruning.unknown_symbol {
        return update_zero_result(engine, schema, returning, now_ns);
    }
    let staged_tx_partitions: Vec<(Date, Vec<ColumnData>)> = if explicit_tx_active {
        engine
            .explicit_tx_staged_columns_current(handle.name())
            .into_iter()
            .filter(|(d, _)| date_in_pruning(*d, &pruning))
            .collect()
    } else {
        Vec::new()
    };
    let dates: Vec<Date> = handle
        .list_dates()?
        .into_iter()
        .filter(|d| date_in_pruning(*d, &pruning))
        .collect();
    if dates.is_empty() && staged_tx_partitions.is_empty() {
        return update_zero_result(engine, schema, returning, now_ns);
    }
    // (Settle wait moved above `_delete_lock`, #348.)
    // N2: standalone UPDATE writes patch/pointer/journal files directly
    // into each touched partition; hold tier write guards for the dates
    // from before the snapshot through commit/GC. Replicated modes
    // leave the guards to apply (never across propose/apply waits).
    let _tier_guards = if engine.replication().is_none() {
        engine.tier_write_guards(dates.iter().copied())?
    } else {
        Vec::new()
    };
    let mut parts = Vec::with_capacity(dates.len());
    for (date, snap) in dates.iter().zip(handle.disk_snapshots_grouped(&dates)) {
        parts.push((*date, snap?));
    }
    let hold_dates: Vec<Date> = parts
        .iter()
        .filter(|(_, s)| s.row_count > 0)
        .map(|(d, _)| *d)
        .collect();
    for date in &hold_dates {
        handle.set_delete_hold(*date, true);
    }
    let _holds = DeleteHolds {
        handle: &handle,
        dates: hold_dates,
    };
    update_pause_after_snapshot(cancel, table);
    check_token(cancel)?;

    let txid = crate::Engine::new_tx_id();
    let mut staged: Vec<StagedUpdate> = Vec::new();
    // Per-partition matched positions + new values (RETURNING scatter).
    let mut matched_by_date: UpdateMatchedByDate = Vec::new();
    let mut total_matched: u64 = 0;

    // Partitions are independent (own snapshot, layout fence and
    // predecessor overlay), so scan them in parallel and merge the
    // per-partition results in date order. `ESUYO_MUTATION_LEGACY_SCAN`
    // keeps the old sequential full scan for differential tests.
    // Sequence-allocating expressions (SET... = DEFAULT / nextval,
    // or the same in WHERE) are order-sensitive across partitions
    // too: parallel scans would allocate serial values in
    // nondeterministic partition order, so they stay sequential here
    // exactly as scan_update_partition keeps them sequential (and
    // index-free) within a partition.
    let conjuncts = mutation_conjuncts(where_expr);
    let seq_sensitive = assignments.iter().any(|(_, e)| expr_uses_sequence(e))
        || where_expr.is_some_and(expr_uses_sequence);
    let parallel_parts = !mutation_legacy_scan() && !seq_sensitive && parts.len() > 1;
    // The session thread-local does not propagate into the parallel scan
    // pool; `explicit_tx_active` was resolved on this thread above.
    let scan_part = |(date, snap): &(Date, super::super::catalog::DiskSnapshot)| {
        scan_update_partition(
            engine,
            &handle,
            table,
            *date,
            snap,
            schema,
            assignments,
            where_expr,
            referenced_cols,
            dict,
            now_ns,
            cancel,
            designated,
            &pruning,
            &conjuncts,
            explicit_tx_active,
            batch,
        )
    };
    let scans: Vec<Result<Option<UpdatePartitionScan>>> = if parallel_parts {
        let stmt_ctx = super::super::stmt_context::StmtContext::capture();
        let run = || {
            parts
                .par_iter()
                .map(|part| {
                    let _ctx_guard = stmt_ctx.enter();
                    scan_part(part)
                })
                .collect::<Vec<_>>()
        };
        match delete_scan_pool_for_statement().0 {
            Some(pool) => pool.install(run),
            None => run(),
        }
    } else {
        parts.iter().map(scan_part).collect()
    };
    for scan in scans {
        let Some(scan) = scan? else {
            continue;
        };
        stats.rows_skipped_by_ts_search += scan.skipped_ts;
        stats.rows_skipped_by_group_index += scan.skipped_index;
        total_matched += scan.matched.len() as u64;
        staged.push(StagedUpdate {
            date: scan.date,
            part_root: scan.part_root,
            gen_name: scan.gen_name,
            layout: scan.layout,
            snapshot_end: scan.snapshot_end,
            successor: scan.successor,
            successor_patches: scan.successor_patches,
            prev_txid: scan.prev_txid,
            prev_deleted_txid: scan.prev_deleted_txid,
        });
        matched_by_date.push((scan.date, scan.matched, scan.new_values));
    }

    // In-block UPDATE also acts on rows this session staged with INSERT
    // (staged rows are not in the disk partition files yet). Rewriting
    // them mutates the session's staged buffer, not the disk overlay.
    let mut staged_tx_changes: Vec<(Date, Option<Vec<ColumnData>>)> = Vec::new();
    let mut staged_tx_updates: Vec<(Date, StagedUpdateScan)> = Vec::new();
    for (date, cols) in &staged_tx_partitions {
        check_token(cancel)?;
        let Some(scan) = scan_staged_update_partition(
            engine,
            &handle,
            schema,
            cols,
            assignments,
            where_expr,
            referenced_cols,
            &capture_cols,
            dict,
            now_ns,
            cancel,
            batch,
        )?
        else {
            continue;
        };
        total_matched += scan.matched.len() as u64;
        staged_tx_changes.push((*date, Some(scan.replacement.clone())));
        staged_tx_updates.push((*date, scan));
    }

    check_update_returning_limit(returning, total_matched)?;
    if total_matched == 0 {
        return update_zero_result(engine, schema, returning, now_ns);
    }
    check_token(cancel)?;

    // NOT NULL / CHECK validation of the post-update rows (before
    // anything is staged). Constraint-free tables skip this block.
    if !handle.enforcement().is_empty() {
        let mut post_rows: Vec<Vec<Value>> = Vec::new();
        for (date, positions, new_values) in &matched_by_date {
            let Some((_, snap)) = parts.iter().find(|(d, _)| d == date) else {
                continue;
            };
            let snapshot_end = staged
                .iter()
                .find(|s| s.date == *date)
                .map_or(snap.row_count, |s| s.snapshot_end);
            let source = PartitionSource::Disk {
                partition: &snap.partition,
                row_count: snapshot_end,
                deleted: None,
            };
            let slices: Vec<ColumnSlice<'_>> = (0..schema.len())
                .map(|i| source.column_slice(schema, i))
                .collect::<Result<_>>()?;
            for &pos in positions {
                let mut row: Vec<Value> = Vec::with_capacity(schema.len());
                for (idx, def) in schema.iter().enumerate() {
                    row.push(
                        new_values
                            .get(&idx)
                            .and_then(|m| m.get(&pos))
                            .cloned()
                            .unwrap_or_else(|| {
                                slice_value_at(slices[idx], pos as usize, dict, def)
                            }),
                    );
                }
                post_rows.push(row);
            }
        }
        super::super::constraints::validate_post_update(
            engine, schema, &handle, &post_rows, dict, now_ns,
        )?;
    }

    // UNIQUE secondary-index enforcement, before anything is
    // staged: old keys from the pinned snapshots, new keys with
    // assignments applied (unassigned indexed columns keep their
    // old value). The delete lock held since statement start
    // fences concurrent writers for the check+commit window.
    for def in unique_index_defs(engine, handle.name()) {
        let Some(col_idxs) = def.column_indexes(schema) else {
            continue;
        };
        let mut pairs: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
        for (date, positions, new_values) in &matched_by_date {
            let Some((_, snap)) = parts.iter().find(|(d, _)| d == date) else {
                continue;
            };
            let snapshot_end = staged
                .iter()
                .find(|s| s.date == *date)
                .map_or(snap.row_count, |s| s.snapshot_end);
            let source = PartitionSource::Disk {
                partition: &snap.partition,
                row_count: snapshot_end,
                deleted: None,
            };
            let mut slices: Vec<ColumnSlice<'_>> = Vec::with_capacity(col_idxs.len());
            for &idx in &col_idxs {
                slices.push(source.column_slice(schema, idx)?);
            }
            for &pos in positions {
                let mut old: Vec<Value> = Vec::with_capacity(col_idxs.len());
                let mut new: Vec<Value> = Vec::with_capacity(col_idxs.len());
                for (slot, &idx) in col_idxs.iter().enumerate() {
                    let old_v = slice_value_at(slices[slot], pos as usize, dict, &schema[idx]);
                    let new_v = new_values
                        .get(&idx)
                        .and_then(|m| m.get(&pos))
                        .cloned()
                        .unwrap_or_else(|| old_v.clone());
                    old.push(old_v);
                    new.push(new_v);
                }
                pairs.push((old, new));
            }
        }
        for (_, scan) in &staged_tx_updates {
            let mem_cols = engine.staged_columns_to_mem(&handle, scan.old_columns.clone())?;
            let row_count = mem_cols.first().map_or(0, |c| c.len());
            let source = PartitionSource::Mem {
                columns: &mem_cols,
                row_count,
            };
            let mut slices: Vec<ColumnSlice<'_>> = Vec::with_capacity(col_idxs.len());
            for &idx in &col_idxs {
                slices.push(source.column_slice(schema, idx)?);
            }
            for &pos in &scan.matched {
                let mut old: Vec<Value> = Vec::with_capacity(col_idxs.len());
                let mut new: Vec<Value> = Vec::with_capacity(col_idxs.len());
                for (slot, &idx) in col_idxs.iter().enumerate() {
                    let old_v = slice_value_at(slices[slot], pos as usize, dict, &schema[idx]);
                    let new_v = scan
                        .new_values
                        .get(&idx)
                        .and_then(|m| m.get(&pos))
                        .cloned()
                        .unwrap_or_else(|| old_v.clone());
                    old.push(old_v);
                    new.push(new_v);
                }
                pairs.push((old, new));
            }
        }
        enforce_unique_update(engine, &handle, &def, &pairs)?;
    }

    // RETURNING capture: old row values from the pinned snapshot,
    // assigned columns scattered with their new values (PostgreSQL:
    // RETURNING sees the post-update row).
    let mut update_returning_rows: Option<ResultSet> = None;
    if !returning.is_empty() {
        let mut captured: Vec<ColumnData> = schema.iter().map(empty_column_for_def).collect();
        for (date, snap) in &parts {
            let Some((_, positions, new_values)) =
                matched_by_date.iter().find(|(d, _, _)| d == date)
            else {
                continue;
            };
            let staged_part = staged.iter().find(|s| s.date == *date);
            let snapshot_end = staged_part.map_or(snap.row_count, |s| s.snapshot_end);
            check_token(cancel)?;
            let source = PartitionSource::Disk {
                partition: &snap.partition,
                row_count: snapshot_end,
                deleted: None,
            };
            for &idx in &capture_cols {
                let def = &schema[idx];
                let slice = source.column_slice(schema, idx).map_err(|e| {
                    if live_generation_name(snap.partition.path())
                        == snap.partition.generation_name()
                    {
                        e
                    } else {
                        Error::SchemaChanged(format!(
                            "table {table:?} partition {date} changed layout during UPDATE; \
                             retry the statement"
                        ))
                    }
                })?;
                for &pos in positions {
                    let v = match new_values.get(&idx).and_then(|m| m.get(&pos)) {
                        Some(v) => v.clone(),
                        None => slice_value_at(slice, pos as usize, dict, def),
                    };
                    push_typed(
                        &mut captured[idx],
                        def,
                        &RawScalar::from_value_for_def(&v, def),
                    )?;
                }
            }
        }
        for (_, scan) in &staged_tx_updates {
            if let Some(caps) = &scan.captured {
                for &idx in &capture_cols {
                    extend_column_data(&mut captured[idx], &caps[idx]);
                }
            }
        }
        // RETURNING must resolve brand-new symbols now, but successor
        // interning otherwise happens at commit. Resolution by engine
        // kind (no single rule is correct on all engines):
        // - replicated explicit-tx block: intern the captured strings
        //   into the block's detached arena and resolve through its
        //   dual snapshot (the live dictionary must not gain
        //   execution-time ids; see `explicit_tx_dict_ids`).
        // - replicated autocommit: resolve through a detached overlay
        //   snapshot WITHOUT live interning (execution-time live ids
        //   would precede the commit record's log position and diverge
        //   node dictionaries — the same hazard avoided in
        //   `publish_captured_successors`).
        // - standalone: intern captured strings live first (append-only;
        //   WAL records carry strings, commit re-interns to same ids).
        update_returning_rows = Some(
            if engine.explicit_tx_is_active_current() && engine.replication().is_some() {
                let sid = super::super::sequences::current_session_id();
                for col in &captured {
                    if matches!(col, ColumnData::SymbolStr(_)) {
                        let _ = engine.explicit_tx_dict_ids(sid, col)?;
                    }
                }
                match engine.explicit_tx_staged_snapshot(sid) {
                    Some(snap) => returning_result_in(
                        engine,
                        schema,
                        returning,
                        &captured,
                        total_matched as usize,
                        now_ns,
                        &snap,
                    )?,
                    None => returning_result(
                        engine,
                        schema,
                        returning,
                        &captured,
                        total_matched as usize,
                        now_ns,
                    )?,
                }
            } else if engine.replication().is_some() {
                let mut strings: Vec<String> = Vec::new();
                for col in &captured {
                    if let ColumnData::SymbolStr(values) = col {
                        for v in values.iter().flatten() {
                            strings.push(v.clone());
                        }
                    }
                }
                let snap = engine.symbol_snapshot_with_overlay(&strings);
                returning_result_in(
                    engine,
                    schema,
                    returning,
                    &captured,
                    total_matched as usize,
                    now_ns,
                    &snap,
                )?
            } else {
                for (def, col) in schema.iter().zip(captured.iter()) {
                    let _ = intern_successor_symbols(engine, def, col)?;
                }
                returning_result(
                    engine,
                    schema,
                    returning,
                    &captured,
                    total_matched as usize,
                    now_ns,
                )?
            },
        );
    }

    // Explicit transaction block: encode the absolute successor
    // patches into a synthetic UpdatedState and stage them in the
    // session overlay; no file, journal, or WAL write happens until
    // COMMIT.
    if engine.explicit_tx_is_active_current() {
        let sid = super::super::sequences::current_session_id();
        let mut items = Vec::with_capacity(staged.len());
        for s in &staged {
            let mut patches: Vec<UpdatedColumnPatch> = if s.successor_patches.is_empty() {
                Vec::with_capacity(s.successor.len())
            } else {
                s.successor_patches.clone()
            };
            if s.successor_patches.is_empty() {
                for (col_idx, positions, values) in &s.successor {
                    let def = &schema[*col_idx];
                    // Replicated blocks: encode cells with detached
                    // tx-dictionary ids (frozen base + tx arena), never
                    // live ids assigned at execution time — the commit
                    // record ships typed strings and apply interns
                    // them in log order on every node, so live
                    // interning here would diverge node dictionaries.
                    let symbol_ids = if engine.replication().is_some() {
                        match engine.explicit_tx_dict_ids(sid, values)? {
                            Some(ids) => Some(ids),
                            None => intern_successor_symbols(engine, def, values)?,
                        }
                    } else {
                        intern_successor_symbols(engine, def, values)?
                    };
                    let (width, cells) = crate::partition::patch_cells_from_values(
                        def,
                        values,
                        symbol_ids.as_deref(),
                    )?;
                    patches.push(UpdatedColumnPatch::new(
                        def.name.clone(),
                        width,
                        positions.clone(),
                        cells,
                    ));
                }
            }
            let bytes = encode_updated_patches(&patches);
            let pointer = UpdatedPointer::from_patches(
                txid,
                s.gen_name.clone(),
                s.layout,
                s.snapshot_end as u64,
                &patches,
                &bytes,
            );
            let state = UpdatedState::from_validated(&pointer, patches);
            let typed = s
                .successor
                .iter()
                .map(|(col_idx, positions, values)| {
                    (
                        schema[*col_idx].name.clone(),
                        positions.clone(),
                        values.clone(),
                    )
                })
                .collect();
            items.push(crate::sql::explicit_tx::DiskUpdateStage {
                date: s.date,
                state: Arc::new(state),
                gen_name: s.gen_name.clone(),
                layout: s.layout,
                base_txid: s.prev_txid,
                typed,
            });
        }
        if !items.is_empty() {
            engine.explicit_tx_stage_disk_updates(
                sid,
                &handle.name().to_ascii_lowercase(),
                schema_version,
                items,
            )?;
        }
        engine.explicit_tx_replace_staged_partitions_current(handle.name(), staged_tx_changes)?;
        return Ok(update_final_result(update_returning_rows, total_matched));
    }

    // Replicated: one UpdateCommit is the marker; apply owns the files.
    if engine.replication().is_some() {
        if deferred_guard {
            // advice-382b §3 on the manual-WAL leader path (DELETE
            // twin): presync before the delete guard. The guard is
            // taken inside the commit around the marker append
            // only (recheck + no-wait append under barrier+repl
            // lock); the fsync WAIT + apply run off-guard through
            // the pipeline finish — a small constant ring of syncs
            // under the guard, not the whole log+apply (#382
            // follow-up). The recheck under barrier+repl lock
            // fences presync races.
            presync_update_replicated(engine, &handle, &staged)?;
            // Unique-assigning statements revalidate by append
            // detection in the commit recheck (#382 remainder
            // (a)): expected total = snapshot row counts summed
            // over every scanned partition at scan time.
            let unique_expected_total = assigns_unique_col
                .then(|| parts.iter().map(|(_, snap)| snap.row_count as u64).sum());
            commit_update_replicated_after_presync(
                engine,
                &handle,
                table,
                &staged,
                txid,
                schema_version,
                layout_generation,
                now_ns,
                total_matched,
                cancel,
                Some(&handle),
                fence_through_publish,
                unique_expected_total,
            )?;
        } else {
            let unique_expected_total = assigns_unique_col
                .then(|| parts.iter().map(|(_, snap)| snap.row_count as u64).sum());
            commit_update_replicated(
                engine,
                &handle,
                table,
                &staged,
                txid,
                schema_version,
                layout_generation,
                now_ns,
                total_matched,
                cancel,
                unique_expected_total,
            )?;
        }
        // Record applied on this leader: committed for the touch
        // epilogue (entry.rs), as at the standalone marker.
        super::entry::note_statement_committed_publish();
        return Ok(update_final_result(update_returning_rows, total_matched));
    }

    // Standalone: patch files durable before the journal marker (§6.2).
    struct StagedFiles {
        pointer: UpdatedPointer,
        state: UpdatedState,
        part_root: std::path::PathBuf,
        prev_txid: Option<u64>,
        // Encoded patch image (kept for re-staging inside the flip
        // window if a concurrent sweep took the staging `.tmp`;
        // #435 round 2).
        bytes: Vec<u8>,
    }
    let mut staged_files: Vec<StagedFiles> = Vec::with_capacity(staged.len());
    let cleanup_files = |staged_files: &[StagedFiles], staged: &[StagedUpdate]| {
        for s in staged_files {
            let _ = std::fs::remove_file(s.part_root.join(updated_patch_file_name(txid)));
            let _ = std::fs::remove_file(s.part_root.join(updated_patch_staging_name(txid)));
        }
        for s in staged.iter().skip(staged_files.len()) {
            let _ = std::fs::remove_file(s.part_root.join(updated_patch_file_name(txid)));
            let _ = std::fs::remove_file(s.part_root.join(updated_patch_staging_name(txid)));
        }
    };
    // F7 ordering (see the DELETE twin): sync live column files
    // before patch/pointer files become durable.
    for s in &staged {
        handle.flush_disk_date(s.date)?;
    }
    // #382 round 10: partitions are independent; sync them side by
    // side (still all before any patch/pointer byte lands).
    crate::partition::fan_out(
        crate::partition::PARTITION_WIDTH,
        staged.iter().collect::<Vec<_>>(),
        |s: &StagedUpdate| crate::partition::sync_live_partition(&s.part_root, schema),
    )?;
    for s in &staged {
        // Byte-merged successor patches (the normal standalone
        // path); the typed successor is only a defensive fallback.
        let mut patches: Vec<UpdatedColumnPatch> = if s.successor_patches.is_empty() {
            Vec::with_capacity(s.successor.len())
        } else {
            s.successor_patches.clone()
        };
        if s.successor_patches.is_empty() {
            for (col_idx, positions, values) in &s.successor {
                let def = &schema[*col_idx];
                let symbol_ids = intern_successor_symbols(engine, def, values)?;
                let (width, cells) =
                    crate::partition::patch_cells_from_values(def, values, symbol_ids.as_deref())?;
                patches.push(UpdatedColumnPatch::new(
                    def.name.clone(),
                    width,
                    positions.clone(),
                    cells,
                ));
            }
        }
        let bytes = encode_updated_patches(&patches);
        let pointer = UpdatedPointer::from_patches(
            txid,
            s.gen_name.clone(),
            s.layout,
            s.snapshot_end as u64,
            &patches,
            &bytes,
        );
        staged_files.push(StagedFiles {
            state: UpdatedState::from_validated(&pointer, patches),
            pointer,
            part_root: s.part_root.clone(),
            prev_txid: s.prev_txid,
            bytes,
        });
    }
    // Stage the patch files (`.tmp` + fsync + dir sync) outside
    // the commit closure (#435 round 2, DELETE twin), fanned out
    // per partition (#382 round 15): patch encoding above stays
    // sequential (symbol interning order), the independent
    // staging fsyncs run side by side. Only the rename -> flip
    // window runs under the writer guards below.
    if let Err(e) = crate::partition::fan_out(
        crate::partition::PARTITION_WIDTH,
        staged_files.iter().collect::<Vec<_>>(),
        |f: &StagedFiles| {
            crate::partition::stage_updated_patch_file(&f.part_root, txid, &f.bytes)?;
            Ok(())
        },
    ) {
        cleanup_files(&staged_files, &staged);
        return Err(e);
    }
    if let Err(e) = update_fault_checkpoint(UPDATE_FAULT_AFTER_STAGING) {
        cleanup_files(&staged_files, &staged);
        return Err(e);
    }
    // Pre-resolve writer-guard entries outside the commit closure
    // (DELETE twin, #435 round 2 speed).
    let mut guard_roots: Vec<std::path::PathBuf> =
        staged_files.iter().map(|f| f.part_root.clone()).collect();
    guard_roots.sort();
    guard_roots.dedup();
    let guard_entries: Vec<_> = guard_roots
        .iter()
        .map(|r| crate::partition::writer_guard_entry(r))
        .collect();

    let root = engine_disk_root(engine)
        .ok_or_else(|| Error::Unsupported("UPDATE requires a disk-backed engine".to_string()))?;
    let table_name = handle.name().to_string();
    let mut marker_durable = false;
    // #382 round 15 (DELETE twin): seal_publish + every staged
    // partition's writer guard are taken before the recheck and
    // carried through the flips; the delete and commit guards
    // end at the durable journal marker. See execute_delete for
    // the fence rationale and lock-order audit.
    let commit_outcome: Result<()> = (|| {
        // advice-382b §3 step 3 (DELETE twin): deferred path
        // try-locks every guard and retries holding nothing;
        // early-guard path keeps the blocking cancellable acquires.
        let (mut _delete_try, _commit, _seal_pub, _writer_guards) = if deferred_guard {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                let attempt = (|| {
                    let d = handle.try_delete_guard()?;
                    let c = handle.try_commit_guard()?;
                    let s = crate::cluster::try_seal_publish_guard()?;
                    let mut ws = Vec::with_capacity(guard_entries.len());
                    for e in &guard_entries {
                        ws.push(e.mutex.try_lock()?);
                    }
                    Some((d, c, s, ws))
                })();
                if let Some((d, c, s, ws)) = attempt {
                    break (Some(d), c, s, ws);
                }
                check_token(cancel)?;
                if std::time::Instant::now() >= deadline {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} changed during UPDATE; retry the statement"
                    )));
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        } else {
            // Cancellable commit-guard wait (#382 round 8, DELETE twin).
            let c = handle.commit_guard_cancellable(cancel)?;
            let s = crate::cluster::seal_publish_guard();
            let ws: Vec<_> = guard_entries.iter().map(|e| e.mutex.lock()).collect();
            (None, c, s, ws)
        };
        if handle.is_retired()
            || !engine
                .lookup_table(table)
                .is_ok_and(|h| Arc::ptr_eq(&h, &handle))
        {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} changed during UPDATE; retry the statement"
            )));
        }
        if handle.schema_version() != schema_version {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} is at schema version {} (expected {schema_version}); \
                 retry the statement",
                handle.schema_version()
            )));
        }
        if handle.layout_generation() != layout_generation {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} was truncated during UPDATE; retry the statement"
            )));
        }
        for (i, s) in staged.iter().enumerate() {
            let gen_now = live_generation_name(&s.part_root);
            let layout_now = current_layout_desc(&s.part_root)?;
            if gen_now != s.gen_name || layout_now != s.layout {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed layout during UPDATE \
                     (seal/ALTER raced the scan); retry the statement",
                    s.date
                )));
            }
            let current = UpdatedPointer::read_from(&s.part_root)?;
            if current.map(|p| p.txid) != s.prev_txid {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed during UPDATE; retry the statement",
                    s.date
                )));
            }
            // advice-382b race A (UPDATE twin): a concurrent
            // DELETE flip after our snapshot also fails us here.
            let current_del = crate::partition::DeletedPointer::read_from(&s.part_root)?;
            if current_del.map(|p| p.txid) != s.prev_deleted_txid {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed during UPDATE; retry the statement",
                    s.date
                )));
            }
            let _ = i;
        }
        // Unique-column assignments (#382 remainder (a)): the
        // stage-time uniqueness enforcement is valid against the
        // live set it scanned; the only invisible delta since is
        // appends (publishes fail the pointer rechecks above,
        // layout moves fail gen/seal_pub). Any append since the
        // snapshot totals fails retryably here, pre-marker, so
        // the retry revalidates against the grown table — never
        // two equal unique keys. (Conservative: an irrelevant
        // append also retries; correctness over liveness under
        // insert-heavy load, documented in the report.)
        if assigns_unique_col {
            let expected: u64 = parts.iter().map(|(_, snap)| snap.row_count as u64).sum();
            let mut now_total: u64 = 0;
            for d in handle.list_dates()? {
                now_total += handle.physical_row_count_for_date(d)? as u64;
            }
            if now_total != expected {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} grew during UPDATE; retry the statement \
                     (unique revalidation)"
                )));
            }
        }
        check_token(cancel)?;
        let tx_dir = root.join(".tx");
        crate::partition::create_dir_all_synced(&tx_dir)?;
        let journal_path = tx_dir.join(format!("update-{txid}"));
        let journal_parts: Vec<UpdateJournalPartition> = staged_files
            .iter()
            .zip(staged.iter())
            .map(|(f, s)| UpdateJournalPartition {
                date: s.date,
                pointer: f.pointer.clone(),
            })
            .collect();
        {
            let mut f = std::fs::File::create(&journal_path)?;
            crate::partition::journal_append_record(
                &mut f,
                &crate::partition::journal_encode_update_commit(
                    txid,
                    &table_name,
                    schema_version,
                    now_ns,
                    &journal_parts,
                ),
            )?;
            update_fault_checkpoint(UPDATE_FAULT_BEFORE_JOURNAL_FSYNC)?;
            f.sync_all()?;
        }
        marker_durable = true;
        // Point of no return for the touch epilogue (entry.rs):
        // a racing DDL invalidation from here on is serial-after
        // this commit, not a retryable SchemaChanged.
        super::entry::note_statement_committed_publish();
        crate::partition::sync_dir(&tx_dir).map_err(|e| {
            Error::OutcomeUnknown(format!(
                "UPDATE tx {txid} committed but syncing its journal directory \
                 failed ({e}); recovery will complete the update on next open"
            ))
        })?;
        update_fault_after_marker(UPDATE_FAULT_AFTER_JOURNAL, txid)?;
        // Marker durable (DELETE twin, advice-382b §3): deferred
        // closure holds end here — except keyed / unique-assigning
        // statements (`fence_through_publish`, #382 remainder (a)),
        // whose closure delete guard stays held through the flips
        // (race B), dropping at the end of this closure. The
        // dispatch WriterUpdate lock is NOT released here — held
        // for the whole statement (races A/C); see execute_delete.
        if !fence_through_publish {
            drop(_delete_try.take());
        }
        drop(_commit);
        update_pause_after_journal(table);
        // Rename staged patch files + flip pointers, fanned out
        // per partition under its writer guard (held by this
        // thread since the recheck, DELETE twin). Every flip is
        // attempted; the first error in item order wins.
        let flip_items: Vec<(usize, &StagedFiles)> = staged_files.iter().enumerate().collect();
        crate::partition::fan_out(
            crate::partition::PARTITION_WIDTH,
            flip_items,
            |(i, f): (usize, &StagedFiles)| {
                crate::partition::publish_staged_updated_patch_file(&f.part_root, txid, &f.bytes)
                    .map_err(|e| {
                    Error::OutcomeUnknown(format!(
                        "UPDATE tx {txid} committed but publishing patch file for \
                             partition failed ({e}); recovery will complete the \
                             update on next open"
                    ))
                })?;
                f.pointer.write_atomic(&f.part_root).map_err(|e| {
                    Error::OutcomeUnknown(format!(
                        "UPDATE tx {txid} committed but publishing patches for \
                         partition failed ({e}); recovery will complete the \
                         update on next open"
                    ))
                })?;
                if i == 0 && staged_files.len() > 1 {
                    update_fault_after_marker(UPDATE_FAULT_BETWEEN_FLIPS, txid)?;
                }
                Ok(())
            },
        )?;
        update_fault_after_marker(UPDATE_FAULT_AFTER_FLIPS, txid)?;
        // Writer guards are innermost: drop before the
        // publish-gate hold (DELETE twin lock-order note).
        drop(_writer_guards);
        let targets: Vec<(Date, Arc<UpdatedState>)> = staged_files
            .iter()
            .zip(staged.iter())
            .map(|(f, s)| (s.date, Arc::new(f.state.clone())))
            .collect();
        handle.publish_updated_batch(&targets);
        #[cfg(feature = "server")]
        handle.publish_live_kind(crate::sql::subscription::TickKind::Update, Vec::new());
        update_fault_after_marker(UPDATE_FAULT_AFTER_PUBLISH, txid)?;
        drop(_seal_pub);
        drop(_delete_try.take());
        let _ = std::fs::remove_file(&journal_path);
        crate::partition::sync_dir_best_effort(&tx_dir);
        Ok(())
    })();

    if let Err(e) = commit_outcome {
        if !marker_durable {
            cleanup_files(&staged_files, &staged);
            let journal_path = root.join(".tx").join(format!("update-{txid}"));
            let _ = std::fs::remove_file(&journal_path);
        }
        return Err(e);
    }
    for f in &staged_files {
        if let Some(prev_txid) = f.prev_txid {
            if prev_txid != txid {
                // #676: never unlink a payload the live pointer
                // still names.
                crate::partition::remove_updated_patch_if_unreferenced(&f.part_root, prev_txid);
            }
        }
    }
    let _ = assigned_cols;
    Ok(update_final_result(update_returning_rows, total_matched))
}

/// Execute `UPDATE` on an in-memory table (UPDATE design §8): the
/// snapshot is a clone of the partition vectors; publish overwrites
/// cells below each `snapshot_end` under one write hold, preserving
/// the concurrent-append tail. No tombstones exist in memory (DELETE
/// filters physically), so every matched row updates.
fn execute_update_mem(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    assignments: &[(usize, Expr)],
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    returning: &[ProjectionItem],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &ExecStats,
    batch: Option<&BatchConflictUpdate>,
) -> Result<QueryResult> {
    use crate::sql::catalog::MemColumn;

    let mem = handle
        .mem_table_arc()
        .ok_or_else(|| Error::TypeError("internal: UPDATE on a non-mem handle".into()))?;
    let cancel = stats.cancel_token();
    let _delete_lock = handle.delete_guard(cancel)?;
    check_token(cancel)?;
    let schema_version = handle.schema_version();
    let layout_generation = handle.layout_generation();
    let designated = handle.designated_ts_index();
    let schema = handle.schema();
    let capture_cols = returning_columns(returning);

    let pruning = prune_from_where(where_expr, designated, dict, now_ns);
    if pruning.unknown_symbol {
        return update_zero_result(engine, schema, returning, now_ns);
    }
    let dates: Vec<Date> = handle
        .list_dates()?
        .into_iter()
        .filter(|d| date_in_pruning(*d, &pruning))
        .collect();
    if dates.is_empty() {
        return update_zero_result(engine, schema, returning, now_ns);
    }
    let gen = mem.rewrite_generation();
    let snapshot = mem.clone_delete_snapshot(&dates);
    update_pause_after_snapshot(cancel, table);
    check_token(cancel)?;

    let txid = crate::Engine::new_tx_id();
    let mut changes: MemUpdateChanges = Vec::new();
    let mut matched_by_date: UpdateMatchedByDate = Vec::new();
    let mut total_matched: u64 = 0;

    for date in &dates {
        let Some(cols) = snapshot.get(date) else {
            continue;
        };
        let snapshot_end = cols.first().map_or(0, MemColumn::len);
        if snapshot_end == 0 {
            continue;
        }
        check_token(cancel)?;
        let source = PartitionSource::Mem {
            columns: cols,
            row_count: snapshot_end,
        };
        let mut merged: BTreeMap<usize, BTreeMap<u32, Value>> = BTreeMap::new();
        let mut new_values: BTreeMap<usize, BTreeMap<u32, Value>> = BTreeMap::new();
        let mut matched: Vec<u32> = Vec::new();
        let mut start = 0usize;
        while start < snapshot_end {
            check_token(cancel)?;
            let end = (start + CHUNK_ROWS).min(snapshot_end);
            let mut slices: Vec<Option<ChunkCol<'_>>> = (0..schema.len()).map(|_| None).collect();
            for &idx in referenced_cols {
                let slice = source.column_slice(schema, idx)?;
                slices[idx] = Some(ChunkCol::Storage(sub_slice(slice, start..end)));
            }
            let chunk = ChunkView {
                slices,
                len: end - start,
                deleted: None,
                base_row: start,
                dict,
                now_ns,
            };
            let (matched_local, per_assignment): (Vec<usize>, Vec<(usize, Vec<Value>)>) =
                if let Some(batch) = batch {
                    let phys: Vec<u32> = (start as u32..end as u32).collect();
                    match batch_chunk_hits(batch, &chunk, schema, dict, &phys, &|_| false)? {
                        None => (Vec::new(), Vec::new()),
                        Some((phys_matched, per_assignment)) => (
                            phys_matched
                                .iter()
                                .map(|p| (*p - start as u32) as usize)
                                .collect(),
                            per_assignment,
                        ),
                    }
                } else {
                    let tri = match where_expr {
                        None => vec![1i8; end - start],
                        Some(expr) => eval_tri_for_rows(expr, &chunk, &|_| true)?,
                    };
                    let matched_local: Vec<usize> = tri
                        .iter()
                        .enumerate()
                        .filter(|(_, t)| **t == 1)
                        .map(|(i, _)| i)
                        .collect();
                    let per_assignment = if matched_local.is_empty() {
                        Vec::new()
                    } else {
                        eval_update_assignments(
                            engine,
                            schema,
                            handle,
                            assignments,
                            &chunk,
                            &matched_local,
                            dict,
                            now_ns,
                        )?
                    };
                    (matched_local, per_assignment)
                };
            if !matched_local.is_empty() {
                for (col_idx, values) in per_assignment {
                    let col_new = new_values.entry(col_idx).or_default();
                    let col_merged = merged.entry(col_idx).or_default();
                    for (li, v) in matched_local.iter().zip(values.iter()) {
                        let pos = (start + li) as u32;
                        col_new.insert(pos, v.clone());
                        col_merged.insert(pos, v.clone());
                    }
                }
                matched.extend(matched_local.iter().map(|li| (start + li) as u32));
            }
            start = end;
        }
        if matched.is_empty() {
            continue;
        }
        total_matched += matched.len() as u64;
        let successor = successor_columns(schema, &merged, schema.len())?;
        changes.push((*date, snapshot_end, successor));
        matched_by_date.push((*date, matched, new_values));
    }

    check_update_returning_limit(returning, total_matched)?;
    if total_matched == 0 {
        return update_zero_result(engine, schema, returning, now_ns);
    }
    check_token(cancel)?;

    // NOT NULL / CHECK validation of the post-update rows (mem
    // mirror of the disk seam above). Constraint-free tables skip
    // this block.
    if !handle.enforcement().is_empty() {
        let mut post_rows: Vec<Vec<Value>> = Vec::new();
        for (date, positions, new_values) in &matched_by_date {
            let Some(cols) = snapshot.get(date) else {
                continue;
            };
            let snapshot_end = cols.first().map_or(0, MemColumn::len);
            let source = PartitionSource::Mem {
                columns: cols,
                row_count: snapshot_end,
            };
            let slices: Vec<ColumnSlice<'_>> = (0..schema.len())
                .map(|i| source.column_slice(schema, i))
                .collect::<Result<_>>()?;
            for &pos in positions {
                let mut row: Vec<Value> = Vec::with_capacity(schema.len());
                for (idx, def) in schema.iter().enumerate() {
                    row.push(
                        new_values
                            .get(&idx)
                            .and_then(|m| m.get(&pos))
                            .cloned()
                            .unwrap_or_else(|| {
                                slice_value_at(slices[idx], pos as usize, dict, def)
                            }),
                    );
                }
                post_rows.push(row);
            }
        }
        super::super::constraints::validate_post_update(
            engine, schema, handle, &post_rows, dict, now_ns,
        )?;
    }

    // UNIQUE secondary-index enforcement (mem mirror of the disk
    // path in `execute_update`): old values from the cloned
    // snapshot, new values with assignments applied.
    for def in unique_index_defs(engine, handle.name()) {
        let Some(col_idxs) = def.column_indexes(schema) else {
            continue;
        };
        let mut pairs: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
        for (date, positions, new_values) in &matched_by_date {
            let Some(cols) = snapshot.get(date) else {
                continue;
            };
            let snapshot_end = cols.first().map_or(0, MemColumn::len);
            let source = PartitionSource::Mem {
                columns: cols,
                row_count: snapshot_end,
            };
            let mut slices: Vec<ColumnSlice<'_>> = Vec::with_capacity(col_idxs.len());
            for &idx in &col_idxs {
                slices.push(source.column_slice(schema, idx)?);
            }
            for &pos in positions {
                let mut old: Vec<Value> = Vec::with_capacity(col_idxs.len());
                let mut new: Vec<Value> = Vec::with_capacity(col_idxs.len());
                for (slot, &idx) in col_idxs.iter().enumerate() {
                    let old_v = slice_value_at(slices[slot], pos as usize, dict, &schema[idx]);
                    let new_v = new_values
                        .get(&idx)
                        .and_then(|m| m.get(&pos))
                        .cloned()
                        .unwrap_or_else(|| old_v.clone());
                    old.push(old_v);
                    new.push(new_v);
                }
                pairs.push((old, new));
            }
        }
        enforce_unique_update(engine, handle, &def, &pairs)?;
    }

    let mut update_returning_rows: Option<ResultSet> = None;
    if !returning.is_empty() {
        let mut captured: Vec<ColumnData> = schema.iter().map(empty_column_for_def).collect();
        for (date, positions, new_values) in &matched_by_date {
            let Some(cols) = snapshot.get(date) else {
                continue;
            };
            let snapshot_end = cols.first().map_or(0, MemColumn::len);
            check_token(cancel)?;
            let source = PartitionSource::Mem {
                columns: cols,
                row_count: snapshot_end,
            };
            for &idx in &capture_cols {
                let def = &schema[idx];
                let slice = source.column_slice(schema, idx)?;
                for &pos in positions {
                    let v = match new_values.get(&idx).and_then(|m| m.get(&pos)) {
                        Some(v) => v.clone(),
                        None => slice_value_at(slice, pos as usize, dict, def),
                    };
                    push_typed(
                        &mut captured[idx],
                        def,
                        &RawScalar::from_value_for_def(&v, def),
                    )?;
                }
            }
        }
        // Intern captured brand-new symbols before resolving
        // RETURNING (commit-time interning is still ahead; see the
        // disk-path twin above).
        for (def, col) in schema.iter().zip(captured.iter()) {
            let _ = intern_successor_symbols(engine, def, col)?;
        }
        update_returning_rows = Some(returning_result(
            engine,
            schema,
            returning,
            &captured,
            total_matched as usize,
            now_ns,
        )?);
    }

    let verify = || -> Result<()> {
        if handle.is_retired()
            || !engine
                .lookup_table(table)
                .is_ok_and(|h| Arc::ptr_eq(&h, handle))
        {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} changed during UPDATE; retry the statement"
            )));
        }
        if handle.schema_version() != schema_version {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} is at schema version {} (expected {schema_version}); \
                 retry the statement",
                handle.schema_version()
            )));
        }
        if handle.layout_generation() != layout_generation {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} was truncated during UPDATE; retry the statement"
            )));
        }
        Ok(())
    };

    if engine.replication().is_some() {
        commit_update_mem_replicated(
            engine,
            handle,
            table,
            &changes,
            txid,
            schema_version,
            now_ns,
            total_matched,
            cancel,
            verify,
        )?;
        return Ok(update_final_result(update_returning_rows, total_matched));
    }

    let symbols = engine.mem_symbols();
    if mem.publish_update(schema, Some(gen), 0, symbols.as_deref(), &changes, verify)? {
        #[cfg(feature = "server")]
        handle.publish_live_kind(crate::sql::subscription::TickKind::Update, Vec::new());
        Ok(update_final_result(update_returning_rows, total_matched))
    } else {
        Err(Error::SchemaChanged(format!(
            "table {table:?} layout changed during UPDATE (seal/UPDATE raced \
             the scan); retry the statement"
        )))
    }
}

fn update_mem_record(
    handle: &Arc<TableHandle>,
    txid: u64,
    schema_version: u64,
    now_ns: i64,
    changes: &MemUpdateChanges,
) -> crate::repl::RecordKind {
    use crate::repl::{UpdateColumnPatch, UpdatePartitionCommit};
    let schema = handle.schema();
    let partitions: Vec<UpdatePartitionCommit> = changes
        .iter()
        .map(|(date, snapshot_end, patches)| UpdatePartitionCommit {
            date: *date,
            layout: crate::partition::LayoutDesc::default(),
            snapshot_end: *snapshot_end as u64,
            patches: patches
                .iter()
                .map(|(col_idx, positions, values)| UpdateColumnPatch {
                    column: schema[*col_idx].name.clone(),
                    positions: positions.clone(),
                    values: values.clone(),
                })
                .collect(),
        })
        .collect();
    crate::repl::RecordKind::UpdateCommit {
        txid,
        table: handle.name().to_string(),
        schema_version,
        now_ns,
        partitions,
    }
}

/// Replicated commit for a mem UPDATE (UPDATE design §8): one
/// `UpdateCommit` marker; apply overwrites cells in place.
fn commit_update_mem_replicated<F>(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    changes: &MemUpdateChanges,
    txid: u64,
    schema_version: u64,
    now_ns: i64,
    total_matched: u64,
    cancel: Option<&CancelToken>,
    verify: F,
) -> Result<QueryResult>
where
    F: FnOnce() -> Result<()>,
{
    let mem = handle
        .mem_table_arc()
        .ok_or_else(|| Error::TypeError("internal: mem UPDATE without a mem table".into()))?;
    let gen = mem.rewrite_generation();

    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let _gate = rt.lock_write_gate();
        let _barrier = rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
        rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
        verify()?;
        if gen != mem.rewrite_generation() {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} layout changed during UPDATE; retry the statement"
            )));
        }
        check_token(cancel)?;
        update_fault_checkpoint(UPDATE_FAULT_BEFORE_LOG)?;
        rt.propose_blocking(vec![update_mem_record(
            handle,
            txid,
            schema_version,
            now_ns,
            changes,
        )])?;
        return Ok(QueryResult::Command {
            tag: "UPDATE".to_string(),
            rows_affected: total_matched,
        });
    }

    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    verify()?;
    if gen != mem.rewrite_generation() {
        return Err(Error::SchemaChanged(format!(
            "table {table:?} layout changed during UPDATE; retry the statement"
        )));
    }
    check_token(cancel)?;
    update_fault_checkpoint(UPDATE_FAULT_BEFORE_LOG)?;
    let rec = engine.log_and_apply_locked(update_mem_record(
        handle,
        txid,
        schema_version,
        now_ns,
        changes,
    ))?;
    engine.wait_ack_mode(rec.seq)?;
    Ok(QueryResult::Command {
        tag: "UPDATE".to_string(),
        rows_affected: total_matched,
    })
}

/// Replicated (manual WAL or Raft) commit for a disk UPDATE
/// (UPDATE design §7): ONE `UpdateCommit` marker carrying every
/// partition's successor patches; apply (leader + followers + replay)
/// writes patch files/pointers and publishes.
/// #382 step 1 presync for the replicated UPDATE commit,
/// extracted (advice-382b §3, DELETE twin) so the deferred-guard
/// path can run it BEFORE taking the delete guard.
fn presync_update_replicated(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    staged: &[StagedUpdate],
) -> Result<()> {
    let _ = engine;
    let schema = handle.schema();
    for s in staged {
        handle.flush_disk_date(s.date)?;
    }
    // Partitions side by side (see presync_delete_replicated, #382).
    crate::partition::fan_out(
        crate::partition::PARTITION_WIDTH,
        staged.iter().collect(),
        |s: &StagedUpdate| {
            crate::partition::presync_live_partition(
                &s.part_root,
                schema,
                &s.gen_name,
                &s.layout,
                s.snapshot_end as u64,
            )
        },
    )?;
    #[cfg(any(test, feature = "fault-inject"))]
    crate::partition::run_post_presync_hook();
    Ok(())
}

fn commit_update_replicated(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    staged: &[StagedUpdate],
    txid: u64,
    schema_version: u64,
    layout_generation: u64,
    now_ns: i64,
    total_matched: u64,
    cancel: Option<&CancelToken>,
    unique_expected_total: Option<u64>,
) -> Result<QueryResult> {
    presync_update_replicated(engine, handle, staged)?;
    // Early-guard path (Raft / explicit-tx): the caller already
    // holds the delete guard across the whole commit; no
    // deferred handle. (Keyed / unique-assigning manual-WAL
    // statements take the deferred branch in the caller now —
    // #382 remainder (a) — with the guard held through the
    // finish via `hold_guard_through_finish`.)
    commit_update_replicated_after_presync(
        engine,
        handle,
        table,
        staged,
        txid,
        schema_version,
        layout_generation,
        now_ns,
        total_matched,
        cancel,
        None,
        false,
        unique_expected_total,
    )
}

fn commit_update_replicated_after_presync(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    staged: &[StagedUpdate],
    txid: u64,
    schema_version: u64,
    layout_generation: u64,
    now_ns: i64,
    total_matched: u64,
    cancel: Option<&CancelToken>,
    // advice-382b deferred path (#382 follow-up): when Some (manual
    // WAL only — the deferred eligibility rule excludes Raft), the
    // delete guard is taken inside the manual loop around the
    // marker append only and drops before the pipeline finish
    // (fsync wait + apply) runs off-guard — unless
    // `hold_guard_through_finish` (keyed / unique-assigning,
    // #382 remainder (a)): then it stays held across the finish
    // (apply flips + PK rebuild) and drops before the ack wait.
    // None: the early-guard caller holds it across the commit.
    deferred_guard_handle: Option<&Arc<TableHandle>>,
    hold_guard_through_finish: bool,
    // Unique-assigning statements: snapshot total row count; the
    // recheck fails retryably if appends grew the table since
    // the snapshot (stage-time uniqueness enforcement is then
    // stale). None: no unique assignment.
    unique_expected_total: Option<u64>,
) -> Result<QueryResult> {
    use crate::partition::{current_layout_desc, live_generation_name, UpdatedPointer};
    use crate::repl::{RecordKind, UpdateColumnPatch, UpdatePartitionCommit};

    let schema = handle.schema();
    let recheck = || -> Result<()> {
        if handle.is_retired()
            || !engine
                .lookup_table(table)
                .is_ok_and(|h| Arc::ptr_eq(&h, handle))
            || handle.schema_version() != schema_version
            || handle.layout_generation() != layout_generation
        {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} changed during UPDATE; retry the statement"
            )));
        }
        for s in staged {
            if live_generation_name(&s.part_root) != s.gen_name
                || current_layout_desc(&s.part_root)? != s.layout
            {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed layout during UPDATE \
                     (seal/ALTER raced the scan); retry the statement",
                    s.date
                )));
            }
            // Under record capture, earlier inner updates of this
            // statement published their successors into the seeded
            // map only — the on-disk pointer still names the
            // pre-statement txid. Compare against the map entry.
            let current_txid = if super::super::keyed::capture_active() {
                handle.updated_entry(s.date).flatten().map(|st| st.txid)
            } else {
                UpdatedPointer::read_from(&s.part_root)?.map(|p| p.txid)
            };
            if current_txid != s.prev_txid {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed during UPDATE; retry the statement",
                    s.date
                )));
            }
            // advice-382b race A (manual-WAL twin): a concurrent
            // DELETE flip since the scan also fails the recheck.
            // (Under record capture the on-disk DeletedPointer is
            // still the pre-statement one, so the comparison holds
            // for inner upsert updates too.)
            let current_del = crate::partition::DeletedPointer::read_from(&s.part_root)?;
            if current_del.map(|p| p.txid) != s.prev_deleted_txid {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed during UPDATE; retry the statement",
                    s.date
                )));
            }
        }
        // Unique-assigning append recheck (standalone twin): any
        // append since the snapshot totals grew the table —
        // stage-time uniqueness enforcement is stale; fail
        // retryably pre-append so the retry revalidates.
        if let Some(expected) = unique_expected_total {
            let mut now_total: u64 = 0;
            for d in handle.list_dates()? {
                now_total += handle.physical_row_count_for_date(d)? as u64;
            }
            if now_total != expected {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} grew during UPDATE; retry the statement \
                     (unique revalidation)"
                )));
            }
        }
        Ok(())
    };

    let partitions: Vec<UpdatePartitionCommit> = staged
        .iter()
        .map(|s| UpdatePartitionCommit {
            date: s.date,
            layout: s.layout,
            snapshot_end: s.snapshot_end as u64,
            patches: s
                .successor
                .iter()
                .map(|(col_idx, positions, values)| UpdateColumnPatch {
                    column: schema[*col_idx].name.clone(),
                    positions: positions.clone(),
                    values: values.clone(),
                })
                .collect(),
        })
        .collect();
    let kind = RecordKind::UpdateCommit {
        txid,
        table: handle.name().to_string(),
        schema_version,
        now_ns,
        partitions,
    };

    // Presync already ran (see presync_update_replicated): on the
    // early-guard path under the caller's delete guard, on the
    // deferred path before it was taken; the apply skips its
    // column sync when the watermark covers it. (Merge resolution:
    // #520's inline presync here is that same code, now factored
    // into presync_update_replicated; not run twice.)
    // #520: partitions whose layouts this commit fences. A layout
    // job scheduled by an earlier record flips its partition before
    // this commit applies (apply waits the job out), so the commit
    // may only log once no such job is in flight under the gate —
    // the loops below drop the gate and settle gate-free instead of
    // waiting under it (the #496 / explicit-tx shape; DELETE twin in
    // `commit_delete_chunked`). Without the fence an UpdateCommit
    // computed under the old layout logs behind the seal and fences
    // every node at apply (#520) or poisons a standalone leader
    // (#521). The apply-side layout fence itself is unchanged.
    let layout_dates: Vec<Date> = staged.iter().map(|s| s.date).collect();
    let layout_targets: Vec<(String, Date)> = staged
        .iter()
        .map(|s| (handle.name().to_string(), s.date))
        .collect();
    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        loop {
            // Settle BEFORE gate+barrier (#382 round 8, DELETE twin):
            // targeted gate-free settle first (seal/vacuum/compress
            // for exactly these partitions), then the broad snapshot
            // settle; the recheck under gate+barrier fences any
            // publish landing between the settles and the log write.
            settle_layout_partitions(engine, handle.name(), &layout_dates, cancel)?;
            wait_layout_settled_cancellable(engine, cancel)?;
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            recheck()?;
            if any_layout_inflight(engine, &layout_targets) {
                continue;
            }
            check_token(cancel)?;
            update_fault_checkpoint(UPDATE_FAULT_BEFORE_LOG)?;
            rt.propose_blocking(vec![kind])?;
            publish_captured_successors(engine, handle, staged, txid)?;
            if !super::super::keyed::capture_active() {
                gc_superseded_update_patches(staged, txid);
            }
            return Ok(QueryResult::Command {
                tag: "UPDATE".to_string(),
                rows_affected: total_matched,
            });
        }
    }

    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    // Deferred path (#382 follow-up, chunked-DELETE twin): settle
    // gate-free unguarded, take the delete guard only for the
    // marker window (barrier + recheck + #520 fence + no-wait
    // append — no fsyncs), drop guard/barrier/repl lock, then run
    // the pipeline finish (group-fsync wait, apply turn, apply)
    // off-guard. The apply still runs in WAL order under the repl
    // write lock, and the #520 fence (`any_layout_inflight` under
    // the barrier, just before the append) guarantees nothing is
    // logged behind a pending seal: a layout job scheduled by an
    // earlier record is either settled by the loop above or the
    // loop retries gate-free; a job scheduled by a LATER record
    // applies after this commit in log order. Concurrent
    // autocommit writers stay behind the dispatch WriterUpdate
    // lock (held whole-statement); INSERTs apply after this
    // record in WAL order and touch only positions >= snapshot_end.
    // Record capture buffers instead of logging (no fsyncs), and
    // the early-guard path keeps its caller-held guard — both
    // stay on the serial log+apply below.
    let use_pipeline = deferred_guard_handle.is_some() && !super::super::keyed::capture_active();
    let mut finish_guard = None;
    let marker_record = loop {
        // Settle BEFORE barrier+repl lock (#382 round 8, DELETE twin):
        // targeted gate-free settle first, then the broad snapshot.
        settle_layout_partitions(engine, handle.name(), &layout_dates, cancel)?;
        wait_layout_settled_cancellable(engine, cancel)?;
        let _deferred_delete_guard = match deferred_guard_handle {
            Some(h) => Some(h.delete_guard(cancel)?),
            None => None,
        };
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        recheck()?;
        if any_layout_inflight(engine, &layout_targets) {
            continue;
        }
        check_token(cancel)?;
        update_fault_checkpoint(UPDATE_FAULT_BEFORE_LOG)?;
        if !use_pipeline {
            let rec = engine.log_and_apply_locked(kind)?;
            publish_captured_successors(engine, handle, staged, txid)?;
            engine.wait_ack_mode(rec.seq)?;
            if !super::super::keyed::capture_active() {
                gc_superseded_update_patches(staged, txid);
            }
            return Ok(QueryResult::Command {
                tag: "UPDATE".to_string(),
                rows_affected: total_matched,
            });
        }
        let appended = engine.log_append_pipeline_locked(kind);
        if appended.is_ok() && hold_guard_through_finish {
            finish_guard = _deferred_delete_guard;
        }
        break appended;
    };
    // Guard/barrier/repl lock dropped with the loop iteration:
    // fsync wait + apply run off-guard via the pipeline finish —
    // except keyed / unique-assigning statements, whose guard
    // was moved into `finish_guard` and stays held across the
    // finish (apply flips + PK rebuild), dropping before the
    // ack wait (#382 remainder (a), race B).
    let record = marker_record?;
    let seq = if hold_guard_through_finish {
        let _hold = finish_guard;
        engine.pipeline_finish_insert(record)?
    } else {
        drop(finish_guard);
        engine.pipeline_finish_insert(record)?
    };
    publish_captured_successors(engine, handle, staged, txid)?;
    engine.wait_ack_mode(seq)?;
    gc_superseded_update_patches(staged, txid);
    Ok(QueryResult::Command {
        tag: "UPDATE".to_string(),
        rows_affected: total_matched,
    })
}

/// UPDATE … FROM execution: scan target and source rows, match pairs
/// under the combined predicate (substituted to literals and
/// evaluated per pair), refuse multiple matches for one target row
/// (PostgreSQL behaviour), then run the ordinary UPDATE machinery
/// per matched target row with substituted assignments and a
/// PK/full-row identity WHERE.
#[allow(unused_assignments)] // _commit_guard release/reacquire around inner calls
pub(super) fn execute_update_from(
    engine: &crate::Engine,
    table: &str,
    source_table: &str,
    assignments: &[(usize, Expr)],
    where_expr: Option<&Expr>,
    returning: &[ProjectionItem],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    let handle = engine.lookup_table(table)?;
    let schema = handle.schema().to_vec();
    let source_handle = engine.lookup_table(source_table)?;
    let cancel_owned = stats.cancel_token.clone();
    let cancel = cancel_owned.as_deref();
    let mut _delete_lock = Some(handle.delete_guard(cancel)?);
    // Both guards are held across the statement EXCEPT around inner
    // execute_update calls: those wait for background seals to
    // settle, and a seal publish needs the commit guard — holding
    // it across would deadlock (seal publish <-> settle wait). The
    // delete guard is dropped around inner calls for the same
    // reason commit is (#382 round 15): held across the loop, its
    // watchdog-tracked hold spans every inner row's fsyncs and
    // grows linearly with matched rows (measured: probe blocked
    // 4.3 s at 100 rows, 47.8 s at 1,000 rows under a 5 ms fsync
    // shim). Statement-level writer serialization is unchanged —
    // the dispatch WriterUpdate lock (entry.rs) is held for the
    // whole statement either way — and a seal landing in the gap
    // surfaces from the inner statement's layout recheck (40001
    // before anything applied; 40003 once rows have landed, #688
    // F5). Atomicity contract (unchanged): per-row commits — rows
    // applied before an error stay committed; the statement is NOT
    // all-or-nothing (pinned by
    // `update_from_multiple_match_leaves_prior_rows_applied_382`).
    let mut _commit_guard = Some(handle.commit_guard_cancellable(cancel)?);
    let target_names: Vec<String> = schema.iter().map(|c| c.name.clone()).collect();
    let source_names: Vec<String> = source_handle
        .schema()
        .iter()
        .map(|c| c.name.clone())
        .collect();
    let target_rows = super::super::keyed::scan_rows(engine, table, &target_names)?;
    let source_rows = super::super::keyed::scan_rows(engine, source_table, &source_names)?;
    let mut total: u64 = 0;
    let mut returning_rows: Vec<Vec<Value>> = Vec::new();
    for target_row in &target_rows {
        // #688 F5: after any applied rows, a retry-safe failure of
        // this statement reports 40003, never a retry-inviting code.
        check_token(cancel).map_err(|e| per_row_applied_failure(total, e))?;
        let mut matched: Option<Vec<(usize, Expr)>> = None;
        for source_row in &source_rows {
            let mut combined = target_row.clone();
            combined.extend(source_row.iter().cloned());
            let keep = match where_expr {
                None => true,
                Some(w) => {
                    let literal = super::super::keyed::substitute_excluded(w, 0, &combined);
                    eval_bool_literal_expr(&literal, dict, now_ns)
                        .map_err(|e| per_row_applied_failure(total, e))?
                }
            };
            if !keep {
                continue;
            }
            if matched.is_some() {
                return Err(per_row_applied_failure(
                    total,
                    Error::TypeError(
                        "UPDATE ... FROM: multiple source rows match one target row \
                         (PostgreSQL would attempt to update the row more than once)"
                            .into(),
                    ),
                ));
            }
            matched = Some(
                assignments
                    .iter()
                    .map(|(idx, e)| {
                        (
                            *idx,
                            super::super::keyed::substitute_excluded(e, 0, &combined),
                        )
                    })
                    .collect(),
            );
        }
        let Some(substituted) = matched else {
            continue;
        };
        let Some(id_where) = identity_where(&schema, &handle, target_row) else {
            continue;
        };
        let mut referenced_cols = BTreeSet::new();
        for (_, e) in &substituted {
            e.collect_columns(&mut referenced_cols);
        }
        id_where.collect_columns(&mut referenced_cols);
        for item in returning {
            item.expr.collect_columns(&mut referenced_cols);
        }
        _commit_guard = None; // seal-settle deadlock — see decl comment
        _delete_lock = None; // per-row watchdog hold bound — see decl comment
        let result = execute_update(
            engine,
            table,
            &substituted,
            Some(&id_where),
            &referenced_cols,
            returning,
            dict,
            now_ns,
            stats,
            None,
        );
        // Guard reacquire failures count the just-applied row (#688
        // F5): the inner statement may have committed before the
        // reacquire is refused.
        let mut guard_err: Option<Error> = None;
        match handle.delete_guard(cancel) {
            Ok(g) => _delete_lock = Some(g),
            Err(e) => guard_err = Some(e),
        }
        if guard_err.is_none() {
            match handle.commit_guard_cancellable(cancel) {
                Ok(g) => _commit_guard = Some(g),
                Err(e) => guard_err = Some(e),
            }
        }
        let result = match (guard_err, result) {
            (Some(ge), Ok(qr)) => {
                let (aff, _) =
                    rows_affected_and_rows(qr).map_err(|e| per_row_applied_failure(total, e))?;
                return Err(per_row_applied_failure(total + aff, ge));
            }
            (Some(ge), Err(_)) => return Err(per_row_applied_failure(total, ge)),
            (None, Err(e)) => return Err(per_row_applied_failure(total, e)),
            (None, Ok(qr)) => qr,
        };
        let (affected, rows) =
            rows_affected_and_rows(result).map_err(|e| per_row_applied_failure(total, e))?;
        total += affected;
        update_from_pause_checkpoint(total);
        returning_rows.extend(rows);
    }
    if returning.is_empty() {
        Ok(QueryResult::Command {
            tag: "UPDATE".to_string(),
            rows_affected: total,
        })
    } else if returning_rows.is_empty() {
        update_zero_result(engine, &schema, returning, now_ns)
    } else {
        merged_returning_result(returning, returning_rows)
    }
}

/// A whole `ON CONFLICT DO UPDATE` conflict set, applied by ONE
/// ordinary UPDATE scan: map from arbiter key (canonical
/// `encode_key` on the fast PK path, order-encoded on the scan
/// path) to the action slot. Values are precomputed by the caller
/// (Phase-1 semantics: EXCLUDED and existing row both substituted),
/// so the scan only matches keys and patches positions.
pub(super) struct BatchConflictUpdate {
    pub(super) arbiter_indexes: Vec<usize>,
    pub(super) ordered: bool,
    pub(super) by_key: std::collections::HashMap<Vec<u8>, usize>,
    pub(super) actions: Vec<BatchConflictAction>,
}

pub(super) fn update_agg(
    state: &mut AggState,
    def: &AggregateDef,
    args: &[Option<&Value>],
    order_vals: &[Value],
    dict: &SymSnapshot,
    ord: Option<(i64, u64)>,
) -> Result<()> {
    let arg = args.first().copied().flatten();
    match def.func {
        AggFunc::Ext(_) => {
            if let AggKind::Ext(st) = &mut state.kind {
                // `order_vals` feeds inline ORDER BY inside collecting
                // aggregates (json_agg/jsonb_agg); other extension states
                // ignore it.
                st.update(args, order_vals, dict, ord)?;
            }
            Ok(())
        }
        _ if def.func.is_financial() => {
            if let AggKind::Financial(st) = &mut state.kind {
                st.update(args)?;
            }
            Ok(())
        }
        AggFunc::ArrayAgg => {
            // A FILTER (WHERE p) is carried as a trailing boolean operand
            // (see `plan_aggregate`): skip rows the filter rejects without
            // inserting a NULL element, while keeping genuine NULL inputs.
            if let Some(flag) = args.get(1).copied().flatten() {
                if !matches!(flag, Value::Bool(true)) {
                    return Ok(());
                }
            }
            // array_agg keeps NULLs (unlike the other aggregates).
            let Some(value) = arg else { return Ok(()) };
            if let Some(seen) = &mut state.seen {
                if !seen.insert(KeyVal::of(value)) {
                    return Ok(());
                }
            }
            if let AggKind::List(values) = &mut state.kind {
                values.push((value.clone(), order_vals.to_vec()));
            }
            Ok(())
        }
        AggFunc::StringAgg => {
            // string_agg skips NULL inputs (PostgreSQL semantics).
            let Some(value) = arg else { return Ok(()) };
            if value.is_null() {
                return Ok(());
            }
            if let Some(seen) = &mut state.seen {
                if !seen.insert(KeyVal::of(value)) {
                    return Ok(());
                }
            }
            if let AggKind::StrList(values, _) = &mut state.kind {
                values.push((value.clone(), order_vals.to_vec()));
            }
            Ok(())
        }
        AggFunc::Count => {
            if def.star {
                if let AggKind::Count(n) = &mut state.kind {
                    *n += 1;
                }
                return Ok(());
            }
            let Some(value) = arg else { return Ok(()) };
            if value.is_null() {
                return Ok(());
            }
            if let Some(seen) = &mut state.seen {
                if !seen.insert(KeyVal::of(value)) {
                    return Ok(());
                }
            }
            if let AggKind::Count(n) = &mut state.kind {
                *n += 1;
            }
            Ok(())
        }
        _ => {
            let Some(value) = arg else { return Ok(()) };
            // first()/last() with FILTER carry the condition as a
            // trailing flag operand (see the planner): a row whose
            // flag is not TRUE is rejected outright, unlike a
            // genuine NULL value which still competes (#293).
            if matches!(def.func, AggFunc::First | AggFunc::Last) {
                if let Some(Some(flag)) = args.get(1) {
                    if !matches!(flag, &Value::Bool(true)) {
                        return Ok(());
                    }
                }
            }
            // first()/last() return the extremal row's value even
            // when it is NULL (issue #293); every other aggregate
            // here skips NULL inputs.
            if value.is_null() && !matches!(def.func, AggFunc::First | AggFunc::Last) {
                return Ok(());
            }
            if let Some(seen) = &mut state.seen {
                if !seen.insert(KeyVal::of(value)) {
                    return Ok(());
                }
            }
            match (&mut state.kind, def.func) {
                (AggKind::SumLong(sum, n), AggFunc::Sum) => {
                    let v = match value {
                        Value::Long(x) => i128::from(*x),
                        Value::Float(f) => float_value_to_i128(*f)?,
                        _ => return Err(Error::TypeError("sum requires numeric values".into())),
                    };
                    *sum = sum
                        .checked_add(v)
                        .ok_or_else(|| Error::Overflow("sum overflowed".into()))?;
                    *n += 1;
                }
                (AggKind::SumFloat(sum, n), AggFunc::Sum) => {
                    sum.push(value_as_f64(value)?);
                    *n += 1;
                }
                (AggKind::SumDecimal(sum, n), AggFunc::Sum) => {
                    let d = value_to_decimal(value)?;
                    *sum = sum.add(&d)?;
                    *n += 1;
                }
                (AggKind::AvgLong(sum, n), AggFunc::Avg) => {
                    let v = match value {
                        Value::Long(x) => i128::from(*x),
                        Value::Float(f) => float_value_to_i128(*f)?,
                        _ => return Err(Error::TypeError("avg requires numeric values".into())),
                    };
                    *sum = sum
                        .checked_add(v)
                        .ok_or_else(|| Error::Overflow("avg sum overflowed".into()))?;
                    *n += 1;
                }
                (AggKind::AvgFloat(sum, n), AggFunc::Avg) => {
                    sum.push(value_as_f64(value)?);
                    *n += 1;
                }
                (AggKind::AvgDecimal(sum, n), AggFunc::Avg) => {
                    let d = value_to_decimal(value)?;
                    *sum = sum.add(&d)?;
                    *n += 1;
                }
                (AggKind::MinMax(best, is_max), AggFunc::Min | AggFunc::Max) => {
                    let replace = match best {
                        None => true,
                        Some(current) => {
                            let ord = compare_values(value, current, dict);
                            if *is_max {
                                ord == std::cmp::Ordering::Greater
                            } else {
                                ord == std::cmp::Ordering::Less
                            }
                        }
                    };
                    if replace {
                        *best = Some(value.clone());
                    }
                }
                (AggKind::First(slot), AggFunc::First) => {
                    // With an ordering key, first() is the value at
                    // the earliest (ts, seq); ties keep the incumbent
                    // (earliest stored). Without one, the first row
                    // encountered wins (storage order), even when its
                    // value is NULL (issue #293).
                    let replace = match slot {
                        None => true,
                        Some(cur) => matches!((cur.ord, ord), (Some(c), Some(n)) if n < c),
                    };
                    if replace {
                        *slot = Some(FlVal {
                            ord,
                            value: value.clone(),
                        });
                    }
                }
                (AggKind::Last(slot), AggFunc::Last) => {
                    let replace = match slot {
                        None => true,
                        Some(cur) => match (cur.ord, ord) {
                            (Some(c), Some(n)) => n >= c,
                            _ => true,
                        },
                    };
                    if replace {
                        *slot = Some(FlVal {
                            ord,
                            value: value.clone(),
                        });
                    }
                }
                (
                    AggKind::Welford {
                        n,
                        mean,
                        m2,
                        sum_x,
                        nonfinite,
                        overflow,
                        ..
                    },
                    AggFunc::StddevSamp | AggFunc::StddevPop | AggFunc::VarSamp | AggFunc::VarPop,
                ) => {
                    let x = value_as_f64(value)?;
                    welford_push(n, mean, m2, sum_x, nonfinite, overflow, x);
                }
                (AggKind::Median(values), AggFunc::Median) => {
                    values.push(value.clone());
                }
                (AggKind::DistinctValues(values), _) => {
                    // Already deduplicated by the seen-set check
                    // above; the fold happens at finalize.
                    values.push(value.clone());
                }
                _ => {
                    return Err(Error::TypeError(
                        "aggregate state kind mismatch (internal)".into(),
                    ))
                }
            }
            Ok(())
        }
    }
}

/// One row of the fused kernel: update `acc` for aggregate `def`
/// from plain column views at row `i`, mirroring the per-aggregate
/// kernels' NULL/conversion semantics exactly.
#[inline]
pub(super) fn fused_acc_update(
    acc: &mut Acc,
    def: &AggregateDef,
    arg: Option<&ArgCol<'_>>,
    i: usize,
) -> Result<()> {
    match def.func {
        AggFunc::Count => {
            let inc = match arg {
                None => true, // count(*)
                Some(ArgCol::I(c)) => c.get(i).is_some(),
                Some(ArgCol::F(c)) => c.get(i).is_some(),
                Some(ArgCol::B(c)) => c.get(i).is_some(),
                Some(ArgCol::Sym(s)) => s.get(i).is_some_and(|&x| x != SYMBOL_NULL),
                Some(ArgCol::Num8(s, _)) => s.get(i).is_some_and(|&x| x != NUMERIC8_NULL),
                Some(ArgCol::Num16(s, _)) => s.get(i).is_some_and(|&x| x != NUMERIC16_NULL),
                Some(ArgCol::NumDec(s)) => s.get(i).is_some_and(|o| o.is_some()),
                _ => false,
            };
            if inc {
                if let Acc::Count(n) = acc {
                    *n += 1;
                }
            }
        }
        AggFunc::Sum | AggFunc::Avg => match acc {
            Acc::SumLong(sum, n) | Acc::AvgLong(sum, n) => {
                let v: Option<i128> = match arg {
                    Some(ArgCol::I(c)) => c.get(i).map(i128::from),
                    Some(ArgCol::F(c)) => c.get(i).and_then(|f| float_value_to_i128(f).ok()),
                    _ => None,
                };
                // `float_value_to_i128` errors are propagated by the
                // long kernel; reproduce by re-checking floats here.
                if v.is_none() {
                    if let Some(ArgCol::F(c)) = arg {
                        if let Some(f) = c.get(i) {
                            float_value_to_i128(f)?;
                        }
                    }
                }
                if let Some(v) = v {
                    *sum += v;
                    *n += 1;
                }
            }
            Acc::SumFloat(sum, n) | Acc::AvgFloat(sum, n) => {
                let v: Option<f64> = match arg {
                    Some(ArgCol::F(c)) => c.get(i),
                    Some(ArgCol::I(c)) => c.get(i).map(|x| x as f64),
                    _ => None,
                };
                if let Some(v) = v {
                    sum.push(v);
                    *n += 1;
                }
            }
            Acc::SumNum(st) | Acc::AvgNum(st) => {
                // Parted SAMPLE BY fused path: plain storage slices
                // (Num8/Num16) and materialised decimals (NumDec).
                // `Any` is excluded by `fused_agg_eligible` for
                // numeric defs, so it never reaches here.
                match arg {
                    Some(ArgCol::Num8(s, scale)) => {
                        if let Some(&v) = s.get(i) {
                            if v != NUMERIC8_NULL {
                                num_sum_push_coeff(st, i128::from(v), *scale)?;
                            }
                        }
                    }
                    Some(ArgCol::Num16(s, scale)) => {
                        if let Some(&v) = s.get(i) {
                            if v != NUMERIC16_NULL {
                                num_sum_push_coeff(st, v, *scale)?;
                            }
                        }
                    }
                    Some(ArgCol::NumDec(s)) => {
                        if let Some(Some(d)) = s.get(i) {
                            num_sum_push_dec(st, d)?;
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        },
        AggFunc::Min | AggFunc::Max => match acc {
            Acc::MinMaxF(best, is_max) => {
                let v: Option<f64> = match arg {
                    Some(ArgCol::F(c)) => c.get(i),
                    Some(ArgCol::I(c)) => c.get(i).map(|x| x as f64),
                    _ => None,
                };
                if let Some(v) = v {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                v > *cur
                            } else {
                                v < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
            }
            Acc::MinMaxB(best, is_max) => {
                if let Some(ArgCol::B(c)) = arg {
                    if let Some(v) = c.get(i).map(u8::from) {
                        let replace = match best {
                            None => true,
                            Some(cur) => {
                                if *is_max {
                                    v > *cur
                                } else {
                                    v < *cur
                                }
                            }
                        };
                        if replace {
                            *best = Some(v);
                        }
                    }
                }
            }
            Acc::MinMaxI(best, is_max) | Acc::MinMaxTS(best, is_max) => {
                let v: Option<i64> = match arg {
                    Some(ArgCol::I(c)) => c.get(i),
                    Some(ArgCol::F(c)) => c.get(i).map(|f| f as i64),
                    _ => None,
                };
                if let Some(v) = v {
                    merge_best_i(best, *is_max, Some(v));
                }
            }
            Acc::MinMaxNum {
                scale,
                locked,
                best,
                is_max,
            } => match arg {
                Some(ArgCol::Num8(s, sc)) => {
                    if let Some(&v) = s.get(i) {
                        if v != NUMERIC8_NULL {
                            num_minmax_push_coeff(
                                scale,
                                locked,
                                best,
                                *is_max,
                                i128::from(v),
                                *sc,
                            )?;
                        }
                    }
                }
                Some(ArgCol::Num16(s, sc)) => {
                    if let Some(&v) = s.get(i) {
                        if v != NUMERIC16_NULL {
                            num_minmax_push_coeff(scale, locked, best, *is_max, v, *sc)?;
                        }
                    }
                }
                Some(ArgCol::NumDec(s)) => {
                    if let Some(Some(d)) = s.get(i) {
                        num_minmax_push_dec(scale, locked, best, *is_max, d)?;
                    }
                }
                _ => {}
            },
            _ => {}
        },
        _ => {}
    }
    Ok(())
}
