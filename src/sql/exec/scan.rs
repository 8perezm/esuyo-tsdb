use super::*;

/// Rows per parallel chunk task.
pub(super) const CHUNK_ROWS: usize = 262_144;

/// Build a [`ChunkView`] for `range` of `source`, opening only the
/// referenced columns.
pub(super) fn make_chunk<'a>(
    plan: &'a SelectPlan,
    source: &PartitionSource<'a>,
    range: std::ops::Range<usize>,
    dict: &'a SymSnapshot,
    now_ns: i64,
) -> Result<ChunkView<'a>> {
    let mut slices: Vec<Option<ChunkCol<'_>>> = (0..plan.schema.len()).map(|_| None).collect();
    for &idx in &plan.referenced_columns {
        let slice = source.column_slice(&plan.schema, idx)?;
        slices[idx] = Some(ChunkCol::Storage(sub_slice(slice, range.clone())));
    }
    Ok(ChunkView {
        slices,
        len: range.end.saturating_sub(range.start),
        deleted: source.deleted_state().cloned(),
        base_row: range.start,
        dict,
        now_ns,
    })
}

/// The count `SEAL TABLE` reports: how many of `dates` hold rows.
/// `FOR DATE` may name a date without any.
pub(super) fn partitions_with_rows(
    engine: &crate::Engine,
    table: &str,
    dates: &[crate::types::Date],
) -> Result<u64> {
    let handle = engine.lookup_table(table)?;
    let mut count = 0;
    for d in dates {
        count += u64::from(handle.row_count_for_date(*d)? > 0);
    }
    Ok(count)
}

#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn query_pause_at_select_start(cancel: Option<&CancelToken>, engine_ptr: usize) {
    // A seq-keyed arm parks only at the wait_for_seq intercept
    // below; ordinary selects must never consume it.
    if QUERY_PAUSE_WAIT_SEQ.load(std::sync::atomic::Ordering::SeqCst) != 0 {
        return;
    }
    let armed_for = QUERY_PAUSE_TOKEN.load(std::sync::atomic::Ordering::SeqCst);
    if armed_for == 0 {
        return;
    }
    if armed_for == QUERY_PAUSE_NEXT {
        let armed_engine = QUERY_PAUSE_ENGINE.load(std::sync::atomic::Ordering::SeqCst);
        if armed_engine != 0 && armed_engine != engine_ptr {
            return; // armed for another engine; leave the arm
        }
    } else {
        let Some(tok) = cancel else { return };
        if armed_for != tok as *const CancelToken as usize {
            return; // armed for another statement; leave the arm
        }
    }
    if QUERY_PAUSE_TOKEN.swap(0, std::sync::atomic::Ordering::SeqCst) != armed_for {
        return;
    }
    park_at_query_pause(cancel);
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(crate) fn query_pause_at_select_start(_cancel: Option<&CancelToken>, _engine_ptr: usize) {}

/// Writer-lane scan pool (#45): while a writer stream is live
/// ([`crate::delete_sched::writer_active`]), SELECT scans run on this
/// pool instead of the rayon global pool, so INSERT/COPY/COMMIT
/// never queue behind scan work for CPU.  Sized one core below the
/// host and niced down on Unix (mirroring the DELETE fast pool
/// above): an uncontended scan still gets nearly full CPU, while a
/// runnable writer thread (nice 0, on the pg writer lane) wins the
/// scheduling tie-break against these workers.  When no writer is
/// active the pool is not selected and SELECT keeps the global pool
/// unchanged, so single-reader latency without a writer is
/// untouched.  A/B knobs: `ESUYO_WRITER_LANE=0` disables the whole
/// step; `ESUYO_WRITER_SCAN_THREADS` / `ESUYO_WRITER_SCAN_NICE`
/// tune this pool without a rebuild.
#[cfg(unix)]
const WRITER_SCAN_NICE: i32 = 10;

#[cfg(unix)]
fn writer_scan_nice() -> i32 {
    std::env::var("ESUYO_WRITER_SCAN_NICE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(WRITER_SCAN_NICE)
}

pub(super) fn writer_scan_threads(cores: usize) -> usize {
    std::env::var("ESUYO_WRITER_SCAN_THREADS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| cores.saturating_sub(1).max(1))
}

pub(super) fn writer_scan_pool() -> Option<&'static rayon::ThreadPool> {
    static POOL: std::sync::OnceLock<Option<rayon::ThreadPool>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        if cores <= 2 {
            return None;
        }
        rayon::ThreadPoolBuilder::new()
            .num_threads(writer_scan_threads(cores))
            .start_handler(|_| {
                #[cfg(unix)]
                // SAFETY: as for the DELETE scan pools above; a
                // positive nice never needs elevated privileges.
                unsafe {
                    let nice = writer_scan_nice();
                    if nice != 0 {
                        libc::setpriority(libc::PRIO_PROCESS, 0, nice);
                    }
                }
            })
            .build()
            .ok()
    })
    .as_ref()
}

/// Pick the scan pool for one SELECT statement (decided once per
/// statement, at [`run_select`] entry): the capped writer-lane pool
/// while a writer stream is live, else `None` (rayon global pool,
/// the historical path).
pub(super) fn select_scan_pool_for_statement() -> Option<&'static rayon::ThreadPool> {
    if crate::delete_sched::writer_lane_enabled() && crate::delete_sched::writer_active() {
        writer_scan_pool()
    } else {
        None
    }
}

/// Snapshot `(index name, idx_scan)` for a table in registration order.
/// Compared before/after an EXPLAIN ANALYZE statement, the first delta
/// pins the index whose seek actually happened (there is no per-node
/// instrumentation, so the counter is the truthful runtime signal).
pub(super) fn idx_scan_snapshot(engine: &crate::Engine, table: Option<&str>) -> Vec<(String, u64)> {
    match table {
        Some(t) => engine
            .indexes_for_table(t)
            .into_iter()
            .map(|i| (i.def.name.clone(), i.stats().0))
            .collect(),
        None => Vec::new(),
    }
}

/// Accumulates rows into per-date typed columns for one table.
/// Rows are supplied in target-column order; untargeted schema
/// columns receive NULL sentinels. All validation happens here,
/// before anything is appended or logged.
pub(crate) struct PartitionedColumns {
    pub(super) schema: Vec<ColumnDef>,
    /// schema index -> target position (None = not targeted).
    target_map: Vec<Option<usize>>,
    target_count: usize,
    designated: Option<usize>,
    ordered_dates: Vec<Date>,
    by_date: BTreeMap<Date, Vec<ColumnData>>,
    pub(super) total_rows: u64,
    /// Leader sequence allocator for serial default substitution. `None`
    /// on builders that cannot allocate (unit tests, in-memory scratch).
    pub(super) sequences: Option<Arc<SequenceAllocator>>,
    /// Optional schema-order RETURNING capture. Defaults (notably serial
    /// `nextval`) are resolved inside `push_row`, so the returned values
    /// must be captured there rather than from the caller's input row.
    capture: Option<Vec<ColumnData>>,
    /// Per-schema-index volatile DEFAULT expressions (compiled once per
    /// statement by `attach_enforcement`).
    pub(super) expr_defaults: Vec<Option<super::super::expr::Expr>>,
    /// Per-schema-index GENERATED expressions with their distinct column
    /// nodes (compiled once per statement).
    pub(super) generated: Vec<Option<(super::super::expr::Expr, Vec<super::super::expr::Expr>)>>,
    /// Cached "any generated column" flag. Keeps `push_row`'s per-row
    /// hot path free of Vec scans on constraint-free tables.
    pub(super) has_generated: bool,
    /// Dictionary snapshot + statement `now()` for expression evaluation.
    eval_dict: Option<Arc<super::super::SymSnapshot>>,
    eval_now_ns: i64,
    /// True for INSERTs with no explicit column list. PostgreSQL lets
    /// such a statement supply fewer values than the table has columns:
    /// the values map to the first N columns and the rest take their
    /// defaults (a trailing GENERATED column is recomputed). COPY and
    /// explicit column lists keep the exact-count rule (F2).
    pub(super) allow_fewer_values: bool,
}

impl PartitionedColumns {
    pub(crate) fn new_with_sequences(
        schema: Vec<ColumnDef>,
        target_indexes: &[usize],
        designated: Option<usize>,
        sequences: Option<Arc<SequenceAllocator>>,
    ) -> Self {
        let mut target_map = vec![None; schema.len()];
        for (pos, &idx) in target_indexes.iter().enumerate() {
            if idx < target_map.len() {
                target_map[idx] = Some(pos);
            }
        }
        PartitionedColumns {
            target_count: target_indexes.len(),
            schema,
            target_map,
            designated,
            ordered_dates: Vec::new(),
            by_date: BTreeMap::new(),
            total_rows: 0,
            sequences,
            capture: None,
            expr_defaults: Vec::new(),
            generated: Vec::new(),
            has_generated: false,
            eval_dict: None,
            eval_now_ns: 0,
            allow_fewer_values: false,
        }
    }

    /// Permit a value tuple shorter than the target list (PostgreSQL's
    /// no-column-list INSERT rule). Only the INSERT builders set this;
    /// COPY and explicit column lists remain exact-count.
    pub(crate) fn allow_fewer_values(&mut self) {
        self.allow_fewer_values = true;
    }

    /// Attach compiled constraint expressions from `handle`. On a
    /// constraint-free table this is a single empty-state check: no
    /// allocations beyond two empty vecs and the pre-existing fast
    /// path is unchanged.
    pub(crate) fn attach_enforcement(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        dict: &Arc<super::super::SymSnapshot>,
        now_ns: i64,
    ) -> Result<()> {
        let state = handle.enforcement();
        if state.is_empty() {
            return Ok(());
        }
        let compiled =
            super::super::constraints::compile_enforcement(engine, self.schema(), &state)?;
        self.expr_defaults = compiled.expr_defaults;
        self.has_generated = compiled.generated.iter().any(|g| g.is_some());
        self.generated = compiled.generated;
        self.eval_dict = Some(dict.clone());
        self.eval_now_ns = now_ns;
        Ok(())
    }

    pub(super) fn schema(&self) -> &[ColumnDef] {
        &self.schema
    }

    /// Capture the materialised (default-resolved) row of every subsequent
    /// push, in schema order, for `INSERT... RETURNING`.
    pub(crate) fn enable_returning_capture(&mut self) {
        if self.capture.is_none() {
            self.capture = Some(self.schema.iter().map(empty_column_for_def).collect());
        }
    }

    /// Take the captured RETURNING columns (empty when capture was off).
    pub(crate) fn take_returning_capture(&mut self) -> Vec<ColumnData> {
        self.capture.take().unwrap_or_default()
    }

    pub(crate) fn total_rows(&self) -> u64 {
        self.total_rows
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.total_rows == 0
    }

    /// Returns (partition date, parsed designated-timestamp ns when
    /// the scalar was textual/timestamp, so `push_row` need not parse
    /// the timestamp column a second time).
    fn partition_date(&self, row: &[RawScalar<'_>]) -> Result<(Date, Option<i64>)> {
        match self.designated {
            Some(didx) => {
                let targeted = self
                    .target_map
                    .get(didx)
                    .copied()
                    .flatten()
                    .and_then(|pos| row.get(pos));
                let explicit_default = matches!(targeted, Some(RawScalar::Default));
                // An untargeted designated column (or an explicit
                // `DEFAULT` cell) falls back to its schema default for
                // routing; an explicitly targeted NULL still errors.
                let default_owned = if targeted.is_none() || explicit_default {
                    match resolve_default_scalar(&self.schema, self.sequences.as_ref(), didx)? {
                        d @ Some(_) => d,
                        None => eval_row_default_for(
                            &self.expr_defaults,
                            self.eval_dict.as_ref(),
                            didx,
                            self.eval_now_ns,
                        )?,
                    }
                } else {
                    None
                };
                let scalar: &RawScalar<'_> = if explicit_default {
                    default_owned.as_ref().unwrap_or(&RawScalar::Null)
                } else {
                    targeted
                        .or(default_owned.as_ref())
                        .unwrap_or(&RawScalar::Null)
                };
                match scalar {
                    RawScalar::Null => Err(Error::TypeError(
                        "cannot insert NULL into the designated timestamp column".into(),
                    )),
                    RawScalar::Timestamp(ns) => {
                        let s = convert_temporal_ns(SqlType::Timestamp, *ns, &self.schema[didx]);
                        Ok((date_of_timestamp_ns(s)?, Some(s)))
                    }
                    RawScalar::TimestampTz(ns) => {
                        // funnel-identity into a timestamptz
                        // designated column stores the ns directly.
                        let def = &self.schema[didx];
                        let s = if def.is_timestamptz() {
                            *ns
                        } else {
                            convert_temporal_ns(SqlType::TimestampTz, *ns, def)
                        };
                        Ok((date_of_timestamp_ns(s)?, Some(s)))
                    }
                    RawScalar::Date(ns) => {
                        let s = convert_temporal_ns(SqlType::Date, *ns, &self.schema[didx]);
                        Ok((date_of_timestamp_ns(s)?, Some(s)))
                    }
                    RawScalar::Text(t) => {
                        // The designated column stores this ns
                        // directly (push_row fast path), so parse it
                        // exactly as column_append would: offset-less
                        // text into a TIMESTAMPTZ column reads in the
                        // session zone; DATE takes its calendar day.
                        let def = &self.schema[didx];
                        let ns = if def.is_timestamptz() {
                            parse_timestamptz_ns(t, super::super::tz::current_zone())?
                        } else if def.is_date() {
                            parse_date_ns(t)?
                        } else if def.is_time() {
                            parse_time_ns(t)?
                        } else {
                            parse_timestamp_ns(t)?
                        };
                        Ok((date_of_timestamp_ns(ns)?, Some(ns)))
                    }
                    RawScalar::OwnedText(t) => {
                        let def = &self.schema[didx];
                        let ns = if def.is_timestamptz() {
                            parse_timestamptz_ns(t, super::super::tz::current_zone())?
                        } else if def.is_date() {
                            parse_date_ns(t)?
                        } else if def.is_time() {
                            parse_time_ns(t)?
                        } else {
                            parse_timestamp_ns(t)?
                        };
                        Ok((date_of_timestamp_ns(ns)?, Some(ns)))
                    }
                    other => Err(Error::TypeError(format!(
                        "designated timestamp column has a {} value",
                        other.kind()
                    ))),
                }
            }
            None => Ok((Date::new(1970, 1, 1)?, None)),
        }
    }

    pub(crate) fn push_row(&mut self, row: &[RawScalar<'_>]) -> Result<()> {
        // With no explicit column list PostgreSQL maps the supplied
        // values to the first N columns and defaults the rest (F2);
        // an explicit list and COPY keep the exact-count rule.
        if row.len() > self.target_count
            || (!self.allow_fewer_values && row.len() != self.target_count)
        {
            return Err(Error::TypeError(format!(
                "INSERT supplies {} values for {} target columns",
                row.len(),
                self.target_count
            )));
        }
        let (date, ts_ns) = self.partition_date(row)?;
        let cols = match self.by_date.get_mut(&date) {
            Some(cols) => cols,
            None => {
                self.ordered_dates.push(date);
                let cols: Vec<ColumnData> = self.schema.iter().map(empty_column_for_def).collect();
                self.by_date.insert(date, cols);
                self.by_date.get_mut(&date).expect("just inserted")
            }
        };
        // Per-row atomicity: COPY keeps one builder across chunks and
        // flushes the complete rows buffered before a bad row, so a
        // row that fails mid-push must roll back the columns already
        // pushed for it (otherwise column lengths desync and the
        // flushed batch appends a torn row).
        // All columns share one length between rows (the invariant
        // this rollback restores), so a single base length suffices.
        let base_len = cols.first().map_or(0, column_len);
        let capture_base_len = self
            .capture
            .as_ref()
            .map(|c| c.first().map_or(0, column_len))
            .unwrap_or(0);
        let mut push_result: Result<()> = Ok(());
        for (idx, def) in self.schema.iter().enumerate() {
            // Reuse the timestamp parsed for partition routing.
            if self.designated == Some(idx) {
                if let Some(ns) = ts_ns {
                    if let ColumnData::Timestamp(out) = &mut cols[idx] {
                        out.push(ns);
                        // The designated column takes this fast path and
                        // `continue` s below, so mirror the value into the
                        // RETURNING capture too or its columns desync.
                        if let Some(rc) = self.capture.as_mut() {
                            if let ColumnData::Timestamp(cap) = &mut rc[idx] {
                                cap.push(ns);
                            }
                        }
                        continue;
                    }
                }
            }
            let target_pos = self.target_map[idx];
            // A missing cell means a trailing column of a no-column-list
            // INSERT with fewer values than columns: treat it exactly
            // like an explicit DEFAULT (F2).
            let cell = target_pos.and_then(|pos| row.get(pos));
            let explicit_default = matches!(cell, Some(RawScalar::Default));
            // GENERATED ALWAYS AS (...) STORED columns are computed by
            // the post-pass below. An explicit non-DEFAULT value is
            // refused with 428C9 (DEFAULT is allowed and recomputed).
            if self.has_generated && self.generated.get(idx).is_some_and(|g| g.is_some()) {
                if cell.is_some() && !explicit_default {
                    push_result = Err(Error::GeneratedColumn(format!(
                        "cannot insert a non-DEFAULT value into generated column \"{}\"",
                        def.name
                    )));
                    break;
                }
                continue;
            }
            // Omission fill (design §4.1): an untargeted column takes
            // its schema default when it has one, else the NULL
            // sentinel — the single point covering VALUES column
            // lists, fast INSERT, executemany and COPY subsets.
            // A serial default is special: the leader allocates a
            // concrete value here, before rows are materialised/logged
            // (design §10.3). An explicit NULL into a serial column is
            // rejected at ingest (decision D9, SQLSTATE 23502).
            let is_serial = matches!(def.default, Some(ColumnDefault::NextVal(_)));
            let (default_owned, use_row) = if cell.is_some() && !explicit_default {
                (None, true)
            } else {
                // Untargeted column or explicit `DEFAULT`: one shared
                // resolver so a serial default allocates a fresh id in
                // both cases (design §10.3). Volatile expression
                // defaults are evaluated per row here.
                match resolve_default_scalar(&self.schema, self.sequences.as_ref(), idx) {
                    Ok(Some(d)) => (Some(d), false),
                    Ok(None) => match eval_row_default_for(
                        &self.expr_defaults,
                        self.eval_dict.as_ref(),
                        idx,
                        self.eval_now_ns,
                    ) {
                        Ok(d) => (d, false),
                        Err(e) => {
                            push_result = Err(e);
                            break;
                        }
                    },
                    Err(e) => {
                        push_result = Err(e);
                        break;
                    }
                }
            };
            let scalar: &RawScalar<'_> = if use_row {
                let cell = cell.expect("use_row implies a present cell");
                if is_serial && matches!(cell, RawScalar::Null) {
                    push_result = Err(Error::NotNull(format!(
                        "null value in column {:?} violates not-null constraint",
                        def.name
                    )));
                    break;
                }
                cell
            } else {
                default_owned.as_ref().unwrap_or(&RawScalar::Null)
            };
            if let Err(e) = push_typed(&mut cols[idx], def, scalar) {
                push_result = Err(e);
                break;
            }
            // Capture the SAME resolved scalar that was just stored: an
            // omitted serial column's allocated id lives only in `scalar`
            // here, so a separate capture from the caller's input would
            // return NULL for it.
            if let Some(rc) = self.capture.as_mut() {
                if let Err(e) = push_typed(&mut rc[idx], def, scalar) {
                    push_result = Err(e);
                    break;
                }
            }
        }
        // GENERATED post-pass: materialise the just-pushed row,
        // recompute every generated column (in schema order, so an
        // earlier generated column's fresh value is visible), then
        // push exactly one value into each generated column (which
        // the main loop skipped) and its RETURNING capture mirror.
        if push_result.is_ok() && self.has_generated {
            let dict = self.eval_dict.as_ref().ok_or_else(|| {
                Error::Unsupported("internal: GENERATED column without an eval dictionary".into())
            })?;
            let mut row_values: Vec<Value> = self
                .schema
                .iter()
                .enumerate()
                .map(|(i, def)| {
                    super::super::constraints::column_data_value_at(&cols[i], def, base_len, dict)
                })
                .collect();
            let now_ns = self.eval_now_ns;
            match super::super::constraints::compute_generated_row(
                &self.generated,
                &mut row_values,
                dict,
                now_ns,
            ) {
                Ok(()) => {
                    for (i, def) in self.schema.iter().enumerate() {
                        if self.generated[i].is_some() {
                            // tag by the generated expression's
                            // planned type so push_typed applies the
                            // assignment cast for the target column.
                            let gen_ty = self.generated[i]
                                .as_ref()
                                .map_or(SqlType::Null, |(e, _)| e.ty());
                            let v = match &row_values[i] {
                                Value::Timestamp(ns)
                                | Value::TimestampTz(ns)
                                | Value::Date(ns)
                                | Value::Time(ns) => match gen_ty {
                                    SqlType::TimestampTz => RawScalar::TimestampTz(*ns),
                                    SqlType::Date => RawScalar::Date(*ns),
                                    SqlType::Timestamp | SqlType::Time => RawScalar::Timestamp(*ns),
                                    _ => value_to_owned_scalar(row_values[i].clone()),
                                },
                                _ => value_to_owned_scalar(row_values[i].clone()),
                            };
                            if let Err(e) = push_typed(&mut cols[i], def, &v) {
                                push_result = Err(e);
                                break;
                            }
                            if let Some(rc) = self.capture.as_mut() {
                                if let Err(e) = push_typed(&mut rc[i], def, &v) {
                                    push_result = Err(e);
                                    break;
                                }
                            }
                        }
                    }
                }
                Err(e) => push_result = Err(e),
            }
        }
        if let Err(e) = push_result {
            for col in cols.iter_mut() {
                truncate_column(col, base_len);
            }
            if let Some(rc) = self.capture.as_mut() {
                for col in rc.iter_mut() {
                    truncate_column(col, capture_base_len);
                }
            }
            return Err(e);
        }
        self.total_rows += 1;
        Ok(())
    }

    /// Snapshot lengths for [`Self::rollback`]: total rows, the
    /// ordered-date count, and each existing partition's base
    /// column length (all columns of a partition share one length
    /// between rows — see `push_row`).
    pub(crate) fn checkpoint(&self) -> (u64, usize, Vec<(Date, usize)>) {
        (
            self.total_rows,
            self.ordered_dates.len(),
            self.by_date
                .iter()
                .map(|(&d, cols)| (d, cols.first().map_or(0, column_len)))
                .collect(),
        )
    }

    /// Undo every row pushed since `checkpoint` (coalesced
    /// executemany building directly into the accumulator: a
    /// failing execute must leave only the committed prefix).
    pub(crate) fn rollback(&mut self, cp: (u64, usize, Vec<(Date, usize)>)) {
        let (total, dates_len, lens) = cp;
        self.total_rows = total;
        let dropped: Vec<Date> = self.ordered_dates.drain(dates_len..).collect();
        for d in dropped {
            self.by_date.remove(&d);
        }
        for (date, len) in lens {
            if let Some(cols) = self.by_date.get_mut(&date) {
                for col in cols.iter_mut() {
                    truncate_column(col, len);
                }
            }
        }
        if let Some(rc) = self.capture.as_mut() {
            for col in rc.iter_mut() {
                truncate_column(col, total as usize);
            }
        }
    }

    /// Drain the accumulated partitions in first-seen date order.
    pub(crate) fn take_partitions(&mut self) -> Vec<(Date, Vec<ColumnData>)> {
        let dates = std::mem::take(&mut self.ordered_dates);
        self.total_rows = 0;
        dates
            .into_iter()
            .filter_map(|d| self.by_date.remove(&d).map(|cols| (d, cols)))
            .collect()
    }

    /// bulk INSERT..SELECT eligibility. The per-row
    /// `push_row` loop remains the fallback unless every schema
    /// column is targeted by a source column, there are no
    /// generated columns and no RETURNING capture, and every
    /// temporal target column reads a temporal source slice.
    /// Defaults/serial/GENERATED/RETURNING semantics therefore
    /// stay on the untouched per-row path.
    pub(crate) fn bulk_eligible(&self, cols: &[crate::ResultColumn], nrows: usize) -> bool {
        if self.capture.is_some() || self.has_generated {
            return false;
        }
        self.schema.iter().enumerate().all(|(j, def)| {
            let Some(pos) = self.target_map.get(j).copied().flatten() else {
                return false;
            };
            let Some(col) = cols.get(pos) else {
                return false;
            };
            if def.ty == ColumnType::Timestamp {
                match result_temporal_src(col) {
                    Some((_, slice)) => slice.len() >= nrows,
                    None => false,
                }
            } else {
                true
            }
        })
    }

    /// append a whole INSERT..SELECT result set through
    /// per-column temporal plans decided once (zone resolved
    /// once), instead of per-row `push_row` + `push_typed` +
    /// memo lookup. Rows are appended in same-date runs into the
    /// same partitioned columns `push_row` builds; designated
    /// routing uses the same converted ns and `date_of` as
    /// `partition_date`. On error the builder is discarded by
    /// the caller before anything is appended to the table
    /// (the INSERT..SELECT build is all-or-nothing), so no
    /// per-run rollback is needed here.
    pub(crate) fn push_rows_bulk(
        &mut self,
        cols: &[crate::ResultColumn],
        nrows: usize,
        cancel: Option<&crate::CancelToken>,
    ) -> Result<()> {
        enum ColPlan {
            Temporal(TemporalPlan, usize),
            Other(usize),
        }
        let mut plans: Vec<ColPlan> = Vec::with_capacity(self.schema.len());
        let mut needs_zone = false;
        for (j, def) in self.schema.iter().enumerate() {
            let pos = self.target_map[j].expect("bulk eligibility: targeted");
            if def.ty == ColumnType::Timestamp {
                let (src, _) = result_temporal_src(&cols[pos]).expect("bulk eligibility: temporal");
                let plan = temporal_plan(src, def).expect("temporal def");
                needs_zone |= matches!(
                    plan,
                    TemporalPlan::WallToUtc
                        | TemporalPlan::UtcToWall
                        | TemporalPlan::UtcToWallDate
                        | TemporalPlan::UtcToWallTime
                );
                plans.push(ColPlan::Temporal(plan, pos));
            } else {
                plans.push(ColPlan::Other(pos));
            }
        }
        let zone = if needs_zone {
            super::super::tz::current_zone()
        } else {
            super::super::tz::Zone::utc()
        };
        let desig_plan: Option<(usize, TemporalPlan)> = self.designated.map(|d| match plans[d] {
            ColPlan::Temporal(p, pos) => (pos, p),
            ColPlan::Other(_) => unreachable!("designated is a timestamp column"),
        });
        let mut cache = (0i64, 0i64, false);
        let date_at = |ri: usize, cache: &mut (i64, i64, bool)| -> Result<Date> {
            match desig_plan {
                None => Ok(Date::new(1970, 1, 1)?),
                Some((pos, plan)) => {
                    let (_, slice) = result_temporal_src(&cols[pos])
                        .expect("bulk eligibility: designated temporal");
                    match slice.get(ri) {
                        Some(Some(x)) => {
                            let stored = apply_temporal_plan(plan, *x, &zone, cache);
                            date_of_timestamp_ns(stored)
                        }
                        _ => Err(Error::TypeError(
                            "cannot insert NULL into the designated timestamp column".to_string(),
                        )),
                    }
                }
            }
        };
        let mut ri = 0usize;
        while ri < nrows {
            check_token(cancel)?;
            let date = date_at(ri, &mut cache)?;
            let mut end = ri + 1;
            while end < nrows && date_at(end, &mut cache)? == date {
                end += 1;
            }
            let cols_out = match self.by_date.get_mut(&date) {
                Some(c) => c,
                None => {
                    self.ordered_dates.push(date);
                    let c: Vec<ColumnData> = self.schema.iter().map(empty_column_for_def).collect();
                    self.by_date.insert(date, c);
                    self.by_date.get_mut(&date).expect("just inserted")
                }
            };
            for (j, plan) in plans.iter().enumerate() {
                let def = &self.schema[j];
                match plan {
                    ColPlan::Temporal(tp, pos) => {
                        let (_, slice) =
                            result_temporal_src(&cols[*pos]).expect("bulk eligibility");
                        if let ColumnData::Timestamp(out) = &mut cols_out[j] {
                            append_temporal_slice(out, &slice[ri..end], *tp, &zone);
                        }
                    }
                    ColPlan::Other(pos) => {
                        for k in ri..end {
                            let s = RawScalar::from_result_column(&cols[*pos], k);
                            push_typed(&mut cols_out[j], def, &s)?;
                        }
                    }
                }
            }
            self.total_rows += (end - ri) as u64;
            ri = end;
        }
        Ok(())
    }
}

/// Batched hits for one mutation chunk, in the shape of
/// [`UpdateTaskHits`]: physical positions whose arbiter key is in
/// the batch (and whose precomputed WHERE held), with their new
/// values aligned per assigned column.
pub(super) fn batch_chunk_hits(
    batch: &BatchConflictUpdate,
    chunk: &ChunkView<'_>,
    schema: &[ColumnDef],
    dict: &SymSnapshot,
    phys: &[u32],
    is_deleted: &dyn Fn(u32) -> bool,
) -> Result<UpdateTaskHits> {
    let mut matched: Vec<u32> = Vec::new();
    let mut per_col: BTreeMap<usize, Vec<Value>> = BTreeMap::new();
    for (li, &pos) in phys.iter().enumerate().take(chunk.len) {
        if is_deleted(pos) {
            continue;
        }
        let Some(key) = batch_key_of(batch, chunk, schema, dict, li)? else {
            continue;
        };
        let Some(&slot) = batch.by_key.get(&key) else {
            continue;
        };
        let Some(new_values) = &batch.actions[slot].new_values else {
            continue;
        };
        matched.push(pos);
        for (col_idx, v) in new_values {
            per_col.entry(*col_idx).or_default().push(v.clone());
        }
    }
    if matched.is_empty() {
        return Ok(None);
    }
    Ok(Some((matched, per_col.into_iter().collect())))
}

/// Replace every deferred numeric literal in a parsed fast INSERT with a
/// typed value: direct `Float` for DOUBLE/REAL (the N5 regression fix —
/// no `Decimal` is built for those cells), exact `Numeric` elsewhere.
/// Called once per statement, not per row.
pub(super) fn resolve_fast_numbers(
    parsed: &mut FastInsert,
    target_types: &[ColumnType],
) -> Result<()> {
    for row in &mut parsed.rows {
        for (j, cell) in row.iter_mut().enumerate() {
            resolve_fast_value(cell, target_types.get(j).copied())?;
        }
    }
    Ok(())
}

pub(super) fn fast_builder(
    engine: &crate::Engine,
    parsed: &FastInsert,
) -> Result<(Arc<TableHandle>, PartitionedColumns, Vec<ColumnType>)> {
    let handle = engine.lookup_table(&parsed.table)?;
    let schema = handle.schema().to_vec();
    reject_serial_in_raft(engine, &schema)?;
    let target_indexes = resolve_target_indexes(&schema, parsed.target_columns.as_deref())?;
    let target_types: Vec<ColumnType> = target_indexes.iter().map(|&i| schema[i].ty).collect();
    let designated = handle.designated_ts_index();
    let mut builder = PartitionedColumns::new_with_sequences(
        schema,
        &target_indexes,
        designated,
        Some(engine.sequences()),
    );
    let dict = engine.symbol_snapshot();
    builder.attach_enforcement(engine, &handle, &dict, wall_now_ns())?;
    // F2: only relax the exact-count rule when the table has a GENERATED
    // column whose value can be omitted (see build_insert_partitions).
    if parsed.target_columns.is_none() && builder.has_generated {
        builder.allow_fewer_values();
    }
    Ok((handle, builder, target_types))
}

pub(super) fn push_fast_row<'a>(
    builder: &mut PartitionedColumns,
    template_row: &'a [FastValue],
    sql: &'a str,
    params: &[Value],
    hints: &[Option<u32>],
    scalars: &mut Vec<RawScalar<'a>>,
) -> Result<()> {
    // One scratch Vec for the whole statement: a fresh allocation per
    // row (1000/10000 rows per INSERT) showed up as pure overhead.
    scalars.clear();
    for t in template_row.iter() {
        // tagged temporal scalars (typed literals, casts and
        // bound parameters alike) convert centrally in `push_typed`;
        // the per-template special case here only saw shallow
        // literal casts and missed every parameter.
        scalars.push(eval_fast_value(t, sql, params, hints)?);
    }
    builder.push_row(scalars)
}

/// Manual-replication read-only rejection, mirroring the pre-check in
/// `execute_plan` (which runs before any table lookup on the AST
/// path): a replica/fenced node must report `ReadOnlyReplica` even
/// when the target table does not exist. Raft mode skips this: the
/// propose path itself returns NotLeader (25006).
pub(super) fn fast_write_reject(engine: &crate::Engine) -> Option<Error> {
    let state = engine.replication()?;
    #[cfg(feature = "server")]
    let raft_active = engine.raft_runtime().is_some();
    #[cfg(not(feature = "server"))]
    let raft_active = false;
    if !raft_active && !state.is_write_allowed() {
        Some(state.read_only_error())
    } else {
        None
    }
}

/// Retained-bytes estimate for one set of bound parameter values:
/// one `Value` cell per parameter plus owned text payload bytes
/// (the only heap-carrying `Value` variant). fix
///: extended-protocol payloads were counted
/// nowhere — `fast_insert_estimate` runs before `push_fast_row`
/// resolves `params`, so a Bind with megabyte-scale string
/// parameters sailed past a small session limit while the same
/// bytes as SQL literals were refused. One pass over the parameter
/// slice headers (no allocation, no copying); binding touches the
/// same headers again when it resolves them.
pub(super) fn fast_param_payload_bytes(params: &[Value]) -> u64 {
    let cell = std::mem::size_of::<Value>() as u64 + 24;
    let mut bytes = (params.len() as u64).saturating_mul(cell);
    for p in params {
        if let Value::Text(s) = p {
            bytes = bytes.saturating_add(s.len() as u64);
        }
    }
    bytes
}

/// Parted (symbol-clustered) body index for a source, when the
/// partition was sealed clustered: `(cluster column idx, index)`.
/// Disk detection is per-partition (`.attrs` cluster line +
/// `.parted`), independent of table config, so offline-converted
/// partitions qualify too; memory tables use their seal record.
pub(super) fn source_parted(
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
) -> Option<(usize, std::sync::Arc<crate::attributes::PartedIndex>)> {
    match source {
        PartitionSource::Disk { partition, .. } => {
            let (col, pi) = partition.cluster_parted_index().ok().flatten()?;
            let idx = schema.iter().position(|c| c.name == col)?;
            Some((idx, pi))
        }
        PartitionSource::Mem { .. } => {
            let col_idx = handle.cluster_col_idx()?;
            let pi = handle.parted_index_for(date).ok().flatten()?;
            Some((col_idx, pi))
        }
        PartitionSource::Empty { .. } => None,
    }
}

pub(super) struct SingleTable {
    pub(super) slots: Vec<SingleSlot>,
    pub(super) mask: usize,
    used: usize,
}

impl SingleTable {
    pub(super) fn new() -> Self {
        let cap = 2048usize;
        SingleTable {
            slots: vec![
                SingleSlot {
                    word: 0,
                    gid: SINGLE_EMPTY
                };
                cap
            ],
            mask: cap - 1,
            used: 0,
        }
    }

    #[inline]
    pub(super) fn hash(word: u64, is_null: bool) -> usize {
        let mut h = word ^ u64::from(is_null).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        h = h.rotate_left(27).wrapping_mul(FX_SEED);
        h ^= h >> 29;
        h as usize
    }

    /// `(gid, inserted)` for `word`; `new_gid` is stored on a miss.
    pub(super) fn get_or_insert(&mut self, word: u64, is_null: bool, new_gid: u32) -> (u32, bool) {
        loop {
            let mut idx = Self::hash(word, is_null) & self.mask;
            loop {
                let slot = self.slots[idx];
                if slot.gid == SINGLE_EMPTY {
                    if (self.used + 1) * 10 > self.slots.len() * 7 {
                        self.grow();
                        break;
                    }
                    self.slots[idx] = SingleSlot {
                        word,
                        gid: new_gid | if is_null { SINGLE_NULL_BIT } else { 0 },
                    };
                    self.used += 1;
                    return (new_gid, true);
                }
                if slot.word == word && ((slot.gid >> 31) == u32::from(is_null)) {
                    return (slot.gid & !SINGLE_NULL_BIT, false);
                }
                idx = (idx + 1) & self.mask;
            }
        }
    }

    fn grow(&mut self) {
        let new_cap = self.slots.len() * 2;
        let new_mask = new_cap - 1;
        let mut new_slots = vec![
            SingleSlot {
                word: 0,
                gid: SINGLE_EMPTY
            };
            new_cap
        ];
        for slot in self.slots.iter().filter(|s| s.gid != SINGLE_EMPTY) {
            let is_null = slot.gid & SINGLE_NULL_BIT != 0;
            let mut idx = Self::hash(slot.word, is_null) & new_mask;
            while new_slots[idx].gid != SINGLE_EMPTY {
                idx = (idx + 1) & new_mask;
            }
            new_slots[idx] = *slot;
        }
        self.slots = new_slots;
        self.mask = new_mask;
    }
}

/// The designated-timestamp storage slice of `chunk` row-aligned
/// with the chunk, when the column is present as a timestamp slice.
pub(super) fn chunk_ts_slice<'a>(chunk: &ChunkView<'a>, idx: usize) -> Option<&'a [i64]> {
    match chunk.slices.get(idx).and_then(|s| s.as_ref()) {
        Some(ChunkCol::Storage(ColumnSlice::Timestamp(v))) => Some(v),
        _ => None,
    }
}

pub(super) fn run_row_chunk(plan: &SelectPlan, chunk: &ChunkView<'_>) -> Result<Vec<Entry>> {
    let mask = where_mask(plan.where_expr.as_ref(), chunk)?;
    let mut proj_vectors = Vec::with_capacity(plan.projection.len());
    for item in &plan.projection {
        proj_vectors.push(eval_expr_for_rows(&item.expr, chunk, &|i| {
            mask.get(i).copied().unwrap_or(false)
        })?);
    }
    let mut order_vectors = Vec::with_capacity(plan.order_by.len());
    for item in &plan.order_by {
        order_vectors.push(eval_expr_for_rows(&item.expr, chunk, &|i| {
            mask.get(i).copied().unwrap_or(false)
        })?);
    }
    let mut proj_slots: Vec<Option<(u32, Value)>> = vec![None; proj_vectors.len()];
    let mut order_slots: Vec<Option<(u32, Value)>> = vec![None; order_vectors.len()];
    let mut entries = Vec::with_capacity(mask.iter().filter(|&&k| k).count());
    for (i, &keep) in mask.iter().enumerate() {
        if !keep {
            continue;
        }
        let values: Vec<Value> = proj_vectors
            .iter()
            .zip(proj_slots.iter_mut())
            .map(|(v, slot)| get_value_run_memo(v, i, chunk.dict, slot))
            .collect();
        let keys: Vec<Value> = order_vectors
            .iter()
            .zip(order_slots.iter_mut())
            .map(|(v, slot)| get_value_run_memo(v, i, chunk.dict, slot))
            .collect();
        entries.push(Entry { values, keys });
    }
    Ok(entries)
}

/// One chunk task's direct column-wise row output (Phase 7c Q11):
/// projected columns built typed-vector by typed-vector plus a flat
/// row-major array of ORDER BY key values (`kept * order_by.len()`),
/// avoiding the two heap allocations per row `Entry { values, keys }`
/// cost on large row results (measured ~250ns/row/col).
pub(super) struct DirectChunk {
    pub(super) cols: Vec<ResultColumn>,
    pub(super) keys: Vec<DirectKey>,
    pub(super) kept: usize,
    /// Round 4 (#226): shared per-partition dictionary bytes for
    /// `DirectKey::TextDense` cells (`part` indexes this vec,
    /// chunk-local until `finalize_direct_chunks` remaps them onto
    /// its global partition list).
    pub(super) dense_parts: Vec<std::sync::Arc<Vec<Box<[u8]>>>>,
}

/// Direct column-wise twin of [`run_row_chunk`].
pub(super) fn run_row_chunk_direct(
    plan: &SelectPlan,
    chunk: &ChunkView<'_>,
) -> Result<DirectChunk> {
    let prof = exec_profile_enabled();
    let t0 = prof.then(std::time::Instant::now);
    let mask = where_mask(plan.where_expr.as_ref(), chunk)?;
    let kept = mask.iter().filter(|&&k| k).count();
    let all_keep = kept == mask.len();
    let mask_ms = t0.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3);
    let t1 = prof.then(std::time::Instant::now);
    let mut cols: Vec<ResultColumn> = Vec::with_capacity(plan.projection.len());
    for item in &plan.projection {
        let v = eval_expr_for_rows(&item.expr, chunk, &|i| {
            mask.get(i).copied().unwrap_or(false)
        })?;
        let mut col = vector_to_result_column(&v, item.expr.ty(), chunk.len, chunk.dict);
        if !all_keep {
            compact_result_column(&mut col, &mask, kept);
        }
        cols.push(col);
    }
    let conv_ms = t1.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3);
    let mut keys: Vec<DirectKey> = Vec::new();
    let mut dense_parts: Vec<std::sync::Arc<Vec<Box<[u8]>>>> = Vec::new();
    if !plan.order_by.is_empty() {
        let mut order_vectors = Vec::with_capacity(plan.order_by.len());
        for item in &plan.order_by {
            order_vectors.push(eval_expr_for_rows(&item.expr, chunk, &|i| {
                mask.get(i).copied().unwrap_or(false)
            })?);
        }
        keys.reserve(kept * order_vectors.len());
        let mut order_slots: Vec<Option<(u32, Value)>> = vec![None; order_vectors.len()];
        // Round 4 (#226): per order-vector, the dense-parts index
        // for a plain TEXT column carrying dense ids + shared
        // dictionary bytes (else `None` -> materialised `Val`).
        let mut order_parts: Vec<Option<u32>> = Vec::with_capacity(order_vectors.len());
        for v in &order_vectors {
            let p = match v {
                Vector::TextVarSlice {
                    dense: Some(dense), ..
                } if dense.dict_bytes.is_some() => {
                    let arc = dense.dict_bytes.expect("checked above").clone();
                    let idx = dense_parts.len() as u32;
                    dense_parts.push(arc);
                    Some(idx)
                }
                _ => None,
            };
            order_parts.push(p);
        }
        for (i, &keep) in mask.iter().enumerate() {
            if !keep {
                continue;
            }
            for (vi, (v, slot)) in order_vectors.iter().zip(order_slots.iter_mut()).enumerate() {
                // Plain symbol columns keep raw ids (4 bytes/row, no
                // string clone, no dictionary lock); finalize ranks
                // them once per column. Plain TEXT columns with
                // dense ids keep (part, dense id) the same way
                // (round 4, #226). Everything else materialises
                // as before.
                match v {
                    Vector::SymbolSlice(s) => {
                        let x = s.get(i).copied().unwrap_or(SYMBOL_NULL);
                        keys.push(DirectKey::Sym(if x == SYMBOL_NULL {
                            None
                        } else {
                            Some(x)
                        }));
                    }
                    Vector::TextVarSlice { dense, .. }
                        if order_parts.get(vi).copied().flatten().is_some() =>
                    {
                        let part = order_parts[vi].expect("checked above");
                        let id = dense
                            .and_then(|d| d.ids.get(i).copied())
                            .filter(|&x| x != crate::types::TEXT_DENSE_NULL);
                        keys.push(DirectKey::TextDense { part, id });
                    }
                    _ => keys.push(DirectKey::Val(get_value_run_memo(v, i, chunk.dict, slot))),
                }
            }
        }
    }
    if prof {
        crate::log_line!(
            "[exec-profile] row_chunk_direct len={} mask_ms={mask_ms:.3} conv_ms={conv_ms:.3} keys_ms={:.3}",
            chunk.len,
            t0.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3) - mask_ms - conv_ms
        );
    }
    Ok(DirectChunk {
        cols,
        keys,
        kept,
        dense_parts,
    })
}

pub fn execute_select<'a>(
    engine: &crate::Engine,
    plan: &'a SelectPlan,
    dict: &'a Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    if plan.source.is_some() {
        return execute_select_complex(engine, plan, dict, now_ns, stats);
    }

    // ---- gather sources -----------------------------------------------------
    // Each arm builds its own `PartitionSource` list borrowing data that
    // outlives the arm (the partition objects or the in-memory guard),
    // then hands off to `run_select`.
    match &plan.table {
        None => {
            stats.partitions_total = 0;
            stats.partitions_scanned = 0;
            stats.rows_scanned = 1;
            let sources = vec![PartitionSource::Empty { row_count: 1 }];
            run_select(plan, &sources, None, dict, now_ns, stats)
        }
        Some(table) => {
            let handle = engine.lookup_table(table)?;
            let all_dates = handle.list_dates()?;
            stats.partitions_total = all_dates.len();
            let pruning = prune_partitions(plan, handle.designated_ts_index(), dict_ref, now_ns);
            if pruning.unknown_symbol {
                stats.partitions_scanned = 0;
                stats.rows_scanned = 0;
                stats.columns_opened = plan
                    .referenced_columns
                    .iter()
                    .filter_map(|&idx| plan.schema.get(idx))
                    .map(|c| c.name.clone())
                    .collect();
                return finish_with_no_sources(plan, dict_ref, now_ns);
            }
            let scanned_dates: Vec<Date> = all_dates
                .iter()
                .copied()
                .filter(|date| date_in_pruning(*date, &pruning))
                .collect();
            stats.partitions_scanned = scanned_dates.len();

            if handle.is_in_memory() {
                let guard = handle.mem_guard().ok_or_else(|| {
                    Error::TypeError("internal: missing in-memory table guard".into())
                })?;
                let mut sources: Vec<PartitionSource<'_>> = Vec::new();
                let mut src_dates: Vec<Date> = Vec::new();
                for date in &scanned_dates {
                    if let Some(columns) = guard.get(date) {
                        let row_count = columns
                            .first()
                            .map_or(0, super::super::catalog::MemColumn::len);
                        sources.push(PartitionSource::Mem { columns, row_count });
                        src_dates.push(*date);
                    }
                }
                let conjuncts = where_conjuncts(plan);
                let (mut sels, mut sel_masks): (Vec<SourceSelection>, Vec<Vec<bool>>) = sources
                    .iter()
                    .zip(src_dates.iter())
                    .map(|(source, date)| {
                        attr_selection(
                            &handle,
                            *date,
                            &plan.schema,
                            source,
                            handle.designated_ts_index(),
                            &pruning,
                            &conjuncts,
                            dict_ref,
                            now_ns,
                            Some(engine),
                            engine.use_attributes(),
                        )
                    })
                    .unzip();
                let topk = if engine.use_attributes() {
                    topk_shape(plan, handle.designated_ts_index())
                } else {
                    None
                };
                if engine.use_attributes() {
                    if let Some((desc, k)) = topk {
                        let designated = handle.designated_ts_index();
                        for (sel, (source, date)) in
                            sels.iter_mut().zip(sources.iter().zip(src_dates.iter()))
                        {
                            let taken = std::mem::replace(sel, SourceSelection::Range(0..0));
                            *sel = match designated {
                                Some(ti) if topk_trim_ok(&taken, plan, ti) => trim_selection_topk(
                                    &handle,
                                    *date,
                                    &plan.schema,
                                    source,
                                    taken,
                                    designated,
                                    desc,
                                    k,
                                ),
                                _ => taken,
                            };
                        }
                    }
                }
                // GROUP BY <sorted key> ORDER BY <same key> LIMIT n:
                // trim each partition to the rows holding the first k
                // distinct groups (boundary group extended to its full
                // run), so a 10M-group query never builds 10M groups.
                let group_topk = if engine.use_attributes() {
                    group_topk_shape(plan, handle.designated_ts_index())
                } else {
                    None
                };
                if let Some((desc, k)) = group_topk {
                    if let Some(ti) = handle.designated_ts_index() {
                        for (sel, (source, date)) in
                            sels.iter_mut().zip(sources.iter().zip(src_dates.iter()))
                        {
                            let taken = std::mem::replace(sel, SourceSelection::Range(0..0));
                            *sel = trim_group_selection(
                                &handle,
                                *date,
                                &plan.schema,
                                source,
                                taken,
                                ti,
                                desc,
                                k,
                            );
                        }
                    }
                }
                // Read-your-own-writes overlay: this session's staged
                // rows ride as extra full-range Mem sources (never
                // attribute-selected — the indexes describe committed
                // data; the WHERE filter re-applies generically).
                let overlay_owned =
                    engine.explicit_tx_overlay(&handle, &|d| date_in_pruning(d, &pruning))?;
                for (_date, cols) in &overlay_owned {
                    let row_count = cols
                        .first()
                        .map_or(0, super::super::catalog::MemColumn::len);
                    sources.push(PartitionSource::Mem {
                        columns: cols,
                        row_count,
                    });
                    sels.push(SourceSelection::Range(0..row_count));
                    sel_masks.push(vec![false; conjuncts.len()]);
                }
                stats.rows_scanned = sels.iter().map(|s| s.len() as u64).sum();
                for (source, sel) in sources.iter().zip(sels.iter()) {
                    attr_stats_add(stats, source.row_count(), sel);
                }
                stats.columns_opened = plan
                    .referenced_columns
                    .iter()
                    .filter_map(|&idx| plan.schema.get(idx))
                    .map(|c| c.name.clone())
                    .collect();
                // Selections enforce the whole WHERE clause for
                // every source: run filter-free (see
                // `all_conjuncts_enforced`).
                let owned_plan: Option<SelectPlan>;
                let eff_plan: &SelectPlan =
                    if all_conjuncts_enforced(plan, &conjuncts, &sel_masks, topk.is_some()) {
                        let mut p = plan.clone();
                        p.where_expr = None;
                        owned_plan = Some(p);
                        owned_plan.as_ref().unwrap()
                    } else {
                        plan
                    };
                run_select(eff_plan, &sources, Some(&sels), dict, now_ns, stats)
            } else {
                let conjuncts = where_conjuncts(plan);
                // Snapshot acquisition is GROUPED under one
                // publish-read hold (atomic visibility, §3.6): a
                // statement publishing mid-query cannot straddle the
                // partitions. Attribute selection then runs in one
                // parallel pass over the acquired snapshots: the two
                // sequential loops made every all-partition query
                // (e.g. a cold-symbol aggregate over 20 daily
                // partitions) pay ~170us of serial open/selection
                // latency per partition before the scan even started.
                // Order is preserved (indexed collect); selections
                // overlap freely.
                let mut snapshots: Vec<Arc<crate::Partition>> =
                    Vec::with_capacity(scanned_dates.len());
                let mut snap_rows: Vec<usize> = Vec::with_capacity(scanned_dates.len());
                for snap in handle.disk_snapshots_grouped(&scanned_dates) {
                    let snap = snap?;
                    snap_rows.push(snap.row_count);
                    snapshots.push(snap.partition);
                }
                let mut sources: Vec<PartitionSource<'_>> = Vec::new();
                for (partition, &rc) in snapshots.iter().zip(snap_rows.iter()) {
                    sources.push(PartitionSource::Disk {
                        partition: partition.as_ref(),
                        row_count: rc,
                        deleted: partition.deleted_state().cloned(),
                    });
                }
                let stmt_ctx = super::super::stmt_context::StmtContext::capture();
                let (mut sels, mut sel_masks): (Vec<SourceSelection>, Vec<Vec<bool>>) = sources
                    .par_iter()
                    .zip(scanned_dates.par_iter())
                    .map(|(source, date)| {
                        let _ctx_guard = stmt_ctx.enter();
                        attr_selection(
                            &handle,
                            *date,
                            &plan.schema,
                            source,
                            handle.designated_ts_index(),
                            &pruning,
                            &conjuncts,
                            dict_ref,
                            now_ns,
                            Some(engine),
                            engine.use_attributes(),
                        )
                    })
                    .unzip();
                let topk = if engine.use_attributes() {
                    topk_shape(plan, handle.designated_ts_index())
                } else {
                    None
                };
                if engine.use_attributes() {
                    if let Some((desc, k)) = topk {
                        let designated = handle.designated_ts_index();
                        for (sel, (source, date)) in sels
                            .iter_mut()
                            .zip(sources.iter().zip(scanned_dates.iter()))
                        {
                            let taken = std::mem::replace(sel, SourceSelection::Range(0..0));
                            *sel = match designated {
                                Some(ti) if topk_trim_ok(&taken, plan, ti) => trim_selection_topk(
                                    &handle,
                                    *date,
                                    &plan.schema,
                                    source,
                                    taken,
                                    designated,
                                    desc,
                                    k,
                                ),
                                _ => taken,
                            };
                        }
                    }
                }
                // GROUP BY <sorted key> ORDER BY <same key> LIMIT n:
                // same per-partition prefix/suffix trim as the row path.
                let group_topk = if engine.use_attributes() {
                    group_topk_shape(plan, handle.designated_ts_index())
                } else {
                    None
                };
                if let Some((desc, k)) = group_topk {
                    if let Some(ti) = handle.designated_ts_index() {
                        for (sel, (source, date)) in sels
                            .iter_mut()
                            .zip(sources.iter().zip(scanned_dates.iter()))
                        {
                            let taken = std::mem::replace(sel, SourceSelection::Range(0..0));
                            *sel = trim_group_selection(
                                &handle,
                                *date,
                                &plan.schema,
                                source,
                                taken,
                                ti,
                                desc,
                                k,
                            );
                        }
                    }
                }
                // Tombstones inside a selection no longer decline
                // it (design section 19): Range/Ranges tasks carry
                // the partition's deleted state with the correct
                // `base_row` (the typed kernels apply the bitmap
                // word-at-a-time, the generic paths AND `!deleted`),
                // and Positions tasks pre-filter tombstoned
                // positions before gathering — so a narrow index
                // selection stays narrow instead of widening to a
                // full-partition scan for one tombstone. The one
                // exception is a top-k trimmed selection: trimming
                // kept the first/last k selection rows assuming
                // they are live, so with tombstones inside it we
                // still widen (and clear the enforced mask) rather
                // than risk returning fewer than k live rows.
                for ((sel, mask), source) in sels
                    .iter_mut()
                    .zip(sel_masks.iter_mut())
                    .zip(sources.iter())
                {
                    if (topk.is_some() || group_topk.is_some())
                        && selection_intersects_deleted(source, sel)
                    {
                        *sel = SourceSelection::Range(0..source.row_count());
                        for m in mask.iter_mut() {
                            *m = false;
                        }
                    }
                }
                // Read-your-own-writes overlay (see the mem branch):
                // staged rows as full-range Mem sources appended
                // after attribute selection, WHERE re-applied.
                let overlay_owned =
                    engine.explicit_tx_overlay(&handle, &|d| date_in_pruning(d, &pruning))?;
                for (_date, cols) in &overlay_owned {
                    let row_count = cols
                        .first()
                        .map_or(0, super::super::catalog::MemColumn::len);
                    sources.push(PartitionSource::Mem {
                        columns: cols,
                        row_count,
                    });
                    sels.push(SourceSelection::Range(0..row_count));
                    sel_masks.push(vec![false; conjuncts.len()]);
                }
                stats.rows_scanned = sels.iter().map(|s| s.len() as u64).sum();
                for (source, sel) in sources.iter().zip(sels.iter()) {
                    attr_stats_add(stats, source.row_count(), sel);
                }
                // Selections enforce the whole WHERE clause for
                // every source: run filter-free (see
                // `all_conjuncts_enforced`).
                let owned_plan: Option<SelectPlan>;
                let eff_plan: &SelectPlan =
                    if all_conjuncts_enforced(plan, &conjuncts, &sel_masks, topk.is_some()) {
                        let mut p = plan.clone();
                        p.where_expr = None;
                        owned_plan = Some(p);
                        owned_plan.as_ref().unwrap()
                    } else {
                        plan
                    };
                let result = run_select(eff_plan, &sources, Some(&sels), dict, now_ns, stats);
                // Column pruning evidence: exactly the files the scan
                // opened, deduped in first-open order.
                let mut opened: Vec<String> = Vec::new();
                for partition in &snapshots {
                    for name in partition.opened_columns() {
                        if !opened.contains(&name) {
                            opened.push(name);
                        }
                    }
                }
                stats.columns_opened = opened;
                result
            }
        }
    }
}

pub(super) fn run_select<'a>(
    plan: &'a SelectPlan,
    sources: &[PartitionSource<'a>],
    sels: Option<&[SourceSelection]>,
    dict: &'a Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();

    // Direct paths that stream raw column slices instead of
    // materialising per-row entries/values (see each helper).
    if let Some(rs) = try_distinct_symbol_direct(plan, sources, sels, dict_ref, now_ns, stats)? {
        return Ok(rs);
    }
    if let Some(rs) = try_order_stats_direct(plan, sources, sels, dict_ref, now_ns, stats)? {
        return Ok(rs);
    }

    // ---- chunk tasks ---------------------------------------------------------
    enum TaskKind<'b> {
        Range(std::ops::Range<usize>),
        Positions(&'b [u32]),
    }
    struct Task<'b> {
        source: usize,
        kind: TaskKind<'b>,
    }
    let mut tasks: Vec<Task<'_>> = Vec::new();
    let mut total_effective: usize = 0;
    for (source_idx, source) in sources.iter().enumerate() {
        stats.check_cancel()?;
        let rows = source.row_count();
        let effective: usize;
        match sels.and_then(|s| s.get(source_idx)) {
            Some(SourceSelection::Positions(positions)) => {
                effective = positions.len();
                for chunk_pos in positions.chunks(CHUNK_ROWS) {
                    tasks.push(Task {
                        source: source_idx,
                        kind: TaskKind::Positions(chunk_pos),
                    });
                }
            }
            Some(SourceSelection::Range(range)) => {
                effective = range.len();
                let mut start = range.start;
                while start < range.end {
                    let end = (start + CHUNK_ROWS).min(range.end);
                    tasks.push(Task {
                        source: source_idx,
                        kind: TaskKind::Range(start..end),
                    });
                    start = end;
                }
            }
            Some(SourceSelection::Ranges(ranges)) => {
                effective = ranges.iter().map(|r| r.len()).sum();
                for range in ranges {
                    let mut start = range.start;
                    while start < range.end {
                        let end = (start + CHUNK_ROWS).min(range.end);
                        tasks.push(Task {
                            source: source_idx,
                            kind: TaskKind::Range(start..end),
                        });
                        start = end;
                    }
                }
            }
            None => {
                effective = rows;
                let mut start = 0;
                while start < rows {
                    let end = (start + CHUNK_ROWS).min(rows);
                    tasks.push(Task {
                        source: source_idx,
                        kind: TaskKind::Range(start..end),
                    });
                    start = end;
                }
            }
        }
        total_effective = total_effective.saturating_add(effective);
        if effective == 0 && plan.is_aggregate && plan.group_by.is_empty() {
            // Ensure the single aggregate group exists even when a
            // scanned partition is empty (handled again post-merge).
            tasks.push(Task {
                source: source_idx,
                kind: TaskKind::Range(0..0),
            });
        }
    }

    let mode = if plan.is_aggregate {
        agg_mode(plan)
    } else {
        AggMode::Generic
    };
    // First/last ordering (issue #313): when the plan carries an
    // ordering column, chunk kernels keep the positional fast path
    // only if EVERY source is known time-ordered (the disk
    // partition sorted attribute). Any other source (in-memory
    // partition, explicit-tx overlay tail) switches the whole query
    // to (ts, seq) comparison so partial merges stay exact either
    // way. `source_offsets` gives each source's global storage
    // sequence base for tie-breaking.
    let fl_positional_all = match plan.fl_ts_idx {
        None => true,
        Some(fl_idx) => {
            let ts_name = plan.schema.get(fl_idx).map(|c| c.name.clone());
            !sources.is_empty()
                && sources.iter().all(|source| match source {
                    PartitionSource::Disk { partition, .. } => match &ts_name {
                        Some(name) => partition.sorted_attr(name).unwrap_or(false),
                        None => false,
                    },
                    _ => false,
                })
        }
    };
    let mut source_offsets: Vec<u64> = Vec::with_capacity(sources.len());
    {
        let mut acc = 0u64;
        for source in sources {
            source_offsets.push(acc);
            acc += source.row_count() as u64;
        }
    }
    // Direct column-wise row output (Phase 7c Q11) for plain row
    // queries; DISTINCT keeps the Entry path (dedup needs rows).
    let direct_rows = !plan.is_aggregate && !plan.distinct;
    // ORDER BY... LIMIT with a bounded candidate set: reduce each chunk
    // to its local top-K before retaining it, so `outputs` holds O(chunks*K)
    // rows rather than the whole scanned table. The global stable sort in
    // `finalize_direct_chunks` then runs on the small merged candidate set.
    let topk_k = if direct_rows {
        direct_topk_k(plan)
    } else {
        None
    };

    // Bound memory before we allocate: a plain row query retains
    // roughly one row per selected source row, and we know that count
    // up front. Charging here means a whole-table ORDER BY is rejected
    // *before* its output relation is built. Aggregates cannot be
    // charged per scanned row (count(*) over a billion rows is cheap),
    // so they are charged per produced chunk below instead.
    let charge_upfront = !plan.is_aggregate;
    if charge_upfront {
        let width = plan
            .projection
            .len()
            .saturating_add(plan.order_by.len())
            .max(1) as u64;
        // 32 bytes per projected/order cell matches the observed peak
        // (~100 bytes/row for a two-column, two-key ORDER BY) closely
        // enough to reject before the real allocation fills memory.
        // With a bounded top-K reduction the retained set is at most one
        // candidate set per chunk, not one entry per scanned row.
        let charge_rows = match topk_k {
            Some(k) => (tasks.len() as u64)
                .saturating_mul(k as u64)
                .min(total_effective as u64),
            None => total_effective as u64,
        };
        let bytes = charge_rows.saturating_mul(width).saturating_mul(32);
        crate::sql::mem_budget::charge(bytes)?;
    }
    // Rayon workers don't inherit the engine thread's thread-local
    // budget, so pass an explicit handle for per-chunk charges.
    let mem = crate::sql::mem_budget::current();

    let cancel_token = stats.cancel_token.clone();
    let run_task = |task: &Task<'_>| -> Result<TaskOutput> {
        // Per-chunk gate: tasks not yet started bail out immediately
        // on cancel; a running task finishes at most its current
        // CHUNK_ROWS chunk.
        check_token(cancel_token.as_deref())?;
        let source = &sources[task.source];
        match &task.kind {
            TaskKind::Range(range) => {
                let chunk = make_chunk(plan, source, range.clone(), dict_ref, now_ns)?;
                if plan.is_aggregate {
                    let fl = FlOrd::for_chunk(
                        plan,
                        &chunk,
                        fl_positional_all,
                        source_offsets[task.source] + range.start as u64,
                    );
                    Ok(match mode {
                        AggMode::Typed => {
                            TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk, &fl)?)
                        }
                        AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk, &fl)?),
                    })
                } else if direct_rows {
                    let chunk = run_row_chunk_direct(plan, &chunk)?;
                    let chunk = match topk_k {
                        Some(k) => reduce_direct_chunk_topk(plan, chunk, dict_ref, k)?,
                        None => chunk,
                    };
                    Ok(TaskOutput::Direct(chunk))
                } else {
                    Ok(TaskOutput::Rows(run_row_chunk(plan, &chunk)?))
                }
            }
            TaskKind::Positions(positions) => {
                // Defense in depth (§10.2): index position lists are
                // supersets under a bitmap — never gather a
                // tombstoned row, whatever selection produced them.
                let live_positions: Vec<u32>;
                let positions: &[u32] = match source.deleted_state() {
                    Some(state) => {
                        live_positions = positions
                            .iter()
                            .copied()
                            .filter(|&p| !state.is_deleted(p as usize))
                            .collect();
                        &live_positions
                    }
                    None => positions,
                };
                let mut gathered: Vec<Option<GatheredCol>> =
                    (0..plan.schema.len()).map(|_| None).collect();
                for &idx in &plan.referenced_columns {
                    let slice = source.column_slice(&plan.schema, idx)?;
                    gathered[idx] = Some(gather_probe_slice(&slice, positions));
                }
                let mut slices: Vec<Option<ChunkCol<'_>>> =
                    (0..plan.schema.len()).map(|_| None).collect();
                for (idx, g) in gathered.iter().enumerate() {
                    if let Some(g) = g {
                        slices[idx] = Some(g.chunk_col());
                    }
                }
                let chunk = ChunkView {
                    slices,
                    len: positions.len(),
                    deleted: None,
                    base_row: 0,
                    dict: dict_ref,
                    now_ns,
                };
                if plan.is_aggregate {
                    let fl = FlOrd::for_chunk(
                        plan,
                        &chunk,
                        fl_positional_all,
                        source_offsets[task.source]
                            + positions.first().copied().unwrap_or(0) as u64,
                    );
                    Ok(match mode {
                        AggMode::Typed => {
                            TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk, &fl)?)
                        }
                        AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk, &fl)?),
                    })
                } else if direct_rows {
                    let chunk = run_row_chunk_direct(plan, &chunk)?;
                    let chunk = match topk_k {
                        Some(k) => reduce_direct_chunk_topk(plan, chunk, dict_ref, k)?,
                        None => chunk,
                    };
                    Ok(TaskOutput::Direct(chunk))
                } else {
                    Ok(TaskOutput::Rows(run_row_chunk(plan, &chunk)?))
                }
            }
        }
    };

    // One statement-context snapshot on this (statement) thread,
    // re-entered per chunk task (#252, superseding the #247
    // per-piece carry): chunk tasks may run on pool workers that
    // never saw the statement entry — on the rayon global pool the
    // calling thread usually executes inline, but stolen chunks
    // already ran context-free, and the #45 writer-lane pool
    // (`pool.install` below) never runs on the calling thread at
    // all. The hub inside the snapshot is a `Mutex`-guarded Arc
    // shared with the calling thread, so publishes/staged tx
    // notifications merge back in issue order per chunk with no
    // extra plumbing.
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let collect_tasks = || -> Vec<Result<TaskOutput>> {
        tasks
            .par_iter()
            .map(|task| {
                let _ctx_guard = stmt_ctx.enter();
                run_task(task)
            })
            .map(|out| {
                let out = out?;
                if !charge_upfront {
                    if let Some(q) = &mem {
                        q.charge(out.estimated_bytes())?;
                    }
                }
                Ok(out)
            })
            .collect()
    };
    // #45 writer lane: while a writer stream is live this statement's
    // chunks run on the capped, niced scan pool (see
    // `select_scan_pool_for_statement`); otherwise the rayon global
    // pool runs them exactly as before.
    let collected = match select_scan_pool_for_statement() {
        Some(pool) => pool.install(collect_tasks),
        None => collect_tasks(),
    };
    let outputs: Vec<TaskOutput> = collect_first_error(collected)?;

    // Disk column-pruning evidence (first-open order across partitions).
    if plan.table.is_some() {
        let mut opened: Vec<String> = Vec::new();
        for source in sources {
            for name in source.opened_columns() {
                if !opened.contains(&name) {
                    opened.push(name);
                }
            }
        }
        if !opened.is_empty() {
            stats.columns_opened = opened;
        }
    }

    finalize_task_outputs(plan, outputs, mode, dict_ref, now_ns, stats.cancel_token())
}

/// Empty-scan result: row queries yield no rows; a GROUP BY-less
/// aggregate still yields its single group row.
pub(super) fn finish_with_no_sources(
    plan: &SelectPlan,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<ResultSet> {
    if !plan.is_aggregate || !plan.group_by.is_empty() {
        return entries_to_result_set(plan, Vec::new());
    }
    let states: Vec<AggState> = plan.aggregates.iter().map(fresh_agg_state).collect();
    let agg_values: Vec<Value> = states
        .iter()
        .zip(plan.aggregates.iter())
        .map(|(s, d)| finalize_agg(s, d, dict))
        .collect::<Result<Vec<Value>>>()?;
    if let Some(having) = &plan.having {
        let verdict = eval_group_expr(having, &plan.group_by, &[], &agg_values, dict, now_ns)?;
        if !matches!(verdict, Value::Bool(true)) {
            return entries_to_result_set(plan, Vec::new());
        }
    }
    let mut values = Vec::with_capacity(plan.projection.len());
    for item in &plan.projection {
        values.push(eval_group_expr(
            &item.expr,
            &plan.group_by,
            &[],
            &agg_values,
            dict,
            now_ns,
        )?);
    }
    let mut keys = Vec::with_capacity(plan.order_by.len());
    for item in &plan.order_by {
        keys.push(eval_group_expr(
            &item.expr,
            &plan.group_by,
            &[],
            &agg_values,
            dict,
            now_ns,
        )?);
    }
    let entries = apply_offset_limit(vec![Entry { values, keys }], plan.offset, plan.limit);
    entries_to_result_set(plan, entries)
}

// ---------------------------------------------------------------------------
// Phase 2b: full query dispatch (UNION), subquery rewriting, and the
// materialised-relation executor for joins / derived tables / CTEs.
// ---------------------------------------------------------------------------

/// Fixed-width epoch-aligned bucket interval (ns) implied by a
/// `date_trunc` / `time_bucket` / `xbar` expression over `ts_idx`.
/// Calendar units that are not an epoch offset (ISO week, month,
/// quarter, year) are declined so the generic path keeps their exact
/// semantics.
pub(super) fn sym_bucket_interval(expr: &Expr, ts_idx: usize) -> Option<i64> {
    let Expr::Function { name, args, .. } = expr else {
        return None;
    };
    let is_ts = |e: &Expr| matches!(e, Expr::Column { idx, .. } if *idx == ts_idx);
    match (name.as_str(), args.as_slice()) {
        ("date_trunc", [unit, ts]) if is_ts(ts) => {
            let Expr::Literal(Value::Text(u)) = unit else {
                return None;
            };
            match u.trim().to_ascii_lowercase().as_str() {
                "second" | "seconds" => Some(1_000_000_000),
                "minute" | "minutes" => Some(60_000_000_000),
                "hour" | "hours" => Some(3_600_000_000_000),
                "day" | "days" => Some(crate::sql::value::NS_PER_DAY),
                _ => None,
            }
        }
        ("time_bucket" | "xbar" | "bar", [interval, ts]) if is_ts(ts) => {
            let Expr::Literal(Value::Text(t)) = interval else {
                return None;
            };
            if t.split_whitespace().count() < 2 {
                // Compact spellings ('1h', '30m', '500ms', ...): since
                // #261 the generic parser accepts exactly what
                // `BucketSpec::from_text(.., true)` accepts, so only
                // rewrite those. Week-spelled compact forms ('1w',
                // 'w') keep the generic ISO-Monday grid instead of
                // the rewrite's fixed epoch stride; anything the
                // compact parser refuses declines to the generic path
                // (and its error) unchanged.
                let Ok(spec) = crate::sql::scalar_extra::BucketSpec::from_text(t, true) else {
                    return None;
                };
                if spec.week_weeks.is_some() {
                    return None;
                }
                return i64::try_from(spec.stride).ok().filter(|&ns| ns > 0);
            }
            crate::sql::pg_compat::parse_interval_ns(t).filter(|&ns| ns > 0)
        }
        _ => None,
    }
}

/// Output schema of a source node (mirrors the planner's computation;
/// join outputs are stored on the node).
pub(super) fn source_output_columns(
    engine: &crate::Engine,
    source: &SourcePlan,
) -> Result<Vec<CombinedColumn>> {
    Ok(match source {
        SourcePlan::Table {
            name,
            alias,
            column_aliases,
            ..
        } => {
            let handle = engine.lookup_table(name)?;
            let qualifier = alias.clone().unwrap_or_else(|| name.clone());
            let underlying = if alias.is_some() {
                Some(name.clone())
            } else {
                None
            };
            let mut cols: Vec<CombinedColumn> = handle
                .schema()
                .iter()
                .map(|c| CombinedColumn {
                    qualifier: qualifier.clone(),
                    underlying: underlying.clone(),
                    name: c.name.clone(),
                    physical_name: c.name.clone(),
                    ty: SqlType::from_column_def(c),
                })
                .collect();
            rename_output_columns(&mut cols, column_aliases)?;
            cols
        }
        SourcePlan::Derived {
            query,
            qualifier,
            column_aliases,
            ..
        } => {
            let mut cols = query.output_columns();
            for col in &mut cols {
                col.qualifier = qualifier.clone();
            }
            rename_output_columns(&mut cols, column_aliases)?;
            cols
        }
        SourcePlan::CteRef {
            query,
            name,
            alias,
            column_aliases,
            cte_column_aliases,
        } => {
            let mut cols = query.output_columns();
            rename_output_columns(&mut cols, cte_column_aliases)?;
            let qualifier = alias.clone().unwrap_or_else(|| name.clone());
            for col in &mut cols {
                col.qualifier = qualifier.clone();
                col.underlying = Some(name.clone());
            }
            rename_output_columns(&mut cols, column_aliases)?;
            cols
        }
        SourcePlan::Join { output, .. } => output.clone(),
    })
}

/// Per-partition top-`k` trim of materialisation selections.
/// Outlined (`#[inline(never)]`, round 3) so the trim loop cannot
/// perturb `materialize_table`'s shared gather codegen vs main —
/// measured +4.151% on `unsealed_post` (identical work counters)
/// with it inline, on a shape where the trim never even runs.
#[inline(never)]
fn trim_materialize_selections(
    handle: &TableHandle,
    schema: &[ColumnDef],
    sources: &[PartitionSource<'_>],
    src_dates: &[Date],
    sel_pairs: &mut [(SourceSelection, Vec<bool>)],
    ti: usize,
    desc: bool,
    k: usize,
) {
    for ((sel, _mask), (source, date)) in sel_pairs
        .iter_mut()
        .zip(sources.iter().zip(src_dates.iter()))
    {
        let taken = std::mem::replace(sel, SourceSelection::Range(0..0));
        let trimmed = trim_selection_topk(handle, *date, schema, source, taken, Some(ti), desc, k);
        *sel = if selection_intersects_deleted(source, &trimmed) {
            SourceSelection::Range(0..source.row_count())
        } else {
            trimmed
        };
    }
}

/// Materialise one base table as a relation, opening only `needed`
/// columns (plus predicate columns) and pruning partitions with the
/// pushed-down predicates (leaf-schema indexes).
pub(super) fn materialize_table(
    engine: &crate::Engine,
    name: &str,
    needed: &std::collections::HashSet<usize>,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
    // #436 residual: `(desc, k)` when the caller (ASOF left side) only
    // needs the first `k` rows by the designated-ts column. Each
    // partition/slice selection is trimmed to its own top-`k` by ts
    // (boundary ties extended) before any row is gathered, so the
    // materialised relation is a superset of the global top-`k` with
    // size independent of the table. Applied only with no pushed
    // predicates (a predicate could keep rows past the per-partition
    // prefix); tombstone-intersecting trims widen back to the full
    // range, exactly as in `execute_select`.
    topk_trim: Option<(bool, usize)>,
) -> Result<Relation> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let handle = engine.lookup_table(name)?;
    let schema = handle.schema().to_vec();
    let types: Vec<SqlType> = schema.iter().map(SqlType::from_column_def).collect();
    let mut out = Relation::empty_with_types(&types);

    let mut open: std::collections::BTreeSet<usize> = needed.iter().copied().collect();
    for pred in preds {
        let mut cols = std::collections::BTreeSet::new();
        pred.collect_columns(&mut cols);
        open.extend(cols);
    }

    let combined: Option<Expr> = if preds.is_empty() {
        None
    } else {
        let mut acc = preds[0].clone();
        for p in &preds[1..] {
            acc = Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(acc),
                right: Box::new(p.clone()),
                ty: SqlType::Bool,
            };
        }
        Some(acc)
    };
    let pruning = prune_from_where(
        combined.as_ref(),
        handle.designated_ts_index(),
        dict_ref,
        now_ns,
    );
    let all_dates = handle.list_dates()?;
    stats.partitions_total += all_dates.len();
    if pruning.unknown_symbol {
        return Ok(out);
    }
    let scanned_dates: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();
    stats.partitions_scanned += scanned_dates.len();

    // Gather partition sources (mirrors `execute_select` lifetimes).
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut snap_rows: Vec<usize> = Vec::new();
    let mem_guard;
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    let mut src_dates: Vec<Date> = Vec::new();
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        if let Some(guard) = &mem_guard {
            for date in &scanned_dates {
                if let Some(columns) = guard.get(date) {
                    let row_count = columns
                        .first()
                        .map_or(0, super::super::catalog::MemColumn::len);
                    sources.push(PartitionSource::Mem { columns, row_count });
                    src_dates.push(*date);
                }
            }
        }
    } else {
        for snap in handle.disk_snapshots_grouped(&scanned_dates) {
            let snap = snap?;
            snap_rows.push(snap.row_count);
            snapshots.push(snap.partition);
        }
        for (partition, &rc) in snapshots.iter().zip(snap_rows.iter()) {
            sources.push(PartitionSource::Disk {
                partition: partition.as_ref(),
                row_count: rc,
                deleted: partition.deleted_state().cloned(),
            });
        }
        src_dates = scanned_dates.clone();
    }
    let prof = exec_profile_enabled();
    let t_sel = prof.then(std::time::Instant::now);
    let mut sel_pairs: Vec<(SourceSelection, Vec<bool>)> = sources
        .iter()
        .zip(src_dates.iter())
        .map(|(source, date)| {
            attr_selection(
                &handle,
                *date,
                &schema,
                source,
                handle.designated_ts_index(),
                &pruning,
                preds,
                dict_ref,
                now_ns,
                Some(engine),
                engine.use_attributes(),
            )
        })
        .collect();
    if let Some((desc, k)) = topk_trim {
        if preds.is_empty() {
            if let Some(ti) = handle.designated_ts_index() {
                trim_materialize_selections(
                    &handle,
                    &schema,
                    &sources,
                    &src_dates,
                    &mut sel_pairs,
                    ti,
                    desc,
                    k,
                );
            }
        }
    }
    // Read-your-own-writes overlay: staged rows as full-range Mem
    // sources with no predicate enforced by selection (predicates
    // re-evaluate per row below, exactly as for unselected tails).
    let overlay_owned = engine.explicit_tx_overlay(&handle, &|d| date_in_pruning(d, &pruning))?;
    for (_date, cols) in &overlay_owned {
        let row_count = cols
            .first()
            .map_or(0, super::super::catalog::MemColumn::len);
        sources.push(PartitionSource::Mem {
            columns: cols,
            row_count,
        });
        sel_pairs.push((
            SourceSelection::Range(0..row_count),
            vec![false; preds.len()],
        ));
    }
    stats.rows_scanned += sel_pairs.iter().map(|(s, _)| s.len() as u64).sum::<u64>();
    for (source, (sel, _)) in sources.iter().zip(sel_pairs.iter()) {
        attr_stats_add(stats, source.row_count(), sel);
    }
    let sel_ms = t_sel.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3);
    let t_gather = prof.then(std::time::Instant::now);

    for (src_idx, source) in sources.iter().enumerate() {
        stats.check_cancel()?;
        // Conjuncts the selection already enforces exactly (see
        // `selection_enforced_mask`) are not re-evaluated per row.
        let enforced = &sel_pairs[src_idx].1;
        let live_preds: Vec<&Expr> = if enforced.len() == preds.len() {
            preds
                .iter()
                .zip(enforced.iter())
                .filter(|(_, ex)| !**ex)
                .map(|(p, _)| p)
                .collect()
        } else {
            preds.iter().collect()
        };
        if let SourceSelection::Positions(positions) = &sel_pairs[src_idx].0 {
            for pos_chunk in positions.chunks(CHUNK_ROWS) {
                stats.check_cancel()?;
                // Tombstoned positions never reach the gather (§10.2):
                // index position lists are supersets under a bitmap.
                let owned_positions: Vec<u32>;
                let pos_chunk: &[u32] = if let Some(state) = source.deleted_state() {
                    owned_positions = pos_chunk
                        .iter()
                        .copied()
                        .filter(|&p| !state.is_deleted(p as usize))
                        .collect();
                    &owned_positions
                } else {
                    pos_chunk
                };
                let mut gathered: Vec<Option<GatheredCol>> =
                    (0..schema.len()).map(|_| None).collect();
                for &idx in &open {
                    if idx < schema.len() {
                        let slice = source.column_slice(&schema, idx)?;
                        gathered[idx] = Some(gather_probe_slice(&slice, pos_chunk));
                    }
                }
                let mut slices: Vec<Option<ChunkCol<'_>>> =
                    (0..schema.len()).map(|_| None).collect();
                for (idx, g) in gathered.iter().enumerate() {
                    if let Some(g) = g {
                        slices[idx] = Some(g.chunk_col());
                    }
                }
                let chunk = ChunkView {
                    slices,
                    len: pos_chunk.len(),
                    // Positions above are already live-filtered.
                    deleted: None,
                    base_row: 0,
                    dict: dict_ref,
                    now_ns,
                };
                let mask: Option<Vec<bool>> = if live_preds.is_empty() {
                    None
                } else {
                    let mut m = vec![true; chunk.len];
                    for pred in &live_preds {
                        let tri = eval_tri(pred, &chunk)?;
                        for (i, t) in tri.iter().enumerate() {
                            if *t != 1 {
                                m[i] = false;
                            }
                        }
                    }
                    Some(m)
                };
                let kept_count = match &mask {
                    None => chunk.len,
                    Some(m) => m.iter().filter(|&&k| k).count(),
                };
                for (idx, col) in out.cols.iter_mut().enumerate() {
                    match gathered.get(idx).and_then(|g| g.as_ref()) {
                        Some(g) => {
                            if kept_count == pos_chunk.len() {
                                append_gathered_all(col, g, dict_ref);
                            } else {
                                for i in 0..pos_chunk.len() {
                                    let keep = match &mask {
                                        None => true,
                                        Some(m) => m.get(i).copied().unwrap_or(false),
                                    };
                                    if keep {
                                        push_gathered_at(col, g, i, dict_ref);
                                    }
                                }
                            }
                        }
                        None => col.extend_nulls(kept_count),
                    }
                }
                out.len += kept_count;
            }
            continue;
        }
        let scan_ranges: Vec<std::ops::Range<usize>> = match &sel_pairs[src_idx].0 {
            SourceSelection::Range(r) => vec![r.clone()],
            SourceSelection::Ranges(rs) => rs.clone(),
            SourceSelection::Positions(_) => std::iter::once(0..source.row_count()).collect(),
        };
        for sel_range in &scan_ranges {
            let rows = sel_range.end;
            let mut start = sel_range.start;
            while start < rows {
                stats.check_cancel()?;
                let end = (start + CHUNK_ROWS).min(rows);
                let range = start..end;
                // Chunk view over just the opened columns (for predicates).
                let mut slices: Vec<Option<ChunkCol<'_>>> =
                    (0..schema.len()).map(|_| None).collect();
                let mut slice_map: std::collections::HashMap<usize, ColumnSlice<'_>> =
                    std::collections::HashMap::new();
                for &idx in &open {
                    if idx < schema.len() {
                        let slice = sub_slice(source.column_slice(&schema, idx)?, range.clone());
                        slice_map.insert(idx, slice);
                    }
                }
                for (&idx, slice) in &slice_map {
                    // `ColumnSlice` is not Copy for all variants by
                    // reference sharing; rebuild the borrow via match.
                    slices[idx] = Some(match slice {
                        ColumnSlice::Bool(v) => ChunkCol::Storage(ColumnSlice::Bool(v)),
                        ColumnSlice::Short(v) => ChunkCol::Storage(ColumnSlice::Short(v)),
                        ColumnSlice::Int(v) => ChunkCol::Storage(ColumnSlice::Int(v)),
                        ColumnSlice::Long(v) => ChunkCol::Storage(ColumnSlice::Long(v)),
                        ColumnSlice::Real(v) => ChunkCol::Storage(ColumnSlice::Real(v)),
                        ColumnSlice::Float(v) => ChunkCol::Storage(ColumnSlice::Float(v)),
                        ColumnSlice::Symbol(v) => ChunkCol::Storage(ColumnSlice::Symbol(v)),
                        ColumnSlice::Timestamp(v) => ChunkCol::Storage(ColumnSlice::Timestamp(v)),
                        ColumnSlice::Numeric8 { coeff, scale } => {
                            ChunkCol::Storage(ColumnSlice::Numeric8 {
                                coeff,
                                scale: *scale,
                            })
                        }
                        ColumnSlice::Numeric16 { coeff, scale } => {
                            ChunkCol::Storage(ColumnSlice::Numeric16 {
                                coeff,
                                scale: *scale,
                            })
                        }
                        ColumnSlice::NumericVar { offsets, blob } => {
                            ChunkCol::Storage(ColumnSlice::NumericVar { offsets, blob })
                        }
                        ColumnSlice::TextVar {
                            offsets,
                            blob,
                            dense,
                        } => ChunkCol::Storage(ColumnSlice::TextVar {
                            offsets,
                            blob,
                            dense: *dense,
                        }),
                        ColumnSlice::Uuid(v) => ChunkCol::Storage(ColumnSlice::Uuid(v)),
                    });
                }
                let chunk = ChunkView {
                    slices,
                    len: range.end - range.start,
                    deleted: source.deleted_state().cloned(),
                    base_row: range.start,
                    dict: dict_ref,
                    now_ns,
                };
                // A selection may already enforce every predicate
                // (`live_preds` empty) yet still name tombstoned
                // rows: build the mask whenever this range has bits.
                let mask: Option<Vec<bool>> = if live_preds.is_empty() && !chunk.any_deleted() {
                    None
                } else {
                    let mut m = vec![true; chunk.len];
                    for pred in &live_preds {
                        let tri = eval_tri(pred, &chunk)?;
                        for (i, t) in tri.iter().enumerate() {
                            if *t != 1 {
                                m[i] = false;
                            }
                        }
                    }
                    if chunk.any_deleted() {
                        for (i, keep) in m.iter_mut().enumerate() {
                            if *keep && chunk.deleted_at(i) {
                                *keep = false;
                            }
                        }
                    }
                    Some(m)
                };
                let kept_count = match &mask {
                    None => chunk.len,
                    Some(m) => m.iter().filter(|&&k| k).count(),
                };
                // Keep-all mask: hand `None` to the append so it
                // copies slices directly instead of re-scanning the
                // mask once per column.
                let append_mask = if kept_count == chunk.len {
                    None
                } else {
                    mask.as_deref()
                };
                for (idx, col) in out.cols.iter_mut().enumerate() {
                    match slice_map.get(&idx) {
                        Some(slice) => append_slice_rows(col, slice, append_mask, dict_ref),
                        None => col.extend_nulls(kept_count),
                    }
                }
                out.len += kept_count;
                start = end;
            }
            if rows == 0 {
                // No rows to copy; nothing to append.
            }
        }
    }

    if prof {
        crate::log_line!(
            "[exec-profile] materialize_table sel_ms={sel_ms:.3} gather_ms={:.3} rows={}",
            t_gather.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3),
            out.len
        );
    }
    // Column-opened evidence (disk files actually opened; in-memory
    // names of the opened columns).
    if handle.is_in_memory() {
        for &idx in &open {
            if let Some(def) = schema.get(idx) {
                if !stats.columns_opened.contains(&def.name) {
                    stats.columns_opened.push(def.name.clone());
                }
            }
        }
    } else {
        for source in &sources {
            for name in source.opened_columns() {
                if !stats.columns_opened.contains(&name) {
                    stats.columns_opened.push(name);
                }
            }
        }
    }
    Ok(out)
}

/// Execute a source tree into a relation. `needed` holds output
/// positions the parent actually uses (column pruning); `preds` are
/// pushed-down conjuncts over this node's output positions.
pub(super) fn execute_source(
    engine: &crate::Engine,
    source: &SourcePlan,
    needed: &std::collections::HashSet<usize>,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Relation> {
    match source {
        SourcePlan::Table { name, sample, .. } => {
            let rel = materialize_table(engine, name, needed, preds, dict, now_ns, stats, None)?;
            match sample {
                None => Ok(rel),
                Some(s) => {
                    let sampled = filter_tablesample(&rel, s, now_ns);
                    filter_relation(&sampled, preds, dict.as_ref(), now_ns, stats.cancel_token())
                }
            }
        }
        SourcePlan::Derived { query, .. } | SourcePlan::CteRef { query, .. } => {
            let rel = materialize_query_relation(engine, query, dict, now_ns, stats)?;
            filter_relation(&rel, preds, dict.as_ref(), now_ns, stats.cancel_token())
        }
        SourcePlan::Join {
            left,
            right,
            join_type,
            on,
            using,
            output,
            tolerance_ns,
            strict,
            allow_following_asof,
            window: _,
        } => {
            if *join_type == JoinType::Window {
                // Reached only when a WINDOW JOIN is not its SELECT's
                // root (the planner rejects that); the dedicated
                // executor in `execute_query` handles the root shape.
                return Err(Error::Unsupported(
                    "WINDOW JOIN must be the outermost join in its SELECT".to_string(),
                ));
            }
            if *join_type == JoinType::Splice {
                return execute_splice_join(
                    engine,
                    left,
                    right,
                    on.as_ref(),
                    *tolerance_ns,
                    *strict,
                    needed,
                    preds,
                    dict,
                    now_ns,
                    stats,
                );
            }
            if *join_type == JoinType::Asof {
                return execute_asof_join(
                    engine,
                    left,
                    right,
                    on.as_ref(),
                    *tolerance_ns,
                    *strict,
                    *allow_following_asof,
                    needed,
                    preds,
                    dict,
                    now_ns,
                    None,
                    stats,
                );
            }
            let left_out = source_output_columns(engine, left)?;
            let right_out = source_output_columns(engine, right)?;
            let lwidth = left_out.len();
            // Right positions kept in the output (USING merge drops the rest).
            let right_keep: Vec<usize> = (0..right_out.len())
                .filter(|&rp| !using.iter().any(|u| name_eq(&right_out[rp].name, u)))
                .collect();

            // Split pushed predicates by side; mixed predicates and
            // (for LEFT JOIN) right-side predicates stay post-join.
            let (left_preds, right_preds, post_preds) =
                split_join_where(preds, lwidth, *join_type, &right_keep, output.len());

            // Needed positions per side (+ ON / USING implicit needs).
            let mut left_needed: std::collections::HashSet<usize> =
                std::collections::HashSet::new();
            let mut right_needed: std::collections::HashSet<usize> =
                std::collections::HashSet::new();
            for &p in needed {
                if p < lwidth {
                    left_needed.insert(p);
                } else {
                    let rank = p - lwidth;
                    if let Some(&rpos) = right_keep.get(rank) {
                        right_needed.insert(rpos);
                    }
                }
            }
            if let Some(on_expr) = on {
                for c in expr_column_set(on_expr) {
                    if c < lwidth {
                        left_needed.insert(c);
                    } else {
                        right_needed.insert(c - lwidth);
                    }
                }
            }
            for name in using {
                if let Some(pos) = left_out.iter().position(|c| name_eq(&c.name, name)) {
                    left_needed.insert(pos);
                }
                if let Some(pos) = right_out.iter().position(|c| name_eq(&c.name, name)) {
                    right_needed.insert(pos);
                }
            }

            let left_rel =
                execute_source(engine, left, &left_needed, &left_preds, dict, now_ns, stats)?;
            let right_rel = execute_source(
                engine,
                right,
                &right_needed,
                &right_preds,
                dict,
                now_ns,
                stats,
            )?;
            let joined = execute_join(
                &left_rel,
                &right_rel,
                &left_out,
                &right_out,
                *join_type,
                on.as_ref(),
                using,
                &right_keep,
                dict.as_ref(),
                now_ns,
                stats.cancel_token(),
            )?;
            stats.materialised_join_rows += joined.len as u64;
            filter_relation(
                &joined,
                &post_preds,
                dict.as_ref(),
                now_ns,
                stats.cancel_token(),
            )
        }
    }
}

/// Estimated row count of a base table (all partitions), for choosing
/// the smaller INNER JOIN build side. `None` on any lookup failure
/// (the caller then falls back to the materialised path, which
/// reports the real error). Deliberately PHYSICAL (§4.4 audit): a
/// planning estimate only — tombstones change build-side cost by a
/// factor the join choice tolerates, and exact live counts would
/// need a snapshot per table on every join.
pub(super) fn estimate_table_rows(engine: &crate::Engine, name: &str) -> Option<u64> {
    let handle = engine.lookup_table(name).ok()?;
    let dates = handle.list_dates().ok()?;
    let mut total: u64 = 0;
    if handle.is_in_memory() {
        let guard = handle.mem_guard()?;
        for date in &dates {
            if let Some(columns) = guard.get(date) {
                total += columns
                    .first()
                    .map_or(0, super::super::catalog::MemColumn::len)
                    as u64;
            }
        }
    } else {
        // Metadata-only estimate (first column file length / width):
        // opening a `Partition` here would flush and re-read the
        // schema per call, which measurably penalises every join.
        let root = engine.backend().root()?;
        let first = handle.schema().first()?;
        // Round 3 (#226): a var-blob first column (declared TEXT)
        // has width 0, which used to decline the whole estimate —
        // and with it the streaming join — for TEXT-keyed tables.
        // Its offsets file holds (rows + 1) u64 entries instead.
        let is_var = first.is_var_blob_storage();
        let width = if is_var { 8 } else { first.width() as u64 };
        if width == 0 {
            return None;
        }
        for date in &dates {
            // #343: an unconfigured tier declines the estimate
            // (metadata-only read path; never probe the hot root).
            let date_root = match engine.tier_registry() {
                Some(tiers) => tiers.date_root(*date),
                None => crate::tiering::date_root_on_disk(root, *date),
            }
            .ok()?;
            let part_root = date_root.join(name);
            let storage = crate::partition::resolve_storage_dir(&part_root);
            if crate::compression::generation_is_compressed(&storage) {
                total += crate::partition::live_partition_rows(&part_root, handle.schema()) as u64;
                continue;
            }
            let path = storage.join(crate::types::column_file_name(&first.name));
            match std::fs::metadata(&path) {
                Ok(m) => {
                    total += if is_var {
                        (m.len() / 8).saturating_sub(1)
                    } else {
                        m.len() / width
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return None,
            }
        }
    }
    Some(total)
}

/// Typed key component of one row for the SPLICE JOIN fast path
/// (plain-column keys whose storage kinds match on both sides).
/// NULL components become [`KeyVal::Null`]. Symbol ids ride as
/// `Long` values: key position distinguishes them from genuine
/// long keys, and both sides share the query dictionary snapshot.
pub(super) fn splice_fast_key_component(col: &RelCol, i: usize) -> KeyVal {
    match col {
        RelCol::Symbol(v) => match v.get(i).copied() {
            Some(id) if id != SYMBOL_NULL => KeyVal::Long(id as i64),
            _ => KeyVal::Null,
        },
        RelCol::Long(v) => match v.get(i).copied() {
            Some(x) if x != LONG_NULL => KeyVal::Long(x),
            _ => KeyVal::Null,
        },
        RelCol::Timestamp(v) => match v.get(i).copied() {
            Some(x) if x != i64::MIN => KeyVal::Long(x),
            _ => KeyVal::Null,
        },
        RelCol::Bool(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(KeyVal::Bool)
            .unwrap_or(KeyVal::Null),
        RelCol::Float(v) => match v.get(i).copied() {
            Some(x) if !rel_float_is_null(x) => KeyVal::Float(if x == 0.0 {
                0.0f64.to_bits()
            } else if x.is_nan() {
                f64::NAN.to_bits()
            } else {
                x.to_bits()
            }),
            _ => KeyVal::Null,
        },
        RelCol::Text(v) => v
            .get(i)
            .and_then(|o| o.as_ref().cloned())
            .map(KeyVal::Text)
            .unwrap_or(KeyVal::Null),
        RelCol::Numeric(v) => v
            .get(i)
            .and_then(|o| o.as_ref().cloned())
            .map(|d| KeyVal::Numeric(d.canonical_key()))
            .unwrap_or(KeyVal::Null),
        RelCol::Uuid(v) => v
            .get(i)
            .and_then(|o| o.as_ref().copied())
            .map(KeyVal::Uuid)
            .unwrap_or(KeyVal::Null),
        RelCol::Interval(v) => v
            .get(i)
            .and_then(|o| o.as_ref().copied())
            .map(|iv| KeyVal::Interval(iv.total_ns_pg()))
            .unwrap_or(KeyVal::Null),
    }
}

/// One timestamp cell for the SPLICE JOIN fast path (`i64::MIN` =
/// NULL / absent, matching the storage sentinel).
pub(super) fn splice_fast_time(col: &RelCol, i: usize) -> i64 {
    match col {
        RelCol::Timestamp(v) => v.get(i).copied().unwrap_or(i64::MIN),
        RelCol::Long(v) => v.get(i).copied().unwrap_or(i64::MIN),
        _ => i64::MIN,
    }
}

/// Whether an ORDER BY key expression is a pure per-row expression
/// over the left side (no subquery/window/aggregate nodes), so
/// evaluating it over the trimmed left relation is exact.
fn asof_topk_key_expr_ok(expr: &Expr) -> bool {
    match expr {
        Expr::Column { .. } | Expr::Literal(_) | Expr::Default => true,
        Expr::Aggregate { .. }
        | Expr::Window { .. }
        | Expr::ScalarSubquery { .. }
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::AnyAllSubquery { .. } => false,
        Expr::Unary { expr, .. } => asof_topk_key_expr_ok(expr),
        Expr::Binary { left, right, .. } => {
            asof_topk_key_expr_ok(left) && asof_topk_key_expr_ok(right)
        }
        Expr::IsNull { expr, .. } => asof_topk_key_expr_ok(expr),
        Expr::InList { expr, list, .. } => {
            asof_topk_key_expr_ok(expr) && list.iter().all(asof_topk_key_expr_ok)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            asof_topk_key_expr_ok(expr) && asof_topk_key_expr_ok(low) && asof_topk_key_expr_ok(high)
        }
        Expr::Like { expr, pattern, .. } => {
            asof_topk_key_expr_ok(expr) && asof_topk_key_expr_ok(pattern)
        }
        Expr::Case { operand, whens, .. } => {
            operand.as_ref().is_none_or(|o| asof_topk_key_expr_ok(o))
                && whens
                    .iter()
                    .all(|(w, v)| asof_topk_key_expr_ok(w) && asof_topk_key_expr_ok(v))
        }
        Expr::Cast { expr, .. } => asof_topk_key_expr_ok(expr),
        Expr::Function { args, .. } => args.iter().all(asof_topk_key_expr_ok),
        Expr::Extract { expr, .. } => asof_topk_key_expr_ok(expr),
        Expr::IsDistinctFrom { left, right, .. } => {
            asof_topk_key_expr_ok(left) && asof_topk_key_expr_ok(right)
        }
        Expr::StrictNull { args, body, .. } => {
            args.iter().all(asof_topk_key_expr_ok) && asof_topk_key_expr_ok(body)
        }
    }
}

/// Left-side top-k hint for a root ASOF join (#436), or `None` when
/// the shape is not provably trim-safe. See [`LeftTopK`].
fn asof_left_topk_hint(
    engine: &crate::Engine,
    plan: &SelectPlan,
    source: &SourcePlan,
) -> Option<LeftTopK> {
    if plan.is_aggregate
        || plan.distinct
        || !plan.distinct_on.is_empty()
        || !plan.grouping_sets.is_empty()
        || !plan.group_by.is_empty()
        || plan.having.is_some()
        || !plan.windows.is_empty()
        || plan.sample_by.is_some()
        || plan.latest_on.is_some()
        || !plan.locks.is_empty()
    {
        return None;
    }
    let limit = plan.limit?;
    if limit == 0 {
        return None;
    }
    let k = plan.offset.saturating_add(limit);
    if k == 0 || k > TOPK_K_CAP {
        return None;
    }
    let left = match source {
        SourcePlan::Join {
            left,
            join_type: JoinType::Asof,
            ..
        } => left,
        _ => return None,
    };
    let lwidth = source_output_columns(engine, left).ok()?.len();
    for item in &plan.order_by {
        if !asof_topk_key_expr_ok(&item.expr) {
            return None;
        }
        if !expr_column_set(&item.expr).iter().all(|&c| c < lwidth) {
            return None;
        }
    }
    Some(LeftTopK {
        order_by: plan.order_by.clone(),
        k,
    })
}

/// Execute a `SELECT` whose `FROM` is a join / derived table / CTE:
/// materialise the source relation (with column pruning, pushed
/// predicates and partition pruning in the leaves), then run the same
/// chunk tasks / finalization as the single-table path over it. The
/// full `WHERE` is re-evaluated per chunk (pushed conjuncts are safe
/// to reapply under the pushdown rules).
fn execute_select_complex(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let source = plan
        .source
        .as_ref()
        .ok_or_else(|| internal_err("complex select without a source"))?;
    let needed: std::collections::HashSet<usize> =
        plan.referenced_columns.iter().copied().collect();
    let mut preds: Vec<Expr> = Vec::new();
    if let Some(w) = &plan.where_expr {
        let mut conjuncts: Vec<&Expr> = Vec::new();
        collect_conjuncts(w, &mut conjuncts);
        preds = conjuncts.into_iter().cloned().collect();
    }
    // Streaming ASOF aggregate pipeline for covered shapes (never
    // materialises the joined relation).
    if let Some(result) = try_execute_asof_streaming_agg(engine, plan, &preds, dict, now_ns, stats)
    {
        return result;
    }
    // Streaming join pipeline for covered shapes (bounded memory);
    // everything else falls through to the materialised executor.
    if let Some(result) = try_execute_join_streaming(engine, plan, &preds, dict, now_ns, stats) {
        return result;
    }
    let topk_hint = asof_left_topk_hint(engine, plan, source.as_ref());
    let rel = match (topk_hint, source.as_ref()) {
        (
            Some(hint),
            SourcePlan::Join {
                left,
                right,
                join_type: JoinType::Asof,
                on,
                tolerance_ns,
                strict,
                allow_following_asof,
                ..
            },
        ) => execute_asof_join(
            engine,
            left,
            right,
            on.as_ref(),
            *tolerance_ns,
            *strict,
            *allow_following_asof,
            &needed,
            &preds,
            dict,
            now_ns,
            Some(hint),
            stats,
        )?,
        _ => execute_source(engine, source, &needed, &preds, dict, now_ns, stats)?,
    };
    // A materialised join/CTE result is already live. Charge it before
    // building per-chunk outputs so an oversized join is refused here.
    crate::sql::mem_budget::charge(
        (rel.len as u64)
            .saturating_mul(needed.len().max(1) as u64)
            .saturating_mul(32),
    )?;

    if let Some(rs) = try_plain_relation_result(plan, &rel, dict_ref, now_ns, stats.cancel_token())?
    {
        return Ok(rs);
    }
    let mode = if plan.is_aggregate {
        agg_mode(plan)
    } else {
        AggMode::Generic
    };
    let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
    let mut start = 0;
    while start < rel.len {
        let end = (start + CHUNK_ROWS).min(rel.len);
        ranges.push(start..end);
        start = end;
    }
    let prof = exec_profile_enabled();
    let t_chunks = prof.then(std::time::Instant::now);
    let cancel_token = stats.cancel_token.clone();
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let collected: Vec<Result<TaskOutput>> = ranges
        .par_iter()
        .map(|range| -> Result<TaskOutput> {
            let _ctx_guard = stmt_ctx.enter();
            check_token(cancel_token.as_deref())?;
            let chunk = relation_chunk(&rel, range.clone(), dict_ref, now_ns);
            if plan.is_aggregate {
                let fl = FlOrd::for_chunk(plan, &chunk, false, range.start as u64);
                Ok(match mode {
                    AggMode::Typed => TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk, &fl)?),
                    AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk, &fl)?),
                })
            } else {
                Ok(TaskOutput::Rows(run_row_chunk(plan, &chunk)?))
            }
        })
        .collect();
    let outputs: Vec<TaskOutput> = collect_first_error(collected)?;
    if prof {
        crate::log_line!(
            "[exec-profile] complex_chunks ms={:.3} rows={}",
            t_chunks.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3),
            rel.len
        );
    }
    finalize_task_outputs(plan, outputs, mode, dict_ref, now_ns, stats.cancel_token())
}

/// Consecutive scan units handed to one `run_select` call. Keeping
/// more than one in flight gives rayon the same parallel task pool the
/// materialised path uses, while the emitted `ResultSet` stays bounded
/// by `BATCH_UNITS * chunk_rows` rows.
const STREAM_SCAN_BATCH_UNITS: usize = 16;

pub struct SelectStreamScanner {
    /// Effective plan: a WHERE fully enforced by the index selections
    /// is stripped (exactly as in the materialised executor), and
    /// LIMIT/OFFSET are applied globally by this scanner, not per unit.
    pub(super) plan: SelectPlan,
    pub(super) dict: Arc<SymSnapshot>,
    pub(super) now_ns: i64,
    /// Statement context captured at construction (#252): the
    /// producer thread running `next_chunk` never saw statement
    /// entry, so chunks re-enter this instead of evaluating with
    /// producer-thread defaults.
    pub(super) stmt_ctx: super::super::stmt_context::StmtContext,
    pub(super) token: Option<Arc<CancelToken>>,
    pub(super) snapshots: Vec<super::super::catalog::DiskSnapshot>,
    /// Ordered `(source, unit)` scan units in row order (partition
    /// order, then selection order) — the order `run_select` finalises.
    units: Vec<(usize, StreamUnit)>,
    unit_idx: usize,
    /// Max rows emitted per `next_chunk` call (the bounded chunk).
    pub(super) chunk_rows: usize,
    pub(super) offset: usize,
    pub(super) limit: Option<usize>,
    rows_skipped: usize,
    rows_taken: usize,
    /// Remainder of the most recent parallel batch, emitted a bounded
    /// chunk at a time; `pending_row` indexes into it without draining.
    pending: Option<ResultSet>,
    pending_row: usize,
    done: bool,
}

impl SelectStreamScanner {
    /// The simple projection + WHERE (+ optional LIMIT/OFFSET) shape
    /// over a single on-disk table can be streamed. Everything that
    /// needs the whole relation (ORDER BY, GROUP BY, DISTINCT,
    /// aggregates, joins, windows, SAMPLE BY, LATEST ON) must
    /// materialise and goes through the existing SELECT path.
    pub fn supports(plan: &SelectPlan) -> bool {
        plan.source.is_none()
            && plan.table.is_some()
            // Locking clauses (FOR UPDATE/SHARE/...) must go through
            // the materialising path, which acquires row locks
            // before reading (see `Engine::acquire_select_locks`);
            // streaming would silently skip the lock.
            && plan.locks.is_empty()
            && !plan.is_aggregate
            && plan.group_by.is_empty()
            && plan.having.is_none()
            && plan.aggregates.is_empty()
            && !plan.distinct
            && plan.order_by.is_empty()
            && plan.windows.is_empty()
            && plan.sample_by.is_none()
            && plan.latest_on.is_none()
    }

    pub fn new(
        engine: Arc<crate::Engine>,
        plan: SelectPlan,
        dict: Arc<SymSnapshot>,
        now_ns: i64,
        token: Option<Arc<CancelToken>>,
        chunk_rows: usize,
    ) -> Result<Self> {
        if !Self::supports(&plan) {
            return Err(Error::Unsupported(
                "SELECT cannot stream this query shape".to_string(),
            ));
        }
        if plan.limit == Some(0) {
            // Still build the snapshots below so a zero-limit query
            // observes the same table-existence/DDL errors as the
            // materialised path; the scan itself emits no chunks.
        }
        let handle = engine.lookup_table(plan.table.as_deref().unwrap_or(""))?;
        let all_dates = handle.list_dates()?;
        let pruning = prune_partitions(&plan, handle.designated_ts_index(), dict.as_ref(), now_ns);
        let scanned_dates: Vec<Date> = if pruning.unknown_symbol {
            Vec::new()
        } else {
            all_dates
                .iter()
                .copied()
                .filter(|date| date_in_pruning(*date, &pruning))
                .collect()
        };
        if handle.is_in_memory() {
            return Err(Error::Unsupported(
                "SELECT cannot stream an in-memory table".to_string(),
            ));
        }
        let mut snapshots = Vec::with_capacity(scanned_dates.len());
        for snap in handle.disk_snapshots_grouped(&scanned_dates) {
            let snap = snap?;
            // Map the columns now: ALTER, SEAL or DROP may remove a
            // partition's files before the scan reaches it.
            for &idx in &plan.referenced_columns {
                if let Some(column) = plan.schema.get(idx) {
                    snap.partition.column(&column.name)?;
                }
            }
            snapshots.push(snap);
        }

        // Build the very same index-pruned selections the materialised
        // executor uses. Previously the scanner walked full row ranges
        // one 4096-row chunk at a time, so a grouped-symbol or ts-ranged
        // filter scanned every row and ran a single rayon task per call:
        // measurably slower than the materialised path. Now the pruned
        // positions/ranges become bounded units that `next_chunk`
        // executes in parallel batches.
        let sources: Vec<PartitionSource<'_>> = snapshots
            .iter()
            .map(|snap| PartitionSource::Disk {
                partition: snap.partition.as_ref(),
                row_count: snap.row_count,
                deleted: snap.deleted.clone(),
            })
            .collect();
        let conjuncts = where_conjuncts(&plan);
        let (sels, sel_masks): (Vec<SourceSelection>, Vec<Vec<bool>>) = sources
            .iter()
            .zip(scanned_dates.iter())
            .map(|(source, date)| {
                attr_selection(
                    &handle,
                    *date,
                    &plan.schema,
                    source,
                    handle.designated_ts_index(),
                    &pruning,
                    &conjuncts,
                    dict.as_ref(),
                    now_ns,
                    Some(engine.as_ref()),
                    engine.use_attributes(),
                )
            })
            .unzip();
        // Tombstones inside a selection do not widen it (design
        // section 19): this scanner applies no top-k trim, and
        // `run_select`'s Range tasks carry the deleted state while
        // Positions tasks pre-filter tombstoned positions, exactly
        // as in the materialised executor. Narrow selections
        // (grouped-symbol gathers, parted slices, ts ranges) stay
        // narrow; the masked kernels decide every gathered row.
        let mut plan = plan;
        if all_conjuncts_enforced(&plan, &conjuncts, &sel_masks, false) {
            plan.where_expr = None;
        }
        let offset = plan.offset;
        let limit = plan.limit;
        plan.offset = 0;
        plan.limit = None;

        let unit_rows = chunk_rows.max(1);
        let mut units = Vec::new();
        for (source_idx, sel) in sels.iter().enumerate() {
            match sel {
                SourceSelection::Range(range) => {
                    let mut start = range.start;
                    while start < range.end {
                        let end = (start + unit_rows).min(range.end);
                        units.push((source_idx, StreamUnit::Range(start..end)));
                        start = end;
                    }
                }
                SourceSelection::Ranges(ranges) => {
                    for range in ranges {
                        let mut start = range.start;
                        while start < range.end {
                            let end = (start + unit_rows).min(range.end);
                            units.push((source_idx, StreamUnit::Range(start..end)));
                            start = end;
                        }
                    }
                }
                SourceSelection::Positions(positions) => {
                    for chunk in positions.chunks(unit_rows) {
                        units.push((source_idx, StreamUnit::Positions(chunk.to_vec())));
                    }
                }
            }
        }
        Ok(Self {
            plan,
            dict,
            now_ns,
            stmt_ctx: super::super::stmt_context::StmtContext::capture(),
            token,
            snapshots,
            units,
            unit_idx: 0,
            chunk_rows: unit_rows,
            offset,
            limit,
            rows_skipped: 0,
            rows_taken: 0,
            pending: None,
            pending_row: 0,
            done: false,
        })
    }

    /// Next bounded result chunk, or `None` when the scan is complete.
    /// Statement timeout / CancelRequest is checked between chunks.
    pub fn next_chunk(&mut self) -> Result<Option<ResultSet>> {
        let _ctx_guard = self.stmt_ctx.enter();
        check_token(self.token.as_deref())?;
        if self.limit == Some(0) {
            self.done = true;
            self.pending = None;
            return Ok(None);
        }
        loop {
            // Emit the current parallel batch in bounded pieces before
            // starting the next one (index copy, no front-drain).
            if let Some(pending) = self.pending.as_ref() {
                if self.pending_row < pending.row_count() {
                    let out = clone_result_slice(pending, self.pending_row, self.chunk_rows);
                    self.pending_row += out.row_count();
                    return Ok(Some(out));
                }
            }
            self.pending = None;
            self.pending_row = 0;
            if self.done || self.unit_idx >= self.units.len() {
                self.done = true;
                return Ok(None);
            }
            // One run_select call runs all units of this batch in
            // parallel and finalises them in source/unit order, so the
            // streamed row order is identical to the materialised one.
            let batch = STREAM_SCAN_BATCH_UNITS.min(self.units.len() - self.unit_idx);
            let sources: Vec<PartitionSource<'_>> = self
                .snapshots
                .iter()
                .map(|snap| PartitionSource::Disk {
                    partition: snap.partition.as_ref(),
                    row_count: snap.row_count,
                    deleted: snap.deleted.clone(),
                })
                .collect();
            let mut ranges: Vec<Vec<std::ops::Range<usize>>> =
                (0..sources.len()).map(|_| Vec::new()).collect();
            let mut positions: Vec<Vec<u32>> = (0..sources.len()).map(|_| Vec::new()).collect();
            for (source_idx, unit) in &self.units[self.unit_idx..self.unit_idx + batch] {
                match unit {
                    StreamUnit::Range(r) => ranges[*source_idx].push(r.clone()),
                    StreamUnit::Positions(p) => positions[*source_idx].extend_from_slice(p),
                }
            }
            let sels: Vec<SourceSelection> = (0..sources.len())
                .map(|i| {
                    if !positions[i].is_empty() {
                        SourceSelection::Positions(std::mem::take(&mut positions[i]))
                    } else if !ranges[i].is_empty() {
                        SourceSelection::Ranges(std::mem::take(&mut ranges[i]))
                    } else {
                        SourceSelection::Range(0..0)
                    }
                })
                .collect();
            let mut stats = ExecStats {
                cancel_token: self.token.clone(),
                ..ExecStats::default()
            };
            stats.check_cancel()?;
            let mut rs = run_select(
                &self.plan,
                &sources,
                Some(&sels),
                &self.dict,
                self.now_ns,
                &mut stats,
            )?;
            self.unit_idx += batch;

            // Global OFFSET/LIMIT across batches. The streamed shape has
            // no ORDER BY, so row order is partition order then selection
            // order — identical to the materialised executor's finalisation.
            let available = rs.row_count();
            let skip = self.offset.saturating_sub(self.rows_skipped).min(available);
            self.rows_skipped += skip;
            let kept = available - skip;
            let take = match self.limit {
                Some(l) => l.saturating_sub(self.rows_taken).min(kept),
                None => kept,
            };
            slice_result_columns(&mut rs.columns, skip, Some(take));
            self.rows_taken += take;
            if self.limit.is_some_and(|l| self.rows_taken >= l) {
                self.done = true;
            }
            if take == 0 {
                // WHERE filtered everything, or OFFSET is still eating
                // rows: try the next batch.
                continue;
            }
            self.pending = Some(rs);
            self.pending_row = 0;
            // Loop back to emit this batch in bounded chunks.
        }
    }
}
