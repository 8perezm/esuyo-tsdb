use super::*;

// ---------------------------------------------------------------------------
// MATERIALIZED VIEWS (see `super::matview`)
// ---------------------------------------------------------------------------

/// Monotonic counter for matview staging physical-table names
/// (pid + counter keeps concurrent statements and crash leftovers
/// from earlier runs collision-free, like CTAS staging).
static MATVIEW_STAGING_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Refuse a user write against a materialized view's logical
/// name (PostgreSQL 42809): matview contents change only via
/// REFRESH, which publishes through staging tables — internal
/// refresh writes never target the logical name, so no bypass
/// exists (or is needed).
pub(super) fn refuse_matview_write(engine: &crate::Engine, table: &str) -> Result<()> {
    if engine.matview_exists(table) {
        return Err(Error::WrongObjectType(format!(
            "relation {table:?} is a materialized view: INSERT/UPDATE/DELETE/TRUNCATE \
             are refused; use REFRESH MATERIALIZED VIEW {table} to recompute its contents"
        )));
    }
    Ok(())
}

/// Derive a storage schema from a query result set (the CTAS
/// derivation): output names/types positionally, explicit names
/// already applied by the caller when present.
fn matview_schema_from_result(rs: &ResultSet) -> Result<Vec<crate::types::ColumnDef>> {
    if rs.column_types.len() != rs.column_names.len() {
        return Err(Error::TypeError(
            "materialized view: source query has no result types".into(),
        ));
    }
    let mut schema: Vec<crate::types::ColumnDef> = Vec::with_capacity(rs.column_names.len());
    for (i, (col_name, ty)) in rs
        .column_names
        .iter()
        .zip(rs.column_types.iter())
        .enumerate()
    {
        let storage_ty = ty.to_column_type().ok_or_else(|| {
            Error::TypeError(format!(
                "materialized view: cannot derive a storage type for column {col_name:?} ({ty})"
            ))
        })?;
        let typmod = matview_column_typmod(*ty, storage_ty);
        schema.push(crate::types::ColumnDef {
            name: col_name.clone(),
            ty: storage_ty,
            id: i as u32 + 1,
            default: None,
            typmod,
        });
    }
    crate::types::validate_schema(&schema)?;
    Ok(schema)
}

/// Preserve type markers through a derived storage schema: DATE,
/// TIME and TIMESTAMPTZ are physically TIMESTAMP columns distinguished
/// by typmod, exactly as CREATE TABLE stores them.
pub(super) fn matview_column_typmod(
    ty: super::super::value::SqlType,
    storage_ty: crate::types::ColumnType,
) -> i32 {
    match storage_ty {
        crate::types::ColumnType::Numeric | crate::types::ColumnType::Timestamp => {
            ty.typmod().unwrap_or(crate::types::NUMERIC_UNCONSTRAINED)
        }
        _ => crate::types::NUMERIC_UNCONSTRAINED,
    }
}

/// Derive a storage schema from a planned query without executing
/// it (CREATE … WITH NO DATA still needs the output schema).
fn matview_schema_from_plan(
    query: &super::super::plan::QueryPlan,
) -> Result<Vec<crate::types::ColumnDef>> {
    let names = query.output_names();
    let types = query.output_types();
    if types.len() != names.len() {
        return Err(Error::TypeError(
            "materialized view: source query has no result types".into(),
        ));
    }
    let mut schema: Vec<crate::types::ColumnDef> = Vec::with_capacity(names.len());
    for (i, (col_name, ty)) in names.iter().zip(types.iter()).enumerate() {
        let storage_ty = ty.to_column_type().ok_or_else(|| {
            Error::TypeError(format!(
                "materialized view: cannot derive a storage type for column {col_name:?} ({ty})"
            ))
        })?;
        let typmod = matview_column_typmod(*ty, storage_ty);
        schema.push(crate::types::ColumnDef {
            name: col_name.clone(),
            ty: storage_ty,
            id: i as u32 + 1,
            default: None,
            typmod,
        });
    }
    crate::types::validate_schema(&schema)?;
    Ok(schema)
}

/// Load `rows` into `handle` through the partitioned builder (the
/// CTAS load step). Returns rows loaded.
fn matview_load_rows(
    engine: &crate::Engine,
    handle: &TableHandle,
    rows: &[Vec<Value>],
    cancel: Option<&CancelToken>,
) -> Result<u64> {
    let target_indexes: Vec<usize> = (0..handle.schema().len()).collect();
    let mut builder = PartitionedColumns::new_with_sequences(
        handle.schema().to_vec(),
        &target_indexes,
        handle.designated_ts_index(),
        Some(engine.sequences()),
    );
    for row in rows {
        let scalars: Vec<RawScalar<'_>> = row.iter().map(RawScalar::from_value).collect();
        builder.push_row(&scalars)?;
    }
    append_partitioned(engine, handle, builder.take_partitions(), cancel)?;
    Ok(rows.len() as u64)
}

/// Create a fresh staging physical table with `schema` and load
/// `rows` into it; returns the staging name. On failure the
/// staging table is dropped best-effort (and discovery-cleaned
/// after a crash).
fn matview_build_staging(
    engine: &crate::Engine,
    schema: &[crate::types::ColumnDef],
    rows: &[Vec<Value>],
    cancel: Option<&CancelToken>,
) -> Result<String> {
    let staging = format!(
        "{}src_{}_{}",
        super::super::matview::MATVIEW_STAGING_PREFIX,
        std::process::id(),
        MATVIEW_STAGING_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    let replicated = repl_wal_ready(engine)?;
    let created = if replicated {
        repl_create(
            engine,
            &staging,
            schema,
            false,
            false,
            None,
            &[],
            &super::super::catalog_meta::EnforcementState::default(),
            cancel,
        )
    } else {
        execute_create(
            engine,
            &staging,
            schema,
            false,
            false,
            None,
            &[],
            &super::super::catalog_meta::EnforcementState::default(),
        )
    };
    created?;
    let handle = engine.lookup_table(&staging)?;
    if let Err(e) = matview_load_rows(engine, &handle, rows, cancel) {
        if replicated {
            let _ = repl_drop(engine, std::slice::from_ref(&staging), true, false, cancel);
        } else {
            let _ = execute_drop(engine, std::slice::from_ref(&staging), true, false);
        }
        return Err(e);
    }
    Ok(staging)
}

/// The kind-34 publish record for `def`.
fn matview_publish_record(def: &super::super::matview::MatViewDef) -> crate::repl::RecordKind {
    crate::repl::RecordKind::MatViewPublish {
        name: def.name.clone(),
        physical: def.current_physical.clone(),
        populated: def.populated,
        auto_refresh_secs: def.auto_refresh_secs.unwrap_or(0),
        last_refresh_ms: def.last_refresh_ms,
        invalid: def.invalid.clone().unwrap_or_default(),
        query: def.query_sql.clone(),
        sources: def.sources.clone(),
        key_columns: def.key_columns.clone(),
        watermarks: def
            .watermarks
            .iter()
            .map(|w| crate::repl::record::MatViewWatermark {
                table: w.table.clone(),
                date: w.date.clone(),
                rows: w.rows,
                gen: w.gen,
            })
            .collect(),
    }
}

/// Publish a fully built matview generation: standalone applies
/// the swap locally (record persisted first — the crash commit
/// point); replicated nodes log/propose the kind-34 record and
/// every node's apply performs the same swap (replicas never
/// recompute).
fn matview_publish(
    engine: &crate::Engine,
    def: &super::super::matview::MatViewDef,
    cancel: Option<&CancelToken>,
    created: bool,
) -> Result<()> {
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let record = matview_publish_record(def);
        let mut records = vec![record];
        if created {
            if let Some(rec) = engine.object_created_record(&def.name) {
                records.push(rec);
            }
        }
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_token(cancel)?;
            rt.propose_blocking(records)?;
            return Ok(());
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        let rec = engine.log_and_apply_batch_locked(records)?;
        engine.wait_ack_mode(rec.seq)?;
    } else {
        // Crash window discipline (same checkpoints as CTAS): a
        // fault before the publish leaves the previous generation
        // registered and readable; the staging orphan is cleaned
        // at discovery.
        batch_fault_checkpoint(BATCH_FAULT_BEFORE_LOG)?;
        engine.apply_matview_publish(def)?;
        batch_fault_after_log()?;
        if created {
            engine.note_object_created(&def.name)?;
        }
    }
    Ok(())
}

/// Collect source table names from a parsed defining query
/// (FROM/JOIN factors, derived tables and CTE bodies, minus CTE
/// names themselves) for dependency tracking.
pub(crate) fn matview_collect_sources(stmt: &sqlparser::ast::Statement) -> Vec<String> {
    fn norm_last(name: &sqlparser::ast::ObjectName) -> Option<String> {
        name.0.last().and_then(|p| p.as_ident()).map(|id| {
            if id.quote_style.is_some() {
                id.value.clone()
            } else {
                id.value.to_ascii_lowercase()
            }
        })
    }
    fn walk_factor(f: &sqlparser::ast::TableFactor, ctes: &[String], out: &mut Vec<String>) {
        match f {
            sqlparser::ast::TableFactor::Table { name, .. } => {
                if let Some(n) = norm_last(name) {
                    if !ctes.contains(&n) && !out.contains(&n) {
                        out.push(n);
                    }
                }
            }
            sqlparser::ast::TableFactor::Derived { subquery, .. } => {
                walk_query(subquery, ctes, out);
            }
            sqlparser::ast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                walk_factor(&table_with_joins.relation, ctes, out);
                for j in &table_with_joins.joins {
                    walk_factor(&j.relation, ctes, out);
                }
            }
            _ => {}
        }
    }
    fn walk_query(q: &sqlparser::ast::Query, ctes: &[String], out: &mut Vec<String>) {
        let mut inner: Vec<String> = ctes.to_vec();
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                let id = &cte.alias.name;
                inner.push(if id.quote_style.is_some() {
                    id.value.clone()
                } else {
                    id.value.to_ascii_lowercase()
                });
                walk_query(&cte.query, ctes, out);
            }
        }
        walk_set_expr(&q.body, &inner, out);
    }
    fn walk_set_expr(e: &sqlparser::ast::SetExpr, ctes: &[String], out: &mut Vec<String>) {
        match e {
            sqlparser::ast::SetExpr::Select(sel) => {
                for item in &sel.from {
                    walk_factor(&item.relation, ctes, out);
                    for j in &item.joins {
                        walk_factor(&j.relation, ctes, out);
                    }
                }
            }
            sqlparser::ast::SetExpr::Query(q) => walk_query(q, ctes, out),
            sqlparser::ast::SetExpr::SetOperation { left, right, .. } => {
                walk_set_expr(left, ctes, out);
                walk_set_expr(right, ctes, out);
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    if let sqlparser::ast::Statement::Query(q) = stmt {
        walk_query(q, &[], &mut out);
    }
    out
}

/// GROUP BY key output column names (bucket column first) for a
/// planned defining query, for incremental-refresh bookkeeping.
fn matview_key_columns(sel: &super::super::plan::SelectPlan) -> Vec<String> {
    let proj_col = |e: &Expr| -> Option<usize> {
        if let Expr::Column { idx, .. } = e {
            Some(*idx)
        } else {
            None
        }
    };
    let mut keys: Vec<String> = Vec::new();
    let mut push = |name: &str| {
        if !keys.iter().any(|k| k == name) {
            keys.push(name.to_string());
        }
    };
    if let Some(sp) = &sel.sample_by {
        for p in &sel.projection {
            if proj_col(&p.expr) == Some(sp.ts_idx) {
                push(&p.name);
            }
        }
        for &kc in &sp.key_cols {
            for p in &sel.projection {
                if proj_col(&p.expr) == Some(kc) {
                    push(&p.name);
                }
            }
        }
        return keys;
    }
    // The incremental merge keys rows by their time bucket, so the
    // bucket column must be first even when GROUP BY lists another key
    // before `date_trunc(...)`.
    let mut bucket_expr: Option<&Expr> = None;
    for g in &sel.group_by {
        if let Expr::Function { name, args, .. } = g {
            if name == "date_trunc" && args.len() == 2 && matches!(args[1], Expr::Column { .. }) {
                bucket_expr = Some(g);
                break;
            }
        }
    }
    if let Some(bucket) = bucket_expr {
        for p in &sel.projection {
            if &p.expr == bucket {
                push(&p.name);
                break;
            }
        }
    }
    for g in &sel.group_by {
        for p in &sel.projection {
            if &p.expr == g {
                push(&p.name);
                break;
            }
        }
    }
    keys
}

/// Plan a defining query fresh from its stored SQL text (the
/// refresh path: schema changes since CREATE must surface here).
/// Returns the parsed statement (for source collection), the
/// query plan, and (sources, key_columns).
type MatViewPlannedQuery = (
    sqlparser::ast::Statement,
    Box<super::super::plan::QueryPlan>,
    Vec<String>,
    Vec<String>,
);

fn matview_plan_query(engine: &crate::Engine, query_sql: &str) -> Result<MatViewPlannedQuery> {
    let (stmt, extras) = engine.parse_one(query_sql)?;
    let sources = matview_collect_sources(&stmt);
    let plan = engine.plan_parsed(&stmt, extras)?;
    match plan {
        LogicalPlan::Select(q) => {
            let keys = match &*q {
                super::super::plan::QueryPlan::Select(sel) => matview_key_columns(sel),
                _ => Vec::new(),
            };
            Ok((stmt, q, sources, keys))
        }
        _ => Err(Error::Unsupported(
            "materialized view query must be a SELECT".to_string(),
        )),
    }
}

/// CREATE MATERIALIZED VIEW execution.
pub(super) fn execute_create_matview(
    engine: &crate::Engine,
    name: &str,
    query_sql: &str,
    if_not_exists: bool,
    with_data: bool,
    auto_refresh_secs: Option<u64>,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    crate::types::validate_name(name)?;
    if engine.matview_exists(name) || engine.table_exists(name) || engine.view_exists(name) {
        if if_not_exists {
            return Ok(QueryResult::Command {
                tag: "CREATE MATERIALIZED VIEW".to_string(),
                rows_affected: 0,
            });
        }
        return Err(Error::TableExists(name.to_string()));
    }
    let cancel_arc = stats.cancel_token.clone();
    let cancel = cancel_arc.as_deref();
    let (_stmt, query_plan, sources, key_columns) = matview_plan_query(engine, query_sql)?;
    if with_data {
        // Capture watermarks BEFORE computing: rows appended
        // during the refresh are not in this generation and the
        // next refresh's tail scan picks them up.
        let watermarks = engine.capture_watermarks(&sources)?;
        let rs = execute_query(engine, &query_plan, dict, now_ns, stats)?;
        let schema = matview_schema_from_result(&rs)?;
        let rows = rs.rows().to_vec();
        batch_fault_checkpoint(BATCH_FAULT_BEFORE_LOG)?;
        let physical = matview_build_staging(engine, &schema, &rows, cancel)?;
        let def = super::super::matview::MatViewDef {
            name: name.to_string(),
            query_sql: query_sql.to_string(),
            sources,
            populated: true,
            current_physical: physical,
            auto_refresh_secs,
            key_columns,
            watermarks,
            invalid: None,
            last_refresh_ms: super::super::matview::now_ms(),
        };
        matview_publish(engine, &def, cancel, true)?;
        Ok(QueryResult::Command {
            tag: "CREATE MATERIALIZED VIEW".to_string(),
            rows_affected: rows.len() as u64,
        })
    } else {
        let schema = matview_schema_from_plan(&query_plan)?;
        // The empty storage table lives under the logical name
        // itself until the first refresh publishes a staging
        // generation (reads refuse 55000 meanwhile).
        let replicated = repl_wal_ready(engine)?;
        if replicated {
            repl_create(
                engine,
                name,
                &schema,
                false,
                false,
                None,
                &[],
                &super::super::catalog_meta::EnforcementState::default(),
                cancel,
            )?;
        } else {
            execute_create(
                engine,
                name,
                &schema,
                false,
                false,
                None,
                &[],
                &super::super::catalog_meta::EnforcementState::default(),
            )?;
        }
        let def = super::super::matview::MatViewDef {
            name: name.to_string(),
            query_sql: query_sql.to_string(),
            sources,
            populated: false,
            current_physical: name.to_string(),
            auto_refresh_secs,
            key_columns,
            watermarks: Vec::new(),
            invalid: None,
            last_refresh_ms: 0,
        };
        matview_publish(engine, &def, cancel, true)?;
        Ok(QueryResult::Command {
            tag: "CREATE MATERIALIZED VIEW".to_string(),
            rows_affected: 0,
        })
    }
}

/// Detect the incremental-eligible bucket shape on a planned
/// defining query; `None` means full refresh.
fn matview_bucket_spec(
    sel: &super::super::plan::SelectPlan,
    def: &super::super::matview::MatViewDef,
) -> Option<BucketSpec> {
    if sel.source.is_some()
        || sel.limit.is_some()
        || sel.offset != 0
        || sel.distinct
        || !sel.windows.is_empty()
        || !sel.grouping_sets.is_empty()
        || def.sources.len() != 1
    {
        return None;
    }
    if let Some(sp) = &sel.sample_by {
        if sp.align_first
            || sp.zone.is_some()
            || sp.interval_ns <= 0
            || sp.calendar.is_some()
            || sp.offset_ns != 0
            || sp.from_wall_ns.is_some()
        {
            return None;
        }
        return Some(BucketSpec::Sample {
            ts_idx: sp.ts_idx,
            interval_ns: sp.interval_ns,
        });
    }
    for g in &sel.group_by {
        if let Expr::Function { name, args, .. } = g {
            if name != "date_trunc" || args.len() != 2 {
                continue;
            }
            let unit = match &args[0] {
                Expr::Literal(Value::Text(s)) => s.clone(),
                _ => continue,
            };
            if let Expr::Column { idx, .. } = &args[1] {
                return Some(BucketSpec::DateTrunc { ts_idx: *idx, unit });
            }
        }
    }
    None
}

/// Outcome of an incremental attempt.
enum IncrementalOutcome {
    /// Contents unchanged (no tail rows): only watermarks /
    /// last-refresh bookkeeping move.
    Unchanged,
    /// Merged contents ready to publish.
    Merged(Vec<Vec<Value>>, Vec<SqlType>, Vec<String>),
}

/// Try to compute refreshed contents incrementally: only the
/// buckets that received appended rows since the last refresh
/// are recomputed (from a source-range staging copy); every
/// other bucket's stored row is kept verbatim. Any eligibility
/// or append-only failure yields `Ok(None)` (full refresh) —
/// incremental is an optimization, never a correctness fork.
/// Deletes/updates/seals of the source move the generation
/// fingerprint and force the full path.
fn matview_try_incremental(
    engine: &crate::Engine,
    def: &super::super::matview::MatViewDef,
    query_plan: &super::super::plan::QueryPlan,
    watermarks_now: &[super::super::matview::Watermark],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Option<IncrementalOutcome>> {
    // All failure paths funnel to Ok(None) via this closure so
    // the caller falls back to a full refresh (which then
    // surfaces any real error itself).
    let attempt = (|| -> Option<IncrementalOutcome> {
        let sel = match query_plan {
            super::super::plan::QueryPlan::Select(sel) => sel.as_ref(),
            _ => return None,
        };
        let spec = matview_bucket_spec(sel, def)?;
        let src = def.sources.first()?.clone();
        if sel.table.as_deref() != Some(src.as_str()) {
            return None;
        }
        let (ts_idx, ts_col_name) = match &spec {
            BucketSpec::Sample { ts_idx, .. } => (*ts_idx, sel.columns.get(*ts_idx)?.name.clone()),
            BucketSpec::DateTrunc { ts_idx, .. } => {
                // TIMESTAMPTZ buckets depend on the session time zone;
                // the incremental path computes buckets in UTC and would
                // mix/mis-key rows. Fall back to a full refresh (which
                // executes the defining query under the session zone).
                let col_ty = sel.columns.get(*ts_idx)?.ty;
                if matches!(col_ty, super::super::value::SqlType::TimestampTz) {
                    return None;
                }
                (*ts_idx, sel.columns.get(*ts_idx)?.name.clone())
            }
        };
        if def.watermarks.is_empty() {
            return None;
        }
        // Append-only proof per partition: every stored
        // watermark still exists with the same generation
        // fingerprint and a row count that only grew.
        let stored: std::collections::HashMap<(String, String), u64> = def
            .watermarks
            .iter()
            .map(|w| ((w.table.clone(), w.date.clone()), w.gen))
            .collect();
        let stored_rows: std::collections::HashMap<(String, String), u64> = def
            .watermarks
            .iter()
            .map(|w| ((w.table.clone(), w.date.clone()), w.rows))
            .collect();
        let mut tails: Vec<(String, u64)> = Vec::new(); // (date, from_row)
        let mut now_keys: std::collections::HashSet<(String, String)> =
            std::collections::HashSet::new();
        for wm in watermarks_now {
            let key = (wm.table.clone(), wm.date.clone());
            now_keys.insert(key.clone());
            match stored.get(&key) {
                Some(&gen) => {
                    if gen != wm.gen {
                        return None; // rewritten since: full refresh
                    }
                    let from = stored_rows.get(&key).copied().unwrap_or(0);
                    if wm.rows < from {
                        return None;
                    }
                    if wm.rows > from {
                        tails.push((wm.date.clone(), from));
                    }
                }
                None => {
                    // Brand-new partition: its whole contents are
                    // the tail (appends only create partitions).
                    if wm.rows > 0 {
                        tails.push((wm.date.clone(), 0));
                    }
                }
            }
        }
        // A stored partition that vanished cannot be append-only.
        for key in stored.keys() {
            if !now_keys.contains(key) {
                return None;
            }
        }
        if tails.is_empty() {
            return Some(IncrementalOutcome::Unchanged);
        }
        if def.key_columns.is_empty() {
            return None;
        }
        // Affected buckets from the tail rows of each changed
        // partition (timestamp column only).
        let handle = engine.lookup_table(&src).ok()?;
        let mut affected: std::collections::HashSet<i64> = std::collections::HashSet::new();
        let mut lo = i64::MAX;
        let mut hi_end = i64::MIN;
        for (date_text, from) in &tails {
            let date = crate::types::Date::parse(date_text).ok()?;
            let stamps = handle
                .matview_tail_timestamps(date, *from as usize, ts_idx)
                .ok()?;
            for ts in stamps {
                let Some(bucket) = spec.bucket_of(ts) else {
                    continue;
                };
                let end = spec.bucket_end(bucket)?;
                affected.insert(bucket);
                lo = lo.min(bucket);
                hi_end = hi_end.max(end);
            }
        }
        if affected.is_empty() {
            return Some(IncrementalOutcome::Unchanged);
        }
        // Copy the affected source range into a staging table and
        // run the defining query against it (the query text with
        // the source name retargeted): recomputes exactly the
        // affected buckets, whatever aggregates they carry.
        let staging_src = format!(
            "{}src_{}_{}",
            super::super::matview::MATVIEW_STAGING_PREFIX,
            std::process::id(),
            MATVIEW_STAGING_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        );
        let esc_ident = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
        let lo_text = Value::Timestamp(lo).to_text()?;
        let hi_text = Value::Timestamp(hi_end).to_text()?;
        let ctas = format!(
            "CREATE TABLE {} AS SELECT * FROM {} WHERE {} >= '{}' AND {} < '{}'",
            staging_src,
            esc_ident(&src),
            esc_ident(&ts_col_name),
            lo_text.replace('\'', "''"),
            esc_ident(&ts_col_name),
            hi_text.replace('\'', "''"),
        );
        let outcome = (|| -> Option<IncrementalOutcome> {
            engine.execute(&ctas).ok()?;
            let sub_sql =
                super::super::matview::replace_table_token(&def.query_sql, &src, &staging_src);
            let (_s, sub_plan, _, _) = matview_plan_query(engine, &sub_sql).ok()?;
            // Recompute at exec level (no execute() recursion:
            // the plan was built by matview_plan_query above).
            let mut inner_stats = ExecStats::default();
            let recomputed =
                execute_query(engine, &sub_plan, dict, now_ns, &mut inner_stats).ok()?;
            // Existing contents (read through the ordinary table
            // path — the view's own rows).
            let cur_sql = format!("SELECT * FROM {}", esc_ident(&def.name));
            let (_s2, cur_plan, _, _) = matview_plan_query(engine, &cur_sql).ok()?;
            let mut cur_stats = ExecStats::default();
            let current = execute_query(engine, &cur_plan, dict, now_ns, &mut cur_stats).ok()?;
            if current.column_types != recomputed.column_types
                || current.column_names != recomputed.column_names
            {
                return None;
            }
            let key_idx = current
                .column_names
                .iter()
                .position(|c| Some(c) == def.key_columns.first())?;
            let bucket_ns = |v: &Value| -> Option<i64> {
                match v {
                    Value::Timestamp(ns) | Value::Date(ns) | Value::TimestampTz(ns) => Some(*ns),
                    _ => None,
                }
            };
            let mut merged: Vec<Vec<Value>> = Vec::new();
            for row in current.rows() {
                match row.get(key_idx).and_then(bucket_ns) {
                    Some(ns) if affected.contains(&ns) => continue, // replaced below
                    _ => merged.push(row.clone()),
                }
            }
            for row in recomputed.rows() {
                match row.get(key_idx).and_then(bucket_ns) {
                    Some(ns) if affected.contains(&ns) => merged.push(row.clone()),
                    _ => {}
                }
            }
            Some(IncrementalOutcome::Merged(
                merged,
                recomputed.column_types.clone(),
                recomputed.column_names.clone(),
            ))
        })();
        // Best-effort staging-source cleanup (replicated nodes
        // log the drop too; discovery cleans crash leftovers).
        let _ = engine.execute(&format!("DROP TABLE IF EXISTS {staging_src}"));
        let _ = stats;
        outcome
    })();
    Ok(attempt)
}

/// REFRESH MATERIALIZED VIEW execution.
pub(super) fn execute_refresh_matview(
    engine: &crate::Engine,
    name: &str,
    with_no_data: bool,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    let def = match engine.matview_def(name) {
        Some(d) => d,
        None => {
            if engine.table_exists(name) || engine.view_exists(name) {
                return Err(Error::WrongObjectType(format!(
                    "{name:?} is not a materialized view"
                )));
            }
            return Err(Error::TableNotFound(format!(
                "materialized view {name:?} does not exist"
            )));
        }
    };
    let cancel_arc = stats.cancel_token.clone();
    let cancel = cancel_arc.as_deref();
    check_token(cancel)?;
    engine.clear_matview_auto_backoff(name);
    if with_no_data {
        let schema = engine.lookup_table(name)?.schema().to_vec();
        let physical = matview_build_staging(engine, &schema, &[], cancel)?;
        let mut new_def = def.clone();
        new_def.populated = false;
        new_def.current_physical = physical;
        new_def.watermarks = Vec::new();
        new_def.invalid = None;
        matview_publish(engine, &new_def, cancel, false)?;
        return Ok(QueryResult::Command {
            tag: "REFRESH MATERIALIZED VIEW".to_string(),
            rows_affected: 0,
        });
    }
    // Re-plan the defining query fresh: an ALTER of a source
    // table that broke it surfaces here and marks the view
    // invalid (previous contents keep serving reads).
    let (_stmt, query_plan, sources, key_columns) = match matview_plan_query(engine, &def.query_sql)
    {
        Ok(v) => v,
        Err(e) => {
            let msg = format!(
                "materialized view {name:?} is stale/invalid: defining query no longer \
                     plans ({e}); drop and recreate the view, or fix the source schema"
            );
            engine.matview_mark_invalid(name, msg.clone());
            return Err(Error::TypeError(msg));
        }
    };
    // Watermarks BEFORE computing (see CREATE).
    let watermarks_now = engine.capture_watermarks(&sources)?;
    let incremental = if def.populated {
        matview_try_incremental(
            engine,
            &def,
            &query_plan,
            &watermarks_now,
            dict,
            now_ns,
            stats,
        )?
    } else {
        None
    };
    let (rows, schema) = match incremental {
        Some(IncrementalOutcome::Unchanged) => {
            // Bookkeeping only: no content change, nothing to
            // publish or replicate.
            let mut new_def = def.clone();
            new_def.watermarks = watermarks_now;
            new_def.sources = sources;
            new_def.key_columns = key_columns;
            new_def.invalid = None;
            new_def.last_refresh_ms = super::super::matview::now_ms();
            engine.store_matview_def(&new_def)?;
            return Ok(QueryResult::Command {
                tag: "REFRESH MATERIALIZED VIEW".to_string(),
                rows_affected: 0,
            });
        }
        Some(IncrementalOutcome::Merged(rows, _types, _names)) => {
            let schema = engine.lookup_table(name)?.schema().to_vec();
            (rows, schema)
        }
        None => {
            let rs = match execute_query(engine, &query_plan, dict, now_ns, stats) {
                Ok(rs) => rs,
                Err(e) => {
                    let msg = format!(
                        "materialized view {name:?} is stale/invalid: defining query failed \
                         to execute ({e}); previous contents are retained"
                    );
                    engine.matview_mark_invalid(name, msg.clone());
                    return Err(Error::TypeError(msg));
                }
            };
            let schema = matview_schema_from_result(&rs)?;
            (rs.rows().to_vec(), schema)
        }
    };
    let physical = matview_build_staging(engine, &schema, &rows, cancel)?;
    let mut new_def = def.clone();
    new_def.query_sql = def.query_sql.clone();
    new_def.sources = sources;
    new_def.key_columns = key_columns;
    new_def.populated = true;
    new_def.current_physical = physical;
    new_def.watermarks = watermarks_now;
    new_def.invalid = None;
    new_def.last_refresh_ms = super::super::matview::now_ms();
    matview_publish(engine, &new_def, cancel, false)?;
    Ok(QueryResult::Command {
        tag: "REFRESH MATERIALIZED VIEW".to_string(),
        rows_affected: rows.len() as u64,
    })
}

/// DROP MATERIALIZED VIEW execution.
pub(super) fn execute_drop_matview(
    engine: &crate::Engine,
    names: &[String],
    if_exists: bool,
    cascade: bool,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let mut existing: Vec<String> = Vec::new();
    for name in names {
        if engine.matview_exists(name) {
            existing.push(
                engine
                    .matview_def(name)
                    .map(|d| d.name)
                    .unwrap_or_else(|| name.clone()),
            );
        } else if engine.table_exists(name) || engine.view_exists(name) {
            return Err(Error::WrongObjectType(format!(
                "{name:?} is not a materialized view"
            )));
        } else if !if_exists {
            return Err(Error::TableNotFound(format!(
                "materialized view {name:?} does not exist"
            )));
        }
    }
    if existing.is_empty() {
        return Ok(QueryResult::Command {
            tag: "DROP MATERIALIZED VIEW".to_string(),
            rows_affected: 0,
        });
    }
    let dependents = engine.dependents_leaves_first(&existing);
    if !dependents.is_empty() && !cascade {
        return Err(Error::DependentObjects(format!(
            "cannot drop materialized view {:?} because {} depend(s) on it; drop them first or use DROP MATERIALIZED VIEW … CASCADE",
            existing.first().map(String::as_str).unwrap_or(""),
            dependents
                .iter()
                .map(super::super::matview::DependentRel::describe)
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let mut records: Vec<crate::repl::RecordKind> = Vec::new();
        for dep in &dependents {
            match dep.kind {
                super::super::matview::DependentKind::View => {
                    records.push(crate::repl::RecordKind::DropView {
                        name: dep.name.clone(),
                    });
                }
                super::super::matview::DependentKind::MatView => {
                    records.push(crate::repl::RecordKind::DropMatView {
                        name: dep.name.clone(),
                    });
                }
            }
        }
        records.extend(
            existing
                .iter()
                .map(|n| crate::repl::RecordKind::DropMatView { name: n.clone() }),
        );
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_token(cancel)?;
            rt.propose_blocking(records)?;
            return Ok(QueryResult::Command {
                tag: "DROP MATERIALIZED VIEW".to_string(),
                rows_affected: 0,
            });
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        let rec = engine.log_and_apply_batch_locked(records)?;
        engine.wait_ack_mode(rec.seq)?;
    } else {
        for dep in &dependents {
            match dep.kind {
                super::super::matview::DependentKind::View => {
                    engine.remove_view(&dep.name);
                }
                super::super::matview::DependentKind::MatView => {
                    engine.apply_drop_matview(&dep.name)?;
                }
            }
        }
        for name in &existing {
            engine.apply_drop_matview(name)?;
        }
    }
    Ok(QueryResult::Command {
        tag: "DROP MATERIALIZED VIEW".to_string(),
        rows_affected: 0,
    })
}

/// ALTER MATERIALIZED VIEW … RENAME TO execution.
pub(super) fn execute_rename_matview(
    engine: &crate::Engine,
    old: &str,
    new: &str,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    crate::types::validate_name(new)?;
    if !engine.matview_exists(old) {
        if engine.table_exists(old) || engine.view_exists(old) {
            return Err(Error::WrongObjectType(format!(
                "{old:?} is not a materialized view"
            )));
        }
        return Err(Error::TableNotFound(format!(
            "materialized view {old:?} does not exist"
        )));
    }
    if engine.matview_exists(new) || engine.table_exists(new) || engine.view_exists(new) {
        return Err(Error::TableExists(new.to_string()));
    }
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let record = crate::repl::RecordKind::RenameMatView {
            old: old.to_string(),
            new: new.to_string(),
        };
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_token(cancel)?;
            rt.propose_blocking(vec![record])?;
            return Ok(QueryResult::Command {
                tag: "ALTER MATERIALIZED VIEW".to_string(),
                rows_affected: 0,
            });
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        let rec = engine.log_and_apply_batch_locked(vec![record])?;
        engine.wait_ack_mode(rec.seq)?;
    } else {
        engine.apply_rename_matview(old, new)?;
    }
    Ok(QueryResult::Command {
        tag: "ALTER MATERIALIZED VIEW".to_string(),
        rows_affected: 0,
    })
}
