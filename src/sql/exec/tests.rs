use super::*;
use std::sync::Arc;
use std::time::Duration;

/// #45 writer lane: the capped scan pool exists on multi-core
/// hosts, is sized by `writer_scan_threads` (one core below the
/// host unless overridden), and executes work correctly through
/// `install`.  The writer-active selection itself is covered by
/// the `delete_sched` signal tests plus the sql test suites,
/// which run SELECTs while parallel tests insert.
#[test]
fn writer_scan_pool_sized_and_runs_work() {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    if cores <= 2 {
        assert!(writer_scan_pool().is_none());
        return;
    }
    let pool = writer_scan_pool().expect("writer scan pool on multi-core host");
    assert_eq!(pool.current_num_threads(), writer_scan_threads(cores));
    assert_eq!(pool.install(|| 40 + 2), 42);
    let sum: usize = pool.install(|| (0..1000usize).sum());
    assert_eq!(sum, 499_500);
}

/// #247: with the writer signal forced on, chunk tasks run on the
/// reserved writer scan pool (never the calling thread). Every
/// piece of session state expression evaluation touches must
/// still land in the calling session: the notify hub
/// (`pg_notify`, listening channels, queue usage), the session
/// datestyle, and sequence session state. N counts statements
/// examined under the forced signal.
#[test]
fn forced_writer_chunk_carries_notify_hub_and_session_state() {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    if cores <= 2 || writer_scan_pool().is_none() {
        eprintln!("FORCED247 N=0 skipped: no writer scan pool on this host");
        return;
    }
    let engine = crate::Engine::in_memory();
    for sql in [
            "CREATE TABLE t247 (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
            "INSERT INTO t247 VALUES ('2026-12-11 10:00:00','AAPL',191.5),('2026-12-11 10:01:00','MSFT',402.25)",
            "CREATE SEQUENCE seq247",
        ] {
            engine.execute(sql).unwrap_or_else(|e| panic!("seed {sql}: {e}"));
        }
    let (listener_sid, sender_sid) = (247_001u64, 247_002u64);
    engine.notify_listen(listener_sid, "c247");
    engine
        .execute_in_session("SET datestyle TO 'German, DMY'", sender_sid)
        .expect("set datestyle");

    let mut examined = 0usize;
    crate::delete_sched::set_writer_active_forced_for_test(true);
    assert!(
        select_scan_pool_for_statement().is_some(),
        "forced signal must select the writer scan pool"
    );
    // Constant form (one Empty-source chunk task, via run_select).
    engine
        .execute_in_session("SELECT pg_notify('c247', 'const247')", sender_sid)
        .expect("constant pg_notify under forced writer");
    examined += 1;
    // Per-row form over a real scan chunk.
    engine
        .execute_in_session("SELECT pg_notify('c247', sym) FROM t247", sender_sid)
        .expect("per-row pg_notify under forced writer");
    examined += 1;
    // Listening-channel / queue-usage reads from a chunk.
    let chan_rows = match engine
        .execute_in_session("SELECT pg_listening_channels() FROM t247", listener_sid)
        .expect("pg_listening_channels from chunk")
    {
        QueryResult::Rows(rs) => rs.rows().clone(),
        other => panic!("expected rows, got {other:?}"),
    };
    examined += 1;
    // Datestyle read from a chunk must be the session's, not the
    // pool thread's default.
    let ds_rows = match engine
        .execute_in_session("SELECT current_setting('datestyle') FROM t247", sender_sid)
        .expect("current_setting datestyle from chunk")
    {
        QueryResult::Rows(rs) => rs.rows().clone(),
        other => panic!("expected rows, got {other:?}"),
    };
    examined += 1;
    // random() from a chunk: values in [0,1) (per-thread PRNG has no
    // setseed contract; see audit). Range-checked only.
    let rnd_rows = match engine
        .execute_in_session("SELECT random() FROM t247", sender_sid)
        .expect("random from chunk")
    {
        QueryResult::Rows(rs) => rs.rows().clone(),
        other => panic!("expected rows, got {other:?}"),
    };
    examined += 1;
    // txid_current() from a chunk: global atomic, distinct values.
    let txid_rows = match engine
        .execute_in_session("SELECT txid_current() FROM t247", sender_sid)
        .expect("txid_current from chunk")
    {
        QueryResult::Rows(rs) => rs.rows().clone(),
        other => panic!("expected rows, got {other:?}"),
    };
    examined += 1;
    // Sequences: nextval is rewritten on the calling thread before
    // planning; currval in a chunk must read the same session slot.
    let nv = engine
        .execute_in_session("SELECT nextval('seq247')", sender_sid)
        .expect("nextval");
    examined += 1;
    let cv_rows = match engine
        .execute_in_session("SELECT currval('seq247') FROM t247", sender_sid)
        .expect("currval from chunk")
    {
        QueryResult::Rows(rs) => rs.rows().clone(),
        other => panic!("expected rows, got {other:?}"),
    };
    examined += 1;
    // setseed / advisory locks / RAISE: unsupported functions in
    // this engine — the error must be identical on the pool.
    let setseed_err = engine
        .execute_in_session("SELECT setseed(0.5)", sender_sid)
        .is_err();
    let advisory_err = engine
        .execute_in_session("SELECT pg_advisory_lock(247)", sender_sid)
        .is_err();
    let raise_err = engine
        .execute_in_session("DO $$ BEGIN RAISE NOTICE 'x247'; END $$", sender_sid)
        .is_err();
    examined += 3;
    crate::delete_sched::set_writer_active_forced_for_test(false);

    // Notifications: exactly once each, right listener.
    let got = engine.notify_drain(listener_sid);
    let payloads: Vec<&str> = got.iter().map(|n| n.payload.as_str()).collect();
    assert_eq!(
            payloads,
            vec!["const247", "AAPL", "MSFT"],
            "every pg_notify under forced writer delivered exactly once in chunk row order; N={examined}"
        );
    assert!(
        engine.notify_drain(listener_sid).is_empty(),
        "second drain empty"
    );
    assert_eq!(
        chan_rows.len(),
        2,
        "one listening channel per row: {chan_rows:?}"
    );
    assert!(
        chan_rows
            .iter()
            .all(|r| r[0] == Value::Text("c247".to_string())),
        "chunk must see listener session c247: {chan_rows:?}"
    );
    assert!(
        ds_rows
            .iter()
            .all(|r| r[0] == Value::Text("German, DMY".to_string())),
        "chunk datestyle must be the session's German, DMY: {ds_rows:?}"
    );
    for r in &rnd_rows {
        match &r[0] {
            Value::Float(f) => assert!((0.0..1.0).contains(f), "random in [0,1): {f}"),
            other => panic!("random must be float, got {other:?}"),
        }
    }
    assert_eq!(txid_rows.len(), 2, "txid per row: {txid_rows:?}");
    assert_ne!(
        txid_rows[0][0], txid_rows[1][0],
        "txid distinct per call: {txid_rows:?}"
    );
    let nv_val = match &nv {
        QueryResult::Rows(rs) => rs.rows()[0][0].clone(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(nv_val, Value::Long(1), "first nextval");
    assert!(
        cv_rows.iter().all(|r| r[0] == Value::Long(1)),
        "currval from chunk must be session's last nextval (1): {cv_rows:?}"
    );
    assert!(setseed_err, "setseed unsupported (same as lane off)");
    assert!(
        advisory_err,
        "pg_advisory_lock unsupported (same as lane off)"
    );
    assert!(raise_err, "RAISE unsupported (same as lane off)");
    eprintln!(
        "FORCED247 N={examined} notifications=3 datestyle_rows={} currval_rows={}",
        ds_rows.len(),
        cv_rows.len()
    );
}

/// Regression (differential harness): a UUID result column must survive
/// the column-wise chunk append/merge paths.  Both helpers previously
/// omitted the `Uuid` arm and failed with an internal column-kind
/// mismatch whenever a query projected UUIDs from more than one chunk.
#[test]
fn result_column_chunk_append_and_merge_preserve_uuid() {
    use crate::uuid::Uuid;
    let u1 = Uuid::from_bytes([1u8; 16]);
    let u2 = Uuid::from_bytes([2u8; 16]);
    let u3 = Uuid::from_bytes([3u8; 16]);

    // append_result_columns: the first chunk seeds an empty destination,
    // the second extends the existing (Uuid) column.
    let mut dst: Vec<ResultColumn> = Vec::new();
    append_result_columns(&mut dst, vec![ResultColumn::Uuid(vec![Some(u1), None])])
        .expect("append first uuid chunk");
    append_result_columns(&mut dst, vec![ResultColumn::Uuid(vec![Some(u2), Some(u3)])])
        .expect("append second uuid chunk");
    assert_eq!(dst.len(), 1);
    match &dst[0] {
        ResultColumn::Uuid(v) => {
            assert_eq!(v, &vec![Some(u1), None, Some(u2), Some(u3)])
        }
        other => panic!("expected uuid column, got {other:?}"),
    }

    // merge_result_column: same-variant extend.
    let mut merged = ResultColumn::Uuid(vec![Some(u1)]);
    merge_result_column(&mut merged, ResultColumn::Uuid(vec![None, Some(u3)]))
        .expect("merge uuid chunk");
    match &merged {
        ResultColumn::Uuid(v) => assert_eq!(v, &vec![Some(u1), None, Some(u3)]),
        other => panic!("expected uuid column, got {other:?}"),
    }

    // A genuine variant mismatch still errors rather than corrupting.
    let mut bad = ResultColumn::Uuid(vec![Some(u1)]);
    assert!(
        merge_result_column(&mut bad, ResultColumn::Long(vec![Some(1)])).is_err(),
        "mismatched column kinds must be rejected"
    );
}

/// A weighted aggregate whose operands are absent on a chunk with
/// no kept rows (empty published partition, or a chunk a filter
/// rejects wholesale) must accumulate nothing and succeed -- a
/// concurrent reader must never see an internal error for it.
/// With kept rows the missing operand is a planner-shape bug and
/// surfaces as an ordinary type error, not an internal one.
#[test]
fn weighted_kernel_missing_operands_empty_chunk_ok_kept_rows_type_error() {
    let def = AggregateDef {
        func: AggFunc::VWap,
        arg: None,
        extra_args: Vec::new(),
        delim: None,
        order_by: Vec::new(),
        distinct: false,
        star: false,
        ty: SqlType::Float,
    };
    let dict = SymSnapshot::from_list(vec![]);
    let mut accs: Vec<Acc> = Vec::new();
    let none_masked = MaskPred::Tri(vec![0, 0, 0]);
    apply_kernel(
        &def,
        None,
        None,
        &mut accs,
        0,
        1,
        None,
        &none_masked,
        3,
        &dict,
        None,
    )
    .expect("no kept rows: missing operands accumulate nothing");
    let all_masked = MaskPred::All;
    let err = apply_kernel(
        &def,
        None,
        None,
        &mut accs,
        0,
        1,
        None,
        &all_masked,
        3,
        &dict,
        None,
    )
    .expect_err("kept rows with missing operands must error");
    let text = err.to_string();
    assert!(
        text.contains("weighted aggregate requires two arguments"),
        "unexpected error: {text}"
    );
    assert!(!text.contains("internal"), "must not be internal: {text}");
}

#[test]
fn mutation_tasks_expand_every_selection_variant_in_order() {
    // A contiguous range splits into CHUNK_ROWS tasks in scan order.
    let rows = CHUNK_ROWS * 2 + 7;
    let range_sel = SourceSelection::Range(0..rows);
    let tasks = mutation_tasks(&range_sel, rows);
    assert_eq!(tasks.len(), 3);
    let mut at = 0usize;
    for task in &tasks {
        let MutationTaskKind::Range(r) = &task.kind else {
            panic!("range selection produced a positions task");
        };
        assert_eq!(r.start, at);
        assert_eq!(r.end, (at + CHUNK_ROWS).min(rows));
        at = r.end;
    }
    assert_eq!(at, rows);

    // Several disjoint ranges keep their order and never overlap.
    let sel = SourceSelection::Ranges(vec![3..9, 40..44]);
    let tasks = mutation_tasks(&sel, 100);
    let got: Vec<(usize, usize)> = tasks
        .iter()
        .map(|t| match &t.kind {
            MutationTaskKind::Range(r) => (r.start, r.end),
            MutationTaskKind::Positions(_) => panic!("unexpected positions"),
        })
        .collect();
    assert_eq!(got, vec![(3, 9), (40, 44)]);

    // Index positions are chunked, deduped order preserved.
    let positions: Vec<u32> = (0..(CHUNK_ROWS + 5) as u32).collect();
    let pos_sel = SourceSelection::Positions(positions.clone());
    let tasks = mutation_tasks(&pos_sel, positions.len());
    assert_eq!(tasks.len(), 2);
    let first = match &tasks[0].kind {
        MutationTaskKind::Positions(p) => p,
        _ => panic!("positions selection produced a range"),
    };
    assert_eq!(first.len(), CHUNK_ROWS);
    assert_eq!(first[0], 0);
}

#[test]
fn sequence_expressions_force_sequential_update_scan() {
    let seq = Expr::Default;
    assert!(expr_uses_sequence(&seq));
    let lit = Expr::Literal(Value::Long(1));
    assert!(!expr_uses_sequence(&lit));
    let nested = Expr::Binary {
        op: BinaryOp::Plus,
        left: Box::new(lit),
        right: Box::new(Expr::Cast {
            expr: Box::new(seq),
            target: SqlType::Long,
        }),
        ty: SqlType::Long,
    };
    assert!(expr_uses_sequence(&nested));
}

#[test]
fn delete_returning_limit_rejects_only_oversized_returning() {
    let returning = [ProjectionItem {
        expr: Expr::Literal(Value::Null),
        name: "x".to_string(),
    }];
    let limit = delete_returning_max_rows() as u64;
    // Plain DELETE has no limit even for a huge row count.
    assert!(check_delete_returning_limit(&[], limit + 1).is_ok());
    // RETURNING at/below the limit is fine; above fails with a clear
    // ResultTooLarge before any commit (the caller checks pre-marker).
    assert!(check_delete_returning_limit(&returning, limit).is_ok());
    match check_delete_returning_limit(&returning, limit + 1) {
        Err(Error::ResultTooLarge(msg)) => {
            assert!(msg.contains("nothing was deleted"), "{msg}");
            assert!(msg.contains(&limit.to_string()), "{msg}");
        }
        other => panic!("expected ResultTooLarge, got {other:?}"),
    }
}

/// The N5 regression fix: decimal literals aimed at DOUBLE/REAL are
/// resolved straight to `Float` (no `Decimal` built); every other
/// target keeps the exact `Numeric` template. A bare `-0.0` is a
/// numeric literal, so it canonicalises to unsigned `+0.0` (PG).
#[test]
fn fast_insert_decimal_resolves_to_float_only_for_float_targets() {
    let mut parsed = parse_fast_insert("INSERT INTO f VALUES ('2026-01-01', 1.5, -0.0, 0.1, 2.5)")
        .expect("fast insert");
    let types = vec![
        ColumnType::Timestamp,
        ColumnType::Float,
        ColumnType::Real,
        ColumnType::Numeric,
        ColumnType::Long,
    ];
    resolve_fast_numbers(&mut parsed, &types).expect("resolve");
    let row = &parsed.rows[0];
    assert!(
        matches!(row[1], FastValue::Float(f) if f == 1.5),
        "{:?}",
        row[1]
    );
    assert!(
        matches!(row[2], FastValue::Float(f) if f.to_bits() == 0.0f64.to_bits()),
        "{:?}",
        row[2]
    );
    assert!(matches!(row[3], FastValue::Numeric(_)), "{:?}", row[3]);
    assert!(matches!(row[4], FastValue::Numeric(_)), "{:?}", row[4]);
}

/// Malformed and overflowing literals are left to the AST path, which
/// owns their error messages (including numeric field overflow).
#[test]
fn fast_insert_leaves_malformed_and_overflowing_decimals_to_ast() {
    assert!(parse_fast_insert("INSERT INTO t VALUES ('2026-01-01', 1.2.3)").is_none());
    let huge_exp = format!("INSERT INTO t VALUES ('2026-01-01', 1e{})", "9".repeat(32));
    assert!(parse_fast_insert(&huge_exp).is_none());
    let huge_coeff = format!(
        "INSERT INTO t VALUES ('2026-01-01', {})",
        "1".repeat(MAX_COEFF_DIGITS + 1)
    );
    assert!(parse_fast_insert(&huge_coeff).is_none());
}

#[test]
fn dense_slot_layout_decision() {
    // Decision is prefix-diversity-based, never thread-based. With
    // a Zipf-skewed 5000-slot dict a 256-row plain prefix sees ~70
    // distinct slots (~0.28/row); a sealed clustered prefix sees 1
    // or 2 (~0.01/row). The 1/8 floor separates them with margin.
    assert!(dense_slot_path_worth_prefix(70, 256, 5001)); // plain
    assert!(dense_slot_path_worth_prefix(21, 64, 5001)); // plain, short
    assert!(dense_slot_path_worth_prefix(32, 256, 5001)); // at threshold
    assert!(!dense_slot_path_worth_prefix(2, 256, 5001)); // clustered
    assert!(!dense_slot_path_worth_prefix(16, 256, 5001)); // just below
    assert!(!dense_slot_path_worth_prefix(0, 256, 5001)); // all deleted
                                                          // Small dictionaries are cheap to index densely regardless.
    assert!(dense_slot_path_worth_prefix(1, 256, 50));
    assert!(dense_slot_path_worth_prefix(0, 0, 64));
    // No rows kept (large dict): sparse; saturating_mul avoids wrap.
    assert!(!dense_slot_path_worth_prefix(0, 0, 5001));
    assert!(dense_slot_path_worth_prefix(usize::MAX, 256, 5001));
}

/// Issue #111: the typed window kernel on a dual snapshot must
/// merge a plain/tagged twin pair (same text, committed id and
/// `ARENA_TAG | overlay_index`) into one partition, keep a
/// tagged-only symbol as its own partition, and keep NULL as
/// its own partition. Grouping by raw id would split the twin
/// (two `row_number` 1s for AAA) — the regression this guards.
/// The `lag` shape additionally covers the identity-order
/// kernel, which must also not split the twin.
#[test]
fn window_fast_dual_snapshot_merges_tagged_twin() {
    let live = Arc::new(crate::symbol::SharedSymbols::from_list(&[
        "AAA".to_string(),
        "BBB".to_string(),
        "CCC".to_string(),
    ]));
    let overlay = Arc::new(crate::symbol::SharedSymbols::from_list(&[
        "AAA".to_string(),
        "ZZZ".to_string(),
    ]));
    let dict = SymSnapshot::dual_merged(live, 3, overlay);
    assert!(dict.is_dual());
    let tag = crate::sql::catalog::ARENA_TAG;
    let col = |idx: usize, name: &str, ty: SqlType| Expr::Column {
        idx,
        name: name.to_string(),
        ty,
    };
    // Rows: AAA(id0) qty10 px1.0, BBB(id1) qty30 px3.0,
    // AAA twin(TAG|0) qty15 px1.5, ZZZ only(TAG|1) qty5 px0.5,
    // AAA(id0) qty20 px2.0, NULL qty1 px9.9.
    let rel = Relation {
        cols: vec![
            RelCol::Symbol(vec![0, 1, tag, tag | 1, 0, SYMBOL_NULL]),
            RelCol::Long(vec![10, 30, 15, 5, 20, 1]),
            RelCol::Float(vec![1.0, 3.0, 1.5, 0.5, 2.0, 9.9]),
        ],
        len: 6,
    };
    let order = vec![crate::sql::plan::WindowOrder {
        expr: col(1, "qty", SqlType::Long),
        desc: false,
        nulls_first: None,
    }];
    let rn_def = WindowDef {
        func: WindowFunc::RowNumber,
        arg: None,
        arg2: None,
        star: false,
        offset: 0,
        default: None,
        partition_by: vec![col(0, "sym", SqlType::Symbol)],
        order_by: order.clone(),
        frame: None,
        collect_order: Vec::new(),
        ty: SqlType::Long,
    };
    let mut perm_cache = WindowPermCache::new();
    let mut identity_cache = WindowIdentityCache::new();
    let out = compute_window_column_fast(
        &rn_def,
        &rel,
        &dict,
        &mut perm_cache,
        &mut identity_cache,
        None,
    )
    .expect("row_number must stay on the typed kernel for a dual snapshot");
    match out {
        RelCol::Long(v) => {
            assert_eq!(v, vec![1, 1, 2, 1, 3, 1], "twin row_number partitions")
        }
        _ => panic!("expected Long row_number column"),
    }

    // Identity-order shape (float lag): storage order here is
    // plain AAA, twin AAA, tagged-only ZZZ — non-decreasing raw
    // ids, so the identity kernel would split AAA at the twin
    // boundary if it ran; it must decline and merge instead.
    let rel2 = Relation {
        cols: vec![
            RelCol::Symbol(vec![0, tag, tag | 1]),
            RelCol::Long(vec![10, 15, 5]),
            RelCol::Float(vec![1.0, 1.5, 0.5]),
        ],
        len: 3,
    };
    let lag_def = WindowDef {
        func: WindowFunc::Lag,
        arg: Some(col(2, "px", SqlType::Float)),
        arg2: None,
        star: false,
        offset: 1,
        default: None,
        partition_by: vec![col(0, "sym", SqlType::Symbol)],
        order_by: order,
        frame: None,
        collect_order: Vec::new(),
        ty: SqlType::Float,
    };
    let mut perm_cache = WindowPermCache::new();
    let mut identity_cache = WindowIdentityCache::new();
    let out = compute_window_column_fast(
        &lag_def,
        &rel2,
        &dict,
        &mut perm_cache,
        &mut identity_cache,
        None,
    )
    .expect("lag must stay on the typed kernel for a dual snapshot");
    match out {
        RelCol::Float(v) => {
            assert!(v[0].is_nan(), "first AAA row lag is NULL, got {v:?}");
            assert_eq!(v[1], 1.0, "twin row lag is the committed predecessor");
            assert!(v[2].is_nan(), "ZZZ lag is NULL, got {v:?}");
        }
        _ => panic!("expected Float lag column"),
    }
}

/// Dense single-symbol merge (perf-queries Q6): groups come out in
/// first-seen slot order, per-slot accumulators merge in chunk
/// order, and `merge_acc` errors (e.g. integer overflow) propagate
/// instead of being swallowed by the direct-index fold.
#[test]
fn dense_typed_merge_order_and_overflow() {
    let dict = Arc::new(SymSnapshot::from_shared(
        Arc::new(crate::symbol::SharedSymbols::new()),
        1,
    ));
    let def = AggregateDef {
        func: AggFunc::Sum,
        arg: None,
        extra_args: Vec::new(),
        delim: None,
        order_by: Vec::new(),
        distinct: false,
        star: false,
        ty: SqlType::Long,
    };
    let chunk = |slot: u32, v: i128| TypedChunk {
        metas: vec![TypedGroupMeta {
            rep: GroupKey::Sym(slot),
            key_values: Vec::new(),
        }],
        // nslots = dict_len + 1 = 2, one accumulator per slot.
        accs: if slot == SYMBOL_NULL {
            vec![Acc::SumLong(0, 0), Acc::SumLong(v, 1)]
        } else {
            vec![Acc::SumLong(v, 1), Acc::SumLong(0, 0)]
        },
        dense_slots: Some(2),
        text_part: None,
        dense_present: Vec::new(),
    };
    let merged = merge_typed_dense_sym(
        std::slice::from_ref(&def),
        &[chunk(0, 10), chunk(SYMBOL_NULL, 7)],
        &dict,
        None,
    )
    .expect("dense merge");
    assert_eq!(merged.len(), 2, "both slots present");
    match (merged[0].1.as_slice(), merged[1].1.as_slice()) {
        ([Acc::SumLong(v0, n0)], [Acc::SumLong(v1, n1)]) => {
            assert_eq!((*v0, *n0), (10, 1));
            assert_eq!((*v1, *n1), (7, 1));
        }
        _ => panic!("unexpected dense merge accumulators"),
    }

    let overflow = match merge_typed_dense_sym(
        std::slice::from_ref(&def),
        &[chunk(0, i128::MAX - 1), chunk(0, 10)],
        &dict,
        None,
    ) {
        Ok(_) => panic!("overflowed sum must propagate"),
        Err(e) => e,
    };
    assert!(matches!(overflow, Error::Overflow(_)), "unexpected error");
}

/// Plan a simple SELECT exactly as the pg SELECT streaming path does.
fn stream_select_plan(
    engine: &Arc<crate::Engine>,
    sql: &str,
) -> (SelectPlan, Arc<SymSnapshot>, i64) {
    let (stmt, extras) = engine.parse_one(sql).expect("parse");
    let cursor = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
        extras,
    )));
    let plan = crate::sql::plan::plan_statement(engine, &stmt, cursor.clone()).expect("plan");
    crate::sql::ts_syntax::lock_cursor(&cursor)
        .finish()
        .expect("cursor finish");
    match plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
            crate::sql::plan::QueryPlan::Select(sel) => (
                sel.as_ref().clone(),
                engine.symbol_snapshot(),
                crate::sql::value::now_ns(),
            ),
            other => panic!("not a single select: {other:?}"),
        },
        other => panic!("not a select: {other:?}"),
    }
}

fn seed_stream_table(engine: &Arc<crate::Engine>) {
    engine
        .execute("CREATE TABLE ss (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
        .expect("create");
    for day in 11..=12 {
        let vals = (0..12usize)
            .map(|i| {
                format!(
                    "('2026-12-{day:02} 10:{:02}:00', 'S{}', {}.0, {})",
                    i / 5,
                    i % 3,
                    i % 3,
                    i
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .execute(&format!("INSERT INTO ss VALUES {vals}"))
            .expect("seed");
    }
    // A tombstone so WHERE-over-deleted rows is exercised too.
    engine
        .execute("DELETE FROM ss WHERE qty = 4")
        .expect("delete");
}

/// Chunked streaming with global OFFSET/LIMIT yields exactly the
/// rows of the fully materialised executor, for every chunk size.
#[test]
fn select_stream_matches_materialized_with_offset_limit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(crate::Engine::open(dir.path()).expect("open disk engine"));
    seed_stream_table(&engine);

    for sql in [
        "SELECT ts, sym, px, qty FROM ss",
        "SELECT ts, px FROM ss WHERE px >= 1.5",
        "SELECT qty FROM ss WHERE sym = 'S1' LIMIT 5",
        "SELECT qty FROM ss OFFSET 7",
        "SELECT px, qty FROM ss WHERE qty >= 2 LIMIT 6 OFFSET 3",
        "SELECT qty FROM ss LIMIT 0",
        "SELECT qty FROM ss OFFSET 1000",
    ] {
        let expected = match engine.execute(sql).expect("materialized") {
            crate::QueryResult::Rows(rs) => rs.rows(),
            other => panic!("{other:?}"),
        };
        let (sel, dict, now) = stream_select_plan(&engine, sql);
        for chunk_rows in [1usize, 3, 7, 1000] {
            let mut scanner = SelectStreamScanner::new(
                engine.clone(),
                sel.clone(),
                dict.clone(),
                now,
                None,
                chunk_rows,
            )
            .expect("scanner");
            let mut actual = Vec::new();
            let mut chunks = 0usize;
            while let Some(rs) = scanner.next_chunk().expect("chunk") {
                assert!(rs.row_count() <= chunk_rows, "bounded chunk");
                actual.extend(rs.rows());
                chunks += 1;
            }
            assert_eq!(
                actual, expected,
                "{sql} / chunk_rows={chunk_rows} ({chunks} chunks)"
            );
        }
    }
}

#[test]
fn select_stream_rejects_full_result_shapes_and_honours_cancel() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(crate::Engine::open(dir.path()).expect("open disk engine"));
    seed_stream_table(&engine);
    for sql in [
        "SELECT px FROM ss ORDER BY px",
        "SELECT sym, SUM(px) FROM ss GROUP BY sym",
        "SELECT DISTINCT sym FROM ss",
        "SELECT COUNT(*) FROM ss",
    ] {
        let (sel, _, _) = stream_select_plan(&engine, sql);
        assert!(!SelectStreamScanner::supports(&sel), "{sql}");
    }
    let (sel, dict, now) = stream_select_plan(&engine, "SELECT qty FROM ss");
    assert!(SelectStreamScanner::supports(&sel));
    let token = Arc::new(crate::CancelToken::new());
    token.cancel();
    let mut scanner =
        SelectStreamScanner::new(engine.clone(), sel, dict, now, Some(token), 1).expect("scanner");
    assert!(scanner.next_chunk().is_err(), "cancelled SELECT must stop");
}

/// A statement's columns are mapped at scanner construction, so a
/// concurrent SEAL/ALTER/DROP (including on partitions not yet
/// reached) cannot break the in-flight scan.
#[test]
fn select_stream_survives_concurrent_ddl() {
    for ddl in [
        "ALTER TABLE ss DROP COLUMN px",
        "ALTER TABLE ss ALTER COLUMN qty TYPE DOUBLE",
        "SEAL TABLE ss",
        "DROP TABLE ss",
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(crate::Engine::open(dir.path()).expect("open disk engine"));
        seed_stream_table(&engine);
        let (sel, dict, now) =
            stream_select_plan(&engine, "SELECT ts, sym, qty FROM ss WHERE qty >= 0");
        let mut scanner =
            SelectStreamScanner::new(engine.clone(), sel, dict, now, None, 1).expect("scanner");
        let mut rows = scanner
            .next_chunk()
            .expect("first")
            .expect("row")
            .row_count();
        // Vacuum tombstones first: ALTER/DROP refuse them until the
        // partition is sealed. SEAL is itself one of the DDLs under
        // test and remains safe as a no-op here.
        engine.execute("SEAL TABLE ss").expect("seal before ddl");
        engine.execute(ddl).expect(ddl);
        loop {
            match scanner.next_chunk() {
                Ok(Some(rs)) => rows += rs.row_count(),
                Ok(None) => break,
                Err(e) => panic!("after {ddl}: {e}"),
            }
        }
        // 2 days x 12 rows, minus the two tombstoned qty=4 rows.
        assert_eq!(rows, 22, "after {ddl}");
    }
}

/// the one-entry conversion memo must never return a
/// stale instant across a session-zone change, and varying
/// values must miss. (Negative control shape: the
/// cross-statement scratch cache failed exactly this probe.)
#[test]
fn temporal_memo_zone_and_varying() {
    let mut tstz = ColumnDef::new("ts", ColumnType::Timestamp).expect("def");
    tstz.typmod = crate::types::TIMESTAMPTZ_TYPMOD;
    let wall = parse_timestamp_ns("2024-06-15 12:00:00").expect("parse");
    crate::sql::tz::set_current_zone("America/New_York").expect("zone");
    let ny = convert_temporal_ns(SqlType::Timestamp, wall, &tstz);
    // June in New York is EDT (-4): wall 12:00 -> 16:00Z.
    assert_eq!(
        ny,
        parse_timestamp_ns("2024-06-15 16:00:00").expect("parse")
    );
    assert_eq!(convert_temporal_ns(SqlType::Timestamp, wall, &tstz), ny);
    crate::sql::tz::set_current_zone("UTC").expect("zone");
    assert_eq!(convert_temporal_ns(SqlType::Timestamp, wall, &tstz), wall);
    crate::sql::tz::set_current_zone("America/New_York").expect("zone");
    assert_eq!(convert_temporal_ns(SqlType::Timestamp, wall, &tstz), ny);
    assert_eq!(
        convert_temporal_ns(SqlType::Timestamp, wall + 3_600_000_000_000, &tstz),
        ny + 3_600_000_000_000
    );
    assert_eq!(
        convert_temporal_ns(SqlType::TimestampTz, wall, &tstz),
        wall,
        "identity arm unchanged"
    );
    assert_eq!(
        convert_temporal_ns(SqlType::Timestamp, TIMESTAMP_NULL, &tstz),
        TIMESTAMP_NULL,
        "NULL sentinel passthrough"
    );
    crate::sql::tz::set_current_zone("UTC").expect("zone reset");
}

/// `push_typed` funnel-identity arms store the ns directly
/// (pristine-main shape); converting pairs still take the
/// session-zone funnel.
#[test]
fn push_typed_identity_arms_match_funnel() {
    crate::sql::tz::set_current_zone("America/New_York").expect("zone");
    let mut tstz = ColumnDef::new("ts", ColumnType::Timestamp).expect("def");
    tstz.typmod = crate::types::TIMESTAMPTZ_TYPMOD;
    let plain = ColumnDef::new("ts", ColumnType::Timestamp).expect("def");
    let ns = parse_timestamp_ns("2024-06-15 12:00:00").expect("parse");
    let hour = 3_600_000_000_000i64;
    let pushed = |def: &ColumnDef, v: RawScalar<'_>| -> i64 {
        let mut col = ColumnData::Timestamp(Vec::new());
        push_typed(&mut col, def, &v).expect("push");
        let ColumnData::Timestamp(out) = col else {
            panic!("timestamp column");
        };
        out[0]
    };
    assert_eq!(pushed(&tstz, RawScalar::TimestampTz(ns)), ns);
    assert_eq!(pushed(&plain, RawScalar::Timestamp(ns)), ns);
    assert_eq!(pushed(&plain, RawScalar::Date(ns)), ns);
    // Converting pairs under EDT (-4): wall 12:00 -> 16:00Z instant.
    assert_eq!(pushed(&tstz, RawScalar::Timestamp(ns)), ns + 4 * hour);
    assert_eq!(pushed(&tstz, RawScalar::Date(ns)), ns + 4 * hour);
    crate::sql::tz::set_current_zone("UTC").expect("zone reset");
}

/// the bulk INSERT..SELECT append (`push_rows_bulk`)
/// must produce byte-identical partitions to the per-row
/// `push_row` loop for every (source kind × target kind)
/// temporal plan, with nulls, sentinel values and
/// DST-adjacent instants, under several session zones
/// (incl. DST transitions and POSIX offsets). Values are
/// storage-ns, so BC/infinity shapes reduce to range-edge
/// ns (this engine stores no BC or infinite timestamps).
/// Negative control: a mutated plan must NOT match the
/// per-value funnel output.
#[test]
fn bulk_append_matches_push_row() {
    use crate::ResultColumn as RC;
    fn tdef(name: &str, typmod: i32) -> ColumnDef {
        let mut d = ColumnDef::new(name, ColumnType::Timestamp).expect("def");
        d.typmod = typmod;
        d
    }
    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
    }
    let schema = vec![
        ColumnDef::new("id", ColumnType::Long).expect("def"),
        tdef("ts", crate::types::TIMESTAMPTZ_TYPMOD),
        ColumnDef::new("wall", ColumnType::Timestamp).expect("def"),
        tdef("d", crate::types::DATE_TYPMOD),
        tdef("t", crate::types::TIME_TYPMOD),
        tdef("w2c", crate::types::TIMESTAMPTZ_TYPMOD),
        ColumnDef::new("p2w", ColumnType::Timestamp).expect("def"),
        tdef("d2w", crate::types::DATE_TYPMOD),
        tdef("t2w", crate::types::TIME_TYPMOD),
        tdef("d3", crate::types::DATE_TYPMOD),
    ];
    let n = 100_000usize;
    let dst_bases = [
        parse_timestamp_ns("2024-03-10 07:00:00").expect("dst spring"),
        parse_timestamp_ns("2024-11-03 06:00:00").expect("dst fall"),
        parse_timestamp_ns("2024-04-07 14:00:00").expect("apia edge"),
    ];
    let mut lcg = Lcg(0x2545_F491_4F6C_DD1D);
    let gen = |lcg: &mut Lcg| -> Vec<Option<i64>> {
        (0..n)
            .map(|_| {
                let r = lcg.next() % 100;
                if r < 5 {
                    None
                } else if r < 6 {
                    Some(TIMESTAMP_NULL)
                } else if r < 16 {
                    let base = dst_bases[(lcg.next() % 3) as usize];
                    let span = 6 * 86_400_000_000_000i64;
                    Some(base + (lcg.next() % (2 * span as u64)) as i64 - span)
                } else {
                    let v = (lcg.next() % 16_000_000_000_000_000) as i64 - 8_000_000_000_000_000;
                    Some(v)
                }
            })
            .collect()
    };
    // Designated column must never be NULL/sentinel-out-of-date:
    // keep the same generator but force in-range present values.
    let mk_cols = |lcg: &mut Lcg| -> Vec<crate::ResultColumn> {
        let ts: Vec<Option<i64>> = (0..n)
            .map(|_| {
                let v = (lcg.next() % 16_000_000_000_000_000) as i64 - 8_000_000_000_000_000;
                Some(v)
            })
            .collect();
        vec![
            RC::Long((0..n as i64).map(Some).collect()),
            RC::TimestampTz(ts),
            RC::Timestamp(gen(lcg)),
            RC::Date(gen(lcg)),
            RC::Time(gen(lcg)),
            RC::Timestamp(gen(lcg)),
            RC::TimestampTz(gen(lcg)),
            RC::TimestampTz(gen(lcg)),
            RC::TimestampTz(gen(lcg)),
            RC::Timestamp(gen(lcg)),
        ]
    };
    for zone_name in [
        "America/New_York",
        "Asia/Kathmandu",
        "Pacific/Apia",
        "+05:30",
        "UTC",
    ] {
        crate::sql::tz::set_current_zone(zone_name).expect("zone");
        let cols = mk_cols(&mut lcg);
        let targets: Vec<usize> = (0..schema.len()).collect();
        let mut a = PartitionedColumns::new_with_sequences(schema.clone(), &targets, Some(1), None);
        let mut b = PartitionedColumns::new_with_sequences(schema.clone(), &targets, Some(1), None);
        for ri in 0..n {
            let scalars: Vec<RawScalar<'_>> = cols
                .iter()
                .map(|c| RawScalar::from_result_column(c, ri))
                .collect();
            a.push_row(&scalars).expect("push_row");
        }
        assert!(
            b.bulk_eligible(&cols, n),
            "bulk must be eligible ({zone_name})"
        );
        b.push_rows_bulk(&cols, n, None).expect("bulk");
        assert_eq!(
            format!("{:?}", a.take_partitions()),
            format!("{:?}", b.take_partitions()),
            "bulk != per-row under {zone_name}"
        );
    }
    // Negative control: mutated plan (Identity instead of
    // WallToUtc) must differ from the funnel under a DST zone;
    // the correct plan must match it exactly.
    crate::sql::tz::set_current_zone("America/New_York").expect("zone");
    let zone = crate::sql::tz::current_zone();
    let tstz = tdef("ts", crate::types::TIMESTAMPTZ_TYPMOD);
    let base = parse_timestamp_ns("2024-06-15 12:00:00").expect("parse");
    let wall_slice: Vec<Option<i64>> = (0..1_000)
        .map(|i| Some(base + i * 60_000_000_000))
        .collect();
    let mut expect = Vec::new();
    for v in &wall_slice {
        expect.push(convert_temporal_ns(SqlType::Timestamp, v.unwrap(), &tstz));
    }
    let mut mutated = Vec::new();
    append_temporal_slice(&mut mutated, &wall_slice, TemporalPlan::Identity, &zone);
    assert_ne!(mutated, expect, "mutated plan must differ under NY");
    let mut correct = Vec::new();
    append_temporal_slice(&mut correct, &wall_slice, TemporalPlan::WallToUtc, &zone);
    assert_eq!(correct, expect);
    crate::sql::tz::set_current_zone("UTC").expect("zone reset");
}

/// Design §5.1 on the single SQL/COPY ingest point: writing a
/// type's minimum (or anything out of range) errors `22003`
/// (`Error::Overflow`), never a silent NULL; an explicit NULL
/// still writes the sentinel.
#[test]
fn push_typed_rejects_minimum_and_out_of_range() {
    fn def(ty: ColumnType) -> ColumnDef {
        ColumnDef::new("c", ty).expect("col def")
    }
    // Short via Long / Float / Text inputs.
    for bad in [
        RawScalar::Long(i16::MIN as i64),
        RawScalar::Long(32768),
        RawScalar::Float(-32768.0),
        RawScalar::Text("-32768"),
    ] {
        let mut col = empty_column(ColumnType::Short);
        let err = push_typed(&mut col, &def(ColumnType::Short), &bad)
            .expect_err("short minimum/range must error");
        assert!(
            matches!(err, Error::Overflow(ref m) if m.contains("smallint out of range")),
            "short {bad:?} -> {err:?}"
        );
        assert_eq!(column_len(&col), 0, "rejected value must not be pushed");
    }
    // Int via Long input.
    for bad in [
        RawScalar::Long(i32::MIN as i64),
        RawScalar::Long(2147483648),
    ] {
        let mut col = empty_column(ColumnType::Int);
        assert!(
            matches!(
                push_typed(&mut col, &def(ColumnType::Int), &bad),
                Err(Error::Overflow(_))
            ),
            "int {bad:?} must overflow"
        );
    }
    // Long: only the sentinel itself is rejected, via Long,
    // Float (-2^63 rounds to i64::MIN) and Text inputs.
    for bad in [
        RawScalar::Long(i64::MIN),
        RawScalar::Float(-9223372036854775808.0),
        RawScalar::Text("-9223372036854775808"),
    ] {
        let mut col = empty_column(ColumnType::Long);
        assert!(
            matches!(
                push_typed(&mut col, &def(ColumnType::Long), &bad),
                Err(Error::Overflow(_))
            ),
            "long {bad:?} must overflow"
        );
    }
    // Happy paths + NULL sentinel writes.
    let mut col = empty_column(ColumnType::Short);
    push_typed(&mut col, &def(ColumnType::Short), &RawScalar::Long(32767)).expect("max");
    push_typed(&mut col, &def(ColumnType::Short), &RawScalar::Null).expect("null");
    assert!(
        matches!(col, ColumnData::Short(ref v) if v == &[32767, SHORT_NULL]),
        "{col:?}"
    );
    let mut col = empty_column(ColumnType::Int);
    push_typed(&mut col, &def(ColumnType::Int), &RawScalar::Long(-5)).expect("in range");
    push_typed(&mut col, &def(ColumnType::Int), &RawScalar::Null).expect("null");
    assert!(
        matches!(col, ColumnData::Int(ref v) if v == &[-5, INT_NULL]),
        "{col:?}"
    );
    let mut col = empty_column(ColumnType::Long);
    push_typed(&mut col, &def(ColumnType::Long), &RawScalar::Null).expect("null");
    assert!(
        matches!(col, ColumnData::Long(ref v) if v == &[LONG_NULL]),
        "{col:?}"
    );
    let mut col = empty_column(ColumnType::Real);
    push_typed(&mut col, &def(ColumnType::Real), &RawScalar::Float(1.5)).expect("real");
    push_typed(&mut col, &def(ColumnType::Real), &RawScalar::Long(3)).expect("real int");
    push_typed(&mut col, &def(ColumnType::Real), &RawScalar::Null).expect("null");
    match col {
        ColumnData::Real(v) => {
            assert_eq!(v[0], 1.5);
            assert_eq!(v[1], 3.0);
            assert!(v[2].is_nan(), "real null is NaN sentinel");
        }
        other => panic!("expected Real column, got {other:?}"),
    }
}

fn repl_test_engine(root: &std::path::Path) -> Arc<crate::Engine> {
    let rcfg = crate::repl::ReplConfig {
        node_id: "ddl-cancel-test".to_string(),
        initial_role: Some(crate::repl::state::Role::Leader),
        ..Default::default()
    };
    let state = crate::repl::state::ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(crate::repl::state::Role::Leader);
    let opts = crate::EngineOptions {
        replication: Some(state),
        ..crate::EngineOptions::default()
    };
    Arc::new(crate::Engine::open_with_options(root, opts).expect("open engine"))
}

/// Regression: on a WAL-backed engine a
/// multi-row ON CONFLICT DO UPDATE assigning brand-new SYMBOL
/// values failed at the second inner UPDATE — its predecessor
/// patch (symbol id interned by the first inner update) was
/// decoded against the statement-start dictionary snapshot
/// (`UPDATE patch symbol id N does not resolve`). The apply loop
/// now refreshes the snapshot per inner update.
#[test]
fn onconflict_multirow_new_symbols_replicated() {
    let stamp = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap_or(0);
    let root = std::env::temp_dir().join(format!("esuyo-onc1-test-{}-{stamp}", std::process::id()));
    std::fs::create_dir_all(&root).expect("root");
    let engine = repl_test_engine(&root);
    let run = |sql: &str| match engine.execute(sql) {
        Ok(r) => r,
        Err(e) => panic!("statement failed: {sql}\nerror: {e}"),
    };
    run(
        "CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, \
             PRIMARY KEY(qty)) CLUSTER BY (sym)",
    );
    for q in 0..40 {
        run(&format!(
            "INSERT INTO kt VALUES ('2026-12-08 10:00:00','BASE',1.0,{q})"
        ));
    }
    let vals: Vec<String> = (0..20)
        .map(|i| format!("('2026-12-08 11:00:00','NEW{i}',1.0,{i})"))
        .collect();
    run(&format!(
        "INSERT INTO kt VALUES {} ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym",
        vals.join(",")
    ));
    let got = match run("SELECT qty, sym FROM kt WHERE qty < 20 ORDER BY qty") {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows, got {other:?}"),
    };
    let want: Vec<Vec<Value>> = (0..20)
        .map(|i| vec![Value::Long(i), Value::Text(format!("NEW{i}"))])
        .collect();
    assert_eq!(got, want, "every conflicting row must take its new symbol");
    // Edge: NULL new symbol multi-row must also apply cleanly.
    let nulls: Vec<String> = (0..5)
        .map(|i| format!("('2026-12-08 12:00:00',NULL,2.0,{i})"))
        .collect();
    run(&format!(
        "INSERT INTO kt VALUES {} ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym",
        nulls.join(",")
    ));
    let got = match run("SELECT sym FROM kt WHERE qty = 0") {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(got, vec![vec![Value::Null]]);
    let _ = std::fs::remove_dir_all(&root);
}

/// Finding 7 (review2): replicated DDL checks the cancel token
/// once (in `execute_plan`) and then blocks on
/// `repl_write_lock` with no token, so a statement cancelled
/// while queued on the lock still logs and applies once the
/// lock frees. A cancelled queued CREATE must apply nothing;
/// a cancelled queued DROP must drop nothing.
#[test]
fn ddl_cancelled_while_queued_on_write_lock_applies_nothing() {
    let stamp = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap_or(0);
    let root = std::env::temp_dir().join(format!(
        "esuyo-ddl-cancel-test-{}-{stamp}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).expect("root");
    let engine = repl_test_engine(&root);
    // Warm up (initialises replication/WAL) and seed a victim.
    engine
        .execute("CREATE TABLE victim (ts TIMESTAMP, px DOUBLE)")
        .expect("warmup create");

    // CREATE queued behind a held write lock.
    let guard = engine.repl_write_lock().lock();
    let token = Arc::new(CancelToken::new());
    let worker = {
        let engine = engine.clone();
        let token = token.clone();
        std::thread::spawn(move || {
            engine.execute_with_cancel("CREATE TABLE queued (ts TIMESTAMP, px DOUBLE)", token)
        })
    };
    std::thread::sleep(Duration::from_millis(300));
    token.cancel();
    std::thread::sleep(Duration::from_millis(100));
    drop(guard);
    let res = worker.join().expect("worker");
    assert!(
        matches!(res, Err(Error::Cancelled(_))),
        "queued CREATE cancelled while waiting must err Cancelled, got {res:?}"
    );
    assert!(
        !engine.table_exists("queued"),
        "cancelled queued CREATE applied"
    );

    // DROP queued behind a held write lock.
    let guard = engine.repl_write_lock().lock();
    let token = Arc::new(CancelToken::new());
    let worker = {
        let engine = engine.clone();
        let token = token.clone();
        std::thread::spawn(move || engine.execute_with_cancel("DROP TABLE victim", token))
    };
    std::thread::sleep(Duration::from_millis(300));
    token.cancel();
    std::thread::sleep(Duration::from_millis(100));
    drop(guard);
    let res = worker.join().expect("worker");
    assert!(
        matches!(res, Err(Error::Cancelled(_))),
        "queued DROP cancelled while waiting must err Cancelled, got {res:?}"
    );
    assert!(
        engine.table_exists("victim"),
        "cancelled queued DROP applied"
    );

    drop(engine);
    let _ = std::fs::remove_dir_all(&root);
}

/// Regression (insert-throughput): acquiring the repl write
/// lock under contention must still succeed once the holder
/// releases — past the bounded spin budget the acquisition
/// falls back to sleep-polling, and the token is honoured in
/// both phases. The holder here keeps the lock far longer
/// than the spin budget, so both phases run; an
/// already-cancelled waiter must error without acquiring.
#[test]
fn repl_write_lock_acquire_succeeds_after_contended_release() {
    let stamp = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap_or(0);
    let root = std::env::temp_dir().join(format!(
        "esuyo-repl-lock-acquire-test-{}-{stamp}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).expect("root");
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
        .expect("warmup create");

    // Already-cancelled waiter errors while the lock is held.
    let guard = engine.repl_write_lock().lock();
    let token = Arc::new(CancelToken::new());
    token.cancel();
    let res = lock_repl_write_cancellable(&engine, Some(token.as_ref()));
    assert!(
        matches!(res, Err(Error::Cancelled(_))),
        "cancelled waiter must err Cancelled, got {res:?}"
    );
    drop(res);
    drop(guard);

    // Uncancelled waiter acquires once the holder releases
    // (30 ms hold >> the 2 ms spin budget, so the sleep-poll
    // phase is exercised too).
    let guard = engine.repl_write_lock().lock();
    let worker = {
        let engine = engine.clone();
        std::thread::spawn(move || lock_repl_write_cancellable(&engine, None).map(|_| ()))
    };
    std::thread::sleep(Duration::from_millis(30));
    drop(guard);
    let acquired = worker.join().expect("worker");
    assert!(
        acquired.is_ok(),
        "queued waiter must acquire after release, got {acquired:?}"
    );

    drop(engine);
    let _ = std::fs::remove_dir_all(&root);
}

// -----------------------------------------------------------------
// DELETE tombstone reader integration (§10.2, tasks 3-4): hand-built
// `.deleted` pointers (no executor yet) must hide exactly the
// tombstoned physical rows from every read path, while leaving
// tombstone-free partitions untouched.
// -----------------------------------------------------------------

fn tomb_text(engine: &crate::Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql) {
        Ok(crate::QueryResult::Rows(rs)) => rs.to_text_rows(),
        Ok(other) => panic!("expected rows for {sql:?}, got {other:?}"),
        Err(e) => panic!("statement failed: {sql}\nerror: {e}"),
    }
}

fn tomb_ok(engine: &crate::Engine, sql: &str) {
    match engine.execute(sql) {
        Ok(_) => {}
        Err(e) => panic!("statement failed: {sql}\nerror: {e}"),
    }
}

/// Write a bitmap + live pointer tombstoning `deleted` physical
/// rows of `<root>/<date>/<table>` (gen/layout derived from the
/// partition on disk, exactly like a committed DELETE would).
fn tomb_write(
    root: &std::path::Path,
    date: &str,
    table: &str,
    txid: u64,
    snapshot_end: usize,
    deleted: &[usize],
) {
    use crate::partition::{
        current_layout_desc, live_generation_name, write_deleted_bitmap, DeletedBitmap,
        DeletedPointer,
    };
    let part_root = root.join(date).join(table);
    let mut bm = DeletedBitmap::new(snapshot_end);
    for &row in deleted {
        bm.set(row);
    }
    write_deleted_bitmap(&part_root, txid, bm.as_bytes()).expect("write bitmap");
    let ptr = DeletedPointer::from_bitmap(
        txid,
        live_generation_name(&part_root),
        current_layout_desc(&part_root).expect("layout"),
        &bm,
    );
    ptr.write_atomic(&part_root).expect("write pointer");
}

/// Storage-order scan of a unique numeric column (`px`/`bid`/`n`):
/// position `i` in the result is physical row `i`.
fn tomb_scan_nums(engine: &crate::Engine, sql: &str) -> Vec<i64> {
    tomb_text(engine, sql)
        .iter()
        .map(|r| {
            r[0].as_deref()
                .expect("non-null scan value")
                .parse::<f64>()
                .expect("numeric scan value") as i64
        })
        .collect()
}

fn tomb_indices(scan: &[i64], wanted: &[i64]) -> Vec<usize> {
    scan.iter()
        .enumerate()
        .filter(|(_, v)| wanted.contains(v))
        .map(|(i, _)| i)
        .collect()
}

fn tomb_some(s: &str) -> Option<String> {
    Some(s.to_string())
}

#[test]
fn tombstoned_rows_never_leak_plain_grouped_window() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let scan: Vec<i64>;
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        );
        // px encodes insertion order; sym alternates AAA/BBB.
        let mut values = String::new();
        for i in 0..10i64 {
            let sym = if i % 2 == 0 { "AAA" } else { "BBB" };
            values.push_str(&format!(
                "('2026-12-11 10:00:{:02}', '{sym}', {:.1}, {}),",
                i,
                (i + 1) * 10,
                i + 1
            ));
        }
        values.pop();
        tomb_ok(&engine, &format!("INSERT INTO trades VALUES {values}"));
        scan = tomb_scan_nums(&engine, "SELECT px FROM trades");
    }
    // Physical rows holding px=20 (BBB, qty 2) and px=50 (AAA, qty 5).
    let deleted = tomb_indices(&scan, &[20, 50]);
    assert_eq!(deleted.len(), 2);
    tomb_write(&root, "2026.12.11", "trades", 801, 10, &deleted);

    let engine = crate::Engine::open(&root).expect("reopen with tombstones");
    // Plain scan + filtering + top-k never leak tombstoned rows.
    let pxs: Vec<i64> = tomb_text(&engine, "SELECT px FROM trades ORDER BY px")
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse::<f64>().unwrap() as i64)
        .collect();
    assert_eq!(pxs, vec![10, 30, 40, 60, 70, 80, 90, 100]);
    let top: Vec<i64> = tomb_text(&engine, "SELECT px FROM trades ORDER BY px DESC LIMIT 2")
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse::<f64>().unwrap() as i64)
        .collect();
    assert_eq!(top, vec![100, 90]);
    // Unfiltered aggregates (typed kernel) see only live rows.
    assert_eq!(
        tomb_text(
            &engine,
            "SELECT count(*), sum(px), min(px), max(px) FROM trades"
        ),
        vec![vec![
            tomb_some("8"),
            tomb_some("480"),
            tomb_some("10"),
            tomb_some("100")
        ]]
    );
    // Grouped aggregate: AAA qty 1+3+7+9=20, BBB qty 4+6+8+10=28.
    assert_eq!(
        tomb_text(
            &engine,
            "SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym"
        ),
        vec![
            vec![tomb_some("AAA"), tomb_some("4"), tomb_some("20")],
            vec![tomb_some("BBB"), tomb_some("4"), tomb_some("28")],
        ]
    );
    // Equality-filtered scan (attribute selection path).
    assert_eq!(
        tomb_text(
            &engine,
            "SELECT px FROM trades WHERE sym = 'AAA' ORDER BY px"
        ),
        vec![
            vec![tomb_some("10")],
            vec![tomb_some("30")],
            vec![tomb_some("70")],
            vec![tomb_some("90")],
        ]
    );
    // LATEST ON (backward scan on this unclustered table) also
    // skips tombstoned rows: latest live per symbol is px=90/100.
    assert_eq!(
        tomb_text(
            &engine,
            "SELECT sym, px FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"
        ),
        vec![
            vec![tomb_some("AAA"), tomb_some("90")],
            vec![tomb_some("BBB"), tomb_some("100")],
        ]
    );
    // Window lag walks live rows only.
    assert_eq!(
        tomb_text(
            &engine,
            "SELECT sym, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l \
                 FROM trades ORDER BY sym, ts"
        ),
        vec![
            vec![tomb_some("AAA"), tomb_some("10"), None],
            vec![tomb_some("AAA"), tomb_some("30"), tomb_some("10")],
            vec![tomb_some("AAA"), tomb_some("70"), tomb_some("30")],
            vec![tomb_some("AAA"), tomb_some("90"), tomb_some("70")],
            vec![tomb_some("BBB"), tomb_some("40"), None],
            vec![tomb_some("BBB"), tomb_some("60"), tomb_some("40")],
            vec![tomb_some("BBB"), tomb_some("80"), tomb_some("60")],
            vec![tomb_some("BBB"), tomb_some("100"), tomb_some("80")],
        ]
    );
}

#[test]
fn tombstoned_clustered_sealed_latest_on_and_sample_by() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let scan: Vec<i64>;
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) \
                 CLUSTER BY (sym)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO trades VALUES \
                 ('2026-12-11 00:00:10', 'AAA', 10.0, 1), \
                 ('2026-12-11 00:00:20', 'AAA', 20.0, 2), \
                 ('2026-12-11 00:00:30', 'AAA', 30.0, 3), \
                 ('2026-12-11 00:00:10', 'BBB', 40.0, 4), \
                 ('2026-12-11 00:00:20', 'BBB', 50.0, 5), \
                 ('2026-12-11 00:00:30', 'BBB', 60.0, 6)",
        );
        tomb_ok(&engine, "SEAL TABLE trades FOR DATE '2026-12-11'");
        // Physical order after sealing is cluster storage order.
        scan = tomb_scan_nums(&engine, "SELECT px FROM trades");
    }
    // Tombstone each symbol's latest row (px=30 AAA, px=60 BBB).
    let deleted = tomb_indices(&scan, &[30, 60]);
    assert_eq!(deleted.len(), 2);
    tomb_write(&root, "2026.12.11", "trades", 802, 6, &deleted);

    let engine = crate::Engine::open(&root).expect("reopen with tombstones");
    // LATEST ON must fall back to the newest live row per symbol.
    assert_eq!(
        tomb_text(
            &engine,
            "SELECT sym, px FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"
        ),
        vec![
            vec![tomb_some("AAA"), tomb_some("20")],
            vec![tomb_some("BBB"), tomb_some("50")],
        ]
    );
    // Parted SAMPLE BY over the sealed slices sees live rows only.
    assert_eq!(
        tomb_text(
            &engine,
            "SELECT ts, sym, COUNT(*), SUM(px) FROM trades SAMPLE BY 1h ORDER BY ts, sym"
        ),
        vec![
            vec![
                tomb_some("2026-12-11 00:00:00"),
                tomb_some("AAA"),
                tomb_some("2"),
                tomb_some("30"),
            ],
            vec![
                tomb_some("2026-12-11 00:00:00"),
                tomb_some("BBB"),
                tomb_some("2"),
                tomb_some("90"),
            ],
        ]
    );
    assert_eq!(
        tomb_text(&engine, "SELECT count(*) FROM trades"),
        vec![vec![tomb_some("4")]]
    );
}

#[test]
fn tombstoned_quotes_asof_and_inner_join() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let scan: Vec<i64>;
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        tomb_ok(
            &engine,
            "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:10', 'AAA', 10.0), \
                 ('2026-12-11 10:00:20', 'AAA', 20.0), \
                 ('2026-12-11 10:00:30', 'AAA', 30.0)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO quotes VALUES \
                 ('2026-12-11 10:00:10', 'AAA', 10.0), \
                 ('2026-12-11 10:00:20', 'AAA', 20.0), \
                 ('2026-12-11 10:00:30', 'AAA', 30.0)",
        );
        scan = tomb_scan_nums(&engine, "SELECT bid FROM quotes");
    }
    // Tombstone the newest quote (bid=30 at ts+30s).
    let deleted = tomb_indices(&scan, &[30]);
    assert_eq!(deleted.len(), 1);
    tomb_write(&root, "2026.12.11", "quotes", 803, 3, &deleted);

    let engine = crate::Engine::open(&root).expect("reopen with tombstones");
    // ASOF (direct matcher): the +30s trade falls back to bid=20.
    assert_eq!(
        tomb_text(
            &engine,
            "SELECT t.sym, q.bid FROM trades t ASOF JOIN quotes q \
                 ON (t.sym = q.sym) ORDER BY t.ts, t.sym"
        ),
        vec![
            vec![tomb_some("AAA"), tomb_some("10")],
            vec![tomb_some("AAA"), tomb_some("20")],
            vec![tomb_some("AAA"), tomb_some("20")],
        ]
    );
    // ASOF aggregate (streaming matcher): bids 10+20+20=50, not 60.
    assert_eq!(
        tomb_text(
            &engine,
            "SELECT count(*), count(q.bid), sum(q.bid) FROM trades t \
                 ASOF JOIN quotes q ON (t.sym = q.sym)"
        ),
        vec![vec![tomb_some("3"), tomb_some("3"), tomb_some("50")]]
    );
    // Inner join leaf: the tombstoned quote never probes.
    assert_eq!(
        tomb_text(
            &engine,
            "SELECT t.px, q.bid FROM trades t JOIN quotes q \
                 ON t.ts = q.ts AND t.sym = q.sym ORDER BY t.px"
        ),
        vec![
            vec![tomb_some("10"), tomb_some("10")],
            vec![tomb_some("20"), tomb_some("20")],
        ]
    );
}

#[test]
fn tombstone_count_property_random_bitmaps() {
    const N: usize = 257;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let scan: Vec<i64>;
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        let mut values = String::new();
        for i in 0..N {
            values.push_str(&format!(
                "('2026-12-11 10:{:02}:{:02}', {:.1}),",
                (i / 60) % 60,
                i % 60,
                i + 1
            ));
        }
        values.pop();
        tomb_ok(&engine, &format!("INSERT INTO t VALUES {values}"));
        scan = tomb_scan_nums(&engine, "SELECT px FROM t");
    }
    assert_eq!(scan.len(), N);
    // 12 seeded bitmaps; seed 0 is the empty-bitmap iteration
    // (pointer present, zero bits set).
    let mut state: u64 = 0x5EED_1234;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for seed in 0..12u64 {
        let mut logical_deleted: Vec<i64> = Vec::new();
        if seed > 0 {
            for id in 1..=(N as i64) {
                if next() % 3 == 0 {
                    logical_deleted.push(id);
                }
            }
        }
        let indices = tomb_indices(&scan, &logical_deleted);
        tomb_write(&root, "2026.12.11", "t", 900 + seed, N, &indices);
        let engine = crate::Engine::open(&root).expect("reopen");
        let expected_count = N - logical_deleted.len();
        let expected_sum: i64 = (1..=(N as i64))
            .filter(|id| !logical_deleted.contains(id))
            .sum();
        assert_eq!(
            tomb_text(&engine, "SELECT count(*), sum(px) FROM t"),
            vec![vec![
                tomb_some(&expected_count.to_string()),
                tomb_some(&expected_sum.to_string()),
            ]],
            "seed {seed} ({} deleted)",
            logical_deleted.len()
        );
        drop(engine);
    }
}

#[test]
fn tombstone_only_full_scan_uses_bitmap_and_keeps_appended_tail() {
    // The no-WHERE full scan (count(*), sum(px)) must consult the
    // tombstone bitmap directly through `MaskPred::Deleted`, hide
    // only rows below `snapshot_end`, and keep rows appended after
    // the DELETE snapshot (physical rows >= snapshot_end) visible.
    const N: usize = 40;
    const SNAPSHOT_END: usize = 30; // 30 snapshotted + 10 appended rows
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let scan: Vec<i64>;
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        let mut values = String::new();
        for i in 0..N {
            values.push_str(&format!(
                "('2026-12-11 10:{:02}:{:02}', {}.0),",
                i / 60,
                i % 60,
                i + 1
            ));
        }
        values.pop();
        tomb_ok(&engine, &format!("INSERT INTO t VALUES {values}"));
        scan = tomb_scan_nums(&engine, "SELECT px FROM t");
    }
    assert_eq!(scan.len(), N);
    // Delete three physical rows inside the snapshot universe.
    let deleted_rows = [2usize, 7, 19];
    tomb_write(&root, "2026.12.11", "t", 950, SNAPSHOT_END, &deleted_rows);
    let engine = crate::Engine::open(&root).expect("reopen");

    // Live rows: all 40 minus the 3 tombstones. The 10 rows appended
    // beyond snapshot_end (physical 30..40, px 31..40) are visible:
    // is_deleted(row >= snapshot_end) is false and deleted_below caps
    // at snapshot_end, so neither the sum nor the count hides them.
    let expected_count = N - deleted_rows.len();
    let expected_sum: i64 = (1..=N as i64)
        .filter(|id| !deleted_rows.contains(&((*id - 1) as usize)))
        .sum();
    assert_eq!(
        tomb_text(&engine, "SELECT count(*) FROM t"),
        vec![vec![tomb_some(&expected_count.to_string())]],
        "count(*) must use the bitmap-backed full scan"
    );
    assert_eq!(
        tomb_text(&engine, "SELECT sum(px) FROM t"),
        vec![vec![tomb_some(&expected_sum.to_string())]],
        "sum(px) full scan must skip tombstones, keep appended tail"
    );
    // A fused predicate with tombstones present runs through the
    // PredDeleted word kernels and returns the correct live subset.
    assert_eq!(
        tomb_text(&engine, "SELECT count(*), sum(px) FROM t WHERE px >= 30.0"),
        vec![vec![tomb_some("11"), tomb_some("385")]]
    );
}

#[test]
fn tombstone_differential_random_deletes_all_shapes() {
    // Differential coverage for the word-at-a-time tombstone
    // kernels (design section 19): random tombstones (seeded,
    // forced 64-row word boundaries included) over a typed
    // table with NULLs and narrow/numeric columns, asserted
    // shape-by-shape against a logical model built from the
    // pre-delete capture — filtered (fused + tri), unfiltered,
    // grouped, SAMPLE BY, ASOF, LATEST ON, window, COPY TO
    // (streaming scanner) and sealed-clustered selections.
    #[derive(Clone)]
    struct Row {
        ts: String,
        sym: String,
        px: Option<i64>,
        qty: Option<i64>,
        s: Option<i64>,
        iv: Option<i64>,
        r: Option<f64>,
        amt_cents: Option<i64>,
        flag: bool,
        raw: Vec<Option<String>>,
    }
    fn parse_cents(text: &str) -> i64 {
        let (neg, t) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        let (dollars, frac) = match t.split_once('.') {
            Some((d, f)) => (d, f),
            None => (t, ""),
        };
        let mut cents: i64 = dollars.parse().unwrap_or(0) * 100;
        let mut f = frac.to_string();
        while f.len() < 2 {
            f.push('0');
        }
        cents += f[..2].parse::<i64>().unwrap_or(0);
        if neg {
            -cents
        } else {
            cents
        }
    }
    fn fmt_num(v: f64) -> String {
        if v == v.trunc() && v.abs() < 9.0e15 {
            format!("{}", v as i64)
        } else {
            format!("{v}")
        }
    }
    fn opt_i64(cell: &Option<String>) -> Option<i64> {
        cell.as_deref().map(|t| t.parse::<f64>().unwrap() as i64)
    }
    fn opt_f64(cell: &Option<String>) -> Option<f64> {
        cell.as_deref().map(|t| t.parse::<f64>().unwrap())
    }

    const N: usize = 700;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let captured: Vec<Vec<Option<String>>>;
    let quote_capture: Vec<Vec<Option<String>>>;
    let sealed_capture: Vec<Vec<Option<String>>>;
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, \
                 s SMALLINT, iv INTEGER, r REAL, amt NUMERIC(10,2), flag BOOLEAN)",
        );
        let syms = ["AAA", "BBB", "CCC"];
        let mut values = String::new();
        for i in 0..N {
            let sec = i * 37;
            let px = if i % 89 == 0 {
                "NULL".to_string()
            } else {
                format!("{}.0", (i * 37) % 500)
            };
            let qty = if i % 83 == 0 {
                "NULL".to_string()
            } else {
                format!("{}", (i * 13) % 1000)
            };
            let s = if i % 79 == 0 {
                "NULL".to_string()
            } else {
                format!("{}", ((i * 29) % 200) as i64 - 100)
            };
            let iv = if i % 71 == 0 {
                "NULL".to_string()
            } else {
                format!("{}", ((i * 41) % 100_000) as i64 - 50_000)
            };
            let r = if i % 73 == 0 {
                "NULL".to_string()
            } else {
                format!("{}", (((i * 17) % 200) as i64 - 50) as f64 / 4.0)
            };
            let cents = ((i * 7) % 1000) as i64 - 200;
            let amt = format!(
                "{}{}.{:02}",
                if cents < 0 { "-" } else { "" },
                cents.abs() / 100,
                cents.abs() % 100
            );
            values.push_str(&format!(
                "('2026-12-11 {:02}:{:02}:{:02}', '{}', {px}, {qty}, {s}, {iv}, {r}, {amt}, {}),",
                sec / 3600,
                (sec / 60) % 60,
                sec % 60,
                syms[i % 3],
                i % 5 < 2,
            ));
        }
        values.pop();
        tomb_ok(&engine, &format!("INSERT INTO t VALUES {values}"));
        captured = tomb_text(
            &engine,
            "SELECT ts, sym, px, qty, s, iv, r, amt, flag FROM t",
        );
        assert_eq!(captured.len(), N);

        tomb_ok(
            &engine,
            "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
        );
        let mut qvalues = String::new();
        for i in 0..120 {
            let sec = i * 120;
            qvalues.push_str(&format!(
                "('2026-12-11 {:02}:{:02}:{:02}', '{}', {}.0),",
                sec / 3600,
                (sec / 60) % 60,
                sec % 60,
                syms[i % 3],
                i * 3,
            ));
        }
        qvalues.pop();
        tomb_ok(&engine, &format!("INSERT INTO quotes VALUES {qvalues}"));
        quote_capture = tomb_text(&engine, "SELECT ts, sym, bid FROM quotes");
        assert_eq!(quote_capture.len(), 120);

        tomb_ok(
            &engine,
            "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) \
                 CLUSTER BY (sym)",
        );
        let mut cvalues = String::new();
        for i in 0..260 {
            let sec = i * 61;
            cvalues.push_str(&format!(
                "('2026-12-11 {:02}:{:02}:{:02}', '{}', {}.0, {}),",
                sec / 3600,
                (sec / 60) % 60,
                sec % 60,
                syms[i % 3],
                (i * 11) % 400,
                i % 500,
            ));
        }
        cvalues.pop();
        tomb_ok(&engine, &format!("INSERT INTO c VALUES {cvalues}"));
        tomb_ok(&engine, "SEAL TABLE c FOR DATE '2026-12-11'");
        sealed_capture = tomb_text(&engine, "SELECT ts, sym, px, qty FROM c");
        assert_eq!(sealed_capture.len(), 260);
    }

    let rows: Vec<Row> = captured
        .iter()
        .map(|raw| Row {
            ts: raw[0].clone().expect("ts"),
            sym: raw[1].clone().expect("sym"),
            px: opt_i64(&raw[2]),
            qty: opt_i64(&raw[3]),
            s: opt_i64(&raw[4]),
            iv: opt_i64(&raw[5]),
            r: opt_f64(&raw[6]),
            amt_cents: raw[7].as_deref().map(parse_cents),
            flag: matches!(raw[8].as_deref(), Some("t" | "true" | "TRUE" | "True")),
            raw: raw.clone(),
        })
        .collect();
    let mut lcg: u64 = 0xC0FF_EE12_3456;
    let mut next_rand = move || {
        lcg ^= lcg << 13;
        lcg ^= lcg >> 7;
        lcg ^= lcg << 17;
        lcg
    };
    let boundary = [0usize, 1, 63, 64, 65, 127, 128, 191, 192, 255, 699];
    let deleted: Vec<usize> = (0..N)
        .filter(|&i| next_rand() % 5 < 2 || boundary.contains(&i))
        .collect();
    let live: Vec<Row> = rows
        .iter()
        .enumerate()
        .filter(|(i, _)| !deleted.contains(i))
        .map(|(_, r)| r.clone())
        .collect();
    assert!(!live.is_empty() && deleted.len() > 100);

    let qdeleted: Vec<usize> = (0..120).filter(|_| next_rand() % 3 == 0).collect();
    let qrows: Vec<(String, String, Option<String>)> = quote_capture
        .iter()
        .map(|raw| {
            (
                raw[0].clone().expect("qts"),
                raw[1].clone().expect("qsym"),
                raw[2].clone(),
            )
        })
        .collect();
    let live_quotes: Vec<&(String, String, Option<String>)> = qrows
        .iter()
        .enumerate()
        .filter(|(i, _)| !qdeleted.contains(i))
        .map(|(_, q)| q)
        .collect();

    let sealed_rows: Vec<Row> = sealed_capture
        .iter()
        .map(|raw| Row {
            ts: raw[0].clone().expect("ts"),
            sym: raw[1].clone().expect("sym"),
            px: opt_i64(&raw[2]),
            qty: opt_i64(&raw[3]),
            s: None,
            iv: None,
            r: None,
            amt_cents: None,
            flag: false,
            raw: raw.clone(),
        })
        .collect();
    let cdeleted: Vec<usize> = (0..260)
        .filter(|&i| next_rand() % 5 < 2 || [0usize, 63, 64, 127, 128, 259].contains(&i))
        .collect();
    let sealed_live: Vec<Row> = sealed_rows
        .iter()
        .enumerate()
        .filter(|(i, _)| !cdeleted.contains(i))
        .map(|(_, r)| r.clone())
        .collect();

    tomb_write(&root, "2026.12.11", "t", 970, N, &deleted);
    tomb_write(&root, "2026.12.11", "quotes", 971, 120, &qdeleted);
    tomb_write(&root, "2026.12.11", "c", 972, 260, &cdeleted);

    let eng = std::sync::Arc::new(crate::Engine::open(&root).expect("reopen tombstoned"));

    // Plain storage-order scan: exact text-row equality.
    assert_eq!(
        tomb_text(&eng, "SELECT ts, sym, px, qty, s, iv, r, amt, flag FROM t"),
        live.iter().map(|r| r.raw.clone()).collect::<Vec<_>>(),
        "plain scan"
    );

    // Aggregate helper over a predicate-filtered live set.
    let agg_expected = |pred: &dyn Fn(&Row) -> bool| -> Vec<Option<String>> {
        let sel: Vec<&Row> = live.iter().filter(|r| pred(r)).collect();
        let sum_i = |get: &dyn Fn(&Row) -> Option<i64>| -> Option<String> {
            if sel.iter().any(|r| get(r).is_some()) {
                Some(sel.iter().filter_map(|r| get(r)).sum::<i64>().to_string())
            } else {
                None
            }
        };
        let sum_r = if sel.iter().any(|r| r.r.is_some()) {
            Some(fmt_num(sel.iter().filter_map(|r| r.r).sum()))
        } else {
            None
        };
        vec![
            tomb_some(&sel.len().to_string()),
            sum_i(&|r: &Row| r.px),
            sum_i(&|r: &Row| r.qty),
            sum_i(&|r: &Row| r.s),
            sum_i(&|r: &Row| r.iv),
            sum_r,
        ]
    };
    let agg_sql = "SELECT count(*), sum(px), sum(qty), sum(s), sum(iv), sum(r) FROM t";
    let p_true: &dyn Fn(&Row) -> bool = &|_| true;
    let p_px_lt: &dyn Fn(&Row) -> bool = &|r: &Row| r.px.is_some_and(|v| v < 25);
    let p_qty_ge: &dyn Fn(&Row) -> bool = &|r: &Row| r.qty.is_some_and(|v| v >= 500);
    let p_sym: &dyn Fn(&Row) -> bool = &|r: &Row| r.sym == "BBB";
    let p_s_lt: &dyn Fn(&Row) -> bool = &|r: &Row| r.s.is_some_and(|v| v < 0);
    let p_r_ge: &dyn Fn(&Row) -> bool = &|r: &Row| r.r.is_some_and(|v| v >= 5.0);
    let p_amt_gt: &dyn Fn(&Row) -> bool = &|r: &Row| r.amt_cents.is_some_and(|v| v > 500);
    let p_flag: &dyn Fn(&Row) -> bool = &|r: &Row| r.flag;
    let p_conj: &dyn Fn(&Row) -> bool =
        &|r: &Row| r.px.is_some_and(|v| v >= 10) && r.qty.is_some_and(|v| v < 900);
    for (label, sql, pred) in [
        ("no-where full scan", agg_sql.to_string(), p_true),
        (
            "fused f64 lt",
            format!("{agg_sql} WHERE px < 25.0"),
            p_px_lt,
        ),
        (
            "fused i64 gte",
            format!("{agg_sql} WHERE qty >= 500"),
            p_qty_ge,
        ),
        (
            "fused sym eq",
            format!("{agg_sql} WHERE sym = 'BBB'"),
            p_sym,
        ),
        ("tri smallint lt", format!("{agg_sql} WHERE s < 0"), p_s_lt),
        ("real gte", format!("{agg_sql} WHERE r >= 5.0"), p_r_ge),
        (
            "numeric gt",
            format!("{agg_sql} WHERE amt > 5.00"),
            p_amt_gt,
        ),
        (
            "fused bool eq",
            format!("{agg_sql} WHERE flag = true"),
            p_flag,
        ),
        (
            "tri conjunct",
            format!("{agg_sql} WHERE px >= 10.0 AND qty < 900"),
            p_conj,
        ),
    ] {
        assert_eq!(
            tomb_text(&eng, &sql),
            vec![agg_expected(pred)],
            "{label}: {sql}"
        );
    }
    // NULL-aware counts over the tombstoned set.
    let null_px = live.iter().filter(|r| r.px.is_none()).count();
    assert_eq!(
        tomb_text(&eng, "SELECT count(*) FROM t WHERE px IS NULL"),
        vec![vec![tomb_some(&null_px.to_string())]],
        "px IS NULL count"
    );
    let null_qty_filtered = live
        .iter()
        .filter(|r| r.qty.is_none() && r.px.is_some_and(|v| v >= 100))
        .count();
    assert_eq!(
        tomb_text(
            &eng,
            "SELECT count(*) FROM t WHERE qty IS NULL AND px >= 100.0"
        ),
        vec![vec![tomb_some(&null_qty_filtered.to_string())]],
        "qty IS NULL + fused conjunct count"
    );

    // Grouped aggregates.
    let mut grouped: std::collections::BTreeMap<String, (usize, i64, i64)> =
        std::collections::BTreeMap::new();
    for r in &live {
        let e = grouped.entry(r.sym.clone()).or_default();
        e.0 += 1;
        e.1 += r.px.unwrap_or(0);
        e.2 += r.qty.unwrap_or(0);
    }
    let grouped_expected: Vec<Vec<Option<String>>> = grouped
        .iter()
        .map(|(sym, (c, spx, sq))| {
            vec![
                tomb_some(sym),
                tomb_some(&c.to_string()),
                tomb_some(&spx.to_string()),
                tomb_some(&sq.to_string()),
            ]
        })
        .collect();
    assert_eq!(
        tomb_text(
            &eng,
            "SELECT sym, count(*), sum(px), sum(qty) FROM t GROUP BY sym ORDER BY sym"
        ),
        grouped_expected,
        "grouped"
    );

    // SAMPLE BY 1h bucket sums.
    let bucket_of = |ts: &str| format!("{}:00:00", &ts[..13]);
    let mut sampled: std::collections::BTreeMap<(String, String), (usize, i64)> =
        std::collections::BTreeMap::new();
    for r in &live {
        let e = sampled
            .entry((bucket_of(&r.ts), r.sym.clone()))
            .or_default();
        e.0 += 1;
        e.1 += r.px.unwrap_or(0);
    }
    let sampled_expected: Vec<Vec<Option<String>>> = sampled
        .iter()
        .map(|((b, sym), (c, spx))| {
            vec![
                tomb_some(b),
                tomb_some(sym),
                tomb_some(&c.to_string()),
                tomb_some(&spx.to_string()),
            ]
        })
        .collect();
    assert_eq!(
        tomb_text(
            &eng,
            "SELECT ts, sym, COUNT(*), SUM(px) FROM t SAMPLE BY 1h ORDER BY ts, sym"
        ),
        sampled_expected,
        "sample by"
    );

    // LATEST ON: newest live row per symbol (ts text sorts).
    let mut latest: std::collections::BTreeMap<String, &Row> = std::collections::BTreeMap::new();
    for r in &live {
        let upd = latest
            .get(&r.sym)
            .is_none_or(|cur| r.ts.as_str() > cur.ts.as_str());
        if upd {
            latest.insert(r.sym.clone(), r);
        }
    }
    let latest_expected: Vec<Vec<Option<String>>> = latest
        .iter()
        .map(|(sym, r)| vec![tomb_some(sym), r.raw[2].clone(), r.raw[3].clone()])
        .collect();
    assert_eq!(
        tomb_text(
            &eng,
            "SELECT sym, px, qty FROM t LATEST ON ts PARTITION BY sym ORDER BY sym"
        ),
        latest_expected,
        "latest on"
    );

    // Window lag walks live rows only.
    let mut win_rows: Vec<&Row> = live.iter().collect();
    win_rows.sort_by(|a, b| a.sym.cmp(&b.sym).then_with(|| a.ts.cmp(&b.ts)));
    let mut window_expected: Vec<Vec<Option<String>>> = Vec::new();
    let mut prev: Option<(String, Option<String>)> = None;
    for r in &win_rows {
        let lag = match &prev {
            Some((psym, ppx)) if *psym == r.sym => ppx.clone(),
            _ => None,
        };
        window_expected.push(vec![tomb_some(&r.sym), r.raw[2].clone(), lag]);
        prev = Some((r.sym.clone(), r.raw[2].clone()));
    }
    assert_eq!(
        tomb_text(
            &eng,
            "SELECT sym, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l \
                 FROM t ORDER BY sym, ts"
        ),
        window_expected,
        "window lag"
    );

    // ASOF: each live trade takes the newest live quote at or
    // before its ts (same symbol), NULL when none exists.
    let mut asof_expected: Vec<Vec<Option<String>>> = Vec::new();
    let mut trades_sorted: Vec<&Row> = live.iter().collect();
    trades_sorted.sort_by(|a, b| a.ts.cmp(&b.ts).then_with(|| a.sym.cmp(&b.sym)));
    for t in &trades_sorted {
        let best = live_quotes
            .iter()
            .filter(|q| q.1 == t.sym && q.0.as_str() <= t.ts.as_str())
            .max_by(|a, b| a.0.cmp(&b.0));
        asof_expected.push(vec![tomb_some(&t.sym), best.and_then(|q| q.2.clone())]);
    }
    assert_eq!(
        tomb_text(
            &eng,
            "SELECT t.sym, q.bid FROM t ASOF JOIN quotes q ON (t.sym = q.sym) \
                 ORDER BY t.ts, t.sym"
        ),
        asof_expected,
        "asof"
    );

    // COPY TO shape: the streaming CopyOutScanner (tiny chunks
    // force range boundaries) over a symbol-filtered scan must
    // emit exactly the live matching rows in storage order.
    {
        let (plan, dict, now_ns) =
            stream_select_plan(&eng, "SELECT ts, sym, px, qty FROM t WHERE sym = 'BBB'");
        let mut scanner =
            CopyOutScanner::new(eng.clone(), plan, dict, now_ns, None, 7).expect("copy scanner");
        let mut streamed: Vec<Vec<Option<String>>> = Vec::new();
        while let Some(rs) = scanner.next_chunk().expect("copy chunk") {
            streamed.extend(rs.to_text_rows());
        }
        let copy_expected: Vec<Vec<Option<String>>> = live
            .iter()
            .filter(|r| r.sym == "BBB")
            .map(|r| r.raw[..4].to_vec())
            .collect();
        assert_eq!(streamed, copy_expected, "copy-to streaming scan");
    }

    // Sealed clustered table: parted selections must stay
    // correct (and narrow) under tombstones.
    let sealed_bbb: Vec<&Row> = sealed_live.iter().filter(|r| r.sym == "BBB").collect();
    assert_eq!(
        tomb_text(&eng, "SELECT count(*), sum(px) FROM c WHERE sym = 'BBB'"),
        vec![vec![
            tomb_some(&sealed_bbb.len().to_string()),
            tomb_some(
                &sealed_bbb
                    .iter()
                    .filter_map(|r| r.px)
                    .sum::<i64>()
                    .to_string()
            ),
        ]],
        "sealed sym-filtered aggregate"
    );
    let mut aaa_px: Vec<Option<String>> = sealed_live
        .iter()
        .filter(|r| r.sym == "AAA")
        .map(|r| r.raw[2].clone())
        .collect();
    aaa_px.sort_by_key(|c| opt_i64(c).unwrap_or(0));
    let aaa_expected: Vec<Vec<Option<String>>> = aaa_px.into_iter().map(|c| vec![c]).collect();
    assert_eq!(
        tomb_text(&eng, "SELECT px FROM c WHERE sym = 'AAA' ORDER BY px"),
        aaa_expected,
        "sealed sym-filtered rows"
    );
    assert_eq!(
        tomb_text(&eng, "SELECT ts, sym, px, qty FROM c"),
        sealed_live
            .iter()
            .map(|r| r.raw.clone())
            .collect::<Vec<_>>(),
        "sealed plain scan"
    );
}

#[test]
fn delete_scan_parallel_chunks_matches_expected_counts() {
    // The parallel DELETE scan (section 19) spans more than one
    // CHUNK_ROWS chunk: newly counts must exclude rows already
    // tombstoned by a successor merge, and the multi-chunk
    // bitmap must land on exactly the modelled live set.
    const N: usize = 300_000;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
    }
    {
        let db = crate::Database::open(&root).expect("bulk db");
        let ids: Vec<u32> = (0..100)
            .map(|s| db.intern_symbol(&format!("S{s:04}")).expect("intern"))
            .collect();
        let date = crate::Date::parse("2026.12.11").expect("date");
        let mut handle = db.table("t").expect("table");
        let mut done = 0usize;
        while done < N {
            let take = 50_000usize.min(N - done);
            let ts: Vec<i64> = (0..take)
                .map(|j| 1_767_000_000_000_000_000i64 + (done + j) as i64 * 1_000_000)
                .collect();
            let sy: Vec<u32> = (0..take).map(|j| ids[(done + j) % 100]).collect();
            let px: Vec<f64> = (0..take).map(|j| ((done + j) % 1000) as f64).collect();
            handle
                .append(
                    date,
                    crate::Batch::new(vec![
                        crate::ColumnData::Timestamp(ts),
                        crate::ColumnData::Symbol(sy),
                        crate::ColumnData::Float(px),
                    ]),
                )
                .expect("append");
            done += take;
        }
        handle.flush().expect("flush");
    }
    let engine = crate::Engine::open(&root).expect("open delete");
    let expect_lt = |limit: usize| (0..N).filter(|i| i % 1000 < limit).count() as u64;
    assert_eq!(
        del_tag(&engine, "DELETE FROM t WHERE px < 250.0"),
        expect_lt(250),
        "first delete newly count"
    );
    assert_eq!(
        del_tag(&engine, "DELETE FROM t WHERE px < 500.0"),
        expect_lt(500) - expect_lt(250),
        "successor excludes already-tombstoned rows"
    );
    let live_count = (0..N).filter(|i| i % 1000 >= 500).count();
    let live_sum: i64 = (0..N)
        .filter(|i| i % 1000 >= 500)
        .map(|i| (i % 1000) as i64)
        .sum();
    assert_eq!(
        tomb_text(&engine, "SELECT count(*), sum(px) FROM t"),
        vec![vec![
            tomb_some(&live_count.to_string()),
            tomb_some(&live_sum.to_string())
        ]],
        "live set after two chunk-spanning deletes"
    );
    let expect_sym = (0..N).filter(|i| i % 1000 >= 500 && i % 100 == 7).count() as u64;
    assert_eq!(
        del_tag(&engine, "DELETE FROM t WHERE px >= 500.0 AND sym = 'S0007'"),
        expect_sym,
        "multi-conjunct delete newly count"
    );
    assert_eq!(
        tomb_text(&engine, "SELECT count(*) FROM t"),
        vec![vec![tomb_some(
            &(live_count - expect_sym as usize).to_string()
        )]],
        "live count after symbol delete"
    );
    drop(engine);
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_text(&engine, "SELECT count(*) FROM t"),
        vec![vec![tomb_some(
            &(live_count - expect_sym as usize).to_string()
        )]],
        "parallel-scan bitmap persists across restart"
    );
}

#[test]
fn whole_mode_tombstone_hides_entire_partition() {
    use crate::partition::{current_layout_desc, live_generation_name, DeletedPointer};
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 10.0), ('2026-12-11 10:00:01', 20.0), \
                 ('2026-12-11 10:00:02', 30.0), ('2026-12-11 10:00:03', 40.0), \
                 ('2026-12-11 10:00:04', 50.0)",
        );
    }
    let part_root = root.join("2026.12.11").join("t");
    let ptr = DeletedPointer::for_whole_partition(
        804,
        live_generation_name(&part_root),
        current_layout_desc(&part_root).expect("layout"),
        5,
    );
    ptr.write_atomic(&part_root).expect("write pointer");

    let engine = crate::Engine::open(&root).expect("reopen whole-mode");
    assert_eq!(
        tomb_text(&engine, "SELECT count(*) FROM t"),
        vec![vec![tomb_some("0")]]
    );
    assert!(tomb_text(&engine, "SELECT px FROM t").is_empty());
}

// -----------------------------------------------------------------
// Standalone DELETE executor (design §§5-6, task 5): every test
// deletes, runs the operation under test, restarts the engine,
// and proves deleted rows stay deleted while the rest survive.
// -----------------------------------------------------------------

/// Serializes the pause-hook tests so a pause armed by one can
/// never be consumed by another test's DELETE.
static DELETE_PAUSE_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn del_tag(engine: &crate::Engine, sql: &str) -> u64 {
    match engine.execute(sql) {
        Ok(crate::QueryResult::Command { tag, rows_affected }) => {
            assert_eq!(tag, "DELETE", "statement {sql:?}");
            rows_affected
        }
        other => panic!("expected DELETE command for {sql:?}, got {other:?}"),
    }
}

fn del_pointer(
    root: &std::path::Path,
    date: &str,
    table: &str,
) -> Option<crate::partition::DeletedPointer> {
    let part_root = root.join(date).join(table);
    crate::partition::DeletedPointer::read_from(&part_root).expect("read .deleted pointer")
}

fn del_part_files(root: &std::path::Path, date: &str, table: &str) -> Vec<String> {
    let dir = root.join(date).join(table);
    std::fs::read_dir(&dir)
        .expect("partition dir")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect()
}

fn del_wait_pause_reached() {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !super::delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE pause point never reached"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

// Second half of the extracted #[cfg(test)] block, moved verbatim
// by include! so every test keeps its exec::tests::* path.
include!("tests_part2.rs");
