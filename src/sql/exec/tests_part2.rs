#[test]
fn delete_basic_predicate_counts_and_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let scan: Vec<i64>;
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 10.0, 1), ('2026-12-11 10:00:01', 'A', 20.0, 2), \
                 ('2026-12-11 10:00:02', 'B', 30.0, 3), ('2026-12-11 10:00:03', 'B', 40.0, 4), \
                 ('2026-12-11 10:00:04', 'B', 50.0, 5), ('2026-12-11 10:00:05', 'B', 60.0, 6)",
        );
        assert_eq!(
            del_tag(&engine, "DELETE FROM t WHERE px >= 30.0 AND px < 50.0"),
            2,
            "tag counts only newly deleted rows"
        );
        scan = tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts");
        assert_eq!(scan, vec![10, 20, 50, 60]);
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT count(*) FROM t"),
            vec![4],
            "count(*) is live, not physical"
        );
        // Re-running deletes nothing new (idempotent retry, §2.2).
        assert_eq!(
            del_tag(&engine, "DELETE FROM t WHERE px >= 30.0 AND px < 50.0"),
            0
        );
    }
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
        scan,
        "deleted rows stay deleted across restart"
    );
}

#[test]
fn delete_fused_predicate_matches_tri_semantics_including_nulls() {
    // A single comparison takes the fused `FusedPred` path in both
    // the DELETE scan (`where_mask_pred`) and the SELECT aggregate
    // kernel (§19 scan budget). Verify the reused path keeps exactly
    // the rows `eval_tri == 1` would: NULL/NaN rows never match, a
    // symbol predicate matches, successor bitmaps subtract already
    // deleted rows, and a repeat DELETE is a no-op (§2.2).
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', NULL), \
                 ('2026-12-11 10:00:01', 'A', 10.0), \
                 ('2026-12-11 10:00:02', 'B', 20.0), \
                 ('2026-12-11 10:00:03', 'B', 30.0), \
                 ('2026-12-11 10:00:04', 'C', 40.0)",
        );
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE sym = 'C'"), 1);
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px >= 20.0"), 2);
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px >= 20.0"), 0);
        assert_eq!(tomb_scan_nums(&engine, "SELECT count(*) FROM t"), vec![2]);
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t WHERE px < 20.0"),
            vec![10]
        );
    }
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(tomb_scan_nums(&engine, "SELECT count(*) FROM t"), vec![2]);
}

#[test]
fn delete_chunk_pred_bytes_matches_row_model_all_variants() {
    // The DELETE scan packs a fused predicate's keep set into raw
    // bitmap bytes one row at a time. The typed-kernel integration
    // added the narrow/numeric `FusedPred` variants; pin every
    // variant (and NULL sentinels) against `FusedPred::test` at
    // word and partial-word boundaries. A missing arm used to drop
    // matching rows silently (and made the crate fail to compile).
    fn check(mask: &MaskPred<'_>, len: usize, what: &str) {
        let bytes = delete_chunk_pred_bytes(mask, len);
        assert_eq!(bytes.len(), len.div_ceil(8), "{what} len {len}");
        for i in 0..len {
            let got = (bytes[i / 8] >> (i % 8)) & 1 == 1;
            assert_eq!(got, mask.test(i), "{what} len {len} row {i}");
        }
        if !len.is_multiple_of(8) {
            assert_eq!(
                bytes.last().copied().unwrap_or(0) >> (len % 8),
                0,
                "{what} len {len} trailing bits must be zero"
            );
        }
    }
    const CAP: usize = 300;
    let f64s: Vec<f64> = (0..CAP)
        .map(|i| {
            if i % 11 == 0 {
                f64::NAN
            } else {
                (i % 50) as f64
            }
        })
        .collect();
    let i64s: Vec<i64> = (0..CAP)
        .map(|i| {
            if i % 13 == 0 {
                LONG_NULL
            } else {
                (i as i64 % 100) - 20
            }
        })
        .collect();
    let i16s: Vec<i16> = (0..CAP)
        .map(|i| {
            if i % 17 == 0 {
                SHORT_NULL
            } else {
                (i % 60) as i16 - 30
            }
        })
        .collect();
    let i32s: Vec<i32> = (0..CAP)
        .map(|i| {
            if i % 19 == 0 {
                INT_NULL
            } else {
                (i as i32 * 7 % 1000) - 500
            }
        })
        .collect();
    let num8: Vec<i64> = (0..CAP)
        .map(|i| {
            if i % 23 == 0 {
                NUMERIC8_NULL
            } else {
                (i as i64 * 13 % 3000) - 1000
            }
        })
        .collect();
    let bools: Vec<u8> = (0..CAP).map(|i| (i % 2) as u8).collect();
    let syms: Vec<u32> = (0..CAP)
        .map(|i| {
            if i % 29 == 0 {
                SYMBOL_NULL
            } else {
                (i % 3) as u32
            }
        })
        .collect();
    let preds: Vec<(&str, MaskPred<'_>)> = vec![
        (
            "f64 lt",
            MaskPred::Pred(FusedPred::CmpF64(&f64s, Some(20.0), BinaryOp::Lt)),
        ),
        (
            "f64 null const",
            MaskPred::Pred(FusedPred::CmpF64(&f64s, None, BinaryOp::Eq)),
        ),
        (
            "i64 gte",
            MaskPred::Pred(FusedPred::CmpI64(&i64s, Some(10), BinaryOp::GtEq)),
        ),
        (
            "i16 lt",
            MaskPred::Pred(FusedPred::CmpI16(&i16s, Some(-5), BinaryOp::Lt)),
        ),
        (
            "i16 null const",
            MaskPred::Pred(FusedPred::CmpI16(&i16s, None, BinaryOp::GtEq)),
        ),
        (
            "i32 gt",
            MaskPred::Pred(FusedPred::CmpI32(&i32s, Some(100), BinaryOp::Gt)),
        ),
        (
            "num8 lt",
            MaskPred::Pred(FusedPred::CmpNum8(&num8, Some(0), BinaryOp::Lt)),
        ),
        (
            "num8 null const",
            MaskPred::Pred(FusedPred::CmpNum8(&num8, None, BinaryOp::Eq)),
        ),
        (
            "bool eq",
            MaskPred::Pred(FusedPred::CmpBool(&bools, Some(true), BinaryOp::Eq)),
        ),
        (
            "sym eq",
            MaskPred::Pred(FusedPred::SymCmp(&syms, SymConst::Known(1), false)),
        ),
        (
            "sym not eq",
            MaskPred::Pred(FusedPred::SymCmp(&syms, SymConst::Known(1), true)),
        ),
    ];
    for len in [
        0usize, 1, 7, 8, 9, 63, 64, 65, 127, 128, 129, 130, 255, 256, 257, 299,
    ] {
        for (name, mask) in &preds {
            check(mask, len, name);
        }
    }
    // Compound predicates (OR / NOT / IS NULL) materialise a Tri
    // mask; the no-predicate case is `All`. Both must pack exactly
    // to their per-row model at the same boundaries.
    let tri: Vec<i8> = (0..CAP)
        .map(|i| {
            if i % 5 == 0 {
                1
            } else if i % 5 == 1 {
                -1
            } else {
                0
            }
        })
        .collect();
    for len in [0usize, 1, 8, 64, 65, 129, 257] {
        check(&MaskPred::Tri(tri[..len].to_vec()), len, "tri");
        check(&MaskPred::All, len, "all");
    }
}

#[test]
fn delete_scan_narrow_numeric_and_compound_predicates_match_model() {
    // End-to-end: DELETE predicates over narrow/numeric columns
    // take the newly-added fused pack arms; OR / NOT / IS NULL
    // take the Tri path. Compare each statement's newly-deleted
    // count and the surviving id set against a plain Rust model.
    // N crosses the 64/128/192/256-row word boundaries and ends
    // on a partial word (rows 256..260).
    #[derive(Clone)]
    struct Row {
        id: i64,
        s: Option<i32>,
        iv: Option<i32>,
        amt_cents: Option<i64>,
    }
    type Case<'a> = (&'a str, fn(&Row) -> bool);
    const N: usize = 260;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = crate::Engine::open(&root).expect("open");
    tomb_ok(
        &engine,
        "CREATE TABLE m (ts TIMESTAMP, id INTEGER, s SMALLINT, iv INTEGER, \
             amt NUMERIC(10,2))",
    );
    let mut values = String::new();
    for i in 0..N {
        let sec = i * 13;
        let s = if i % 17 == 0 {
            "NULL".to_string()
        } else {
            ((i % 60) as i64 - 30).to_string()
        };
        let iv = if i % 19 == 0 {
            "NULL".to_string()
        } else {
            (i as i64 * 7 % 1000 - 500).to_string()
        };
        let cents = (i as i64 * 13 % 3000) - 1000;
        let amt = format!(
            "{}{}.{:02}",
            if cents < 0 { "-" } else { "" },
            cents.abs() / 100,
            cents.abs() % 100
        );
        values.push_str(&format!(
            "('2026-12-11 {:02}:{:02}:{:02}', {}, {}, {}, {}),",
            sec / 3600,
            (sec / 60) % 60,
            sec % 60,
            i,
            s,
            iv,
            amt
        ));
    }
    values.pop();
    tomb_ok(&engine, &format!("INSERT INTO m VALUES {values}"));

    let mut live: Vec<Row> = (0..N)
        .map(|i| Row {
            id: i as i64,
            s: if i % 17 == 0 {
                None
            } else {
                Some((i % 60) as i32 - 30)
            },
            iv: if i % 19 == 0 {
                None
            } else {
                Some((i as i32 * 7 % 1000) - 500)
            },
            amt_cents: Some((i as i64 * 13 % 3000) - 1000),
        })
        .collect();

    let cases: Vec<Case<'_>> = vec![
        ("DELETE FROM m WHERE s < -5", |r| {
            r.s.is_some_and(|v| v < -5)
        }),
        ("DELETE FROM m WHERE iv >= 100", |r| {
            r.iv.is_some_and(|v| v >= 100)
        }),
        ("DELETE FROM m WHERE amt > 10.00", |r| {
            r.amt_cents.is_some_and(|v| v > 1000)
        }),
        ("DELETE FROM m WHERE s < 0 OR iv >= 200", |r| {
            r.s.is_some_and(|v| v < 0) || r.iv.is_some_and(|v| v >= 200)
        }),
        ("DELETE FROM m WHERE NOT (iv = 0)", |r| {
            r.iv.is_some_and(|v| v != 0)
        }),
        ("DELETE FROM m WHERE iv IS NULL", |r| r.iv.is_none()),
    ];
    for (sql, pred) in cases {
        let expected = live.iter().filter(|r| pred(r)).count() as u64;
        assert_eq!(del_tag(&engine, sql), expected, "DELETE count for {sql}");
        live.retain(|r| !pred(r));
        let ids: Vec<i64> = tomb_scan_nums(&engine, "SELECT id FROM m ORDER BY id");
        let expected_ids: Vec<i64> = live.iter().map(|r| r.id).collect();
        assert_eq!(ids, expected_ids, "survivors after {sql}");
    }
}

#[test]
fn delete_scan_uuid_predicate_matches_model() {
    // UUID has no fused predicate, so a DELETE on a UUID column
    // takes the materialised Tri path; it must still honour the
    // NULL sentinel and word boundaries against a simple model.
    const A: &str = "3f2504e0-4f89-11d3-9a0c-0305e82c3301";
    const B: &str = "00000000-0000-0000-0000-000000000002";
    const C: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";
    const N: usize = 130; // crosses the 64/128-row words + partial tail
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = crate::Engine::open(&root).expect("open");
    tomb_ok(&engine, "CREATE TABLE u (ts TIMESTAMP, id INTEGER, k UUID)");
    let mut values = String::new();
    for i in 0..N {
        let sec = i * 11;
        let k = match i % 4 {
            0 => format!("'{A}'"),
            1 => format!("'{B}'"),
            2 => "NULL".to_string(),
            _ => format!("'{C}'"),
        };
        values.push_str(&format!(
            "('2026-12-11 {:02}:{:02}:{:02}', {}, {k}),",
            sec / 3600,
            (sec / 60) % 60,
            sec % 60,
            i
        ));
    }
    values.pop();
    tomb_ok(&engine, &format!("INSERT INTO u VALUES {values}"));

    let expected = (0..N).filter(|&i| i % 4 == 0).count() as u64;
    assert_eq!(
        del_tag(&engine, &format!("DELETE FROM u WHERE k = '{A}'")),
        expected
    );
    let mut live: Vec<i64> = (0..N).filter(|&i| i % 4 != 0).map(|i| i as i64).collect();
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT id FROM u ORDER BY id"),
        live
    );

    let expected_null = live.iter().filter(|&&id| id as usize % 4 == 2).count() as u64;
    assert_eq!(
        del_tag(&engine, "DELETE FROM u WHERE k IS NULL"),
        expected_null
    );
    live.retain(|&id| id as usize % 4 != 2);
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT id FROM u ORDER BY id"),
        live
    );
}

#[test]
fn delete_whole_table_then_append_and_redelete() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0), \
                 ('2026-12-11 10:00:01', 2.0), ('2026-12-12 10:00:00', 3.0)",
        );
        assert_eq!(del_tag(&engine, "DELETE FROM t"), 3);
        assert!(tomb_text(&engine, "SELECT px FROM t").is_empty());
        for date in ["2026.12.11", "2026.12.12"] {
            let ptr = del_pointer(&root, date, "t").expect("whole-mode pointer");
            assert_eq!(ptr.bitmap_len, 0, "whole mode writes no bitmap ({date})");
            assert_eq!(ptr.deleted_count, ptr.snapshot_end);
        }
        // Rows appended after the statement sit above the
        // tombstone ceiling and are live (§5.5).
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 11:00:00', 999.0)",
        );
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![999]
        );
        assert_eq!(del_tag(&engine, "DELETE FROM t"), 1, "re-run catches it");
        assert!(tomb_text(&engine, "SELECT px FROM t").is_empty());
    }
    let engine = crate::Engine::open(&root).expect("reopen");
    assert!(tomb_text(&engine, "SELECT px FROM t").is_empty());
}

#[test]
fn delete_ts_range_whole_proof_and_disqualifiers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 08:00:00', 1.0), \
                 ('2026-12-11 09:00:00', 2.0), ('2026-12-11 10:00:00', 3.0), \
                 ('2026-12-12 08:00:00', 4.0), ('2026-12-12 09:00:00', 5.0)",
        );
        // Full-day ts coverage proves day 11 whole; day 12 pruned.
        assert_eq!(
            del_tag(
                &engine,
                "DELETE FROM t WHERE ts >= '2026-12-11 00:00:00' \
                     AND ts < '2026-12-12 00:00:00'"
            ),
            3
        );
        let day11 = del_pointer(&root, "2026.12.11", "t").expect("day11 pointer");
        assert_eq!(day11.bitmap_len, 0, "day 11 deleted in whole mode");
        assert!(
            del_pointer(&root, "2026.12.12", "t").is_none(),
            "day 12 untouched"
        );
        // A non-ts conjunct disqualifies the proof: scan path.
        assert_eq!(
            del_tag(
                &engine,
                "DELETE FROM t WHERE ts >= '2026-12-12 00:00:00' \
                     AND ts < '2026-12-13 00:00:00' AND px > 4.0"
            ),
            1
        );
        let day12 = del_pointer(&root, "2026.12.12", "t").expect("day12 pointer");
        assert!(day12.bitmap_len > 0, "disqualified proof scans (bitmap)");
        // A half-day range does not cover the partition: scans too.
        tomb_ok(&engine, "INSERT INTO t VALUES ('2026-12-12 13:00:00', 6.0)");
        assert_eq!(
            del_tag(
                &engine,
                "DELETE FROM t WHERE ts >= '2026-12-12 12:00:00' \
                     AND ts < '2026-12-13 00:00:00'"
            ),
            1
        );
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![4]
        );
    }
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![4]
    );
}

#[test]
fn delete_successive_or_merge_and_counts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        let mut values = String::new();
        for i in 0..10 {
            if i > 0 {
                values.push_str(", ");
            }
            values.push_str(&format!("('2026-12-11 10:00:{i:02}', {i}.0)"));
        }
        tomb_ok(&engine, &format!("INSERT INTO t VALUES {values}"));
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px < 5.0"), 5);
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 11:00:00', 1.0), \
                 ('2026-12-11 11:00:01', 2.0)",
        );
        // Only the two post-snapshot rows are newly deleted.
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px < 5.0"), 2);
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![5, 6, 7, 8, 9]
        );
        let ptr = del_pointer(&root, "2026.12.11", "t").expect("pointer");
        assert_eq!(ptr.snapshot_end, 12);
        assert_eq!(ptr.deleted_count, 7, "successor OR-merges both deletes");
    }
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![5, 6, 7, 8, 9]
    );
}

#[test]
fn delete_zero_writes_no_files() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.0), \
                 ('2026-12-11 10:00:01', 'A', 2.0), ('2026-12-11 10:00:02', 'A', 3.0)",
        );
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px > 1000.0"), 0);
        // Unknown symbol prunes everything (§5.2) — also DELETE 0.
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE sym = 'ZZZZ'"), 0);
        let files = del_part_files(&root, "2026.12.11", "t");
        assert!(
            !files
                .iter()
                .any(|f| f.starts_with(".del-") || f == ".deleted"),
            "DELETE 0 must write no files, found {files:?}"
        );
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![1, 2, 3]
        );
    }
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![1, 2, 3]
    );
}

#[test]
fn delete_inserted_during_scan_survives() {
    let _serial = crate::lock(&DELETE_PAUSE_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(
        &engine,
        "CREATE TABLE pause_survive_t (ts TIMESTAMP, px DOUBLE)",
    );
    tomb_ok(
        &engine,
        "INSERT INTO pause_survive_t VALUES ('2026-12-11 10:00:00', 10.0), \
             ('2026-12-11 10:00:01', 20.0), ('2026-12-11 10:00:02', 30.0)",
    );
    super::arm_delete_pause_for("pause_survive_t");
    let worker_engine = engine.clone();
    let worker = std::thread::spawn(move || {
        worker_engine.execute_with_cancel(
            "DELETE FROM pause_survive_t WHERE px >= 20.0",
            Arc::new(CancelToken::new()),
        )
    });
    del_wait_pause_reached();
    // INSERTs keep flowing while the scan is paused (§11/D4),
    // and the new row matches the predicate — it must survive
    // because it landed after the statement snapshot (§2.2).
    tomb_ok(
        &engine,
        "INSERT INTO pause_survive_t VALUES ('2026-12-11 10:00:03', 25.0)",
    );
    super::release_delete_pause();
    let res = worker.join().expect("delete worker");
    match res {
        Ok(crate::QueryResult::Command { tag, rows_affected }) => {
            assert_eq!(tag, "DELETE");
            assert_eq!(
                rows_affected, 2,
                "px 20 and 30 only; px 25 is post-snapshot"
            );
        }
        other => panic!("delete failed: {other:?}"),
    }
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM pause_survive_t ORDER BY ts"),
        vec![10, 25]
    );
    drop(engine);
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM pause_survive_t ORDER BY ts"),
        vec![10, 25]
    );
}

/// Regression: standalone DELETE rebuilt the PRIMARY KEY index in
/// the LogicalPlan caller after the delete lock had been released.
/// A keyed INSERT that slipped into that gap could append and index
/// its key before the rebuild scan's stale snapshot replaced the
/// index, losing the key and allowing a later duplicate INSERT.
/// The rebuild must run while the delete lock is still held.
#[test]
fn delete_pk_index_rebuilds_under_delete_lock() {
    let _serial = crate::lock(&DELETE_PAUSE_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let engines: [(&str, Arc<crate::Engine>); 2] = [
        ("mem", Arc::new(crate::Engine::in_memory())),
        (
            "disk",
            Arc::new(crate::Engine::open(dir.path()).expect("open disk engine")),
        ),
    ];
    for (label, engine) in engines {
        tomb_ok(
            &engine,
            "CREATE TABLE pk_rebuild_t (ts TIMESTAMP, sym SYMBOL, k LONG, v LONG, \
                 PRIMARY KEY (k)) CLUSTER BY (sym)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO pk_rebuild_t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1, 10), \
                 ('2026-12-11 10:00:01', 'B', 2, 20)",
        );
        super::arm_delete_pk_pause_for("pk_rebuild_t");
        let del_engine = engine.clone();
        let del =
            std::thread::spawn(move || del_engine.execute("DELETE FROM pk_rebuild_t WHERE k = 1"));
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !super::delete_pk_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "{label}: DELETE never reached the pre-rebuild pause"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let ins_engine = engine.clone();
        let ins = std::thread::spawn(move || {
            let r = ins_engine
                .execute("INSERT INTO pk_rebuild_t VALUES ('2026-12-11 10:00:02', 'C', 3, 30)");
            let _ = tx.send(());
            r
        });
        let blocked = rx.recv_timeout(Duration::from_millis(300)).is_err();
        super::release_delete_pk_pause();
        del.join().expect("delete thread").expect("DELETE succeeds");
        rx.recv_timeout(Duration::from_secs(15))
            .expect("INSERT hung behind DELETE");
        ins.join()
            .expect("insert thread")
            .expect("INSERT succeeds once DELETE releases");
        assert!(
            blocked,
            "{label}: keyed INSERT must wait while DELETE holds the delete lock \
                 across its PK-index rebuild"
        );
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT k FROM pk_rebuild_t ORDER BY k"),
            vec![2, 3]
        );

        // The concurrent insert's key must be in the rebuilt index:
        // a duplicate is rejected.
        let dup =
            engine.execute("INSERT INTO pk_rebuild_t VALUES ('2026-12-11 10:00:03', 'C', 3, 31)");
        assert!(
            dup.is_err(),
            "{label}: PRIMARY KEY index lost the concurrent insert key: {dup:?}"
        );
        // The deleted key must have been removed from the index:
        // re-inserting it succeeds and a second copy is rejected.
        tomb_ok(
            &engine,
            "INSERT INTO pk_rebuild_t VALUES ('2026-12-11 10:00:04', 'A', 1, 11)",
        );
        let dup1 =
            engine.execute("INSERT INTO pk_rebuild_t VALUES ('2026-12-11 10:00:05', 'A', 1, 12)");
        assert!(
            dup1.is_err(),
            "{label}: reinserted key must be present in the rebuilt index: {dup1:?}"
        );
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT k FROM pk_rebuild_t ORDER BY k"),
            vec![1, 2, 3]
        );
    }
}

#[test]
fn delete_cancel_mid_scan_deletes_zero() {
    let _serial = crate::lock(&DELETE_PAUSE_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(
        &engine,
        "CREATE TABLE pause_cancel_t (ts TIMESTAMP, px DOUBLE)",
    );
    tomb_ok(
        &engine,
        "INSERT INTO pause_cancel_t VALUES ('2026-12-11 10:00:00', 10.0), \
             ('2026-12-11 10:00:01', 20.0), ('2026-12-11 10:00:02', 30.0)",
    );
    super::arm_delete_pause_for("pause_cancel_t");
    let token = Arc::new(CancelToken::new());
    let worker_engine = engine.clone();
    let worker_token = token.clone();
    let worker = std::thread::spawn(move || {
        worker_engine.execute_with_cancel("DELETE FROM pause_cancel_t", worker_token)
    });
    del_wait_pause_reached();
    token.cancel();
    let res = worker.join().expect("delete worker");
    assert!(
        matches!(res, Err(Error::Cancelled(_))),
        "cancel mid-scan must error Cancelled, got {res:?}"
    );
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM pause_cancel_t ORDER BY ts"),
        vec![10, 20, 30],
        "cancel before the marker deletes zero rows (§2.5)"
    );
    let files = del_part_files(&root, "2026.12.11", "pause_cancel_t");
    assert!(
        !files
            .iter()
            .any(|f| f.starts_with(".del-") || f == ".deleted"),
        "cancelled DELETE leaves no files, found {files:?}"
    );
    drop(engine);
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM pause_cancel_t ORDER BY ts"),
        vec![10, 20, 30]
    );
}

#[test]
fn delete_closed_partition_allowed_append_still_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = crate::types::Date::new(2026, 12, 11).expect("date");
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0), \
                 ('2026-12-11 10:00:01', 2.0), ('2026-12-11 10:00:02', 3.0)",
        );
        engine.close_partition("t", date).expect("close");
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px = 2.0"), 1);
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![1, 3]
        );
        let err = engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:03', 4.0)")
            .expect_err("append to closed partition must fail");
        assert!(
            matches!(err, Error::PartitionClosed(_)),
            "expected PartitionClosed, got {err:?}"
        );
    }
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![1, 3]
    );
    let err = engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:03', 4.0)")
        .expect_err("closed stays closed after restart");
    assert!(matches!(err, Error::PartitionClosed(_)), "got {err:?}");
}

#[test]
fn delete_then_seal_vacuums_and_reseal_filters() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'B', 2.0), \
                 ('2026-12-11 10:00:02', 'A', 3.0), ('2026-12-11 10:00:03', 'B', 4.0)",
        );
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px >= 3.0"), 2);
        tomb_ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
            vec![1, 2],
            "seal filters tombstones (§9.1); no resurrection"
        );
        assert!(
            del_pointer(&root, "2026.12.11", "t").is_none(),
            "seal GCs the now-inert pointer"
        );
        // Delete on the sealed layout, then seal again: the
        // already-sealed fast path must not skip the filter.
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px = 1.0"), 1);
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
            vec![2]
        );
        tomb_ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
            vec![2]
        );
        assert!(del_pointer(&root, "2026.12.11", "t").is_none());
    }
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
        vec![2]
    );
}

#[test]
fn delete_auto_seal_defers_during_scan_then_filters() {
    // #453: the tail waits on the single bg-seal worker
    // (`wait_all` below); take the hook-serialization lock first
    // (no test takes DELETE_PAUSE_SERIAL then serial366_lock, so
    // this order cannot deadlock) so no foreign pause/hold park
    // can starve that wait past its timeout.
    let _hook_serial = crate::bg_seal::serial366_lock();
    let _serial = crate::lock(&DELETE_PAUSE_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(
        &engine,
        "CREATE TABLE pause_autoseal_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    tomb_ok(
        &engine,
        "INSERT INTO pause_autoseal_t VALUES \
             ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'A', 2.0), \
             ('2026-12-11 10:00:02', 'A', 3.0)",
    );
    super::arm_delete_pause_for("pause_autoseal_t");
    let worker_engine = engine.clone();
    let worker = std::thread::spawn(move || {
        worker_engine.execute_with_cancel(
            "DELETE FROM pause_autoseal_t WHERE px >= 2.0",
            Arc::new(CancelToken::new()),
        )
    });
    del_wait_pause_reached();
    // A newer-dated INSERT would normally auto-seal day 11;
    // the open DELETE defers it (§12) and the INSERT flows.
    tomb_ok(
        &engine,
        "INSERT INTO pause_autoseal_t VALUES ('2026-12-12 10:00:00', 'A', 9.0)",
    );
    let day_files = del_part_files(&root, "2026.12.11", "pause_autoseal_t");
    eprintln!("EXP453 delete_auto_seal defer check N=1");
    assert!(
        !day_files.iter().any(|f| f.contains("parted")),
        "auto-seal deferred while DELETE open, found {day_files:?}"
    );
    super::release_delete_pause();
    let res = worker.join().expect("delete worker");
    match res {
        Ok(crate::QueryResult::Command { rows_affected, .. }) => {
            assert_eq!(rows_affected, 2, "deferred DELETE still commits its rows")
        }
        other => panic!("delete failed: {other:?}"),
    }
    assert!(
        del_pointer(&root, "2026.12.11", "pause_autoseal_t").is_some(),
        "committed, unsealed"
    );
    // Next date roll auto-seals day 11 — now filtering tombstones.
    tomb_ok(
        &engine,
        "INSERT INTO pause_autoseal_t VALUES ('2026-12-13 10:00:00', 'A', 10.0)",
    );
    // Auto-seal builds in the background; join before asserting the
    // vacuum completed and the tombstone pointer was GC'd.
    crate::bg_seal::wait_all(&root, std::time::Duration::from_secs(10));
    assert!(
        del_pointer(&root, "2026.12.11", "pause_autoseal_t").is_none(),
        "auto-seal vacuumed day 11 and GC'd the pointer"
    );
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM pause_autoseal_t ORDER BY ts"),
        vec![1, 9, 10]
    );
    drop(engine);
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM pause_autoseal_t ORDER BY ts"),
        vec![1, 9, 10]
    );
}

#[test]
fn delete_then_clustered_close_filters() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = crate::types::Date::new(2026, 12, 11).expect("date");
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'B', 2.0), \
                 ('2026-12-11 10:00:02', 'A', 3.0), ('2026-12-11 10:00:03', 'B', 4.0)",
        );
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px >= 3.0"), 2);
        // Clustered close seals first (§13.3): vacuum-on-close
        // is the §9.1 survivor-filtering seal.
        engine.close_partition("t", date).expect("close");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
            vec![1, 2]
        );
        assert!(del_pointer(&root, "2026.12.11", "t").is_none());
        let err = engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:04', 'A', 5.0)")
            .expect_err("closed partition refuses appends");
        assert!(matches!(err, Error::PartitionClosed(_)), "got {err:?}");
    }
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
        vec![1, 2]
    );
}

#[test]
fn delete_then_alter_carries_tombstones() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = crate::Engine::open(&root).expect("open");
        tomb_ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'B', 2.0), \
                 ('2026-12-11 10:00:02', 'A', 3.0)",
        );
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px = 2.0"), 1);
        // DELETE §22.2: ALTER/REPAIR carry the committed tombstone
        // into the rewritten generation instead of refusing.
        for sql in [
            "ALTER TABLE t ADD COLUMN extra LONG DEFAULT 7",
            "ALTER TABLE t REPAIR PARTITIONS",
        ] {
            tomb_ok(&engine, sql);
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
                vec![1, 3],
                "{sql:?} resurrected a deleted row"
            );
        }
        // The new column is present for the surviving rows.
        match engine.execute("SELECT extra FROM t ORDER BY ts") {
            Ok(crate::QueryResult::Rows(rs)) => assert_eq!(rs.rows().len(), 2),
            other => panic!("altered column unreadable: {other:?}"),
        }
    }
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![1, 3],
        "restart resurrected a deleted row"
    );
}

#[test]
fn delete_replicated_and_mem_succeeds() {
    // Manual WAL (a server with a data directory) is supported:
    // the DELETE commits as one WAL record and survives replay.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
    tomb_ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0)");
    match engine.execute("DELETE FROM t").expect("replicated DELETE") {
        crate::QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 1);
        }
        other => panic!("unexpected DELETE result: {other:?}"),
    }
    assert!(tomb_scan_nums(&engine, "SELECT px FROM t").is_empty());
    drop(engine);
    let reopened = repl_test_engine(&root);
    assert!(tomb_scan_nums(&reopened, "SELECT px FROM t").is_empty());
    drop(reopened);

    // In-memory engine: DELETE now works (design task 11).
    let mem = crate::Engine::in_memory();
    tomb_ok(&mem, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
    tomb_ok(&mem, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0)");
    match mem.execute("DELETE FROM t").expect("mem DELETE") {
        crate::QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 1);
        }
        other => panic!("unexpected DELETE result: {other:?}"),
    }
    assert!(tomb_scan_nums(&mem, "SELECT px FROM t").is_empty());
}

#[test]
fn delete_concurrent_insert_stress_smoke() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
    let mut values = String::new();
    for i in 0..200 {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', {i}.0)",
            i / 60,
            i % 60
        ));
    }
    tomb_ok(&engine, &format!("INSERT INTO t VALUES {values}"));
    let inserter = {
        let engine = engine.clone();
        std::thread::spawn(move || {
            let mut ok = 0u64;
            for i in 0..200 {
                let px = 1000 + i;
                let sql = format!(
                    "INSERT INTO t VALUES ('2026-12-11 12:{:02}:{:02}', {px}.0)",
                    i / 60,
                    i % 60
                );
                if engine.execute(&sql).is_ok() {
                    ok += 1;
                }
            }
            ok
        })
    };
    let deleted = del_tag(&engine, "DELETE FROM t WHERE px >= 0.0 AND px < 200.0");
    let inserted = inserter.join().expect("inserter");
    assert_eq!(inserted, 200);
    assert_eq!(deleted, 200, "all pre-snapshot rows deleted exactly once");
    let live = tomb_scan_nums(&engine, "SELECT count(*) FROM t")[0] as u64;
    assert_eq!(
        deleted + live,
        400,
        "every inserted row is either deleted or live — never both/lost"
    );
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT count(*) FROM t WHERE px < 200.0"),
        vec![0]
    );
    drop(engine);
    let engine = crate::Engine::open(&root).expect("reopen");
    assert_eq!(tomb_scan_nums(&engine, "SELECT count(*) FROM t"), vec![200]);
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT count(*) FROM t WHERE px < 200.0"),
        vec![0],
        "restart: deleted rows stay deleted under concurrent inserts"
    );
}

#[test]
fn delete_snapshot_carries_tombstones_excludes_staging() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let dest = dir.path().join("snap");
    {
        let engine = repl_test_engine(&root);
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0), \
                 ('2026-12-11 10:00:01', 2.0), ('2026-12-11 10:00:02', 3.0), \
                 ('2026-12-11 10:00:03', 4.0)",
        );
        // Hand-built committed tombstone (replicated DELETE is
        // task 6-7; the snapshot mechanics are what is tested).
        tomb_write(&root, "2026.12.11", "t", 4242, 4, &[1]);
        // Unreferenced staging from some other in-flight DELETE:
        // must be excluded (§14.2 interim), never snapshotted.
        let part_root = root.join("2026.12.11").join("t");
        std::fs::write(part_root.join(".del-7777.bm"), [0xFFu8; 1]).expect("orphan bm");
        std::fs::write(part_root.join(".del-7777.bm.tmp"), [0xFFu8; 1]).expect("staging");
        let state = engine.replication().expect("repl state");
        let manifest = crate::repl::snapshot::create_snapshot(&engine, &state, &dest)
            .expect("create snapshot");
        let paths: Vec<&str> = manifest.entries.iter().map(|e| e.path.as_str()).collect();
        assert!(
            paths.contains(&"2026.12.11/t/.deleted"),
            "published pointer snapshotted: {paths:?}"
        );
        assert!(
            paths.contains(&"2026.12.11/t/.del-4242.bm"),
            "referenced bitmap snapshotted: {paths:?}"
        );
        assert!(
            !paths.contains(&"2026.12.11/t/.del-7777.bm"),
            "unreferenced candidate excluded: {paths:?}"
        );
        assert!(
            !paths.contains(&"2026.12.11/t/.del-7777.bm.tmp"),
            "staging excluded: {paths:?}"
        );
    }
    let engine = crate::Engine::open(&dest).expect("open snapshot tree");
    let scan = tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts");
    assert_eq!(scan, vec![1, 3, 4], "snapshot carries the deletion");
}

#[test]
fn delete_backup_restore_preserves_tombstones() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().join("data");
    {
        let engine = crate::Engine::open(&data).expect("open");
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        tomb_ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0), \
                 ('2026-12-11 10:00:01', 2.0), ('2026-12-11 10:00:02', 3.0), \
                 ('2026-12-11 10:00:03', 4.0)",
        );
        assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px = 2.0"), 1);
    }
    // Engine dropped (stopped tree); backup takes the writer
    // lock for offline access — retry briefly while the lock
    // release settles.
    let backup = dir.path().join("backup");
    let mut backed_up = false;
    for _ in 0..100 {
        if crate::ops::backup_data_dir(&data, &backup).is_ok() {
            backed_up = true;
            break;
        }
        let _ = std::fs::remove_dir_all(&backup);
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(backed_up, "backup_data_dir never succeeded on stopped tree");
    let restored = dir.path().join("restored");
    crate::ops::restore_backup(&backup, &restored).expect("restore backup");
    assert!(del_pointer(&restored, "2026.12.11", "t").is_some());
    let engine = crate::Engine::open(&restored).expect("open restored");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![1, 3, 4],
        "restored backup keeps the deletion (§14.1)"
    );
}

/// N6: unconstrained `numeric` columns accept wide finite values
/// and specials through DDL → INSERT → SELECT, aggregate over the
/// finite rows, and survive a reopen. A constrained p>38 column
/// keeps its value but rejects specials (SQLSTATE 22003).
#[test]
fn numeric_var_unconstrained_ddl_insert_select_aggregate() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = crate::Engine::open(dir.path()).expect("engine");
        engine
            .execute("CREATE TABLE nums (ts TIMESTAMP, n NUMERIC)")
            .expect("create unconstrained numeric");
        engine
            .execute(
                "INSERT INTO nums VALUES \
                     ('2026-12-11 10:00:00', 1.25), \
                     ('2026-12-11 10:00:01', NULL), \
                     ('2026-12-11 10:00:02', 2.75), \
                     ('2026-12-11 10:00:03', 'NaN'), \
                     ('2026-12-11 10:00:04', 'Infinity')",
            )
            .expect("insert var numeric values");
        let rows = tomb_text(&engine, "SELECT n FROM nums ORDER BY ts");
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0][0].as_deref(), Some("1.25"));
        assert_eq!(rows[1][0], None, "SQL NULL stays NULL");
        assert_eq!(rows[2][0].as_deref(), Some("2.75"));
        assert_eq!(rows[3][0].as_deref(), Some("NaN"));
        assert_eq!(rows[4][0].as_deref(), Some("Infinity"));
        let sum = tomb_text(&engine, "SELECT SUM(n) FROM nums WHERE n < 10");
        assert!(
            sum[0][0].as_deref().is_some_and(|s| s.starts_with("4")),
            "finite sum must be 4.00, got {sum:?}"
        );

        engine
            .execute("CREATE TABLE wide (ts TIMESTAMP, n NUMERIC(60,3))")
            .expect("create p>38 numeric");
        let wide_text = format!("{}.125", "9".repeat(50));
        engine
            .execute(&format!(
                "INSERT INTO wide VALUES ('2026-12-11 10:00:00', '{wide_text}')"
            ))
            .expect("insert wide value");
        let got = tomb_text(&engine, "SELECT n FROM wide");
        assert_eq!(got[0][0].as_deref(), Some(wide_text.as_str()));
        assert!(
            engine
                .execute("INSERT INTO wide VALUES ('2026-12-11 10:00:01', 'NaN')")
                .is_err(),
            "constrained numeric must reject specials"
        );
    }
    // Reopen: variable columns decode from the offset-pair files.
    let engine = crate::Engine::open(dir.path()).expect("reopen");
    let rows = tomb_text(&engine, "SELECT n FROM nums ORDER BY ts");
    assert_eq!(rows[3][0].as_deref(), Some("NaN"));
    assert_eq!(rows[4][0].as_deref(), Some("Infinity"));
}

/// Manual read-speed benchmark (review item 1). Seeds a sealed,
/// CLUSTER BY, 50M-row table over five days and times the original
/// materialised executor (`Engine::execute`) against the streaming
/// scanner on each review shape. "Before" is the materialised
/// column — the engine path is unchanged by the streaming patch —
/// and "after" is the scanner column.
///
/// Run (release, exclusive lock):
///   flock -x <bench-lock> cargo test --release --all-features \
///     --lib select_stream_read_speed_50m -- --ignored --nocapture
#[test]
#[ignore = "manual 50M-row read-speed benchmark"]
fn select_stream_read_speed_50m() {
    use std::time::Instant;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(crate::Engine::open(dir.path()).expect("open disk engine"));
    engine
            .execute("CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, pad TEXT) CLUSTER BY (sym)")
            .expect("create");
    // Five days x 10M rows, sealed so CLUSTER BY / parted indexes
    // are fully materialised on disk.
    for day in 11..=15u32 {
        for base in (0usize..10_000_000).step_by(100_000) {
            let vals = (base..base + 100_000)
                .map(|i| {
                    format!(
                        "('2026-12-{day:02} {:02}:{:02}:{:02}', 'S{}', {}.0, {}, 'pad')",
                        (i / 3600) % 24,
                        (i / 60) % 60,
                        i % 60,
                        i % 20,
                        i % 4,
                        i
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            engine
                .execute(&format!("INSERT INTO big VALUES {vals}"))
                .unwrap_or_else(|e| panic!("seed day {day} base {base}: {e}"));
        }
        eprintln!("seeded day {day}");
    }
    engine.execute("SEAL TABLE big").expect("seal");

    let shapes = [
            (
                "WHERE sym = 'S0'",
                "SELECT ts, sym, px, qty, pad FROM big WHERE sym = 'S0'",
            ),
            (
                "WHERE sym IN (...) + ts range",
                "SELECT ts, sym, px, qty, pad FROM big WHERE sym IN ('S0','S1','S2') AND ts >= '2026-12-13' AND ts < '2026-12-14'",
            ),
            (
                "filter matches almost nothing",
                "SELECT ts, sym, px, qty, pad FROM big WHERE qty = 999999999",
            ),
            (
                "filter matches almost everything",
                "SELECT ts, sym, px, qty, pad FROM big WHERE qty >= 0",
            ),
            ("plain SELECT *", "SELECT * FROM big"),
            ("SELECT * LIMIT 10", "SELECT * FROM big LIMIT 10"),
        ];
    eprintln!(
        "shape | materialized_ms | streamed_ms | stream/materialized | mat_rows | stream_rows"
    );
    for (name, sql) in shapes {
        let t0 = Instant::now();
        let mat_rows = match engine.execute(sql).expect("materialised query") {
            crate::QueryResult::Rows(rs) => rs.row_count(),
            _ => 0,
        };
        let mat_ms = t0.elapsed().as_secs_f64() * 1000.0;

        let (plan, dict, now) = stream_select_plan(&engine, sql);
        let mut scanner =
            SelectStreamScanner::new(engine.clone(), plan, dict, now, None, 4096).expect("scanner");
        let t0 = Instant::now();
        let mut stream_rows = 0usize;
        while let Some(rs) = scanner.next_chunk().expect("chunk") {
            stream_rows += rs.row_count();
        }
        let stream_ms = t0.elapsed().as_secs_f64() * 1000.0;
        eprintln!(
            "{name} | {mat_ms:.1} | {stream_ms:.1} | {:.2}x | {mat_rows} | {stream_rows}",
            stream_ms / mat_ms
        );
        assert_eq!(stream_rows, mat_rows, "{name}: streamed row count differs");
    }
}

// ── perf4 regression tests ───────────────────

/// Serializes the COPY-commit race tests: the fault-inject
/// pause state is process-global, so the deterministic test
/// and the concurrent stress test must not run (and commit)
/// at the same time in one test binary.
static COPY_COMMIT_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn copytx_test_engine() -> (crate::Engine, Arc<TableHandle>) {
    let engine = crate::Engine::in_memory();
    engine
        .execute("CREATE TABLE ct (ts TIMESTAMP, k LONG, v LONG)")
        .expect("create ct");
    engine
        .execute("CREATE UNIQUE INDEX uq_ct_k ON ct (k)")
        .expect("unique index");
    let handle = engine.lookup_table("ct").expect("ct handle");
    (engine, handle)
}

/// Landed COPY tx for `keys` on its own day partition
/// (`day_offset` days after 2024-01-01 UTC): two concurrently
/// OPEN txs cannot both place InPlace on the same partition
/// (the substrate's in-place token rejects the second land),
/// while the UNIQUE check under test is cross-partition.
fn copytx_test_make(
    engine: &crate::Engine,
    handle: &TableHandle,
    keys: &[i64],
    vbase: i64,
    day_offset: i64,
) -> CopyTxState {
    let mut tx = CopyTxState::new(engine, handle, None).expect("copy tx");
    let targets = [0usize, 1, 2];
    let mut builder = PartitionedColumns::new_with_sequences(
        handle.schema().to_vec(),
        &targets,
        handle.designated_ts_index(),
        None,
    );
    // 2024-01-01T00:00:00Z in ns; one row per second of `k`.
    let day_ns = (1_704_067_200 + day_offset * 86_400) * 1_000_000_000;
    for &k in keys {
        builder
            .push_row(&[
                RawScalar::Timestamp(day_ns + k * 1_000_000_000),
                RawScalar::Long(k),
                RawScalar::Long(vbase + k),
            ])
            .expect("push row");
    }
    tx.land(engine, handle, builder.take_partitions(), None)
        .expect("land");
    tx
}

fn copytx_test_count(engine: &crate::Engine) -> i64 {
    match engine.execute("SELECT count(*) FROM ct").expect("count") {
        QueryResult::Rows(rs) => match &rs.rows()[0][0] {
            Value::Long(n) => *n,
            other => panic!("count cell: {other:?}"),
        },
        other => panic!("count result: {other:?}"),
    }
}

/// HIGH-1 regression: two COPYs landing the same
/// UNIQUE keys must not both publish. The fault-inject barrier
/// pauses the first committer after its flush/fsync — exactly
/// the old check→publish window — while the competing COPY
/// publishes fully. On release, the paused committer must
/// re-verify under the commit guard, observe the duplicate,
/// and fail with a unique violation: exactly one copy's rows
/// are live. (Pre-fix code checked BEFORE the flush and never
/// re-checked, so this interleaving landed both copies.)
#[test]
fn copy_commit_race_paused_first_committer_loses_under_guard() {
    let _lock = COPY_COMMIT_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (engine, handle) = copytx_test_engine();
    let engine = Arc::new(engine);
    let keys: Vec<i64> = (0..500).collect();
    let tx_a = copytx_test_make(&engine, &handle, &keys, 0, 0);
    let mut tx_b = copytx_test_make(&engine, &handle, &keys, 100_000, 1);

    // Arm the pause for THIS transaction only: the pause state
    // is process-global, and an unrelated COPY commit running
    // concurrently in the same test binary could otherwise
    // consume the one-shot park (and release it) before the
    // intended committer arrives, turning this deterministic
    // interleaving into a race under suite load.
    fault_copy_commit_pause_arm_for_txid(tx_a.txid);
    let engine_a = Arc::clone(&engine);
    let handle_a = Arc::clone(&handle);
    let first = std::thread::spawn(move || {
        let mut tx_a = tx_a;
        let result = tx_a.commit(&engine_a, &handle_a, None);
        if result.is_err() {
            tx_a.abort(&engine_a, &handle_a);
        }
        result
    });
    if !fault_copy_commit_pause_wait_reached(Duration::from_secs(30)) {
        // Release before failing so a late-parking committer
        // can never linger parked into other tests.
        fault_copy_commit_pause_release();
        panic!("first committer never reached the pause checkpoint");
    }
    // Competing COPY publishes completely inside the window.
    // Release BEFORE asserting on its result so a failure here
    // can never leave the first committer parked at the barrier.
    let b_result = tx_b.commit(&engine, &handle, None);
    fault_copy_commit_pause_release();
    b_result.expect("competing copy publishes first");
    match first.join().expect("join first committer") {
        Err(Error::UniqueViolation(_)) => {}
        other => panic!("paused committer must lose with UniqueViolation, got {other:?}"),
    }
    assert_eq!(copytx_test_count(&engine), keys.len() as i64);
    // The winner's rows are the live ones (vbase 100_000).
    match engine
        .execute("SELECT v FROM ct WHERE k = 7")
        .expect("winner row")
    {
        QueryResult::Rows(rs) => assert_eq!(rs.rows()[0][0], Value::Long(100_007)),
        other => panic!("winner row: {other:?}"),
    }
}

/// HIGH-1 stress: many rounds of barrier-started concurrent
/// COPYs of the same key set into a fresh UNIQUE table. Exactly
/// one committer wins per round; the rest fail with
/// UniqueViolation and the table holds exactly one copy.
#[test]
fn concurrent_copy_commits_same_unique_keys_one_winner() {
    let _lock = COPY_COMMIT_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    const WORKERS: usize = 8;
    for round in 0..200 {
        let (engine, handle) = copytx_test_engine();
        let keys: Vec<i64> = (0..64).collect();
        let barrier = std::sync::Barrier::new(WORKERS);
        // Transactions are landed on the main thread first: a
        // panic inside a worker before `barrier.wait()` would
        // otherwise deadlock the round forever.
        let txs: Vec<CopyTxState> = (0..WORKERS)
            .map(|w| copytx_test_make(&engine, &handle, &keys, (w as i64) * 10_000, w as i64))
            .collect();
        let results: Vec<Result<()>> = std::thread::scope(|scope| {
            let mut joins = Vec::with_capacity(WORKERS);
            for tx in txs {
                let engine = &engine;
                let handle = &handle;
                let barrier = &barrier;
                joins.push(scope.spawn(move || {
                    let mut tx = tx;
                    barrier.wait();
                    let result = tx.commit(engine, handle, None);
                    if result.is_err() {
                        tx.abort(engine, handle);
                    }
                    result
                }));
            }
            joins
                .into_iter()
                .map(|j| j.join().expect("worker join"))
                .collect()
        });
        let winners = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(winners, 1, "round {round}: results {results:?}");
        for r in &results {
            if let Err(e) = r {
                assert!(
                    matches!(e, Error::UniqueViolation(_)),
                    "round {round}: loser error {e:?}"
                );
            }
        }
        assert_eq!(
            copytx_test_count(&engine),
            keys.len() as i64,
            "round {round}"
        );
    }
}

/// lockaudit-2 (candidate k6): concurrent multi-table TRUNCATEs
/// naming the same tables in opposite orders must not form an
/// AB-BA cycle in the session lock manager. `TRUNCATE (tb, ta)`
/// racing `TRUNCATE (ta, tb)` used to lock in statement order, so
/// the deadlock detector aborted a victim (40P01 — proven live on
/// a 3-node cluster, 30 runs). DDL lock acquisition must follow
/// the canonical order from `ddl_lock_tables` for both spellings:
/// the second session blocks on the first table, then completes.
#[test]
fn multi_table_truncate_ddl_locks_use_canonical_order() {
    use crate::sql::locks::{LockMode, LockWait};
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(crate::Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE ta (id LONG PRIMARY KEY, v DOUBLE)")
        .expect("create ta");
    engine
        .execute("CREATE TABLE tb (id LONG PRIMARY KEY, v DOUBLE)")
        .expect("create tb");
    let trunc = |tables: &[&str]| LogicalPlan::Truncate {
        tables: tables.iter().map(|t| t.to_string()).collect(),
        restart_identity: false,
        if_exists: false,
    };
    // Canonical order regardless of statement spelling. Before the
    // fix `ddl_lock_tables` returned statement order ([tb, ta]).
    assert_eq!(
        ddl_lock_tables(&engine, &trunc(&["ta", "tb"])),
        vec!["ta".to_string(), "tb".to_string()]
    );
    assert_eq!(
        ddl_lock_tables(&engine, &trunc(&["tb", "ta"])),
        vec!["ta".to_string(), "tb".to_string()]
    );
    // Behavioural: this session holds ta; session B (spawned
    // thread = distinct lock key) acquires in ddl order for the
    // reversed spelling. Post-fix B blocks on ta (its first lock)
    // and this session can still take tb; after release B
    // completes. Pre-fix B held tb and waited on ta, so this
    // session's tb request closed an AB-BA cycle and the detector
    // aborted a victim with DeadlockDetected.
    engine
        .acquire_current_lock("ta", LockMode::AccessExclusive, LockWait::Wait, None)
        .expect("hold ta");
    let b_engine = Arc::clone(&engine);
    let session_b = std::thread::spawn(move || {
        let order = ddl_lock_tables(&b_engine, &trunc(&["tb", "ta"]));
        let mut got: Vec<String> = Vec::new();
        for t in &order {
            match b_engine.acquire_current_lock(t, LockMode::AccessExclusive, LockWait::Wait, None)
            {
                Ok(_) => got.push(t.clone()),
                Err(e) => return Err(e),
            }
        }
        for t in &order {
            b_engine
                .lock_manager()
                .release(crate::sql::locks::current_lock_key(), t);
        }
        Ok(got)
    });
    // Let B reach its first lock acquisition (blocked on ta
    // post-fix; holding tb pre-fix).
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !session_b.is_finished(),
        "session B finished while ta was held (deadlock-aborted?)"
    );
    engine
        .acquire_current_lock("tb", LockMode::AccessExclusive, LockWait::Wait, None)
        .expect("hold tb while B waits");
    engine
        .lock_manager()
        .release(crate::sql::locks::current_lock_key(), "tb");
    engine
        .lock_manager()
        .release(crate::sql::locks::current_lock_key(), "ta");
    let got = session_b
        .join()
        .expect("session B thread")
        .expect("session B acquires without deadlock abort");
    assert_eq!(got, vec!["ta".to_string(), "tb".to_string()]);
}

/// HIGH-1 deadlock regression: concurrent COPY
/// commits vs multi-row INSERTs into a UNIQUE-indexed table must
/// all terminate (the pre-fix ABBA — COPY held pipeline
/// barrier/repl write lock wanting the table commit guard that
/// INSERT held while waiting for the submit/repl locks — wedged
/// with every writer futex-idle). Every worker result is awaited
/// with a timeout, so a deadlock fails the test instead of
/// hanging the suite; contents must hold exactly one copy of
/// the key set. 40 rounds.
#[test]
fn concurrent_copy_vs_insert_unique_no_deadlock() {
    let _lock = COPY_COMMIT_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    const ROUNDS: usize = 40;
    const N: i64 = 64;
    for round in 0..ROUNDS {
        let (engine, handle) = copytx_test_engine();
        let engine = Arc::new(engine);
        let keys: Vec<i64> = (0..N).collect();
        let txs: Vec<CopyTxState> = (0..2)
            .map(|w| copytx_test_make(&engine, &handle, &keys, w * 10_000, w))
            .collect();
        let (tx, rx) = std::sync::mpsc::channel::<&'static str>();
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let mut joins = Vec::new();
        for mut ctx in txs {
            let (engine, handle, barrier, tx) = (
                Arc::clone(&engine),
                Arc::clone(&handle),
                Arc::clone(&barrier),
                tx.clone(),
            );
            joins.push(std::thread::spawn(move || {
                barrier.wait();
                let r = ctx.commit(&engine, &handle, None);
                if r.is_err() {
                    ctx.abort(&engine, &handle);
                }
                tx.send(if r.is_ok() { "copy-ok" } else { "copy-err" })
                    .expect("send result");
            }));
        }
        for w in 0..2i64 {
            let keys = keys.clone();
            let (engine, barrier, tx) = (Arc::clone(&engine), Arc::clone(&barrier), tx.clone());
            joins.push(std::thread::spawn(move || {
                barrier.wait();
                let mut ok = true;
                for chunk in keys.chunks(16) {
                    let vals: Vec<String> = chunk
                        .iter()
                        .map(|&k| {
                            format!(
                                "('2024-01-{:02} 00:{:02}:{:02}', {}, {})",
                                10 + w,
                                (k / 60) % 60,
                                k % 60,
                                k,
                                100_000 + w * 10_000 + k
                            )
                        })
                        .collect();
                    if engine
                        .execute(&format!("INSERT INTO ct VALUES {}", vals.join(", ")))
                        .is_err()
                    {
                        ok = false;
                        break;
                    }
                }
                tx.send(if ok { "insert-ok" } else { "insert-err" })
                    .expect("send result");
            }));
        }
        drop(tx);
        for _ in 0..4 {
            rx.recv_timeout(Duration::from_secs(30))
                .unwrap_or_else(|e| {
                    panic!("round {round}: worker never finished ({e}) — deadlock");
                });
        }
        for j in joins {
            j.join().expect("worker join");
        }
        assert_eq!(
            copytx_test_count(&engine),
            N,
            "round {round}: exactly one copy of the key set must be live"
        );
        match engine.execute("SELECT k FROM ct").expect("keys") {
            QueryResult::Rows(rs) => {
                let mut seen: Vec<Value> = Vec::new();
                for row in rs.rows() {
                    assert!(!seen.contains(&row[0]), "round {round}: duplicate key");
                    seen.push(row[0].clone());
                }
            }
            other => panic!("round {round}: unexpected result {other:?}"),
        }
    }
}

/// HIGH-1 deadlock regression: a COPY abort must take the table delete -> commit
/// guards before the pipeline barrier + repl write lock
/// (`manual_abort_tx`), the same order COPY commits and unique
/// INSERTs use. Run barrier-started concurrent COPY commits,
/// a landed COPY abort, and multi-row INSERTs against a local
/// WAL leader (CopyTxMode::Manual). Every worker result is
/// awaited with a timeout so an old-order ABBA fails the test
/// instead of wedging the suite; the aborted COPY's disjoint
/// keys never become visible and the table holds exactly one
/// copy of the contested key set.
#[test]
fn concurrent_manual_copy_abort_vs_insert_no_deadlock() {
    let _lock = COPY_COMMIT_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    const ROUNDS: usize = 8;
    const N: i64 = 32;
    for round in 0..ROUNDS {
        let dir = tempfile::tempdir().expect("tempdir");
        let rcfg = crate::repl::ReplConfig {
            node_id: format!("leader-manual-copy-{round}"),
            initial_role: Some(crate::repl::state::Role::Leader),
            ack_mode: crate::repl::AckMode::Local,
            ..Default::default()
        };
        let state =
            crate::repl::state::ReplState::new(dir.path().to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(crate::repl::state::Role::Leader);
        let engine = Arc::new(
            crate::Engine::open_with_options(
                dir.path(),
                crate::EngineOptions {
                    replication: Some(state),
                    ..crate::EngineOptions::default()
                },
            )
            .expect("manual engine"),
        );
        engine
            .execute("CREATE TABLE ct (ts TIMESTAMP, k LONG, v LONG)")
            .expect("create ct");
        engine
            .execute("CREATE UNIQUE INDEX uq_ct_k ON ct (k)")
            .expect("unique index");
        let handle = engine.lookup_table("ct").expect("ct handle");
        assert!(
            matches!(copy_tx_mode(&engine), Ok(CopyTxMode::Manual)),
            "round {round}: test engine must use manual COPY mode"
        );
        let keys: Vec<i64> = (0..N).collect();
        let txs: Vec<CopyTxState> = (0..2)
            .map(|w| copytx_test_make(&engine, &handle, &keys, w * 10_000, w))
            .collect();
        let abort_keys: Vec<i64> = (1000..1000 + N).collect();
        let mut abort_tx = copytx_test_make(&engine, &handle, &abort_keys, 500_000, 3);
        let (tx, rx) = std::sync::mpsc::channel::<&'static str>();
        let barrier = Arc::new(std::sync::Barrier::new(5));
        let mut joins = Vec::new();
        for mut ctx in txs {
            let (engine, handle, barrier, tx) = (
                Arc::clone(&engine),
                Arc::clone(&handle),
                Arc::clone(&barrier),
                tx.clone(),
            );
            joins.push(std::thread::spawn(move || {
                barrier.wait();
                let r = ctx.commit(&engine, &handle, None);
                if r.is_err() {
                    ctx.abort(&engine, &handle);
                }
                tx.send(if r.is_ok() { "copy-ok" } else { "copy-err" })
                    .expect("send result");
            }));
        }
        {
            let (engine, handle, barrier, tx) = (
                Arc::clone(&engine),
                Arc::clone(&handle),
                Arc::clone(&barrier),
                tx.clone(),
            );
            joins.push(std::thread::spawn(move || {
                barrier.wait();
                abort_tx.abort(&engine, &handle);
                tx.send("abort-ok").expect("send result");
            }));
        }
        for w in 0..2i64 {
            let keys = keys.clone();
            let (engine, barrier, tx) = (Arc::clone(&engine), Arc::clone(&barrier), tx.clone());
            joins.push(std::thread::spawn(move || {
                barrier.wait();
                let mut ok = true;
                for chunk in keys.chunks(16) {
                    let vals: Vec<String> = chunk
                        .iter()
                        .map(|&k| {
                            format!(
                                "('2024-01-{:02} 00:{:02}:{:02}', {}, {})",
                                10 + w,
                                (k / 60) % 60,
                                k % 60,
                                k,
                                100_000 + w * 10_000 + k
                            )
                        })
                        .collect();
                    if engine
                        .execute(&format!("INSERT INTO ct VALUES {}", vals.join(", ")))
                        .is_err()
                    {
                        ok = false;
                        break;
                    }
                }
                tx.send(if ok { "insert-ok" } else { "insert-err" })
                    .expect("send result");
            }));
        }
        drop(tx);
        for _ in 0..5 {
            rx.recv_timeout(Duration::from_secs(45))
                .unwrap_or_else(|e| {
                    panic!("round {round}: worker never finished ({e}) - deadlock");
                });
        }
        for j in joins {
            j.join().expect("worker join");
        }
        assert_eq!(
            copytx_test_count(&engine),
            N,
            "round {round}: exactly one copy of the contested key set must be live"
        );
        // The aborted COPY's disjoint keys never became visible.
        match engine
            .execute("SELECT count(*) FROM ct WHERE k >= 1000")
            .expect("aborted keys count")
        {
            QueryResult::Rows(rs) => match &rs.rows()[0][0] {
                Value::Long(0) => {}
                other => panic!("round {round}: aborted COPY keys visible: {other:?}"),
            },
            other => panic!("round {round}: unexpected result {other:?}"),
        }
    }
}

/// MED-1 regression: the COPY's retained UNIQUE
/// key set is charged against the COPY's captured per-statement
/// memory limit at `land` time. A land that would retain more
/// than the limit fails with the 53200 `ResultTooLarge` shape
/// instead of accumulating unbounded owned keys; a small land
/// under the limit still succeeds.
#[test]
fn copy_land_unique_keys_charged_to_captured_limit() {
    let engine = crate::Engine::in_memory();
    engine
        .execute("CREATE TABLE ctt (k TEXT, v LONG)")
        .expect("create ctt");
    engine
        .execute("CREATE UNIQUE INDEX uq_ctt_k ON ctt (k)")
        .expect("unique index");
    let handle = engine.lookup_table("ctt").expect("ctt handle");
    let targets = [0usize, 1];

    // Under the limit: lands fine.
    let mut tx = CopyTxState::new(&engine, &handle, Some(1 << 20)).expect("copy tx");
    let mut builder = PartitionedColumns::new_with_sequences(
        handle.schema().to_vec(),
        &targets,
        handle.designated_ts_index(),
        None,
    );
    for i in 0..10i64 {
        let row = [
            RawScalar::OwnedText(format!("key-{i:04}")),
            RawScalar::Long(i),
        ];
        builder.push_row(&row).expect("push small");
    }
    tx.land(&engine, &handle, builder.take_partitions(), None)
        .expect("small land under limit");
    tx.abort(&engine, &handle);

    // Over the limit: retained keys (~200 B each + overhead)
    // blow a 1 KiB budget long before all 50 land.
    let keys: Vec<String> = (0..50)
        .map(|i| format!("{}-{i}", "x".repeat(200)))
        .collect();
    let mut tx = CopyTxState::new(&engine, &handle, Some(1024)).expect("copy tx");
    let mut builder = PartitionedColumns::new_with_sequences(
        handle.schema().to_vec(),
        &targets,
        handle.designated_ts_index(),
        None,
    );
    for (i, k) in keys.iter().enumerate() {
        builder
            .push_row(&[RawScalar::Text(k), RawScalar::Long(i as i64)])
            .expect("push large");
    }
    match tx.land(&engine, &handle, builder.take_partitions(), None) {
        Err(Error::ResultTooLarge(msg)) => {
            assert!(msg.contains("per-query limit"), "unexpected message: {msg}");
        }
        other => panic!("expected ResultTooLarge from land charge, got {other:?}"),
    }
    tx.abort(&engine, &handle);
}

/// #382 round 10: COPY's streaming fdatasyncs and commit-time
/// segment fsyncs are per-(partition x column) independent work;
/// they must run side by side, not pay one slow journal wait per
/// file serially. Serial cost at 100 ms per hooked sync: 18 chunk
/// fdatasyncs (1.8 s) for `land`, 18 segment syncs + 6 dir syncs
/// (2.4 s) for `fsync_segment_files`. The two phases are timed
/// separately (the merge byte-moves between them stay serial under
/// the tx registry lock — see the round-10 report).
#[test]
fn copy_multi_partition_syncs_side_by_side_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = crate::Engine::open(dir.path()).expect("open disk engine");
    engine
        .execute("CREATE TABLE ct (ts TIMESTAMP, k LONG, v LONG)")
        .expect("create");
    // Seed one row per day partition first: the timing below isolates
    // the fsync phases (chunk fdatasyncs, segment fsyncs, deferred
    // live syncs) from first-touch directory creation.
    let day_ns = 1_704_067_200_000_000_000i64;
    let seed: Vec<String> = (0..6i64)
        .map(|d| {
            format!(
                "('2024-01-{:02} 00:00:00', {}, {})",
                d + 1,
                100 + d,
                d
            )
        })
        .collect();
    engine
        .execute(&format!("INSERT INTO ct VALUES {}", seed.join(", ")))
        .expect("seed");
    let handle = engine.lookup_table("ct").expect("handle");
    let mut tx = CopyTxState::new(&engine, &handle, None).expect("copy tx");
    let targets = [0usize, 1, 2];
    let mut builder = PartitionedColumns::new_with_sequences(
        handle.schema().to_vec(),
        &targets,
        handle.designated_ts_index(),
        None,
    );
    for d in 0..6i64 {
        builder
            .push_row(&[
                RawScalar::Timestamp(day_ns + d * 86_400_000_000_000),
                RawScalar::Long(200 + d),
                RawScalar::Long(d),
            ])
            .expect("push row");
    }
    // #564: assert OVERLAP of the hooked-sync entry windows, not a
    // wall-clock bound. On a loaded shared host the real fsyncs
    // take seconds even when perfectly parallel (recorded 5.167 s
    // land failures on both trees), so an elapsed bound flakes;
    // serial syncs can never overlap, side-by-side syncs must.
    // Why-line: before = elapsed < 1200 ms per phase; after =
    // max concurrent sync-entry intervals >= 3 per phase, because
    // concurrency is the property the stall broke, not host speed.
    crate::set_slow_fsync_ms(300);
    crate::set_sync_interval_recording(true);
    let _ = crate::take_sync_intervals();
    let landed = tx.land(&engine, &handle, builder.take_partitions(), None);
    let land_intervals = crate::take_sync_intervals();
    landed.expect("copy land");
    let synced = tx.fsync_segment_files(&engine, &handle);
    let seg_intervals = crate::take_sync_intervals();
    synced.expect("segment fsyncs");
    let committed = tx.commit(&engine, &handle, None);
    crate::set_sync_interval_recording(false);
    crate::set_slow_fsync_ms(0);
    committed.expect("copy commit");
    let land_overlap = crate::max_concurrent_sync_intervals(&land_intervals);
    let seg_overlap = crate::max_concurrent_sync_intervals(&seg_intervals);
    eprintln!(
        "copy_multi_partition_syncs_side_by_side_382 N_land={} land_overlap={} \
         N_seg={} seg_overlap={} (serial syncs overlap=1)",
        land_intervals.len(),
        land_overlap,
        seg_intervals.len(),
        seg_overlap
    );
    assert!(
        land_overlap >= 3,
        "COPY land fdatasyncs over 6 partitions never ran side by side: \
         max concurrent sync entries {land_overlap} from {} intervals \
         (serial would be 1)",
        land_intervals.len()
    );
    assert!(
        seg_overlap >= 3,
        "COPY segment fsyncs over 6 partitions never ran side by side: \
         max concurrent sync entries {seg_overlap} from {} intervals \
         (serial would be 1)",
        seg_intervals.len()
    );
    assert_eq!(copytx_test_count(&engine), 12, "seed + copied rows landed");
    drop(engine);
    let engine = crate::Engine::open(dir.path()).expect("reopen");
    assert_eq!(copytx_test_count(&engine), 12, "rows survive restart");
}

/// #382 remainder (follow-up 5): a COPY creating MANY brand-new
/// partitions must not pay the per-partition publish syncs
/// (`.schema` write, staging/segment syncs, dir syncs and the
/// CURRENT flip) serially inside apply under the commit guards.
/// With 100 ms injected per hooked sync and 16 new partitions
/// the serial publish alone costs at least 4.8 s of commit time;
/// the bounded (fanned merges/publish phases) commit must land
/// in a small constant depth. Red on the pre-fix tree by the
/// elapsed assert (and by the copynew shim guard events).
#[test]
fn copy_new_partitions_publish_side_by_side_382() {
    // set_slow_fsync_ms is process-global: serialize with the other
    // slow-sync COPY timing test.
    let _serial = COPY_COMMIT_TEST_LOCK.lock().expect("copy serial lock");
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = crate::Engine::open(dir.path()).expect("open disk engine");
    engine
        .execute("CREATE TABLE ctnew (ts TIMESTAMP, k LONG, v LONG)")
        .expect("create");
    let handle = engine.lookup_table("ctnew").expect("handle");
    let mut tx = CopyTxState::new(&engine, &handle, None).expect("copy tx");
    let targets = [0usize, 1, 2];
    let mut builder = PartitionedColumns::new_with_sequences(
        handle.schema().to_vec(),
        &targets,
        handle.designated_ts_index(),
        None,
    );
    let day_ns = 1_704_067_200_000_000_000i64;
    for d in 0..16i64 {
        builder
            .push_row(&[
                RawScalar::Timestamp(day_ns + d * 86_400_000_000_000),
                RawScalar::Long(200 + d),
                RawScalar::Long(d),
            ])
            .expect("push row");
    }
    tx.land(&engine, &handle, builder.take_partitions(), None)
        .expect("copy land");
    tx.fsync_segment_files(&engine, &handle)
        .expect("segment fsyncs");
    // #564: overlap evidence instead of a wall-clock bound (see
    // copy_multi_partition_syncs_side_by_side_382). Why-line:
    // before = commit elapsed < 2500 ms; after = max concurrent
    // sync-entry intervals >= 3 during commit, because a loaded
    // host stretches even parallel publishes past any fixed bound.
    crate::set_slow_fsync_ms(300);
    crate::set_sync_interval_recording(true);
    let _ = crate::take_sync_intervals();
    let committed = tx.commit(&engine, &handle, None);
    let commit_intervals = crate::take_sync_intervals();
    crate::set_sync_interval_recording(false);
    crate::set_slow_fsync_ms(0);
    committed.expect("copy commit");
    let commit_overlap = crate::max_concurrent_sync_intervals(&commit_intervals);
    eprintln!(
        "copy_new_partitions_publish_side_by_side_382 N={} commit_overlap={} \
         (serial publishes overlap=1)",
        commit_intervals.len(),
        commit_overlap
    );
    assert!(
        commit_overlap >= 3,
        "COPY commit creating 16 new partitions never published side by \
         side: max concurrent sync entries {commit_overlap} from {} \
         intervals (serial would be 1)",
        commit_intervals.len()
    );
    let count_new = |engine: &crate::Engine| match engine.execute("SELECT count(*) FROM ctnew").expect("count") {
        QueryResult::Rows(rs) => match &rs.rows()[0][0] {
            Value::Long(n) => *n,
            other => panic!("count cell: {other:?}"),
        },
        other => panic!("count result: {other:?}"),
    };
    assert_eq!(count_new(&engine), 16, "copied rows landed");
    drop(engine);
    let engine = crate::Engine::open(dir.path()).expect("reopen");
    assert_eq!(count_new(&engine), 16, "rows survive restart");
}

fn assert_schema_changed(res: Result<()>, what: &str) {
    match res {
        Err(Error::SchemaChanged(_)) => {}
        other => panic!("{what}: expected SchemaChanged, got {other:?}"),
    }
}

#[test]
fn captured_records_validation_accepts_live_and_rejects_stale_or_bad() {
    use crate::partition::LayoutDesc;
    use crate::repl::record::{RecordKind, UpdateColumnPatch, UpdatePartitionCommit};
    use crate::types::ColumnData;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0)",
        )
        .expect("insert");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let handle = engine.lookup_table("cap").expect("cap handle");
    let date = crate::types::Date::new(2026, 1, 5).expect("date");
    let live = handle.current_layout_desc_for_date(date).expect("layout");
    let physical = handle.physical_row_count_for_date(date).expect("rows") as u64;
    let schema_version = handle.schema_version();
    let patch = UpdateColumnPatch {
        column: "px".to_string(),
        positions: vec![1],
        values: ColumnData::Float(vec![9.0]),
    };
    let commit = |layout: LayoutDesc, patches: Vec<UpdateColumnPatch>, snapshot_end: u64| {
        RecordKind::UpdateCommit {
            txid: 501,
            table: "cap".to_string(),
            schema_version,
            now_ns: 0,
            partitions: vec![UpdatePartitionCommit {
                date,
                layout,
                snapshot_end,
                patches,
            }],
        }
    };

    validate_captured_records(&engine, &[commit(live, vec![patch.clone()], physical)], &[])
        .expect("live UpdateCommit accepted");

    let mut stale = live;
    stale.epoch += 1;
    assert_schema_changed(
        validate_captured_records(
            &engine,
            &[commit(stale, vec![patch.clone()], physical)],
            &[],
        ),
        "stale layout",
    );
    assert_schema_changed(
        validate_captured_records(
            &engine,
            &[commit(
                live,
                vec![UpdateColumnPatch {
                    column: "px".to_string(),
                    positions: vec![physical as u32],
                    values: ColumnData::Float(vec![9.0]),
                }],
                physical,
            )],
            &[],
        ),
        "position outside snapshot_end",
    );
    assert_schema_changed(
        validate_captured_records(
            &engine,
            &[commit(
                live,
                vec![UpdateColumnPatch {
                    column: "px".to_string(),
                    positions: vec![1, 0],
                    values: ColumnData::Float(vec![9.0, 8.0]),
                }],
                physical,
            )],
            &[],
        ),
        "unsorted positions",
    );
    assert_schema_changed(
        validate_captured_records(
            &engine,
            &[commit(
                live,
                vec![UpdateColumnPatch {
                    column: "px".to_string(),
                    positions: vec![0],
                    values: ColumnData::Long(vec![5]),
                }],
                physical,
            )],
            &[],
        ),
        "wrong patch variant",
    );
    assert_schema_changed(
        validate_captured_records(
            &engine,
            &[commit(
                live,
                vec![UpdateColumnPatch {
                    column: "nope".to_string(),
                    positions: vec![0],
                    values: ColumnData::Float(vec![5.0]),
                }],
                physical,
            )],
            &[],
        ),
        "unknown patch column",
    );

    let ts = crate::sql::value::parse_timestamp_ns("2026-01-05 11:00:00").expect("ts");
    let append_cols = || {
        vec![
            ColumnData::Timestamp(vec![ts]),
            ColumnData::SymbolStr(vec![Some("CCC".to_string())]),
            ColumnData::Float(vec![3.0]),
        ]
    };
    let append = |start_row: u64, columns: Vec<ColumnData>| RecordKind::Append {
        table: "cap".to_string(),
        date,
        start_row,
        columns,
    };
    validate_captured_records(&engine, &[append(physical, append_cols())], &[])
        .expect("live Append accepted");
    assert_schema_changed(
        validate_captured_records(&engine, &[append(physical + 1, append_cols())], &[]),
        "Append stale start_row",
    );
    let mut bad_type = append_cols();
    bad_type[2] = ColumnData::Long(vec![3]);
    assert_schema_changed(
        validate_captured_records(&engine, &[append(physical, bad_type)], &[]),
        "Append wrong column type",
    );
    let mut raw_sym = append_cols();
    raw_sym[1] = ColumnData::Symbol(vec![0]);
    assert_schema_changed(
        validate_captured_records(&engine, &[append(physical, raw_sym)], &[]),
        "Append raw symbol indexes",
    );

    let seal = RecordKind::SealPartition {
        table: "cap".to_string(),
        date,
        target_rows: Some(physical),
        expected_epoch: Some(live.epoch + 1),
    };
    validate_captured_records(&engine, std::slice::from_ref(&seal), &[])
        .expect("live SealPartition expected epoch accepted");
    assert_schema_changed(
        validate_captured_records(
            &engine,
            &[seal.clone(), append(physical, append_cols())],
            &[],
        ),
        "SealPartition + Append same partition",
    );
    let bad_order = [seal.clone(), commit(live, vec![patch.clone()], physical)];
    let res = validate_captured_records(&engine, &bad_order, &[]);
    assert_schema_changed(res, "SealPartition before UpdateCommit same partition");
    let ok_order = [commit(live, vec![patch.clone()], physical), seal];
    validate_captured_records(&engine, &ok_order, &[]).expect("commit-before-seal ok");
    assert_schema_changed(
        validate_captured_records(
            &engine,
            &[RecordKind::SealPartition {
                table: "cap".to_string(),
                date,
                target_rows: Some(physical),
                expected_epoch: Some(live.epoch + 2),
            }],
            &[],
        ),
        "SealPartition stale expected epoch",
    );

    let part_root = root.join(date.to_string()).join("cap");
    std::fs::write(part_root.join(".closed"), b"1").expect("write closed marker");
    assert_schema_changed(
        validate_captured_records(&engine, &[append(physical, append_cols())], &[]),
        "Append to closed partition",
    );
}

#[test]
fn flush_capture_restores_undo_and_aborts_on_stale_layout() {
    use crate::partition::UpdatedState;
    use crate::repl::record::{RecordKind, UpdateColumnPatch, UpdatePartitionCommit};
    use crate::types::ColumnData;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0)",
        )
        .expect("insert");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let handle = engine.lookup_table("cap").expect("cap handle");
    let date = crate::types::Date::new(2026, 1, 5).expect("date");
    let live = handle.current_layout_desc_for_date(date).expect("layout");
    let physical = handle.physical_row_count_for_date(date).expect("rows") as u64;
    let schema_version = handle.schema_version();
    let mut stale = live;
    stale.epoch += 1;

    let state = engine.replication().expect("replication");
    let wal = state.wal().expect("wal");
    let seq_before = wal.last_seq();
    let prev = handle.updated_entry(date);
    let fake = Arc::new(UpdatedState {
        txid: 999,
        gen_name: "gen-000000".to_string(),
        layout: live,
        snapshot_end: physical as usize,
        file_len: 0,
        file_crc32c: 0,
        patches: Vec::new(),
    });

    crate::sql::keyed::capture_begin();
    crate::sql::keyed::capture_push(RecordKind::UpdateCommit {
        txid: 502,
        table: "cap".to_string(),
        schema_version,
        now_ns: 0,
        partitions: vec![UpdatePartitionCommit {
            date,
            layout: stale,
            snapshot_end: physical,
            patches: vec![UpdateColumnPatch {
                column: "px".to_string(),
                positions: vec![0],
                values: ColumnData::Float(vec![7.0]),
            }],
        }],
    });
    crate::sql::keyed::capture_note_undo(crate::sql::keyed::CaptureUndo::Updated {
        handle: Arc::clone(&handle),
        date,
        prev: prev.clone(),
    });
    handle.publish_updated_batch(&[(date, Arc::clone(&fake))]);
    assert_eq!(
        handle.updated_entry(date).flatten().map(|st| st.txid),
        Some(999),
        "captured successor overlay published locally"
    );

    let err = flush_record_capture(&engine, None).expect_err("stale layout must abort");
    assert!(
        matches!(err, Error::SchemaChanged(_)),
        "expected SchemaChanged, got {err:?}"
    );
    assert_eq!(
        handle.updated_entry(date),
        prev,
        "undo must restore the overlay map"
    );
    assert!(
        state.apply_poison().is_none(),
        "leader must not be poisoned"
    );
    assert_eq!(wal.last_seq(), seq_before, "aborted flush must log nothing");
    assert!(
        !crate::sql::keyed::capture_active(),
        "capture frame consumed"
    );
}

/// #366 mechanism (replicated leader): a DELETE whose commit-time
/// layout settle snapshot contains seal A must complete (or lose
/// the layout recheck with a retryable SchemaChanged) while seal
/// B — scheduled after the snapshot was gathered and held at
/// publish — is still parked. On the pre-fix code the commit wait
/// is `wait_all_settled`, which re-gathers B and stays blocked
/// behind the held B until the stream is released, so the recv
/// below times out. The test calls the commit wait directly on
/// a thread and parks it at its snapshot gather, so the window
/// is deterministic; a real replicated DELETE then runs after
/// the stream is released and its exact result is asserted.
/// N: one wait invocation examined, plus exact DELETE counts.
#[test]
fn replicated_delete_settle_snapshot_ignores_later_held_seal_366() {
    use std::sync::mpsc;
    let _serial = crate::bg_seal::serial366_lock();

    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    // Newer partitions first (descending), so no rollover
    // auto-seal fires while seeding: day12 (20 rows, seal B's
    // partition), day11 (20 rows, seal A's partition), then
    // day10 (100 rows, the DELETE target; id=1 is the victim).
    for (base, day) in [(300_000i64, "2026-12-12"), (200_000i64, "2026-12-11")] {
        let mut vals = String::new();
        for i in 0..20i64 {
            if !vals.is_empty() {
                vals.push(',');
            }
            vals.push_str(&format!(
                "({base_i},'{day}T10:00:00','MSFT',1.0)",
                base_i = base + i
            ));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("seed newer day");
    }
    {
        let mut vals = String::new();
        for i in 1..=100i64 {
            if !vals.is_empty() {
                vals.push(',');
            }
            vals.push_str(&format!("({i},'2026-12-10T10:00:00','AAPL',1.0)"));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("day10");
    }
    let handle = engine.lookup_table("t").expect("handle");
    // Seal A sits on the DELETE's own partition (day10): its
    // publish after the commit snapshot deterministically trips
    // the layout recheck (SchemaChanged), so the statement
    // completes at the recheck instead of reaching its own
    // inline marker-apply (whose snapshot would legitimately
    // include the held B).
    let d11 = crate::types::Date::new(2026, 12, 11).expect("d11");
    let d12 = crate::types::Date::new(2026, 12, 12).expect("d12");
    let part11 = root.join("2026.12.11").join("t");
    let part12 = root.join("2026.12.12").join("t");

    // Deterministic choreography (no scan-duration timing):
    // call `wait_layout_settled` itself — the exact replicated
    // commit wait #366 changes — on a thread. Seal C (day12) is
    // parked before build; the wait's seal snapshot gathers {C}
    // and parks in the gather checkpoint; seal D (day11) is then
    // scheduled and held at publish (queued behind C on the
    // single bg-seal worker). Releasing the gather and C must
    // let the wait return while D is still held: the snapshot
    // form never re-gathers. On the pre-fix code the same wait
    // is `wait_all_settled`, which re-gathers the held D and
    // stays blocked behind it until the stream is released.
    // Collect every flag first and release everything before
    // asserting, so a failure cannot wedge the next test.
    crate::bg_seal::set_gather_park_for_root(Some(&root));
    crate::bg_seal::set_pause_for_root(1, Some(&part12));
    crate::bg_seal::schedule_handle_auto(Arc::clone(&handle), d12).expect("schedule seal C");
    let a_parked = crate::bg_seal::wait_pause(1, Duration::from_secs(15));
    let (tx, rx) = mpsc::channel::<String>();
    let eng = Arc::clone(&engine);
    let t0 = std::time::Instant::now();
    let del = std::thread::spawn(move || {
        super::wait_layout_settled(&eng);
        let _ = tx.send("returned".to_string());
    });
    let gathered1 = crate::bg_seal::wait_gather_count(1, Duration::from_secs(20));
    // Snapshot = {C}: schedule D held at publish behind C.
    crate::bg_seal::set_hold_stream_for_root(true, Some(&part11));
    crate::bg_seal::schedule_handle_auto(Arc::clone(&handle), d11).expect("schedule seal D");
    // Release the gather and C: C publishes and settles, then D
    // builds and parks held at publish.
    crate::bg_seal::release_gather_park();
    crate::bg_seal::release_pause();
    for _ in 0..6 {
        crate::bg_seal::release_gather_park();
    }
    let b_parked = crate::bg_seal::wait_pause(3, Duration::from_secs(20));
    eprintln!(
        "REPL366_LEADER gathered1={gathered1} c_parked={a_parked} t={:.2}s",
        t0.elapsed().as_secs_f64()
    );
    let gathered2 = gathered1;

    // The DELETE must now finish — ok, or SchemaChanged from the
    // layout recheck after A's publish — while B is still held.
    let first = rx.recv_timeout(Duration::from_secs(6)).ok();
    let secs = t0.elapsed().as_secs_f64();
    // Release the stream before asserting so a failure cannot wedge.
    crate::bg_seal::set_hold_stream_for_root(false, Some(&part11));
    crate::bg_seal::release_pause();
    let joined = del.join();
    assert!(
        gathered1,
        "statement-start snapshot gather never reached (N=1)"
    );
    assert!(a_parked, "seal A never parked");
    assert!(
        gathered2,
        "commit settle snapshot gather never reached (N=1 DELETE)"
    );
    assert!(b_parked, "seal B never parked at publish");
    assert!(joined.is_ok(), "DELETE thread panicked");
    assert!(
        first.is_some(),
        "DELETE blocked behind held seal B scheduled after its \
             commit snapshot (#366 unbounded re-gather; N=1 DELETE, \
             {secs:.2}s elapsed)"
    );
    let first = first.expect("checked above");
    assert_eq!(first, "returned", "wait_layout_settled outcome");
    assert!(
        crate::bg_seal::wait_for_seal(&part12, d12, Duration::from_secs(20)),
        "seal C never settled after release"
    );
    // Retry through the recheck race, as a client would.
    let mut rows = 0u64;
    for _ in 0..30 {
        match engine.execute("DELETE FROM t WHERE id = 1") {
            Ok(QueryResult::Command { rows_affected, .. }) => {
                rows = rows_affected;
                break;
            }
            Ok(_) => panic!("unexpected DELETE result shape"),
            Err(_) => std::thread::sleep(Duration::from_millis(50)),
        }
    }
    let id1 = match engine
        .execute("SELECT COUNT(*) FROM t WHERE id = 1")
        .expect("count id1")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(crate::Value::Long(n)) => *n,
            other => panic!("count id1 shape: {other:?}"),
        },
        other => panic!("count id1 result: {other:?}"),
    };
    let total = match engine
        .execute("SELECT COUNT(*) FROM t")
        .expect("count total")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(crate::Value::Long(n)) => *n,
            other => panic!("count total shape: {other:?}"),
        },
        other => panic!("count total result: {other:?}"),
    };
    println!(
        "REPL366_LEADER first={first} retry_rows={rows} id1={id1} total={total} secs={secs:.2} N=1"
    );
    assert_eq!(id1, 0, "row id=1 deleted after retry");
    assert_eq!(
        total, 139,
        "exact row count after DELETE (100 + 20 + 20 - 1)"
    );
}

/// #382: a background seal whose layout fence keeps changing
/// (a tombstone landing between every build and its publish)
/// must SETTLE after a bounded number of rebuilds instead of
/// looping forever — its done signal is what
/// `wait_inflight_settled` (DELETE/UPDATE) and explicit `SEAL`
/// wait on, so an unbounded rebuild loop stalls every waiter
/// until the client statement timeout. Choreography: a helper
/// thread continuously lands a fresh tombstone pointer on
/// disk (the fence's deleted state, changed every few ms)
/// while the test waits on the job's done signal under a
/// 60 s watchdog. Every build+publish cycle therefore fails
/// its fence check almost surely (the refresh-to-publish
/// window spans a whole build). On the pre-fix code the
/// worker rebuilds without bound and the watchdog fires; the
/// fixed worker settles with an error after its attempt
/// budget. N = tombstone landings applied.
#[test]
fn seal_fence_rebuilds_are_bounded_382() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    for base in (1..=20000i64).step_by(2000) {
        let mut vals = String::new();
        for i in base..base + 2000 {
            if !vals.is_empty() {
                vals.push(',');
            }
            vals.push_str(&format!("({i},'2026-12-10T10:00:00','AAPL',1.0)"));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("seed");
    }
    let handle = engine.lookup_table("t").expect("handle");
    let date = crate::types::Date::new(2026, 12, 10).expect("date");
    let part = root.join("2026.12.10").join("t");

    // Helper: keep changing the on-disk deleted state. Started
    // BEFORE scheduling so landings are already flowing when
    // the job's fence is taken.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let landings = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (stop_h, land_h, part_h) = (Arc::clone(&stop), Arc::clone(&landings), part.clone());
    let helper = std::thread::spawn(move || {
        while !stop_h.load(std::sync::atomic::Ordering::Relaxed) {
            let k = land_h.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            let layout = match crate::partition::current_layout_desc(&part_h) {
                Ok(l) => l,
                Err(_) => continue,
            };
            let gen = crate::partition::live_generation_name(&part_h);
            let mut bm = crate::partition::DeletedBitmap::new(20000);
            for row in 0..(k as usize % 61 + 1) {
                bm.set(row);
            }
            let txid = 9_000_000 + k;
            let pointer = crate::partition::DeletedPointer::from_bitmap(txid, gen, layout, &bm);
            if crate::partition::write_deleted_bitmap(&part_h, txid, bm.as_bytes()).is_ok() {
                let _ = pointer.write_atomic(&part_h);
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    std::thread::sleep(Duration::from_millis(100));

    crate::bg_seal::schedule_handle(Arc::clone(&handle), date, true).expect("schedule seal");
    // Settled-with-error also counts as settled (the fix's
    // exhaustion path); only the watchdog timeout does not.
    let outcome = crate::bg_seal::wait_seal_result(&part, date, Duration::from_secs(60));
    let settled = match &outcome {
        Ok(()) => true,
        Err(e) => !e.to_string().contains("timed out"),
    };
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    helper.join().expect("helper thread");
    let n = landings.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!("SEAL382 settled={settled} outcome={outcome:?} landings={n} N={n}");
    assert!(
        settled,
        "seal job never settled under continuous fence churn \
             after {n} tombstone landings (#382 unbounded rebuild \
             loop stalls its waiters)"
    );
    assert!(n >= 5, "too few invalidations exercised: N={n}");
}

/// #382 round 8: a statement queued on the per-table COMMIT guard
/// must abandon the wait when its cancel token fires (explicit
/// cancel or `statement_timeout` deadline), instead of waiting
/// out a long holder — DELETE/UPDATE/COPY commits acquire the
/// guard through `commit_guard_cancellable`. Choreography is
/// channel-driven: a holder thread owns the plain commit guard
/// while waiter threads call the cancellable acquire; results
/// are collected with timeouts and the holder is released before
/// any assertion, so a failure cannot wedge the suite. The
/// holder also proves reentrancy: the owning thread re-acquiring
/// cancellably succeeds immediately (nested keyed / DELETE-USING
/// statements rely on it). On the pre-fix tree the waiters block
/// on the plain `lock()` until the holder is released (verified
/// on pristine main with the plain-lock variant of this test:
/// both waits time out at 5 s). N = 3 cases examined.
#[test]
fn commit_guard_cancellable_aborts_when_cancelled_382() {
    use std::sync::mpsc;
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    let handle = engine.lookup_table("t").expect("handle");

    // Holder: plain commit guard, channel-choreographed.
    let (acquired_tx, acquired_rx) = mpsc::channel::<()>();
    let (owner_check_tx, owner_check_rx) = mpsc::channel::<()>();
    let (owner_result_tx, owner_result_rx) = mpsc::channel::<String>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let holder_handle = Arc::clone(&handle);
    let holder = std::thread::spawn(move || {
        let _held = holder_handle.commit_guard();
        let _ = acquired_tx.send(());
        if owner_check_rx.recv().is_ok() {
            let token = crate::sql::cancel::CancelToken::new();
            let res = holder_handle.commit_guard_cancellable(Some(&token));
            let _ = owner_result_tx.send(match res {
                Ok(_nested) => "acquired".to_string(),
                Err(e) => format!("err:{e}"),
            });
        }
        let _ = release_rx.recv();
    });
    let acquired = acquired_rx.recv_timeout(Duration::from_secs(10)).is_ok();

    // Case 1: explicit cancel while queued.
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<String>();
    let token1 = Arc::new(crate::sql::cancel::CancelToken::new());
    let waiter_handle = Arc::clone(&handle);
    let waiter_token = Arc::clone(&token1);
    let waiter1 = std::thread::spawn(move || {
        let _ = started_tx.send(());
        let res = waiter_handle.commit_guard_cancellable(Some(waiter_token.as_ref()));
        let _ = done_tx.send(match res {
            Ok(_g) => "acquired".to_string(),
            Err(e) => format!("{e}"),
        });
    });
    let started1 = started_rx.recv_timeout(Duration::from_secs(10)).is_ok();
    std::thread::sleep(Duration::from_millis(200));
    token1.cancel();
    let case1 = done_rx.recv_timeout(Duration::from_secs(5)).ok();

    // Case 2: statement_timeout deadline while queued (no cancel call).
    let (done2_tx, done2_rx) = mpsc::channel::<String>();
    let waiter_handle2 = Arc::clone(&handle);
    let waiter2 = std::thread::spawn(move || {
        let token = crate::sql::cancel::CancelToken::with_timeout(Duration::from_millis(200));
        let res = waiter_handle2.commit_guard_cancellable(Some(&token));
        let _ = done2_tx.send(match res {
            Ok(_g) => "acquired".to_string(),
            Err(e) => format!("{e}"),
        });
    });
    let case2 = done2_rx.recv_timeout(Duration::from_secs(5)).ok();

    // Case 3: owning thread re-acquires immediately (reentrancy).
    let _ = owner_check_tx.send(());
    let case3 = owner_result_rx.recv_timeout(Duration::from_secs(5)).ok();

    // Release everything before asserting.
    let _ = release_tx.send(());
    let _ = waiter1.join();
    let _ = waiter2.join();
    let _ = holder.join();

    eprintln!(
        "CONVOY382 guard acquired={acquired} started1={started1} case1={case1:?} case2={case2:?} case3={case3:?} N=3"
    );
    assert!(acquired, "holder never acquired the commit guard");
    assert!(started1, "waiter 1 never started");
    assert!(
        case1.as_deref().is_some_and(|s| s.contains("user request")),
        "explicit cancel mid-wait did not abort the commit-guard wait: {case1:?}"
    );
    assert!(
        case2.as_deref().is_some_and(|s| s.contains("statement timeout")),
        "statement_timeout mid-wait did not abort the commit-guard wait: {case2:?}"
    );
    assert_eq!(
        case3.as_deref(),
        Some("acquired"),
        "owning thread must re-acquire the commit guard immediately"
    );
}

/// #382 round 15 follow-up: UPDATE ... FROM must not hold its
/// outer delete_guard across inner per-row commits (the tracked
/// hold otherwise spans every inner row's fsyncs and grows
/// linearly with matched rows — measured 4.3 s at 100 rows /
/// 47.8 s at 1,000 rows under a 5 ms fsync shim). Choreography:
/// the first inner UPDATE commit parks at the post-journal pause
/// hook (by then the inner guards are dropped, round 15 design);
/// while parked, the watchdog registry must show NO delete-guard
/// registration for the target table — the outer guard is dropped
/// around the inner call, exactly like the commit guard. On the
/// pre-fix loop the outer registration is present for the whole
/// park. N = 1 parked-inner case examined.
/// Post-journal/snapshot pause hooks are process-global one-shots:
/// tests arming them must serialize (parallel lib runs otherwise
/// steal each other's arm — observed as a gate failure where the
/// loop test's inner UPDATE never paused).
static PAUSE_382_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn pause_serial_382b() -> std::sync::MutexGuard<'static, ()> {
    PAUSE_382_SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

#[test]
fn update_from_outer_delete_guard_dropped_around_inner_382() {
    let _serial = pause_serial_382b();
    crate::rt_watchdog::spawn_watchdog();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    // Non-keyed on purpose (advice-382b): the inner UPDATE takes
    // the deferred path and drops its closure guards at the
    // marker; a keyed table would keep the early guard by design.
    tomb_ok(&engine, "CREATE TABLE tloop382 (id LONG, v LONG)");
    tomb_ok(&engine, "CREATE TABLE sloop382 (id LONG, nv LONG)");
    tomb_ok(&engine, "INSERT INTO tloop382 VALUES (1, 1), (2, 2), (3, 3)");
    tomb_ok(&engine, "INSERT INTO sloop382 VALUES (1, 10), (2, 20), (3, 30)");
    crate::arm_update_pause_after_journal_for("tloop382");
    let eng = Arc::clone(&engine);
    let worker = std::thread::spawn(move || {
        eng.execute("UPDATE tloop382 SET v = sloop382.nv FROM sloop382 \
                     WHERE sloop382.id = tloop382.id")
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !crate::update_pause_after_journal_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "inner UPDATE never reached the post-journal pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    std::thread::sleep(Duration::from_millis(1200));
    let dump = crate::rt_watchdog::dump_holders(Duration::ZERO);
    let n_delete_regs = dump
        .lines()
        .filter(|ln| ln.contains("kind=delete") && ln.contains("table=tloop382"))
        .count();
    // Release everything before asserting.
    crate::release_update_pause_after_journal();
    let res = worker.join().expect("worker panicked");
    eprintln!("LOOP382 parked delete_regs={n_delete_regs} dump={dump:?}");
    res.expect("UPDATE FROM must succeed after release");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT v FROM tloop382 ORDER BY id"),
        vec![10, 20, 30],
        "all rows applied after release"
    );
    assert_eq!(
        n_delete_regs, 0,
        "outer delete_guard must be dropped around the inner call \
         while the inner commit is parked post-journal; dump:\n{dump}"
    );
}

/// advice-382b race C: an explicit COMMIT issued while an
/// autocommit DELETE is parked post-marker must not be
/// overwritten by the winner's flip. Round-15 tree: the explicit
/// DELETE+COMMIT validate/apply against pre-flip pointers
/// (WriterUpdate released at the marker) and ack, then the
/// winner's DeletedPointer flip overwrites theirs — row B
/// resurrects. Post-fix: WriterUpdate is held by the winner for
/// the whole statement, so the explicit DELETE blocks at dispatch
/// and commits on the post-flip base; both rows end deleted.
#[test]
fn race_c_explicit_commit_not_overwritten_382b() {
    let _serial = pause_serial_382b();
    use std::sync::mpsc;
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(
        &engine,
        "CREATE TABLE traccc (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    tomb_ok(
        &engine,
        "INSERT INTO traccc VALUES ('2026-12-11 10:00:00', 'A', 1), \
         ('2026-12-11 10:01:00', 'B', 2)",
    );
    crate::arm_delete_pause_after_journal_for("traccc");
    let eng = Arc::clone(&engine);
    let winner = std::thread::spawn(move || eng.execute("DELETE FROM traccc WHERE sym = 'A'"));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !crate::delete_pause_after_journal_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "winner DELETE never reached the post-journal pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let (done_tx, done_rx) = mpsc::channel::<std::result::Result<u64, String>>();
    let eng2 = Arc::clone(&engine);
    let tx_thread = std::thread::spawn(move || {
        let sid = 777001u64;
        let r = (|| -> std::result::Result<u64, String> {
            eng2.explicit_tx_begin(sid);
            eng2.execute_in_session("DELETE FROM traccc WHERE sym = 'B'", sid)
                .map_err(|e| format!("DELETE B: {e}"))?;
            eng2.explicit_tx_commit(sid, None)
                .map_err(|e| format!("COMMIT: {e}"))
        })();
        let _ = done_tx.send(r);
    });
    let early = done_rx.recv_timeout(Duration::from_secs(3));
    let committed_early = matches!(early, Ok(Ok(_)));
    eprintln!("RACEC382B committed_while_parked={committed_early} early={early:?}");
    crate::release_delete_pause_after_journal();
    let winner_res = winner.join().expect("winner panicked");
    let tx_res = match early {
        Ok(r) => r,
        Err(_) => done_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("explicit tx hung"),
    };
    let _ = tx_thread.join();
    winner_res.expect("winner DELETE must succeed");
    tx_res.expect("explicit COMMIT must succeed");
    let remaining = tomb_scan_nums(&engine, "SELECT px FROM traccc");
    eprintln!("RACEC382B remaining={remaining:?}");
    assert!(
        remaining.is_empty(),
        "both serial orders delete A and B; got resurrection: {remaining:?}"
    );
}

/// advice-382b race D + §Tests-2: while a winner DELETE on table
/// `td1` is parked post-marker (holding the process-wide
/// seal_publish guard through its flips), a deferred DELETE on a
/// different table `td2` must hold NO delete/commit guard while
/// it waits (try-lock retry holding nothing). Round-15 tree: td2's
/// statement takes delete_guard early and commit_guard in its
/// closure, then blocks on seal_pub holding both — its tracked
/// hold grows with the winner's flip wave.
#[test]
fn deferred_delete_holds_no_guard_while_seal_pub_busy_382b() {
    let _serial = pause_serial_382b();
    crate::rt_watchdog::spawn_watchdog();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(
        &engine,
        "CREATE TABLE td1 (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    tomb_ok(
        &engine,
        "CREATE TABLE td2 (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    tomb_ok(
        &engine,
        "INSERT INTO td1 VALUES ('2026-12-11 10:00:00', 'A', 1), \
         ('2026-12-11 10:01:00', 'B', 2)",
    );
    tomb_ok(
        &engine,
        "INSERT INTO td2 VALUES ('2026-12-11 10:00:00', 'A', 1), \
         ('2026-12-11 10:01:00', 'B', 2)",
    );
    crate::arm_delete_pause_after_journal_for("td1");
    let eng = Arc::clone(&engine);
    let winner = std::thread::spawn(move || eng.execute("DELETE FROM td1 WHERE sym = 'A'"));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !crate::delete_pause_after_journal_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "winner DELETE never reached the post-journal pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let eng2 = Arc::clone(&engine);
    let (done_tx, done_rx) = std::sync::mpsc::channel::<bool>();
    let done2 = done_tx.clone();
    let loser = std::thread::spawn(move || {
        let _ = done2.send(true);
        eng2.execute("DELETE FROM td2 WHERE sym = 'B'")
    });
    // Loser signals it is about to execute. #671: do not sample
    // the registry once after a fixed sleep. The deferred path
    // try-locks the td2 guards on every retry attempt and drops
    // them when the seal_publish try-lock misses, so a single
    // sample can catch a guard that was registered <1 ms earlier
    // (`held_ms=0`) and is already being released — that sample
    // proves nothing about holding a guard *while waiting*. Poll
    // for a sustained window while the winner stays parked and
    // fail only on a guard held continuously across that window
    // (the round-15 bug this test guards against held its guard
    // for the whole park), never on a transient try-lock.
    let _ = done_rx.recv_timeout(Duration::from_secs(5));
    let sustained_after = Duration::from_millis(750);
    let window_start = std::time::Instant::now();
    let mut samples = 0usize;
    let mut max_held_ms = 0u128;
    let mut first_seen: std::collections::HashMap<u64, std::time::Instant> =
        std::collections::HashMap::new();
    let mut sustained: Option<String> = None;
    loop {
        let now = std::time::Instant::now();
        let dump = crate::rt_watchdog::dump_holders(Duration::ZERO);
        samples += 1;
        for ln in dump.lines().filter(|ln| ln.contains("table=td2")) {
            let id: Option<u64> = ln
                .strip_prefix("guard#")
                .and_then(|rest| rest.split_whitespace().next())
                .and_then(|id| id.parse().ok());
            if let Some(ms) = ln
                .split("held_ms=")
                .nth(1)
                .and_then(|v| v.trim().parse::<u128>().ok())
            {
                max_held_ms = max_held_ms.max(ms);
                if ms >= sustained_after.as_millis() && sustained.is_none() {
                    sustained = Some(format!("{ln} (age {ms}ms in one sample)"));
                }
            }
            if let Some(id) = id {
                let first = *first_seen.entry(id).or_insert(now);
                if now.duration_since(first) >= sustained_after && sustained.is_none() {
                    sustained = Some(format!(
                        "guard#{id} present from first sample across {:?}; last line: {ln}",
                        now.duration_since(first)
                    ));
                }
            }
        }
        // Prune registrations not seen recently so a reused id can
        // never look sustained (ids are unique, but keep the map
        // bounded by the live window).
        first_seen.retain(|_, first| now.duration_since(*first) < sustained_after);
        if sustained.is_some() {
            break;
        }
        if now.duration_since(window_start) >= Duration::from_secs(2) {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let loser_still_waiting = !loser.is_finished();
    eprintln!(
        "RACED671 samples={samples} max_td2_held_ms={max_held_ms} \
         loser_still_waiting={loser_still_waiting} sustained={sustained:?}"
    );
    crate::release_delete_pause_after_journal();
    let winner_res = winner.join().expect("winner panicked");
    let loser_res = loser.join().expect("loser panicked");
    winner_res.expect("winner DELETE must succeed");
    loser_res.expect("loser DELETE must succeed after release");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM td2"),
        vec![1],
        "td2 row B deleted, row A remains"
    );
    assert!(
        samples >= 100,
        "parked-window polling examined too few samples (N={samples})"
    );
    assert!(
        loser_still_waiting,
        "loser DELETE finished while the winner was still parked; the \
         parked window did not cover a waiting deferred DELETE"
    );
    assert!(
        sustained.is_none(),
        "deferred DELETE held a watchdog guard while seal_pub is busy \
         (try-lock retry must hold nothing while waiting); {sustained:?} \
         after {samples} samples, max_td2_held_ms={max_held_ms}"
    );
}

/// advice-382b §Tests-2: a deferred (non-keyed) DELETE parked
/// after its snapshot — before scan/stage/sync — holds NO
/// delete/commit guard, and another thread can take both guards
/// immediately. (Keyed statements keep the early guard by design;
/// see the unique-column test below.)
#[test]
fn deferred_delete_holds_no_guard_after_snapshot_382b() {
    let _serial = pause_serial_382b();
    use std::sync::mpsc;
    crate::rt_watchdog::spawn_watchdog();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(
        &engine,
        "CREATE TABLE tsnap382b (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    tomb_ok(
        &engine,
        "INSERT INTO tsnap382b VALUES ('2026-12-11 10:00:00', 'A', 1), \
         ('2026-12-11 10:01:00', 'B', 2)",
    );
    crate::arm_delete_pause_for("tsnap382b");
    let eng = Arc::clone(&engine);
    let worker = std::thread::spawn(move || eng.execute("DELETE FROM tsnap382b WHERE sym = 'A'"));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !crate::delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached the after-snapshot pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    std::thread::sleep(Duration::from_millis(300));
    let dump = crate::rt_watchdog::dump_holders(Duration::ZERO);
    let regs: Vec<&str> = dump
        .lines()
        .filter(|ln| ln.contains("table=tsnap382b"))
        .collect();
    // Another thread must be able to take both guards right away.
    let handle = engine.lookup_table("tsnap382b").expect("handle");
    let (ack_tx, ack_rx) = mpsc::channel::<()>();
    let h2 = Arc::clone(&handle);
    let taker = std::thread::spawn(move || {
        let _d = h2.delete_guard(None);
        let _c = h2.commit_guard();
        let _ = ack_tx.send(());
    });
    let took_both = ack_rx.recv_timeout(Duration::from_secs(2)).is_ok();
    eprintln!("SNAP382B regs={regs:?} took_both={took_both} dump={dump:?}");
    crate::release_delete_pause();
    let res = worker.join().expect("worker panicked");
    let _ = taker.join();
    res.expect("DELETE must succeed after release");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT px FROM tsnap382b"),
        vec![2],
        "row A deleted exactly"
    );
    assert!(
        regs.is_empty(),
        "deferred DELETE held a watchdog guard during scan/stage window: {regs:?}"
    );
    assert!(took_both, "another thread could not take both guards while DELETE parked");
}

/// advice-382b §Tests-5: an UPDATE assigning a unique-indexed
/// column keeps the early delete guard (its validation relies on
/// fencing keyed/unique appends). Parked post-journal, a
/// concurrent INSERT of the new unique value must block on the
/// guard, then fail 23505 after release — never two equal keys.
#[test]
fn unique_update_early_guard_fences_insert_382b() {
    let _serial = pause_serial_382b();
    use std::sync::mpsc;
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(&engine, "CREATE TABLE tund382b (id LONG, code LONG)");
    tomb_ok(
        &engine,
        "CREATE UNIQUE INDEX uq_tund382b_code ON tund382b (code)",
    );
    tomb_ok(&engine, "INSERT INTO tund382b VALUES (1, 100), (2, 200)");
    crate::arm_update_pause_after_journal_for("tund382b");
    let eng = Arc::clone(&engine);
    let winner = std::thread::spawn(move || {
        eng.execute("UPDATE tund382b SET code = 300 WHERE id = 1")
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !crate::update_pause_after_journal_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "UPDATE never reached the post-journal pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let (ins_tx, ins_rx) = mpsc::channel::<bool>();
    let eng2 = Arc::clone(&engine);
    let inserter = std::thread::spawn(move || {
        let r = eng2.execute("INSERT INTO tund382b VALUES (3, 300)");
        let _ = ins_tx.send(r.is_ok());
        r
    });
    let blocked = ins_rx.recv_timeout(Duration::from_millis(700)).is_err();
    eprintln!("UNIQ382B insert_blocked_while_parked={blocked}");
    crate::release_update_pause_after_journal();
    winner
        .join()
        .expect("winner panicked")
        .expect("winner UPDATE must succeed");
    let ins_res = inserter.join().expect("inserter panicked");
    let codes = tomb_scan_nums(&engine, "SELECT code FROM tund382b ORDER BY code");
    eprintln!("UNIQ382B insert_res={ins_res:?} codes={codes:?}");
    assert!(blocked, "INSERT must block on the early guard while winner parked");
    assert!(
        ins_res.is_err(),
        "INSERT of duplicate unique value must fail after release; codes={codes:?}"
    );
    assert_eq!(codes, vec![200, 300], "never two equal unique keys");
}

/// #382 remainder (a): a KEYED-table DELETE must not hold the
/// delete guard across scan/stage/sync — only the commit closure
/// (recheck → marker → flips → PK rebuild) takes it, which is
/// what race B actually fences. Parked at the after-snapshot
/// pause: no watchdog registration for the table, and another
/// thread takes both guards immediately. Red on the pre-fix
/// tree (early guard held since statement start).
#[test]
fn keyed_delete_holds_no_guard_after_snapshot_3823() {
    let _serial = pause_serial_382b();
    use std::sync::mpsc;
    crate::rt_watchdog::spawn_watchdog();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(&engine, "CREATE TABLE tkd3823 (id LONG PRIMARY KEY, v LONG)");
    tomb_ok(&engine, "INSERT INTO tkd3823 VALUES (1, 10), (2, 20)");
    crate::arm_delete_pause_for("tkd3823");
    let eng = Arc::clone(&engine);
    let worker = std::thread::spawn(move || eng.execute("DELETE FROM tkd3823 WHERE id = 1"));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !crate::delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "keyed DELETE never reached the after-snapshot pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    std::thread::sleep(Duration::from_millis(300));
    let dump = crate::rt_watchdog::dump_holders(Duration::ZERO);
    let regs: Vec<&str> = dump
        .lines()
        .filter(|ln| ln.contains("table=tkd3823"))
        .collect();
    let handle = engine.lookup_table("tkd3823").expect("handle");
    let (ack_tx, ack_rx) = mpsc::channel::<()>();
    let h2 = Arc::clone(&handle);
    let taker = std::thread::spawn(move || {
        let _d = h2.delete_guard(None);
        let _c = h2.commit_guard();
        let _ = ack_tx.send(());
    });
    let took_both = ack_rx.recv_timeout(Duration::from_secs(2)).is_ok();
    eprintln!("KEYDEL3823 regs={regs:?} took_both={took_both} dump={dump:?}");
    crate::release_delete_pause();
    let res = worker.join().expect("worker panicked");
    let _ = taker.join();
    res.expect("keyed DELETE must succeed after release");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT v FROM tkd3823 ORDER BY id"),
        vec![20],
        "id=1 deleted exactly"
    );
    assert!(
        regs.is_empty(),
        "keyed DELETE held a watchdog guard during scan/stage window: {regs:?}"
    );
    assert!(took_both, "another thread could not take both guards while DELETE parked");
}

/// #382 remainder (a), UPDATE twin: a keyed-table UPDATE assigning
/// a non-PK column takes the delete guard only in its commit
/// closure. Same parked-after-snapshot registry assertion.
#[test]
fn keyed_update_holds_no_guard_after_snapshot_3823() {
    let _serial = pause_serial_382b();
    use std::sync::mpsc;
    crate::rt_watchdog::spawn_watchdog();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(&engine, "CREATE TABLE tku3823 (id LONG PRIMARY KEY, v LONG)");
    tomb_ok(&engine, "INSERT INTO tku3823 VALUES (1, 10), (2, 20)");
    crate::arm_update_pause_for("tku3823");
    let eng = Arc::clone(&engine);
    let worker =
        std::thread::spawn(move || eng.execute("UPDATE tku3823 SET v = 99 WHERE id = 1"));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !crate::update_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "keyed UPDATE never reached the after-snapshot pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    std::thread::sleep(Duration::from_millis(300));
    let dump = crate::rt_watchdog::dump_holders(Duration::ZERO);
    let regs: Vec<&str> = dump
        .lines()
        .filter(|ln| ln.contains("table=tku3823"))
        .collect();
    let handle = engine.lookup_table("tku3823").expect("handle");
    let (ack_tx, ack_rx) = mpsc::channel::<()>();
    let h2 = Arc::clone(&handle);
    let taker = std::thread::spawn(move || {
        let _d = h2.delete_guard(None);
        let _c = h2.commit_guard();
        let _ = ack_tx.send(());
    });
    let took_both = ack_rx.recv_timeout(Duration::from_secs(2)).is_ok();
    eprintln!("KEYUPD3823 regs={regs:?} took_both={took_both} dump={dump:?}");
    crate::release_update_pause();
    let res = worker.join().expect("worker panicked");
    let _ = taker.join();
    res.expect("keyed UPDATE must succeed after release");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT v FROM tku3823 ORDER BY id"),
        vec![99, 20],
        "id=1 updated exactly"
    );
    assert!(
        regs.is_empty(),
        "keyed UPDATE held a watchdog guard during scan/stage window: {regs:?}"
    );
    assert!(took_both, "another thread could not take both guards while UPDATE parked");
}

/// #382 remainder (a), unique twin: an UPDATE assigning a
/// unique-indexed column likewise takes the guard only in its
/// commit closure (where uniqueness is revalidated under the
/// guards). Same parked-after-snapshot registry assertion.
#[test]
fn unique_update_holds_no_guard_after_snapshot_3823() {
    let _serial = pause_serial_382b();
    use std::sync::mpsc;
    crate::rt_watchdog::spawn_watchdog();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(&engine, "CREATE TABLE tund3823 (id LONG, code LONG)");
    tomb_ok(
        &engine,
        "CREATE UNIQUE INDEX uq_tund3823_code ON tund3823 (code)",
    );
    tomb_ok(&engine, "INSERT INTO tund3823 VALUES (1, 100), (2, 200)");
    crate::arm_update_pause_for("tund3823");
    let eng = Arc::clone(&engine);
    let worker = std::thread::spawn(move || {
        eng.execute("UPDATE tund3823 SET code = 300 WHERE id = 1")
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !crate::update_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "unique UPDATE never reached the after-snapshot pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    std::thread::sleep(Duration::from_millis(300));
    let dump = crate::rt_watchdog::dump_holders(Duration::ZERO);
    let regs: Vec<&str> = dump
        .lines()
        .filter(|ln| ln.contains("table=tund3823"))
        .collect();
    let handle = engine.lookup_table("tund3823").expect("handle");
    let (ack_tx, ack_rx) = mpsc::channel::<()>();
    let h2 = Arc::clone(&handle);
    let taker = std::thread::spawn(move || {
        let _d = h2.delete_guard(None);
        let _c = h2.commit_guard();
        let _ = ack_tx.send(());
    });
    let took_both = ack_rx.recv_timeout(Duration::from_secs(2)).is_ok();
    eprintln!("UNIQUPD3823 regs={regs:?} took_both={took_both} dump={dump:?}");
    crate::release_update_pause();
    let res = worker.join().expect("worker panicked");
    let _ = taker.join();
    res.expect("unique UPDATE must succeed after release");
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT code FROM tund3823 ORDER BY id"),
        vec![300, 200],
        "code updated exactly"
    );
    assert!(
        regs.is_empty(),
        "unique UPDATE held a watchdog guard during scan/stage window: {regs:?}"
    );
    assert!(took_both, "another thread could not take both guards while UPDATE parked");
}

/// #382 remainder (a), race-B preservation pin: while a keyed
/// DELETE is parked after its snapshot (guard-free window), a
/// plain INSERT of a new key and a keyed upsert of a surviving
/// key both land. The DELETE must then either (i) fail
/// pre-marker with retryable SchemaChanged (the upsert's
/// pointer flip fails its recheck) and succeed on retry, or
/// (ii) succeed with both appends intact — but never ack-and-
/// lose an append. Final rows are exact either way.
#[test]
fn keyed_appends_during_delete_stage_window3823() {
    let _serial = pause_serial_382b();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(&engine, "CREATE TABLE tkb3823 (id LONG PRIMARY KEY, v LONG)");
    tomb_ok(&engine, "INSERT INTO tkb3823 VALUES (1, 10), (2, 20)");
    crate::arm_delete_pause_for("tkb3823");
    let eng = Arc::clone(&engine);
    let worker = std::thread::spawn(move || eng.execute("DELETE FROM tkb3823 WHERE id = 1"));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !crate::delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "keyed DELETE never reached the after-snapshot pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    // Appends during the guard-free window (may block pre-fix on
    // the early guard; run them inline with the pause released
    // only after they are issued from worker threads).
    let eng2 = Arc::clone(&engine);
    let appender = std::thread::spawn(move || {
        let a = eng2.execute("INSERT INTO tkb3823 VALUES (3, 30)");
        let b = eng2.execute(
            "INSERT INTO tkb3823 VALUES (2, 222) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        );
        (a, b)
    });
    std::thread::sleep(Duration::from_millis(500));
    crate::release_delete_pause();
    let del = worker.join().expect("worker panicked");
    let (ins, ups) = appender.join().expect("appender panicked");
    ins.expect("plain INSERT during window must succeed");
    ups.expect("upsert during window must succeed");
    match del {
        Ok(_) => {}
        Err(crate::Error::SchemaChanged(_)) => {
            tomb_ok(&engine, "DELETE FROM tkb3823 WHERE id = 1");
        }
        Err(e) => panic!("keyed DELETE failed non-retryably: {e:?}"),
    }
    assert_eq!(
        tomb_scan_nums(&engine, "SELECT v FROM tkb3823 ORDER BY id"),
        vec![222, 30],
        "both appends intact, id=1 gone, exactly"
    );
}

/// #382 remainder (a), unique preservation pin: an INSERT of the
/// very unique value an in-flight UPDATE is assigning, issued
/// while the UPDATE is parked after its snapshot. Exactly one
/// side may win; the final codes must be unique. (Pre-fix the
/// INSERT blocks on the early guard and then fails 23505;
/// post-fix the UPDATE's closure revalidation must refuse —
/// Ok-with-duplicates is the failure this pins against.)
#[test]
fn unique_insert_during_update_stage_window3823() {
    let _serial = pause_serial_382b();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    tomb_ok(&engine, "CREATE TABLE tui3823 (id LONG, code LONG)");
    tomb_ok(
        &engine,
        "CREATE UNIQUE INDEX uq_tui3823_code ON tui3823 (code)",
    );
    tomb_ok(&engine, "INSERT INTO tui3823 VALUES (1, 100), (2, 200)");
    crate::arm_update_pause_for("tui3823");
    let eng = Arc::clone(&engine);
    let worker =
        std::thread::spawn(move || eng.execute("UPDATE tui3823 SET code = 300 WHERE id = 1"));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !crate::update_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "unique UPDATE never reached the after-snapshot pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let eng2 = Arc::clone(&engine);
    let inserter = std::thread::spawn(move || eng2.execute("INSERT INTO tui3823 VALUES (3, 300)"));
    std::thread::sleep(Duration::from_millis(500));
    crate::release_update_pause();
    let upd = worker.join().expect("worker panicked");
    let ins = inserter.join().expect("inserter panicked");
    eprintln!("UNIQ3823 upd={upd:?} ins={ins:?}");
    assert!(
        upd.is_ok() ^ ins.is_ok(),
        "exactly one of UPDATE/INSERT may win the unique value: upd={upd:?} ins={ins:?}"
    );
    let codes = tomb_scan_nums(&engine, "SELECT code FROM tui3823 ORDER BY code");
    let mut sorted = codes.clone();
    sorted.dedup();
    assert_eq!(codes.len(), sorted.len(), "unique codes hold exactly: {codes:?}");
    assert!(codes.contains(&300), "the winning 300 is present: {codes:?}");
}

/// #382 round 8: settle waits on statement paths honour the
/// cancel token. A seal job is parked before its build (the
/// #366 pause hook, scoped to this partition root); a
/// `wait_partitions_settled_cancellable` waiter and a real
/// DELETE (whose entry settle now runs cancellably BEFORE the
/// delete guard) must both abandon promptly on cancel instead
/// of waiting the parked publish out. Results are collected
/// with timeouts and the pause released before asserting. After
/// release the seal settles and the same DELETE runs to an
/// exact count. On the pre-fix tree both waits block until the
/// pause is released (the 5 s recv timeouts below fire).
/// N = 2 prompt-abort cases examined.
#[test]
fn settle_cancellable_aborts_while_seal_paused_382() {
    use std::sync::mpsc;
    let _serial = crate::bg_seal::serial366_lock();

    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    {
        let mut vals = String::new();
        for i in 1..=2000i64 {
            if !vals.is_empty() {
                vals.push(',');
            }
            vals.push_str(&format!("({i},'2026-12-10T10:00:00','AAPL',1.0)"));
        }
        engine.execute(&format!("INSERT INTO t VALUES {vals}")).expect("seed");
    }
    let handle = engine.lookup_table("t").expect("handle");
    let date = crate::types::Date::new(2026, 12, 10).expect("date");
    let part = root.join("2026.12.10").join("t");

    crate::bg_seal::set_pause_for_root(1, Some(&part));
    crate::bg_seal::schedule_handle(Arc::clone(&handle), date, true).expect("schedule seal");
    let parked = crate::bg_seal::wait_pause(1, Duration::from_secs(30));

    // Waiter 1: the targeted settle itself.
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<String>();
    let token1 = Arc::new(crate::sql::cancel::CancelToken::new());
    let waiter_token = Arc::clone(&token1);
    let root_w = root.clone();
    let waiter = std::thread::spawn(move || {
        let _ = started_tx.send(());
        let targets = [("t".to_string(), date)];
        let res = crate::bg_seal::wait_partitions_settled_cancellable(
            &root_w,
            &targets,
            &|| waiter_token.check(),
        );
        let _ = done_tx.send(match res {
            Ok(()) => "settled".to_string(),
            Err(e) => format!("{e}"),
        });
    });
    let started1 = started_rx.recv_timeout(Duration::from_secs(10)).is_ok();

    // Waiter 2: a real DELETE under a cancel token (entry settle).
    let (done2_tx, done2_rx) = mpsc::channel::<String>();
    let token2 = Arc::new(crate::sql::cancel::CancelToken::new());
    let eng2 = Arc::clone(&engine);
    let token2_c = Arc::clone(&token2);
    let deleter = std::thread::spawn(move || {
        let res = eng2.execute_with_cancel("DELETE FROM t WHERE id = 1", token2_c);
        let _ = done2_tx.send(match res {
            Ok(_) => "deleted".to_string(),
            Err(e) => format!("{e}"),
        });
    });

    std::thread::sleep(Duration::from_millis(300));
    token1.cancel();
    token2.cancel();
    let case1 = done_rx.recv_timeout(Duration::from_secs(5)).ok();
    let case2 = done2_rx.recv_timeout(Duration::from_secs(5)).ok();

    // Release the parked seal before asserting.
    crate::bg_seal::release_pause();
    let _ = waiter.join();
    let _ = deleter.join();
    let seal = crate::bg_seal::wait_seal_result(&part, date, Duration::from_secs(30));

    // The same DELETE now runs to completion, exact count.
    let after = engine.execute("DELETE FROM t WHERE id = 1").expect("delete after release");
    let count = engine.execute("SELECT count(*) FROM t").expect("count");
    let remaining = match count {
        crate::QueryResult::Rows(rs) => rs
            .rows()
            .first()
            .and_then(|r| r.first())
            .map(|v| format!("{v:?}"))
            .unwrap_or_else(|| "none".to_string()),
        other => format!("{other:?}"),
    };

    eprintln!(
        "CONVOY382 settle parked={parked} started1={started1} case1={case1:?} case2={case2:?} seal={seal:?} after={after:?} remaining={remaining} N=2"
    );
    assert!(parked, "seal job never parked");
    assert!(started1, "settle waiter never started");
    assert!(
        case1.as_deref().is_some_and(|s| s.contains("user request")),
        "targeted settle wait did not honour cancellation promptly: {case1:?}"
    );
    assert!(
        case2.as_deref().is_some_and(|s| s.contains("user request")),
        "DELETE entry settle did not honour cancellation promptly: {case2:?}"
    );
    assert!(seal.is_ok(), "seal did not settle after release: {seal:?}");
    assert!(
        remaining.contains("1999"),
        "exact count after delete mismatch: {remaining}"
    );
}

/// Count helper for the #496 tests below.
fn count496(engine: &crate::Engine, sql: &str) -> i64 {
    tomb_scan_nums(engine, sql)[0]
}

/// #496 bullet 1: `flush_record_capture` (keyed INSERT/upsert commit)
/// must not wait for a layout settle while holding the pipeline
/// barrier + repl write lock, and the settle must honour the cancel
/// token. A seal job is parked pre-build; the flush thread (a real
/// captured Append) waits in its settle. A writer INSERT (submit
/// lock) must complete while the flush is parked, and cancelling
/// the flush token must abort it promptly with nothing logged.
/// Pre-fix the flush takes barrier+lock first and waits in the
/// non-cancellable `wait_layout_settled`: the writer blocks behind
/// the barrier and the cancel is ignored until the seal releases.
/// N = 2 promptness cases (writer flow + cancel).
#[test]
fn capture_flush_settle_cancellable_before_gate_496() {
    use crate::repl::record::RecordKind;
    use crate::types::ColumnData;
    use std::sync::mpsc;
    let _serial = crate::bg_seal::serial366_lock();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create cap");
    engine
        .execute("CREATE TABLE other (ts TIMESTAMP, px DOUBLE)")
        .expect("create other");
    engine
        .execute(
            "INSERT INTO cap VALUES ('2026-01-05 09:00:00','AAA',1.0),('2026-01-05 10:00:00','BBB',2.0)",
        )
        .expect("seed cap");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let handle = engine.lookup_table("cap").expect("handle");
    let date = crate::types::Date::new(2026, 1, 5).expect("date");
    let physical = handle.physical_row_count_for_date(date).expect("rows") as u64;
    let part = root.join("2026.01.05").join("cap");
    let seq_before = engine
        .replication()
        .expect("repl")
        .wal()
        .expect("wal")
        .last_seq();

    crate::bg_seal::set_pause_for_root(1, Some(&part));
    crate::bg_seal::schedule_handle(Arc::clone(&handle), date, true).expect("schedule seal");
    let parked = crate::bg_seal::wait_pause(1, Duration::from_secs(30));

    let token = Arc::new(crate::sql::cancel::CancelToken::new());
    let (done_tx, done_rx) = mpsc::channel::<String>();
    let eng_f = Arc::clone(&engine);
    let tok_f = Arc::clone(&token);
    let flusher = std::thread::spawn(move || {
        crate::sql::keyed::capture_begin();
        let ts = crate::sql::value::parse_timestamp_ns("2026-01-05 11:00:00").expect("ts");
        crate::sql::keyed::capture_push(RecordKind::Append {
            table: "cap".to_string(),
            date,
            start_row: physical,
            columns: vec![
                ColumnData::Timestamp(vec![ts]),
                ColumnData::SymbolStr(vec![Some("CCC".to_string())]),
                ColumnData::Float(vec![3.0]),
            ],
        });
        let res = flush_record_capture(&eng_f, Some(tok_f.as_ref()));
        let _ = done_tx.send(match res {
            Ok(()) => "flushed".to_string(),
            Err(e) => format!("{e}"),
        });
    });
    std::thread::sleep(Duration::from_millis(300));

    // Writer flow: an ordinary INSERT must not wait behind the flush.
    let (w_tx, w_rx) = mpsc::channel::<String>();
    let eng_w = Arc::clone(&engine);
    let writer = std::thread::spawn(move || {
        let res = eng_w.execute("INSERT INTO other VALUES ('2026-01-05 11:00:00', 1.0)");
        let _ = w_tx.send(match res {
            Ok(_) => "written".to_string(),
            Err(e) => format!("err:{e}"),
        });
    });
    let writer_done = w_rx.recv_timeout(Duration::from_secs(5)).ok();

    token.cancel();
    let flush_done = done_rx.recv_timeout(Duration::from_secs(5)).ok();

    crate::bg_seal::release_pause();
    let _ = flusher.join();
    let _ = writer.join();
    let seal = crate::bg_seal::wait_seal_result(&part, date, Duration::from_secs(30));
    let seq_after = engine
        .replication()
        .expect("repl")
        .wal()
        .expect("wal")
        .last_seq();

    eprintln!(
        "STALL496 capture parked={parked} writer={writer_done:?} flush={flush_done:?} seal={seal:?} seq {seq_before}->{seq_after} N=2"
    );
    assert!(parked, "seal job never parked");
    assert_eq!(
        writer_done.as_deref(),
        Some("written"),
        "writer INSERT blocked behind the capture flush's settle/barrier"
    );
    assert!(
        flush_done
            .as_deref()
            .is_some_and(|s| s.contains("user request")),
        "capture flush settle did not honour cancellation promptly: {flush_done:?}"
    );
    assert!(seal.is_ok(), "seal did not settle after release: {seal:?}");

    // Retry the same captured Append after release: exact count.
    crate::sql::keyed::capture_begin();
    let ts = crate::sql::value::parse_timestamp_ns("2026-01-05 11:00:00").expect("ts");
    crate::sql::keyed::capture_push(RecordKind::Append {
        table: "cap".to_string(),
        date,
        start_row: physical,
        columns: vec![
            ColumnData::Timestamp(vec![ts]),
            ColumnData::SymbolStr(vec![Some("CCC".to_string())]),
            ColumnData::Float(vec![3.0]),
        ],
    });
    flush_record_capture(&engine, None).expect("retry flush");
    assert_eq!(count496(&engine, "SELECT count(*) FROM cap"), 3);
}

/// #496 bullet 2: replicated `COMPRESS TABLE` must not settle bg
/// seals under the gate/barrier (Phase A `wait_bg_seals`, Phase B
/// `settle_compress_targets`), and those settles must honour
/// cancellation. A seal of the target partition is parked; the
/// COMPRESS statement waits in Phase A's settle. A writer INSERT
/// must complete meanwhile, and cancel must abort COMPRESS promptly
/// before anything is closed/compressed. Pre-fix COMPRESS holds
/// barrier+repl lock across the non-cancellable settle: the writer
/// blocks and the cancel is ignored. N = 2 promptness cases.
#[test]
fn compress_settle_before_gate_cancellable_496() {
    use std::sync::mpsc;
    let _serial = crate::bg_seal::serial366_lock();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    {
        let mut vals = String::new();
        for i in 1..=400i64 {
            if !vals.is_empty() {
                vals.push(',');
            }
            vals.push_str(&format!("('2026-12-11T10:{:02}:{:02}','AAPL',1.0)", (i / 60) % 60, i % 60));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("seed day11");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-12 10:00:00','MSFT',2.0)")
            .expect("seed day12");
    }
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let handle = engine.lookup_table("t").expect("handle");
    let d11 = crate::types::Date::new(2026, 12, 11).expect("d11");
    let part = root.join("2026.12.11").join("t");

    crate::bg_seal::set_pause_for_root(1, Some(&part));
    crate::bg_seal::schedule_handle(Arc::clone(&handle), d11, true).expect("schedule seal");
    let parked = crate::bg_seal::wait_pause(1, Duration::from_secs(30));

    let token = Arc::new(crate::sql::cancel::CancelToken::new());
    let (done_tx, done_rx) = mpsc::channel::<String>();
    let eng_c = Arc::clone(&engine);
    let tok_c = Arc::clone(&token);
    let comp = std::thread::spawn(move || {
        let res = eng_c.execute_with_cancel("COMPRESS TABLE t FOR DATE '2026-12-11'", tok_c);
        let _ = done_tx.send(match res {
            Ok(q) => format!("ok:{q:?}"),
            Err(e) => format!("{e}"),
        });
    });
    std::thread::sleep(Duration::from_millis(300));

    let (w_tx, w_rx) = mpsc::channel::<String>();
    let eng_w = Arc::clone(&engine);
    let writer = std::thread::spawn(move || {
        let res = eng_w.execute("INSERT INTO t VALUES ('2026-12-12 11:00:00','MSFT',3.0)");
        let _ = w_tx.send(match res {
            Ok(_) => "written".to_string(),
            Err(e) => format!("err:{e}"),
        });
    });
    let writer_done = w_rx.recv_timeout(Duration::from_secs(5)).ok();

    token.cancel();
    let comp_done = done_rx.recv_timeout(Duration::from_secs(5)).ok();

    crate::bg_seal::release_pause();
    let _ = comp.join();
    let _ = writer.join();
    let seal = crate::bg_seal::wait_seal_result(&part, d11, Duration::from_secs(30));
    let closed_or_compressed = handle.is_closed(d11) || handle.partition_is_compressed(d11);

    eprintln!(
        "STALL496 compress parked={parked} writer={writer_done:?} comp={comp_done:?} seal={seal:?} closed={closed_or_compressed} N=2"
    );
    assert!(parked, "seal job never parked");
    assert_eq!(
        writer_done.as_deref(),
        Some("written"),
        "writer INSERT blocked behind COMPRESS's under-gate settle"
    );
    assert!(
        comp_done
            .as_deref()
            .is_some_and(|s| s.contains("user request")),
        "COMPRESS settle did not honour cancellation promptly: {comp_done:?}"
    );
    assert!(
        !closed_or_compressed,
        "cancelled COMPRESS closed/compressed the target before its settle"
    );
    assert!(seal.is_ok(), "seal did not settle after release: {seal:?}");

    let retry = engine
        .execute("COMPRESS TABLE t FOR DATE '2026-12-11'")
        .expect("retry compress");
    eprintln!("STALL496 compress retry={retry:?}");
    assert!(handle.partition_is_compressed(d11), "retry must compress");
    assert_eq!(count496(&engine, "SELECT count(*) FROM t"), 402);
}

/// #496 bullet 3 (auto-seal arm): `seal_entries` waits for bg seals
/// while the caller holds the pipeline barrier + repl write lock
/// (manual auto-seal preflight). Park the older partition's seal;
/// a multi-date INSERT triggers the preflight. A writer INSERT to
/// another table must complete meanwhile (gate dropped for the
/// settle), and cancel must abort the INSERT promptly pre-log.
/// Pre-fix the INSERT holds barrier+lock across the non-cancellable
/// settle: writer blocked, cancel ignored. N = 2 promptness cases.
#[test]
fn autoseal_preflight_settle_releases_gate_496() {
    use std::sync::mpsc;
    let _serial = crate::bg_seal::serial366_lock();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create t");
    engine
        .execute("CREATE TABLE other (ts TIMESTAMP, px DOUBLE)")
        .expect("create other");
    {
        let mut vals = String::new();
        for i in 1..=100i64 {
            if !vals.is_empty() {
                vals.push(',');
            }
            vals.push_str(&format!("({i},'2026-12-10T10:00:00','AAPL',1.0)"));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("seed day10");
    }
    crate::bg_seal::wait_all_settled(&root);
    let handle = engine.lookup_table("t").expect("handle");
    let d10 = crate::types::Date::new(2026, 12, 10).expect("d10");
    let part = root.join("2026.12.10").join("t");

    crate::bg_seal::set_pause_for_root(1, Some(&part));
    crate::bg_seal::schedule_handle(Arc::clone(&handle), d10, true).expect("schedule seal");
    let parked = crate::bg_seal::wait_pause(1, Duration::from_secs(30));

    let token = Arc::new(crate::sql::cancel::CancelToken::new());
    let (done_tx, done_rx) = mpsc::channel::<String>();
    let eng_i = Arc::clone(&engine);
    let tok_i = Arc::clone(&token);
    let inserter = std::thread::spawn(move || {
        let res = eng_i.execute_with_cancel(
            "INSERT INTO t VALUES (101,'2026-12-11 10:00:00','AAPL',1.0),(102,'2026-12-10 11:00:00','AAPL',1.0)",
            tok_i,
        );
        let _ = done_tx.send(match res {
            Ok(_) => "inserted".to_string(),
            Err(e) => format!("{e}"),
        });
    });
    std::thread::sleep(Duration::from_millis(300));

    let (w_tx, w_rx) = mpsc::channel::<String>();
    let eng_w = Arc::clone(&engine);
    let writer = std::thread::spawn(move || {
        let res = eng_w.execute("INSERT INTO other VALUES ('2026-12-10 11:00:00', 1.0)");
        let _ = w_tx.send(match res {
            Ok(_) => "written".to_string(),
            Err(e) => format!("err:{e}"),
        });
    });
    let writer_done = w_rx.recv_timeout(Duration::from_secs(5)).ok();

    token.cancel();
    let ins_done = done_rx.recv_timeout(Duration::from_secs(5)).ok();

    crate::bg_seal::release_pause();
    let _ = inserter.join();
    let _ = writer.join();
    let seal = crate::bg_seal::wait_seal_result(&part, d10, Duration::from_secs(30));
    let total = count496(&engine, "SELECT count(*) FROM t");

    eprintln!(
        "STALL496 autoseal parked={parked} writer={writer_done:?} ins={ins_done:?} seal={seal:?} total={total} N=2"
    );
    assert!(parked, "seal job never parked");
    assert_eq!(
        writer_done.as_deref(),
        Some("written"),
        "writer INSERT blocked behind the auto-seal preflight settle under the barrier"
    );
    assert!(
        ins_done
            .as_deref()
            .is_some_and(|s| s.contains("user request")),
        "auto-seal preflight settle did not honour cancellation promptly: {ins_done:?}"
    );
    assert!(seal.is_ok(), "seal did not settle after release: {seal:?}");
    assert_eq!(total, 100, "cancelled INSERT must log nothing");

    engine
        .execute(
            "INSERT INTO t VALUES (101,'2026-12-11 10:00:00','AAPL',1.0),(102,'2026-12-10 11:00:00','AAPL',1.0)",
        )
        .expect("retry insert");
    assert_eq!(count496(&engine, "SELECT count(*) FROM t"), 102);
}

/// #496 bullet 4 (INSERT arm): standalone INSERT's whole-statement
/// commit guard (`append_partitioned` standalone arm) is a plain
/// `lock()` wait: a statement queued behind a long holder cannot
/// be cancelled. Holder thread owns the guard; the INSERT must
/// abort promptly on cancel with no rows appended, then succeed
/// after release. Pre-fix: blocked until release. N = 1 case.
#[test]
fn standalone_insert_commit_guard_cancellable_496() {
    use std::sync::mpsc;
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    let handle = engine.lookup_table("t").expect("handle");

    let (acq_tx, acq_rx) = mpsc::channel::<()>();
    let (rel_tx, rel_rx) = mpsc::channel::<()>();
    let hh = Arc::clone(&handle);
    let holder = std::thread::spawn(move || {
        let _held = hh.commit_guard();
        let _ = acq_tx.send(());
        let _ = rel_rx.recv();
    });
    let acquired = acq_rx.recv_timeout(Duration::from_secs(10)).is_ok();

    let token = Arc::new(crate::sql::cancel::CancelToken::new());
    let (done_tx, done_rx) = mpsc::channel::<String>();
    let eng_i = Arc::clone(&engine);
    let tok_i = Arc::clone(&token);
    let inserter = std::thread::spawn(move || {
        let res = eng_i.execute_with_cancel("INSERT INTO t VALUES ('2026-12-10 10:00:00', 1.0)", tok_i);
        let _ = done_tx.send(match res {
            Ok(_) => "inserted".to_string(),
            Err(e) => format!("{e}"),
        });
    });
    std::thread::sleep(Duration::from_millis(300));
    token.cancel();
    let ins_done = done_rx.recv_timeout(Duration::from_secs(5)).ok();

    let _ = rel_tx.send(());
    let _ = inserter.join();
    let _ = holder.join();
    let mid = count496(&engine, "SELECT count(*) FROM t");

    eprintln!(
        "STALL496 insert-guard acquired={acquired} ins={ins_done:?} mid_count={mid} N=1"
    );
    assert!(acquired, "holder never acquired the commit guard");
    assert!(
        ins_done
            .as_deref()
            .is_some_and(|s| s.contains("user request")),
        "standalone INSERT commit-guard wait did not honour cancellation promptly: {ins_done:?}"
    );
    assert_eq!(mid, 0, "cancelled INSERT must append nothing");

    engine
        .execute("INSERT INTO t VALUES ('2026-12-10 10:00:00', 1.0)")
        .expect("retry insert");
    assert_eq!(count496(&engine, "SELECT count(*) FROM t"), 1);
}

/// #496 bullet 4+3 (explicit SEAL, standalone): `execute_seal`
/// waits on the plain commit guard while scheduling and then on
/// `wait_bg_seals` without a cancel check. Case 1: holder owns the
/// commit guard; SEAL must abort promptly on cancel. Case 2: the
/// seal build itself is parked; SEAL must abort promptly on cancel
/// during its completion wait. Both then succeed after release.
/// Pre-fix: both waits block until release. N = 2 cases.
#[test]
fn standalone_seal_waits_cancellable_496() {
    use std::sync::mpsc;
    let _serial = crate::bg_seal::serial366_lock();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(crate::Engine::open(&root).expect("open"));
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-10 10:00:00','AAPL',1.0),('2026-12-10 11:00:00','MSFT',2.0)")
        .expect("seed");
    crate::bg_seal::wait_all_settled(&root);
    let handle = engine.lookup_table("t").expect("handle");
    let d10 = crate::types::Date::new(2026, 12, 10).expect("d10");
    let part = root.join("2026.12.10").join("t");

    // Case 1: commit-guard wait while scheduling.
    let (acq_tx, acq_rx) = mpsc::channel::<()>();
    let (rel_tx, rel_rx) = mpsc::channel::<()>();
    let hh = Arc::clone(&handle);
    let holder = std::thread::spawn(move || {
        let _held = hh.commit_guard();
        let _ = acq_tx.send(());
        let _ = rel_rx.recv();
    });
    let acquired = acq_rx.recv_timeout(Duration::from_secs(10)).is_ok();
    let token1 = Arc::new(crate::sql::cancel::CancelToken::new());
    let (done1_tx, done1_rx) = mpsc::channel::<String>();
    let eng1 = Arc::clone(&engine);
    let tok1 = Arc::clone(&token1);
    let sealer1 = std::thread::spawn(move || {
        let res = eng1.execute_with_cancel("SEAL TABLE t FOR DATE '2026-12-10'", tok1);
        let _ = done1_tx.send(match res {
            Ok(_) => "sealed".to_string(),
            Err(e) => format!("{e}"),
        });
    });
    std::thread::sleep(Duration::from_millis(300));
    token1.cancel();
    let case1 = done1_rx.recv_timeout(Duration::from_secs(5)).ok();
    let _ = rel_tx.send(());
    let _ = sealer1.join();
    let _ = holder.join();

    // Case 2: completion wait behind a parked build.
    crate::bg_seal::set_pause_for_root(1, Some(&part));
    let token2 = Arc::new(crate::sql::cancel::CancelToken::new());
    let (done2_tx, done2_rx) = mpsc::channel::<String>();
    let eng2 = Arc::clone(&engine);
    let tok2 = Arc::clone(&token2);
    let sealer2 = std::thread::spawn(move || {
        let res = eng2.execute_with_cancel("SEAL TABLE t FOR DATE '2026-12-10'", tok2);
        let _ = done2_tx.send(match res {
            Ok(_) => "sealed".to_string(),
            Err(e) => format!("{e}"),
        });
    });
    let parked = crate::bg_seal::wait_pause(1, Duration::from_secs(30));
    std::thread::sleep(Duration::from_millis(200));
    token2.cancel();
    let case2 = done2_rx.recv_timeout(Duration::from_secs(5)).ok();
    crate::bg_seal::release_pause();
    let _ = sealer2.join();
    let seal = crate::bg_seal::wait_seal_result(&part, d10, Duration::from_secs(30));

    eprintln!(
        "STALL496 seal acquired={acquired} case1={case1:?} parked={parked} case2={case2:?} seal={seal:?} N=2"
    );
    assert!(acquired, "holder never acquired the commit guard");
    assert!(
        case1
            .as_deref()
            .is_some_and(|s| s.contains("user request")),
        "SEAL scheduling commit-guard wait did not honour cancellation promptly: {case1:?}"
    );
    assert!(parked, "seal job never parked");
    assert!(
        case2
            .as_deref()
            .is_some_and(|s| s.contains("user request")),
        "SEAL completion wait did not honour cancellation promptly: {case2:?}"
    );
    assert!(seal.is_ok(), "seal did not settle after release: {seal:?}");

    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-10'")
        .expect("retry seal");
    assert_eq!(count496(&engine, "SELECT count(*) FROM t"), 2);
}

/// #496 bullet 3 (explicit SEAL, replicated arm): `repl_seal`'s
/// gate-free capture settle (`settle_layout_partitions`) is
/// non-cancellable: a prior seal parked pre-build blocks the
/// statement past its cancel. Writers are not held here (that arm
/// was fixed by #404 F2); cancellation is the defect. Post-fix the
/// settle honours the token and aborts pre-log; after release the
/// same SEAL succeeds. Pre-fix: blocked until release. N = 1 case.
#[test]
fn repl_seal_capture_settle_cancellable_496() {
    use std::sync::mpsc;
    let _serial = crate::bg_seal::serial366_lock();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-10 10:00:00','AAPL',1.0),('2026-12-10 11:00:00','MSFT',2.0)")
        .expect("seed");
    crate::bg_seal::wait_all_settled(&root);
    let handle = engine.lookup_table("t").expect("handle");
    let d10 = crate::types::Date::new(2026, 12, 10).expect("d10");
    let part = root.join("2026.12.10").join("t");

    crate::bg_seal::set_pause_for_root(1, Some(&part));
    crate::bg_seal::schedule_handle(Arc::clone(&handle), d10, true).expect("schedule seal");
    let parked = crate::bg_seal::wait_pause(1, Duration::from_secs(30));

    let token = Arc::new(crate::sql::cancel::CancelToken::new());
    let (done_tx, done_rx) = mpsc::channel::<String>();
    let eng_s = Arc::clone(&engine);
    let tok_s = Arc::clone(&token);
    let sealer = std::thread::spawn(move || {
        let res = eng_s.execute_with_cancel("SEAL TABLE t FOR DATE '2026-12-10'", tok_s);
        let _ = done_tx.send(match res {
            Ok(_) => "sealed".to_string(),
            Err(e) => format!("{e}"),
        });
    });
    std::thread::sleep(Duration::from_millis(300));
    token.cancel();
    let case = done_rx.recv_timeout(Duration::from_secs(5)).ok();

    crate::bg_seal::release_pause();
    let _ = sealer.join();
    let seal = crate::bg_seal::wait_seal_result(&part, d10, Duration::from_secs(30));

    eprintln!(
        "STALL496 repl-seal parked={parked} case={case:?} seal={seal:?} N=1"
    );
    assert!(parked, "seal job never parked");
    assert!(
        case.as_deref().is_some_and(|s| s.contains("user request")),
        "repl SEAL capture settle did not honour cancellation promptly: {case:?}"
    );
    assert!(seal.is_ok(), "seal did not settle after release: {seal:?}");

    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-10'")
        .expect("retry seal");
    assert_eq!(count496(&engine, "SELECT count(*) FROM t"), 2);
}

/// #520/#521 manual-WAL leader seed: day10 sealed (epoch1) with a
/// post-seal tail, day11 present. Returns (engine, root, part10).
#[cfg(any(test, feature = "fault-inject"))]
fn seal_race_seed_520() -> (
    Arc<crate::Engine>,
    std::path::PathBuf,
    std::path::PathBuf,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = repl_test_engine(&root);
    engine
        .execute(
            "CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        )
        .expect("create");
    let mut vals = String::new();
    for i in 1..=20i64 {
        if !vals.is_empty() {
            vals.push(',');
        }
        let sym = if i % 2 == 1 { "B" } else { "A" };
        vals.push_str(&format!("({i},'2026-12-10T10:00:00','{sym}',1.0)"));
    }
    engine
        .execute(&format!("INSERT INTO t VALUES {vals}"))
        .expect("seed day10");
    engine
        .execute(
            "INSERT INTO t VALUES (201,'2026-12-11T10:00:00','A',1.0),\
             (202,'2026-12-11T10:00:00','A',1.0),(203,'2026-12-11T10:00:00','A',1.0),\
             (204,'2026-12-11T10:00:00','A',1.0)",
        )
        .expect("seed day11 (rollover seals day10)");
    crate::bg_seal::wait_all_settled(&root);
    // Post-seal tail on day10: 2 more B rows (12 B total).
    engine
        .execute(
            "INSERT INTO t VALUES (21,'2026-12-10T11:00:00','B',1.0),\
             (22,'2026-12-10T11:00:00','A',1.0),(23,'2026-12-10T11:00:00','B',1.0),\
             (24,'2026-12-10T11:00:00','A',1.0)",
        )
        .expect("day10 tail");
    let part = root.join("2026.12.10").join("t");
    (engine, root, part, dir)
}

/// #520/#521 choreography (manual WAL leader): `stmt_sql` parks in
/// its marker-phase layout-settle gather (snapshot = no seal job);
/// a real SEAL then logs its SealPartition record and parks its bg
/// publish at point 3. Releasing the gather lets the statement reach
/// its commit recheck while the seal publish is still in flight
/// (live layout still the old epoch). Returns (stmt result, seal
/// result, commit-record-logged-while-parked, flags). Everything is
/// released before returning so a failure cannot wedge the suite.
#[cfg(any(test, feature = "fault-inject"))]
fn run_seal_race_520(
    engine: &Arc<crate::Engine>,
    root: &std::path::Path,
    part: &std::path::Path,
    stmt_sql: &str,
) -> (String, String, bool, bool, bool, bool) {
    use std::sync::mpsc;
    let wal_last = |e: &Arc<crate::Engine>| -> u64 {
        e.replication()
            .and_then(|s| s.wal())
            .map(|w| w.last_seq())
            .unwrap_or(0)
    };
    let describe = |r| match r {
        Ok(QueryResult::Command { rows_affected, .. }) => format!("ok:{rows_affected}"),
        Ok(_) => "ok:other".to_string(),
        Err(e) => format!("err:{e}"),
    };
    crate::bg_seal::set_gather_park_for_root(Some(root));
    crate::bg_seal::set_pause_for_root(3, Some(part));
    let (stmt_tx, stmt_rx) = mpsc::channel::<String>();
    let eng = Arc::clone(engine);
    let sql = stmt_sql.to_string();
    let stmt_thread = std::thread::spawn(move || {
        let _ = stmt_tx.send(describe(eng.execute(&sql)));
    });
    let gathered1 = crate::bg_seal::wait_gather_count(1, Duration::from_secs(30));
    crate::bg_seal::release_gather_park();
    let gathered2 = crate::bg_seal::wait_gather_count(2, Duration::from_secs(30));
    let tip_before_seal = wal_last(engine);
    let (seal_tx, seal_rx) = mpsc::channel::<String>();
    let eng = Arc::clone(engine);
    let seal_thread = std::thread::spawn(move || {
        let _ = seal_tx.send(describe(
            eng.execute("SEAL TABLE t FOR DATE '2026-12-10'"),
        ));
    });
    let parked = crate::bg_seal::wait_pause(3, Duration::from_secs(30));
    // SealPartition logged+applied (job scheduled and parked).
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while wal_last(engine) <= tip_before_seal && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let seal_seq = wal_last(engine);
    crate::bg_seal::set_gather_park_for_root(None);
    crate::bg_seal::release_gather_park();
    // Bounded poll: does the statement log its commit record behind
    // the still-parked (in-flight) seal publish? Release repeatedly
    // (the #366 pattern): an extra settle gather consumed between
    // the statement-start settle and the marker-phase settle would
    // otherwise park the statement on a later ticket until the
    // gather deadline, masking the race.
    let mut logged_while_parked = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline {
        if wal_last(engine) > seal_seq {
            logged_while_parked = true;
            break;
        }
        crate::bg_seal::release_gather_park();
        std::thread::sleep(Duration::from_millis(25));
    }
    crate::bg_seal::release_pause();
    let stmt_res = stmt_rx
        .recv_timeout(Duration::from_secs(60))
        .unwrap_or_else(|_| "timeout".to_string());
    let seal_res = seal_rx
        .recv_timeout(Duration::from_secs(30))
        .unwrap_or_else(|_| "timeout".to_string());
    let _ = stmt_thread.join();
    let _ = seal_thread.join();
    (stmt_res, seal_res, logged_while_parked, gathered1, gathered2, parked)
}

/// #521 (standalone/manual WAL): a DELETE whose marker-phase settle
/// snapshot predates a SEAL must never log its DeleteCommitMarker
/// behind the in-flight seal publish — pre-fix the marker logs, its
/// apply waits the publish, fences on the new epoch and poisons the
/// leader apply state (`outcome unknown ... poisoned`). Post-fix the
/// statement drops its locks gate-free, settles, loses the layout
/// recheck and retries internally to completion. N=1 race.
#[test]
fn delete_marker_never_logged_behind_pending_seal_521() {
    let _serial = crate::bg_seal::serial366_lock();
    let (engine, root, part, _dir) = seal_race_seed_520();
    assert_eq!(count496(&engine, "SELECT count(*) FROM t WHERE sym = 'B'"), 12);
    let (stmt_res, seal_res, logged, g1, g2, parked) =
        run_seal_race_520(&engine, &root, &part, "DELETE FROM t WHERE sym = 'B'");
    let remaining_b = count496(&engine, "SELECT count(*) FROM t WHERE sym = 'B'");
    let poisoned = engine
        .replication()
        .and_then(|s| s.apply_poison())
        .is_some();
    eprintln!(
        "RACE521-DELETE stmt={stmt_res} seal={seal_res} logged_while_parked={logged} \
         gathered=({g1},{g2}) parked={parked} remaining_b={remaining_b} poisoned={poisoned} N=1"
    );
    assert!(g1 && g2 && parked, "choreography never parked (N=1 race)");
    assert!(
        !logged,
        "DeleteCommitMarker logged behind an in-flight seal publish (#521)"
    );
    assert_eq!(stmt_res, "ok:12", "DELETE must complete via internal retry");
    assert_eq!(seal_res, "ok:1", "SEAL must complete (1 partition)");
    assert!(!poisoned, "leader apply state poisoned (#521)");
    assert_eq!(remaining_b, 0, "all B rows deleted exactly once");
    engine
        .execute("INSERT INTO t VALUES (301,'2026-12-11T10:00:00','A',1.0)")
        .expect("writes still accepted after the race");
    assert_eq!(count496(&engine, "SELECT count(*) FROM t"), 17);
}

/// #520/#521 manual twin for UPDATE (the candidate-arm shape was an
/// UpdateCommit): same choreography, statement must never log its
/// UpdateCommit behind the in-flight seal publish. N=1 race.
#[test]
fn update_commit_never_logged_behind_pending_seal_521() {
    let _serial = crate::bg_seal::serial366_lock();
    let (engine, root, part, _dir) = seal_race_seed_520();
    assert_eq!(count496(&engine, "SELECT count(*) FROM t WHERE sym = 'B'"), 12);
    let (stmt_res, seal_res, logged, g1, g2, parked) = run_seal_race_520(
        &engine,
        &root,
        &part,
        "UPDATE t SET px = 9.0 WHERE sym = 'B'",
    );
    let updated = count496(&engine, "SELECT count(*) FROM t WHERE px = 9.0");
    let poisoned = engine
        .replication()
        .and_then(|s| s.apply_poison())
        .is_some();
    eprintln!(
        "RACE521-UPDATE stmt={stmt_res} seal={seal_res} logged_while_parked={logged} \
         gathered=({g1},{g2}) parked={parked} updated={updated} poisoned={poisoned} N=1"
    );
    assert!(g1 && g2 && parked, "choreography never parked (N=1 race)");
    assert!(
        !logged,
        "UpdateCommit logged behind an in-flight seal publish (#520/#521)"
    );
    assert_eq!(stmt_res, "ok:12", "UPDATE must complete via internal retry");
    assert_eq!(seal_res, "ok:1", "SEAL must complete (1 partition)");
    assert!(!poisoned, "leader apply state poisoned (#521)");
    assert_eq!(updated, 12, "exactly the 12 B rows patched");
}
