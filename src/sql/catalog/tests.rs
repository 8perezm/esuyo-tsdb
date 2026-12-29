use super::*;
use crate::Engine;
use std::io::Write as _;

/// `build_disk_columns` must keep variable-tier decimals exact for both
/// unconstrained NUMERIC and precision > 38. Forcing these through
/// `to_fixed_coeff` either errors ("numeric field overflow") or silently
/// truncates digits — both are data loss on the `append_rows` path.
#[test]
fn build_disk_columns_preserves_variable_numeric() {
    let wide = "1234567890123456789012345678901234567890.01";
    let mut wide_typmod = ColumnDef::new("w", ColumnType::Numeric).expect("w");
    wide_typmod.typmod = crate::types::encode_numeric_typmod(100, 2);
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("v", ColumnType::Numeric).expect("v"),
        wide_typmod,
    ];
    let rows = vec![
        vec![Value::Timestamp(1), Value::Text(wide.into()), Value::Null],
        vec![Value::Timestamp(2), Value::Null, Value::Text(wide.into())],
    ];
    let cols = build_disk_columns(&schema, &rows).expect("var columns");
    let ColumnData::NumericVar(v) = &cols[1] else {
        panic!(
            "unconstrained NUMERIC must build NumericVar, got {:?}",
            cols[1]
        );
    };
    assert_eq!(
        v[0].as_ref().map(ToString::to_string).as_deref(),
        Some(wide),
        "unconstrained var value lost digits"
    );
    assert!(v[1].is_none());
    let ColumnData::NumericVar(w) = &cols[2] else {
        panic!("p>38 NUMERIC must build NumericVar, got {:?}", cols[2]);
    };
    assert!(w[0].is_none());
    assert_eq!(
        w[1].as_ref().map(ToString::to_string).as_deref(),
        Some(wide),
        "p>38 var value lost digits"
    );
}

/// Merged (database + overlay) snapshot semantics: database
/// strings keep database ids, overlay-only strings resolve above
/// the watermark, and both directions round-trip.
#[test]
fn merged_snapshot_id_spaces() {
    let base = SymSnapshot::from_list(vec!["a".to_string(), "b".to_string()]);
    let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&[
        "x".to_string(),
        "a".to_string(),
    ]));
    let merged = SymSnapshot::merged(base.shared_arena(), base.len(), overlay);
    assert!(merged.has_overlay());
    assert!(!base.has_overlay());
    assert_eq!(merged.base_len(), 2);
    assert_eq!(merged.len(), 4);
    assert_eq!(merged.resolve("a"), Some(0), "database string keeps its id");
    assert_eq!(merged.resolve("b"), Some(1));
    assert_eq!(
        merged.resolve("x"),
        Some(2),
        "overlay-only string above watermark"
    );
    assert_eq!(merged.resolve("missing"), None);
    assert_eq!(merged.get_str(0), Some("a"));
    assert_eq!(merged.get_str(1), Some("b"));
    assert_eq!(merged.get_str(2), Some("x"));
    assert_eq!(
        merged.get_str(3),
        Some("a"),
        "overlay slot 1 (shadowed by db id 0)"
    );
    assert_eq!(merged.get_str(4), None);
    assert_eq!(merged.list(), vec!["a", "b", "x", "a"]);
    assert!(!merged.is_empty());
    assert!(SymSnapshot::from_list(vec![]).is_empty());
}

/// `resolves_id` (O(1) tag decode) must agree with
/// `get_str(..).is_some()` on every snapshot kind and id class
/// (live, merged-overlay, dual untagged, dual tagged, boundary,
/// out-of-range, NULL sentinel).
#[test]
fn resolves_id_matches_get_str_everywhere() {
    let base = SymSnapshot::from_list(vec!["a".to_string(), "b".to_string(), "c".to_string()]);
    let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&[
        "x".to_string(),
        "y".to_string(),
    ]));
    let snaps = [
        SymSnapshot::from_list(vec!["a".to_string(), "b".to_string(), "c".to_string()]),
        SymSnapshot::merged(
            base.shared_arena(),
            base.len(),
            std::sync::Arc::clone(&overlay),
        ),
        SymSnapshot::dual_merged(base.shared_arena(), base.len(), overlay),
    ];
    let tag = ARENA_TAG;
    let mut ids: Vec<u32> = (0..8).collect();
    ids.extend([tag, tag + 1, tag + 2, u32::MAX, 1_000_000]);
    for snap in &snaps {
        for id in &ids {
            assert_eq!(
                snap.resolves_id(*id),
                snap.get_str(*id).is_some(),
                "dual={} id={id}",
                snap.is_dual()
            );
        }
    }
    assert!(snaps[2].resolves_id(tag));
    assert!(snaps[2].resolves_id(tag + 1));
    assert!(!snaps[2].resolves_id(tag + 2));
    assert!(!snaps[2].resolves_id(3), "untagged at live watermark");
    assert!(snaps[1].resolves_id(4), "merged overlay slot");
    assert!(!snaps[0].resolves_id(u32::MAX));
}

/// `dual_merged` with an empty overlay is the plain
/// live snapshot (no tagged ids can exist), while a non-empty
/// overlay keeps the dual view.
#[test]
fn dual_merged_empty_overlay_is_plain() {
    let base = SymSnapshot::from_list(vec!["a".to_string()]);
    let empty = SymSnapshot::dual_merged(
        base.shared_arena(),
        base.len(),
        std::sync::Arc::new(crate::symbol::SharedSymbols::new()),
    );
    assert!(!empty.is_dual());
    assert!(!empty.has_overlay());
    assert_eq!(empty.len(), 1);
    assert_eq!(empty.resolve("a"), Some(0));
    assert_eq!(empty.resolve("nope"), None);
    assert_eq!(empty.get_str(ARENA_TAG), None);
    let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&["x".to_string()]));
    let dual = SymSnapshot::dual_merged(base.shared_arena(), base.len(), overlay);
    assert!(dual.is_dual());
    assert!(dual.has_overlay());
    assert_eq!(dual.resolve("x"), Some(ARENA_TAG));
    assert_eq!(dual.get_str(ARENA_TAG), Some("x"));
    assert_eq!(dual.get_str(0), Some("a"));
}

/// `list_dates_with_rows` leaves out the empty epoch partition
/// while `list_dates` keeps it (zero-row durability), on both
/// backends.
#[test]
fn list_dates_with_rows_excludes_empty_epoch() {
    let dir = tempfile::tempdir().expect("tempdir");
    for engine in [Engine::in_memory(), Engine::open(dir.path()).expect("open")] {
        engine
            .execute("CREATE TABLE m (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO m VALUES ('2026-12-11 10:00:00', 1), \
                                          ('2026-12-12 10:00:00', 2)",
            )
            .expect("insert");
        let handle = engine.lookup_table("m").expect("lookup");
        assert_eq!(handle.list_dates().expect("dates").len(), 3);
        assert_eq!(
            handle.list_dates_with_rows().expect("dates with rows"),
            vec![
                Date::new(2026, 12, 11).expect("date"),
                Date::new(2026, 12, 12).expect("date")
            ]
        );
    }
}

/// Filtering a non-decreasing ts column keeps it sorted, so a mem
/// DELETE must preserve the `sorted` attribute while dropping the
/// positional caches (design §16). A query after the DELETE must
/// see the rebuilt cache rather than stale row positions.
#[test]
fn mem_delete_applies_a_commit_with_a_lower_txid() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE m (ts TIMESTAMP, n LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO m VALUES ('2026-12-11 10:00:00', 1), \
                 ('2026-12-11 10:00:01', 2), ('2026-12-11 10:00:02', 3)",
        )
        .expect("insert");
    let handle = engine.lookup_table("m").expect("lookup");
    let date = Date::new(2026, 12, 11).expect("date");
    let mem = handle.mem_table_arc().expect("mem table");
    let delete_first = |txid: u64, rows: usize| {
        mem.publish_delete(
            handle.schema(),
            None,
            txid,
            &[(date, rows, vec![1])],
            || Ok(()),
        )
        .expect("publish")
    };
    assert!(delete_first(900, 3));
    // From a later process, whose ids happen to start lower.
    assert!(delete_first(5, 2));
    assert!(!delete_first(5, 1), "the same commit applies once");
    assert_eq!(handle.row_count_for_date(date).expect("count"), 1);
}

#[test]
fn mem_delete_preserves_sorted_and_rebuilds_cache() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO m VALUES \
                 ('2026-12-11 10:00:00', 'A', 1), \
                 ('2026-12-11 10:00:01', 'A', 2), \
                 ('2026-12-11 10:00:02', 'B', 3)",
        )
        .expect("insert");
    let handle = engine.lookup_table("m").expect("lookup");
    let date = Date::new(2026, 12, 11).expect("date");
    assert!(handle.mem_sorted_flag(date));
    // Build the grouped cache before the DELETE.
    engine
        .execute("SELECT sym, count(*) FROM m GROUP BY sym")
        .expect("group query");
    engine.execute("DELETE FROM m WHERE n = 2").expect("delete");
    assert!(
        handle.mem_sorted_flag(date),
        "DELETE must keep the sorted attribute (design §16)"
    );
    assert_eq!(handle.row_count_for_date(date).expect("count"), 2);
    match engine
        .execute("SELECT count(*) FROM m WHERE sym = 'A'")
        .expect("query")
    {
        crate::QueryResult::Rows(rs) => {
            assert_eq!(rs.rows()[0][0], Value::Long(1));
        }
        other => panic!("unexpected {other:?}"),
    }
}

/// Phase 7f F, updated for the visible-watermark design (§2.3):
/// `row_count_for_date` returns the PUBLISHED count (the map is
/// authoritative once loaded — live corruption introduced after
/// open does not change what readers may see), while
/// `physical_row_count_for_date` — the value positional apply
/// uses as `start_row`/`current` — must still propagate disk
/// errors instead of masking them as 0, where a silent 0 against
/// a corrupt partition would corrupt replication positions.
/// Absent partitions still report `Ok(0)` from both.
#[test]
fn row_count_for_date_visible_physical_propagates_corruption() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = Date::new(2026, 12, 11).expect("date");
    let absent = Date::new(2026, 12, 12).expect("date");
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                     ('2026-12-11 10:00:00', 1), ('2026-12-11 10:00:01', 2)",
            )
            .expect("insert");
        let handle = engine.lookup_table("trades").expect("lookup");
        assert_eq!(handle.row_count_for_date(date).expect("count ok"), 2);
        assert_eq!(
            handle
                .physical_row_count_for_date(date)
                .expect("physical ok"),
            2
        );
        assert_eq!(
            handle.row_count_for_date(absent).expect("absent ok"),
            0,
            "absent partition must still report 0 visible"
        );
        assert_eq!(
            handle
                .physical_row_count_for_date(absent)
                .expect("absent physical ok"),
            0,
            "absent partition must still report 0 physical"
        );
    }
    let engine = Engine::open(&root).expect("reopen");
    let handle = engine.lookup_table("trades").expect("lookup");
    // Corrupt AFTER reopen: open-time torn-append recovery would
    // (correctly) truncate the stray byte on the next open, so the
    // corruption must be introduced live. The visible watermark
    // (loaded at open) is authoritative and unchanged; the
    // physical count surfaces the damage.
    let counted = {
        let col = root.join(date.to_string()).join("trades").join("ts");
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&col)
            .unwrap_or_else(|e| panic!("open {}: {e}", col.display()));
        f.write_all(&[0u8]).expect("append stray byte");
        drop(f);
        handle.physical_row_count_for_date(date)
    };
    assert!(
        matches!(counted, Err(Error::CorruptColumnFile(_))),
        "corrupt physical count must propagate, got {counted:?}"
    );
    assert_eq!(
        handle.row_count_for_date(date).expect("visible ok"),
        2,
        "visible watermark is authoritative once loaded"
    );
    // Absent partitions are unaffected by the corruption.
    assert_eq!(handle.row_count_for_date(absent).expect("absent ok"), 0);
}

/// The writer-cached physical count (the fast path positional
/// replication reserves/applies against) must agree with the
/// files after every INSERT, must not go stale across a
/// rollback truncate (which drops the writer), and must
/// reseed correctly on the next append.
#[test]
fn physical_row_count_tracks_inserts_truncate_and_reseed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
        .expect("create");
    let handle = engine.lookup_table("trades").expect("lookup");
    let date = Date::new(2026, 12, 11).expect("date");
    engine
        .execute(
            "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 1), ('2026-12-11 10:00:01', 2)",
        )
        .expect("insert 2");
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        2
    );
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:02', 3)")
        .expect("insert 1 more");
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        3,
        "cached writer count must bump per append"
    );
    // Rollback-style truncate: writer dropped, count must
    // reflect the truncated files, not the stale cache. This
    // manual cut to 1 goes below the published count (3), which
    // #414 reserves for boot heals — production live rollbacks
    // cut to the pre-append watermark — so it uses the boot
    // variant explicitly.
    assert_eq!(
        handle
            .truncate_partition_date_at_boot(date, 1)
            .expect("truncate"),
        1
    );
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        1,
        "truncate must not leave a stale cached count"
    );
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:03', 4)")
        .expect("insert after truncate");
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        2,
        "reopened writer reseeds from the truncated files"
    );
    assert_eq!(handle.row_count_for_date(date).expect("visible"), 2);
}

/// #414 invariant: a LIVE cut below the published watermark
/// `W` is refused with an error (readers pin mmaps up to `W`;
/// a panic here would unwind through rollback cleanup, see
/// `check_live_cut_above_published`); the boot variant is the
/// only sanctioned below-`W` cut. N=1 partition, published 3
/// rows: cut to W=3 succeeds, live cut to 1 returns Err and
/// leaves rows intact, boot cut to 1 succeeds.
#[test]
fn live_cut_below_published_watermark_refused_414() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
        .expect("create");
    let handle = engine.lookup_table("trades").expect("lookup");
    let date = Date::new(2026, 12, 11).expect("date");
    engine
        .execute(
            "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 1), ('2026-12-11 10:00:01', 2), \
                 ('2026-12-11 10:00:02', 3)",
        )
        .expect("insert 3 published");
    assert_eq!(handle.row_count_for_date(date).expect("visible W"), 3);
    // Live rollback shape first: cut to W itself is allowed
    // (no-op at the watermark) — proves the refusal is about
    // going BELOW W, not about cutting at all.
    assert_eq!(
        handle.truncate_partition_date(date, 3).expect("cut to W"),
        3
    );
    // Live cut below W: returned error, nothing cut, no panic.
    let err = handle
        .truncate_partition_date(date, 1)
        .expect_err("live cut below W must be refused (#414)");
    let text = err.to_string();
    assert!(
        text.contains("#414: live cut to 1 rows goes below the published"),
        "refusal must name the invariant, got: {text}"
    );
    assert_eq!(
        handle.row_count_for_date(date).expect("visible intact"),
        3,
        "refused live cut leaves published rows intact"
    );
    // Boot variant is the sanctioned below-W cut.
    assert_eq!(
        handle
            .truncate_partition_date_at_boot(date, 1)
            .expect("boot cut below W"),
        1
    );
}

/// #464/#458: a merely CACHED query template must not force
/// the COW copy on rollback cuts. Warming the template with
/// SELECTs pins its cells; the truncate dispatch invalidates
/// the template under the write gate BEFORE the cut decides,
/// so with no live snapshot the cut is in-place (inode kept).
/// A snapshot still held across the cut keeps its cells (and
/// pins) alive, so that cut COWs and the snapshot keeps its
/// 520 rows. N=1 partition each phase.
#[test]
fn cut420_template_invalidation_restores_in_place() {
    use std::os::unix::fs::MetadataExt as _;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
        .expect("create");
    let handle = engine.lookup_table("trades").expect("lookup");
    let date = Date::new(2026, 12, 11).expect("date");
    let base_ts = 1_767_225_600_000_000_000i64;
    let append_rows = |from: i64, count: i64| {
        handle
            .append_columns_data(
                date,
                vec![
                    crate::types::ColumnData::Timestamp(
                        (0..count).map(|i| base_ts + from + i).collect(),
                    ),
                    crate::types::ColumnData::Long((0..count).map(|i| from + i).collect()),
                ],
                None,
            )
            .expect("append")
    };
    assert_eq!(append_rows(0, 520), 520);
    handle.publish_visible(date, 520);
    let storage =
        crate::partition::resolve_storage_dir(&dir.path().join(date.to_string()).join("trades"));
    let ts_path = storage.join("ts");
    let ino = |p: &std::path::Path| std::fs::metadata(p).expect("meta").ino();
    // Warm the cached template (pins every column cell).
    for _ in 0..3 {
        engine
            .execute("SELECT count(*), sum(n) FROM trades")
            .expect("warm query");
    }
    let ino_warm = ino(&ts_path);
    // Rollback cut (txid-exempt, the A4 shape): cached template
    // dropped pre-decision -> in-place, inode preserved.
    assert_eq!(
        handle
            .truncate_partition_date_for_txid(date, 512, Some(1))
            .expect("rollback cut"),
        512
    );
    assert_eq!(
        ino(&ts_path),
        ino_warm,
        "cached-template pins must not force COW after pre-cut invalidation (#464)"
    );
    assert_eq!(std::fs::metadata(&ts_path).expect("meta").len(), 4096);
    // Regrow + warm again, then hold a live snapshot across the
    // next rollback: its cells keep pins alive -> COW, snapshot
    // still sees its 520 rows intact.
    assert_eq!(append_rows(512, 8), 8);
    handle.publish_visible(date, 520);
    engine
        .execute("SELECT count(*), sum(n) FROM trades")
        .expect("warm query B");
    let snap = handle.disk_snapshot(date).expect("live snapshot");
    assert_eq!(
        snap.partition.timestamp_column("ts").expect("ts").len(),
        520
    );
    let ino_before_b = ino(&ts_path);
    assert_eq!(
        handle
            .truncate_partition_date_for_txid(date, 512, Some(2))
            .expect("rollback cut B"),
        512
    );
    assert_ne!(
        ino(&ts_path),
        ino_before_b,
        "a truly live snapshot must still force COW"
    );
    let pinned = snap.partition.timestamp_column("ts").expect("ts after cut");
    assert_eq!(pinned.len(), 520, "live snapshot keeps its rows");
    assert_eq!(pinned[519], base_ts + 519);
    println!("cut420_template_invalidation_restores_in_place N=1 inplace_after_warm=True cow_with_live_reader=True");
}

/// Public write-path audit (A1 continuation): every catalog write
/// path must leave readers seeing correct data.
/// `append_rows` publishes its single partition immediately;
/// `append_columns_data` deliberately does NOT publish (its
/// caller — standalone statement append or record apply —
/// publishes the whole statement/record; it is crate-private
/// because external callers have no publish counterpart), so
/// its rows are invisible until the publish lands.
#[test]
fn append_rows_publishes_append_columns_data_does_not() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("create");
    let handle = engine.lookup_table("t").expect("lookup");
    let date = Date::new(2026, 12, 11).expect("date");
    // ns for 2026-12-11 10:00:00 / 10:00:01 via a probe insert.
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 0)")
        .expect("probe");
    let base_ns = {
        let handle2 = engine.lookup_table("t").expect("lookup");
        let snap = handle2.disk_snapshot(date).expect("snapshot");
        let col = snap.partition.timestamp_column("ts").expect("ts col");
        col[0]
    };

    // append_rows: visible immediately after return.
    let rows = vec![
        vec![Value::Timestamp(base_ns + 1_000_000_000), Value::Long(1)],
        vec![Value::Timestamp(base_ns + 2_000_000_000), Value::Long(2)],
    ];
    assert_eq!(
        handle.append_rows(date, &rows, None).expect("append_rows"),
        2
    );
    assert_eq!(handle.row_count_for_date(date).expect("visible"), 3);
    assert_eq!(
        handle.disk_snapshot(date).expect("snapshot").row_count,
        3,
        "readers must see append_rows rows at once"
    );

    // append_columns_data: physical only until publish.
    let appended = handle
        .append_columns_data(
            date,
            vec![
                ColumnData::Timestamp(vec![base_ns + 3_000_000_000]),
                ColumnData::Long(vec![3]),
            ],
            None,
        )
        .expect("append_columns_data");
    assert_eq!(appended, 1);
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        4
    );
    assert_eq!(
        handle.row_count_for_date(date).expect("visible"),
        3,
        "unpublished append must stay invisible"
    );
    handle.publish_visible(date, 4);
    assert_eq!(handle.row_count_for_date(date).expect("visible"), 4);
    assert_eq!(handle.disk_snapshot(date).expect("snapshot").row_count, 4);
}

/// `append_columns_data_borrowed` (replication apply's no-clone
/// path) keeps the owned variant's contract on both backends:
/// disk rows land physically but stay invisible until publish,
/// mem rows are visible at once with symbols interned through
/// the caller's store, the source batch is untouched, and
/// empty / wrong-shape batches are refused without writing.
#[test]
fn append_columns_data_borrowed_disk_and_mem() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("create");
    let handle = engine.lookup_table("t").expect("lookup");
    let date = Date::new(2026, 12, 11).expect("date");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 0)")
        .expect("probe");
    let base_ns = {
        let snap = handle.disk_snapshot(date).expect("snapshot");
        snap.partition.timestamp_column("ts").expect("ts col")[0]
    };

    // Disk branch: physical now, visible after publish.
    let cols = vec![
        ColumnData::Timestamp(vec![base_ns + 1_000_000_000, base_ns + 2_000_000_000]),
        ColumnData::Long(vec![9, 10]),
    ];
    assert_eq!(
        handle
            .append_columns_data_borrowed(date, &cols, None)
            .expect("borrowed disk append"),
        2
    );
    assert!(
        matches!(cols[1], ColumnData::Long(ref v) if v.as_slice() == [9, 10]),
        "source untouched"
    );
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        3
    );
    assert_eq!(
        handle.row_count_for_date(date).expect("visible"),
        1,
        "borrowed disk append must not publish early"
    );
    handle.publish_visible(date, 3);
    assert_eq!(handle.row_count_for_date(date).expect("visible"), 3);
    // Refusals write nothing.
    assert!(
        handle
            .append_columns_data_borrowed(date, &[], None)
            .is_err(),
        "empty batch refused"
    );
    assert!(
        handle
            .append_columns_data_borrowed(date, &[ColumnData::Long(vec![1])], None)
            .is_err(),
        "wrong column count refused"
    );
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        3,
        "refused borrowed appends wrote nothing"
    );

    // Mem branch: visible immediately, symbols interned in the
    // caller's store in first-seen order.
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create mem");
    engine
        .execute("INSERT INTO m VALUES ('2026-12-11 10:00:00', 'ZZ', 0)")
        .expect("mem probe");
    let mhandle = engine.lookup_table("m").expect("lookup mem");
    let symbols = MemSymbols::new();
    let mcols = vec![
        ColumnData::Timestamp(vec![base_ns + 1_000_000_000, base_ns + 2_000_000_000]),
        ColumnData::SymbolStr(vec![Some("MSFT".to_string()), Some("AAPL".to_string())]),
        ColumnData::Long(vec![1, 2]),
    ];
    assert_eq!(
        mhandle
            .append_columns_data_borrowed(date, &mcols, Some(&symbols))
            .expect("borrowed mem append"),
        2
    );
    assert_eq!(
        mhandle.row_count_for_date(date).expect("mem visible"),
        3,
        "mem appends are visible immediately (probe + 2)"
    );
    assert_eq!(symbols.resolve("MSFT"), Some(0));
    assert_eq!(symbols.resolve("AAPL"), Some(1));
    assert!(
        matches!(mcols[1], ColumnData::SymbolStr(_)),
        "mem borrowed append leaves the source batch as strings"
    );
    // Mem branch without a symbol store is an error, not a panic.
    assert!(mhandle
        .append_columns_data_borrowed(date, &mcols, None)
        .is_err());
    assert_eq!(mhandle.row_count_for_date(date).expect("mem visible"), 3);
}

/// The publish gate is writer-preferring: once a publisher is
/// queued, NEW readers must block behind it instead of barging
/// (std `RwLock` on Windows is an SRWLOCK, where staggered
/// readers can starve a waiting writer indefinitely — the raft
/// visibility test measured exactly that stall downstream as
/// apply replies timing out). Concurrent readers still share
/// when no writer waits.
#[test]
fn publish_gate_writer_preference_blocks_new_readers() {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let gate = Arc::new(PublishGate::new());
    // Shared acquisition: a second reader joins freely.
    {
        let _r1 = gate.read();
        let _r2 = gate.read();
    }

    // Hold one read; queue a writer behind it.
    let first = gate.read();
    let (tx_w, rx_w) = mpsc::channel::<&str>();
    let gate_w = Arc::clone(&gate);
    let writer = std::thread::spawn(move || {
        let _g = gate_w.write();
        tx_w.send("writer").expect("report writer");
        std::thread::sleep(Duration::from_millis(50));
    });
    // Deterministic rendezvous: wait until the writer is queued.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if gate.lock_state().writers_waiting == 1 {
            break;
        }
        assert!(Instant::now() < deadline, "writer never queued");
        std::thread::sleep(Duration::from_millis(1));
    }

    // A new reader must NOT barge ahead of the queued writer.
    let (tx_r, rx_r) = mpsc::channel::<&str>();
    let gate_r = Arc::clone(&gate);
    let reader = std::thread::spawn(move || {
        let _g = gate_r.read();
        tx_r.send("reader").expect("report reader");
    });
    assert!(
        rx_r.recv_timeout(Duration::from_millis(200)).is_err(),
        "new reader barged ahead of a queued writer"
    );

    // Draining the current reader lets the writer in FIRST.
    drop(first);
    assert_eq!(
        rx_w.recv_timeout(Duration::from_secs(5)),
        Ok("writer"),
        "queued writer must acquire before any new reader"
    );
    assert_eq!(rx_r.recv_timeout(Duration::from_secs(5)), Ok("reader"));
    writer.join().expect("writer thread");
    reader.join().expect("reader thread");
}

/// Seed a 5-row disk `trades(ts, n)` partition (n = 10..50) and
/// return its date. The engine is dropped (lock released) so the
/// caller can hand-build tombstone files and reopen.
fn seed_trades_table(root: &std::path::Path) -> Date {
    let date = Date::new(2026, 12, 11).expect("date");
    let engine = Engine::open(root).expect("open");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 10), ('2026-12-11 10:00:01', 20), \
                 ('2026-12-11 10:00:02', 30), ('2026-12-11 10:00:03', 40), \
                 ('2026-12-11 10:00:04', 50)",
        )
        .expect("insert");
    drop(engine);
    date
}

fn tombstone_partition(
    root: &std::path::Path,
    date: Date,
    txid: u64,
    snapshot_end: usize,
    deleted: &[usize],
    gen_name: &str,
) -> crate::partition::DeletedPointer {
    use crate::partition::{DeletedBitmap, DeletedPointer};
    let part_root = root.join(date.to_string()).join("trades");
    let mut bm = DeletedBitmap::new(snapshot_end);
    for &row in deleted {
        bm.set(row);
    }
    crate::partition::write_deleted_bitmap(&part_root, txid, bm.as_bytes()).expect("write bitmap");
    let ptr = DeletedPointer::from_bitmap(
        txid,
        gen_name.to_string(),
        crate::partition::current_layout_desc(&part_root).expect("layout"),
        &bm,
    );
    ptr.write_atomic(&part_root).expect("write pointer");
    ptr
}

#[test]
fn deleted_seeding_live_counts_and_physical_snapshot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = seed_trades_table(&root);
    tombstone_partition(&root, date, 71, 5, &[1, 4], "-");

    let engine = Engine::open(&root).expect("reopen seeds tombstones");
    let handle = engine.lookup_table("trades").expect("lookup");
    let snap = handle.disk_snapshot(date).expect("snapshot");
    let state = snap.deleted.clone().expect("seeded deleted state");
    assert_eq!(state.deleted_count, 2);
    assert!(state.is_deleted(1) && state.is_deleted(4) && !state.is_deleted(0));
    // §4.4: physical watermark unchanged; live count subtracts.
    assert_eq!(handle.row_count_for_date(date).expect("physical"), 5);
    assert_eq!(handle.live_row_count_for_date(date).expect("live"), 3);
    assert_eq!(handle.row_count_total(), 3, "user-facing total is live");
    // Physical snapshots carry no tombstone state (repl verify).
    let phys = handle.disk_snapshot_physical(date).expect("physical snap");
    assert!(phys.deleted.is_none());
    assert_eq!(phys.row_count, 5);
}

#[test]
fn inert_pointer_is_gcd_at_open() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = seed_trades_table(&root);
    // Pointer bound to a generation that is not live => inert.
    tombstone_partition(&root, date, 72, 5, &[0, 1], "gen-000001");
    let part_root = root.join(date.to_string()).join("trades");
    assert!(part_root.join(".deleted").exists());

    let engine = Engine::open(&root).expect("reopen");
    let handle = engine.lookup_table("trades").expect("lookup");
    let snap = handle.disk_snapshot(date).expect("snapshot");
    assert!(snap.deleted.is_none(), "inert pointer seeds absent");
    assert_eq!(handle.live_row_count_for_date(date).expect("live"), 5);
    assert!(!part_root.join(".deleted").exists(), "inert pointer GC'd");
    assert!(
        !part_root
            .join(crate::partition::deleted_bitmap_file_name(72))
            .exists(),
        "inert bitmap GC'd"
    );
}

#[test]
fn corrupt_live_pointer_is_hard_open_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = seed_trades_table(&root);
    tombstone_partition(&root, date, 73, 5, &[2], "-");
    let bm_path = root
        .join(date.to_string())
        .join("trades")
        .join(crate::partition::deleted_bitmap_file_name(73));
    let mut bytes = std::fs::read(&bm_path).expect("bitmap");
    bytes[0] ^= 0b100;
    std::fs::write(&bm_path, &bytes).expect("corrupt bitmap");
    assert!(
        matches!(Engine::open(&root), Err(Error::CorruptColumnFile(_))),
        "corrupt committed bitmap must fail the open loudly"
    );
}

#[test]
fn read_only_deleted_refresh_sees_external_flip() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = seed_trades_table(&root);
    let part_root = root.join(date.to_string()).join("trades");
    let db = Database::open(&root).expect("db");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts def"),
        ColumnDef::new("n", ColumnType::Long).expect("n def"),
    ];
    let table = db
        .create_table_with_options("trades", schema, None)
        .expect("table");
    let auto_seal_holds = table.auto_seal_holds_state();
    let delete_holds = table.delete_holds_state();
    let disk = DiskTable {
        tiers: None,
        table: Mutex::new(table),
        auto_seal_holds,
        delete_holds,
        cache: Mutex::new(PartitionCacheState::default()),
        capacity: 1024,
        visible: Mutex::new(HashMap::new()),
        deleted: Mutex::new(HashMap::new()),
        updated: Mutex::new(HashMap::new()),
        read_only: true,
        damaged: None,
    };
    assert!(disk
        .deleted_state_for(date, &part_root, 5)
        .expect("absent")
        .is_none());
    // Simulated second writer flips a pointer: the read-only
    // handle observes it on the next refresh (D13).
    tombstone_partition(&root, date, 74, 5, &[2], "-");
    let first = disk
        .deleted_state_for(date, &part_root, 5)
        .expect("load")
        .expect("flipped in");
    assert_eq!(first.txid, 74);
    // Unchanged pointer: pointer-compare reuses the Arc.
    let again = disk
        .deleted_state_for(date, &part_root, 5)
        .expect("cached")
        .expect("state");
    assert!(Arc::ptr_eq(&first, &again));
    tombstone_partition(&root, date, 75, 5, &[2, 4], "-");
    let flipped = disk
        .deleted_state_for(date, &part_root, 5)
        .expect("reload")
        .expect("state");
    assert_eq!(flipped.txid, 75);
    assert!(flipped.is_deleted(4));
}

/// #553: the bg-vacuum publish rechecks the COPY auto-seal hold while
/// holding the writers lock (`with_writers_for_seal`). That recheck
/// must never take the `Mutex<Table>`: appends hold the table mutex
/// across `Table::append`, which then waits on the writers lock
/// (table -> writers). Publish went writers -> table, so the two
/// sides deadlocked forever (commit guard held, no apply progress).
/// Force the interleaving deterministically: thread A (append side)
/// holds the table mutex, then waits for the writers lock; thread B
/// (publish side) takes writers first, then rechecks the hold.
/// Pre-fix neither completes; post-fix B's recheck reads the shared
/// hold set directly and both finish.
#[test]
fn vacuum_publish_hold_check_never_takes_table_mutex_553() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = seed_trades_table(&root);
    let engine = Engine::open(&root).expect("reopen");
    let handle = engine.lookup_table("trades").expect("lookup");
    let table = handle.disk_table_clone().expect("disk table");

    // Hold semantics must agree across the handle and a cloned
    // `Table` (the fix shares one hold set, it must not fork it):
    // set through the handle, observe/clear through the clone, and
    // vice versa.
    assert!(!handle.auto_seal_hold(date));
    handle.set_auto_seal_hold(date, true);
    assert!(handle.auto_seal_hold(date));
    // The cloned `Table` shares the very same hold set (this is
    // what lets the check skip the table mutex): a hold set
    // through the handle is visible through the Table's own Arc,
    // and clearing it there clears the handle's view.
    let table_holds = table.auto_seal_holds_state();
    assert!(
        crate::lock(&table_holds).contains(&date),
        "handle-set hold must be visible in the Table clone's hold set"
    );
    crate::lock(&table_holds).remove(&date);
    assert!(
        !handle.auto_seal_hold(date),
        "clone-cleared hold must be visible on the handle"
    );
    // Refcounted delete holds: two holders, one release keeps the
    // hold, the second release clears it (observed through the
    // Table clone's shared map).
    let table_delete_holds = table.delete_holds_state();
    handle.set_delete_hold(date, true);
    handle.set_delete_hold(date, true);
    handle.set_delete_hold(date, false);
    assert!(
        crate::lock(&table_delete_holds).contains_key(&date),
        "one delete-hold release must not clear a twice-held date"
    );
    handle.set_delete_hold(date, false);
    assert!(
        !crate::lock(&table_delete_holds).contains_key(&date),
        "second delete-hold release must clear the date"
    );

    let disk = match &handle.kind {
        TableKind::Disk(d) => Arc::clone(d),
        TableKind::Mem(_) => panic!("disk table expected"),
    };
    let writers = table.writers_state();

    let (a_locked_tx, a_locked_rx) = std::sync::mpsc::channel::<()>();
    let (a_locked_b_tx, a_locked_b_rx) = std::sync::mpsc::channel::<()>();
    let (b_inside_tx, b_inside_rx) = std::sync::mpsc::channel::<()>();
    let (b_done_tx, b_done_rx) = std::sync::mpsc::channel::<bool>();

    // Thread A: append side — table mutex first, then writers
    // (the `append_columns_data` -> `Table::append` order).
    let a_writers = Arc::clone(&writers);
    let a_thread = std::thread::spawn(move || {
        let _table = disk.lock();
        let _ = a_locked_tx.send(());
        let _ = a_locked_b_tx.send(());
        let _ = b_inside_rx.recv();
        let _writers = crate::lock(&a_writers);
    });

    // Thread B: publish side — writers first, then the publish-time
    // auto-seal-hold recheck inside the closure (bg_vacuum::publish).
    let b_handle = Arc::clone(&handle);
    let b_table = table.clone();
    let b_thread = std::thread::spawn(move || {
        let _ = a_locked_b_rx.recv();
        let held = b_table.with_writers_for_seal(date, || {
            let _ = b_inside_tx.send(());
            Ok::<bool, std::convert::Infallible>(b_handle.auto_seal_hold(date))
        });
        let _ = b_done_tx.send(matches!(held, Ok(true)));
    });

    a_locked_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("append thread must take the table mutex");
    let held = b_done_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect(
            "#553 deadlock: publish-side hold recheck blocked on the table \
         mutex while holding writers, against an append holding the \
         table mutex and waiting on writers",
        );
    assert!(!held, "no auto-seal hold was set");
    a_thread.join().expect("append thread");
    b_thread.join().expect("publish thread");
}

#[test]
fn snapshot_pin_survives_simulated_publish() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = seed_trades_table(&root);
    let engine = Engine::open(&root).expect("open");
    let handle = engine.lookup_table("trades").expect("lookup");
    let pre = handle.disk_snapshot(date).expect("pre snapshot");
    assert!(pre.deleted.is_none());
    assert!(pre.partition.deleted_state().is_none());

    // Hand-build tombstones, then simulate the executor publish:
    // swap the DiskTable map entry (future task 5 does this under
    // the publish gate; the pinning property is what matters).
    tombstone_partition(&root, date, 76, 5, &[0, 1], "-");
    let part_root = root.join(date.to_string()).join("trades");
    let loaded = crate::partition::load_deleted_state(&part_root, 5)
        .expect("load")
        .expect("state");
    let TableKind::Disk(disk) = &handle.kind else {
        panic!("expected disk handle");
    };
    disk.invalidate_date(date);
    crate::lock(&disk.deleted).insert(date, Some(loaded));

    let post = handle.disk_snapshot(date).expect("post snapshot");
    assert_eq!(
        post.deleted.as_ref().expect("post state").txid,
        76,
        "next snapshot sees the publish"
    );
    assert!(
        pre.deleted.is_none(),
        "in-flight snapshot keeps its pre-publish pin (§10.1)"
    );
    assert!(
        pre.partition.deleted_state().is_none(),
        "snapshot clone partition pin is immutable too"
    );
    assert_eq!(pre.row_count, 5);
}

/// Issue #240: DROP TABLE must succeed even when physical
/// removal fails (reader snapshot pinned, files in use). The
/// generation is detached to a trash name, the DROP is acked,
/// a same-name CREATE gets a fresh directory (none of the old
/// rows), and the deferred trash deletion is retried — here by
/// the CREATE-side sweep — once it can succeed. The fault is
/// root-scoped and consumed once, so the "trash still present
/// after DROP" assertion proves the fault really fired (on the
/// pre-fix code the DROP itself returned the removal error).
#[test]
fn drop_defers_failed_removal_and_same_name_create_is_fresh() {
    use std::path::PathBuf;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1), \
                 ('2026-12-11 10:00:01', 2)",
        )
        .expect("insert");
    let date = Date::new(2026, 12, 11).expect("date");
    let handle = engine.lookup_table("t").expect("lookup");
    // A reader snapshot pins the generation across the DROP.
    let pinned = handle.disk_snapshot(date).expect("reader snapshot");
    assert_eq!(pinned.row_count, 2);

    let date_dir = root.join("2026.12.11");
    // Scan every date dir: the fault fires on the first deletion
    // (the 1970.01.01 epoch partition), so exactly one trash dir
    // survives the DROP across all date dirs.
    let trash_dirs = |root: &Path| -> Vec<PathBuf> {
        let mut out = Vec::new();
        if let Ok(rd) = std::fs::read_dir(root) {
            for d in rd.flatten() {
                if !d.path().is_dir() {
                    continue;
                }
                if let Ok(rd2) = std::fs::read_dir(d.path()) {
                    for e in rd2.flatten() {
                        if e.file_name()
                            .to_string_lossy()
                            .starts_with(crate::database::DROP_TRASH_PREFIX)
                        {
                            out.push(e.path());
                        }
                    }
                }
            }
        }
        out.sort();
        out
    };
    assert!(trash_dirs(&root).is_empty(), "no trash before DROP");

    crate::database::arm_drop_trash_delete_fault(&root);
    engine
        .execute("DROP TABLE t")
        .expect("DROP succeeds despite failed physical removal");
    assert!(
        !date_dir.join("t").exists(),
        "name detached: no directory at the live path"
    );
    let trash = trash_dirs(&root);
    assert_eq!(
        trash.len(),
        1,
        "faulted deletion leaves exactly one deferred trash generation \
             (fault proof); marker must be gone even though bytes remain"
    );
    assert!(
        !crate::database::drop_marker_path(&root, "t").exists(),
        "marker removed once detached (a same-name CREATE is live-safe)"
    );

    // Fresh CREATE of the same name: fresh directory, zero old rows.
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("same-name CREATE after deferred DROP");
    let fresh = engine.lookup_table("t").expect("lookup fresh");
    assert_eq!(
        fresh.row_count_for_date(date).expect("fresh count"),
        0,
        "fresh generation sees none of the dropped rows"
    );
    assert!(
        trash_dirs(&root).is_empty(),
        "CREATE-side sweep retried and removed the deferred trash"
    );
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:02', 99)")
        .expect("insert into fresh generation");
    assert_eq!(fresh.row_count_for_date(date).expect("count"), 1);
    drop(pinned);
}

fn drop240_tiered_engine(hot: &Path, warm: &Path) -> Engine {
    Engine::open_with_options(
        hot,
        crate::EngineOptions {
            tiers: vec![("warm".to_string(), warm.to_path_buf())],
            ..Default::default()
        },
    )
    .expect("open tiered engine")
}

fn drop240_trash_dirs(roots: &[&Path]) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for root in roots {
        if let Ok(rd) = std::fs::read_dir(root) {
            for d in rd.flatten() {
                if !d.path().is_dir() {
                    continue;
                }
                if let Ok(rd2) = std::fs::read_dir(d.path()) {
                    for e in rd2.flatten() {
                        if e.file_name()
                            .to_string_lossy()
                            .starts_with(crate::database::DROP_TRASH_PREFIX)
                        {
                            out.push(e.path());
                        }
                    }
                }
            }
        }
    }
    out.sort();
    out
}

fn drop240_live_table_dirs(roots: &[&Path], table: &str) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for root in roots {
        if let Ok(rd) = std::fs::read_dir(root) {
            for d in rd.flatten() {
                let p = d.path().join(table);
                if p.is_dir() {
                    out.push(p);
                }
            }
        }
    }
    out
}

/// Round 2 (tiering merge): DROP of a table with partitions in hot
/// AND warm roots detaches every generation in its own root under
/// the layout guards, acked despite a faulted first deletion; a
/// same-name CREATE is fresh in both placements and its sweep
/// retry removes the deferred trash.
#[test]
fn drop_detaches_partitions_across_tiers_and_create_is_fresh() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("db");
    let warm = dir.path().join("warm");
    let engine = drop240_tiered_engine(&hot, &warm);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1), \
                 ('2026-12-12 10:00:00', 2)",
        )
        .expect("insert");
    engine
        .execute("MOVE PARTITION '2026-12-12' TO TIER warm")
        .expect("move 12th to warm");
    assert!(
        warm.join("2026.12.12").join("t").is_dir(),
        "12th lives in warm"
    );
    assert!(
        !hot.join("2026.12.12").join("t").exists(),
        "12th no longer in hot"
    );
    let date12 = Date::new(2026, 12, 12).expect("date");
    let handle = engine.lookup_table("t").expect("lookup");
    let pinned = handle.disk_snapshot(date12).expect("warm reader snapshot");
    assert_eq!(pinned.row_count, 1);

    // Fault the first trash deletion under the hot root (the
    // 1970.01.01 epoch generation): DROP must still ack.
    crate::database::arm_drop_trash_delete_fault(&hot);
    engine
        .execute("DROP TABLE t")
        .expect("tiered DROP succeeds despite faulted removal");
    assert!(
        drop240_live_table_dirs(&[&hot, &warm], "t").is_empty(),
        "every generation detached from its live path in both roots"
    );
    assert!(
        !crate::database::drop_marker_path(&hot, "t").exists(),
        "marker gone once detached (trash deletion may still pend)"
    );
    let trash = drop240_trash_dirs(&[&hot, &warm]);
    assert_eq!(
        trash.len(),
        1,
        "fault proof: exactly the epoch trash remains deferred; got {trash:?}"
    );

    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("same-name CREATE after tiered DROP");
    assert!(
        drop240_trash_dirs(&[&hot, &warm]).is_empty(),
        "CREATE-side sweep (all tier roots) removed deferred trash"
    );
    let fresh = engine.lookup_table("t").expect("lookup fresh");
    assert_eq!(fresh.row_count_for_date(date12).expect("count"), 0);
    engine
        .execute("INSERT INTO t VALUES ('2026-12-12 10:00:01', 99)")
        .expect("insert into fresh generation (warm placement)");
    assert_eq!(fresh.row_count_for_date(date12).expect("count"), 1);
    assert!(
        warm.join("2026.12.12").join("t").is_dir(),
        "fresh warm-placement partition recreated under the live name"
    );
    drop(pinned);
}

/// Round 2: crash (engine dropped with no cleanup, the tiering
/// crash-test idiom) between detach and sweep, with the deferred
/// generation sitting in the WARM root: the next open's startup
/// sweep must find it via the persisted tier roots, remove it,
/// and never resurrect the dropped table. N=35 seeded rows.
#[test]
fn drop_trash_in_warm_root_swept_at_startup_after_crash() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("db");
    let warm = dir.path().join("warm");
    let engine = drop240_tiered_engine(&hot, &warm);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("create");
    let vals = |day: &str, n: i64, base: i64| -> String {
        (0..n)
            .map(|j| format!("('{day} 10:00:{:02}', {})", j % 60, base + j))
            .collect::<Vec<_>>()
            .join(", ")
    };
    engine
        .execute(&format!(
            "INSERT INTO t VALUES {}",
            vals("2026-12-11", 15, 0)
        ))
        .expect("insert hot rows");
    engine
        .execute(&format!(
            "INSERT INTO t VALUES {}",
            vals("2026-12-12", 20, 100)
        ))
        .expect("insert warm-bound rows");
    engine
        .execute("MOVE PARTITION '2026-12-12' TO TIER warm")
        .expect("move 12th to warm");
    engine
        .execute("CREATE TABLE keep (id LONG)")
        .expect("create keep");
    engine
        .execute("INSERT INTO keep VALUES (7)")
        .expect("insert keep");

    // Fault the first deletion under the WARM root so the warm
    // generation's trash survives the DROP.
    crate::database::arm_drop_trash_delete_fault(&warm);
    engine
        .execute("DROP TABLE t")
        .expect("DROP acks with warm trash deferred");
    let warm_trash = drop240_trash_dirs(&[&warm]);
    assert_eq!(warm_trash.len(), 1, "warm trash deferred (fault proof)");
    assert!(
        drop240_live_table_dirs(&[&hot, &warm], "t").is_empty(),
        "no live t dir anywhere before the crash"
    );
    drop(engine); // simulated kill: no cleanup runs
                  // #355/#346 remedy: wait for the dropped engine's background
                  // holders to release the writer lock so this reopen is the
                  // writer — a read-only reopen skips recovery and the
                  // startup sweep asserted below (condition wait, 60s bound).
    {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            match crate::Database::lock_data_dir(&hot) {
                Ok(guard) => {
                    drop(guard);
                    break;
                }
                Err(_) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "data dir stayed locked"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            }
        }
    }

    let engine = drop240_tiered_engine(&hot, &warm);
    assert!(!engine.is_read_only(), "reopen must be the writer");
    assert!(
        engine.lookup_table("t").is_err(),
        "dropped table not resurrected at reopen"
    );
    assert!(
        drop240_trash_dirs(&[&hot, &warm]).is_empty(),
        "startup sweep removed warm-root trash (persisted tier roots)"
    );
    assert!(
        !crate::database::drop_marker_path(&hot, "t").exists(),
        "no pending-drop marker after startup resolution"
    );
    let keep = engine.lookup_table("keep").expect("keep survives");
    assert_eq!(
        keep.row_count_for_date(Date::new(1970, 1, 1).expect("epoch"))
            .expect("keep rows"),
        1
    );
}

/// Round 2: a MOVE racing a DROP must neither resurrect nor strand
/// the table. The layout guards serialize detach vs move-copy per
/// date; every interleaving must end with the table gone from the
/// catalog, no live `t` dir in any root, and no trash after a
/// sweep. 6 rounds, deterministic seed per round.
#[test]
fn drop_racing_move_never_resurrects_or_strands() {
    use std::sync::Arc;
    for round in 0..6 {
        let dir = tempfile::tempdir().expect("tempdir");
        let hot = dir.path().join("db");
        let warm = dir.path().join("warm");
        let engine = Arc::new(drop240_tiered_engine(&hot, &warm));
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1), \
                     ('2026-12-12 10:00:00', 2)",
            )
            .expect("insert");
        let mover = {
            let e = Arc::clone(&engine);
            std::thread::spawn(move || {
                // Outcome is timing-dependent (move may fail once
                // the DROP lands); what matters is the end state.
                let _ = e.execute("MOVE PARTITION '2026-12-12' TO TIER warm");
            })
        };
        engine
            .execute("DROP TABLE t")
            .unwrap_or_else(|e| panic!("round {round}: DROP must ack during race: {e}"));
        mover.join().expect("mover thread");
        assert!(
            engine.lookup_table("t").is_err(),
            "round {round}: table stays dropped"
        );
        assert!(
            drop240_live_table_dirs(&[&hot, &warm], "t").is_empty(),
            "round {round}: no live t dir stranded in any root"
        );
        let _ = crate::database::sweep_drop_trash(&hot);
        assert!(
            drop240_trash_dirs(&[&hot, &warm]).is_empty(),
            "round {round}: no trash stranded in any root"
        );
    }
}
