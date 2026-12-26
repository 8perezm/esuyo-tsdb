use super::*;

/// Legitimate shapes must never trip the #211 refusal: a completed
/// ALTER (all partitions at the final version), checkpointed so its
/// WAL record is compacted away or the WAL is gone entirely, reopens
/// and serves every row. Seeded matrix, N=50.
#[test]
fn completed_alter_checkpointed_wal_reopens_seeded() {
    let _g = alter_test_lock();
    const ALTERS: &[&str] = &[
        "ALTER TABLE t DROP COLUMN px",
        "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5",
        "ALTER TABLE t RENAME COLUMN n TO qty",
        "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7",
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
    ];
    let mut rng: u64 = 0x211_205;
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let mut examined = 0usize;
    for i in 0..50u64 {
        examined += 1;
        let compress = next() % 2 == 0;
        let disposition = i % 3; // 0 keep WAL, 1 delete WAL, 2 compact to head
        let do_alter = i % 10 != 9; // every 10th: fresh tree, no ALTER ever
        let second_alter = do_alter && i % 4 == 0;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let mut expected_rows: i64 = 6;
        let (engine, state) = replicated_engine_one_record_segments(&root);
        seed_drop_shape(&engine, compress);
        if do_alter {
            ok(&engine, ALTERS[(i as usize) % ALTERS.len()]);
        }
        if second_alter {
            // ALTER finished long ago, then more writes.
            ok(
                &engine,
                "INSERT INTO t (ts, sym) VALUES ('2026-12-15 10:00:00', 'LATE1'), \
                 ('2026-12-15 11:00:00', 'LATE2')",
            );
            expected_rows += 2;
            if i % 8 == 0 {
                ok(&engine, "ALTER TABLE t ADD COLUMN extra2 LONG DEFAULT 3");
            }
        }
        let wal = state.wal().expect("wal");
        let head = wal.last_seq();
        drop(engine);
        drop(state);
        if disposition == 2 {
            // Checkpoint: reopen once so replay persists applied=head,
            // then compact the WAL to the head (ALTER records gone)
            // through a fresh state's WAL handle.
            let (engine2, state2) = replicated_engine_one_record_segments(&root);
            assert_eq!(count_rows(&engine2, "t"), expected_rows, "case {i} phase2");
            let wal2 = state2.wal().expect("wal");
            wal2.compact_before(wal2.last_seq())
                .expect("compact to head");
            drop(engine2);
            drop(state2);
        } else if disposition == 1 {
            // Simulate a fully checkpointed restart first (directly
            // above), then lose the WAL entirely.
            let (engine2, state2) = replicated_engine_one_record_segments(&root);
            assert_eq!(count_rows(&engine2, "t"), expected_rows, "case {i} phase2");
            drop(engine2);
            drop(state2);
            clear_wal_files(&root);
        }
        let _ = head;
        let (engine, _state) = replicated_engine_one_record_segments(&root);
        assert_eq!(
            count_rows(&engine, "t"),
            expected_rows,
            "case {i}: completed-ALTER tree must reopen after WAL disposition {disposition}"
        );
        assert_eq!(
            seed_syms(&engine, "t").len() as i64,
            expected_rows,
            "case {i}: column scan after reopen"
        );
        if do_alter && !second_alter {
            match ALTERS[(i as usize) % ALTERS.len()] {
                s if s.contains("DROP COLUMN") => {
                    assert!(engine.execute("SELECT px FROM t").is_err(), "case {i}");
                }
                s if s.contains("RENAME COLUMN") => {
                    assert_eq!(
                        value_rows(&engine, "SELECT qty FROM t ORDER BY qty").len(),
                        expected_rows as usize,
                        "case {i}"
                    );
                }
                _ => {}
            }
        }
        ok(
            &engine,
            "INSERT INTO t (ts, sym) VALUES ('2026-12-16 10:00:00', 'AFTER')",
        );
        assert_eq!(count_rows(&engine, "t"), expected_rows + 1, "case {i}");
    }
    assert_eq!(examined, 50, "seeded legit matrix must examine N=50 cases");
}

// ---------------------------------------------------------------------------
// Review fix 3: poison-skip replay safety
// ---------------------------------------------------------------------------

fn old_shape_append(seq: u64, date: Date, start_row: u64, rows: &[(i64, &str, i64)]) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::Append {
            table: "t".to_string(),
            date,
            start_row,
            columns: vec![
                ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
                ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
                ColumnData::Long(rows.iter().map(|r| r.2).collect()),
            ],
        },
    )
}

/// Review fix 3: the poison-skip in `apply_append` may only drop
/// an old-shape Append whose rows are already on disk. A
/// superseded Append whose rows never landed must fail loudly
/// (CorruptLog), never silently lose acknowledged rows — checked
/// for both the column-count and the column-type mismatch
/// branches.
#[test]
fn poison_skip_requires_rows_on_disk() {
    let _g = alter_test_lock();
    let day = Date::new(2026, 12, 11).expect("valid date");
    // Column-count branch: ALTER ADD COLUMN changes the shape.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
             ('2026-12-11 11:00:00', 'B', 2)",
        );
        ok(&engine, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
        // Control: replaying the original (already converted) rows
        // old-shape is a safe skip.
        let present = old_shape_append(
            90,
            day,
            0,
            &[
                (1_796_979_600_000_000_000, "A", 1),
                (1_796_983_200_000_000_000, "B", 2),
            ],
        );
        engine
            .apply_log_record(&present)
            .expect("rows already on disk: skip must succeed");
        assert_eq!(count_rows(&engine, "t"), 2);
        // The next old-shape row was never written anywhere:
        // skipping it would drop an acknowledged row silently.
        let missing = old_shape_append(91, day, 2, &[(1_796_986_800_000_000_000, "X", 777)]);
        let res = engine.apply_log_record(&missing);
        assert!(
            matches!(res, Err(Error::CorruptLog(_))),
            "missing-rows append must fail with CorruptLog, got {res:?}"
        );
        assert_eq!(
            count_rows(&engine, "t"),
            2,
            "777 must not appear or vanish silently"
        );
        // Partial overlap (second row missing) must fail too.
        let partial = old_shape_append(
            92,
            day,
            1,
            &[
                (1_796_983_200_000_000_000, "B", 2),
                (1_796_986_800_000_000_000, "X", 777),
            ],
        );
        let res = engine.apply_log_record(&partial);
        assert!(
            matches!(res, Err(Error::CorruptLog(_))),
            "partially-missing append must fail with CorruptLog, got {res:?}"
        );
        assert_eq!(count_rows(&engine, "t"), 2);
    }
    // Column-type branch: ALTER ... TYPE changes a column's type.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)",
        );
        ok(
            &engine,
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
        );
        // Present row (old LONG shape) skips safely.
        let present = old_shape_append(90, day, 0, &[(1_796_979_600_000_000_000, "A", 1)]);
        engine
            .apply_log_record(&present)
            .expect("rows already on disk: skip must succeed");
        // Missing row in old shape must fail.
        let missing = old_shape_append(91, day, 1, &[(1_796_983_200_000_000_000, "X", 777)]);
        let res = engine.apply_log_record(&missing);
        assert!(
            matches!(res, Err(Error::CorruptLog(_))),
            "missing-rows append must fail with CorruptLog, got {res:?}"
        );
        assert_eq!(count_rows(&engine, "t"), 1);
    }
}

// ---------------------------------------------------------------------------
// Review fix 4: 20M-row INSERT-pause timing (manual, release)
// ---------------------------------------------------------------------------

/// Seed `rows_per_date` rows into each date in `dates` with chunked
/// INSERTs (20k rows per statement). `n` is globally unique.
fn seed_bulk(engine: &Engine, dates: &[u32], rows_per_date: usize) {
    ok(engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    const CHUNK: usize = 20_000;
    for (di, d) in dates.iter().enumerate() {
        let mut i = 0usize;
        while i < rows_per_date {
            let take = CHUNK.min(rows_per_date - i);
            let mut values = String::with_capacity(take * 44);
            for j in 0..take {
                let row = i + j;
                let base = di as i64 * rows_per_date as i64;
                if j != 0 {
                    values.push_str(", ");
                }
                values.push_str(&format!(
                    "('2026-12-{d:02} {:02}:{:02}:{:02}', 'S', {})",
                    (row / 3600) % 24,
                    (row / 60) % 60,
                    row % 60,
                    base + row as i64
                ));
            }
            ok(engine, &format!("INSERT INTO t VALUES {values}"));
            i += take;
        }
    }
}

struct PauseStats {
    inserted: u64,
    max_latency: Duration,
    max_gap: Duration,
    schema_changed_retries: u64,
}

/// One 20M-row timing scenario: continuous single-row INSERT
/// writer (retrying SchemaChanged in-process, mirroring the
/// server-side PG retry) while `alter_sql` runs on the main
/// thread. Reports total ALTER time, the longest client-visible
/// INSERT latency (including retries) and where the time goes
/// (see `ESUYO_ALTER_TIMING` phase logs from prebuild/publish).
fn alter_pause_scenario(
    name: &str,
    dates: &[u32],
    rows_per_date: usize,
    alter_sql: &str,
    check: &dyn Fn(&Engine, i64),
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Arc::new(Engine::open(&root).expect("open"));
    eprintln!(
        "[alter-timing] {name}: seeding {} rows ...",
        dates.len() * rows_per_date
    );
    let seed_started = Instant::now();
    seed_bulk(&engine, dates, rows_per_date);
    eprintln!(
        "[alter-timing] {name}: seeded in {:?}",
        seed_started.elapsed()
    );
    let seeded = (dates.len() * rows_per_date) as i64;
    assert_eq!(count_rows(&engine, "t"), seeded, "{name}: seed count");

    let stop = Arc::new(AtomicBool::new(false));
    // Shared writer-progress counter (#244): the main thread polls
    // this state instead of fixed 200 ms sleeps before/after ALTER.
    let progress = Arc::new(AtomicU64::new(0));
    let writer_engine = Arc::clone(&engine);
    let writer_stop = Arc::clone(&stop);
    let writer_progress = Arc::clone(&progress);
    let dates_owned: Vec<u32> = dates.to_vec();
    let writer = std::thread::spawn(move || {
        let mut inserted: u64 = 0;
        let mut retries: u64 = 0;
        let mut max_latency = Duration::ZERO;
        let mut last_ok = Instant::now();
        let mut max_gap = Duration::ZERO;
        let mut i: i64 = 900_000_000;
        while !writer_stop.load(Ordering::Relaxed) {
            let day = dates_owned[(i.rem_euclid(1_000_000) as usize) % dates_owned.len()];
            let sql = format!(
                "INSERT INTO t (ts, sym, n) VALUES \
                 ('2026-12-{day:02} 12:00:00', 'W', {i})"
            );
            let started = Instant::now();
            loop {
                match writer_engine.execute(&sql) {
                    Ok(_) => break,
                    // In-process mirror of the PG retry (fix 2):
                    // the swap widows this attempt before any write.
                    Err(Error::SchemaChanged(_)) => {
                        retries += 1;
                        if retries.is_multiple_of(1024) {
                            std::thread::yield_now();
                        }
                    }
                    Err(e) => panic!("writer INSERT failed: {e}"),
                }
            }
            let now = Instant::now();
            max_latency = max_latency.max(now.duration_since(started));
            max_gap = max_gap.max(now.duration_since(last_ok));
            last_ok = now;
            inserted += 1;
            writer_progress.store(inserted, Ordering::Relaxed);
            i += 1;
        }
        PauseStats {
            inserted,
            max_latency,
            max_gap,
            schema_changed_retries: retries,
        }
    });

    // Bounded polls on writer progress (state, anti-hang 30 s
    // deadlines only) replacing the old fixed 200 ms sleeps.
    let warm_deadline = Instant::now() + Duration::from_secs(30);
    while progress.load(Ordering::Relaxed) == 0 {
        assert!(
            Instant::now() < warm_deadline,
            "{name}: writer made no progress before ALTER (anti-hang 30s)"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let before_alter = progress.load(Ordering::Relaxed);
    let alter_started = Instant::now();
    ok(&engine, alter_sql);
    let alter_elapsed = alter_started.elapsed();
    let resume_deadline = Instant::now() + Duration::from_secs(30);
    while progress.load(Ordering::Relaxed) <= before_alter {
        assert!(
            Instant::now() < resume_deadline,
            "{name}: writer made no progress during/after ALTER (anti-hang 30s)"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    stop.store(true, Ordering::Relaxed);
    let stats = writer.join().expect("writer thread");

    eprintln!(
        "[alter-timing] {name}: ALTER total={alter_elapsed:?} \
         concurrent INSERTs={} max_latency={:?} max_gap={:?} \
         schema_changed_retries={}",
        stats.inserted, stats.max_latency, stats.max_gap, stats.schema_changed_retries
    );
    assert!(stats.inserted > 0, "{name}: writer made no progress");
    assert_eq!(
        count_rows(&engine, "t"),
        seeded + stats.inserted as i64,
        "{name}: rows lost"
    );
    check(&engine, seeded);
    // `max_latency`/`max_gap` above are *printed measurements* for
    // this manual, `#[ignore]`d 20M-row benchmark run under
    // `flock -x` — deliberately not asserted (#244): a <500 ms
    // wall-clock bound flakes on any loaded host even when INSERTs
    // demonstrably progress throughout (progress counter above,
    // rows-landed count, and `check`). A human running the ignored
    // benchmark reads the printed pause; the normal suite never
    // sees this helper.
    let _ = alter_elapsed;
}

/// Review fix 4: longest INSERT pause during ADD COLUMN DEFAULT
/// and during a column type change at 20M rows — 1 date and 20
/// dates — under a continuous INSERT client.
///
/// Manual run (release, exclusive lock, phase breakdown via
/// `ESUYO_ALTER_TIMING=1`):
///   ESUYO_ALTER_TIMING=1 cargo test --release --all-features \
///     --test schema_alter alter_pause_timing_20m -- --ignored --nocapture
#[test]
#[ignore = "20M-row timing scenario; run --release --ignored under flock -x"]
fn alter_pause_timing_20m() {
    let _g = alter_test_lock();
    let twenty_m = 20_000_000usize;
    alter_pause_scenario(
        "20M rows/1 date ADD COLUMN DEFAULT",
        &[11],
        twenty_m,
        "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
        &|engine, _seeded| {
            assert_eq!(
                value_rows(engine, "SELECT DISTINCT px FROM t"),
                vec![vec![Value::Float(1.5)]],
                "px fill wrong"
            );
        },
    );
    alter_pause_scenario(
        "20M rows/1 date TYPE CHANGE",
        &[11],
        twenty_m,
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE",
        &|engine, _seeded| {
            let rows = value_rows(engine, "SELECT n FROM t WHERE n = 1234567.0");
            assert_eq!(rows.len(), 1, "retyped row not found: {rows:?}");
        },
    );
    let twenty_dates: Vec<u32> = (1..=20).collect();
    alter_pause_scenario(
        "20M rows/20 dates ADD COLUMN DEFAULT",
        &twenty_dates,
        twenty_m / 20,
        "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
        &|engine, _seeded| {
            assert_eq!(
                value_rows(engine, "SELECT DISTINCT px FROM t"),
                vec![vec![Value::Float(1.5)]],
                "px fill wrong"
            );
        },
    );
    alter_pause_scenario(
        "20M rows/20 dates TYPE CHANGE",
        &twenty_dates,
        twenty_m / 20,
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE",
        &|engine, seeded| {
            let rows = value_rows(engine, "SELECT n FROM t WHERE n = 1234567.0");
            assert_eq!(
                rows.len(),
                1,
                "retyped row not found (seeded={seeded}): {rows:?}"
            );
        },
    );
}

// ---------------------------------------------------------------------------
// Narrow numeric types (SHORT/INT/REAL): ALTER on disk and mem tables
// carrying them, seeded through the storage API (SQL DDL has no
// smallint/integer/real names yet). SQL surfaces Short/Int as
// `Value::Long` and Real as `Value::Float` until task N2.
// ---------------------------------------------------------------------------

/// Build a `numeric` column definition from its schema token
/// (`"numeric"`, `"numeric(39,0)"`, ...), typmod included.
pub(super) fn col_numeric(name: &str, token: &str) -> ColumnDef {
    let (ty, typmod) = ColumnType::parse_with_typmod(token).expect("numeric token");
    let mut def = col_with(name, ty, None);
    def.typmod = typmod;
    def
}

/// Disk table `t(ts, sym, s, i, r, n, x)` with the narrow types
/// seeded via the `Database` API; row count follows `n`.
fn seed_numeric_disk_table(
    root: &Path,
    s: Vec<i16>,
    i: Vec<i32>,
    r: Vec<f32>,
    n: Vec<i64>,
    x: Vec<f64>,
) -> Engine {
    let rows = n.len();
    assert_eq!(s.len(), rows);
    assert_eq!(i.len(), rows);
    assert_eq!(r.len(), rows);
    assert_eq!(x.len(), rows);
    let day = Date::new(2026, 12, 11).expect("valid date");
    {
        let db = Database::open(root).expect("open db");
        let mut table = db
            .create_table(
                "t",
                vec![
                    col_with("ts", ColumnType::Timestamp, None),
                    col_with("sym", ColumnType::Symbol, None),
                    col_with("s", ColumnType::Short, None),
                    col_with("i", ColumnType::Int, None),
                    col_with("r", ColumnType::Real, None),
                    col_with("n", ColumnType::Long, None),
                    col_with("x", ColumnType::Float, None),
                ],
            )
            .expect("create t");
        let ts: Vec<i64> = (0..rows as i64)
            .map(|k| TS_2026_12_11_09_00 + k * 3_600_000_000_000)
            .collect();
        let sym: Vec<Option<String>> = (0..rows).map(|k| Some(format!("S{k}"))).collect();
        table
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(ts),
                    ColumnData::SymbolStr(sym),
                    ColumnData::Short(s),
                    ColumnData::Int(i),
                    ColumnData::Real(r),
                    ColumnData::Long(n),
                    ColumnData::Float(x),
                ]),
            )
            .expect("seed append");
        table.flush().expect("flush");
        drop(table);
        drop(db);
    }
    Engine::open(root).expect("reopen via engine")
}

/// The seed schema above with the named columns' types replaced
/// (ids left `0` for positional normalization on apply).
pub(super) fn numeric_final_schema(retypes: &[(&str, ColumnType)]) -> Vec<ColumnDef> {
    let mut schema = vec![
        col_with("ts", ColumnType::Timestamp, None),
        col_with("sym", ColumnType::Symbol, None),
        col_with("s", ColumnType::Short, None),
        col_with("i", ColumnType::Int, None),
        col_with("r", ColumnType::Real, None),
        col_with("n", ColumnType::Long, None),
        col_with("x", ColumnType::Float, None),
    ];
    for (name, ty) in retypes {
        let col = schema
            .iter_mut()
            .find(|c| c.name == *name)
            .expect("column in seed schema");
        col.ty = *ty;
    }
    schema
}

pub(super) fn alter_record(
    expected_version: u64,
    final_schema: Vec<ColumnDef>,
    ops: Vec<AlterOp>,
) -> LogRecord {
    // Real ALTER txids are unique per record; reuse across two
    // alters on one engine would let the second publish mistake
    // the first alter's `.alter-complete` marker (txid-keyed) for
    // its own flipped generation. Allocate a fresh txid per
    // constructed record (applying the same record twice keeps it).
    static NEXT_TXID: AtomicU64 = AtomicU64::new(77);
    let txid = NEXT_TXID.fetch_add(1, Ordering::Relaxed);
    LogRecord::new(
        1,
        1,
        RecordKind::AlterTable {
            txid,
            table: "t".to_string(),
            expected_version,
            final_schema,
            final_cluster_by: None,
            ops,
        },
    )
}

/// Column ids in the seed schema (positional): ts=1 sym=2 s=3 i=4
/// r=5 n=6 x=7.
pub(super) fn retype_op(id: u32, using_sql: Option<&str>) -> AlterOp {
    AlterOp::RetypeColumn {
        id,
        using_sql: using_sql.map(str::to_string),
    }
}

/// Fresh standalone disk engine over a seeded narrow-type table.
pub(super) fn fresh_numeric_engine(
    s: Vec<i16>,
    i: Vec<i32>,
    r: Vec<f32>,
    n: Vec<i64>,
    x: Vec<f64>,
) -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = seed_numeric_disk_table(&root, s, i, r, n, x);
    (dir, engine)
}

/// Stored narrow/wide column values of partition `date` of table
/// `t`, read through the storage API (the `roundtrip.rs` pattern):
/// SQL cannot read Short/Int/Real columns until task N2, so disk
/// ALTER results are verified on disk. The engine must be dropped
/// first (the root lock is exclusive).
pub(super) fn stored_shorts(root: &Path, date: Date, col: &str) -> Vec<i16> {
    let db = Database::open(root).expect("open db for shorts");
    let table = db.table("t").expect("table t");
    let part = table.partition(date).expect("partition");
    part.short_column(col)
        .unwrap_or_else(|e| panic!("short_column {col:?}: {e}"))
        .to_vec()
}

pub(super) fn stored_ints(root: &Path, date: Date, col: &str) -> Vec<i32> {
    let db = Database::open(root).expect("open db for ints");
    let table = db.table("t").expect("table t");
    let part = table.partition(date).expect("partition");
    part.int_column(col)
        .unwrap_or_else(|e| panic!("int_column {col:?}: {e}"))
        .to_vec()
}

pub(super) fn stored_longs(root: &Path, date: Date, col: &str) -> Vec<i64> {
    let db = Database::open(root).expect("open db for longs");
    let table = db.table("t").expect("table t");
    let part = table.partition(date).expect("partition");
    part.long_column(col)
        .unwrap_or_else(|e| panic!("long_column {col:?}: {e}"))
        .to_vec()
}

pub(super) fn stored_floats(root: &Path, date: Date, col: &str) -> Vec<f64> {
    let db = Database::open(root).expect("open db for floats");
    let table = db.table("t").expect("table t");
    let part = table.partition(date).expect("partition");
    part.float_column(col)
        .unwrap_or_else(|e| panic!("float_column {col:?}: {e}"))
        .to_vec()
}

/// `(name, type)` pairs of table `t`'s stored schema, in order.
pub(super) fn stored_schema(root: &Path) -> Vec<(String, ColumnType)> {
    let db = Database::open(root).expect("open db for schema");
    let table = db.table("t").expect("table t");
    table
        .schema()
        .iter()
        .map(|c| (c.name.clone(), c.ty))
        .collect()
}
