use super::*;

/// Every ALTER kind on a disk table carrying SHORT/INT/REAL
/// columns (seeded via the storage API): add, copy, rename column,
/// implicit retypes, drop, set default (incl. the `-32768`
/// genuine-minimum overflow on the Short column), reorder,
/// grouped/sorted, repair and reopen.
#[test]
fn alter_on_disk_table_with_narrow_types() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day11 = Date::new(2026, 12, 11).expect("valid date");
    {
        let db = Database::open(&root).expect("open db");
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
                ],
            )
            .expect("create t");
        table
            .append(
                day11,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![
                        TS_2026_12_11_09_00,
                        TS_2026_12_11_09_00 + 3_600_000_000_000,
                    ]),
                    ColumnData::SymbolStr(vec![Some("A".to_string()), Some("B".to_string())]),
                    ColumnData::Short(vec![7, SHORT_NULL]),
                    ColumnData::Int(vec![42, INT_NULL]),
                    ColumnData::Real(vec![1.5, REAL_NULL]),
                    ColumnData::Long(vec![11, 22]),
                ]),
            )
            .expect("seed day 11");
        table
            .append(
                Date::new(2026, 12, 12).expect("valid date"),
                Batch::new(vec![
                    ColumnData::Timestamp(vec![TS_2026_12_11_09_00 + 90_000_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("A".to_string())]),
                    ColumnData::Short(vec![-32767]),
                    ColumnData::Int(vec![100]),
                    ColumnData::Real(vec![-0.25]),
                    ColumnData::Long(vec![33]),
                ]),
            )
            .expect("seed day 12");
        table.flush().expect("flush");
        drop(table);
        drop(db);
    }

    let day12 = Date::new(2026, 12, 12).expect("valid date");
    let day13 = Date::new(2026, 12, 13).expect("valid date");
    // Seeded narrow values on disk (SQL cannot read them until N2).
    assert_eq!(stored_shorts(&root, day11, "s"), vec![7, SHORT_NULL]);
    assert_eq!(stored_ints(&root, day11, "i"), vec![42, INT_NULL]);
    assert_eq!(stored_shorts(&root, day12, "s"), vec![-32767]);

    let engine = Engine::open(&root).expect("reopen via engine");
    // ADD COLUMN (existing SQL type) materialises over every partition.
    ok(&engine, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
    assert_eq!(
        value_rows(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![vec![Value::Float(1.5)]; 3]
    );
    // COPY COLUMN of a Short column (byte copy at width 2; verified
    // on disk at the end) and RENAME COLUMN on the Int column.
    ok(&engine, "ALTER TABLE t COPY COLUMN s TO s_copy");
    ok(&engine, "ALTER TABLE t RENAME COLUMN i TO qty_i");
    // SET DEFAULT with the genuine type minimum: `-32768` on the
    // Short column and `-2147483648` on the Int column are `22003`,
    // never a silent NULL default. The schema must stay unchanged.
    for sql in [
        "ALTER TABLE t ALTER COLUMN s SET DEFAULT -32768",
        "ALTER TABLE t ALTER COLUMN qty_i SET DEFAULT -2147483648",
    ] {
        match engine.execute(sql) {
            Err(Error::Overflow(m)) => {
                assert!(m.contains("out of range"), "{sql}: {m:?}");
            }
            other => panic!("expected Overflow for {sql:?}, got {other:?}"),
        }
    }
    assert_eq!(
        count_rows(&engine, "t"),
        3,
        "failed SET DEFAULT must not change the schema or data"
    );
    ok(&engine, "ALTER TABLE t ALTER COLUMN s SET DEFAULT 7");
    // Omission fills the Short default; untargeted px also fills.
    ok(
        &engine,
        "INSERT INTO t (ts, sym, qty_i, r, n) VALUES \
         ('2026-12-12 11:00:00', 'C', 5, 2.5, 44)",
    );
    // The Short-default fill on omission is verified on disk at the
    // end (day12 `s` gains a trailing 7).
    // Implicit retypes out of the narrow types (existing SQL targets):
    // Real -> LONG rounds half to even, as CAST does; Short -> DOUBLE widens.
    ok(&engine, "ALTER TABLE t ALTER COLUMN r SET DATA TYPE LONG");
    assert_eq!(
        value_rows(&engine, "SELECT r FROM t ORDER BY ts"),
        vec![
            vec![Value::Long(2)],
            vec![Value::Null],
            vec![Value::Long(0)],
            vec![Value::Long(2)]
        ],
        "Real->Long implicit conversion rounds (1.5->2, -0.25->0)"
    );
    ok(
        &engine,
        "ALTER TABLE t ALTER COLUMN s_copy SET DATA TYPE DOUBLE",
    );
    assert_eq!(
        value_rows(&engine, "SELECT s_copy FROM t ORDER BY ts"),
        vec![
            vec![Value::Float(7.0)],
            vec![Value::Null],
            vec![Value::Float(-32767.0)],
            vec![Value::Null]
        ],
        "Short->DOUBLE implicit conversion preserves NULLs"
    );
    // DROP the Int column, then REORDER (ts keeps position 0).
    ok(&engine, "ALTER TABLE t DROP COLUMN qty_i");
    ok(
        &engine,
        "ALTER TABLE t REORDER COLUMNS (ts, n, sym, s, r, px, s_copy)",
    );
    // Reorder is verified through the stored schema below.
    // Grouped/sorted attribute ALTERs + repair over mixed widths.
    ok(&engine, "ALTER TABLE t SET GROUPED sym");
    assert!(
        !find_files(&root, "sym.gidx").is_empty(),
        "SET GROUPED persists sym.gidx"
    );
    ok(&engine, "ALTER TABLE t DROP GROUPED sym");
    ok(&engine, "ALTER TABLE t SET SORTED ts");
    ok(&engine, "ALTER TABLE t DROP SORTED ts");
    ok(&engine, "ALTER TABLE t SET SORTED ts");
    ok(&engine, "ALTER TABLE t REPAIR PARTITIONS");
    assert_eq!(count_rows(&engine, "t"), 4);
    drop(engine);

    // Final stored schema: reorder applied, Int column dropped,
    // narrow types intact, retyped columns at their new types.
    assert_eq!(
        stored_schema(&root),
        vec![
            ("ts".to_string(), ColumnType::Timestamp),
            ("n".to_string(), ColumnType::Long),
            ("sym".to_string(), ColumnType::Symbol),
            ("s".to_string(), ColumnType::Short),
            ("r".to_string(), ColumnType::Long),
            ("px".to_string(), ColumnType::Float),
            ("s_copy".to_string(), ColumnType::Float),
        ],
        "reorder applies: ts, n, sym, s, r, px, s_copy"
    );
    // Short column: original values plus the SET DEFAULT fill (7)
    // on the row inserted by omission.
    assert_eq!(stored_shorts(&root, day11, "s"), vec![7, SHORT_NULL]);
    assert_eq!(stored_shorts(&root, day12, "s"), vec![-32767, 7]);
    // Real -> Long retype landed on disk (rounded).
    assert_eq!(stored_longs(&root, day11, "r"), vec![2, LONG_NULL]);
    assert_eq!(stored_longs(&root, day12, "r"), vec![0, 2]);
    // Short -> DOUBLE copy landed on disk, NULLs preserved.
    let copy11 = stored_floats(&root, day11, "s_copy");
    assert_eq!(copy11[0], 7.0);
    assert!(copy11[1].is_nan(), "copied NULL stays NULL: {copy11:?}");
    let copy12 = stored_floats(&root, day12, "s_copy");
    assert_eq!(copy12[0], -32767.0);
    assert!(copy12[1].is_nan(), "omitted copy is NULL: {copy12:?}");
    assert_eq!(stored_floats(&root, day11, "px"), vec![1.5, 1.5]);

    // Reopen: discovery sees the final schema; a post-restart insert
    // still fills the persisted Short (and Float) defaults.
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(count_rows(&engine, "t"), 4);
    ok(
        &engine,
        "INSERT INTO t (ts, sym) VALUES ('2026-12-13 10:00:00', 'D')",
    );
    drop(engine);
    assert_eq!(stored_shorts(&root, day13, "s"), vec![7]);
    assert_eq!(stored_floats(&root, day13, "px"), vec![1.5]);
    assert_eq!(stored_longs(&root, day13, "n"), vec![LONG_NULL]);
}

/// WAL `AlterTable` retypes between Long/Float/Int/Real and
/// Short/Int on disk: in-range conversions succeed (NULL stays
/// NULL), overflow and genuine-minimum conversions fail `22003`
/// with the schema unchanged.
#[test]
fn alter_wal_retypes_between_narrow_types_disk() {
    let _g = alter_test_lock();
    let day11 = Date::new(2026, 12, 11).expect("valid date");
    let day12 = Date::new(2026, 12, 12).expect("valid date");
    // Long -> Short success, NULL preserved; post-ALTER inserts are
    // range-checked against the new Short column.
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![1, 2, 3],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
            vec![11, LONG_NULL, 33],
            vec![1.0, 2.0, 3.0],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("n", ColumnType::Short)]),
            vec![retype_op(6, None)],
        );
        engine.apply_log_record(&rec).expect("long->short apply");
        ok(
            &engine,
            "INSERT INTO t (ts, sym, n) VALUES ('2026-12-12 10:00:00', 'Z', 5)",
        );
        match engine
            .execute("INSERT INTO t (ts, sym, n) VALUES ('2026-12-12 11:00:00', 'Z', 40000)")
        {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected smallint Overflow on insert, got {other:?}"),
        }
        drop(engine);
        assert_eq!(
            stored_shorts(&_dir.path().join("db"), day11, "n"),
            vec![11, SHORT_NULL, 33],
            "Long->Short conversion on disk, NULL preserved"
        );
        assert_eq!(
            stored_shorts(&_dir.path().join("db"), day12, "n"),
            vec![5],
            "post-ALTER insert landed in the Short column"
        );
    }
    // Long -> Short overflow (40000): fails, schema unchanged.
    {
        let (_dir, engine) =
            fresh_numeric_engine(vec![1], vec![1], vec![1.0], vec![40000], vec![1.0]);
        let rec = alter_record(
            1,
            numeric_final_schema(&[("n", ColumnType::Short)]),
            vec![retype_op(6, None)],
        );
        match engine.apply_log_record(&rec) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow, got {other:?}"),
        }
        ok(
            &engine,
            "INSERT INTO t (ts, sym, n) VALUES ('2026-12-12 10:00:00', 'Z', 40000)",
        );
        drop(engine);
        assert_eq!(
            stored_longs(&_dir.path().join("db"), day11, "n"),
            vec![40000],
            "failed retype must leave the Long column in place"
        );
        assert_eq!(
            stored_longs(&_dir.path().join("db"), day12, "n"),
            vec![40000],
            "column still LONG: the same value inserts fine"
        );
    }
    // Long -> Short genuine minimum (-32768 is a value, not NULL,
    // in a Long column): fails `22003`, never a silent NULL.
    {
        let (_dir, engine) =
            fresh_numeric_engine(vec![1], vec![1], vec![1.0], vec![-32768], vec![1.0]);
        let rec = alter_record(
            1,
            numeric_final_schema(&[("n", ColumnType::Short)]),
            vec![retype_op(6, None)],
        );
        match engine.apply_log_record(&rec) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow, got {other:?}"),
        }
        drop(engine);
        assert_eq!(
            stored_longs(&_dir.path().join("db"), day11, "n"),
            vec![-32768],
            "genuine minimum must not become a silent NULL"
        );
    }
    // Float -> Short rounds half to even, NaN stays NULL.
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![1, 2, 3],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
            vec![1, 2, 3],
            vec![1.5, FLOAT_NULL, -0.25],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("x", ColumnType::Short)]),
            vec![retype_op(7, None)],
        );
        engine.apply_log_record(&rec).expect("float->short apply");
        drop(engine);
        assert_eq!(
            stored_shorts(&_dir.path().join("db"), day11, "x"),
            vec![2, SHORT_NULL, 0],
            "Float->Short rounds, NaN stays NULL"
        );
    }
    // Float -> Short overflow and genuine minimum both fail.
    for bad in [40000.0f64, -32768.0, 32768.0] {
        let (_dir, engine) = fresh_numeric_engine(vec![1], vec![1], vec![1.0], vec![1], vec![bad]);
        let rec = alter_record(
            1,
            numeric_final_schema(&[("x", ColumnType::Short)]),
            vec![retype_op(7, None)],
        );
        match engine.apply_log_record(&rec) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow for x={bad}, got {other:?}"),
        }
        drop(engine);
        assert_eq!(
            stored_floats(&_dir.path().join("db"), day11, "x"),
            vec![bad],
            "failed float->short retype leaves x={bad} unchanged"
        );
    }
    // Int -> Short success, INT_NULL preserved as NULL.
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![1, 2, 3],
            vec![100, INT_NULL, -32767],
            vec![1.0, 2.0, 3.0],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("i", ColumnType::Short)]),
            vec![retype_op(4, None)],
        );
        engine.apply_log_record(&rec).expect("int->short apply");
        drop(engine);
        assert_eq!(
            stored_shorts(&_dir.path().join("db"), day11, "i"),
            vec![100, SHORT_NULL, -32767],
            "Int->Short on disk, INT_NULL preserved as NULL"
        );
    }
    // Int -> Short overflow and genuine minimum both fail.
    for bad in [40000i32, -32768] {
        let (_dir, engine) =
            fresh_numeric_engine(vec![1], vec![bad], vec![1.0], vec![1], vec![1.0]);
        let rec = alter_record(
            1,
            numeric_final_schema(&[("i", ColumnType::Short)]),
            vec![retype_op(4, None)],
        );
        match engine.apply_log_record(&rec) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow for i={bad}, got {other:?}"),
        }
        drop(engine);
        assert_eq!(
            stored_ints(&_dir.path().join("db"), day11, "i"),
            vec![bad],
            "failed int->short retype leaves i={bad} unchanged"
        );
    }
    // Real -> Int and Real -> Short round half to even, NULL kept.
    for target in [ColumnType::Int, ColumnType::Short] {
        let (_dir, engine) = fresh_numeric_engine(
            vec![1, 2, 3],
            vec![1, 2, 3],
            vec![1.5, REAL_NULL, -0.25],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("r", target)]),
            vec![retype_op(5, None)],
        );
        engine
            .apply_log_record(&rec)
            .unwrap_or_else(|e| panic!("real->{target:?} apply: {e}"));
        drop(engine);
        match target {
            ColumnType::Int => assert_eq!(
                stored_ints(&_dir.path().join("db"), day11, "r"),
                vec![2, INT_NULL, 0],
                "Real->Int rounds, NULL kept"
            ),
            ColumnType::Short => assert_eq!(
                stored_shorts(&_dir.path().join("db"), day11, "r"),
                vec![2, SHORT_NULL, 0],
                "Real->Short rounds, NULL kept"
            ),
            other => panic!("unexpected target {other:?}"),
        }
    }
    // Short -> Long widening preserves values and NULL.
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![7, SHORT_NULL, -32767],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("s", ColumnType::Long)]),
            vec![retype_op(3, None)],
        );
        engine.apply_log_record(&rec).expect("short->long apply");
        drop(engine);
        assert_eq!(
            stored_longs(&_dir.path().join("db"), day11, "s"),
            vec![7, LONG_NULL, -32767],
            "Short->Long widening preserves values and NULL"
        );
    }
    // USING `n * 2` to Short: overflow fails `22003` ...
    {
        let (_dir, engine) =
            fresh_numeric_engine(vec![1], vec![1], vec![1.0], vec![20000], vec![1.0]);
        let rec = alter_record(
            1,
            numeric_final_schema(&[("n", ColumnType::Short)]),
            vec![retype_op(6, Some("n * 2"))],
        );
        match engine.apply_log_record(&rec) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow for USING n*2, got {other:?}"),
        }
        drop(engine);
        assert_eq!(
            stored_longs(&_dir.path().join("db"), day11, "n"),
            vec![20000],
            "failed USING retype leaves the schema unchanged"
        );
    }
    // ... and in-range succeeds, with NULL * 2 staying NULL.
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![1, 2],
            vec![1, 2],
            vec![1.0, 2.0],
            vec![11, LONG_NULL],
            vec![1.0, 2.0],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("n", ColumnType::Short)]),
            vec![retype_op(6, Some("n * 2"))],
        );
        engine.apply_log_record(&rec).expect("USING n*2 apply");
        drop(engine);
        assert_eq!(
            stored_shorts(&_dir.path().join("db"), day11, "n"),
            vec![22, SHORT_NULL],
            "USING n*2 in range; NULL * 2 stays NULL"
        );
    }
}

/// WAL `AlterTable` retypes on the mem engine: Long -> Short, an
/// ADD COLUMN Short with default, and COPY COLUMN of the Short
/// column; overflow leaves the schema unchanged.
#[test]
fn alter_wal_retypes_on_mem_engine() {
    let _g = alter_test_lock();
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 11, 1.5), \
         ('2026-12-11 11:00:00', 'B', NULL, 2.5)",
    );
    // Retype n LONG -> SHORT (implicit; ids positional 1..4).
    let final_v2 = vec![
        col_with("ts", ColumnType::Timestamp, None),
        col_with("sym", ColumnType::Symbol, None),
        col_with("n", ColumnType::Short, None),
        col_with("px", ColumnType::Float, None),
    ];
    engine
        .apply_log_record(&alter_record(1, final_v2.clone(), vec![retype_op(3, None)]))
        .expect("mem long->short apply");
    // SQL cannot read the Short column until N2; the values are
    // verified below by retyping back to LONG in a later record.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 12:00:00', 'C', 5, 3.5)",
    );
    // COPY COLUMN n (now Short) TO n_copy.
    let mut final_v3 = final_v2.clone();
    final_v3.push(col_with("n_copy", ColumnType::Short, None));
    engine
        .apply_log_record(&alter_record(
            2,
            final_v3,
            vec![AlterOp::CopyColumn {
                dst_id: 5,
                src_id: 3,
            }],
        ))
        .expect("mem copy short column");
    // ADD COLUMN code SHORT DEFAULT 9 fills existing rows.
    let final_v4 = vec![
        col_with("ts", ColumnType::Timestamp, None),
        col_with("sym", ColumnType::Symbol, None),
        col_with("n", ColumnType::Short, None),
        col_with("px", ColumnType::Float, None),
        col_with("n_copy", ColumnType::Short, None),
        col_with("code", ColumnType::Short, Some(ColumnDefault::Short(9))),
    ];
    engine
        .apply_log_record(&alter_record(
            3,
            final_v4,
            vec![AlterOp::AddColumn { id: 6 }],
        ))
        .expect("mem add short column with default");
    // Omitting `code` on later inserts takes the default too.
    ok(
        &engine,
        "INSERT INTO t (ts, sym, n, px, n_copy) VALUES \
         ('2026-12-11 13:00:00', 'D', 1, 4.5, 1)",
    );
    // Retype all three Short columns back to LONG (one record,
    // three ops) so the mem values become SQL-readable; this proves
    // the Long->Short conversion, the COPY and the ADD-default fill
    // (including the omission fill on the last insert) all landed.
    let final_v5 = vec![
        col_with("ts", ColumnType::Timestamp, None),
        col_with("sym", ColumnType::Symbol, None),
        col_with("n", ColumnType::Long, None),
        col_with("px", ColumnType::Float, None),
        col_with("n_copy", ColumnType::Long, None),
        col_with("code", ColumnType::Long, None),
    ];
    engine
        .apply_log_record(&alter_record(
            4,
            final_v5,
            vec![retype_op(3, None), retype_op(5, None), retype_op(6, None)],
        ))
        .expect("mem short->long retype back");
    assert_eq!(
        value_rows(&engine, "SELECT n, n_copy, code FROM t ORDER BY ts"),
        vec![
            vec![Value::Long(11), Value::Long(11), Value::Long(9)],
            vec![Value::Null, Value::Null, Value::Long(9)],
            vec![Value::Long(5), Value::Long(5), Value::Long(9)],
            vec![Value::Long(1), Value::Long(1), Value::Long(9)],
        ],
        "mem Short values round-trip: convert, copy, add-default, omission fill"
    );

    // Overflow / genuine minimum on mem: schema unchanged.
    for bad in [40000i64, -32768] {
        let engine = Engine::in_memory();
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
        ok(
            &engine,
            &format!("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', {bad})"),
        );
        let final_schema = vec![
            col_with("ts", ColumnType::Timestamp, None),
            col_with("sym", ColumnType::Symbol, None),
            col_with("n", ColumnType::Short, None),
        ];
        match engine.apply_log_record(&alter_record(1, final_schema, vec![retype_op(3, None)])) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow for mem n={bad}, got {other:?}"),
        }
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![Value::Long(bad)]],
            "failed mem retype leaves n={bad} unchanged"
        );
        // The column is still LONG: the same value inserts fine.
        ok(
            &engine,
            &format!("INSERT INTO t VALUES ('2026-12-11 11:00:00', 'B', {bad})"),
        );
    }
}

/// Retyping an existing column TO the variable numeric tier in a WAL
/// `AlterTable` succeeds (task N7): the rewrite materialises an
/// `(offsets, ~var)` pair with the converted value, on disk and in
/// memory, instead of dividing by a width of 0 or panicking. Adding a
/// NEW variable column stays an all-NULL pair (task N6).
#[test]
fn alter_variable_numeric_retype_succeeds() {
    let _g = alter_test_lock();
    let apply = |engine: &Engine, final_schema: Vec<ColumnDef>, ops: Vec<AlterOp>| {
        engine.apply_log_record(&alter_record(1, final_schema, ops))
    };
    let two_col = |n_def: ColumnDef| vec![col_with("ts", ColumnType::Timestamp, None), n_def];

    // Disk: retype LONG -> unconstrained numeric.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        let res = apply(
            &engine,
            two_col(col_numeric("n", "numeric")),
            vec![retype_op(2, None)],
        );
        assert!(res.is_ok(), "unconstrained numeric retype: {res:?}");
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![n7_num("1")]],
            "unconstrained variable retype must keep the exact value"
        );
    }
    // Disk: retype LONG -> numeric(39,0) (variable tier).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        let res = apply(
            &engine,
            two_col(col_numeric("n", "numeric(39,0)")),
            vec![retype_op(2, None)],
        );
        assert!(res.is_ok(), "numeric(39,0) retype: {res:?}");
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![n7_num("1")]]
        );
    }
    // Disk: ADD COLUMN numeric(100,2) (variable tier) is supported
    // post-N6: the new column is an empty (offsets, ~var) pair and its
    // existing rows read back as NULL. A variable REWRITE target (the
    // retype cases above) is supported since N7.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        let mut final_schema = two_col(col_with("n", ColumnType::Long, None));
        final_schema.push(col_numeric("amount", "numeric(100,2)"));
        let res = apply(&engine, final_schema, vec![AlterOp::AddColumn { id: 3 }]);
        assert!(res.is_ok(), "add numeric(100,2): {res:?}");
        assert_eq!(
            value_rows(&engine, "SELECT amount FROM t"),
            vec![vec![Value::Null]]
        );
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![Value::Long(1)]]
        );
    }
    // Disk: retype to a fixed-tier numeric materialises (task N3):
    // LONG -> numeric(10,2) converts in place, and ADD COLUMN on
    // the F16 tier fills its numeric default over existing rows.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        apply(
            &engine,
            two_col(col_numeric("n", "numeric(10,2)")),
            vec![retype_op(2, None)],
        )
        .expect("fixed-tier numeric retype applies");
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![Value::Numeric(Decimal::parse("1.00").unwrap())]]
        );
        let mut final_schema = two_col(col_numeric("n", "numeric(10,2)"));
        let mut amount = col_numeric("amount", "numeric(20,2)");
        amount.default = Some(ColumnDefault::Numeric(
            Decimal::parse("2.50").expect("default decimal"),
        ));
        final_schema.push(amount);
        engine
            .apply_log_record(&alter_record(
                2,
                final_schema,
                vec![AlterOp::AddColumn { id: 3 }],
            ))
            .expect("add F16 numeric column with default");
        assert_eq!(
            value_rows(&engine, "SELECT amount FROM t"),
            vec![vec![Value::Numeric(Decimal::parse("2.50").unwrap())]]
        );
        // Omission-fill on the mem/disk insert path takes the default.
        ok(
            &engine,
            "INSERT INTO t (ts, n) VALUES ('2026-12-11 11:00:00', 5)",
        );
        assert_eq!(
            value_rows(&engine, "SELECT amount FROM t ORDER BY ts DESC LIMIT 1"),
            vec![vec![Value::Numeric(Decimal::parse("2.50").unwrap())]]
        );
    }
    // Mem: fixed-tier numeric retype + ADD COLUMN execute too.
    {
        let engine = Engine::in_memory();
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 7)");
        engine
            .apply_log_record(&alter_record(
                1,
                two_col(col_numeric("n", "numeric(10,2)")),
                vec![retype_op(2, None)],
            ))
            .expect("mem fixed-tier numeric retype applies");
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![Value::Numeric(Decimal::parse("7.00").unwrap())]]
        );
        let mut final_schema = two_col(col_numeric("n", "numeric(10,2)"));
        let mut amount = col_numeric("amount", "numeric(20,2)");
        amount.default = Some(ColumnDefault::Numeric(
            Decimal::parse("3.25").expect("default decimal"),
        ));
        final_schema.push(amount);
        engine
            .apply_log_record(&alter_record(
                2,
                final_schema,
                vec![AlterOp::AddColumn { id: 3 }],
            ))
            .expect("mem add F16 numeric column with default");
        assert_eq!(
            value_rows(&engine, "SELECT amount FROM t"),
            vec![vec![Value::Numeric(Decimal::parse("3.25").unwrap())]]
        );
    }
    // Mem: retype to unconstrained numeric, and ADD numeric(39,0).
    {
        let engine = Engine::in_memory();
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        let res = apply(
            &engine,
            two_col(col_numeric("n", "numeric")),
            vec![retype_op(2, None)],
        );
        assert!(res.is_ok(), "mem unconstrained numeric retype: {res:?}");
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![n7_num("1")]]
        );

        let mut final_schema = two_col(col_numeric("n", "numeric"));
        final_schema.push(col_numeric("amount", "numeric(39,0)"));
        // The unconstrained retype above now succeeds, so the catalog is
        // at version 2 and this ADD must expect version 2.
        let res = engine.apply_log_record(&alter_record(
            2,
            final_schema,
            vec![AlterOp::AddColumn { id: 3 }],
        ));
        assert!(res.is_ok(), "mem add numeric(39,0): {res:?}");
        assert_eq!(
            value_rows(&engine, "SELECT amount FROM t"),
            vec![vec![Value::Null]]
        );
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![n7_num("1")]]
        );
    }
}
