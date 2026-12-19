//! PostgreSQL-style `UPDATE` over the library API (standalone disk and
//! in-memory backends), per the UPDATE design notes: snapshot semantics
//! (SET sees the old row, rows inserted mid-statement are untouched),
//! atomic aborts on type/overflow errors, `RETURNING` post-images, and
//! updates over sealed/clustered/compressed partitions.

use std::path::Path;

use esuyo_tsdb::{Date, Engine, QueryResult, ResultSet, Uuid, Value};

fn open(dir: &Path) -> Engine {
    Engine::open(dir).expect("open standalone engine")
}

fn ok(e: &Engine, sql: &str) -> QueryResult {
    e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn rows(e: &Engine, sql: &str) -> ResultSet {
    match ok(e, sql) {
        QueryResult::Rows(rs) => rs,
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn command(e: &Engine, sql: &str) -> (String, u64) {
    match ok(e, sql) {
        QueryResult::Command { tag, rows_affected } => (tag, rows_affected),
        other => panic!("{sql}: expected command, got {other:?}"),
    }
}

/// Deterministic text form (`NULL` for SQL NULL) for result comparison.
fn text(rs: &ResultSet) -> Vec<Vec<String>> {
    rs.to_text_rows()
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|v| v.unwrap_or_else(|| "NULL".to_string()))
                .collect()
        })
        .collect()
}

fn text_of(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    text(&rows(e, sql))
}

fn err_of(e: &Engine, sql: &str) -> String {
    match e.execute(sql) {
        Err(err) => err.to_string(),
        Ok(other) => panic!("{sql}: expected error, got {other:?}"),
    }
}

const CREATE: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a LONG, b LONG, px DOUBLE)";

fn seed(e: &Engine) {
    ok(e, CREATE);
    ok(
        e,
        "INSERT INTO t VALUES \
         ('2026-12-11 10:00:00', 'A', 1, 10, 1.5), \
         ('2026-12-11 11:00:00', 'B', 2, 20, 2.5), \
         ('2026-12-12 10:00:00', 'A', 3, 30, 3.5), \
         ('2026-12-12 11:00:00', 'C', 4, 40, 4.5)",
    );
}

/// The shared happy-path scenario, run verbatim on both backends.
fn basic_shapes(e: &Engine) {
    seed(e);

    // SET expressions read the OLD row image: a=b, b=a swaps.
    let rs = rows(
        e,
        "UPDATE t SET b = a, a = b WHERE sym = 'A' RETURNING sym, a, b, px",
    );
    assert_eq!(rs.column_names, vec!["sym", "a", "b", "px"]);
    assert_eq!(
        text(&rs),
        vec![vec!["A", "10", "1", "1.5"], vec!["A", "30", "3", "3.5"],],
        "RETURNING is the post-update image, in physical order"
    );
    assert_eq!(
        text_of(e, "SELECT a, b FROM t WHERE sym = 'A' ORDER BY ts"),
        vec![vec!["10", "1"], vec!["30", "3"]]
    );

    // Plain UPDATE tag counts matched rows; unmatched rows are untouched.
    assert_eq!(
        command(e, "UPDATE t SET px = px + 100 WHERE b >= 3"),
        ("UPDATE".into(), 3)
    );
    assert_eq!(
        text_of(e, "SELECT sym, px FROM t ORDER BY ts"),
        vec![
            vec!["A", "1.5"],
            vec!["B", "102.5"],
            vec!["A", "103.5"],
            vec!["C", "104.5"],
        ]
    );

    // Zero matches: `UPDATE 0`, and RETURNING is empty but typed.
    assert_eq!(
        command(e, "UPDATE t SET a = 0 WHERE a > 1000"),
        ("UPDATE".into(), 0)
    );
    let empty = rows(e, "UPDATE t SET a = 0 WHERE a > 1000 RETURNING a, px");
    assert_eq!(empty.column_names, vec!["a", "px"]);
    assert!(empty.rows().is_empty());

    // Only the designated timestamp is protected; symbol/double targets work.
    assert_eq!(
        command(e, "UPDATE t SET sym = 'Z', px = 0.25 WHERE sym = 'B'"),
        ("UPDATE".into(), 1)
    );
    assert_eq!(
        text_of(e, "SELECT sym, px FROM t WHERE a = 2"),
        vec![vec!["Z", "0.25"]]
    );
}

#[test]
fn standalone_disk_basic_update() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    basic_shapes(&e);
    // The overlay is durable: a fresh engine sees the same image.
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT sym, a, b FROM t ORDER BY ts"),
        vec![
            vec!["A", "10", "1"],
            vec!["Z", "2", "20"],
            vec!["A", "30", "3"],
            vec!["C", "4", "40"],
        ]
    );
}

#[test]
fn in_memory_basic_update() {
    let e = Engine::in_memory();
    basic_shapes(&e);
}

#[test]
fn designated_timestamp_and_duplicate_set_rejected() {
    for e in [open(&tempdir_path()), Engine::in_memory()] {
        seed(&e);
        let err = err_of(&e, "UPDATE t SET ts = ts WHERE sym = 'A'");
        assert!(
            err.contains("designated timestamp"),
            "clear designated-ts error, got: {err}"
        );
        let err = err_of(&e, "UPDATE t SET a = 1, a = 2");
        assert!(
            err.contains("multiple assignments"),
            "duplicate SET rejected: {err}"
        );
        // Rejections are at plan time: nothing changed.
        assert_eq!(
            text_of(&e, "SELECT a FROM t ORDER BY ts"),
            vec![vec!["1"], vec!["2"], vec!["3"], vec!["4"]]
        );
    }
}

// A tiny helper so the rejection test can run the identical scenario on a
// disk engine without threading a TempDir through the loop.
fn tempdir_path() -> std::path::PathBuf {
    // Leak the tempdir on purpose: the engine owns the path for the test's
    // duration and the OS reclaims it later. Each call gets a fresh dir.
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().to_path_buf();
    std::mem::forget(dir);
    path
}

#[test]
fn overflow_aborts_atomically() {
    for e in [open(&tempdir_path()), Engine::in_memory()] {
        ok(&e, "CREATE TABLE ov (ts TIMESTAMP, s SMALLINT, n LONG)");
        ok(
            &e,
            "INSERT INTO ov VALUES ('2026-12-11 10:00:00', 1, 10), \
             ('2026-12-11 11:00:00', 32767, 20)",
        );
        // Row 1 computes fine (1+1); row 2 overflows SMALLINT. The whole
        // statement must abort with no row changed.
        let err = err_of(&e, "UPDATE ov SET s = s + 1");
        assert!(!err.is_empty());
        assert_eq!(
            text_of(&e, "SELECT s, n FROM ov ORDER BY ts"),
            vec![vec!["1", "10"], vec!["32767", "20"]],
            "overflow must publish nothing"
        );
        // A type error mid-statement is likewise all-or-nothing.
        let _ = err_of(&e, "UPDATE ov SET n = 'not-a-number' WHERE n = 10");
        assert_eq!(
            text_of(&e, "SELECT s, n FROM ov ORDER BY ts"),
            vec![vec!["1", "10"], vec!["32767", "20"]]
        );
    }
}

#[test]
fn null_bool_decimal_uuid_and_symbol_roundtrip() {
    const A: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    const B: &str = "b1eebc99-9c0b-4ef8-bb6d-6bb9bd380a22";
    for e in [open(&tempdir_path()), Engine::in_memory()] {
        ok(
            &e,
            "CREATE TABLE ty (ts TIMESTAMP, sym SYMBOL, amt NUMERIC(10,2), flag BOOLEAN, id UUID)",
        );
        ok(
            &e,
            &format!(
                "INSERT INTO ty VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.25, true, '{A}'::uuid), \
                 ('2026-12-11 11:00:00', 'B', 2.50, false, '{B}'::uuid)"
            ),
        );

        // R10: BOOLEAN NULL is now a valid stored value; an UPDATE to NULL
        // succeeds and the column reads back as NULL.
        assert_eq!(
            command(&e, "UPDATE ty SET flag = NULL WHERE sym = 'A'"),
            ("UPDATE".into(), 1)
        );
        assert_eq!(
            text_of(&e, "SELECT flag FROM ty WHERE sym = 'A'"),
            vec![vec!["NULL"]]
        );

        // Decimal arithmetic, boolean flip, uuid retarget and NULL writes.
        assert_eq!(
            command(
                &e,
                &format!(
                    "UPDATE ty SET amt = amt + 1.25, flag = false, id = '{B}'::uuid \
                     WHERE sym = 'A'"
                )
            ),
            ("UPDATE".into(), 1)
        );
        assert_eq!(
            command(&e, "UPDATE ty SET amt = NULL, sym = NULL WHERE sym = 'B'"),
            ("UPDATE".into(), 1)
        );

        let rs = rows(&e, "SELECT sym, amt, flag, id FROM ty ORDER BY ts");
        assert_eq!(rs.rows()[0][0], Value::Text("A".into()));
        assert_eq!(rs.rows()[0][2], Value::Bool(false));
        assert_eq!(
            rs.rows()[0][3],
            Value::Uuid(Uuid::parse(B).expect("uuid B"))
        );
        assert_eq!(rs.rows()[1][0], Value::Null);
        assert_eq!(rs.rows()[1][1], Value::Null);
        assert_eq!(rs.rows()[1][2], Value::Bool(false));
        assert_eq!(
            rs.rows()[1][3],
            Value::Uuid(Uuid::parse(B).expect("uuid B"))
        );
        // Decimal scale survives the patch (1.25 + 1.25 = 2.50 at scale 2).
        match &rs.rows()[0][1] {
            Value::Numeric(d) => assert_eq!(d.to_string(), "2.50"),
            other => panic!("expected numeric amt, got {other:?}"),
        }
    }
}

#[test]
fn sealed_clustered_update_and_query_shapes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    ok(
        &e,
        "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
    );
    ok(
        &e,
        "INSERT INTO c VALUES \
         ('2026-12-11 10:00:00', 'A', 1.0, 1), \
         ('2026-12-11 10:01:00', 'B', 2.0, 2), \
         ('2026-12-11 10:02:00', 'A', 3.0, 3), \
         ('2026-12-12 10:00:00', 'A', 4.0, 4)",
    );
    ok(&e, "SEAL TABLE c FOR DATE '2026-12-11'");
    ok(&e, "CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)");
    ok(
        &e,
        "INSERT INTO q VALUES ('2026-12-11 10:01:30', 'A', 42.0)",
    );

    // Patch sealed, clustered rows (including the clustering symbol column).
    assert_eq!(
        command(&e, "UPDATE c SET px = px * 10 WHERE n <= 3"),
        ("UPDATE".into(), 3)
    );
    assert_eq!(
        text_of(&e, "SELECT sym, SUM(px) FROM c GROUP BY sym ORDER BY sym"),
        vec![vec!["A", "44"], vec!["B", "20"]]
    );
    assert_eq!(
        text_of(
            &e,
            "SELECT ts, SUM(px) FROM c WHERE ts < '2026-12-12' SAMPLE BY 1h ORDER BY ts"
        ),
        vec![vec!["2026-12-11 10:00:00", "60"]]
    );
    assert_eq!(
        text_of(
            &e,
            "SELECT sym, px FROM c LATEST ON ts PARTITION BY sym ORDER BY sym"
        ),
        vec![vec!["A", "4"], vec!["B", "20"]]
    );
    // ASOF reads the patched left image.
    assert_eq!(
        text_of(
            &e,
            "SELECT t.n, t.px, q.bid FROM c t ASOF JOIN q ON (t.sym = q.sym) ORDER BY t.ts"
        ),
        vec![
            vec!["1", "10", "NULL"],
            vec!["2", "20", "NULL"],
            vec!["3", "30", "42"],
            vec!["4", "4", "42"],
        ]
    );

    // Updating the clustering column itself: parted/grouped paths must not
    // serve stale symbol slices.
    assert_eq!(
        command(&e, "UPDATE c SET sym = 'Z' WHERE n = 1"),
        ("UPDATE".into(), 1)
    );
    assert_eq!(
        text_of(
            &e,
            "SELECT sym, COUNT(*), SUM(px) FROM c GROUP BY sym ORDER BY sym"
        ),
        vec![
            vec!["A", "2", "34"],
            vec!["B", "1", "20"],
            vec!["Z", "1", "10"],
        ]
    );

    // Re-sealing bakes the overlay: values survive and the pointer is gone.
    ok(&e, "SEAL TABLE c FOR DATE '2026-12-11'");
    assert_eq!(
        text_of(&e, "SELECT sym, px FROM c WHERE n = 1"),
        vec![vec!["Z", "10"]]
    );
    let part_root = dir.path().join("2026.12.11").join("c");
    assert!(
        !part_root.join(".updated").exists(),
        "seal must GC the baked UPDATE pointer"
    );
}

#[test]
fn compressed_partition_update() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    ok(
        &e,
        "INSERT INTO t VALUES \
         ('2026-12-11 10:00:00', 'A', 1.0, 1), \
         ('2026-12-11 10:01:00', 'B', 2.0, 2), \
         ('2026-12-11 10:02:00', 'A', 3.0, 3)",
    );
    e.close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&e, "COMPRESS TABLE t FOR DATE '2026-12-11'");

    assert_eq!(
        command(&e, "UPDATE t SET px = px + 100 WHERE sym = 'A'"),
        ("UPDATE".into(), 2)
    );
    assert_eq!(
        text_of(&e, "SELECT sym, px, n FROM t ORDER BY ts"),
        vec![
            vec!["A", "101", "1"],
            vec!["B", "2", "2"],
            vec!["A", "103", "3"],
        ]
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT SUM(px) FROM t WHERE sym = 'A'"),
        vec![vec!["204"]]
    );

    // Already-compressed is an idempotent no-op (the overlay stays on top
    // of the compressed generation; VACUUM is the bake path for it).
    assert_eq!(
        command(&e, "COMPRESS TABLE t FOR DATE '2026-12-11'"),
        ("COMPRESS TABLE".into(), 0)
    );
    assert_eq!(
        text_of(&e, "SELECT SUM(px) FROM t WHERE sym = 'A'"),
        vec![vec!["204"]]
    );
    // VACUUM over the compressed+updated partition bakes the overlay.
    assert_eq!(
        command(&e, "VACUUM TABLE t FOR DATE '2026-12-11'"),
        ("VACUUM".into(), 0)
    );
    assert_eq!(
        text_of(&e, "SELECT SUM(px) FROM t WHERE sym = 'A'"),
        vec![vec!["204"]]
    );
    let part_root = dir.path().join("2026.12.11").join("t");
    assert!(
        !part_root.join(".updated").exists(),
        "vacuum must GC the baked UPDATE pointer"
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT sym, px, n FROM t ORDER BY ts"),
        vec![
            vec!["A", "101", "1"],
            vec!["B", "2", "2"],
            vec!["A", "103", "3"],
        ]
    );
}

#[test]
fn compress_bakes_live_overlay_on_raw_partition() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    // Unclustered table: SEAL is impossible, so COMPRESS itself must be
    // the way forward from a live overlay (UPDATE design §4.5).
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)");
    ok(
        &e,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.0), \
         ('2026-12-11 10:01:00', 'B', 2.0)",
    );
    e.close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    assert_eq!(
        command(&e, "UPDATE t SET px = 99 WHERE sym = 'A'"),
        ("UPDATE".into(), 1)
    );
    assert_eq!(
        command(&e, "COMPRESS TABLE t FOR DATE '2026-12-11'"),
        ("COMPRESS TABLE".into(), 1),
        "compress bakes the live overlay instead of refusing"
    );
    assert_eq!(
        text_of(&e, "SELECT px FROM t WHERE sym = 'A'"),
        vec![vec!["99"]]
    );
    let part_root = dir.path().join("2026.12.11").join("t");
    assert!(
        !part_root.join(".updated").exists(),
        "compress must GC the baked UPDATE pointer"
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT sym, px FROM t ORDER BY ts"),
        vec![vec!["A", "99"], vec!["B", "2"]]
    );
}

#[test]
fn compress_bake_with_patched_cluster_column_groupby_correct() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    ok(
        &e,
        "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    ok(
        &e,
        "INSERT INTO c VALUES ('2026-12-11 10:00:00', 'A', 1.0), \
         ('2026-12-11 10:01:00', 'B', 2.0), ('2026-12-11 10:02:00', 'A', 3.0)",
    );
    // Seal day 11 (builds the parted index over the raw symbols), make
    // day 12 the newest open day, then patch the CLUSTER column on the
    // sealed day: the persisted parted/gidx indexes are now stale.
    ok(&e, "SEAL TABLE c FOR DATE '2026-12-11'");
    ok(
        &e,
        "INSERT INTO c VALUES ('2026-12-12 10:00:00', 'A', 10.0)",
    );
    assert_eq!(
        command(&e, "UPDATE c SET sym = 'Z' WHERE px = 1.0"),
        ("UPDATE".into(), 1)
    );
    // COMPRESS auto-closes the older day 11 and bakes the overlay; the
    // stale parted index over the patched cluster column must not be
    // carried into the compressed generation.
    assert_eq!(
        command(&e, "COMPRESS TABLE c FOR DATE '2026-12-11'"),
        ("COMPRESS TABLE".into(), 1)
    );
    assert_eq!(
        text_of(
            &e,
            "SELECT sym, COUNT(*), SUM(px) FROM c WHERE ts < '2026-12-12' \
             GROUP BY sym ORDER BY sym"
        ),
        vec![
            vec!["A", "1", "3"],
            vec!["B", "1", "2"],
            vec!["Z", "1", "1"]
        ]
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(
            &e,
            "SELECT sym, COUNT(*), SUM(px) FROM c WHERE ts < '2026-12-12' \
             GROUP BY sym ORDER BY sym"
        ),
        vec![
            vec!["A", "1", "3"],
            vec!["B", "1", "2"],
            vec!["Z", "1", "1"]
        ],
        "patched cluster column must not resurrect a stale parted index after compress"
    );
}

#[test]
fn update_survives_offline_backup_restore() {
    use esuyo_tsdb::ops::{backup_data_dir, restore_backup};

    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    {
        let e = Engine::open(&data).expect("open");
        seed(&e);
        assert_eq!(
            command(&e, "UPDATE t SET px = px * 2 WHERE sym = 'A'"),
            ("UPDATE".into(), 2)
        );
    }
    let backup = tmp.path().join("backup");
    backup_data_dir(&data, &backup).expect("backup");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore");

    let e = Engine::open(&restored).expect("open restored");
    assert_eq!(
        text_of(&e, "SELECT sym, px FROM t ORDER BY ts"),
        vec![
            vec!["A", "3"],
            vec!["B", "2.5"],
            vec!["A", "7"],
            vec!["C", "4.5"],
        ],
        "restored tree must carry the UPDATE overlay"
    );
}
