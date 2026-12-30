//! Adversarial combination review for the merged UPDATE overlay,
//! VACUUM, COMPRESS TABLE and DELETE scan-scheduling changes:
//! patched cluster column across every accelerated read shape and
//! across VACUUM's bake, DELETE RETURNING over patched values,
//! secondary-timestamp patches, ALTER refusal atomicity when only a
//! later partition is patched, UPDATE against an open in-place COPY
//! tail (commit and abort), UPDATE racing VACUUM/COMPRESS builds,
//! and a replication snapshot cut over a live overlay.

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::{Engine, QueryResult, ResultSet};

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

/// Sealed, symbol-clustered table `c` on 2026-12-11 with rows
/// (n, sym, px) = (1,A,1) (2,B,2) (3,A,3) (4,B,4); `q` is the
/// ASOF/WINDOW right side with early quotes for A and Z.
fn seed_sealed_clustered(e: &Engine) {
    ok(
        e,
        "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
    );
    ok(
        e,
        "INSERT INTO c VALUES \
         ('2026-12-11 10:00:00', 'A', 1.0, 1), \
         ('2026-12-11 10:01:00', 'B', 2.0, 2), \
         ('2026-12-11 10:02:00', 'A', 3.0, 3), \
         ('2026-12-11 10:03:00', 'B', 4.0, 4)",
    );
    ok(e, "SEAL TABLE c FOR DATE '2026-12-11'");
    ok(e, "CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)");
    ok(
        e,
        "INSERT INTO q VALUES \
         ('2026-12-11 09:59:00', 'A', 42.0), \
         ('2026-12-11 09:59:00', 'Z', 43.0)",
    );
}

/// The full accelerated-shape battery over the sealed clustered
/// table after row n=1's cluster column is patched A -> Z. Every
/// answer must equal the patched logical image; the persisted
/// parted index (built over raw A/B at seal time) must never serve
/// a stale slice.
fn assert_patched_cluster_image(e: &Engine, expect_broken_row_gone: bool) {
    let (a_rows, all_n): (Vec<Vec<String>>, Vec<Vec<String>>) = if expect_broken_row_gone {
        (
            vec![vec!["3".to_string()]],
            vec![
                vec!["1".to_string()],
                vec!["2".to_string()],
                vec!["3".to_string()],
            ],
        )
    } else {
        (
            vec![vec!["3".to_string()]],
            vec![
                vec!["1".to_string()],
                vec!["2".to_string()],
                vec!["3".to_string()],
                vec!["4".to_string()],
            ],
        )
    };
    assert_eq!(
        text_of(e, "SELECT n FROM c WHERE sym = 'Z' ORDER BY ts"),
        vec![vec!["1".to_string()]],
        "parted predicate on patched cluster column"
    );
    assert_eq!(
        text_of(e, "SELECT n FROM c WHERE sym = 'A' ORDER BY ts"),
        a_rows,
        "patched row must leave the A slice"
    );
    let mut grouped = vec![
        vec!["A".to_string(), "1".to_string(), "3".to_string()],
        vec![
            "B".to_string(),
            if expect_broken_row_gone { "1" } else { "2" }.to_string(),
            if expect_broken_row_gone { "2" } else { "6" }.to_string(),
        ],
        vec!["Z".to_string(), "1".to_string(), "1".to_string()],
    ];
    grouped.sort();
    assert_eq!(
        text_of(
            e,
            "SELECT sym, COUNT(*), SUM(px) FROM c GROUP BY sym ORDER BY sym"
        ),
        grouped,
        "GROUP BY over patched cluster column"
    );
    let mut latest = vec![
        vec!["A".to_string(), "3".to_string()],
        vec![
            "B".to_string(),
            if expect_broken_row_gone { "2" } else { "4" }.to_string(),
        ],
        vec!["Z".to_string(), "1".to_string()],
    ];
    latest.sort();
    assert_eq!(
        text_of(
            e,
            "SELECT sym, px FROM c LATEST ON ts PARTITION BY sym ORDER BY sym"
        ),
        latest,
        "LATEST ON over patched cluster column"
    );
    assert_eq!(
        text_of(
            e,
            "SELECT sym, px FROM c LATEST ON ts PARTITION BY sym WHERE sym = 'Z' ORDER BY sym"
        ),
        vec![vec!["Z".to_string(), "1".to_string()]],
        "symbol-restricted LATEST ON over patched cluster column"
    );
    // Parted SAMPLE BY (per-symbol buckets in one hour bucket).
    let mut sample = vec![
        vec![
            "2026-12-11 10:00:00".to_string(),
            "A".to_string(),
            "1".to_string(),
            "3".to_string(),
        ],
        vec![
            "2026-12-11 10:00:00".to_string(),
            "B".to_string(),
            if expect_broken_row_gone { "1" } else { "2" }.to_string(),
            if expect_broken_row_gone { "2" } else { "6" }.to_string(),
        ],
        vec![
            "2026-12-11 10:00:00".to_string(),
            "Z".to_string(),
            "1".to_string(),
            "1".to_string(),
        ],
    ];
    sample.sort();
    assert_eq!(
        text_of(
            e,
            "SELECT ts, sym, COUNT(*), SUM(px) FROM c SAMPLE BY 1h ORDER BY ts, sym"
        ),
        sample,
        "parted SAMPLE BY over patched cluster column"
    );
    // ASOF must match the patched left symbol (Z row sees bid 43).
    assert_eq!(
        text_of(
            e,
            "SELECT t.n, t.sym, q.bid FROM c t ASOF JOIN q ON (t.sym = q.sym) ORDER BY t.ts"
        ),
        if expect_broken_row_gone {
            vec![
                vec!["1".to_string(), "Z".to_string(), "43".to_string()],
                vec!["2".to_string(), "B".to_string(), "NULL".to_string()],
                vec!["3".to_string(), "A".to_string(), "42".to_string()],
            ]
        } else {
            vec![
                vec!["1".to_string(), "Z".to_string(), "43".to_string()],
                vec!["2".to_string(), "B".to_string(), "NULL".to_string()],
                vec!["3".to_string(), "A".to_string(), "42".to_string()],
                vec!["4".to_string(), "B".to_string(), "NULL".to_string()],
            ]
        },
        "ASOF over patched cluster column"
    );
    // WINDOW JOIN on the patched key.
    assert_eq!(
        text_of(
            e,
            "SELECT t.n, COUNT(q.bid), SUM(q.bid) FROM c t WINDOW JOIN q ON (t.sym = q.sym) \
             RANGE BETWEEN 1h PRECEDING AND 1h FOLLOWING WJ ORDER BY t.n"
        ),
        if expect_broken_row_gone {
            vec![
                vec!["1".to_string(), "1".to_string(), "43".to_string()],
                vec!["2".to_string(), "0".to_string(), "NULL".to_string()],
                vec!["3".to_string(), "1".to_string(), "42".to_string()],
            ]
        } else {
            vec![
                vec!["1".to_string(), "1".to_string(), "43".to_string()],
                vec!["2".to_string(), "0".to_string(), "NULL".to_string()],
                vec!["3".to_string(), "1".to_string(), "42".to_string()],
                vec!["4".to_string(), "0".to_string(), "NULL".to_string()],
            ]
        },
        "WINDOW JOIN over patched cluster column"
    );
    // ORDER BY ts LIMIT (Top-K over slices / generic sort).
    assert_eq!(
        text_of(e, "SELECT sym, px FROM c ORDER BY ts ASC LIMIT 1"),
        vec![vec!["Z".to_string(), "1".to_string()]],
        "Top-K ASC over patched cluster column"
    );
    assert_eq!(
        text_of(e, "SELECT n FROM c ORDER BY ts"),
        all_n,
        "full scan row set"
    );
}

#[test]
fn patched_symbol_sealed_all_read_shapes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    seed_sealed_clustered(&e);
    assert_eq!(
        command(&e, "UPDATE c SET sym = 'Z' WHERE n = 1"),
        ("UPDATE".to_string(), 1)
    );
    assert_patched_cluster_image(&e, false);
    // Re-SEAL bakes the overlay into a freshly clustered body; the
    // same battery must stay exact against the new parted index.
    ok(&e, "SEAL TABLE c FOR DATE '2026-12-11'");
    assert_patched_cluster_image(&e, false);
}

#[test]
fn vacuum_after_cluster_patch_bakes_correct_parted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    seed_sealed_clustered(&e);
    assert_eq!(
        command(&e, "UPDATE c SET sym = 'Z' WHERE n = 1"),
        ("UPDATE".to_string(), 1)
    );
    assert_eq!(
        command(&e, "DELETE FROM c WHERE n = 4"),
        ("DELETE".to_string(), 1)
    );
    // VACUUM rewrites the sealed generation: it must bake the
    // patched symbol AND publish a parted index (or none) that
    // still describes the baked symbol slices.
    ok(&e, "VACUUM TABLE c FOR DATE '2026-12-11'");
    assert_patched_cluster_image(&e, true);
    drop(e);
    let e = open(dir.path());
    assert_patched_cluster_image(&e, true);
}

#[test]
fn delete_returning_over_patched_values() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    seed_sealed_clustered(&e);
    ok(&e, "UPDATE c SET sym = 'Z', px = px * 10 WHERE n = 1");
    ok(&e, "UPDATE c SET px = 999 WHERE n = 3");
    // DELETE's predicate and RETURNING both read the patched image.
    assert_eq!(
        text(&rows(
            &e,
            "DELETE FROM c WHERE sym = 'Z' RETURNING sym, px, n"
        )),
        vec![vec!["Z".to_string(), "10".to_string(), "1".to_string()]]
    );
    assert_eq!(
        text(&rows(&e, "DELETE FROM c WHERE px = 999 RETURNING n, px")),
        vec![vec!["3".to_string(), "999".to_string()]]
    );
    assert_eq!(
        text_of(&e, "SELECT n FROM c ORDER BY n"),
        vec![vec!["2".to_string()], vec!["4".to_string()]],
        "only unpatched survivors remain"
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT n, px FROM c ORDER BY n"),
        vec![
            vec!["2".to_string(), "2".to_string()],
            vec!["4".to_string(), "4".to_string()]
        ]
    );
}

#[test]
fn patched_secondary_timestamp_read_shapes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, lts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    ok(
        &e,
        "INSERT INTO t VALUES \
         ('2026-12-11 10:00:00', '2026-12-11 10:00:00', 'A', 1.0, 1), \
         ('2026-12-11 10:01:00', '2026-12-11 10:01:00', 'B', 2.0, 2), \
         ('2026-12-11 10:02:00', '2026-12-11 10:02:00', 'A', 3.0, 3), \
         ('2026-12-11 10:03:00', '2026-12-11 10:03:00', 'A', 4.0, 4)",
    );
    ok(&e, "CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)");
    ok(&e, "INSERT INTO q VALUES ('2026-12-11 08:00:00', 'A', 7.0)");
    // Move row 4's secondary timestamp to the front: storage order
    // is no longer lts-sorted, so any sorted-range shortcut must
    // recompute over the patched slice.
    assert_eq!(
        command(&e, "UPDATE t SET lts = '2026-12-11 09:00:00' WHERE n = 4"),
        ("UPDATE".to_string(), 1)
    );
    assert_eq!(
        text_of(
            &e,
            "SELECT n FROM t WHERE lts < '2026-12-11 10:00:30' ORDER BY n"
        ),
        vec![vec!["1".to_string()], vec!["4".to_string()]],
        "range over patched secondary ts must not binary-search stale order"
    );
    assert_eq!(
        text_of(&e, "SELECT n FROM t ORDER BY lts ASC LIMIT 1"),
        vec![vec!["4".to_string()]]
    );
    assert_eq!(
        text_of(&e, "SELECT n, lts FROM t ORDER BY lts, n"),
        vec![
            vec!["4".to_string(), "2026-12-11 09:00:00".to_string()],
            vec!["1".to_string(), "2026-12-11 10:00:00".to_string()],
            vec!["2".to_string(), "2026-12-11 10:01:00".to_string()],
            vec!["3".to_string(), "2026-12-11 10:02:00".to_string()],
        ]
    );
    // WINDOW JOIN with TIME on the patched column: only row 4
    // (lts 09:00) has the 08:00 quote inside [lts-1h, lts+1h].
    assert_eq!(
        text_of(
            &e,
            "SELECT t.n, COUNT(q.bid), SUM(q.bid) FROM t t WINDOW JOIN q ON (t.sym = q.sym) \
             TIME (t.lts, q.ts) RANGE BETWEEN 1h PRECEDING AND 1h FOLLOWING WJ1 ORDER BY t.n"
        ),
        vec![
            vec!["1".to_string(), "0".to_string(), "NULL".to_string()],
            vec!["2".to_string(), "0".to_string(), "NULL".to_string()],
            vec!["3".to_string(), "0".to_string(), "NULL".to_string()],
            vec!["4".to_string(), "1".to_string(), "7".to_string()],
        ],
        "window join over patched secondary ts"
    );
}

#[test]
fn alter_over_patched_column_second_partition_refuses_atomically() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a LONG, b LONG)",
    );
    ok(
        &e,
        "INSERT INTO t VALUES \
         ('2026-12-11 10:00:00', 'A', 1, 10), \
         ('2026-12-11 10:01:00', 'B', 2, 20), \
         ('2026-12-12 10:00:00', 'A', 3, 30), \
         ('2026-12-12 10:01:00', 'C', 4, 40)",
    );
    // Only the SECOND partition (2026-12-12) carries a patch.
    ok(&e, "UPDATE t SET b = b + 1000 WHERE a >= 3");
    let expect_intact = |e: &Engine| {
        assert_eq!(
            text_of(e, "SELECT a, b FROM t ORDER BY a"),
            vec![
                vec!["1".to_string(), "10".to_string()],
                vec!["2".to_string(), "20".to_string()],
                vec!["3".to_string(), "1030".to_string()],
                vec!["4".to_string(), "1040".to_string()],
            ]
        );
    };
    let err = err_of(&e, "ALTER TABLE t DROP COLUMN b");
    assert!(
        err.contains("patched"),
        "DROP of patched column must refuse, got: {err}"
    );
    expect_intact(&e);
    let err = err_of(&e, "ALTER TABLE t RENAME COLUMN b TO bb");
    assert!(
        err.contains("patched"),
        "RENAME of patched column must refuse, got: {err}"
    );
    expect_intact(&e);
    drop(e);
    let e = open(dir.path());
    expect_intact(&e);
}

#[test]
fn update_then_compress_then_delete_returning() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    seed_sealed_clustered(&e);
    // Day 12 makes day 11 compressible by SQL COMPRESS auto-close.
    ok(
        &e,
        "INSERT INTO c VALUES ('2026-12-12 10:00:00', 'A', 9.0, 9)",
    );
    assert_eq!(
        command(&e, "COMPRESS TABLE c FOR DATE '2026-12-11'"),
        ("COMPRESS TABLE".to_string(), 1)
    );
    // Patch the compressed generation (cluster column + value),
    // then DELETE RETURNING over the patched image.
    assert_eq!(
        command(&e, "UPDATE c SET sym = 'Z', px = px + 100 WHERE n = 2"),
        ("UPDATE".to_string(), 1)
    );
    assert_eq!(
        text(&rows(
            &e,
            "DELETE FROM c WHERE sym = 'Z' RETURNING sym, px, n"
        )),
        vec![vec!["Z".to_string(), "102".to_string(), "2".to_string()]]
    );
    assert_eq!(
        text_of(&e, "SELECT n FROM c WHERE ts < '2026-12-12' ORDER BY n"),
        vec![
            vec!["1".to_string()],
            vec!["3".to_string()],
            vec!["4".to_string()]
        ]
    );
    // VACUUM bakes + GCs; the image must stay exact across reopen.
    ok(&e, "VACUUM TABLE c FOR DATE '2026-12-11'");
    assert_eq!(
        text_of(
            &e,
            "SELECT sym, px, n FROM c WHERE ts < '2026-12-12' ORDER BY n"
        ),
        vec![
            vec!["A".to_string(), "1".to_string(), "1".to_string()],
            vec!["A".to_string(), "3".to_string(), "3".to_string()],
            vec!["B".to_string(), "4".to_string(), "4".to_string()],
        ]
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT sym, COUNT(*), SUM(px) FROM c WHERE ts < '2026-12-12' GROUP BY sym ORDER BY sym"),
        vec![vec!["A".to_string(), "2".to_string(), "4".to_string()], vec!["B".to_string(), "1".to_string(), "4".to_string()]]
    );
}

#[test]
fn whole_partition_delete_then_update_and_insert_exact() {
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
    // Whole-partition tombstone (whole-mode bitmap).
    assert_eq!(
        command(&e, "DELETE FROM t WHERE ts < '2026-12-12'"),
        ("DELETE".to_string(), 3)
    );
    // UPDATE must match nothing (all rows dead) and publish nothing.
    assert_eq!(
        command(&e, "UPDATE t SET px = 99 WHERE n <= 3"),
        ("UPDATE".to_string(), 0)
    );
    // A fresh insert into the same partition must not be touched
    // by the whole-mode tombstone or any stale overlay bound.
    ok(
        &e,
        "INSERT INTO t VALUES ('2026-12-11 10:03:00', 'C', 4.0, 4)",
    );
    assert_eq!(
        text_of(&e, "SELECT sym, px, n FROM t"),
        vec![vec!["C".to_string(), "4".to_string(), "4".to_string()]]
    );
    assert_eq!(
        command(&e, "UPDATE t SET px = 44 WHERE n = 4"),
        ("UPDATE".to_string(), 1)
    );
    ok(&e, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert_eq!(
        text_of(&e, "SELECT sym, px, n FROM t"),
        vec![vec!["C".to_string(), "44".to_string(), "4".to_string()]]
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT sym, px, n FROM t"),
        vec![vec!["C".to_string(), "44".to_string(), "4".to_string()]],
        "whole-mode + overlay + vacuum image must survive restart"
    );
}

#[test]
fn patch_symbol_to_null_sealed_clustered() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    seed_sealed_clustered(&e);
    assert_eq!(
        command(&e, "UPDATE c SET sym = NULL WHERE n = 1"),
        ("UPDATE".to_string(), 1)
    );
    assert_eq!(
        text_of(&e, "SELECT n FROM c WHERE sym IS NULL ORDER BY n"),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        text_of(&e, "SELECT COUNT(*) FROM c WHERE sym = 'A'"),
        vec![vec!["1".to_string()]],
        "patched-to-NULL row must leave the A slice"
    );
    let mut grouped = text_of(&e, "SELECT sym, COUNT(*) FROM c GROUP BY sym");
    grouped.sort();
    assert_eq!(
        grouped,
        vec![
            vec!["A".to_string(), "1".to_string()],
            vec!["B".to_string(), "2".to_string()],
            vec!["NULL".to_string(), "1".to_string()],
        ]
    );
    // Vacuum bakes the NULL; every shape stays exact.
    ok(&e, "DELETE FROM c WHERE n = 4");
    ok(&e, "VACUUM TABLE c FOR DATE '2026-12-11'");
    assert_eq!(
        text_of(&e, "SELECT n FROM c WHERE sym IS NULL ORDER BY n"),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        text_of(&e, "SELECT COUNT(*) FROM c WHERE sym = 'B'"),
        vec![vec!["1".to_string()]]
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT n, px FROM c WHERE sym IS NULL ORDER BY n"),
        vec![vec!["1".to_string(), "1".to_string()]]
    );
}

#[test]
fn compress_then_patch_symbol_grouped_queries() {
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
         ('2026-12-11 10:02:00', 'A', 3.0, 3), \
         ('2026-12-12 10:00:00', 'A', 9.0, 9)",
    );
    assert_eq!(
        command(&e, "COMPRESS TABLE t FOR DATE '2026-12-11'"),
        ("COMPRESS TABLE".to_string(), 1)
    );
    // Overlay on the compressed generation: grouped-selection
    // paths must build over the patched decoded slice.
    assert_eq!(
        command(&e, "UPDATE t SET sym = 'Z' WHERE n = 1"),
        ("UPDATE".to_string(), 1)
    );
    assert_eq!(
        text_of(&e, "SELECT n FROM t WHERE sym = 'Z' AND ts < '2026-12-12'"),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        text_of(
            &e,
            "SELECT n FROM t WHERE sym = 'A' AND ts < '2026-12-12' ORDER BY n"
        ),
        vec![vec!["3".to_string()]]
    );
    assert_eq!(
        text_of(
            &e,
            "SELECT sym, COUNT(*), SUM(px) FROM t WHERE ts < '2026-12-12' GROUP BY sym ORDER BY sym"
        ),
        vec![
            vec!["A".to_string(), "1".to_string(), "3".to_string()],
            vec!["B".to_string(), "1".to_string(), "2".to_string()],
            vec!["Z".to_string(), "1".to_string(), "1".to_string()],
        ]
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT n FROM t WHERE sym = 'Z' AND ts < '2026-12-12'"),
        vec![vec!["1".to_string()]],
        "compressed-base overlay must shape grouped selections after restart"
    );
}

/// An UPDATE issued while a background vacuum build is parked must
/// settle against the vacuumed generation, not fail with a spurious
/// layout-change (SchemaChanged) error (parity with DELETE §9.5:
/// `execute_update` waits `bg_vacuum::wait_all_settled` before
/// pinning its snapshot, exactly like `execute_delete`).
#[cfg(feature = "fault-inject")]
/// Chained standalone UPDATEs: each successor must carry the
/// predecessor overlay verbatim for columns the new statement does
/// not assign (and for rows it does not match), including a NULL
/// symbol sentinel and variable-numeric records. Guards the
/// byte-level predecessor merge on the standalone path.
#[test]
fn standalone_successor_preserves_predecessor_cells() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, amt NUMERIC(40,4), n LONG)",
    );
    ok(
        &e,
        "INSERT INTO t VALUES \
         ('2026-12-11 10:00:00', 'A', 1.0, 1.2500, 1), \
         ('2026-12-11 10:01:00', 'B', 2.0, 2.5000, 2), \
         ('2026-12-11 10:02:00', 'C', 3.0, 3.7500, 3), \
         ('2026-12-11 10:03:00', 'D', 4.0, 4.0000, 4)",
    );
    // Predecessor overlay touching three different columns.
    assert_eq!(
        command(&e, "UPDATE t SET sym = 'Z' WHERE n = 1"),
        ("UPDATE".to_string(), 1)
    );
    assert_eq!(
        command(&e, "UPDATE t SET amt = amt + 10 WHERE n = 2"),
        ("UPDATE".to_string(), 1)
    );
    assert_eq!(
        command(&e, "UPDATE t SET sym = NULL WHERE n = 4"),
        ("UPDATE".to_string(), 1)
    );
    // Successors that do not assign sym/amt must preserve them.
    assert_eq!(
        command(&e, "UPDATE t SET px = 99 WHERE n = 2"),
        ("UPDATE".to_string(), 1)
    );
    assert_eq!(
        command(&e, "UPDATE t SET px = 88 WHERE n = 4"),
        ("UPDATE".to_string(), 1)
    );
    // Overwrite one variable-numeric cell; the others stay.
    assert_eq!(
        command(&e, "UPDATE t SET amt = NULL WHERE n = 2"),
        ("UPDATE".to_string(), 1)
    );
    let expect = |e: &Engine| {
        assert_eq!(
            text_of(e, "SELECT n, sym, px, amt FROM t ORDER BY n"),
            vec![
                vec![
                    "1".to_string(),
                    "Z".to_string(),
                    "1".to_string(),
                    "1.2500".to_string()
                ],
                vec![
                    "2".to_string(),
                    "B".to_string(),
                    "99".to_string(),
                    "NULL".to_string()
                ],
                vec![
                    "3".to_string(),
                    "C".to_string(),
                    "3".to_string(),
                    "3.7500".to_string()
                ],
                vec![
                    "4".to_string(),
                    "NULL".to_string(),
                    "88".to_string(),
                    "4.0000".to_string()
                ],
            ]
        );
    };
    expect(&e);
    drop(e);
    let e = open(dir.path());
    expect(&e);
}

#[test]
fn variable_numeric_patch_through_vacuum_and_compress() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, amt NUMERIC(40,4), n LONG)",
    );
    ok(
        &e,
        "INSERT INTO t VALUES \
         ('2026-12-11 10:00:00', 'A', 1.2500, 1), \
         ('2026-12-11 10:01:00', 'B', 2.5000, 2), \
         ('2026-12-11 10:02:00', 'A', 3.7500, 3), \
         ('2026-12-12 10:00:00', 'A', 9.0000, 9)",
    );
    assert_eq!(
        command(&e, "UPDATE t SET amt = amt + 10 WHERE n = 2"),
        ("UPDATE".to_string(), 1)
    );
    let expect = |e: &Engine| {
        assert_eq!(
            text_of(e, "SELECT n, amt FROM t WHERE ts < '2026-12-12' ORDER BY n"),
            vec![
                vec!["1".to_string(), "1.2500".to_string()],
                vec!["2".to_string(), "12.5000".to_string()],
                vec!["3".to_string(), "3.7500".to_string()],
            ]
        );
    };
    expect(&e);
    ok(&e, "VACUUM TABLE t FOR DATE '2026-12-11'");
    expect(&e);
    assert_eq!(
        command(&e, "COMPRESS TABLE t FOR DATE '2026-12-11'"),
        ("COMPRESS TABLE".to_string(), 1)
    );
    expect(&e);
    // Patch again on top of the compressed generation and bake
    // with a second vacuum: the variable-width path must stay exact.
    assert_eq!(
        command(&e, "UPDATE t SET amt = NULL WHERE n = 3"),
        ("UPDATE".to_string(), 1)
    );
    ok(&e, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert_eq!(
        text_of(
            &e,
            "SELECT n, amt FROM t WHERE ts < '2026-12-12' ORDER BY n"
        ),
        vec![
            vec!["1".to_string(), "1.2500".to_string()],
            vec!["2".to_string(), "12.5000".to_string()],
            vec!["3".to_string(), "NULL".to_string()],
        ]
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT amt FROM t WHERE n = 2"),
        vec![vec!["12.5000".to_string()]],
        "variable-numeric baked values must survive restart"
    );
}

#[test]
fn update_racing_parked_vacuum_build_settles() {
    // Process-global fault/pause hooks: serialize with any other
    // test in this binary that drives bg vacuum builds.
    static HOOK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _g = HOOK_LOCK.lock().unwrap_or_else(|e| e.into_inner());

    let dir = tempfile::tempdir().expect("tempdir");
    let e = Arc::new(open(dir.path()));
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_many(&e, 100);
    ok(&e, "DELETE FROM t WHERE n < 50");

    // Scope the pause to this engine's partitions: the hook state is
    // process-global, and other tests in this binary run their own
    // vacuums. Unscoped, those foreign vacuums park at the hook and
    // satisfy `wait_pause` before this test's vacuum is parked, so the
    // UPDATE barrier check below races with them.
    esuyo_tsdb::bg_vacuum::set_pause_for_root(2, e.root());
    let vac = {
        let e = Arc::clone(&e);
        std::thread::spawn(move || {
            e.execute("VACUUM TABLE t FOR DATE '2026-12-11'")
                .expect("vacuum")
        })
    };
    assert!(
        esuyo_tsdb::bg_vacuum::wait_pause(2, std::time::Duration::from_secs(10)),
        "vacuum build must park after build"
    );
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let upd = {
        let e = Arc::clone(&e);
        let flag = Arc::clone(&done);
        std::thread::spawn(move || {
            let r = e.execute("UPDATE t SET px = 999 WHERE n = 90");
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
            r
        })
    };
    // Give UPDATE a chance to (incorrectly) snapshot the pre-flip
    // layout. It must instead be blocked on the settle barrier.
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(
        !done.load(std::sync::atomic::Ordering::SeqCst),
        "UPDATE must wait for the in-flight vacuum to settle before \
         snapshotting (it ran against the pre-flip layout)"
    );
    esuyo_tsdb::bg_vacuum::release_pause();
    let _ = vac.join().expect("vacuum thread");
    let upd_res = upd.join().expect("update thread");
    match upd_res {
        Ok(QueryResult::Command {
            tag,
            rows_affected: 1,
        }) => assert_eq!(tag, "UPDATE"),
        other => panic!("concurrent UPDATE must succeed after settle, got {other:?}"),
    }
    assert_eq!(
        text_of(&e, "SELECT px FROM t WHERE n = 90"),
        vec![vec!["999".to_string()]]
    );
    assert_eq!(
        text_of(&e, "SELECT COUNT(*) FROM t"),
        vec![vec!["50".to_string()]]
    );
}

/// Release-only cost breakdown for a 1-row UPDATE on a 1M-row
/// table (run: cargo test --release --test review_recent
/// one_row_update_cost_breakdown -- --ignored --nocapture):
/// first-touch (scan only, no predecessor overlay), repeats with a
/// 1-cell predecessor, and a 1-row update after a full-table update
/// (successor merge over a 1M-cell predecessor).
#[test]
#[ignore = "release bench: 1M-row UPDATE cost breakdown"]
fn one_row_update_cost_breakdown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_many(&e, 1_000_000);
    // Let the INSERT-stream signal go stale so pool choice is the
    // fast pool, as in steady state after seeding.
    std::thread::sleep(std::time::Duration::from_millis(2_000));

    let t0 = std::time::Instant::now();
    assert_eq!(
        command(&e, "UPDATE t SET px = px + 1 WHERE n = 12345"),
        ("UPDATE".to_string(), 1)
    );
    eprintln!(
        "[breakdown] first 1-row UPDATE (no prev overlay): {:?}",
        t0.elapsed()
    );

    let mut best = std::time::Duration::MAX;
    for _ in 0..20 {
        let t0 = std::time::Instant::now();
        assert_eq!(
            command(&e, "UPDATE t SET px = px + 1 WHERE n = 12345"),
            ("UPDATE".to_string(), 1)
        );
        best = best.min(t0.elapsed());
    }
    eprintln!("[breakdown] repeat 1-row UPDATEs (1-cell prev), best of 20: {best:?}");

    let t0 = std::time::Instant::now();
    assert_eq!(
        command(&e, "UPDATE t SET px = px + 1"),
        ("UPDATE".to_string(), 1_000_000)
    );
    eprintln!("[breakdown] full-table UPDATE: {:?}", t0.elapsed());

    let mut best = std::time::Duration::MAX;
    for _ in 0..5 {
        let t0 = std::time::Instant::now();
        assert_eq!(
            command(&e, "UPDATE t SET px = px + 1 WHERE n = 12345"),
            ("UPDATE".to_string(), 1)
        );
        best = best.min(t0.elapsed());
    }
    eprintln!("[breakdown] 1-row UPDATE with 1M-cell prev overlay, best of 5: {best:?}");
}

fn seed_many(e: &Engine, rows: i64) {
    for batch_start in (0..rows).step_by(10_000) {
        let batch_end = (batch_start + 10_000).min(rows);
        let mut values = String::with_capacity(10_000 * 48);
        for i in batch_start..batch_end {
            if i > batch_start {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-11 10:{:02}:{:02}', 'S{}', {}.0, {})",
                (i / 60) % 60,
                i % 60,
                i % 7,
                i,
                i
            ));
        }
        ok(e, &format!("INSERT INTO t VALUES {values}"));
    }
}

#[test]
fn parallel_update_scan_matches_sequential_model() {
    // 300k rows on one partition: index-narrowed and full-range
    // task scans must give RETURNING order, matched counts and the
    // all-or-nothing overflow abort identical to the sequential
    // full scan (`ESUYO_MUTATION_LEGACY_SCAN` semantics).
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_many(&e, 300_000);

    // Tail-chunk RETURNING: exact rows in physical order.
    let rs = rows(
        &e,
        "UPDATE t SET px = px + 1 WHERE n >= 299990 RETURNING n, px",
    );
    let got = text(&rs);
    assert_eq!(got.len(), 10);
    assert_eq!(got[0], vec!["299990".to_string(), "299991".to_string()]);
    assert_eq!(got[9], vec!["299999".to_string(), "300000".to_string()]);

    // Scattered full-chunk matches (every 7th row).
    assert_eq!(
        command(&e, "UPDATE t SET px = 42 WHERE sym = 'S3'"),
        ("UPDATE".to_string(), 42_857)
    );
    assert_eq!(
        text_of(&e, "SELECT SUM(px) FROM t WHERE sym = 'S3'"),
        vec![vec!["1799994".to_string()]]
    );

    // Whole-table update over the parallel path.
    assert_eq!(
        command(&e, "UPDATE t SET px = px + 1"),
        ("UPDATE".to_string(), 300_000)
    );
    assert_eq!(
        text_of(&e, "SELECT px FROM t WHERE n = 1"),
        vec![vec!["2".to_string()]]
    );
    assert_eq!(
        text_of(&e, "SELECT px FROM t WHERE n = 3"),
        vec![vec!["43".to_string()]],
        "S3 row: 42 from the scattered update, +1 from the full update"
    );

    // Overflow in a late chunk aborts the whole statement: the
    // error surfaces and no row changes.
    ok(&e, "CREATE TABLE ov (ts TIMESTAMP, s SMALLINT, n LONG)");
    {
        let mut values = String::new();
        for batch_start in (0..200_000).step_by(10_000) {
            values.clear();
            for i in batch_start..(batch_start + 10_000) {
                if i > batch_start {
                    values.push_str(", ");
                }
                let s = if i == 150_000 { 32767 } else { 1 };
                values.push_str(&format!(
                    "('2026-12-11 10:{:02}:{:02}', {}, {})",
                    (i / 60) % 60,
                    i % 60,
                    s,
                    i
                ));
            }
            ok(&e, &format!("INSERT INTO ov VALUES {values}"));
        }
    }
    let err = err_of(&e, "UPDATE ov SET s = s + 1");
    assert!(!err.is_empty(), "overflow must abort: {err}");
    assert_eq!(
        text_of(&e, "SELECT s FROM ov WHERE n = 150000"),
        vec![vec!["32767".to_string()]]
    );
    assert_eq!(
        text_of(&e, "SELECT s FROM ov WHERE n = 0"),
        vec![vec!["1".to_string()]],
        "aborted parallel scan must publish nothing"
    );
}

#[test]
fn update_racing_vacuum_build_never_loses_update() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = Arc::new(open(dir.path()));
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_many(&e, 140_000);
    ok(&e, "DELETE FROM t WHERE n < 1000");
    assert_eq!(
        text_of(&e, "SELECT COUNT(*) FROM t"),
        vec![vec!["139000".to_string()]]
    );

    let e_vac = Arc::clone(&e);
    let e_upd = Arc::clone(&e);
    let (vac, upd) = std::thread::scope(|scope| {
        let h_vac = scope.spawn(move || e_vac.execute("VACUUM TABLE t FOR DATE '2026-12-11'"));
        let h_upd = scope.spawn(move || e_upd.execute("UPDATE t SET px = 777 WHERE n = 12345"));
        (
            h_vac.join().expect("vacuum thread"),
            h_upd.join().expect("update thread"),
        )
    });
    // Either statement may lose the race with a retryable
    // SchemaChanged; neither may corrupt state. Drive both to
    // success (bounded retries) and then require the exact image.
    let _ = vac;
    let _ = upd;
    for _ in 0..5 {
        if e.execute("UPDATE t SET px = 777 WHERE n = 12345").is_ok() {
            break;
        }
    }
    for _ in 0..5 {
        if e.execute("VACUUM TABLE t FOR DATE '2026-12-11'").is_ok() {
            break;
        }
    }
    assert_eq!(
        text_of(&e, "SELECT px FROM t WHERE n = 12345"),
        vec![vec!["777".to_string()]],
        "racing UPDATE must never be lost by the VACUUM publish"
    );
    assert_eq!(
        text_of(&e, "SELECT COUNT(*) FROM t"),
        vec![vec!["139000".to_string()]]
    );
    assert_eq!(
        text_of(&e, "SELECT COUNT(*) FROM t WHERE n < 1000"),
        vec![vec!["0".to_string()]]
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT px FROM t WHERE n = 12345"),
        vec![vec!["777".to_string()]],
        "raced image must survive restart"
    );
}

#[test]
fn update_racing_compress_build_never_loses_update() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = Arc::new(open(dir.path()));
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_many(&e, 140_000);
    // Newest day closed via the library API so SQL COMPRESS may
    // take it while an UPDATE races the encode.
    ok(
        &e,
        "INSERT INTO t VALUES ('2026-12-12 10:00:00', 'S1', 1.0, 999999)",
    );
    e.close_partition("t", esuyo_tsdb::Date::new(2026, 12, 11).expect("date"))
        .expect("close day 11");

    let e_comp = Arc::clone(&e);
    let e_upd = Arc::clone(&e);
    let (comp, upd) = std::thread::scope(|scope| {
        let h_comp = scope.spawn(move || e_comp.execute("COMPRESS TABLE t FOR DATE '2026-12-11'"));
        let h_upd = scope.spawn(move || e_upd.execute("UPDATE t SET px = 888 WHERE n = 54321"));
        (
            h_comp.join().expect("compress thread"),
            h_upd.join().expect("update thread"),
        )
    });
    let _ = (comp, upd);
    for _ in 0..5 {
        if e.execute("UPDATE t SET px = 888 WHERE n = 54321").is_ok() {
            break;
        }
    }
    for _ in 0..5 {
        if e.execute("COMPRESS TABLE t FOR DATE '2026-12-11'").is_ok() {
            break;
        }
    }
    assert_eq!(
        text_of(&e, "SELECT px FROM t WHERE n = 54321"),
        vec![vec!["888".to_string()]],
        "racing UPDATE must never be lost by the COMPRESS publish"
    );
    assert_eq!(
        text_of(&e, "SELECT COUNT(*) FROM t WHERE ts < '2026-12-12'"),
        vec![vec!["140000".to_string()]]
    );
    drop(e);
    let e = open(dir.path());
    assert_eq!(
        text_of(&e, "SELECT px FROM t WHERE n = 54321"),
        vec![vec!["888".to_string()]],
        "raced image must survive restart"
    );
}

// ---------------------------------------------------------------------
// UPDATE against an open in-place COPY tail (replicated leader with
// injected TxBegin/TxChunk records, mirroring vacuum_adversarial).
// ---------------------------------------------------------------------

#[cfg(feature = "server")]
mod copy_tail {
    use super::*;
    use std::time::Duration;

    use esuyo_tsdb::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{ColumnData, EngineOptions, LogRecord, RecordKind, ReplConfig, ReplState};

    fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ack_mode: esuyo_tsdb::AckMode::Local,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        };
        let engine = Engine::open_with_options(root, opts).expect("engine");
        (Arc::new(engine), state)
    }

    fn d11() -> esuyo_tsdb::Date {
        esuyo_tsdb::Date::new(2026, 12, 11).expect("date")
    }

    fn tx_ts(sec: i64) -> i64 {
        1_765_440_000_000_000_000 + sec
    }

    fn next_seq_term(state: &ReplState) -> (u64, u64) {
        let wal = state.wal().expect("wal");
        let last = wal.last_seq();
        let term = wal
            .read_at(last)
            .expect("read last")
            .map(|r| r.term)
            .unwrap_or(1);
        (last + 1, term)
    }

    fn px_values(engine: &Engine) -> Vec<String> {
        text_of(engine, "SELECT px FROM trades ORDER BY px")
            .into_iter()
            .map(|r| r[0].clone())
            .collect()
    }

    fn setup() -> (tempfile::TempDir, Arc<Engine>, Arc<ReplState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let (engine, state) = repl_engine(dir.path(), Role::Leader, "leader-copy");
        ok(
            &engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        ok(
            &engine,
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 1.0), \
             ('2026-12-11 10:00:01', 'MSFT', 2.0), \
             ('2026-12-11 10:00:02', 'AAPL', 3.0), \
             ('2026-12-11 10:00:03', 'MSFT', 4.0)",
        );
        (dir, engine, state)
    }

    fn open_inplace_tail(engine: &Engine, state: &ReplState, txid: u64) {
        let (seq, term) = next_seq_term(state);
        engine
            .apply_log_record(&LogRecord::new(
                seq,
                term,
                RecordKind::TxBegin {
                    txid,
                    table: "trades".to_string(),
                    schema_version: 1,
                    purpose: TxPurpose::Copy,
                },
            ))
            .expect("tx begin");
        let (seq, term) = next_seq_term(state);
        engine
            .apply_log_record(&LogRecord::new(
                seq,
                term,
                RecordKind::TxChunk {
                    txid,
                    chunk_seq: 0,
                    partitions: vec![TxPartitionChunk {
                        date: d11(),
                        placement: TxPlacement::InPlace,
                        start_row: 4,
                        columns: vec![
                            ColumnData::Timestamp(vec![tx_ts(4), tx_ts(5)]),
                            ColumnData::SymbolStr(vec![
                                Some("NVDA".to_string()),
                                Some("NVDA".to_string()),
                            ]),
                            ColumnData::Float(vec![5.0, 6.0]),
                        ],
                    }],
                },
            ))
            .expect("tx chunk in-place");
    }

    #[test]
    fn update_during_open_copy_commit_tail_exact() {
        let (_dir, engine, state) = setup();
        open_inplace_tail(&engine, &state, 700);
        assert_eq!(px_values(&engine), vec!["1", "2", "3", "4"]);

        // UPDATE sees only the visible prefix; the invisible tail
        // rows (px 5, 6) must not be matched or patched.
        assert_eq!(
            command(&engine, "UPDATE trades SET px = px + 100 WHERE px >= 3"),
            ("UPDATE".to_string(), 2)
        );
        assert_eq!(px_values(&engine), vec!["1", "2", "103", "104"]);

        let (seq, term) = next_seq_term(&state);
        engine
            .apply_log_record(&LogRecord::new(
                seq,
                term,
                RecordKind::TxCommit {
                    txid: 700,
                    table: "trades".to_string(),
                    schema_version: 1,
                    partitions: vec![TxPartitionCommit {
                        date: d11(),
                        placement: TxPlacement::InPlace,
                        start_row: 4,
                        row_count: 2,
                    }],
                },
            ))
            .expect("tx commit");
        assert_eq!(px_values(&engine), vec!["1", "2", "5", "6", "103", "104"]);

        // VACUUM after the commit bakes the overlay over the
        // committed tail exactly.
        ok(&engine, "VACUUM TABLE trades FOR DATE '2026-12-11'");
        assert_eq!(px_values(&engine), vec!["1", "2", "5", "6", "103", "104"]);
    }

    #[test]
    fn update_during_open_copy_abort_tail_exact() {
        let (_dir, engine, state) = setup();
        open_inplace_tail(&engine, &state, 701);
        assert_eq!(
            command(&engine, "UPDATE trades SET px = px + 100 WHERE px >= 3"),
            ("UPDATE".to_string(), 2)
        );
        let (seq, term) = next_seq_term(&state);
        engine
            .apply_log_record(&LogRecord::new(
                seq,
                term,
                RecordKind::TxAbort { txid: 701 },
            ))
            .expect("tx abort");
        assert_eq!(px_values(&engine), vec!["1", "2", "103", "104"]);
        // The overlay's snapshot bound must stay valid after the
        // abort truncates the tail: reads and later writes exact.
        ok(
            &engine,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:09', 'AAPL', 7.0)",
        );
        assert_eq!(px_values(&engine), vec!["1", "2", "7", "103", "104"]);
        ok(&engine, "VACUUM TABLE trades FOR DATE '2026-12-11'");
        assert_eq!(px_values(&engine), vec!["1", "2", "7", "103", "104"]);
    }

    #[test]
    fn snapshot_install_carries_live_overlay() {
        use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};

        // Leader and replica roots are SIBLING tempdirs: a replica
        // root inside the leader's live root is refused by the
        // directory intention locks (#514 round 4).
        let dir = tempfile::tempdir().expect("tempdir");
        let rdir = tempfile::tempdir().expect("replica tempdir");
        let (leader, lstate) = repl_engine(dir.path(), Role::Leader, "leader-snap");
        ok(
            &leader,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        ok(
            &leader,
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 1.0), \
             ('2026-12-11 10:00:01', 'MSFT', 2.0), \
             ('2026-12-11 10:00:02', 'AAPL', 3.0)",
        );
        // New symbol patched in: the snapshot must carry the
        // referenced patch file + pointer, not just raw columns.
        assert_eq!(
            command(
                &leader,
                "UPDATE trades SET sym = 'Z9', px = px + 10 WHERE sym = 'AAPL'"
            ),
            ("UPDATE".to_string(), 2)
        );
        let snap_dir = dir.path().join("snap");
        let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create snapshot");

        let (replica, rstate) = repl_engine(rdir.path(), Role::Replica, "replica-snap");
        install_snapshot(&replica, &rstate, &snap_dir, &manifest, false).expect("install snapshot");
        assert_eq!(
            text_of(&replica, "SELECT sym, px FROM trades ORDER BY px"),
            vec![
                vec!["MSFT".to_string(), "2".to_string()],
                vec!["Z9".to_string(), "11".to_string()],
                vec!["Z9".to_string(), "13".to_string()],
            ],
            "installed snapshot must carry the UPDATE overlay"
        );
        assert_eq!(
            text_of(
                &replica,
                "SELECT px FROM trades WHERE sym = 'Z9' ORDER BY px"
            ),
            vec![vec!["11".to_string()], vec!["13".to_string()]]
        );

        // Restart the replica from the installed tree.
        replica.abandon_replication();
        drop(replica);
        drop(rstate);
        let (replica2, _rstate2) = repl_engine(rdir.path(), Role::Replica, "replica-snap");
        assert_eq!(
            text_of(
                &replica2,
                "SELECT px FROM trades WHERE sym = 'Z9' ORDER BY px"
            ),
            vec![vec!["11".to_string()], vec!["13".to_string()]],
            "overlay must survive snapshot install + restart"
        );
        // Give background work a moment to settle before tempdir drop.
        std::thread::sleep(Duration::from_millis(10));
    }
}
