//! UPDATE overlay × VACUUM / COMPRESS / ALTER (UPDATE design §4.5/§4.6):
//! every rewrite path that flips a generation must either bake a live
//! UPDATE overlay into the new body or refuse — never silently drop it.
//! VACUUM bakes (fenced by the overlay identity, so a concurrent UPDATE
//! discards the build instead of being lost), COMPRESS bakes (the way
//! forward for partitions that cannot be sealed), and ALTER refuses
//! shape changes / raw reads over patched columns until a seal bakes.

use std::path::{Path, PathBuf};

use esuyo_tsdb::{Date, Engine, QueryResult};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn tag_of(result: &QueryResult) -> (String, u64) {
    match result {
        QueryResult::Command { tag, rows_affected } => (tag.clone(), *rows_affected),
        other => panic!("expected command result, got {other:?}"),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn err_of(engine: &Engine, sql: &str) -> String {
    match engine.execute(sql) {
        Err(e) => e.to_string(),
        Ok(other) => panic!("{sql}: expected error, got {other:?}"),
    }
}

// Process-global fault hooks (vacuum/compress checkpoints): serialize
// every test in this binary, mirroring vacuum_sql/vacuum_adversarial.
static HOOK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
fn hook_lock() -> std::sync::MutexGuard<'static, ()> {
    HOOK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn part_root(root: &Path, table: &str) -> PathBuf {
    root.join("2026.12.11").join(table)
}

/// `(epoch, body_rows)` from `.layout`.
fn layout_fields(root: &Path, table: &str) -> (u64, u64) {
    let text = std::fs::read_to_string(part_root(root, table).join(".layout"))
        .expect(".layout must exist");
    let mut it = text.split_whitespace();
    let _version = it.next().expect("version");
    let epoch: u64 = it.next().expect("epoch").parse().expect("epoch u64");
    let body: u64 = it.next().expect("body").parse().expect("body u64");
    (epoch, body)
}

fn seed(engine: &Engine, rows: i64) {
    let mut values = String::new();
    for i in 0..rows {
        if !values.is_empty() {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', {}, {}.0)",
            (i / 60) % 60,
            i % 60,
            i % 7,
            i,
            i
        ));
    }
    ok(engine, &format!("INSERT INTO t VALUES {values}"));
}

const ALL: &str = "SELECT sym, n, px FROM t ORDER BY n";

#[test]
fn vacuum_bakes_overlay_without_tombstones() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
    );
    seed(&engine, 100);
    assert_eq!(
        tag_of(&ok(&engine, "UPDATE t SET px = px + 1000 WHERE n < 10")),
        ("UPDATE".into(), 10)
    );
    let part = part_root(&root, "t");
    assert!(part.join(".updated").is_file(), "overlay live pre-vacuum");
    let before = text_rows(&engine, ALL);

    // Zero tombstones: VACUUM must still rewrite to bake the overlay.
    assert_eq!(
        tag_of(&ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'")),
        ("VACUUM".into(), 0)
    );
    assert!(!part.join(".updated").exists(), "pointer GC'd after bake");
    assert_eq!(layout_fields(&root, "t").0, 1, "epoch+1 at publish");
    assert_eq!(text_rows(&engine, ALL), before, "values unchanged by bake");

    // Idempotent: a second VACUUM has nothing to bake or reclaim.
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert_eq!(layout_fields(&root, "t").0, 1, "epoch unchanged on no-op");

    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        text_rows(&engine, ALL),
        before,
        "baked values survive restart"
    );
}

#[test]
fn vacuum_bakes_overlay_and_tombstones_together() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
    );
    seed(&engine, 100);
    ok(&engine, "DELETE FROM t WHERE n < 10");
    assert_eq!(
        tag_of(&ok(&engine, "UPDATE t SET px = px + 500 WHERE n >= 90")),
        ("UPDATE".into(), 10)
    );
    let part = part_root(&root, "t");
    assert!(part.join(".updated").is_file(), "overlay live pre-vacuum");
    assert!(part.join(".deleted").is_file(), "tombstone live pre-vacuum");
    let before = text_rows(&engine, ALL);
    assert_eq!(before.len(), 90);

    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert!(!part.join(".updated").exists(), "baked overlay GC'd");
    assert!(!part.join(".deleted").exists(), "tombstone GC'd");
    assert_eq!(text_rows(&engine, ALL), before);
    assert_eq!(layout_fields(&root, "t").0, 1, "epoch+1 at publish");
}

#[test]
fn vacuum_over_compressed_source_bakes_overlay() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
    );
    seed(&engine, 300);
    engine
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    assert_eq!(
        tag_of(&ok(&engine, "UPDATE t SET px = px + 77 WHERE n < 20")),
        ("UPDATE".into(), 20)
    );
    ok(&engine, "DELETE FROM t WHERE n >= 290");
    let before = text_rows(&engine, ALL);
    assert_eq!(before.len(), 290);

    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert_eq!(
        text_rows(&engine, ALL),
        before,
        "survivors exact after vacuum"
    );
    let part = part_root(&root, "t");
    assert!(!part.join(".updated").exists(), "overlay GC'd after bake");
    assert_eq!(
        layout_fields(&root, "t").0,
        2,
        "vacuum epoch+1 over the compressed generation's epoch 1"
    );

    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(text_rows(&engine, ALL), before);
}

/// Fault 3 (after columns written + synced, before the flip): the old
/// generation and the live overlay must be exactly intact after
/// reopen, and a rerun VACUUM must then bake cleanly.
#[test]
fn vacuum_fault3_preflip_keeps_overlay_intact() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
    );
    seed(&engine, 100);
    ok(&engine, "UPDATE t SET px = px + 1000 WHERE n < 10");
    let before = text_rows(&engine, ALL);

    esuyo_tsdb::set_vacuum_fault(3);
    let err = engine
        .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
        .expect_err("injected fault 3 must surface");
    assert!(
        format!("{err}").contains("injected vacuum fault"),
        "unexpected error {err:?}"
    );
    drop(engine);

    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(text_rows(&engine, ALL), before, "overlay intact pre-flip");
    let part = part_root(&root, "t");
    assert!(
        part.join(".updated").is_file(),
        "overlay still live pre-flip"
    );

    // Rerun without the fault: bakes and GCs.
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert!(!part.join(".updated").exists(), "rerun bakes + GCs");
    assert_eq!(text_rows(&engine, ALL), before);
}

/// Fault 4 (after the CURRENT flip, before `.layout`): the flip baked
/// the overlay into the new body; recovery must heal the descriptor
/// and GC the now-inert pointer, with values exactly the pre-vacuum
/// image.
#[test]
fn vacuum_fault4_postflip_heals_with_baked_values() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
    );
    seed(&engine, 100);
    ok(&engine, "DELETE FROM t WHERE n < 5");
    ok(&engine, "UPDATE t SET px = px + 1000 WHERE n < 15");
    let before = text_rows(&engine, ALL);
    assert_eq!(before.len(), 95);

    esuyo_tsdb::set_vacuum_fault(4);
    let _ = engine
        .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
        .expect_err("injected fault 4 must surface");
    drop(engine);

    let engine = Engine::open(&root).expect("reopen heals");
    assert_eq!(
        text_rows(&engine, ALL),
        before,
        "baked image exact after heal"
    );
    assert_eq!(layout_fields(&root, "t").0, 1, "epoch+1 healed");
    let part = part_root(&root, "t");
    assert!(
        !part.join(".updated").exists(),
        "inert pointer GC'd at recovery"
    );
    assert!(
        !part.join(".deleted").exists(),
        "inert tombstone GC'd at recovery"
    );

    // Follow-up VACUUM is a clean no-op.
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert_eq!(layout_fields(&root, "t").0, 1);
}

/// COMPRESS fault 3 (pre-flip) leaves the raw generation + overlay
/// intact; fault 4 (post-flip) heals to the baked compressed image.
#[cfg(feature = "fault-inject")]
#[test]
fn compress_bake_faults_preflip_intact_postflip_healed() {
    let _g = hook_lock();
    let setup = |root: &Path| -> Engine {
        let engine = Engine::open(root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
        );
        seed(&engine, 200);
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        ok(&engine, "UPDATE t SET px = px + 42 WHERE n < 7");
        engine
    };

    // Fault 3: staging synced, flip not taken.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = setup(&root);
        let before = text_rows(&engine, ALL);
        esuyo_tsdb::compression::set_compress_fault(3);
        let _ = engine
            .execute("COMPRESS TABLE t FOR DATE '2026-12-11'")
            .expect_err("injected compress fault 3 must surface");
        drop(engine);
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(text_rows(&engine, ALL), before, "overlay intact pre-flip");
        assert!(
            part_root(&root, "t").join(".updated").is_file(),
            "overlay still live pre-flip"
        );
        // Rerun bakes cleanly.
        assert_eq!(
            tag_of(&ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'")),
            ("COMPRESS TABLE".into(), 1)
        );
        assert!(!part_root(&root, "t").join(".updated").exists());
        assert_eq!(text_rows(&engine, ALL), before);
    }

    // Fault 4: flip taken, `.layout` v2 not yet written.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = setup(&root);
        let before = text_rows(&engine, ALL);
        esuyo_tsdb::compression::set_compress_fault(4);
        let _ = engine
            .execute("COMPRESS TABLE t FOR DATE '2026-12-11'")
            .expect_err("injected compress fault 4 must surface");
        drop(engine);
        let engine = Engine::open(&root).expect("reopen heals");
        assert_eq!(
            text_rows(&engine, ALL),
            before,
            "baked image exact after heal"
        );
        assert!(
            !part_root(&root, "t").join(".updated").exists(),
            "inert pointer GC'd at recovery"
        );
    }
}

/// ALTER `COPY COLUMN ... FROM` a patched source would materialise raw
/// base bytes: refused pre-log until a seal bakes the overlay, then
/// legal and exact.
#[test]
fn alter_copy_from_patched_column_refused_until_seal() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a LONG, b LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1, 10), \
         ('2026-12-11 10:01:00', 'B', 2, 20), ('2026-12-11 10:02:00', 'A', 3, 30)",
    );
    ok(&engine, "UPDATE t SET b = b + 1000 WHERE a < 3");

    let err = err_of(&engine, "ALTER TABLE t COPY COLUMN b TO b_copy");
    assert!(
        err.contains("patched column") && err.contains("copied from"),
        "COPY FROM patched source must refuse clearly: {err}"
    );
    // Nothing changed: schema and values intact.
    assert_eq!(
        text_rows(&engine, "SELECT a, b FROM t ORDER BY a"),
        vec![
            vec![Some("1".into()), Some("1010".into())],
            vec![Some("2".into()), Some("1020".into())],
            vec![Some("3".into()), Some("30".into())],
        ]
    );

    // Seal bakes the overlay; the same ALTER is now legal and exact.
    ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
    ok(&engine, "ALTER TABLE t COPY COLUMN b TO b_copy");
    assert_eq!(
        text_rows(&engine, "SELECT b, b_copy FROM t ORDER BY a"),
        vec![
            vec![Some("1010".into()), Some("1010".into())],
            vec![Some("1020".into()), Some("1020".into())],
            vec![Some("30".into()), Some("30".into())],
        ],
        "post-seal COPY must read the baked (patched) values"
    );
}

/// ALTER retype `USING` referencing a patched column would evaluate
/// over raw base bytes: refused. A USING over unpatched columns only
/// stays legal and the overlay carries forward.
#[test]
fn alter_using_over_patched_column_refused_unrelated_ok() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a LONG, b LONG)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1, 10), \
         ('2026-12-11 10:01:00', 'B', 2, 20), ('2026-12-11 10:02:00', 'A', 3, 30)",
    );
    ok(&engine, "UPDATE t SET b = b + 1000 WHERE a < 3");

    let err = err_of(
        &engine,
        "ALTER TABLE t ALTER COLUMN a SET DATA TYPE DOUBLE USING b * 2",
    );
    assert!(
        err.contains("USING") && err.contains("patched column"),
        "USING over a patched column must refuse clearly: {err}"
    );
    assert_eq!(
        text_rows(&engine, "SELECT a, b FROM t ORDER BY a"),
        vec![
            vec![Some("1".into()), Some("1010".into())],
            vec![Some("2".into()), Some("1020".into())],
            vec![Some("3".into()), Some("30".into())],
        ],
        "refused ALTER must change nothing"
    );

    // USING over the unpatched column itself is legal; the overlay on
    // `b` carries forward into the new generation.
    ok(
        &engine,
        "ALTER TABLE t ALTER COLUMN a SET DATA TYPE DOUBLE USING a * 2",
    );
    assert_eq!(
        text_rows(&engine, "SELECT a, b FROM t ORDER BY ts"),
        vec![
            vec![Some("2".into()), Some("1010".into())],
            vec![Some("4".into()), Some("1020".into())],
            vec![Some("6".into()), Some("30".into())],
        ]
    );
    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        text_rows(&engine, "SELECT a, b FROM t ORDER BY ts"),
        vec![
            vec![Some("2".into()), Some("1010".into())],
            vec![Some("4".into()), Some("1020".into())],
            vec![Some("6".into()), Some("30".into())],
        ],
        "carried overlay must survive restart"
    );
}

/// An unrelated ADD COLUMN carries the overlay forward and rebinding
/// keeps patched values exact across restart.
#[test]
fn alter_add_column_carries_overlay() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a LONG, b LONG)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1, 10), \
         ('2026-12-11 10:01:00', 'B', 2, 20)",
    );
    ok(&engine, "UPDATE t SET b = b + 1000 WHERE a = 1");
    ok(&engine, "ALTER TABLE t ADD COLUMN c LONG DEFAULT 7");
    assert_eq!(
        text_rows(&engine, "SELECT a, b, c FROM t ORDER BY a"),
        vec![
            vec![Some("1".into()), Some("1010".into()), Some("7".into())],
            vec![Some("2".into()), Some("20".into()), Some("7".into())],
        ]
    );
    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        text_rows(&engine, "SELECT a, b, c FROM t ORDER BY a"),
        vec![
            vec![Some("1".into()), Some("1010".into()), Some("7".into())],
            vec![Some("2".into()), Some("20".into()), Some("7".into())],
        ]
    );
}
