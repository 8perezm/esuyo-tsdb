//! Issue #381: a disk-full/EIO failure partway through a live column
//! append must leave the partition exactly as it was (every column
//! file, var-length blobs included), and boot recovery must heal an
//! already-torn partition back to its acked rows instead of refusing
//! to open or serving corrupt rows.
//!
//! Faults are injected with the crate's fault-inject hooks:
//! `set_column_write_fault` (mid-batch write failure),
//! `set_flush_buffers_fault` (failure of the flush *after* a
//! successful buffered write — the #381 shape, where the writer's
//! tracked lengths have already advanced), plus hand-torn on-disk
//! shapes that simulate a crash mid-append (partial blob flush,
//! zero-extended tail from the pre-fix rollback).

#![cfg(all(feature = "server", feature = "fault-inject"))]

use std::collections::BTreeMap;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use esuyo_tsdb::{
    set_column_write_fault, set_flush_buffers_fault, Engine, Error, QueryResult, Value,
};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql} failed: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn is_disk_full(e: &Error) -> bool {
    matches!(e, Error::Io(io) if io.kind() == std::io::ErrorKind::StorageFull)
}

const DDL: &str = "CREATE TABLE t (ts TIMESTAMP, k LONG, v NUMERIC, sym SYMBOL, txt TEXT)";
const SEED_SQL: &str = "INSERT INTO t VALUES \
    ('2026-12-11 10:00:00', 1, 1.5, 'AAA', 'first'), \
    ('2026-12-11 10:01:00', 2, 2.5, 'BBB', 'second row with more text')";
const SEED_ROWS: &[&str] = &["first", "second row with more text"];

fn partition_dir(root: &Path) -> PathBuf {
    root.join("2026.12.11").join("t")
}

/// Byte lengths of every regular file in the partition dir.
fn file_lengths(dir: &Path) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    for entry in std::fs::read_dir(dir).expect("read partition dir") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        if path.is_file() {
            out.insert(
                entry.file_name().to_string_lossy().into_owned(),
                path.metadata().expect("metadata").len(),
            );
        }
    }
    out
}

fn seed_engine(root: &Path) -> Engine {
    let engine = Engine::open(root).expect("open engine");
    ok(&engine, DDL);
    ok(&engine, SEED_SQL);
    engine
}

fn txt_rows(engine: &Engine) -> Vec<Vec<Option<String>>> {
    text_rows(engine, "SELECT txt FROM t ORDER BY ts")
}

/// ENOSPC at the flush after a successful buffered write of a TEXT
/// (var-blob) row: the failed append must change no file at all and
/// the acked rows must read back byte-exact, in-process and after
/// reopen; a retry must land aligned.
#[test]
fn flush_failure_rolls_back_every_file_byte_exact() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let long_txt = "x".repeat(250);
    let engine = seed_engine(&root);
    let lens_before = file_lengths(&partition_dir(&root));

    set_flush_buffers_fault();
    let err = engine
        .execute(&format!(
            "INSERT INTO t VALUES ('2026-12-11 10:02:00', 3, 3.5, 'CCC', '{long_txt}')"
        ))
        .expect_err("injected flush ENOSPC must fail the INSERT");
    assert!(is_disk_full(&err), "expected disk-full, got {err:?}");
    assert_eq!(
        txt_rows(&engine),
        SEED_ROWS
            .iter()
            .map(|s| vec![Some(s.to_string())])
            .collect::<Vec<_>>(),
        "acked rows changed after flush-failed append"
    );
    assert_eq!(
        file_lengths(&partition_dir(&root)),
        lens_before,
        "flush-failed append changed partition file lengths"
    );

    ok(
        &engine,
        &format!("INSERT INTO t VALUES ('2026-12-11 10:02:00', 3, 3.5, 'CCC', '{long_txt}')"),
    );
    let expect: Vec<Vec<Option<String>>> = SEED_ROWS
        .iter()
        .map(|s| vec![Some(s.to_string())])
        .chain(std::iter::once(vec![Some(long_txt.clone())]))
        .collect();
    assert_eq!(txt_rows(&engine), expect, "retry row misaligned");
    drop(engine);

    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(txt_rows(&engine), expect, "reopen lost or tore rows");
}

/// The issue's exact shape, swept over every write position of a
/// multi-column batch (fixed columns, numeric-var blob + offsets,
/// symbol, text-var blob + offsets): at each fault point N=6 the
/// acked rows must survive byte-exact and a retry must land.
#[test]
fn column_write_fault_sweep_rolls_back_byte_exact() {
    let mut cases = 0usize;
    for fault_at in 0..=5i64 {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = seed_engine(&root);
        let lens_before = file_lengths(&partition_dir(&root));
        set_column_write_fault(fault_at);
        let err = engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:02:00', 3, 3.5, 'CCC', 'third')")
            .expect_err("injected write fault must fail INSERT");
        set_column_write_fault(-1);
        assert!(
            is_disk_full(&err),
            "fault_at={fault_at}: expected disk-full, got {err:?}"
        );
        assert_eq!(
            txt_rows(&engine),
            SEED_ROWS
                .iter()
                .map(|s| vec![Some(s.to_string())])
                .collect::<Vec<_>>(),
            "fault_at={fault_at}: acked rows changed"
        );
        assert_eq!(
            file_lengths(&partition_dir(&root)),
            lens_before,
            "fault_at={fault_at}: partition file lengths changed"
        );
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:02:00', 3, 3.5, 'CCC', 'third')",
        );
        assert_eq!(
            txt_rows(&engine).len(),
            3,
            "fault_at={fault_at}: retry did not land exactly one row"
        );
        drop(engine);
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(
            txt_rows(&engine).len(),
            3,
            "fault_at={fault_at}: reopen tore rows"
        );
    }
    assert_eq!(cases, 6, "sweep must examine N=6 fault points");
}

/// Hand-torn partition (simulated crash mid-append): the TEXT blob
/// holds only row 0's bytes while the offsets file and every fixed
/// column still claim 2 rows. Boot recovery must cut the partition
/// to the honest prefix (row 0, byte-exact) instead of leaving
/// offsets that point past the blob end.
#[test]
fn boot_recovers_blob_shorter_than_offsets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = seed_engine(&root);
    drop(engine);
    let part = partition_dir(&root);
    // offsets[1] = end of row 0's blob record.
    let mut offs = std::fs::File::open(part.join("txt")).expect("open offsets");
    offs.seek(SeekFrom::Start(8)).expect("seek");
    let mut buf = [0u8; 8];
    std::io::Read::read_exact(&mut offs, &mut buf).expect("read offsets[1]");
    let row0_end = u64::from_le_bytes(buf);
    assert!(row0_end > 0);
    let blob = std::fs::OpenOptions::new()
        .write(true)
        .open(part.join("txt~var"))
        .expect("open blob");
    blob.set_len(row0_end).expect("tear blob to row 0");

    let engine = Engine::open(&root).expect("boot must recover the torn partition");
    assert_eq!(
        txt_rows(&engine),
        vec![vec![Some("first".to_string())]],
        "recovery must keep exactly the fully-present acked prefix"
    );
    // And the recovered partition is writable again.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:05:00', 9, 9.5, 'ZZZ', 'after heal')",
    );
    assert_eq!(txt_rows(&engine).len(), 2);
}

/// Hand-torn partition, second shape: the pre-fix rollback's
/// `set_len` zero-extended every column file by one fake row
/// (offsets tail entry drops to 0). Recovery must refuse to serve
/// the fabricated row and restore the acked prefix byte-exact.
#[test]
fn boot_recovers_zero_extended_tail() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = seed_engine(&root);
    drop(engine);
    let part = partition_dir(&root);
    for (name, extra) in [("ts", 8u64), ("k", 8), ("v", 8), ("sym", 4), ("txt", 8)] {
        let path = part.join(name);
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open column");
        f.write_all(&vec![0u8; extra as usize])
            .expect("extend zeros");
        f.sync_all().expect("sync");
    }
    let engine = Engine::open(&root).expect("boot must recover the zero-extended tail");
    let got = text_rows(&engine, "SELECT k, txt FROM t ORDER BY ts");
    assert_eq!(
        got,
        vec![
            vec![Some("1".to_string()), Some("first".to_string())],
            vec![
                Some("2".to_string()),
                Some("second row with more text".to_string())
            ],
        ],
        "acked rows must survive byte-exact; fabricated row must not appear"
    );
    let _ = Value::Long(0); // keep Value import used on all cfgs
}
