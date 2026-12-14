//! Explicit SEAL with an injected build fault must fail loudly (disk
//! full) and leave the partition unchanged; the background worker does
//! not silently swallow the error.

#![cfg(feature = "fault-inject")]
use esuyo_tsdb::cluster::{seal_fault_armed, set_seal_fault};
use esuyo_tsdb::{Engine, Error};

#[test]
fn explicit_seal_propagates_injected_build_fault() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(dir.path()).unwrap();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .unwrap();
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAA', 1.0)")
        .unwrap();
    set_seal_fault(1);
    let err = engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect_err("injected disk-full must fail the explicit SEAL");
    set_seal_fault(0);
    assert!(!seal_fault_armed(), "fault must auto-disarm");
    assert!(
        matches!(&err, Error::Io(io) if io.kind() == std::io::ErrorKind::StorageFull),
        "expected disk-full, got {err:?}"
    );
    // Rows are still readable after a failed build.
    match engine.execute("SELECT sym FROM t ORDER BY ts").unwrap() {
        esuyo_tsdb::QueryResult::Rows(rs) => {
            let rows = rs.to_text_rows();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0].as_deref(), Some("AAA"));
        }
        other => panic!("expected rows, got {other:?}"),
    }
}
