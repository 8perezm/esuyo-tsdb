//! Real OS write-failure induced with `ulimit -f` (RLIMIT_FSIZE) rather
//! than a fault hook: EFBIG on a WAL append must fail the statement
//! cleanly, keep reads working, and leave a data directory that still
//! starts and takes the retry. Linux-only; a single test in its own
//! binary so the process-wide rlimit cannot race another test.

#![cfg(all(feature = "server", target_os = "linux"))]

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Database, Engine, EngineOptions, QueryResult, ReplConfig, ReplState, Value};

fn open(root: &Path) -> (Engine, Arc<ReplState>) {
    while Database::lock_data_dir(root).is_err() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "efbig".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open engine");
    (engine, state)
}

fn count(engine: &Engine) -> i64 {
    match engine.execute("SELECT COUNT(*) FROM t").expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

/// Restores RLIMIT_FSIZE and the SIGXFSZ disposition even on panic.
struct FsizeGuard {
    old: libc::rlimit,
    handler: libc::sighandler_t,
}
impl Drop for FsizeGuard {
    fn drop(&mut self) {
        unsafe {
            libc::signal(libc::SIGXFSZ, self.handler);
            let _ = libc::setrlimit(libc::RLIMIT_FSIZE, &self.old);
        }
    }
}

#[test]
fn efbig_wal_append_is_clean_and_recoverable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let sql = "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'MSFT', 2.0)";
    {
        let (engine, state) = open(&root);
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0)")
            .expect("seed");

        // Ignore SIGXFSZ so the kernel returns EFBIG to write(2)
        // instead of killing the test process.
        let mut old: libc::rlimit = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_FSIZE, &mut old) }, 0);
        let handler = unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
        let _guard = FsizeGuard { old, handler };

        // Cap writes at the current WAL tail + 1 byte. The WAL frame
        // of the next INSERT is larger than one byte, so its append
        // fails with EFBIG; rolling the tail back to its current size
        // (<= limit) is still allowed.
        // Segments are pre-sized to their full configured length, so cap
        // by the logical WAL end (the offset of the next append) rather
        // than the physical file size; otherwise the next frame fits
        // inside an already-allocated file and never hits EFBIG.
        let wal_size = state
            .wal()
            .expect("wal")
            .segment_infos()
            .into_iter()
            .map(|(_, _, logical_len)| logical_len)
            .max()
            .unwrap_or(0);
        assert!(wal_size > 0, "seed must have produced WAL records");
        let capped = libc::rlimit {
            rlim_cur: wal_size + 1,
            rlim_max: old.rlim_max,
        };
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &capped) }, 0);

        let err = engine.execute(sql).expect_err("EFBIG must fail INSERT");
        assert!(
            err.to_string().to_lowercase().contains("file too large")
                || err.to_string().contains("efbig"),
            "expected an EFBIG error, got {err}"
        );
        assert_eq!(count(&engine), 1, "EFBIG INSERT was partially applied");

        // The guard restores the limit at the end of this scope; the
        // identical INSERT then succeeds and a restart keeps it.
        drop(_guard);
        engine
            .execute(sql)
            .expect("retry after EFBIG limit restored");
        assert_eq!(count(&engine), 2);
    }
    let (engine2, _state2) = open(&root);
    assert_eq!(count(&engine2), 2, "restart lost the acked EFBIG retry");
}
