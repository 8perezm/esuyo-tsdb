//! Coverage-guided fuzz target: the full SQL path (token shape scan,
//! sqlparser, ts_syntax preparse, planner, executor) driven through
//! the public Engine API, exactly as the PG/gateway/repl entry points
//! reach it. Any panic, stack overflow or abort is a finding. Errors
//! are expected and ignored.
#![no_main]

use libfuzzer_sys::fuzz_target;
use std::sync::OnceLock;

fn engine() -> &'static esuyo_tsdb::Engine {
    static ENGINE: OnceLock<esuyo_tsdb::Engine> = OnceLock::new();
    ENGINE.get_or_init(|| {
        let e = esuyo_tsdb::Engine::in_memory();
        let _ = e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG, s VARCHAR(64))");
        let _ = e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1, 'a')");
        e
    })
}

fuzz_target!(|data: &[u8]| {
    if data.is_empty() || data.len() > 65_536 {
        return;
    }
    let sql = String::from_utf8_lossy(data);
    let _ = engine().execute(&sql);
});
