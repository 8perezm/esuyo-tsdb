//! Real SIGKILL during serial INSERTs: a value handed out before the
//! kill (recorded by the child to a progress file after the INSERT
//! returned) must never be issued again after reopen. Gaps from the
//! reserved-but-unhanded remainder of a block are expected; reuse is
//! not. Patterned on `tests/varnum_crash.rs`.

#![cfg(feature = "server")]

use std::collections::HashSet;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use esuyo_tsdb::{Engine, QueryResult};

fn rows_text(engine: &Engine, sql: &str, seed: usize) -> Vec<Vec<Option<String>>> {
    match engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("seed {seed}: {sql}: {e}"))
    {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("seed {seed}: expected rows for {sql}, got {other:?}"),
    }
}

/// Child branch: open a fresh tree, create a serial table and insert
/// rows one at a time as fast as possible, recording each *completed*
/// INSERT's (note, allocated id) to a progress file (flushed) before
/// starting the next one.
fn child_main(dir: &PathBuf, progress: &PathBuf) {
    let engine = Engine::open(dir).expect("child open");
    engine
        .execute("CREATE TABLE t (id SERIAL, ts TIMESTAMP, note LONG)")
        .expect("child create");
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(progress)
        .expect("progress file");
    for i in 0..20_000i64 {
        engine
            .execute(&format!(
                "INSERT INTO t (ts, note) VALUES ('2026-12-11 10:00:00', {i})"
            ))
            .expect("child insert");
        let rows = match engine
            .execute(&format!("SELECT id FROM t WHERE note = {i}"))
            .expect("child select id")
        {
            QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("child unexpected select result: {other:?}"),
        };
        let id = rows[0][0].as_deref().expect("allocated id").to_string();
        writeln!(f, "{i}\t{id}").expect("progress write");
        f.flush().expect("progress flush");
        // No fsync needed: SIGKILL cannot lose data already handed to
        // the OS, and the parent only relies on acknowledged (flushed)
        // entries.
    }
}

#[test]
fn kill9_during_serial_inserts_never_reissues_ids() {
    const ROUNDS: usize = 8;
    if std::env::var("ESUYO_SERIAL_KILL9_CHILD").ok().as_deref() == Some("1") {
        let dir = PathBuf::from(std::env::var("ESUYO_SERIAL_KILL9_DIR").expect("child dir env"));
        let progress = PathBuf::from(
            std::env::var("ESUYO_SERIAL_KILL9_PROGRESS").expect("child progress env"),
        );
        child_main(&dir, &progress);
        return;
    }

    for seed in 0..ROUNDS {
        let base = tempfile::tempdir().expect("tempdir");
        let dir = base.path().join("data");
        std::fs::create_dir_all(&dir).expect("data dir");
        let progress = base.path().join("progress");
        let mut child = Command::new(std::env::current_exe().expect("current exe"))
            .args([
                "--exact",
                "kill9_during_serial_inserts_never_reissues_ids",
                "--nocapture",
            ])
            .env("ESUYO_SERIAL_KILL9_CHILD", "1")
            .env("ESUYO_SERIAL_KILL9_DIR", &dir)
            .env("ESUYO_SERIAL_KILL9_PROGRESS", &progress)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn child");

        // Wait until the child has acknowledged at least one row, then
        // SIGKILL at a seed-varying point.
        let deadline = Instant::now() + Duration::from_secs(15);
        while !progress.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        let delay_ms = 5 + (seed as u64 * 37) % 90;
        std::thread::sleep(Duration::from_millis(delay_ms));
        let _ = child.kill(); // SIGKILL on Unix
        let _ = child.wait();

        let mut acked: Vec<(i64, i64)> = Vec::new(); // (note, id)
        if let Ok(text) = std::fs::read_to_string(&progress) {
            for line in text.lines() {
                let Some((note, id)) = line.split_once('\t') else {
                    continue;
                };
                if let (Ok(note), Ok(id)) = (note.trim().parse::<i64>(), id.trim().parse::<i64>()) {
                    acked.push((note, id));
                }
            }
        }
        if acked.is_empty() {
            continue; // killed before the first acknowledged row
        }
        let acked_ids: HashSet<i64> = acked.iter().map(|&(_, id)| id).collect();
        assert_eq!(
            acked_ids.len(),
            acked.len(),
            "seed {seed}: child recorded a duplicate id before the kill"
        );

        let engine = Engine::open(&dir)
            .unwrap_or_else(|e| panic!("seed {seed}: reopen after SIGKILL failed: {e}"));
        let rows = rows_text(&engine, "SELECT id, note FROM t ORDER BY note", seed);
        assert!(!rows.is_empty(), "seed {seed}: all committed rows vanished");

        // Every acknowledged row must be visible with the same id, ids
        // must be unique, and the single-threaded child's allocations
        // must be strictly increasing in note order.
        let visible: Vec<(i64, i64)> = rows
            .iter()
            .map(|r| {
                (
                    r[0].as_deref()
                        .expect("id")
                        .parse::<i64>()
                        .expect("id integer"),
                    r[1].as_deref()
                        .expect("note")
                        .parse::<i64>()
                        .expect("note integer"),
                )
            })
            .collect();
        let visible_ids: HashSet<i64> = visible.iter().map(|&(id, _)| id).collect();
        assert_eq!(
            visible_ids.len(),
            visible.len(),
            "seed {seed}: visible rows contain a duplicate serial id"
        );
        for w in visible.windows(2) {
            assert!(
                w[1].0 > w[0].0,
                "seed {seed}: serial ids not increasing in insert order: {visible:?}"
            );
        }
        for &(note, id) in &acked {
            assert!(
                visible
                    .iter()
                    .any(|&(vid, vnote)| vid == id && vnote == note),
                "seed {seed}: acknowledged row note={note} id={id} lost after SIGKILL; \
                 visible={visible:?}"
            );
        }

        // `.seq` (when readable) must sit strictly above every acked id:
        // the high-water is persisted before hand-out.
        if let Ok(text) = std::fs::read_to_string(dir.join(".seq")) {
            let max_acked = acked_ids.iter().max().copied().unwrap();
            for line in text.lines() {
                if let Some((_, hi)) = line.split_once('\t') {
                    if let Ok(hi) = hi.trim().parse::<i64>() {
                        assert!(
                            hi > max_acked,
                            "seed {seed}: .seq high-water {hi} <= max acked id {max_acked}"
                        );
                    }
                }
            }
        }

        // The next allocation after reopen must exceed every visible id
        // and every acknowledged id — never reissue.
        let max_visible = visible_ids.iter().max().copied().unwrap();
        let max_acked = acked_ids.iter().max().copied().unwrap();
        engine
            .execute("INSERT INTO t (ts, note) VALUES ('2026-12-11 11:00:00', 999999)")
            .unwrap_or_else(|e| panic!("seed {seed}: post-reopen insert failed: {e}"));
        let rows = rows_text(&engine, "SELECT id FROM t WHERE note = 999999", seed);
        let new_id: i64 = rows[0][0]
            .as_deref()
            .expect("new id")
            .parse()
            .expect("new id integer");
        assert!(
            new_id > max_visible && new_id > max_acked && !acked_ids.contains(&new_id),
            "seed {seed}: id {new_id} reissued after SIGKILL \
             (max_visible={max_visible}, max_acked={max_acked}, acked={acked:?})"
        );
        drop(engine);
    }
}
