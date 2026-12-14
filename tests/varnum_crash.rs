//! Real SIGKILL between the two writes of a variable numeric pair,
//! repeated many times under a fast insert loop. After each kill the
//! tree must reopen cleanly: every visible row must decode to its exact
//! original value (no torn record mistaken for NULL), and every row the
//! child acknowledged before the kill must be present.

#![cfg(feature = "server")]

use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use esuyo_tsdb::{Engine, QueryResult};

const WIDE: &str = "1234567890123456789012345678901234567890.01";

fn value_for(i: usize) -> &'static str {
    match i % 3 {
        0 => "NUM",
        1 => "NULL",
        _ => "WIDE",
    }
}

fn literal(i: usize) -> String {
    match value_for(i) {
        "NUM" => format!("{i}.25"),
        "NULL" => "NULL".to_string(),
        _ => format!("'{WIDE}'"),
    }
}

fn expected_text(i: usize) -> Option<String> {
    match value_for(i) {
        "NUM" => Some(format!("{i}.25")),
        "NULL" => None,
        _ => Some(WIDE.to_string()),
    }
}

/// Child branch: open a fresh tree, create a var table and insert rows
/// as fast as possible, recording each *completed* INSERT to a progress
/// file (fsynced) before starting the next one.
fn child_main(dir: &PathBuf, progress: &PathBuf) {
    let engine = Engine::open(dir).expect("child open");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, v NUMERIC, note LONG)")
        .expect("child create");
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(progress)
        .expect("progress file");
    for i in 0..20_000usize {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 09:{:02}:{:02}', {}, {i})",
                (i / 60) % 60,
                i % 60,
                literal(i)
            ))
            .expect("child insert");
        writeln!(f, "{i}").expect("progress write");
        f.flush().expect("progress flush");
        // No fsync needed: the parent only uses this as a lower bound
        // on acknowledged rows; a lost tail just weakens the check.
    }
}

#[test]
fn kill9_between_var_writes_repeated() {
    const ROUNDS: usize = 40;
    if std::env::var("ESUYO_VAR_CRASH_CHILD").ok().as_deref() == Some("1") {
        let dir = PathBuf::from(std::env::var("ESUYO_VAR_CRASH_DIR").expect("child dir env"));
        let progress =
            PathBuf::from(std::env::var("ESUYO_VAR_CRASH_PROGRESS").expect("child progress env"));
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
                "kill9_between_var_writes_repeated",
                "--nocapture",
            ])
            .env("ESUYO_VAR_CRASH_CHILD", "1")
            .env("ESUYO_VAR_CRASH_DIR", &dir)
            .env("ESUYO_VAR_CRASH_PROGRESS", &progress)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn child");

        // Wait until the child has started inserting, then SIGKILL at a
        // pseudo-random point so some kills land between the blob and
        // offsets writes of the pair.
        let deadline = Instant::now() + Duration::from_secs(15);
        while !progress.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        let delay_ms = 3 + (seed * 41 % 55) as u64;
        std::thread::sleep(Duration::from_millis(delay_ms));
        let _ = child.kill(); // SIGKILL on Unix
        let _ = child.wait();

        let committed = std::fs::read_to_string(&progress)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| l.parse::<usize>().ok())
            .max()
            .map(|v| v + 1)
            .unwrap_or(0);
        if committed == 0 {
            continue; // killed before the first acknowledged row
        }

        let engine = Engine::open(&dir)
            .unwrap_or_else(|e| panic!("seed {seed}: reopen after SIGKILL failed: {e}"));
        let rows = match engine
            .execute("SELECT v, note FROM t ORDER BY note")
            .unwrap_or_else(|e| panic!("seed {seed}: select after SIGKILL failed: {e}"))
        {
            QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("seed {seed}: unexpected {other:?}"),
        };
        assert!(!rows.is_empty(), "seed {seed}: all committed rows vanished");
        for (pos, row) in rows.iter().enumerate() {
            let note: usize = row[1]
                .as_deref()
                .expect("note")
                .parse()
                .expect("note integer");
            assert_eq!(note, pos, "seed {seed}: row order/identity broke at {pos}");
            assert_eq!(
                row[0],
                expected_text(note),
                "seed {seed}: value for row {note} corrupted by SIGKILL"
            );
        }
        assert!(
            rows.len() >= committed,
            "seed {seed}: acknowledged rows lost: {} < {committed}",
            rows.len()
        );
    }
}
