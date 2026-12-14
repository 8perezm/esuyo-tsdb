//! A row appended while a `DELETE ... RETURNING` scan is in flight must
//! survive (it is beyond the statement snapshot) and must NOT appear in
//! the RETURNING rows. A following DELETE picks it up. Uses the
//! deterministic post-snapshot pause hook so the race is reproducible.

#![cfg(feature = "fault-inject")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::{
    arm_delete_pause_for, delete_pause_reached, release_delete_pause, Engine, QueryResult,
    ResultSet,
};

fn rows(e: &Engine, sql: &str) -> ResultSet {
    match e.execute(sql).expect(sql) {
        QueryResult::Rows(rs) => rs,
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

#[test]
fn returning_excludes_rows_inserted_during_the_scan() {
    let e = Arc::new(Engine::in_memory());
    e.execute("CREATE TABLE return_race (ts TIMESTAMP, n LONG)")
        .expect("create");
    e.execute(
        "INSERT INTO return_race VALUES ('2026-12-11 10:00:00', 1), \
         ('2026-12-11 10:01:00', 2)",
    )
    .expect("insert");

    arm_delete_pause_for("return_race");
    let deleter = {
        let e = Arc::clone(&e);
        std::thread::spawn(move || {
            e.execute("DELETE FROM return_race WHERE n >= 1 RETURNING n")
                .expect("delete")
        })
    };
    let started = Instant::now();
    while !delete_pause_reached() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "pause not reached"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    // Snapshot taken (rows 1 and 2), scan paused before evaluating: this
    // matching row lands beyond the snapshot and must survive.
    e.execute("INSERT INTO return_race VALUES ('2026-12-11 10:02:00', 3)")
        .expect("insert during scan");
    release_delete_pause();
    let result = deleter.join().expect("deleter thread");

    let rs = match result {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected rows, got {other:?}"),
    };
    let got: Vec<String> = rs
        .to_text_rows()
        .into_iter()
        .map(|r| r[0].clone().unwrap_or_default())
        .collect();
    assert_eq!(
        got,
        vec!["1", "2"],
        "RETURNING must name only snapshotted rows"
    );

    // The concurrent row survived the first DELETE: it is still live and
    // a second DELETE returns exactly it (concurrent DELETEs serialise).
    assert_eq!(
        rows(&e, "SELECT n FROM return_race").to_text_rows(),
        vec![vec![Some("3".to_string())]]
    );
    let second = rows(&e, "DELETE FROM return_race WHERE n >= 1 RETURNING n");
    assert_eq!(second.to_text_rows(), vec![vec![Some("3".to_string())]]);
}
