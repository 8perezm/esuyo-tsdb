//! A DELETE must not undo tombstones committed after it took its snapshot.

#![cfg(feature = "server")]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    arm_delete_pause_for, delete_pause_reached, release_delete_pause, Database, Engine,
    EngineOptions, QueryResult, ReplConfig, ReplState, Value,
};

static PAUSE_LOCK: Mutex<()> = Mutex::new(());

fn open(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match Database::lock_data_dir(root) {
            Ok(guard) => {
                drop(guard);
                break;
            }
            Err(e) => assert!(Instant::now() < deadline, "data dir stayed locked: {e}"),
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "leader".to_string(),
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
    (Arc::new(engine), state)
}

fn px_values(engine: &Engine) -> Vec<f64> {
    match engine
        .execute("SELECT px FROM t ORDER BY ts")
        .expect("select px")
    {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| match &r[0] {
                Value::Float(v) => *v,
                other => panic!("px is not a float: {other:?}"),
            })
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// Simulate `apply_delete_commit` landing on this node while the paused
/// DELETE is mid-scan: write `.del-<new_txid>.bm` (bits for rows 0 and
/// 2) and flip `.deleted` to name it, preserving every other pointer
/// field (gen/layout/snapshot_end) exactly as the apply path does, but
/// with txid and `seq` bumped so the intervening pointer orders after
/// the baseline one under both the txid identity recheck and the #676
/// record-seq rule.
fn write_intervening_pointer(part_root: &Path) -> u64 {
    let pointer_path = part_root.join(".deleted");
    let text = std::fs::read_to_string(&pointer_path).expect("read .deleted");
    let f: Vec<&str> = text.split_whitespace().collect();
    // v1 <txid> <gen> <epoch> <body_rows> <parted_crc> <dict_crc>
    //    <snapshot_end> <deleted_count> <bitmap_len> <crc32c>
    //    [codec_crc] [seq=<record_seq>]   (#676 trailing field)
    assert!(
        f.len() == 11 || f.len() == 12,
        "pointer line fields: {text:?}"
    );
    let old_txid: u64 = f[1].parse().expect("txid");
    let new_txid = old_txid + 777_000;
    // The intervening commit landed after the baseline record, so under
    // the #676 seq rule its pointer must order strictly after the
    // baseline pointer: carry the baseline record_seq + 1. (A legacy
    // 11-field baseline has no seq and parses as 0; +1 still orders
    // after it.)
    let old_seq: u64 = f[11..]
        .iter()
        .find_map(|t| t.strip_prefix("seq="))
        .map(|v| v.parse().expect("seq field"))
        .unwrap_or(0);
    let new_seq = old_seq + 1;
    // Rows 0 (px 10) and 2 (px 30), LSB-first, snapshot_end = 4.
    let bitmap = [0b0000_0101u8];
    assert_eq!(
        f[9].parse::<u64>().expect("bitmap_len"),
        bitmap.len() as u64,
        "test bitmap length must match the live pointer's"
    );
    std::fs::write(part_root.join(format!(".del-{new_txid}.bm")), bitmap)
        .expect("write intervening bitmap");
    let line = format!(
        "v1 {} {} {} {} {} {} {} {} {} {:08x} seq={}\n",
        new_txid,
        f[2],
        f[3],
        f[4],
        f[5],
        f[6],
        f[7], // snapshot_end
        2,    // deleted_count: rows 0 and 2
        bitmap.len(),
        esuyo_tsdb::ops::crc32c(&bitmap),
        new_seq
    );
    let tmp = part_root.join(".deleted.tmp");
    std::fs::write(&tmp, line).expect("write .deleted.tmp");
    std::fs::rename(&tmp, &pointer_path).expect("flip .deleted");
    new_txid
}

#[test]
fn manual_delete_stale_prev_pointer_resurrects_intervening_delete() {
    let _serial = PAUSE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let root: PathBuf = dir.path().to_path_buf();
    let (engine, state) = open(&root);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 10.0), \
             ('2026-12-11 10:00:01', 20.0), ('2026-12-11 10:00:02', 30.0), \
             ('2026-12-11 10:00:03', 40.0)",
        )
        .expect("insert");
    // Baseline tombstone (row 2) so the partition carries a pointer
    // whose format this test can preserve when simulating the
    // intervening commit.
    match engine
        .execute("DELETE FROM t WHERE px = 30.0")
        .expect("baseline delete")
    {
        QueryResult::Command { rows_affected, .. } => assert_eq!(rows_affected, 1),
        other => panic!("expected DELETE command, got {other:?}"),
    }
    assert_eq!(px_values(&engine), vec![10.0, 20.0, 40.0]);

    let part_root = root.join("2026.12.11").join("t");
    assert!(part_root.join(".deleted").exists(), "baseline pointer");

    // Pause a DELETE after its snapshot (prev = {row2}), before scan.
    arm_delete_pause_for("t");
    let worker_engine = Arc::clone(&engine);
    let worker =
        std::thread::spawn(move || worker_engine.execute("DELETE FROM t WHERE px >= 20.0"));
    let deadline = Instant::now() + Duration::from_secs(15);
    while !delete_pause_reached() {
        assert!(
            Instant::now() < deadline,
            "DELETE pause point never reached"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    // Intervening DeleteCommit lands on this node now: rows 0 and 2
    // are tombstoned (row 0 newly, by another leader's statement).
    write_intervening_pointer(&part_root);
    release_delete_pause();
    let res = worker.join().expect("delete worker");
    // The simulated commit is on disk only, so look after a restart.
    assert!(
        res.is_err(),
        "DELETE must refuse to overwrite a newer pointer: {res:?}"
    );

    // The resurrection (if any) is on disk too: it must also survive
    // — i.e. not happen — across a restart.
    drop(state);
    drop(engine);
    let (engine, _state) = open(&root);
    let live = px_values(&engine);
    assert!(
        !live.contains(&10.0),
        "px=10 resurrected after restart; live rows {live:?}"
    );
}
