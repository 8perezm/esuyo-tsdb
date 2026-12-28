//! #485: the #474 replay content proof must not false-accept an
//! UpdateCommit on an unsealed (0/0) layout when a later VACUUM
//! removed an earlier tombstone and thereby shifted physical
//! positions. On a 0/0 layout `body_rows`/`parted_crc` are both
//! the zero sentinel on both sides, so the descriptor pins cannot
//! tie a recorded position to the same physical row in the live
//! (successor) body; comparing patch values at recorded positions
//! then only proves value coincidence at whatever survivor now
//! sits there.
//!
//! Phase A constructs exactly that state deterministically (the
//! Dec-26 review probe `review474_crafted.rs`, adapted): a DELETE
//! tombstones physical position 0, an UPDATE at position 1 is
//! logged but its overlay is removed and the persisted floors are
//! advanced past it (injected state — see the reachability note in
//! jobs/durability/contentproof-485.md: fault point 9 fires after
//! the synced `.updated` pointer write, and floors persist only
//! after apply returns, so production cannot produce this state
//! today; the probe characterises the proof's soundness boundary
//! as a function of WAL + live body). A second UPDATE and a
//! VACUUM then bake the second update and shift survivors left,
//! so position 1 now names the row whose values coincidentally
//! equal both patches of the first update. Pre-fix, rewinding the
//! floors reopens exact-but-wrong (the targeted row keeps its old
//! `qty`); the fix must fence with the layout-mismatch refusal.
//!
//! Phase B is the paired positive control: the same shape with no
//! tombstone (VACUUM removes nothing, positions preserved) still
//! reopens exact through the proof — the fence is specific to the
//! position-shifting vacuum, not a blanket 0/0 rejection.
//!
//! Phase C (round-2 review P1): the tombstone sits BELOW no
//! patched position (pos 3 removed, patch at pos 1) — vacuum
//! `deleted_count = 1` but no recorded position moves, so the
//! legitimate replay must reopen exact. Phase D (boundary): the
//! tombstone is AT the patched position; binding is lost there
//! too and the replay must fence.

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::repl::log::{crc32c, Wal, WalConfig, WalSync};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    set_update_fault, Engine, EngineOptions, QueryResult, ReplConfig, ReplState,
    UPDATE_FAULT_BEFORE_APPLY_PUBLISH,
};

fn try_open_wal(root: &Path) -> Result<(Arc<Engine>, Arc<ReplState>), String> {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).map_err(|e| e.to_string())?;
    state.set_role(Role::Leader).map_err(|e| e.to_string())?;
    let wal = Wal::open(
        root.join("wal"),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Always,
        },
    )
    .map_err(|e| e.to_string())?;
    state.attach_wal(wal);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .map_err(|e| e.to_string())?;
    Ok((Arc::new(engine), state))
}

fn open_wal(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    try_open_wal(root).expect("engine open")
}

fn rows_of(engine: &Engine, table: &str) -> Vec<String> {
    match engine.execute(&format!("SELECT * FROM {table}")) {
        Ok(QueryResult::Rows(rs)) => {
            let mut rows: Vec<String> = rs.rows().iter().map(|r| format!("{r:?}")).collect();
            rows.sort();
            rows
        }
        other => panic!("SELECT * FROM {table} unexpected: {other:?}"),
    }
}

fn scalar_text(engine: &Engine, sql: &str) -> String {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => {
            let text = rs.to_text_rows();
            text.first()
                .and_then(|r| r.first().cloned())
                .flatten()
                .unwrap_or_default()
        }
        other => panic!("{sql} unexpected: {other:?}"),
    }
}

/// Rewrite the three persisted floors of `.repl_state` to `seq`
/// (recomputing the CRC trailer the loader verifies) — the same
/// frontier surgery the #474 regression test performs.
fn set_floors(root: &Path, seq: u64) {
    let state_path = root.join(".repl_state");
    let text = std::fs::read_to_string(&state_path).expect("repl_state");
    let crc_at = text.rfind("\ncrc=").expect("crc trailer");
    let body = &text[..=crc_at];
    let mut out = String::new();
    for line in body.lines() {
        if line.starts_with("applied_seq=")
            || line.starts_with("synced_seq=")
            || line.starts_with("seal_synced_seq=")
        {
            out.push_str(&format!("{}={}\n", line.split('=').next().unwrap(), seq));
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    let with_crc = format!("{out}crc={:08x}\n", crc32c(out.as_bytes()));
    std::fs::write(&state_path, with_crc).expect("write floors");
}

const CREATE: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, rid LONG) \
     CLUSTER BY (sym)";

#[test]
fn shifted_positions_on_unsealed_layout_must_fence_485() {
    // ---- Phase A: shifting VACUUM + coincidence -> fence. ----
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open_wal(&root);
        engine.execute(CREATE).expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 00:00:00','A',999.0,1,1), \
                 ('2026-12-11 00:00:00','B',1.0,10,2), \
                 ('2026-12-11 00:00:00','C',111.0,7,3), \
                 ('2026-12-11 00:00:00','D',2.0,20,4)",
            )
            .expect("insert");
        // Tombstone physical position 0 before the update, so the
        // later VACUUM shifts every survivor left by one.
        engine
            .execute("DELETE FROM t WHERE rid = 1")
            .expect("delete pos0");
        let pre_u1_seq = state.applied_seq();
        // U1 (px=111, qty=7 at pos 1) is logged durably; fault 9
        // fires after the `.updated` publish, then the probe
        // removes the pointer and advances the floors past U1 —
        // injected overlay loss (see module docs).
        set_update_fault(UPDATE_FAULT_BEFORE_APPLY_PUBLISH);
        let faulted = engine.execute("UPDATE t SET px = 111.0, qty = 7 WHERE rid = 2");
        set_update_fault(0);
        assert!(faulted.is_err(), "faulted UPDATE must fail: {faulted:?}");
        let u1_seq = state.wal().expect("wal").last_seq();
        assert!(u1_seq > pre_u1_seq, "U1 WAL record must exist");
        let updated_path = root.join("2026.12.11/t/.updated");
        assert!(updated_path.exists(), "fault 9 fires after pointer write");
        std::fs::remove_file(&updated_path).expect("remove .updated (injected)");
        drop(state);
        drop(engine);
        set_floors(&root, u1_seq);
        let (engine, state) = open_wal(&root);
        assert!(!updated_path.exists(), "U1 must stay skipped on reopen");
        // U2 touches only px at the same row; VACUUM bakes U2 and
        // removes the pos-0 tombstone, shifting rid=2 from pos 1
        // to pos 0 and rid=3 (px=111, qty=7) onto pos 1.
        engine
            .execute("UPDATE t SET px = 111.0 WHERE rid = 2")
            .expect("U2 overlay");
        let manifest_path = root.join("2026.12.11/t/.manifest");
        let pre_vacuum_manifest = std::fs::read(&manifest_path).ok();
        engine
            .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
            .expect("vacuum bakes U2 and shifts");
        // U1 was never applied anywhere: rid=2 keeps qty=10.
        assert_eq!(
            scalar_text(&engine, "SELECT qty FROM t WHERE rid = 2"),
            "10"
        );
        assert_eq!(
            scalar_text(&engine, "SELECT px FROM t WHERE rid = 2"),
            "111"
        );
        let live_rows = rows_of(&engine, "t");
        drop(state);
        drop(engine);
        // Rewind below U1: replay now faces U1 against the shifted
        // successor body. Accepting it would skip U1 forever.
        set_floors(&root, pre_u1_seq);
        if let Some(bytes) = &pre_vacuum_manifest {
            std::fs::write(&manifest_path, bytes).expect("restore stale manifest");
        }
        match try_open_wal(&root) {
            Ok((engine, _state)) => {
                let got = rows_of(&engine, "t");
                panic!(
                    "FALSE ACCEPT (#485): replay skipped U1 against the shifted \
                     body and reopened; rid=2 qty={} (live unapplied qty=10, \
                     U1 patches qty=7); live={live_rows:?} got={got:?}",
                    scalar_text(&engine, "SELECT qty FROM t WHERE rid = 2")
                );
            }
            Err(e) => {
                assert!(
                    e.contains("UpdateCommit layout mismatch"),
                    "shifted-position replay must fence with the layout \
                     mismatch refusal, got: {e}"
                );
            }
        }
    }
    // ---- Phase B: no tombstone, genuine bake -> exact. ----
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open_wal(&root);
        engine.execute(CREATE).expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 00:00:00','A',999.0,1,1), \
                 ('2026-12-11 00:00:00','B',1.0,10,2), \
                 ('2026-12-11 00:00:00','C',2.0,20,3), \
                 ('2026-12-11 00:00:00','D',3.0,30,4)",
            )
            .expect("insert");
        let pre_u1_seq = state.applied_seq();
        engine
            .execute("UPDATE t SET px = 111.0, qty = 7 WHERE rid = 2")
            .expect("update applied live");
        let manifest_path = root.join("2026.12.11/t/.manifest");
        let pre_vacuum_manifest = std::fs::read(&manifest_path).ok();
        engine
            .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
            .expect("vacuum with no tombstones");
        assert_eq!(scalar_text(&engine, "SELECT qty FROM t WHERE rid = 2"), "7");
        let live_rows = rows_of(&engine, "t");
        drop(state);
        drop(engine);
        set_floors(&root, pre_u1_seq);
        if let Some(bytes) = &pre_vacuum_manifest {
            std::fs::write(&manifest_path, bytes).expect("restore stale manifest");
        }
        let (engine, _state) = try_open_wal(&root)
            .expect("no-shift 0/0 vacuum replay must still accept (paired control)");
        assert_eq!(
            rows_of(&engine, "t"),
            live_rows,
            "no-shift reopen must be exact"
        );
    }
    // ---- Phase C (review P1, round 2): tombstone ABOVE every
    // patched position. The vacuum removes pos 3 only; the patched
    // row at pos 1 does not move, so the legitimate #474 replay
    // must reopen EXACT — no fault injection anywhere. Round-1
    // code fenced this on deleted_count > 0 alone (red here). ----
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open_wal(&root);
        engine.execute(CREATE).expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 00:00:00','A',999.0,1,1), \
                 ('2026-12-11 00:00:00','B',1.0,10,2), \
                 ('2026-12-11 00:00:00','C',111.0,7,3), \
                 ('2026-12-11 00:00:00','D',2.0,20,4)",
            )
            .expect("insert");
        engine
            .execute("DELETE FROM t WHERE rid = 4")
            .expect("delete pos3 (above patch)");
        let pre_u1_seq = state.applied_seq();
        engine
            .execute("UPDATE t SET px = 111.0, qty = 7 WHERE rid = 2")
            .expect("update applied live");
        let manifest_path = root.join("2026.12.11/t/.manifest");
        let pre_vacuum_manifest = std::fs::read(&manifest_path).ok();
        engine
            .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
            .expect("vacuum bakes update, removes only pos3");
        assert_eq!(scalar_text(&engine, "SELECT qty FROM t WHERE rid = 2"), "7");
        let live_rows = rows_of(&engine, "t");
        drop(state);
        drop(engine);
        set_floors(&root, pre_u1_seq);
        if let Some(bytes) = &pre_vacuum_manifest {
            std::fs::write(&manifest_path, bytes).expect("restore stale manifest");
        }
        let (engine, _state) = try_open_wal(&root).unwrap_or_else(|e| {
            panic!(
                "P1 FALSE FENCE (#485 round 2): legitimate replay with tombstone \
                 above patched positions refused boot: {e}"
            )
        });
        assert_eq!(
            rows_of(&engine, "t"),
            live_rows,
            "P1: non-shifting vacuum reopen must be exact"
        );
    }
    // ---- Phase D (boundary): tombstone AT the patched position
    // fences (deleted_min_pos <= max patched position). The row
    // itself is removed by the vacuum, so position binding is
    // lost at equality too. ----
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open_wal(&root);
        engine.execute(CREATE).expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 00:00:00','A',999.0,1,1), \
                 ('2026-12-11 00:00:00','B',1.0,10,2), \
                 ('2026-12-11 00:00:00','C',111.0,7,3), \
                 ('2026-12-11 00:00:00','D',2.0,20,4)",
            )
            .expect("insert");
        let pre_u1_seq = state.applied_seq();
        engine
            .execute("UPDATE t SET px = 111.0, qty = 7 WHERE rid = 2")
            .expect("update applied live");
        engine
            .execute("DELETE FROM t WHERE rid = 2")
            .expect("delete patched row (tombstone at pos1)");
        let manifest_path = root.join("2026.12.11/t/.manifest");
        let pre_vacuum_manifest = std::fs::read(&manifest_path).ok();
        engine
            .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
            .expect("vacuum removes patched row");
        drop(state);
        drop(engine);
        set_floors(&root, pre_u1_seq);
        if let Some(bytes) = &pre_vacuum_manifest {
            std::fs::write(&manifest_path, bytes).expect("restore stale manifest");
        }
        match try_open_wal(&root) {
            Ok((engine, _state)) => {
                panic!(
                    "Phase D FALSE ACCEPT (#485 round 2): tombstone at patched \
                     position must fence; reopened rows={:?}",
                    rows_of(&engine, "t")
                );
            }
            Err(e) => {
                assert!(
                    e.contains("UpdateCommit layout mismatch"),
                    "Phase D must fence with layout mismatch, got: {e}"
                );
            }
        }
    }
    eprintln!(
        "shifted_positions_on_unsealed_layout_must_fence_485 cases examined: \
         N=4 (shifted vacuum fences, unshifted vacuum exact, \
         tombstone-above exact [P1], tombstone-at fences)"
    );
}
