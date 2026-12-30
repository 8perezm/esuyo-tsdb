//! #516: snapshot install must hold the data-directory lock for the
//! whole swap, so a second process can never take the root (as
//! writer, or by creating/reconciling a fresh root inside the swap
//! window) at any instant of the install.
//!
//! Deterministic shape: the fault-inject swap pause hook stops the
//! install at two points (1 = engine closed for the swap, 2 =
//! mid-swap) while a probe *child process* tries to open the
//! follower root. A probe that comes up as writer is held open
//! until the next hook point (or the end of the install) releases
//! it, so on the pre-fix tree the follower's reacquire contends
//! with a live writer and degrades to read-only: the assertions
//! below (probe not writer at either point, install succeeds,
//! follower still writer afterwards) fail on the base tree for
//! exactly the reported reason.
//!
//! Two shapes run the same probes:
//! - directory locks supported (real filesystem): the mid-swap
//!   probe lands in the window where the root path is missing /
//!   being exchanged, which a second process must not be able to
//!   exploit (fresh-root creation or startup reconciliation
//!   stealing the old tree back mid-install).
//! - directory locks unsupported (the #514 fallback, simulated with
//!   `arm_dir_lock_unsupported_for`): only the `.lock` file stands
//!   between two writers, so the old `.lock` fd and the incoming
//!   tree's pre-locked `.lock` must be held across the whole swap.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[cfg(feature = "server")]
use esuyo_tsdb::{Database, Engine, EngineOptions, ReplConfig, ReplState, Role};

const CHILD_ENV: &str = "SNAPLOCK516_CHILD";
const DIR_ENV: &str = "SNAPLOCK516_DIR";
const OUT_ENV: &str = "SNAPLOCK516_OUT";
const GO_ENV: &str = "SNAPLOCK516_GO";

/// Bounded wait for a file to appear (50 ms polls, `secs` budget).
fn wait_file(path: &Path, secs: u64) -> bool {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < deadline {
        if path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    path.exists()
}

/// Child-process role: try to open the follower root, report the
/// outcome (`writer` / `readonly` / `err:<msg>`) to the out file,
/// and - only when writer - hold the database open until the go
/// file appears (max 20 s), so the parent's install can contend
/// with a live second writer exactly as in the bug.
#[cfg(feature = "server")]
fn child_role() -> bool {
    if std::env::var_os(CHILD_ENV).is_none() {
        return false;
    }
    let dir = PathBuf::from(std::env::var(DIR_ENV).expect("child dir"));
    let out = PathBuf::from(std::env::var(OUT_ENV).expect("child out"));
    let go = PathBuf::from(std::env::var(GO_ENV).expect("child go"));
    match Database::open(&dir) {
        Ok(db) => {
            let writer = !db.is_read_only();
            fs::write(&out, if writer { "writer" } else { "readonly" }).expect("child write");
            if writer {
                let _ = wait_file(&go, 20);
            }
        }
        Err(e) => {
            let msg = e.to_string();
            let msg: String = msg.chars().take(300).collect();
            let _ = fs::write(&out, format!("err:{msg}"));
        }
    }
    true
}

/// One probe child spawned at a hook point, with its outcome.
struct Probe {
    result: String,
    child: Option<Child>,
    go: PathBuf,
}

/// Release every held probe child (write its go file) and reap it
/// (bounded; the child self-exits once released, 20 s worst case).
fn release_probes(probes: &Arc<Mutex<Vec<Probe>>>) {
    let mut held: Vec<Probe> = Vec::new();
    {
        let mut g = probes.lock().unwrap();
        let rest: Vec<Probe> = g.drain(..).collect();
        held.extend(rest);
    }
    for mut p in held {
        let _ = fs::write(&p.go, "go");
        if let Some(mut child) = p.child.take() {
            let deadline = Instant::now() + Duration::from_secs(25);
            loop {
                match child.try_wait() {
                    Ok(Some(_)) => break,
                    Ok(None) if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(50));
                    }
                    _ => {
                        let _ = child.kill();
                        let _ = child.wait();
                        break;
                    }
                }
            }
        }
    }
}

/// Spawn one probe child for `point` and wait (bounded) for its
/// verdict. The child stays in `probes` (holding its writer lock,
/// if it won one) until the next hook point releases it.
fn run_probe(test_name: &str, root: &Path, probe_dir: &Path, point: i64) -> Probe {
    let out = probe_dir.join(format!("probe-{point}.out"));
    let go = probe_dir.join(format!("probe-{point}.go"));
    let exe = std::env::current_exe().expect("current exe");
    let child = Command::new(exe)
        .args(["--exact", test_name, "--nocapture"])
        .env(CHILD_ENV, "1")
        .env(DIR_ENV, root)
        .env(OUT_ENV, &out)
        .env(GO_ENV, &go)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn probe child");
    let ready = wait_file(&out, 30);
    let result = if ready {
        fs::read_to_string(&out).unwrap_or_default()
    } else {
        "timeout".to_string()
    };
    Probe {
        result: result.trim().to_string(),
        child: Some(child),
        go,
    }
}

#[cfg(feature = "server")]
fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        mode: esuyo_tsdb::ReplMode::Manual,
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

#[cfg(feature = "server")]
fn seed(engine: &Engine) {
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.5)")
        .expect("insert");
}

#[cfg(feature = "server")]
fn count(engine: &Engine) -> i64 {
    match engine.execute("SELECT COUNT(*) FROM t").expect("count") {
        esuyo_tsdb::QueryResult::Rows(rs) => match rs.rows().first() {
            Some(row) => match row.first() {
                Some(esuyo_tsdb::Value::Long(n)) => *n,
                other => panic!("unexpected count value: {other:?}"),
            },
            other => panic!("unexpected count row: {other:?}"),
        },
        other => panic!("unexpected count result: {other:?}"),
    }
}

/// Shared body of both shapes. `unsupported` arms the simulated
/// directory-lock fallback before the follower opens (so its guard
/// holds no directory lock at all).
#[cfg(feature = "server")]
fn run_install_probes(test_name: &str, unsupported: bool) {
    use esuyo_tsdb::repl::snapshot::{
        create_snapshot, install_snapshot, set_snapshot_swap_pause_hook,
    };
    assert!(!unsupported || cfg!(feature = "fault-inject"));

    let tmp = tempfile::tempdir().expect("tempdir");
    let leader_root = tmp.path().join("leader");
    let follower_root = tmp.path().join("follower");
    let snap_dir = tmp.path().join("snap");
    let probe_dir = tmp.path().join("probes");
    fs::create_dir_all(&probe_dir).expect("probe dir");

    let (leader, lstate) = repl_engine(&leader_root, Role::Leader, "snaplock-leader");
    seed(&leader);
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot");
    drop(leader);
    drop(lstate);

    if unsupported {
        // Follower opens under the fallback from the start: no
        // directory lock exists anywhere in this shape.
        #[cfg(feature = "fault-inject")]
        {
            esuyo_tsdb::arm_dir_lock_unsupported_for(&follower_root);
            esuyo_tsdb::arm_dir_lock_unsupported_for(&snap_dir);
        }
    }
    let (follower, fstate) = repl_engine(&follower_root, Role::Replica, "snaplock-follower");
    // Seed under the Leader role (a Replica refuses direct writes),
    // then flip back to Replica for the install.
    let _ = fstate.set_role(Role::Leader);
    seed(&follower);
    let _ = fstate.set_role(Role::Replica);
    assert_eq!(count(&follower), 1, "follower seed");

    let probes: Arc<Mutex<Vec<Probe>>> = Arc::new(Mutex::new(Vec::new()));
    {
        let probes_hook = Arc::clone(&probes);
        let root_hook = follower_root.clone();
        let dir_hook = probe_dir.clone();
        let name_hook = test_name.to_string();
        let hook: Arc<dyn Fn(i64) + Send + Sync> = Arc::new(move |point| {
            // Release the previous point's probe before probing the
            // next point, so at most one probe writer is live.
            release_probes(&probes_hook);
            let probe = run_probe(&name_hook, &root_hook, &dir_hook, point);
            probes_hook.lock().unwrap().push(probe);
        });
        set_snapshot_swap_pause_hook(1, Some(hook));
    }
    let installed = install_snapshot(&follower, &fstate, &snap_dir, &manifest, false);
    set_snapshot_swap_pause_hook(1, None);
    release_probes(&probes);
    if unsupported {
        #[cfg(feature = "fault-inject")]
        {
            esuyo_tsdb::disarm_dir_lock_unsupported_for(&follower_root);
            esuyo_tsdb::disarm_dir_lock_unsupported_for(&snap_dir);
        }
    }
    // Re-read the recorded verdicts from a fresh probe channel:
    // the hook stored them in `probes`, now released/drained, so
    // recover the points' results from the out files.
    let results: Vec<(i64, String)> = [1i64, 2i64]
        .iter()
        .map(|p| {
            let out = probe_dir.join(format!("probe-{p}.out"));
            let r = fs::read_to_string(&out).unwrap_or_default();
            (*p, r.trim().to_string())
        })
        .collect();
    eprintln!(
        "snaplock516[{test_name}] mid-install probes (N={}): {results:?}",
        results.len()
    );

    installed.expect("install must succeed despite mid-install probes");
    for (point, result) in &results {
        assert_ne!(
            result, "writer",
            "second process opened the follower root as WRITER at swap point {point} \
             (results: {results:?})"
        );
        assert!(
            result == "readonly" || result.starts_with("err:"),
            "probe at swap point {point} inconclusive: {result:?} (all: {results:?})"
        );
    }
    // The follower itself must still be the writer after install:
    // a write goes through (a read-only follower would refuse)
    // and sees exactly the snapshot row plus its own.
    assert_eq!(count(&follower), 1, "snapshot row installed");
    // The write must pass both gates: flip to Leader so the repl
    // role gate admits it - a read-only (lock-lost) follower would
    // still refuse with the lock error.
    let _ = fstate.set_role(Role::Leader);
    follower
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:01', 2.5)")
        .expect("follower write after install (must not be read-only)");
    let _ = fstate.set_role(Role::Replica);
    assert_eq!(count(&follower), 2, "post-install write landed");

    // And after the install a second process is still not a writer.
    let after = run_probe(test_name, &follower_root, &probe_dir, 3);
    let after_result = after.result.clone();
    if let Some(mut child) = after.child {
        let _ = fs::write(&after.go, "go");
        let _ = child.wait();
    }
    assert_ne!(
        after_result, "writer",
        "second process writer after install (probe N=3 incl. after-install)"
    );
}

#[cfg(all(feature = "server", unix))]
#[test]
fn second_process_refused_during_snapshot_install_dir_locks() {
    if child_role() {
        return;
    }
    run_install_probes(
        "second_process_refused_during_snapshot_install_dir_locks",
        false,
    );
}

/// Round-2 regression (merge check, #516 branch): dropping a
/// replicated engine (and its `ReplState`) must release everything
/// that makes a second replicated open on the same root refuse -
/// the #617 writer claim and the data-directory lock - so a fresh
/// replicated engine on the same root, in the same process, opens
/// as writer. Exercises the shape that failed in
/// `move_cold_dml_339` (tiered root, MOVE, reopen) without pgwire,
/// looped on one root so a lingering holder is caught: N=40
/// drop-then-reopen cycles, each must claim writer and see the row.
#[cfg(all(feature = "server", unix))]
#[test]
fn drop_then_reopen_replicated_engine_same_process() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("db");
    let warm = tmp.path().join("warm");
    let tiers = || vec![("warm".to_string(), warm.clone())];
    let open = |hot: &Path, tiers: Vec<(String, PathBuf)>| {
        let state = ReplState::new(
            hot.to_path_buf(),
            ReplConfig {
                node_id: "drop-reopen".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Engine::open_with_options(
            hot,
            EngineOptions {
                tiers,
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("open replicated engine after drop");
        (Arc::new(engine), state)
    };

    let (engine, state) = open(&hot, tiers());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.5)")
        .expect("insert");
    engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER warm")
        .expect("move to warm");
    drop(engine);
    drop(state);

    const N: usize = 40;
    for iter in 0..N {
        let (engine, state) = open(&hot, tiers());
        assert_eq!(count(&engine), 1, "row survives reopen iter {iter}");
        engine
            .execute("UPDATE t SET px = 2.5")
            .expect("write after reopen");
        drop(engine);
        drop(state);
    }
    eprintln!("drop-then-reopen cycles examined N={N}");
}

#[cfg(all(feature = "server", unix, feature = "fault-inject"))]
#[test]
fn second_process_refused_during_snapshot_install_lock_file_fallback() {
    if child_role() {
        return;
    }
    run_install_probes(
        "second_process_refused_during_snapshot_install_lock_file_fallback",
        true,
    );
}
