//! Issue #307: SEAL/COMPRESS/tier-MOVE on an empty or nonexistent
//! date must be a no-op that creates nothing (success, 0 rows
//! affected), ALTER (ADD/DROP/RENAME) after such a statement must
//! apply cleanly in WAL and 3-node Raft modes, restart must boot
//! with rows exact, and `verify_data_dir` must flag a schema-less
//! partition holding `CURRENT`/column files as corrupt. Defensive:
//! a provably empty schema-less partition is skipped+removed by
//! ALTER publish (boot leaves it in place — orphan cleanup belongs
//! to the #303 sweep); a schema-less partition with data stays a
//! loud error. A directory holding only `.seg-*` staging files is
//! never flagged by verify-data (#303 shape).

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, WalSync};

const CREATE: &str =
    "CREATE TABLE t1 (ts TIMESTAMP, k LONG, v LONG, sym SYMBOL, txt TEXT) CLUSTER BY (sym)";

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn affected(res: QueryResult) -> u64 {
    match res {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("expected command result, got {other:?}"),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn scalar(engine: &Engine, sql: &str) -> String {
    text_rows(engine, sql)[0][0]
        .clone()
        .unwrap_or_else(|| panic!("null scalar for {sql}"))
}

fn count(engine: &Engine) -> i64 {
    scalar(engine, "SELECT COUNT(*) FROM t1")
        .parse()
        .expect("count")
}

/// Manual-WAL (replicated leader) engine, as in `auto_seal.rs`.
fn wal_engine(root: &Path) -> Engine {
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "leader".into(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open wal engine")
}

fn seed(engine: &Engine) {
    ok(engine, CREATE);
    ok(
        engine,
        "INSERT INTO t1 VALUES ('2026-04-11 00:00:01',1,10,'AAA','alpha')",
    );
    ok(
        engine,
        "INSERT INTO t1 VALUES ('2026-04-11 00:00:02',2,20,'BBB','beta')",
    );
}

/// The exact pre-fix skeleton: `CURRENT` + a generation of
/// zero-length column files (TEXT var offsets = one zero u64),
/// `.layout` pinning 0 body rows, and no `.schema`.
fn fabricate_empty_skeleton(root: &Path, date_dir: &str) -> PathBuf {
    let part = root.join(date_dir).join("t1");
    let gen = part.join("gen-000001");
    fs::create_dir_all(&gen).expect("gen dir");
    fs::write(part.join("CURRENT"), "gen-000001\n").expect("CURRENT");
    for col in ["ts", "k", "v", "sym"] {
        fs::write(gen.join(col), b"").expect("empty column");
    }
    fs::write(gen.join("txt"), vec![0u8; 8]).expect("empty var offsets");
    fs::write(gen.join("txt~var"), b"").expect("empty var blob");
    fs::write(part.join(".layout"), "v1 1 0 00000000 00000000\n").expect(".layout");
    part
}

/// An existing partition directory holding a real `.schema` and
/// zero-length column files (legacy root-resident shape, 0 rows).
fn fabricate_existing_empty_partition(root: &Path, date_dir: &str) {
    let seeded = root.join("2026.04.11").join("t1");
    let schema = fs::read(seeded.join(".schema")).expect("seeded .schema");
    let part = root.join(date_dir).join("t1");
    fs::create_dir_all(&part).expect("partition dir");
    fs::write(part.join(".schema"), schema).expect(".schema");
    for col in ["ts", "k", "v", "sym"] {
        fs::write(part.join(col), b"").expect("empty column");
    }
    fs::write(part.join("txt"), vec![0u8; 8]).expect("empty var offsets");
    fs::write(part.join("txt~var"), b"").expect("empty var blob");
}

// ---------------------------------------------------------------------------
// WAL mode: hunt repro (seal-empty -> COMPRESS-empty -> ALTER -> restart)
// ---------------------------------------------------------------------------

#[test]
fn seal_compress_empty_then_alter_restart_wal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = wal_engine(&root);
    seed(&engine);

    // Hunt repro, negative on pre-fix main: SEAL on the empty date.
    let res = ok(&engine, "SEAL TABLE t1 FOR DATE '2026-04-10'");
    assert_eq!(affected(res), 0, "seal-empty must report 0");
    assert!(
        !root.join("2026.04.10").exists(),
        "seal-empty must create nothing"
    );
    let res = ok(&engine, "COMPRESS TABLE t1 FOR DATE '2026-04-10'");
    assert_eq!(affected(res), 0, "compress-empty must report 0");
    assert!(
        !root.join("2026.04.10").exists(),
        "compress-empty must create nothing"
    );
    let res = ok(&engine, "VACUUM TABLE t1 FOR DATE '2026-04-10'");
    assert_eq!(affected(res), 0);
    assert!(!root.join("2026.04.10").exists());

    // Existing zero-row partition: still a no-op creating nothing.
    fabricate_existing_empty_partition(&root, "2026.04.09");
    let res = ok(&engine, "SEAL TABLE t1 FOR DATE '2026-04-09'");
    assert_eq!(affected(res), 0);
    assert!(
        !root.join("2026.04.09").join("t1").join("CURRENT").exists(),
        "seal of a 0-row partition must not publish a generation"
    );
    let res = ok(&engine, "COMPRESS TABLE t1 FOR DATE '2026-04-09'");
    assert_eq!(affected(res), 0);
    assert!(
        !root.join("2026.04.09").join("t1").join("CURRENT").exists(),
        "compress of a 0-row partition must not publish a generation"
    );

    // The hunt's poison sequence: ALTER right after seal-empty.
    ok(&engine, "ALTER TABLE t1 ADD COLUMN extra LONG DEFAULT 7");
    assert_eq!(scalar(&engine, "SELECT SUM(extra) FROM t1"), "14");
    ok(&engine, "ALTER TABLE t1 DROP COLUMN extra");
    ok(&engine, "ALTER TABLE t1 RENAME COLUMN v TO value");
    ok(
        &engine,
        "INSERT INTO t1 VALUES ('2026-04-11 00:00:03',3,30,'CCC','gamma')",
    );
    assert_eq!(count(&engine), 3);
    assert_eq!(scalar(&engine, "SELECT SUM(value) FROM t1"), "60");
    assert_eq!(scalar(&engine, "SELECT SUM(k) FROM t1"), "6");
    assert!(
        !root.join("2026.04.10").exists(),
        "no skeleton may appear after ALTER"
    );
    drop(engine);

    // Restart: boots, ALTERs applied, rows exact.
    let engine = wal_engine(&root);
    assert_eq!(count(&engine), 3);
    assert_eq!(scalar(&engine, "SELECT SUM(value) FROM t1"), "60");
    ok(
        &engine,
        "INSERT INTO t1 VALUES ('2026-04-11 00:00:04',4,40,'DDD','delta')",
    );
    assert_eq!(count(&engine), 4);
    assert_eq!(scalar(&engine, "SELECT SUM(value) FROM t1"), "100");
}

// ---------------------------------------------------------------------------
// Standalone + tiers: MOVE on empty/nonexistent dates, then ALTER + restart
// ---------------------------------------------------------------------------

#[test]
fn seal_compress_move_empty_then_alter_restart_tiered() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("hot");
    let warm = dir.path().join("warm");
    fs::create_dir_all(&warm).expect("warm root");
    let open = |hot: &Path, warm: &Path| {
        Engine::open_with_options(
            hot,
            EngineOptions {
                tiers: vec![("warm".to_string(), warm.to_path_buf())],
                ..Default::default()
            },
        )
        .expect("open tiered engine")
    };
    let engine = open(&hot, &warm);
    seed(&engine);

    let res = ok(&engine, "SEAL TABLE t1 FOR DATE '2026-04-10'");
    assert_eq!(affected(res), 0);
    let res = ok(&engine, "COMPRESS TABLE t1 FOR DATE '2026-04-10'");
    assert_eq!(affected(res), 0);
    assert!(!hot.join("2026.04.10").exists(), "nothing created in hot");

    // MOVE on a nonexistent date: no-op success, creates nothing.
    let res = ok(&engine, "MOVE PARTITION '2026-04-10' TO TIER warm");
    assert_eq!(affected(res), 0);
    assert!(!warm.join("2026.04.10").exists(), "nothing created in warm");
    assert!(!hot.join("2026.04.10").exists());

    // MOVE on an existing zero-row partition date, then ALTER it there.
    fabricate_existing_empty_partition(&hot, "2026.04.09");
    let res = ok(&engine, "MOVE PARTITION '2026-04-09' TO TIER warm");
    assert_eq!(affected(res), 1, "existing empty date dir moves normally");
    assert!(warm.join("2026.04.09").join("t1").join(".schema").is_file());
    ok(&engine, "ALTER TABLE t1 ADD COLUMN extra LONG DEFAULT 7");
    assert_eq!(scalar(&engine, "SELECT SUM(extra) FROM t1"), "14");
    ok(&engine, "ALTER TABLE t1 DROP COLUMN extra");
    ok(&engine, "ALTER TABLE t1 RENAME COLUMN v TO value");
    assert_eq!(count(&engine), 2);
    assert_eq!(scalar(&engine, "SELECT SUM(value) FROM t1"), "30");
    drop(engine);

    let engine = open(&hot, &warm);
    assert_eq!(count(&engine), 2);
    assert_eq!(scalar(&engine, "SELECT SUM(value) FROM t1"), "30");
    ok(
        &engine,
        "INSERT INTO t1 VALUES ('2026-04-11 00:00:05',5,50,'EEE','eps')",
    );
    assert_eq!(scalar(&engine, "SELECT SUM(value) FROM t1"), "80");
}

// ---------------------------------------------------------------------------
// Defensive: provably empty schema-less partition (boot + ALTER skip);
// schema-less partition WITH data stays a loud error.
// ---------------------------------------------------------------------------

#[test]
fn defensive_boot_and_alter_skip_empty_schema_less() {
    // (a) Fabricated while the engine runs: ALTER must skip+remove
    // it, apply cleanly, and leave rows exact.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    seed(&engine);
    let skeleton = fabricate_empty_skeleton(&root, "2026.04.10");
    ok(&engine, "ALTER TABLE t1 ADD COLUMN extra LONG DEFAULT 7");
    assert!(!skeleton.exists(), "ALTER must remove the empty skeleton");
    assert_eq!(scalar(&engine, "SELECT SUM(extra) FROM t1"), "14");
    drop(engine);

    // (b) Fabricated while stopped: boot tolerates it in place
    // (boot-time orphan cleanup belongs to the #303 sweep, not
    // this fix), and the first ALTER skips+removes it via the
    // publish-path defensive instead of poisoning.
    let skeleton = fabricate_empty_skeleton(&root, "2026.04.08");
    let engine = Engine::open(&root).expect("reopen must boot");
    assert!(
        skeleton.exists(),
        "boot leaves the skeleton for the #303 sweep (no second sweep here)"
    );
    assert_eq!(count(&engine), 2);
    assert_eq!(scalar(&engine, "SELECT SUM(extra) FROM t1"), "14");
    ok(&engine, "ALTER TABLE t1 ADD COLUMN extra2 LONG DEFAULT 1");
    assert!(
        !skeleton.exists(),
        "ALTER publish must remove the empty skeleton"
    );
    drop(engine);

    // (c) Schema-less partition WITH data: boot leaves it, ALTER
    // fails loudly, and the standalone node keeps accepting writes.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    seed(&engine);
    drop(engine);
    let data_part = fabricate_empty_skeleton(&root, "2026.04.07");
    // One real row of timestamp bytes in the live generation.
    fs::write(data_part.join("gen-000001").join("ts"), vec![1u8; 8]).expect("data ts");
    fs::write(data_part.join(".layout"), "v1 1 1 00000000 00000000\n").expect(".layout");
    let engine = Engine::open(&root).expect("reopen with data schema-less partition");
    assert!(
        data_part.exists(),
        "boot must not remove a schema-less partition holding data"
    );
    let err = engine
        .execute("ALTER TABLE t1 ADD COLUMN extra LONG DEFAULT 7")
        .expect_err("ALTER over a data-bearing schema-less partition must fail loudly");
    assert!(
        err.to_string().contains(".schema"),
        "loud error must name .schema: {err}"
    );
    // Standalone failure is clean: writes continue, rows exact.
    ok(
        &engine,
        "INSERT INTO t1 VALUES ('2026-04-11 00:00:09',9,90,'ZZZ','zed')",
    );
    assert_eq!(count(&engine), 3);
    assert_eq!(scalar(&engine, "SELECT SUM(v) FROM t1"), "120");
}

// ---------------------------------------------------------------------------
// #331: staging entries mean "not provably empty" — ALTER skips and
// preserves them; verify-data flags the shape corrupt only when a
// CURRENT/column files are also present without `.schema`.
// ---------------------------------------------------------------------------

#[test]
fn mid_copy_staging_preserved_by_alter_and_flagged_by_verify() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    seed(&engine);

    // The review's fabricated mid-COPY shape: root-level segment
    // staging + a copy tmp dir beside an empty CURRENT generation,
    // no `.schema` (the #303 land shape for a new date).
    let part = fabricate_empty_skeleton(&root, "2026.04.20");
    fs::write(part.join(".seg-999--ts"), b"staged-ts").expect(".seg ts");
    fs::write(part.join(".seg-999--k"), b"staged-k").expect(".seg k");
    fs::create_dir_all(part.join(".copy-tmp-999")).expect(".copy-tmp dir");

    // ALTER must skip+preserve (never delete staging, never poison).
    ok(&engine, "ALTER TABLE t1 ADD COLUMN extra LONG DEFAULT 7");
    assert!(
        part.join(".seg-999--ts").is_file(),
        "ALTER must never remove .seg-* staging"
    );
    assert!(
        part.join(".copy-tmp-999").is_dir(),
        "ALTER must never remove .copy-tmp-*"
    );
    assert_eq!(count(&engine), 2);
    assert_eq!(scalar(&engine, "SELECT SUM(extra) FROM t1"), "14");
    drop(engine);

    // verify-data: CURRENT + staging but no `.schema` is corrupt.
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify mid-copy shape");
    let flagged = reports
        .iter()
        .find(|(p, _)| p.ends_with("2026.04.20/t1"))
        .expect("mid-copy shape reported");
    assert!(!flagged.1.is_clean(), "CURRENT without .schema is corrupt");
    assert!(
        flagged.1.meta_issues.iter().any(|i| i.contains(".schema")),
        "issue must name .schema: {:?}",
        flagged.1.meta_issues
    );

    // Staging-only (no CURRENT, no live columns): pending, not corrupt.
    let seg_part = root.join("2026.04.21").join("t1");
    fs::create_dir_all(&seg_part).expect("seg-only dir");
    fs::write(seg_part.join(".seg-42--ts"), b"x").expect(".seg file");
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify staging-only");
    let pending = reports
        .iter()
        .find(|(p, _)| p.ends_with("2026.04.21/t1"))
        .expect("staging-only reported as pending");
    assert!(
        pending
            .1
            .meta_warns
            .iter()
            .any(|w| w.contains("pending COPY recovery")),
        "staging-only must be pending COPY recovery: {:?}",
        pending.1.meta_warns
    );
    assert!(pending.1.is_clean(), "staging-only is not corrupt");
}

// ---------------------------------------------------------------------------
// verify-data: schema-less partition with CURRENT/column files is corrupt
// ---------------------------------------------------------------------------

#[test]
fn verify_data_flags_schema_less_partition() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    seed(&engine);
    drop(engine);

    // Healthy control: the seeded partition verifies clean.
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify healthy");
    let seeded = reports
        .iter()
        .find(|(p, _)| p.ends_with("2026.04.11/t1"))
        .expect("seeded partition reported");
    assert!(
        seeded.1.is_clean(),
        "healthy tree must verify clean: {:?}",
        seeded.1.meta_issues
    );

    // Delete .schema from the data partition: now corrupt (rc=1 path).
    let part = root.join("2026.04.11").join("t1");
    fs::remove_file(part.join(".schema")).expect("remove .schema");
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify schema-less");
    let flagged = reports
        .iter()
        .find(|(p, _)| p.ends_with("2026.04.11/t1"))
        .expect("schema-less data partition must be reported, not skipped");
    assert!(
        !flagged.1.is_clean(),
        "schema-less data partition is corrupt"
    );
    assert!(
        flagged.1.meta_issues.iter().any(|i| i.contains(".schema")),
        "issue must name .schema: {:?}",
        flagged.1.meta_issues
    );

    // The empty skeleton (CURRENT + zero-length columns, no
    // .schema) is flagged too; a descriptor-only dir is not a
    // partition and stays unreported.
    fabricate_empty_skeleton(&root, "2026.04.10");
    let stray = root.join("2026.04.06").join("t1");
    fs::create_dir_all(&stray).expect("stray dir");
    fs::write(stray.join(".attrs"), "").expect(".attrs");
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify skeleton");
    assert!(
        reports
            .iter()
            .any(|(p, r)| p.ends_with("2026.04.10/t1") && !r.is_clean()),
        "empty CURRENT skeleton must be flagged corrupt"
    );
    assert!(
        !reports.iter().any(|(p, _)| p.ends_with("2026.04.06/t1")),
        "descriptor-only dir must stay unreported"
    );
    // #303/#331 shape: a directory holding only `.seg-*` staging
    // files (uncommitted COPY land) without `.schema` is reported
    // as pending COPY recovery (WARN, not corrupt, rc unaffected) —
    // never silent, never an error.
    let seg_only = root.join("2026.04.05").join("t1");
    fs::create_dir_all(&seg_only).expect("seg-only dir");
    fs::write(seg_only.join(".seg-1-ts"), b"staged").expect(".seg file");
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify seg-only");
    let pending = reports
        .iter()
        .find(|(p, _)| p.ends_with("2026.04.05/t1"))
        .expect(".seg-*-only staging dir must be reported as pending");
    assert!(
        pending.1.meta_issues.is_empty(),
        "staging-only is not corrupt: {:?}",
        pending.1.meta_issues
    );
    assert!(
        pending
            .1
            .meta_warns
            .iter()
            .any(|w| w.contains("pending COPY recovery")),
        "staging-only must print pending COPY recovery: {:?}",
        pending.1.meta_warns
    );
    assert!(
        pending.1.is_clean(),
        "pending COPY recovery is not corruption"
    );
    eprintln!(
        "verify-data schema-less cases examined: N={}",
        reports.len()
    );
}

// ---------------------------------------------------------------------------
// 3-node Raft: seal/compress-empty + ALTER on the leader, cold restart
// ---------------------------------------------------------------------------

mod raft {
    use super::*;
    use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
    use esuyo_tsdb::repl::raft::{
        start_raft_node, FaultControl, RaftConfig, RaftReadMode, RaftRuntime,
    };

    fn free_addr() -> String {
        let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind0");
        let port = l.local_addr().expect("local addr").port();
        drop(l);
        format!("127.0.0.1:{port}")
    }

    fn make_engine(root: &Path, id: u64) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            mode: ReplMode::Raft,
            node_id: id.to_string(),
            initial_role: Some(Role::Replica),
            wal_sync: WalSync::Batch,
            wal_segment_bytes: 1 << 20,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("raft repl state");
        let engine = Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine open");
        (Arc::new(engine), state)
    }

    struct Node {
        id: u64,
        _dir: tempfile::TempDir,
        root: PathBuf,
        addr: String,
        engine: Option<Arc<Engine>>,
        state: Option<Arc<ReplState>>,
        handle: Option<NodeHandle>,
        runtime: Option<Arc<RaftRuntime>>,
    }

    struct Cluster {
        nodes: Vec<Node>,
        peers: Vec<(u64, String)>,
    }

    impl Cluster {
        async fn start(n: usize) -> Cluster {
            let mut nodes = Vec::new();
            let mut peers = Vec::new();
            for i in 0..n {
                let id = (i + 1) as u64;
                let dir = tempfile::tempdir().expect("tempdir");
                let root = dir.path().join("data");
                fs::create_dir_all(&root).expect("root");
                let (engine, state) = make_engine(&root, id);
                let addr = free_addr();
                peers.push((id, addr.clone()));
                nodes.push(Node {
                    id,
                    _dir: dir,
                    root,
                    addr,
                    engine: Some(engine),
                    state: Some(state),
                    handle: None,
                    runtime: None,
                });
            }
            let mut cluster = Cluster { nodes, peers };
            for idx in 0..cluster.nodes.len() {
                cluster.start_runtime(idx).await;
            }
            cluster
        }

        async fn start_runtime(&mut self, idx: usize) {
            let (mut handle, id, addr) = {
                let node = &self.nodes[idx];
                (None, node.id, node.addr.clone())
            };
            let mut last_err = String::new();
            for _ in 0..150 {
                let node = &self.nodes[idx];
                match start_node(
                    Arc::clone(node.engine.as_ref().expect("engine")),
                    Arc::clone(node.state.as_ref().expect("state")),
                    NodeConfig {
                        allow_insecure_loopback: true,
                        secret: None,
                        listen_addr: Some(addr.clone()),
                        follow_addr: None,
                    },
                )
                .await
                {
                    Ok(h) => {
                        handle = Some(h);
                        break;
                    }
                    Err(e) => {
                        last_err = e.to_string();
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
            let handle = handle.unwrap_or_else(|| panic!("repl listener {addr}: {last_err}"));
            let rcfg = RaftConfig {
                raft_id: id,
                peers: self.peers.clone(),
                dial_overrides: BTreeMap::new(),
                election_timeout_min_ms: 300,
                election_timeout_max_ms: 600,
                heartbeat_ms: 60,
                read_mode: RaftReadMode::ReadIndex,
                write_timeout_ms: 10_000,
                secret: None,
                faults: Arc::new(FaultControl::new()),
            };
            let runtime = start_raft_node(
                Arc::clone(self.nodes[idx].engine.as_ref().expect("engine")),
                Arc::clone(self.nodes[idx].state.as_ref().expect("state")),
                rcfg,
            )
            .await
            .expect("start raft node");
            self.nodes[idx].handle = Some(handle);
            self.nodes[idx].runtime = Some(runtime);
        }

        fn leader_idx(&self) -> Option<usize> {
            self.nodes.iter().position(|n| {
                let Some(rt) = &n.runtime else { return false };
                let rx = rt.raft_handle().metrics();
                let m = rx.borrow();
                format!("{:?}", m.state) == "Leader" && m.current_leader == Some(n.id)
            })
        }

        async fn wait_leader(&self) -> usize {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            loop {
                if let Some(i) = self.leader_idx() {
                    return i;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "no raft leader elected"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }

        async fn exec_on_leader(&self, sql: &str) -> QueryResult {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            loop {
                if let Some(idx) = self.leader_idx() {
                    match self.nodes[idx]
                        .engine
                        .as_ref()
                        .expect("engine")
                        .execute(sql)
                    {
                        Ok(r) => return r,
                        Err(esuyo_tsdb::Error::NotLeader(_)) => {}
                        Err(e) => panic!("leader statement failed: {sql}\nerror: {e}"),
                    }
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "statement never acked on a leader: {sql}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }

        async fn wait_all_applied(&self, seq: u64) {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            loop {
                if self
                    .nodes
                    .iter()
                    .all(|n| n.state.as_ref().expect("state").applied_seq() >= seq)
                {
                    return;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "applied_seq {seq} never reached on all nodes"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }

        async fn kill_node(&mut self, idx: usize) {
            let node = &mut self.nodes[idx];
            if let Some(rt) = node.runtime.take() {
                rt.shutdown().await;
            }
            if let Some(h) = node.handle.take() {
                h.shutdown();
            }
        }

        async fn restart_cold(&mut self, idx: usize) {
            self.kill_node(idx).await;
            tokio::time::sleep(Duration::from_millis(400)).await;
            let (root, id) = {
                let node = &self.nodes[idx];
                (node.root.clone(), node.id)
            };
            {
                let node = &mut self.nodes[idx];
                if let Some(e) = &node.engine {
                    e.abandon_replication();
                }
                node.engine = None;
                node.state = None;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            let (engine, state) = make_engine(&root, id);
            let node = &mut self.nodes[idx];
            node.engine = Some(engine);
            node.state = Some(state);
            self.start_runtime(idx).await;
        }

        async fn stop_all(&mut self) {
            for idx in 0..self.nodes.len() {
                self.kill_node(idx).await;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn seal_compress_empty_then_alter_restart_raft3() {
        let mut cluster = Cluster::start(3).await;
        cluster.wait_leader().await;
        cluster.exec_on_leader(CREATE).await;
        cluster
            .exec_on_leader(
                "INSERT INTO t1 VALUES ('2026-04-11 00:00:01',1,10,'AAA','alpha'),\
                 ('2026-04-11 00:00:02',2,20,'BBB','beta')",
            )
            .await;

        let res = cluster
            .exec_on_leader("SEAL TABLE t1 FOR DATE '2026-04-10'")
            .await;
        assert_eq!(super::affected(res), 0, "raft seal-empty must report 0");
        let res = cluster
            .exec_on_leader("COMPRESS TABLE t1 FOR DATE '2026-04-10'")
            .await;
        assert_eq!(super::affected(res), 0, "raft compress-empty must report 0");
        for node in &cluster.nodes {
            assert!(
                !node.root.join("2026.04.10").exists(),
                "node {} must not create the empty date",
                node.id
            );
        }

        cluster
            .exec_on_leader("ALTER TABLE t1 ADD COLUMN extra LONG DEFAULT 7")
            .await;
        cluster
            .exec_on_leader("ALTER TABLE t1 DROP COLUMN extra")
            .await;
        cluster
            .exec_on_leader("ALTER TABLE t1 RENAME COLUMN v TO value")
            .await;
        cluster
            .exec_on_leader("INSERT INTO t1 VALUES ('2026-04-11 00:00:03',3,30,'CCC','gamma')")
            .await;

        let leader = cluster.wait_leader().await;
        let applied = cluster.nodes[leader]
            .state
            .as_ref()
            .expect("state")
            .applied_seq();
        cluster.wait_all_applied(applied).await;
        for node in &cluster.nodes {
            let engine = node.engine.as_ref().expect("engine");
            assert_eq!(super::count(engine), 3, "node {}", node.id);
            assert_eq!(
                super::scalar(engine, "SELECT SUM(value) FROM t1"),
                "60",
                "node {}",
                node.id
            );
        }

        // Cold-restart the leader: boots (no unbootable dir), serves
        // the same rows, and a post-restart ALTER+INSERT applies.
        cluster.restart_cold(leader).await;
        let new_leader = cluster.wait_leader().await;
        let engine = cluster.nodes[new_leader]
            .engine
            .as_ref()
            .expect("engine")
            .clone();
        assert_eq!(super::count(&engine), 3);
        cluster
            .exec_on_leader("ALTER TABLE t1 ADD COLUMN extra LONG DEFAULT 7")
            .await;
        cluster
            .exec_on_leader("INSERT INTO t1 VALUES ('2026-04-11 00:00:04',4,40,'DDD','delta',7)")
            .await;
        let leader = cluster.wait_leader().await;
        let applied = cluster.nodes[leader]
            .state
            .as_ref()
            .expect("state")
            .applied_seq();
        cluster.wait_all_applied(applied).await;
        for node in &cluster.nodes {
            let engine = node.engine.as_ref().expect("engine");
            assert_eq!(super::count(engine), 4, "node {} after restart", node.id);
            assert_eq!(
                super::scalar(engine, "SELECT SUM(extra) FROM t1"),
                "28",
                "node {} after restart",
                node.id
            );
        }
        cluster.stop_all().await;
    }
}
