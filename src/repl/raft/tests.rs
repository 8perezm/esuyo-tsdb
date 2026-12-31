use super::*;
use crate::repl::state::ReplConfig;
use crate::EngineOptions;

fn make_engine_and_state(root: &Path, id: u64) -> (Arc<crate::Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        mode: crate::repl::state::ReplMode::Raft,
        node_id: id.to_string(),
        initial_role: Some(crate::repl::state::Role::Replica),
        wal_sync: crate::repl::WalSync::Batch,
        wal_segment_bytes: 1 << 20,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("raft repl state");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    };
    let engine = crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
        .expect("engine open");
    (Arc::new(engine), state)
}

/// #332 round 2: a snapshot transfer restarted mid-stream sends a
/// fresh offset-0 chunk, which used to count a SECOND election
/// suppression while the first was still held. The single end on
/// install/abandon then left depth 1 forever: `elect(false)`
/// stuck, the node could never campaign again, and losing the
/// leader left the cluster with no electable candidate (gateway
/// writes rejected `no leader available` long after the
/// surviving nodes were up). N=2 begins (one restart) + 1 end
/// must leave no suppression; a double end must be a no-op.
#[tokio::test]
async fn snapshot_receive_suppression_restart_does_not_leak() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let rcfg = RaftConfig {
        raft_id: 1,
        peers: vec![(1, "127.0.0.1:1".to_string())],
        dial_overrides: BTreeMap::new(),
        election_timeout_min_ms: 300,
        election_timeout_max_ms: 600,
        heartbeat_ms: 60,
        read_mode: RaftReadMode::default(),
        write_timeout_ms: 10_000,
        secret: None,
        faults: Arc::new(FaultControl::new()),
    };
    let runtime = start_raft_node(Arc::clone(&engine), Arc::clone(&state), rcfg)
        .await
        .expect("raft node starts");
    // Transfer attempt 1 begins; leader restarts the transfer
    // (attempt 2 begins again at offset 0); attempt 2 installs.
    runtime.snapshot_receive_begin();
    runtime.snapshot_receive_begin();
    assert!(
        runtime.election_suppressed(),
        "suppression must be held during the transfer"
    );
    runtime.snapshot_receive_end();
    assert_eq!(
            runtime.elect_suppress.load(Ordering::SeqCst),
            0,
            "N=2 snapshot begins + 1 end leaked election suppression (depth>0 pins elect(false) forever)"
        );
    // A second end (watcher abandonment after the handler already
    // ended, or an abort for a transfer that never began) is safe.
    runtime.snapshot_receive_end();
    assert_eq!(runtime.elect_suppress.load(Ordering::SeqCst), 0);
    // Normal pairing still suppresses between begin and end.
    runtime.snapshot_receive_begin();
    assert!(runtime.election_suppressed());
    runtime.snapshot_receive_end();
    assert!(!runtime.election_suppressed());
    eprintln!("332r2: N=2 begins + 1 end leaves suppression depth 0 (no leak)");
    runtime.shutdown().await;
}

fn blank_entry(term: u64, leader: u64, index: u64) -> RaftEntry {
    RaftEntry {
        log_id: make_log_id(term, leader, index),
        payload: EntryPayload::Blank,
    }
}

/// Append `count` Blank entries (raft indexes `start..start+count`,
/// term 1 / leader 1) directly to the WAL, mirroring what
/// `RaftLogStore::append` persists (frame v3 stamps leader 1).
/// `meta` is kept for call-site compatibility and no longer used.
fn append_blanks(wal: &Wal, _meta: &RaftMetaFile, start: u64, count: u64) {
    for i in 0..count {
        let index = start + i;
        let rec = LogRecord::new_with_leader(index + 1, 1, 1, RecordKind::Noop);
        assert!(wal.append_at(&rec).expect("wal append_at"), "fresh seq");
    }
    wal.sync().expect("wal sync");
}

fn persisted_applied_seq(root: &Path) -> u64 {
    let text = std::fs::read_to_string(root.join(".repl_state")).expect(".repl_state exists");
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("applied_seq=") {
            return v.trim().parse().expect(".repl_state applied_seq parses");
        }
    }
    panic!(".repl_state has no applied_seq line: {text:?}");
}

/// #101 watchdog predicate: a leader owed replication to a peer
/// and making no progress for >=30 s is stalled; idle-but-caught-up,
/// follower, peerless and recently-progressing leaders are not.
#[test]
fn leader_replication_stalled_cases() {
    let long = Duration::from_secs(31);
    let short = Duration::from_secs(3);
    // Lagging peer (matched behind commit), no progress: stalled.
    assert!(leader_replication_stalled(
        true,
        6200,
        6200,
        &[(2, 0)],
        long
    ));
    // Uncommitted tail beyond commit with peer caught up to commit.
    assert!(leader_replication_stalled(
        true,
        6199,
        6200,
        &[(2, 6199)],
        long
    ));
    // Just progressed: not yet.
    assert!(!leader_replication_stalled(
        true,
        6200,
        6200,
        &[(2, 0)],
        short
    ));
    // Every peer caught up and nothing owed: idle, not stalled.
    assert!(!leader_replication_stalled(
        true,
        6200,
        6200,
        &[(2, 6200)],
        long
    ));
    // Not leader.
    assert!(!leader_replication_stalled(
        false,
        6200,
        6200,
        &[(2, 0)],
        long
    ));
    // No peers in replication set.
    assert!(!leader_replication_stalled(true, 6200, 6201, &[], long));
    // One of several peers caught up, one lagging: stalled.
    assert!(leader_replication_stalled(
        true,
        6200,
        6200,
        &[(2, 6200), (3, 12)],
        long
    ));
}

/// #251: the per-peer watchdog flags the one frozen follower
/// while the other peer (and the quorum) keeps advancing; a
/// peer whose transfer is advancing (fresh last-advance) and a
/// caught-up peer are not flagged.
#[test]
fn stalled_peers_cases() {
    let base = Instant::now();
    let now = base + Duration::from_secs(31);
    // Peer 2 advanced 1 s ago (its timer was reset by a matched
    // move / snapshot chunk); peer 3 frozen for the full 31 s
    // while last_log kept growing past it: only peer 3 flags.
    let frozen: BTreeMap<u64, Instant> = [(2, base + Duration::from_secs(30)), (3, base)]
        .into_iter()
        .collect();
    let got = stalled_peers(true, 6200, &[(2, 6190), (3, 12)], &frozen, now);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, 3);
    assert_eq!(got[0].1, 12);
    assert!(got[0].2 >= Duration::from_secs(30));
    // Snapshot transfer advancing to peer 3 resets its timer in
    // the watcher, so the same frozen matched no longer flags.
    let advancing: BTreeMap<u64, Instant> = [
        (2, base + Duration::from_secs(30)),
        (3, base + Duration::from_secs(29)),
    ]
    .into_iter()
    .collect();
    assert!(stalled_peers(true, 6200, &[(2, 6190), (3, 12)], &advancing, now).is_empty());
    // Caught-up peer (matched == last_log) owes nothing, however
    // long ago it last advanced (idle leader).
    let idle: BTreeMap<u64, Instant> = [(2, base)].into_iter().collect();
    assert!(stalled_peers(true, 6200, &[(2, 6200)], &idle, now).is_empty());
    // Lagging but nothing owed beyond matched (no new entries):
    // matched == last_log covered above; matched < last_log with
    // a just-started timer does not flag yet.
    let fresh: BTreeMap<u64, Instant> = [(2, base + Duration::from_secs(30))].into_iter().collect();
    assert!(stalled_peers(true, 6200, &[(2, 0)], &fresh, now).is_empty());
    // Not leader: never.
    assert!(stalled_peers(false, 6200, &[(2, 0)], &frozen, now).is_empty());
    // Unknown peer (no timer entry): starts timing on first
    // sight, never flagged.
    assert!(stalled_peers(true, 6200, &[(9, 0)], &frozen, now).is_empty());
}

/// #602 quorum freshness: a multi-voter leader is fresh only
/// inside the lease bound; never-acked (`None`) is stale;
/// off-leader and single-voter leaders are trivially fresh.
#[test]
fn leader_quorum_fresh_cases() {
    // 3 voters, acked 150 ms ago, bound 1000 ms: fresh.
    assert!(leader_quorum_fresh(true, 3, Some(150), 1000));
    // Exactly at the bound: fresh (lease inclusive).
    assert!(leader_quorum_fresh(true, 3, Some(1000), 1000));
    // Partitioned past the bound (#602): stale.
    assert!(!leader_quorum_fresh(true, 3, Some(1001), 1000));
    assert!(!leader_quorum_fresh(true, 3, Some(20_000), 1000));
    // Never quorum-acked this term: stale for multi-voter.
    assert!(!leader_quorum_fresh(true, 3, None, 1000));
    assert!(!leader_quorum_fresh(true, 2, None, 1000));
    // Single voter: no peer ack needed, always fresh.
    assert!(leader_quorum_fresh(true, 1, None, 1000));
    assert!(leader_quorum_fresh(true, 1, Some(60_000), 1000));
    assert!(leader_quorum_fresh(true, 0, None, 1000));
    // Off-leader: freshness is meaningless, always true.
    assert!(leader_quorum_fresh(false, 3, None, 1000));
    assert!(leader_quorum_fresh(false, 3, Some(60_000), 1000));
}

/// F3 cooldown backoff: bound, doubling per consecutive
/// settle-bound failure, capped at 600 s.
#[test]
fn snapshot_settle_cooldown_duration_cases() {
    let b = Duration::from_secs(2);
    assert_eq!(snapshot_settle_cooldown_duration(b, 0), b);
    assert_eq!(
        snapshot_settle_cooldown_duration(b, 1),
        Duration::from_secs(2)
    );
    assert_eq!(
        snapshot_settle_cooldown_duration(b, 2),
        Duration::from_secs(4)
    );
    assert_eq!(
        snapshot_settle_cooldown_duration(b, 3),
        Duration::from_secs(8)
    );
    assert_eq!(
        snapshot_settle_cooldown_duration(b, 4),
        Duration::from_secs(16)
    );
    assert_eq!(
        snapshot_settle_cooldown_duration(b, 5),
        Duration::from_secs(32)
    );
    assert_eq!(
        snapshot_settle_cooldown_duration(b, 99),
        Duration::from_secs(32)
    );
    // Default-sized bound caps at 600 s.
    assert_eq!(
        snapshot_settle_cooldown_duration(Duration::from_secs(120), 99),
        Duration::from_secs(600)
    );
    assert_eq!(
        snapshot_settle_cooldown_duration(Duration::from_secs(600), 1),
        Duration::from_secs(600)
    );
}

/// #265: a waiting follower shortens the settle cooldown sleep
/// to the 5 s retry step; without demand the full exponential
/// cooldown stands (policy builds), and a remainder within one
/// step is slept out either way.
#[test]
fn settle_cooldown_retry_now_cases() {
    assert!(settle_cooldown_retry_now(Duration::from_secs(600), true));
    assert!(settle_cooldown_retry_now(
        Duration::from_secs(5) + Duration::from_millis(1),
        true
    ));
    assert!(!settle_cooldown_retry_now(Duration::from_secs(5), true));
    assert!(!settle_cooldown_retry_now(Duration::from_secs(600), false));
    assert!(!settle_cooldown_retry_now(Duration::ZERO, true));
    assert_eq!(SETTLE_COOLDOWN_RETRY_STEP, Duration::from_secs(5));
}

/// #266: oversized multi-entry AppendEntries payloads get a
/// strictly smaller entry hint that fits the byte bound; fitting
/// payloads and single entries are never refused.
#[test]
fn append_entries_too_large_hint_cases() {
    let bound = 128 * 1024;
    // 300 entries in ~2.7 MB -> hint ≈ 300*128KiB/2.7MB ≈ 14.
    let hint = append_entries_too_large_hint(300, 2_700_000, bound).expect("hint");
    assert!((1..300).contains(&hint), "hint={hint}");
    assert!(hint <= 15, "hint={hint} must fit the bound");
    // Exactly at the bound: fits, no refusal.
    assert_eq!(append_entries_too_large_hint(300, bound, bound), None);
    // One byte over with 2 entries: hint clamps to 1.
    assert_eq!(append_entries_too_large_hint(2, bound + 1, bound), Some(1));
    // Single entry is never split/refused, however large.
    assert_eq!(append_entries_too_large_hint(1, bound * 10, bound), None);
    // Zero entries (heartbeat) never refused.
    assert_eq!(append_entries_too_large_hint(0, bound * 10, bound), None);
}

/// #265: demand = leader + some peer behind the snapshot
/// coverage; caught-up peers, followers, and no-coverage never
/// demand.
#[test]
fn snapshot_demand_needed_cases() {
    assert!(snapshot_demand_needed(true, &[(2, 0), (3, 5000)], 5000));
    assert!(snapshot_demand_needed(true, &[(2, 4999)], 5000));
    assert!(!snapshot_demand_needed(true, &[(2, 5000), (3, 6000)], 5000));
    assert!(!snapshot_demand_needed(false, &[(2, 0)], 5000));
    assert!(!snapshot_demand_needed(true, &[(2, 0)], 0));
    assert!(!snapshot_demand_needed(true, &[], 5000));
}

/// #281: on-demand retry backoff is 1 s doubling to a 30 s cap.
#[test]
fn snapshot_build_retry_backoff_cases() {
    assert_eq!(snapshot_build_retry_backoff(1), Duration::from_secs(1));
    assert_eq!(snapshot_build_retry_backoff(2), Duration::from_secs(2));
    assert_eq!(snapshot_build_retry_backoff(3), Duration::from_secs(4));
    assert_eq!(snapshot_build_retry_backoff(4), Duration::from_secs(8));
    assert_eq!(snapshot_build_retry_backoff(5), Duration::from_secs(16));
    assert_eq!(snapshot_build_retry_backoff(6), Duration::from_secs(30));
    assert_eq!(snapshot_build_retry_backoff(99), Duration::from_secs(30));
}

fn on_demand_test_builder(
    engine: &Arc<crate::Engine>,
    state: &Arc<ReplState>,
    meta: &Arc<RaftMetaFile>,
    faults: &Arc<FaultControl>,
) -> SnapshotBuilderImpl {
    SnapshotBuilderImpl {
        engine: Arc::clone(engine),
        state: Arc::clone(state),
        meta: Arc::clone(meta),
        cache: Arc::new(RwLock::new(None)),
        snapshot_settle_cooldown: Arc::new(Mutex::new(SnapshotSettleCooldown::default())),
        snapshot_demand: Arc::new(AtomicBool::new(false)),
        faults: Arc::clone(faults),
        build_flight: new_snapshot_build_flight(),
        cluster_tag: None,
        apply_tracker: Arc::new(ApplyTracker::default()),
    }
}

async fn on_demand_setup(
    root: &Path,
    blanks: u64,
) -> (
    Arc<crate::Engine>,
    Arc<ReplState>,
    Arc<RaftMetaFile>,
    Arc<FaultControl>,
) {
    let (engine, state) = make_engine_and_state(root, 1);
    engine.init_replication().expect("init replication");
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let faults = Arc::new(FaultControl::new());
    let wal = state.wal().expect("wal attached");
    append_blanks(&wal, &meta, 0, blanks);
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::clone(&faults),
    );
    let entries: Vec<RaftEntry> = (0..blanks).map(|i| blank_entry(1, 1, i)).collect();
    sm.apply(entries).await.expect("apply blanks");
    (engine, state, meta, faults)
}

/// #281: a restarted leader (empty cache) serves the persisted
/// package kept by the startup sweep with zero builds.
#[tokio::test]
async fn snapshot_on_demand_serves_persisted_package_without_build() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
    let builder = on_demand_test_builder(&engine, &state, &meta, &faults);
    let built = builder
        .build_snapshot_single_flight()
        .await
        .expect("initial build");
    assert_eq!(faults.snapshot_builds_started(), 1);
    let pkg = root
        .join(".snapshots")
        .join(format!("{}.pkg", built.meta.snapshot_id));
    assert!(
        pkg.exists(),
        "persisted package at {} missing",
        pkg.display()
    );
    // Fresh SM (restarted leader): empty cache, same faults
    // counter, purge coverage recorded.
    meta.update(|m| m.purged = built.meta.last_log_id)
        .expect("record purged");
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::clone(&faults),
    );
    let got = sm
        .get_current_snapshot()
        .await
        .expect("get_current_snapshot")
        .expect("persisted package must be served");
    assert_eq!(got.meta.last_log_id, built.meta.last_log_id);
    assert_eq!(
        faults.snapshot_builds_started(),
        1,
        "persisted package served with no build"
    );
}

/// #281: empty cache + no package + purged log builds on
/// demand; injected build failures are retried with backoff
/// (1 s + 2 s) instead of surfacing an error.
#[tokio::test]
async fn snapshot_on_demand_builds_after_injected_failures() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
    meta.update(|m| m.purged = Some(make_log_id(1, 1, 9)))
        .expect("record purged");
    faults.set_snapshot_build_failures_remaining(2);
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::clone(&faults),
    );
    let t0 = Instant::now();
    let got = sm
        .get_current_snapshot()
        .await
        .expect("get_current_snapshot must not error")
        .expect("on-demand build must produce a snapshot");
    assert!(got.meta.last_log_id.is_some());
    assert_eq!(
        faults.snapshot_builds_started(),
        3,
        "2 injected failures + 1 successful build"
    );
    assert!(
        t0.elapsed() >= Duration::from_secs(3),
        "backoff 1s+2s must elapse, got {:?}",
        t0.elapsed()
    );
}

/// #281: nothing purged + no package + empty cache returns
/// `None` (the only legal `None`) and builds nothing.
#[tokio::test]
async fn snapshot_on_demand_none_when_nothing_purged() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::clone(&faults),
    );
    let got = sm
        .get_current_snapshot()
        .await
        .expect("get_current_snapshot");
    assert!(got.is_none(), "nothing purged: None expected, got {got:?}");
    assert_eq!(faults.snapshot_builds_started(), 0);
}

/// #304: a built package records its whole-file SHA-256 digest,
/// last_log_id and snapshot id in the persisted meta (one
/// write); a foreign-tagged package at the recorded name/seq,
/// a same-tag package with different bytes (digest-only
/// mismatch), a renamed own package and a truncated own
/// package are each ignored by the fast path (file NOT
/// deleted), rebuilt on demand, and the rebuilt snapshot
/// covers the same last_log_id. N = 4 tamper cases.
#[tokio::test]
async fn snapshot304_tampered_persisted_packages_are_ignored_and_rebuilt() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
    let builder = on_demand_test_builder(&engine, &state, &meta, &faults);
    let built = builder
        .build_snapshot_single_flight()
        .await
        .expect("initial build");
    assert_eq!(faults.snapshot_builds_started(), 1);
    let snap_dir = root.join(".snapshots");
    let pkg = snap_dir.join(format!("{}.pkg", built.meta.snapshot_id));
    assert!(pkg.exists(), "persisted package missing");
    // Decision (1): identity recorded in the persisted meta.
    let recorded = meta.snapshot();
    assert_eq!(
        recorded.snapshot_pkg_digest.as_deref(),
        Some(sha256_hex_of_file(&pkg).expect("digest own pkg").as_str())
    );
    assert_eq!(recorded.snapshot_pkg_last_log_id, built.meta.last_log_id);
    assert_eq!(
        recorded.snapshot_pkg_id.as_deref(),
        Some(built.meta.snapshot_id.as_str())
    );
    let own_seq = {
        let mut f = std::fs::File::open(&pkg).expect("open own pkg");
        read_package_header(&mut f)
            .expect("own header")
            .manifest
            .seq
    };
    meta.update(|m| m.purged = built.meta.last_log_id)
        .expect("record purged");

    // Foreign package builder: different staged bytes, same
    // manifest seq/term, caller-chosen cluster tag; written
    // over the recorded package path (name + seq both match).
    let write_foreign = |name_dir: &Path, tag: Option<String>, payload: &[u8]| -> PathBuf {
        let staged = name_dir.to_path_buf();
        std::fs::create_dir_all(&staged).expect("foreign staged dir");
        std::fs::write(staged.join("f.bin"), payload).expect("foreign staged file");
        let mut manifest = snap1_test_manifest(vec![crate::repl::snapshot::SnapshotEntry {
            path: "f.bin".into(),
            len: payload.len() as u64,
            crc: crate::partition::crc32c_fast(payload),
        }]);
        manifest.seq = own_seq;
        manifest.term = 1;
        manifest.cluster_tag = tag;
        let out = staged.with_extension("pkg");
        package_snapshot_file(&staged, &manifest, &out).expect("write foreign pkg");
        out
    };
    let fresh_sm_current = |engine: &Arc<crate::Engine>,
                            state: &Arc<ReplState>,
                            meta: &Arc<RaftMetaFile>,
                            faults: &Arc<FaultControl>| {
        let engine = Arc::clone(engine);
        let state = Arc::clone(state);
        let meta = Arc::clone(meta);
        let faults = Arc::clone(faults);
        async move {
            let mut sm = RaftSM::new(engine, state, meta, faults);
            sm.get_current_snapshot()
                .await
                .expect("get_current_snapshot")
                .expect("a snapshot must be produced (rebuild)")
        }
    };

    // Case 1: foreign cluster tag, same name + seq, CRC-valid.
    let foreign1 = write_foreign(
        &dir.path().join("foreign1"),
        Some("f".repeat(64)),
        b"other-cluster-payload-1",
    );
    std::fs::copy(&foreign1, &pkg).expect("place foreign pkg at recorded name");
    let got = fresh_sm_current(&engine, &state, &meta, &faults).await;
    assert_eq!(got.meta.last_log_id, built.meta.last_log_id);
    assert_eq!(faults.snapshot_builds_started(), 2, "case 1 must rebuild");
    assert!(pkg.exists(), "case 1: ignored file must not be deleted");

    // Case 2: same tag (None == None), same name + seq,
    // different bytes: only the digest gate can reject it.
    let pkg2 = snap_dir.join(format!("{}.pkg", got.meta.snapshot_id));
    let foreign2 = write_foreign(
        &dir.path().join("foreign2"),
        None,
        b"same-tag-different-bytes-2",
    );
    std::fs::copy(&foreign2, &pkg2).expect("place digest-mismatch pkg");
    let got = fresh_sm_current(&engine, &state, &meta, &faults).await;
    assert_eq!(got.meta.last_log_id, built.meta.last_log_id);
    assert_eq!(faults.snapshot_builds_started(), 3, "case 2 must rebuild");
    assert!(pkg2.exists(), "case 2: ignored file must not be deleted");

    // Case 3: own package renamed away from its recorded name.
    let pkg3 = snap_dir.join(format!("{}.pkg", got.meta.snapshot_id));
    let renamed = snap_dir.join("raft-424242-renamed.pkg");
    std::fs::rename(&pkg3, &renamed).expect("rename own pkg");
    let got = fresh_sm_current(&engine, &state, &meta, &faults).await;
    assert_eq!(got.meta.last_log_id, built.meta.last_log_id);
    assert_eq!(faults.snapshot_builds_started(), 4, "case 3 must rebuild");
    assert!(renamed.exists(), "case 3: ignored file must not be deleted");

    // Case 4: own package truncated by one byte.
    let pkg4 = snap_dir.join(format!("{}.pkg", got.meta.snapshot_id));
    let len = std::fs::metadata(&pkg4).expect("pkg4 meta").len();
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(&pkg4)
        .expect("open pkg4");
    f.set_len(len - 1).expect("truncate pkg4");
    drop(f);
    let got = fresh_sm_current(&engine, &state, &meta, &faults).await;
    assert_eq!(got.meta.last_log_id, built.meta.last_log_id);
    assert_eq!(faults.snapshot_builds_started(), 5, "case 4 must rebuild");
    assert!(pkg4.exists(), "case 4: ignored file must not be deleted");
}

/// #304: the follower cluster-tag gate accepts a package
/// carrying this cluster's tag and refuses (a) a foreign tag
/// and (b) a missing tag when one is expected, and derives
/// distinct tags from distinct secrets (never the secret).
#[test]
fn snapshot304_cluster_tag_gate_and_derivation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let staged = dir.path().join("staged");
    std::fs::create_dir_all(&staged).expect("staged dir");
    std::fs::write(staged.join("f.bin"), b"payload").expect("staged file");
    let tag_a = cluster_tag_for_secret(Some(b"cluster-a-secret")).expect("tag for secret a");
    let tag_b = cluster_tag_for_secret(Some(b"cluster-b-secret")).expect("tag for secret b");
    assert_ne!(tag_a, tag_b);
    assert!(!tag_a.contains("cluster-a"), "tag must not leak the secret");
    assert_eq!(cluster_tag_for_secret(None), None);
    let write_pkg = |name: &str, tag: Option<String>| {
        let mut manifest = snap1_test_manifest(vec![crate::repl::snapshot::SnapshotEntry {
            path: "f.bin".into(),
            len: 7,
            crc: crate::partition::crc32c_fast(b"payload"),
        }]);
        manifest.cluster_tag = tag;
        let pkg = dir.path().join(name);
        package_snapshot_file(&staged, &manifest, &pkg).expect("write pkg");
        pkg
    };
    let own = write_pkg("own.pkg", Some(tag_a.clone()));
    assert!(
        package_cluster_tag_matches(&own, Some(tag_a.as_str())).is_ok(),
        "own tag must pass"
    );
    assert!(
        package_cluster_tag_matches(&own, Some(tag_b.as_str())).is_err(),
        "foreign tag must be refused"
    );
    let untagged = write_pkg("untagged.pkg", None);
    assert!(
        package_cluster_tag_matches(&untagged, Some(tag_a.as_str())).is_err(),
        "missing tag must be refused when a tag is expected"
    );
    assert!(
        package_cluster_tag_matches(&untagged, None).is_ok(),
        "no-secret mode: untagged package passes"
    );
}

/// #281: 3 concurrent demanders share exactly one build.
#[tokio::test]
async fn snapshot_single_flight_one_build_for_concurrent_callers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
    faults.set_snapshot_build_delay_ms(400);
    let builder = Arc::new(on_demand_test_builder(&engine, &state, &meta, &faults));
    let mut handles = Vec::new();
    for _ in 0..3 {
        let b = Arc::clone(&builder);
        handles.push(tokio::spawn(async move {
            b.build_snapshot_single_flight()
                .await
                .expect("shared build")
        }));
    }
    let mut ids = Vec::new();
    for h in handles {
        ids.push(h.await.expect("task").meta.snapshot_id);
    }
    assert!(ids.windows(2).all(|w| w[0] == w[1]), "ids={ids:?}");
    assert_eq!(
        faults.snapshot_builds_started(),
        1,
        "3 concurrent callers must share exactly 1 build"
    );
}

/// #281: the startup sweep keeps exactly the newest valid
/// package and deletes superseded, corrupt and `.tmp` files.
#[test]
fn snapshot_package_sweep_keeps_newest_valid_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let snap_dir = root.join(".snapshots");
    std::fs::create_dir_all(&snap_dir).expect("snap dir");
    let staged = dir.path().join("staged");
    std::fs::create_dir_all(&staged).expect("staged dir");
    std::fs::write(staged.join("f.bin"), b"payload").expect("staged file");
    let write_pkg = |name: &str, seq: u64| {
        let mut manifest = snap1_test_manifest(vec![crate::repl::snapshot::SnapshotEntry {
            path: "f.bin".into(),
            len: 7,
            crc: crate::partition::crc32c_fast(b"payload"),
        }]);
        manifest.seq = seq;
        let pkg = snap_dir.join(name);
        package_snapshot_file(&staged, &manifest, &pkg).expect("write pkg");
        pkg
    };
    let older = write_pkg("raft-2-1-old.pkg", 2);
    let newest_valid = write_pkg("raft-5-1-new.pkg", 5);
    let corrupt = write_pkg("raft-9-1-bad.pkg", 9);
    let mut bytes = std::fs::read(&corrupt).expect("read corrupt pkg");
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    std::fs::write(&corrupt, &bytes).expect("corrupt pkg");
    let partial = snap_dir.join("raft-1-x.pkg.tmp");
    std::fs::write(&partial, b"partial").expect("write tmp");
    let keep = snap_dir.join("keep.txt");
    std::fs::write(&keep, b"keep").expect("write keep");
    sweep_snapshot_packages(&root, &RaftMeta::default(), None);
    assert!(newest_valid.exists(), "newest valid package kept");
    assert!(!older.exists(), "superseded package deleted");
    assert!(!corrupt.exists(), "corrupt package deleted");
    assert!(!partial.exists(), ".tmp partial deleted");
    assert!(keep.exists(), "non-package files untouched");
}

/// #541: the runtime sweep deletes superseded persisted packages
/// (`raft-<seq>-<term>-<pid>-<nonce>.pkg`) but keeps the recorded
/// package, the previously recorded package (#304's ignored-file
/// contract), transient leader-built packages, received packages
/// and unrelated files. With no recorded identity it deletes every
/// persisted package.
#[test]
fn runtime_snapshot_sweep_deletes_only_superseded_persisted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let snap_dir = root.join(".snapshots");
    std::fs::create_dir_all(&snap_dir).expect("snap dir");
    let old = snap_dir.join("raft-4999-1-4242-aabbccdd.pkg");
    let prev = snap_dir.join("raft-7499-1-4242-33445566.pkg");
    let keep = snap_dir.join("raft-9998-1-4242-11223344.pkg");
    let transient = snap_dir.join("raft-4242-55667788.pkg");
    let recv = snap_dir.join("recv-4242-99aabb.pkg");
    let other = snap_dir.join("keep.txt");
    for p in [&old, &prev, &keep, &transient, &recv, &other] {
        std::fs::write(p, b"x").expect("write file");
    }
    sweep_superseded_snapshot_packages(
        &root,
        &[
            "raft-9998-1-4242-11223344".to_string(),
            "raft-7499-1-4242-33445566".to_string(),
        ],
    );
    assert!(!old.exists(), "superseded persisted package deleted");
    assert!(prev.exists(), "previously recorded package kept one cycle");
    assert!(keep.exists(), "recorded persisted package kept");
    assert!(
        transient.exists(),
        "transient package untouched (RAII-owned)"
    );
    assert!(recv.exists(), "received package untouched (cache-owned)");
    assert!(other.exists(), "unrelated files untouched");
    // No recorded identity (post-install): every persisted package goes.
    sweep_superseded_snapshot_packages(&root, &[]);
    assert!(!keep.exists(), "persisted package deleted with no keeper");
    assert!(!prev.exists(), "previous package deleted with no keeper");
    assert!(transient.exists(), "transient still untouched");
    assert!(recv.exists(), "recv still untouched");
    // Missing directory is a no-op, not an error.
    sweep_superseded_snapshot_packages(&dir.path().join("nope"), &[]);
}

/// #557: a runtime sweep must never unlink a persisted package
/// while a builder/sender still holds its handle. The install-side
/// sweep passes no keepers (`install_snapshot` in sm.rs), so on
/// the pre-fix tree it deletes the package a concurrent build has
/// just renamed, recorded and cached — and a sender that opens
/// the package by path afterwards (`send_snapshot_stream`) then
/// fails. Once every handle is dropped the package is stale and
/// the next sweep reclaims it (and a crash leaves it to the
/// startup sweep).
#[tokio::test]
async fn runtime_sweep_keeps_package_while_builder_sender_handle_alive_557() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
    let builder = on_demand_test_builder(&engine, &state, &meta, &faults);
    let cache = Arc::clone(&builder.cache);
    let built = builder
        .build_snapshot_single_flight()
        .await
        .expect("initial build");
    let pkg = root
        .join(".snapshots")
        .join(format!("{}.pkg", built.meta.snapshot_id));
    assert!(pkg.exists(), "built persisted package present before sweep");
    // A sender holds this clone and has not opened the file yet:
    // the sender opens by path at stream start (network.rs).
    let sender = (*built.snapshot).clone();
    // The install-side sweep: no keepers.
    sweep_superseded_snapshot_packages(&root, &[]);
    assert!(
        pkg.exists(),
        "persisted package with live builder/sender handles must \
         survive the install-side sweep (#557)"
    );
    let opened = std::fs::File::open(sender.path())
        .expect("sender opens the pinned package by path after the sweep");
    assert_eq!(
        opened.metadata().expect("package metadata").len(),
        sender.len(),
        "opened package is the sender's package"
    );
    drop(opened);
    // Drop every handle (sender clone, build result, cache entry,
    // builder): the package is now stale, so a later sweep must
    // reclaim it rather than leaking it forever.
    drop(sender);
    drop(built);
    match cache.write() {
        Ok(mut g) => *g = None,
        Err(p) => *p.into_inner() = None,
    }
    drop(builder);
    drop(cache);
    // The detached build task may still hold a clone for a few
    // microseconds after filling its cell; sweep until it drops
    // (bounded), exactly as the next build/install sweep would.
    let mut reclaimed = false;
    for _ in 0..500 {
        sweep_superseded_snapshot_packages(&root, &[]);
        if !pkg.exists() {
            reclaimed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        reclaimed,
        "stale package reclaimed by a later sweep once handles dropped"
    );
}

/// #557: the RAII pin covers the windows where a package is in
/// use before its handle exists (builder rename -> publish,
/// persisted fast-path load). Both the runtime sweep and the
/// startup sweep skip a pinned package and delete an unpinned
/// one; in a fresh process (after a crash) no pins exist, so the
/// startup sweep still reclaims every stale package.
#[test]
fn runtime_and_startup_sweeps_honour_live_package_pin_557() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let snap_dir = root.join(".snapshots");
    std::fs::create_dir_all(&snap_dir).expect("snap dir");
    let pinned = snap_dir.join("raft-4999-1-4242-aabbccdd.pkg");
    let stale = snap_dir.join("raft-7499-1-4242-33445566.pkg");
    std::fs::write(&pinned, b"x").expect("write pinned pkg");
    std::fs::write(&stale, b"x").expect("write stale pkg");
    let pin = SnapshotPackagePin::new(&pinned);
    sweep_superseded_snapshot_packages(&root, &[]);
    assert!(pinned.exists(), "pinned package survives runtime sweep");
    assert!(!stale.exists(), "unpinned stale package deleted");
    sweep_snapshot_packages(&root, &RaftMeta::default(), None);
    assert!(pinned.exists(), "pinned package survives startup sweep");
    drop(pin);
    sweep_superseded_snapshot_packages(&root, &[]);
    assert!(
        !pinned.exists(),
        "package deleted by next sweep once the pin drops"
    );
}

fn set_persisted_applied_seq(root: &Path, wal_seq: u64) {
    let path = root.join(".repl_state");
    let text = std::fs::read_to_string(&path).expect(".repl_state exists");
    let mut out = String::new();
    for line in text.lines() {
        // Strip the stale CRC trailer; a fresh one is
        // recomputed over the rewritten body below (the
        // loader requires a verifying trailer).
        if line.starts_with("crc=") {
            continue;
        }
        if line.starts_with("applied_seq=") {
            out.push_str(&format!("applied_seq={wal_seq}"));
        } else {
            out.push_str(line);
        }
        out.push('\n');
    }
    out.push_str(&format!(
        "crc={:08x}\n",
        crate::repl::log::crc32c(out.as_bytes())
    ));
    std::fs::write(&path, out).expect("rewrite .repl_state");
}

/// HIGH-7: a data tree restored from an online backup (seeded
/// `.repl_state` with `applied_seq == snap_base_seq`, empty WAL,
/// no Raft meta coverage) must be seeded at startup so a new
/// cluster bootstrapped from the backup converges instead of
/// splitting: the base LogId becomes purged/snapshot/committed
/// and the WAL floor sits at the base seq. A mismatched tree
/// (applied != snapshot base) is left untouched, and a BASE
/// header that does not match the snapshot base is refused
/// untouched (#405 step 405-3: the header leader is 7 here,
/// deliberately not the bootstrapping node's id 1, so a
/// fabricated leader fails this test).
#[test]
fn seed_backup_log_base_seeds_restored_backup_tree() {
    fn prepare(root: &Path, applied: u64, snap_base: u64, hdr_seq: u64) {
        std::fs::create_dir_all(root).expect("root");
        {
            let (engine, state) = make_engine_and_state(root, 1);
            engine.init_replication().expect("init replication");
            state.wal().expect("wal").close().expect("wal close");
        }
        std::thread::sleep(Duration::from_millis(20));
        // Simulate the plain-restore shape (#405-3): seeded
        // `.repl_state` (ops::write_seeded_repl_state) plus the
        // live WAL BASE header the restore writes
        // (ops::write_restored_base_header) — here the exact
        // base `(hdr_seq, term 1, leader 7)`, WAL empty.
        let _ = std::fs::remove_dir_all(root.join("wal"));
        std::fs::create_dir_all(root.join("wal")).expect("wal dir");
        crate::repl::log::write_live_base_header(&root.join("wal"), hdr_seq, 1, 7)
            .expect("write restored BASE header");
        set_persisted_applied_seq(root, applied);
        let path = root.join(".repl_state");
        let text = std::fs::read_to_string(&path).expect(".repl_state");
        if !text.contains("snap_base_seq=") {
            // Strip the CRC trailer set_persisted_applied_seq
            // sealed, append the snap-base lines, and reseal.
            let mut body: String = text
                .lines()
                .filter(|l| !l.starts_with("crc="))
                .map(|l| format!("{l}\n"))
                .collect();
            body.push_str(&format!(
                "snap_base_seq={snap_base}\nsnap_base_term=1\nsnap_base_crc=00000001\n"
            ));
            body.push_str(&format!(
                "crc={:08x}\n",
                crate::repl::log::crc32c(body.as_bytes())
            ));
            std::fs::write(&path, body).expect("rewrite .repl_state");
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    prepare(&root, 10, 10, 10);
    let (_engine, state) = make_engine_and_state(&root, 1);
    _engine.init_replication().expect("init replication");
    assert_eq!(state.applied_seq(), 10, "seeded applied_seq loaded");
    assert_eq!(state.snapshot_base(), Some((10, 1, Some(1))));
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let peers: BTreeMap<u64, BasicNode> = BTreeMap::from([
        (1, BasicNode::new("127.0.0.1:1")),
        (2, BasicNode::new("127.0.0.1:2")),
        (3, BasicNode::new("127.0.0.1:3")),
    ]);
    seed_backup_log_base(&state, &meta, 1, &peers).expect("seed backup log base");
    let snap = meta.snapshot();
    // Exact header identity: leader 7 (the restored frame's
    // proposer), NOT this node's raft id 1 — the pre-405-3
    // fabricated-leader shape fails here (leader 1).
    let lid = make_log_id(1, 7, 9);
    assert_eq!(snap.purged, Some(lid), "base must be recorded purged");
    assert_eq!(snap.snapshot, Some(lid), "base must be recorded snapshot");
    assert_eq!(
        snap.snapshot_installed,
        Some(lid),
        "base must be recorded snapshot_installed"
    );
    assert_eq!(snap.committed, Some(lid), "base must be recorded committed");
    // Membership + vote must be seeded too: openraft treats any
    // node with a log id as already initialized, so without a
    // persisted membership the bootstrap `initialize()` is
    // skipped and the node (a learner with no voters) can never
    // campaign — the new-cluster-from-backup deadlock.
    let seeded = snap.membership.expect("membership must be seeded");
    assert_eq!(seeded.log_id(), &Some(lid));
    let voters: Vec<u64> = seeded.voter_ids().collect();
    assert_eq!(voters, vec![1, 2, 3], "seeded membership voters = peers");
    assert_eq!(
        snap.vote,
        Some(Vote::new(1, 1)),
        "uncommitted vote in the backup term must be seeded"
    );
    let wal = state.wal().expect("wal attached");
    assert_eq!(
        wal.wal_base(),
        (10, 1, 7),
        "seeding must read, never rewrite, the restored BASE header"
    );
    assert_eq!(
        wal.next_seq(),
        11,
        "WAL floor rests at the header base seq (no repair reset)"
    );

    // Join-from-backup: a restored node that is
    // NOT the smallest peer must be REFUSED clearly, before
    // any mutation (measured: seeding membership+vote broke
    // add-node with `has to forward request to: None, None`;
    // seeding only the fabricated base LogId panics
    // openraft's follower handler and never converges).
    let root3 = dir.path().join("data3");
    prepare(&root3, 10, 10, 10);
    let (_engine3, state3) = make_engine_and_state(&root3, 4);
    _engine3.init_replication().expect("init replication 3");
    let meta3 = RaftMetaFile::open(&state3).expect("meta open 3");
    let peers4: BTreeMap<u64, BasicNode> = BTreeMap::from([
        (1, BasicNode::new("127.0.0.1:1")),
        (2, BasicNode::new("127.0.0.1:2")),
        (3, BasicNode::new("127.0.0.1:3")),
        (4, BasicNode::new("127.0.0.1:4")),
    ]);
    let err = seed_backup_log_base(&state3, &meta3, 4, &peers4)
        .expect_err("join-from-backup must be refused clearly");
    assert!(
        err.to_string()
            .contains("cannot join an existing Raft cluster"),
        "refusal must be actionable: {err}"
    );
    assert!(
        err.to_string().contains("empty data directory"),
        "refusal must name the supported path: {err}"
    );
    let snap3 = meta3.snapshot();
    assert_eq!(snap3.purged, None, "refused join must not seed coverage");
    assert_eq!(snap3.snapshot, None, "refused join must not seed coverage");
    assert_eq!(snap3.committed, None, "refused join must not seed coverage");
    assert_eq!(
        snap3.membership, None,
        "refused join must not seed membership"
    );
    assert_eq!(snap3.vote, None, "refused join must not seed a vote");
    assert_eq!(
        state3.wal().expect("wal attached 3").wal_base(),
        (10, 1, 7),
        "refused join must not modify the restored BASE header"
    );
    assert_eq!(
        state3.wal().expect("wal attached 3").next_seq(),
        11,
        "refused join must not move the WAL floor (restored header already rests it)"
    );

    // Negative: applied != snapshot base -> untouched.
    let root2 = dir.path().join("data2");
    prepare(&root2, 3, 10, 10);
    let (_engine2, state2) = make_engine_and_state(&root2, 1);
    _engine2.init_replication().expect("init replication 2");
    let meta2 = RaftMetaFile::open(&state2).expect("meta open 2");
    seed_backup_log_base(&state2, &meta2, 1, &peers).expect("seed no-op");
    let snap2 = meta2.snapshot();
    assert_eq!(snap2.purged, None, "mismatched tree must not be seeded");
    assert_eq!(snap2.committed, None);

    // Negative (#405-3): BASE header seq != snapshot base ->
    // refused loudly, tree untouched (never guess a base, and
    // never fall back to the deleted floor reset).
    let root4 = dir.path().join("data4");
    prepare(&root4, 10, 10, 9);
    let (_engine4, state4) = make_engine_and_state(&root4, 1);
    _engine4.init_replication().expect("init replication 4");
    let meta4 = RaftMetaFile::open(&state4).expect("meta open 4");
    let err4 = seed_backup_log_base(&state4, &meta4, 1, &peers)
        .expect_err("header/snapshot-base mismatch must be refused");
    assert!(
        err4.to_string()
            .contains("does not match the snapshot base"),
        "refusal must name the mismatch: {err4}"
    );
    assert!(
        err4.to_string().contains("not modified"),
        "refusal must state the tree is untouched: {err4}"
    );
    let snap4 = meta4.snapshot();
    assert_eq!(
        snap4.purged, None,
        "refused mismatch must not seed coverage"
    );
    assert_eq!(
        snap4.snapshot, None,
        "refused mismatch must not seed coverage"
    );
    assert_eq!(
        snap4.committed, None,
        "refused mismatch must not seed coverage"
    );
    assert_eq!(
        snap4.membership, None,
        "refused mismatch must not seed membership"
    );
    assert_eq!(snap4.vote, None, "refused mismatch must not seed a vote");
    let wal4 = state4.wal().expect("wal attached 4");
    assert_eq!(
        wal4.wal_base(),
        (9, 1, 7),
        "refused mismatch must not rewrite BASE"
    );
    assert_eq!(
        wal4.next_seq(),
        10,
        "refused mismatch must not move the floor"
    );
    println!(
        "405-3 seed_backup_log_base cases N=4 (seed+join-refusal+applied-mismatch+header-mismatch)"
    );
}

/// Regression (killed-node restart): `purge()` destroys WAL
/// entries, so the applied watermark must be durable on disk
/// BEFORE the compaction it gates. Pre-fix, `.repl_state`
/// `applied_seq` stayed at its startup value (0) for a whole
/// stable term, and a cold restart reported that stale value to
/// Openraft, which then tried to re-apply purged-away entries
/// and fail-stopped startup.
#[tokio::test]
async fn purge_persists_applied_watermark_before_compacting() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let wal = state.wal().expect("wal attached");
    append_blanks(&wal, &meta, 0, 10);

    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::new(FaultControl::new()),
    );
    let entries: Vec<RaftEntry> = (0..10).map(|i| blank_entry(1, 1, i)).collect();
    sm.apply(entries).await.expect("apply blanks");
    assert_eq!(state.applied_seq(), 10);

    let mut log_store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
    log_store
        .save_committed(Some(make_log_id(1, 1, 9)))
        .await
        .expect("save committed");
    log_store
        .purge(make_log_id(1, 1, 5))
        .await
        .expect("purge to 5");

    let persisted = persisted_applied_seq(&root);
    assert!(
        persisted >= 6,
        "purge to raft index 5 (wal seq 6) must persist an applied watermark \
             covering it; .repl_state applied_seq={persisted}"
    );
}

/// Review #463 regression at the Raft purge call site
/// (`before = log_id.index + 2` capped by `retention_floor_cap`):
/// when applied == last_seq and the sync floors are caught up,
/// `before == last_seq + 1` — past the active segment's last
/// seq. The purge must advance the durable WAL base to the
/// retained active segment BEFORE unlinking the sealed ones,
/// or the next `Wal::open` refuses the directory. Small
/// segments so the active segment is not the first.
#[tokio::test]
async fn purge_to_last_entry_reopens_with_exact_base_405_2() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let rcfg = ReplConfig {
        mode: crate::repl::state::ReplMode::Raft,
        node_id: "1".to_string(),
        initial_role: Some(crate::repl::state::Role::Replica),
        wal_sync: crate::repl::WalSync::Batch,
        wal_segment_bytes: 512,
        ..Default::default()
    };
    let state = Arc::new(ReplState::new(root.clone(), rcfg).expect("raft repl state"));
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    };
    let engine = Arc::new(
        crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
            .expect("engine open"),
    );
    engine.init_replication().expect("init replication");
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let wal = state.wal().expect("wal attached");
    append_blanks(&wal, &meta, 0, 40);
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::new(FaultControl::new()),
    );
    let entries: Vec<RaftEntry> = (0..40).map(|i| blank_entry(1, 1, i)).collect();
    sm.apply(entries).await.expect("apply blanks");
    assert_eq!(state.applied_seq(), 40);
    let infos = wal.segment_infos();
    assert!(infos.len() >= 2, "need sealed + active: {infos:?}");
    let active_first = infos.last().expect("active").0;

    let mut log_store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
    log_store
        .save_committed(Some(make_log_id(1, 1, 39)))
        .await
        .expect("save committed");
    // applied == last_seq: purge computes before == 41 == last+1,
    // past the active segment's last seq (40).
    log_store
        .purge(make_log_id(1, 1, 39))
        .await
        .expect("purge to last entry");

    assert_eq!(
        wal.first_seq() - 1,
        wal.wal_base().0,
        "in-memory floor must sit exactly on the durable base"
    );
    assert_eq!(wal.wal_base(), (active_first - 1, 1, 1));
    assert_eq!(
        wal.segment_infos().len(),
        1,
        "only the active segment retained"
    );
    // Review #466: the LIVE Wal must still serve its retained
    // frames immediately after purge returns (no restart): the
    // compaction trims the index to the durable floor, so the
    // active segment's records stay readable on this Arc<Wal>.
    let live_last = wal
        .read_at(40)
        .expect("live read_at(last) right after purge");
    let live_rec = live_last.expect("live last frame retained after purge");
    assert_eq!((live_rec.seq, live_rec.term, live_rec.leader), (40, 1, 1));
    assert_eq!(wal.term_leader_at(40), Some((1, 1)));
    assert!(
        wal.read_at(active_first)
            .expect("live read_at(first) right after purge")
            .is_some(),
        "live first retained frame readable after purge"
    );
    let wal_dir = state.wal_dir();
    let wal_cfg = state.config().wal_config();
    wal.close().expect("close wal");
    let reopened = crate::repl::log::Wal::open(&wal_dir, wal_cfg).expect("reopen after purge");
    assert_eq!(reopened.wal_base(), (active_first - 1, 1, 1));
    assert_eq!(reopened.first_seq(), active_first);
    assert_eq!(reopened.last_seq(), 40);
    eprintln!(
        "405-2 raft purge-to-last cases N=1 (reopen base_seq={})",
        active_first - 1
    );
}

/// F-04: Raft meta persistence must surface a failed
/// parent-directory sync after the rename, so the
/// marker-before-compaction purge ordering is power-loss safe.
#[test]
fn f04_raft_meta_persist_surfaces_dir_sync_failure() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (_engine, state) = make_engine_and_state(&root, 1);
    let meta = RaftMetaFile::open(&state).expect("meta open");
    crate::partition::set_sync_dir_fault(true);
    let res = meta.update(|m| m.purged = Some(make_log_id(1, 1, 5)));
    crate::partition::set_sync_dir_fault(false);
    assert!(
        res.is_err(),
        "raft meta persist must fail when the post-rename dir sync fails"
    );
    meta.update(|m| m.purged = Some(make_log_id(1, 1, 5)))
        .expect("persist after disarm");
}

/// RAII guard for the injected persist delay.
#[cfg(test)]
struct PersistDelayGuard;
#[cfg(test)]
impl PersistDelayGuard {
    fn set(ms: u64) -> Self {
        TEST_PERSIST_DELAY_MS.store(ms, std::sync::atomic::Ordering::Relaxed);
        PersistDelayGuard
    }
}
#[cfg(test)]
impl Drop for PersistDelayGuard {
    fn drop(&mut self) {
        TEST_PERSIST_DELAY_MS.store(0, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Regression (a): while a persist is parked in its
/// (injected) fsync, `snapshot()`/`committed_index()` must not
/// block behind the meta mutex. N = reader iterations measured.
#[test]
fn meta_readers_do_not_block_during_slow_persist() {
    let _gate = TEST_PERSIST_GATE.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (_engine, state) = make_engine_and_state(&root, 1);
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let _delay = PersistDelayGuard::set(400);
    let (tx, rx) = std::sync::mpsc::channel();
    let m2 = Arc::clone(&meta);
    let writer = std::thread::spawn(move || {
        tx.send(()).expect("signal");
        m2.update(|m| m.purged = Some(make_log_id(1, 1, 7)))
            .expect("slow persist");
    });
    rx.recv().expect("writer started");
    std::thread::sleep(Duration::from_millis(100)); // writer is inside persist
    let mut max_us = 0u128;
    let n = 100;
    for _ in 0..n {
        let t0 = std::time::Instant::now();
        let _snap = meta.snapshot();
        let _idx = meta.committed_index();
        max_us = max_us.max(t0.elapsed().as_micros());
    }
    writer.join().expect("writer done");
    println!("meta snapshot/committed_index max latency over N={n}: {max_us} us (injected persist 400 ms)");
    assert!(
        max_us < 200_000,
        "readers blocked behind persist: max {max_us} us >= 200 ms over N={n}"
    );
}

/// Regression (b): concurrent updates serialize; the
/// LAST applied value wins in the persisted file (no lost
/// update, no stale overwrite). N = total updates.
#[test]
fn meta_concurrent_updates_last_wins() {
    let _gate = TEST_PERSIST_GATE.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (_engine, state) = make_engine_and_state(&root, 1);
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let _delay = PersistDelayGuard::set(5);
    let seq = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut joins = Vec::new();
    for _ in 0..8 {
        let m = Arc::clone(&meta);
        let s = Arc::clone(&seq);
        joins.push(std::thread::spawn(move || {
            for _ in 0..25 {
                let v = s.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                m.update(|mm| mm.purged = Some(make_log_id(1, 1, v)))
                    .expect("update");
            }
        }));
    }
    for j in joins {
        j.join().expect("writer");
    }
    drop(_delay);
    // One final persist flushes the latest snapshot.
    meta.update(|_| {}).expect("final persist");
    let reopened = RaftMetaFile::open(&state).expect("reopen");
    let purged = reopened.snapshot().purged.expect("purged persisted");
    println!(
        "meta concurrent updates N=200 final purged index={}",
        purged.index
    );
    assert_eq!(purged.index, 199, "last update must win (no lost update)");
}

/// #332 round 3: a burst of concurrent meta updates coalesces
/// onto few fsync waves instead of one serialized wave per
/// caller. With a 3000 ms injected persist latency, N=8 updates
/// serialized would run 8 waves; group-committed they run at
/// most ~2 waves (asserted by count, #564). Each caller must
/// also find its OWN update
/// durable in the file the moment its `update()` returns
/// (durability-before-return semantics preserved).
#[test]
fn meta_persist_group_commit_coalesces_burst() {
    let _gate = TEST_PERSIST_GATE.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (_engine, state) = make_engine_and_state(&root, 1);
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let _delay = PersistDelayGuard::set(3000);
    const N: u64 = 8;
    test_persist_waves_reset(&meta.path);
    let start_gate = Arc::new(std::sync::Barrier::new((N + 1) as usize));
    let t0 = std::time::Instant::now();
    let mut joins = Vec::new();
    for idx in 0..N {
        let m = Arc::clone(&meta);
        let st = Arc::clone(&state);
        let gate = Arc::clone(&start_gate);
        joins.push(std::thread::spawn(move || {
            gate.wait();
            let term = 1000 + idx;
            // #405: `term_leaders` is deleted; `committed` is the
            // arbitrary persisted field this test updates per
            // writer (with the wave's own term/leader/index).
            let want = make_log_id(term, idx + 1, 0);
            m.update(|mm| {
                mm.committed = Some(want);
            })
            .expect("group update");
            // Durability-before-return: our own entry is in
            // the persisted file now. (Another concurrent wave
            // may already have overwritten `committed` with its
            // own value, so only the final check below is exact;
            // here the file must parse and hold *some* writer's
            // committed id for this burst.)
            let on_disk = RaftMetaFile::open(&st)
                .expect("reopen")
                .snapshot()
                .committed;
            assert!(
                on_disk.is_some(),
                "update {idx} returned before its wave persisted it"
            );
        }));
    }
    start_gate.wait();
    for j in joins {
        j.join().expect("writer");
    }
    let elapsed = t0.elapsed();
    let snap = RaftMetaFile::open(&state).expect("reopen").snapshot();
    // `committed` is single-valued (the deleted `term_leaders`
    // map held one entry per writer): the surviving value must
    // be one writer's burst value, and the elapsed bound below
    // is the group-commit proof (serialized waves >= 3.2 s).
    let survivors: Vec<_> = (0..N)
        .map(|idx| make_log_id(1000 + idx, idx + 1, 0))
        .collect();
    assert!(
        snap.committed.is_some_and(|c| survivors.contains(&c)),
        "burst updates lost: committed={:?}",
        snap.committed
    );
    println!("meta group-commit N={N} survivors={:?}", snap.committed);
    // #564: wave-count evidence instead of a wall-clock bound.
    // Why-line: before = burst elapsed < 2000 ms at 400 ms/wave;
    // after = waves <= 3 counted at the delay hook, because a
    // loaded host stretches even coalesced waves past a fixed
    // elapsed bound, while uncoalesced updates run one wave per
    // caller (8). The barrier start above makes all 8 callers
    // arrive together; 1-2 waves is the group-commit shape, 3
    // leaves scheduling slack. The injected wave is 3000 ms
    // (raised from 1000 ms after a whole-lib gate run recorded
    // waves=4: a barrier-released caller descheduled past the
    // 1000 ms arrival window correctly started a later wave —
    // the window, not the coalescing, was the flake). The count
    // is per meta file: a later whole-lib run at 3000 ms recorded
    // waves=7 from parallel raft tests sharing the process-global
    // delay, which the per-path count excludes.)
    let waves = test_persist_waves_for(&meta.path);
    eprintln!(
        "332r3: N={N} concurrent meta updates coalesced in {elapsed:?} \
             (injected wave 3000 ms; waves={waves}; serialized would be \
             {N} waves >= {:?})",
        Duration::from_millis(3000 * N)
    );
    assert!(
        (1..=3).contains(&waves),
        "N={N} updates ran {waves} persist waves; group commit must \
             coalesce onto <=3 waves (serialized would be {N})"
    );
}

/// Regression (c): `save_vote` on a current-thread
/// runtime must not occupy the worker during its persist — a
/// 10 ms ticker task keeps advancing while the persist sleeps.
/// N = ticker ticks during save_vote.
#[test]
fn save_vote_does_not_occupy_current_thread_worker() {
    let _gate = TEST_PERSIST_GATE.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (_engine, state) = make_engine_and_state(&root, 1);
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let mut store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
    let _delay = PersistDelayGuard::set(400);
    use openraft::storage::RaftLogStorage as _;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let ticks = rt.block_on(async {
        let counter = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let c2 = Arc::clone(&counter);
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(10)).await;
                c2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        });
        let before = counter.load(std::sync::atomic::Ordering::Relaxed);
        store
            .save_vote(&Vote::new_committed(9, 1))
            .await
            .expect("save_vote");
        let during = counter.load(std::sync::atomic::Ordering::Relaxed) - before;
        ticker.abort();
        during
    });
    println!("save_vote current-thread ticker ticks during persist: N={ticks}");
    assert!(
        ticks >= 20,
        "worker occupied by persist: only {ticks} ticks during 400 ms save_vote"
    );
    // And the vote really persisted. (#405: no term->leader map
    // is seeded by save_vote any more — the frame carries it.)
    let snap = meta.snapshot();
    assert_eq!(snap.vote, Some(Vote::new_committed(9, 1)));
}

/// Regression (d): a not-due `save_committed` must not enter
/// the blocking pool. With a 1.5 s injected persist delay, 127
/// not-due calls return inline (committed visible immediately,
/// nothing persisted, zero blocking submissions); the 128th
/// (due) call goes through the blocking persist and is awaited
/// to completion. N = not-due calls examined.
#[test]
fn save_committed_not_due_skips_blocking_pool() {
    let _gate = TEST_PERSIST_GATE.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (_engine, state) = make_engine_and_state(&root, 1);
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let mut store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
    TEST_SAVE_COMMITTED_BLOCKING_SPAWNS.store(0, std::sync::atomic::Ordering::Relaxed);
    let _delay = PersistDelayGuard::set(1500);
    use openraft::storage::RaftLogStorage as _;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let (
        not_due_elapsed,
        spawns_after_not_due,
        persisted_after_not_due,
        due_elapsed,
        spawns_after_due,
    ) = rt.block_on(async {
        let t0 = std::time::Instant::now();
        for i in 1..=127u64 {
            store
                .save_committed(Some(make_log_id(1, 1, i)))
                .await
                .expect("not-due save_committed");
        }
        let not_due_elapsed = t0.elapsed();
        let spawns_after_not_due =
            TEST_SAVE_COMMITTED_BLOCKING_SPAWNS.load(std::sync::atomic::Ordering::Relaxed);
        let persisted_after_not_due = RaftMetaFile::open(&state)
            .expect("meta reopen")
            .snapshot()
            .committed;
        let t1 = std::time::Instant::now();
        store
            .save_committed(Some(make_log_id(1, 1, 128)))
            .await
            .expect("due save_committed");
        let due_elapsed = t1.elapsed();
        let spawns_after_due =
            TEST_SAVE_COMMITTED_BLOCKING_SPAWNS.load(std::sync::atomic::Ordering::Relaxed);
        (
            not_due_elapsed,
            spawns_after_not_due,
            persisted_after_not_due,
            due_elapsed,
            spawns_after_due,
        )
    });
    // The 127 not-due calls changed only memory: visible
    // immediately, nothing on disk, no blocking submission —
    // and all of it far under the 1.5 s persist delay.
    assert_eq!(meta.committed_index(), 128, "128th (due) call applied");
    assert_eq!(
        spawns_after_not_due, 0,
        "not-due save_committed entered the blocking pool"
    );
    assert!(
        not_due_elapsed < Duration::from_millis(500),
        "127 not-due calls took {not_due_elapsed:?} (persist delay is 1.5 s)"
    );
    assert_eq!(
        persisted_after_not_due, None,
        "a not-due save_committed must not persist"
    );
    // The due call submitted exactly once and was awaited
    // through the injected persist delay.
    assert_eq!(
        spawns_after_due, 1,
        "due save_committed must submit exactly one blocking persist"
    );
    assert!(
        due_elapsed >= Duration::from_millis(1000),
        "due save_committed returned after {due_elapsed:?}, before its 1.5 s persist"
    );
    // The persisted file now holds the due value, and the
    // since-persist counter reset after that successful persist.
    let reopened = RaftMetaFile::open(&state).expect("meta reopen");
    assert_eq!(
        reopened.snapshot().committed,
        Some(make_log_id(1, 1, 128)),
        "due persist must be durable"
    );
    assert_eq!(
        meta.committed_since_persist
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "counter must reset only after a successful persist"
    );
    println!(
        "save_committed not-due: N=127 elapsed={not_due_elapsed:?} spawns={spawns_after_not_due}; \
             due elapsed={due_elapsed:?} spawns_total={spawns_after_due}"
    );
}

/// Snapshot-rebuild term fabrication (bootstrap-from-backup
/// restart panic): an empty follower that installed a snapshot
/// covering index 7 (created in term 2 by leader 21) is stopped
/// and restarted in term 3. Its WAL was reset by the install, so
/// at startup openraft rebuilds the snapshot and `term_at(seq)`
/// is `None` for the purged record. The rebuilt snapshot's last
/// log id must be the persisted `(term2, 21, 7)` — never a
/// fabricated `(term3, 21, 7)` from the current term, which is
/// ahead of the persisted committed `(term2, 21, 7)` at the same
/// index and panics openraft's `snapshot_last_log_id <=
/// committed` validation. Deterministic: exact persisted meta
/// shape, no timing, no cluster.
#[test]
fn snapshot_last_log_id_for_purged_record_uses_persisted_log_id() {
    let bad_snapshot = make_log_id(3, 21, 7);
    let installed = make_log_id(2, 21, 7);
    // The corrupt `snapshot` field an unfixed binary persisted on
    // the restart rebuild (and the value the panic named).
    let meta = RaftMeta {
        purged: Some(installed),
        snapshot_installed: Some(installed),
        snapshot: Some(bad_snapshot),
        ..Default::default()
    };
    // Exact bad shape: seq 8 (index 7), record purged, current
    // (manifest) term 3.
    assert_eq!(
        snapshot_last_log_id_for(8, None, &meta, 3, None),
        Some(installed),
        "purged record: persisted term2 log id must win over current term3"
    );
    // Retained record: its own term wins even if a persisted id
    // for the index exists (log may have been truncated and
    // re-appended under a new leader).
    assert_eq!(
        snapshot_last_log_id_for(8, Some((2, 21)), &meta, 3, None),
        Some(installed)
    );
    assert_eq!(
        snapshot_last_log_id_for(8, Some((3, 21)), &meta, 3, None),
        Some(bad_snapshot),
        "retained term3 record must be reported as term3"
    );
    // Install crash window: only the leader-supplied snapshot id
    // is persisted (no purged / snapshot_installed yet).
    let crash = RaftMeta {
        snapshot: Some(installed),
        ..Default::default()
    };
    assert_eq!(
        snapshot_last_log_id_for(8, None, &crash, 3, None),
        Some(installed)
    );
    // No persisted id at a different index may be borrowed. With
    // no frame and no persisted id, the snapshot manifest is the
    // next source (#405: `base_leader` moved into 405-1).
    let other = RaftMeta {
        purged: Some(make_log_id(2, 21, 5)),
        ..Default::default()
    };
    assert_eq!(
        snapshot_last_log_id_for(8, None, &other, 3, Some(21)),
        Some(make_log_id(3, 21, 7)),
        "manifest base_leader is the fallback source"
    );
    // No frame, no persisted id, no manifest leader: None (the
    // loud error path), never an invented (term, 0).
    let bare = RaftMeta::default();
    assert_eq!(
        snapshot_last_log_id_for(8, None, &bare, 3, None),
        None,
        "no source for the leader must yield None, never fabricated 0"
    );
    // Empty log.
    assert_eq!(snapshot_last_log_id_for(0, None, &meta, 3, None), None);
    println!("snapshot_last_log_id_for: N=7 cases, bad shape repaired to term2");
}

/// Regression (killed-node restart, exact field signature):
/// construct the on-disk state a SIGKILL leaves behind when the
/// persisted applied watermark lagged a snapshot purge
/// (`.repl_state applied_seq=10 wal` while meta says
/// purged/committed are far ahead and the WAL floor has moved
/// past them). Pre-fix, `start_raft_node` fails with
/// "Failed to get log entries, expected index: [10, 74), got
/// [None, None)". Post-fix the node boots: entries at or below
/// the purge point are covered by the snapshot whose flushed
/// files the purge was gated on, so `applied_state` must never
/// report an index below the purge coverage.
#[tokio::test]
async fn stale_persisted_applied_after_purge_recovers_on_cold_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    {
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let wal = state.wal().expect("wal attached");
        append_blanks(&wal, &meta, 0, 200);
        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            Arc::clone(&meta),
            Arc::new(FaultControl::new()),
        );
        let entries: Vec<RaftEntry> = (0..200).map(|i| blank_entry(1, 1, i)).collect();
        sm.apply(entries).await.expect("apply blanks");
        // committed=199 raft index, persisted (simulating the
        // tiered save_committed boundary being crossed), plus
        // the membership/vote a real bootstrapped node would
        // have persisted (single-voter membership at index 0).
        let membership = Membership::new(
            vec![BTreeSet::from([1u64])],
            BTreeMap::from([(1u64, BasicNode::new("127.0.0.1:1"))]),
        );
        meta.update(|m| {
            m.committed = Some(make_log_id(1, 1, 199));
            m.membership = Some(StoredMembership::new(
                Some(make_log_id(1, 1, 0)),
                membership,
            ));
            m.vote = Some(Vote::new_committed(1, 1));
        })
        .expect("persist committed/membership/vote");
        let mut log_store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
        log_store
            .purge(make_log_id(1, 1, 150))
            .await
            .expect("purge to 150");
        // Simulate the crash-window lag: the .repl_state file on
        // disk still carries the old applied watermark.
        set_persisted_applied_seq(&root, 10);
        wal.close().expect("wal close");
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Cold restart: fresh engine/state from the same files.
    let (engine, state) = make_engine_and_state(&root, 1);
    assert_eq!(state.applied_seq(), 10, "stale persisted applied loaded");
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        RaftMetaFile::open(&state).expect("meta reopen"),
        Arc::new(FaultControl::new()),
    );
    engine.init_replication().expect("init replication");
    let (last_applied, _) = sm.applied_state().await.expect("applied_state");
    let applied_index = last_applied.map(|l| l.index).unwrap_or(0);
    assert!(
        applied_index >= 150,
        "applied_state must be clamped to purge coverage (150), got {applied_index}"
    );

    // Full boot path (Openraft get_initial_state + reapply).
    let rcfg = RaftConfig {
        raft_id: 1,
        peers: vec![(1, "127.0.0.1:1".to_string())],
        dial_overrides: BTreeMap::new(),
        election_timeout_min_ms: 300,
        election_timeout_max_ms: 600,
        heartbeat_ms: 60,
        read_mode: RaftReadMode::default(),
        write_timeout_ms: 10_000,
        secret: None,
        faults: Arc::new(FaultControl::new()),
    };
    let runtime = start_raft_node(Arc::clone(&engine), Arc::clone(&state), rcfg)
        .await
        .expect("raft node must boot from stale-applied + purged state");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let m = runtime.raft_handle().metrics().borrow().clone();
        if matches!(m.state, openraft::ServerState::Leader) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "single node did not elect itself after recovery: \
                 state={:?} term={} leader={:?} running={:?} last_log={:?} \
                 last_applied={:?} membership={:?}",
            m.state,
            m.current_term,
            m.current_leader,
            m.running_state,
            m.last_log_index,
            m.last_applied,
            m.membership_config
                .membership()
                .nodes()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    runtime.shutdown().await;
}

/// #400: `persist_state` can durably claim `applied_seq` above
/// `synced_seq` (role/term/leader persists carry no data sync).
/// After a power loss drops the unsynced column tail, Raft
/// startup must NOT report those seqs as applied — Openraft
/// would never re-deliver them and the acknowledged rows are
/// lost for good. `applied_state` must clamp the reported
/// index to the synced watermark (never below purge/snapshot
/// coverage), so the committed entries are re-delivered and
/// re-land. N=3 records, 5 rows.
#[tokio::test]
async fn power_loss_applied_above_synced_is_redelivered_400() {
    use crate::{ColumnData, ColumnDef, ColumnType, QueryResult};

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let date = crate::types::Date::parse("2026.12.11").expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts col"),
        ColumnDef::new("px", ColumnType::Float).expect("px col"),
    ];
    let kinds: Vec<RecordKind> = vec![
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: schema.clone(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(vec![100, 101]),
                ColumnData::Float(vec![1.0, 2.0]),
            ],
        },
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row: 2,
            columns: vec![
                ColumnData::Timestamp(vec![102, 103, 104]),
                ColumnData::Float(vec![30.0, 31.0, 32.0]),
            ],
        },
    ];
    // Phase 1 (real execution): apply all three records, then
    // persist state exactly as a role/term change does — no
    // data checkpoint, so synced stays 0 while applied is 3.
    {
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let wal = state.wal().expect("wal attached");
        for kind in kinds {
            let rec = wal
                .append_no_wait_with_leader(kind, 1, 1)
                .expect("wal append");
            engine.apply_log_record(&rec).expect("apply record");
        }
        state.set_applied(3).expect("set applied");
        state.persist_state().expect("persist state");
        eprintln!(
            "EXP400 before_crash persisted_applied={} persisted_synced={} N=3",
            state.persisted_applied_seq(),
            state.persisted_synced_seq()
        );
        assert_eq!(state.persisted_applied_seq(), 3, "applied persisted");
        assert_eq!(state.persisted_synced_seq(), 0, "nothing synced");
        drop(wal);
        drop(meta);
        drop(engine);
        drop(state);
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Power loss: the unsynced column tail (rows 3..5) never
    // reached disk; only the 2-row prefix survives.
    let storage = crate::partition::resolve_storage_dir(&root.join("2026.12.11").join("trades"));
    for col in ["ts", "px"] {
        let p = storage.join(col);
        let mut bytes = std::fs::read(&p).expect("read col");
        bytes.truncate(2 * 8);
        std::fs::write(&p, &bytes).expect("drop unsynced tail");
    }
    // Phase 2: cold restart as a Raft follower, startup heal,
    // then the Openraft initial-state + re-delivery contract.
    let (engine, state) = make_engine_and_state(&root, 1);
    engine
        .init_replication()
        .expect("init replication on restart");
    engine.heal_excess_rows_beyond_log(0).expect("startup heal");
    let meta = RaftMetaFile::open(&state).expect("meta reopen");
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::new(FaultControl::new()),
    );
    let (last_applied, _) = sm.applied_state().await.expect("applied_state");
    let reported_index = last_applied.map(|l| l.index);
    eprintln!(
            "EXP400 restart persisted_applied={} persisted_synced={} reported_index={reported_index:?} N=3",
            state.persisted_applied_seq(),
            state.persisted_synced_seq()
        );
    assert_eq!(
        reported_index, None,
        "#400: applied(3) above synced(0) must not be reported applied"
    );
    // Re-deliver exactly what Openraft would: committed WAL
    // entries above the reported index, through the real SM apply.
    let wal = state.wal().expect("wal attached on restart");
    let mut entries: Vec<RaftEntry> = Vec::new();
    for seq in 1..=3u64 {
        let rec = wal.read_at(seq).expect("wal read").expect("record present");
        entries.push(record_to_entry(&rec).expect("entry"));
    }
    sm.apply(entries).await.expect("SM re-apply");
    let rows = match engine
        .execute("SELECT px FROM trades ORDER BY ts")
        .expect("query")
    {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .into_iter()
            .map(|r| {
                r.into_iter()
                    .next()
                    .flatten()
                    .expect("px cell")
                    .parse::<f64>()
                    .expect("px f64")
            })
            .collect::<Vec<_>>(),
        other => panic!("expected rows, got {other:?}"),
    };
    eprintln!("EXP400 after_redelivery rows={rows:?} N=5");
    assert_eq!(
        rows,
        vec![1.0, 2.0, 30.0, 31.0, 32.0],
        "#400: acknowledged rows must be re-landed after power loss"
    );
    assert_eq!(state.applied_seq(), 3, "re-apply restores applied");
}

/// #400 (snapshot build): building a snapshot on a LIVE node
/// must not zero its synced watermark (`forget_synced` is for
/// wholesale tree/log replacement, i.e. install). The build
/// completes by persisting `applied = manifest.seq`; with the
/// watermark forgotten that persist writes `synced_seq=0`,
/// manufacturing exactly the applied>synced pair #400 forbids.
#[tokio::test]
async fn snapshot_build_preserves_synced_watermark_400() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
    engine.checkpoint_applied().expect("checkpoint");
    assert_eq!(state.persisted_synced_seq(), 10, "checkpoint certifies 10");
    let builder = on_demand_test_builder(&engine, &state, &meta, &faults);
    builder
        .build_snapshot_single_flight()
        .await
        .expect("snapshot build");
    eprintln!(
        "EXP400B after_build persisted_applied={} persisted_synced={} N=10",
        state.persisted_applied_seq(),
        state.persisted_synced_seq()
    );
    assert_eq!(
        state.persisted_synced_seq(),
        10,
        "#400: snapshot build must not forget the synced watermark"
    );
    let text = std::fs::read_to_string(root.join(".repl_state")).expect("state file");
    assert!(
        text.contains("synced_seq=10"),
        "#400: persisted file must keep synced_seq=10, got {text:?}"
    );
}

/// #498 round 2: a persisted pair with `synced_seq` past
/// `seal_synced_seq` (written by a build that certified the data
/// watermark past a still-unpublished seal record, or any legacy
/// pair of that shape) must not make `applied_state` report the
/// seal record applied — Openraft would never re-deliver it, the
/// publish stays lost, and the first post-seal Append diverges
/// into failed-stop. The reported position must rest at the seal
/// watermark (seq 9, raft index 8) so seq 10 re-delivers. The
/// trades manifest stops at seq 2 so the startup-derived
/// certified floor stays below the seal watermark, exactly as in
/// the incident. N=3 checks.
#[tokio::test]
async fn applied_state_never_reports_past_seal_watermark_498() {
    use crate::{ColumnData, ColumnDef, ColumnType};

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let date = crate::types::Date::parse("2026.12.11").expect("date");
    let kinds: Vec<RecordKind> = vec![
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: vec![
                ColumnDef::new("ts", ColumnType::Timestamp).expect("ts col"),
                ColumnDef::new("px", ColumnType::Float).expect("px col"),
            ],
            cluster_by: None,
            primary_key: Vec::new(),
        },
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(vec![100, 101]),
                ColumnData::Float(vec![1.0, 2.0]),
            ],
        },
    ];
    // Phase 1: two real records + a checkpoint (manifest lsn 2,
    // watermarks 2/2), then eight Noop records (seqs 3..=10) and a
    // certification that leaves both watermarks at 10.
    {
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let wal = state.wal().expect("wal attached");
        for kind in kinds {
            let rec = wal
                .append_no_wait_with_leader(kind, 1, 1)
                .expect("wal append");
            engine.apply_log_record(&rec).expect("apply record");
        }
        engine.checkpoint_applied().expect("checkpoint");
        append_blanks(&wal, &meta, 2, 8);
        state.set_applied(10).expect("set applied");
        state.mark_synced_to(10).expect("mark synced to 10");
        assert_eq!(state.persisted_synced_seq(), 10);
        assert_eq!(state.persisted_seal_synced_seq(), 10);
        drop(wal);
        drop(meta);
        drop(engine);
        drop(state);
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Rewrite the persisted pair to the #498 legacy shape — data
    // watermark at 10, seal watermark stopped at 9 — resealing the
    // CRC-32C trailer so the loader trusts the file.
    let state_path = root.join(".repl_state");
    let text = std::fs::read_to_string(&state_path).expect("state file");
    let text = text.replace("seal_synced_seq=10", "seal_synced_seq=9");
    assert!(text.contains("seal_synced_seq=9"), "seal line rewritten");
    let pos = text.rfind("\ncrc=").expect("crc trailer present");
    let body = &text[..pos + 1];
    let fixed = format!(
        "{}crc={:08x}\n",
        body,
        crate::repl::log::crc32c(body.as_bytes())
    );
    std::fs::write(&state_path, fixed).expect("rewrite state");
    // Phase 2: cold restart; the startup-derived certified floor
    // stays at the seq-2 manifest, below the seal watermark.
    let (engine, state) = make_engine_and_state(&root, 1);
    engine
        .init_replication()
        .expect("init replication on restart");
    assert_eq!(state.persisted_synced_seq(), 10, "loaded data watermark");
    assert_eq!(
        state.persisted_seal_synced_seq(),
        9,
        "loaded seal watermark"
    );
    assert!(
        state.certified_floor() < 9,
        "certified floor {} must stay below the seal watermark",
        state.certified_floor()
    );
    let meta = RaftMetaFile::open(&state).expect("meta reopen");
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::new(FaultControl::new()),
    );
    let (last_applied, _) = sm.applied_state().await.expect("applied_state");
    eprintln!(
        "R498R2 reported_index={:?} applied={} synced={} seal_synced={}",
        last_applied.map(|l| l.index),
        state.applied_seq(),
        state.persisted_synced_seq(),
        state.persisted_seal_synced_seq()
    );
    assert_eq!(
        last_applied.map(|l| l.index),
        Some(8),
        "#498: applied_state must rest at the seal watermark (seq 9) so the \
         unpublished seq-10 record re-delivers"
    );
}

/// #400 (purge coverage): the persisted purge marker is what
/// `applied_state` clamps UP to, so it must only be recorded
/// after the data tree sync certifies the purge target. A
/// failed sync (here: a registered tier root that vanished,
/// #392 S5 shape) must leave `purged` untouched and the WAL
/// records in place for re-delivery.
#[tokio::test]
async fn purge_records_coverage_only_after_sync_400() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
    let _ = &engine;
    let _ = &faults;
    state.set_sync_roots(vec![root.join("tier-missing")]);
    let mut log_store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
    log_store
        .purge(make_log_id(1, 1, 5))
        .await
        .expect("purge reports ok (retry later)");
    let purged = meta.snapshot().purged;
    eprintln!("EXP400C purged_after_failed_sync={purged:?} N=1");
    assert_eq!(
        purged, None,
        "#400: purge coverage must not be recorded before the sync certifies it"
    );
    assert_eq!(
        state.wal().expect("wal").first_seq(),
        1,
        "#400: WAL records stay for re-delivery when the sync fails"
    );
}

/// #414 drain (SM level): an apply parked inside overlap
/// verification (its blocking thread holds a pinned physical
/// snapshot) is counted in-flight, and the drain wait does not
/// return until the park is released and the apply finishes.
/// N=1 parked apply. This is the exact shape that SIGBUSed
/// snapshot304: the previous incarnation's apply was still in
/// verification while the next incarnation's heal cut columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_drain_waits_for_apply_parked_in_overlap_verification_414() {
    use crate::{ColumnData, ColumnDef, ColumnType};

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let date = crate::types::Date::parse("2026.12.11").expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts col"),
        ColumnDef::new("px", ColumnType::Float).expect("px col"),
        ColumnDef::new("s", ColumnType::Symbol).expect("s col"),
    ];
    let append_kind = |start_row: u64| RecordKind::Append {
        table: "trades".to_string(),
        date,
        start_row,
        columns: vec![
            ColumnData::Timestamp(vec![100, 101]),
            ColumnData::Float(vec![1.0, 2.0]),
            ColumnData::symbol_strs(&["aa", "bbb"]),
        ],
    };
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let wal = state.wal().expect("wal attached");
    let create = wal
        .append_no_wait_with_leader(
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: schema.clone(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
            1,
            1,
        )
        .expect("create append");
    engine.apply_log_record(&create).expect("apply create");
    let first = wal
        .append_no_wait_with_leader(append_kind(0), 1, 1)
        .expect("append append");
    engine.apply_log_record(&first).expect("apply first append");
    state.set_applied(2).expect("set applied");
    // Overlapping re-apply of the same append (the re-delivery
    // shape): verification pins a physical snapshot, then parks.
    let overlap_rec = wal
        .append_no_wait_with_leader(append_kind(0), 1, 1)
        .expect("overlap append");
    let entry = record_to_entry(&overlap_rec).expect("entry");
    drop(wal);
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::new(FaultControl::new()),
    );
    let tracker = sm.apply_tracker();
    crate::repl::apply::arm_overlap_verify_pause();
    let apply_task = tokio::spawn(async move { sm.apply(vec![entry]).await });
    // Wait until the apply is parked inside verification.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !crate::repl::apply::overlap_verify_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "#414 drain: apply never reached the overlap-verification park (N=1)"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        tracker.active_count() >= 1,
        "#414: parked apply must be counted in-flight (active={})",
        tracker.active_count()
    );
    let drain = {
        let tracker = Arc::clone(&tracker);
        tokio::spawn(async move { tracker.wait_drained().await })
    };
    tokio::time::sleep(Duration::from_millis(150)).await;
    let drained_while_parked = !drain.is_finished();
    crate::repl::apply::release_overlap_verify_pause();
    let applied = apply_task.await.expect("apply task join");
    assert!(applied.is_ok(), "#414: parked apply completes: {applied:?}");
    drain.await.expect("drain task join");
    eprintln!(
        "EXP414 drain drained_while_parked={drained_while_parked} active={} finished={} N=1",
        tracker.active_count(),
        tracker.finished_count()
    );
    assert!(
        drained_while_parked,
        "#414: shutdown drain returned while an apply was parked in overlap verification"
    );
    assert_eq!(
        tracker.active_count(),
        0,
        "#414: drain ends at zero in-flight"
    );
    assert!(tracker.finished_count() >= 1, "#414: finished count N>=1");
}

/// #414 drain (runtime level): `RaftRuntime::shutdown` does not
/// return while an apply guard is held, and returns once it
/// drops. N=1 held guard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runtime_shutdown_waits_for_inflight_apply_414() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let rcfg = RaftConfig {
        raft_id: 1,
        peers: vec![(1, "127.0.0.1:1".to_string())],
        dial_overrides: BTreeMap::new(),
        election_timeout_min_ms: 300,
        election_timeout_max_ms: 600,
        heartbeat_ms: 60,
        read_mode: RaftReadMode::default(),
        write_timeout_ms: 10_000,
        secret: None,
        faults: Arc::new(FaultControl::new()),
    };
    let runtime = start_raft_node(Arc::clone(&engine), Arc::clone(&state), rcfg)
        .await
        .expect("raft node starts");
    let guard = runtime
        .apply_tracker
        .begin()
        .expect("#414: tracker open before shutdown");
    assert_eq!(
        runtime.apply_in_flight(),
        1,
        "#414: one in-flight apply held"
    );
    let rt = Arc::clone(&runtime);
    let shutdown_task = tokio::spawn(async move { rt.shutdown().await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let returned_while_held = shutdown_task.is_finished();
    drop(guard);
    shutdown_task.await.expect("shutdown task join");
    eprintln!(
            "EXP414 runtime_shutdown returned_while_held={returned_while_held} in_flight={} finished={} N=1",
            runtime.apply_in_flight(),
            runtime.applies_finished()
        );
    assert!(
        !returned_while_held,
        "#414: RaftRuntime::shutdown returned while an apply was in flight"
    );
    assert_eq!(runtime.apply_in_flight(), 0);
    // Close semantics: no new guarded work may begin after
    // shutdown closed the tracker (queued SM batches refuse at
    // entry instead of touching files after the drain).
    assert!(
        runtime.apply_tracker.is_closed(),
        "#414: tracker closed by shutdown"
    );
    assert!(
        runtime.apply_tracker.begin().is_none(),
        "#414: begin after close must refuse"
    );
}

/// #433 (review of the #414 drain): a background seal publish
/// scheduled by this incarnation runs on the process-global
/// bg-seal worker, OUTSIDE `ApplyTracker`. `shutdown` must not
/// return while that publish is still pending for the runtime's
/// root — the publish at return time must already have landed.
/// Adapted from the reviewer's `rev400_shutdown_leaves_bg_seal_pending_414`
/// probe (which observed `returned=true pub_before=0 pub_after=1`
/// on the pre-fix branch). N=1 held bg-seal job (fault-inject
/// hold at the publish point).
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// The serial366 guard serializes the WHOLE test body (root-scoped
// hold hook + process-global seal counters), so it is held across
// awaits by design; no other task in this test contends for it.
#[allow(clippy::await_holding_lock)]
async fn shutdown_waits_for_bg_seal_publish_414() {
    let _ser = crate::bg_seal::serial366_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let date = crate::types::Date::parse("2026.12.11").expect("date");
    // Leader-role engine/state (the shared test helper opens as
    // Replica, which rejects the CREATE/INSERT below); mirrors
    // the reviewer's probe2 helper.
    let rcfg_state = ReplConfig {
        mode: crate::repl::state::ReplMode::Raft,
        node_id: "1".to_string(),
        initial_role: Some(crate::repl::state::Role::Leader),
        wal_sync: crate::repl::WalSync::Batch,
        wal_segment_bytes: 1 << 20,
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg_state).expect("raft repl state");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    };
    let engine = Arc::new(
        crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
            .expect("engine open"),
    );
    engine.init_replication().expect("init replication");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)")
        .expect("create");
    engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1), ('2026-12-11 10:00:01', 'AAPL', 2)")
            .expect("insert");
    let handle = engine.lookup_table("trades").expect("lookup");
    let bg_root = handle
        .disk_table_clone()
        .expect("disk table")
        .bg_root()
        .to_path_buf();
    let rcfg = RaftConfig {
        raft_id: 1,
        peers: vec![(1, "127.0.0.1:1".to_string())],
        dial_overrides: BTreeMap::new(),
        election_timeout_min_ms: 300,
        election_timeout_max_ms: 600,
        heartbeat_ms: 60,
        read_mode: RaftReadMode::default(),
        write_timeout_ms: 10_000,
        secret: None,
        faults: Arc::new(FaultControl::new()),
    };
    let runtime = start_raft_node(Arc::clone(&engine), state, rcfg)
        .await
        .expect("raft node starts");
    // #453: release the hold on unwind too, so a failed assert
    // cannot leave the single bg-seal worker parked for the
    // next test. Sample `builds_before` BEFORE scheduling —
    // after scheduling, the worker may already have counted
    // this job's build, and the loop below would then wait for
    // a second build that never comes.
    struct HoldGuard;
    impl Drop for HoldGuard {
        fn drop(&mut self) {
            crate::bg_seal::set_hold_stream_for_root(false, None);
        }
    }
    let _hold_guard = HoldGuard;
    let builds_before = crate::bg_seal::stats().builds;
    crate::bg_seal::set_hold_stream_for_root(true, Some(&bg_root));
    crate::bg_seal::schedule_handle_at(Arc::clone(&handle), date, true, 0, None, None)
        .expect("schedule bg seal");
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while crate::bg_seal::stats().builds <= builds_before && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        crate::bg_seal::stats().builds > builds_before,
        "#433: bg seal build never started (N=1)"
    );
    assert!(
        !crate::bg_seal::wait_for_seal(&bg_root, date, Duration::from_millis(200)),
        "#433: seal publish should be held at the publish point"
    );
    let pub_before = crate::bg_seal::stats().publishes;
    // Shutdown in a task that also samples the publish count the
    // instant shutdown returns: on the pre-fix branch shutdown
    // returns at once (pub count still pub_before) and the held
    // publish lands afterwards.
    let rt = Arc::clone(&runtime);
    let shutdown_task = tokio::spawn(async move {
        rt.shutdown().await;
        crate::bg_seal::stats().publishes
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let returned_while_held = shutdown_task.is_finished();
    crate::bg_seal::set_hold_stream_for_root(false, None);
    let pub_at_return = tokio::time::timeout(Duration::from_secs(30), shutdown_task)
        .await
        .expect("#433: shutdown must return once the hold releases")
        .expect("#433: shutdown task join");
    eprintln!(
        "EXP433 shutdown_bg_seal returned_while_held={returned_while_held} \
             pub_before={pub_before} pub_at_return={pub_at_return} N=1"
    );
    assert!(
        !returned_while_held,
        "#433: shutdown returned while bg-seal publish pending (pub_before={pub_before})"
    );
    assert!(
            pub_at_return > pub_before,
            "#433: publish had not landed when shutdown returned (pub_before={pub_before} pub_at_return={pub_at_return})"
        );
    assert_eq!(runtime.apply_in_flight(), 0);
    crate::bg_seal::wait_all_settled(&bg_root);
}

/// #433 expiry contract: if the settle bound expires with a
/// bg-seal publish still pending, the bounded shutdown returns
/// `Err` naming the pending work (the public `shutdown` turns
/// that into a loud panic) — never silent success, and never a
/// hang past the bound. N=1 held bg-seal job, 600 ms bound.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::await_holding_lock)] // serializes the whole test body, as above
async fn shutdown_settle_bound_expiry_is_loud_error_433() {
    let _ser = crate::bg_seal::serial366_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let date = crate::types::Date::parse("2026.12.11").expect("date");
    let rcfg_state = ReplConfig {
        mode: crate::repl::state::ReplMode::Raft,
        node_id: "1".to_string(),
        initial_role: Some(crate::repl::state::Role::Leader),
        wal_sync: crate::repl::WalSync::Batch,
        wal_segment_bytes: 1 << 20,
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg_state).expect("raft repl state");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    };
    let engine = Arc::new(
        crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
            .expect("engine open"),
    );
    engine.init_replication().expect("init replication");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1)")
        .expect("insert");
    let handle = engine.lookup_table("trades").expect("lookup");
    let bg_root = handle
        .disk_table_clone()
        .expect("disk table")
        .bg_root()
        .to_path_buf();
    let rcfg = RaftConfig {
        raft_id: 1,
        peers: vec![(1, "127.0.0.1:1".to_string())],
        dial_overrides: BTreeMap::new(),
        election_timeout_min_ms: 300,
        election_timeout_max_ms: 600,
        heartbeat_ms: 60,
        read_mode: RaftReadMode::default(),
        write_timeout_ms: 10_000,
        secret: None,
        faults: Arc::new(FaultControl::new()),
    };
    let runtime = start_raft_node(Arc::clone(&engine), state, rcfg)
        .await
        .expect("raft node starts");
    // #453: release the hold on unwind too, so a failed assert
    // cannot leave the single bg-seal worker parked for the
    // next test. Sample `builds_before` BEFORE scheduling —
    // after scheduling, the worker may already have counted
    // this job's build, and the loop below would then wait for
    // a second build that never comes.
    struct HoldGuard;
    impl Drop for HoldGuard {
        fn drop(&mut self) {
            crate::bg_seal::set_hold_stream_for_root(false, None);
        }
    }
    let _hold_guard = HoldGuard;
    let builds_before = crate::bg_seal::stats().builds;
    crate::bg_seal::set_hold_stream_for_root(true, Some(&bg_root));
    crate::bg_seal::schedule_handle_at(Arc::clone(&handle), date, true, 0, None, None)
        .expect("schedule bg seal");
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while crate::bg_seal::stats().builds <= builds_before && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        crate::bg_seal::stats().builds > builds_before,
        "#433: bg seal build never started (N=1)"
    );
    let t0 = std::time::Instant::now();
    let res = tokio::time::timeout(
        Duration::from_secs(10),
        runtime.shutdown_with_settle_bound(Duration::from_millis(600)),
    )
    .await
    .expect("#433: bounded shutdown must not hang past its bound");
    let elapsed = t0.elapsed();
    crate::bg_seal::set_hold_stream_for_root(false, None);
    crate::bg_seal::wait_all_settled(&bg_root);
    eprintln!(
        "EXP433 expiry elapsed_ms={} res={res:?} N=1",
        elapsed.as_millis()
    );
    assert!(
        elapsed < Duration::from_secs(10),
        "#433: shutdown exceeded its bound grossly: {elapsed:?}"
    );
    let msg = res.expect_err("#433: bound expiry must be an Err, not silent success");
    assert!(
        msg.contains("bg-seal") && msg.contains("NOT quiescent"),
        "#433: error must name the pending bg-seal work, got: {msg}"
    );
}

/// The fenced reset must drop the persisted membership's log
/// id while keeping the config (and the vote): the leader
/// heals the node by replaying/installing a membership whose
/// log id is the old entry's, and Openraft debug-asserts that
/// every appended membership has a greater log id than the
/// seeded effective membership — seeding it with that same
/// log id kills the raft core thread on first heal contact.
#[test]
fn damaged_reset_drops_membership_log_id_but_keeps_config() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let wal = state.wal().expect("wal attached");
    append_blanks(&wal, &meta, 0, 10);
    let membership = Membership::new(
        vec![BTreeSet::from([1u64])],
        BTreeMap::from([(1u64, BasicNode::new("127.0.0.1:1"))]),
    );
    meta.update(|m| {
        m.committed = Some(make_log_id(1, 1, 9));
        m.purged = Some(make_log_id(1, 1, 5));
        m.membership = Some(StoredMembership::new(
            Some(make_log_id(1, 1, 0)),
            membership,
        ));
        m.vote = Some(Vote::new_committed(1, 1));
    })
    .expect("persist meta");
    // Damage: WAL floor jumps far past every coverage proof.
    wal.reset_to(100_000, 1, 1).expect("damage wal floor");

    reconcile_damaged_log_at_startup(&state, &meta).expect("reconcile");

    let after = meta.snapshot();
    assert!(after.fenced, "reset must fence the node");
    // fence1: the pre-damage committed point (index 9 > purged
    // 5) is remembered separately even though `committed` is
    // cleared for Openraft seeding.
    assert_eq!(after.fenced_committed, Some(make_log_id(1, 1, 9)));
    assert_eq!(after.committed, None);
    assert_eq!(after.purged, None);
    assert_eq!(after.snapshot, None);
    let sm = after.membership.expect("membership config kept");
    assert_eq!(sm.log_id(), &None, "membership log id must be dropped");
    assert!(
        sm.voter_ids().any(|id| id == 1),
        "membership config must survive the reset"
    );
    assert_eq!(
        after.vote.map(|v| v.leader_id().term),
        Some(1),
        "vote must survive so terms never regress"
    );
    assert_eq!(wal.last_seq(), 0, "wal reset to empty");
    assert_eq!(persisted_applied_seq(&root), 0, "applied zeroed on disk");
}

/// #314: data dir wiped while the sibling raft meta survives
/// with `snapshot == snapshot_installed == purged == committed`
/// (the post-snapshot-install shape) and an empty WAL. Every
/// pre-existing reconcile clause reads healthy (committed sits
/// exactly at coverage), but the node would report fabricated
/// coverage as its log state and fail-stop on the leader's
/// next entry (`expected seq 1, got coverage+1`). The reset
/// must fence it instead.
#[test]
fn empty_wal_with_meta_coverage_past_applied_is_fenced() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let wal = state.wal().expect("wal attached");
    assert_eq!(wal.last_seq(), 0, "wiped WAL is empty");
    assert_eq!(state.applied_seq(), 0, "wiped .repl_state applied is 0");
    let lid = make_log_id(16, 3, 5316);
    meta.update(|m| {
        m.snapshot = Some(lid);
        m.snapshot_installed = Some(lid);
        m.purged = Some(lid);
        m.committed = Some(lid);
    })
    .expect("persist meta");

    reconcile_damaged_log_at_startup(&state, &meta).expect("reconcile");

    let after = meta.snapshot();
    assert!(after.fenced, "#314: unbacked coverage must fence the node");
    assert_eq!(after.fenced_committed, Some(lid));
    assert_eq!(after.snapshot, None);
    assert_eq!(after.snapshot_installed, None);
    assert_eq!(after.purged, None);
    assert_eq!(after.committed, None);
    assert_eq!(wal.last_seq(), 0, "wal stays empty for leader heal");
    assert_eq!(wal.next_seq(), 1, "leader snapshot/log heals from seq 1");
}

/// #314 (installed shape), #405 step 2 form: snapshot installed
/// (applied == snapshot base == meta coverage), the install
/// `reset_to` advances the durable BASE header, then the
/// process stops before any post-install append. On reopen the
/// empty WAL floors at the base from the header itself — no
/// startup repair remains — and reconcile leaves the intact
/// node unfenced with the leader's `base + 1` entry appendable.
/// (The pre-#405 version of this test hand-built the old
/// in-memory-only reset shape, which the BASE header makes
/// impossible to produce; the shape here is the real install.)
#[test]
fn empty_wal_at_snapshot_base_restores_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let wal = state.wal().expect("wal attached");
    let lid = make_log_id(2, 3, 9); // wal seq 10
    meta.update(|m| {
        m.snapshot = Some(lid);
        m.snapshot_installed = Some(lid);
        m.purged = Some(lid);
        m.committed = Some(lid);
    })
    .expect("persist meta");
    state
        .force_set_applied_persisted(10)
        .expect("applied at base");
    state.set_snapshot_base(10, 2, None).expect("snapshot base");
    // Install-shape reset (durable since #405 step 2), then a
    // cold reopen of the WAL from the header alone.
    wal.reset_to(10, 2, 3).expect("durable reset to base");
    let wal_dir = state.wal_dir();
    let wal_cfg = state.config().wal_config();
    wal.close().expect("close reset wal");
    let wal = crate::repl::log::Wal::open(&wal_dir, wal_cfg).expect("reopen wal");
    assert_eq!(
        wal.wal_base(),
        (10, 2, 3),
        "header carries the base exactly"
    );
    state.attach_wal(wal);
    let wal = state.wal().expect("wal attached");

    reconcile_damaged_log_at_startup(&state, &meta).expect("reconcile");

    let after = meta.snapshot();
    assert!(!after.fenced, "intact installed node must not fence");
    assert_eq!(after.snapshot_installed, Some(lid), "claims preserved");
    assert_eq!(wal.first_seq(), 11, "floor restored past the base");
    assert_eq!(wal.next_seq(), 11);
    assert_eq!(wal.last_seq(), 10);
    let rec = LogRecord::new(11, 3, RecordKind::Noop);
    assert!(
        wal.append_at(&rec).expect("append at base+1"),
        "leader's next entry must append, not gap"
    );
}

/// Regression (raft_powerloss torn-WAL non-convergence): a
/// persisted committed self-vote makes openraft resume this
/// node as leader at startup without an election, even when a
/// torn WAL tail left it with the shortest log in the cluster.
/// Downgrading it to an uncommitted vote for the same
/// (term, node) preserves never-vote-twice while forcing a
/// fresh election where log restriction applies. Votes for
/// other nodes, already-uncommitted votes, and the None case
/// must be left untouched; the downgrade must persist.
#[test]
fn committed_self_vote_is_downgraded_at_startup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (_engine, state) = make_engine_and_state(&root, 1);
    _engine.init_replication().expect("init replication");
    let meta = RaftMetaFile::open(&state).expect("meta open");

    // None: no-op.
    downgrade_resumed_leader_vote(&meta, 1).expect("downgrade none");
    assert_eq!(meta.snapshot().vote, None);

    // Committed self-vote: downgraded in place, same term/node,
    // and the downgrade is durable across a meta reopen (the
    // vote is what openraft reads at Engine::startup).
    meta.update(|m| m.vote = Some(Vote::new_committed(3, 1)))
        .expect("persist committed self-vote");
    downgrade_resumed_leader_vote(&meta, 1).expect("downgrade committed self");
    let after = meta.snapshot();
    assert_eq!(
        after.vote,
        Some(Vote::new(3, 1)),
        "committed self-vote must become an uncommitted vote for the same term/node"
    );
    assert!(
        !after.vote.expect("vote present").is_committed(),
        "downgraded vote must not resume leadership"
    );
    let reopened = RaftMetaFile::open(&state).expect("meta reopen");
    assert_eq!(
        reopened.snapshot().vote,
        Some(Vote::new(3, 1)),
        "downgrade must be persisted before the raft core starts"
    );

    // Already-uncommitted self-vote: untouched.
    downgrade_resumed_leader_vote(&meta, 1).expect("downgrade uncommitted self");
    assert_eq!(meta.snapshot().vote, Some(Vote::new(3, 1)));

    // Committed vote for another node (we are its follower):
    // untouched — this node is not the resumed leader.
    meta.update(|m| m.vote = Some(Vote::new_committed(4, 2)))
        .expect("persist committed peer vote");
    downgrade_resumed_leader_vote(&meta, 1).expect("downgrade committed peer");
    assert_eq!(
        meta.snapshot().vote,
        Some(Vote::new_committed(4, 2)),
        "a committed vote for another node must not be downgraded"
    );

    // Same committed self-vote, different configured id
    // (renumbered node): untouched, since that vote does not
    // name this node as leader.
    meta.update(|m| m.vote = Some(Vote::new_committed(5, 9)))
        .expect("persist committed foreign self vote");
    downgrade_resumed_leader_vote(&meta, 1).expect("downgrade foreign vote");
    assert_eq!(meta.snapshot().vote, Some(Vote::new_committed(5, 9)));
}

#[test]
fn fence_lifts_only_at_the_current_terms_commit() {
    let id = |term, index| openraft::LogId::new(openraft::LeaderId::new(term, 1), index);
    // Caught up to a commit of the leader's own term.
    assert!(super::fence_can_lift(3, Some(id(3, 100)), Some(id(3, 100))));
    assert!(super::fence_can_lift(3, Some(id(3, 100)), Some(id(3, 120))));
    // Behind the commit index: may still miss an acknowledged entry.
    assert!(!super::fence_can_lift(3, Some(id(3, 100)), Some(id(3, 99))));
    // New leader that has not committed in its own term yet.
    assert!(!super::fence_can_lift(
        3,
        Some(id(2, 100)),
        Some(id(2, 100))
    ));
    assert!(!super::fence_can_lift(3, None, Some(id(3, 100))));
    assert!(!super::fence_can_lift(3, Some(id(3, 100)), None));
}

/// fence1: the fenced-node vote decision. Point = remembered
/// commit (term 2, index 100) unless stated otherwise; the
/// voter itself is node 2, already voted in term 5 for node 1
/// unless stated otherwise.
#[test]
fn fenced_may_vote_only_for_covering_candidate() {
    use openraft::Vote;
    let id = |term, node, index| {
        openraft::LogId::new(openraft::CommittedLeaderId::new(term, node), index)
    };
    let point = Some(id(2, 1, 100));
    let own = Some(Vote::new(5, 1));
    let cand = |term, node| Vote::new(term, node);
    // Covering: same term, at/above the point -> grant-eligible.
    assert!(super::fenced_may_vote(
        point,
        own,
        Some(id(2, 1, 100)),
        cand(6, 1)
    ));
    assert!(super::fenced_may_vote(
        point,
        own,
        Some(id(2, 1, 150)),
        cand(6, 1)
    ));
    // Covering: newer term tail at/above the point index (the
    // 2-node deadlock survivor: long log, later leader terms).
    assert!(super::fenced_may_vote(
        point,
        own,
        Some(id(3, 1, 100)),
        cand(6, 1)
    ));
    assert!(super::fenced_may_vote(
        point,
        own,
        Some(id(7, 3, 5000)),
        cand(6, 1)
    ));
    // Not covering: shorter than the point, same term.
    assert!(!super::fenced_may_vote(
        point,
        own,
        Some(id(2, 1, 99)),
        cand(6, 1)
    ));
    // Not covering: newer term but SHORTER index — the trap a
    // plain lexicographic (term, index) comparison falls into.
    assert!(!super::fenced_may_vote(
        point,
        own,
        Some(id(3, 1, 50)),
        cand(6, 1)
    ));
    // Not covering: longer index but OLDER term (pre-commit
    // branch that cannot contain the committed entry).
    assert!(!super::fenced_may_vote(
        point,
        own,
        Some(id(1, 1, 10_000)),
        cand(6, 1)
    ));
    // Empty candidate log covers nothing (both-fenced case).
    assert!(!super::fenced_may_vote(point, own, None, cand(6, 1)));
    assert!(!super::fenced_may_vote(point, own, None, cand(6, 2)));
    // Unknown fence point (legacy fenced node): never votes.
    assert!(!super::fenced_may_vote(
        None,
        own,
        Some(id(9, 1, 10_000)),
        cand(6, 1)
    ));
    // Stale election term: candidate term behind our vote.
    assert!(!super::fenced_may_vote(
        point,
        own,
        Some(id(2, 1, 150)),
        cand(4, 1)
    ));
    // Same term, but we already voted for a different candidate.
    assert!(!super::fenced_may_vote(
        point,
        own,
        Some(id(2, 1, 150)),
        cand(5, 3)
    ));
    // Same term, same candidate as our recorded vote: eligible.
    assert!(super::fenced_may_vote(
        point,
        own,
        Some(id(2, 1, 150)),
        cand(5, 1)
    ));
    // No recorded own vote: term rules vacuous, coverage decides.
    assert!(super::fenced_may_vote(
        point,
        None,
        Some(id(2, 1, 150)),
        cand(1, 1)
    ));
    assert!(!super::fenced_may_vote(
        point,
        None,
        Some(id(2, 1, 50)),
        cand(1, 1)
    ));
    // Point at index 0: a present log at 0 covers it, empty doesn't.
    assert!(super::fenced_may_vote(
        Some(id(1, 1, 0)),
        own,
        Some(id(1, 1, 0)),
        cand(6, 1)
    ));
    assert!(!super::fenced_may_vote(
        Some(id(1, 1, 0)),
        own,
        None,
        cand(6, 1)
    ));
}

#[test]
fn raft_data_serde_roundtrip_and_legacy_form() {
    // New form: base64 string, compact on the wire.
    for payload in [
        Vec::new(),
        vec![0u8],
        vec![1, 2],
        vec![255, 0, 127],
        (0u8..=255).collect::<Vec<u8>>(),
        vec![7u8; 10_000],
    ] {
        let data = RaftData(payload.clone());
        let text = serde_json::to_string(&data).expect("serialize");
        assert!(
            text.starts_with('"'),
            "expected base64 string form: {text:.40}"
        );
        let back: RaftData = serde_json::from_str(&text).expect("deserialize");
        assert_eq!(back, data);
    }
    // Legacy derived form (JSON number array) still decodes.
    let legacy: RaftData = serde_json::from_str("[1,2,255,0]").expect("legacy array form");
    assert_eq!(legacy.0, vec![1, 2, 255, 0]);
    // Invalid base64 is an error, never a panic or truncation.
    assert!(serde_json::from_str::<RaftData>("\"!!!\"").is_err());
    assert!(serde_json::from_str::<RaftData>("\"abc\"").is_err());
    assert!(serde_json::from_str::<RaftData>("\"ab=c\"").is_err());
}

#[test]
fn estimated_entry_wire_len_tracks_serialized_size() {
    // The AppendEntries batch bound must never UNDER-estimate
    // by much (an over-large RPC risks the TTL livelock the
    // bound exists to prevent) and must scale with payload.
    let entry = |payload: EntryPayload<TypeConfig>| RaftEntry {
        log_id: make_log_id(1, 1, 7),
        payload,
    };
    for n in [0usize, 3, 100, 3_000, 300_000] {
        let e = entry(EntryPayload::Normal(RaftData(vec![7u8; n])));
        let est = estimated_entry_wire_len(&e);
        let real = serde_json::to_vec(&e).expect("serialize entry").len();
        assert!(
            est >= real.saturating_sub(64) && est <= real * 2 + 128,
            "payload {n}: estimate {est} not within tolerance of real {real}"
        );
    }
    // Blank (Noop) entries are tiny but never estimated at zero.
    let blank = entry(EntryPayload::Blank);
    assert!(estimated_entry_wire_len(&blank) >= 64);
}

#[test]
fn batch_stop_at_prefers_quiet_expiry_and_caps_at_hard_deadline() {
    // Collection must end at the quiet expiry after the last
    // arrival (burst complete: don't idle out the fixed
    // window), and must never run past the hard deadline
    // measured from the first arrival, however often arrivals
    // reset the quiet timer. This bounds added collection
    // latency at the configured window, exactly as before.
    let first = tokio::time::Instant::now();
    let hard = first + Duration::from_millis(2);
    let quiet = Duration::from_micros(500);
    // Burst went quiet quickly: stop well before the hard cap.
    assert_eq!(batch_stop_at(hard, first, quiet), first + quiet);
    assert!(batch_stop_at(hard, first, quiet) < hard);
    // Arrivals keep resetting the timer: the hard cap wins.
    let late = first + Duration::from_millis(10);
    assert_eq!(batch_stop_at(hard, late, quiet), hard);
    // Zero quiet (drain-only tuning): stop at the last arrival.
    assert_eq!(batch_stop_at(hard, first, Duration::ZERO), first);
}

#[test]
fn raft_write_batch_defaults_match_measured_retune() {
    // retune (see `raft_write_batch_window`): 0.5 ms
    // hard window / 0.1 ms quiet. Guarded on the env knobs
    // being unset — an operator-provided override legitimately
    // changes the values (and OnceLock caching means the first
    // reader wins, which is the env-gated design).
    if std::env::var_os("ESUYO_RAFT_WRITE_BATCH_MS").is_none() {
        assert_eq!(
            raft_write_batch_window(),
            Duration::from_secs_f64(0.0005),
            "default hard window must stay at the measured 0.5 ms"
        );
    }
    if std::env::var_os("ESUYO_RAFT_WRITE_BATCH_QUIET_MS").is_none() {
        assert_eq!(
            raft_write_batch_quiet(),
            Duration::from_secs_f64(0.0001),
            "default quiet period must stay at the measured 0.1 ms"
        );
    }
}

#[test]
fn raft_profile_stages_are_in_range_and_disabled_timer_is_noop() {
    // Every named stage constant must index a real accumulator
    // (an off-by-one here would panic or silently mislabel on
    // the profiled path), and recording with profiling off
    // (the default in tests) must be a harmless no-op.
    for name in RAFT_PROFILE_STAGE_NAMES {
        assert!(!name.is_empty());
    }
    assert_eq!(RAFT_PROFILE_STAGE_NAMES.len(), RAFT_PROFILE_STAGE_COUNT);
    assert_eq!(
        [
            RAFT_PROFILE_BRIDGE_COLLECT,
            RAFT_PROFILE_BRIDGE_ISSUE_FF,
            RAFT_PROFILE_BRIDGE_REPLY_WAIT,
            RAFT_PROFILE_LOG_APPEND_TOTAL,
            RAFT_PROFILE_LOG_APPEND_WAL,
            RAFT_PROFILE_LOG_APPEND_SYNCWAIT,
            RAFT_PROFILE_RPC_SERIALIZE,
            RAFT_PROFILE_RPC_ROUNDTRIP,
            RAFT_PROFILE_RPC_SERVER_HANDLE,
            RAFT_PROFILE_SM_APPLY,
            RAFT_PROFILE_ENGINE_SUBMIT,
            RAFT_PROFILE_ENGINE_AWAIT_REPLY,
            RAFT_PROFILE_ENGINE_WAIT_APPLIED,
            RAFT_PROFILE_LEADER_FETCH,
        ],
        (0..RAFT_PROFILE_STAGE_COUNT).collect::<Vec<_>>().as_slice()
    );
    assert_eq!(raft_profile_stages().len(), RAFT_PROFILE_STAGE_COUNT);
    // Out-of-range and ordinary records never panic.
    raft_profile_record(usize::MAX, Duration::from_micros(1));
    raft_profile_record(RAFT_PROFILE_BRIDGE_COLLECT, Duration::from_micros(1));
    RaftProfileTimer::new().record(RAFT_PROFILE_SM_APPLY);
    raft_profile_note_batch(3);
}

#[test]
fn combine_write_datas_splices_bytes_and_flattens_nested_batches() {
    // Build encoded writes the way `pipeline_submit` does
    // ([kind_byte][payload]) and check the spliced Batch
    // decodes to the flattened entry sequence, in order.
    let data_of = |kind: &RecordKind| {
        let body = encode_payload(kind).expect("encode");
        let mut d = vec![kind_byte_of(kind)];
        d.extend_from_slice(&body);
        RaftData(d)
    };
    let single = data_of(&RecordKind::Noop);
    let nested = data_of(&RecordKind::Batch {
        entries: vec![RecordKind::TermStart { term: 3 }, RecordKind::Noop],
    });
    let combined = combine_write_datas([&single, &nested, &single]).expect("splice must succeed");
    let (byte, payload) = combined.0.split_first().expect("kind byte");
    let decoded = decode_payload(*byte, payload).expect("combined decodes");
    match decoded {
        RecordKind::Batch { entries } => {
            assert_eq!(entries.len(), 4);
            assert!(matches!(entries[0], RecordKind::Noop));
            assert!(matches!(entries[1], RecordKind::TermStart { term: 3 }));
            assert!(matches!(entries[2], RecordKind::Noop));
            assert!(matches!(entries[3], RecordKind::Noop));
        }
        other => panic!("expected Batch, got {other:?}"),
    }
    // Malformed inputs fall back to singles (None), never a
    // corrupt batch: truncated frame, declared-count mismatch,
    // and a membership record (not allowed inside Batch).
    let truncated = RaftData(vec![7, 1, 0, 0, 0, 5, 10, 0]);
    assert!(combine_write_datas([&single, &truncated]).is_none());
    let mut bad_count = nested.clone();
    bad_count.0[1] = 99; // declared count lies about the frames
    assert!(combine_write_datas([&single, &bad_count]).is_none());
    let membership = data_of(&RecordKind::RaftMembership { bytes: vec![1, 2] });
    assert!(combine_write_datas([&single, &membership]).is_none());
    // A single write never combines.
    assert!(combine_write_datas([&single]).is_none());
}

/// The replication-fetch fast path (`raw_frame_to_entry`) must
/// produce exactly the entries the decode path
/// (`record_to_entry`) produces for the same stored frames, and
/// must refuse (fall back) on membership kinds, CRC damage, and
/// header/index seq disagreement.
#[test]
fn raw_frame_to_entry_matches_decode_path() {
    let append = RecordKind::Append {
        table: "t".to_string(),
        date: Date::parse("2026.12.11").expect("date"),
        start_row: 5,
        columns: vec![
            crate::ColumnData::Long(vec![1, 2, 3]),
            crate::ColumnData::SymbolStr(vec![
                Some("AAPL".to_string()),
                None,
                Some("MSFT".to_string()),
            ]),
        ],
    };
    let batch = RecordKind::Batch {
        entries: vec![RecordKind::Noop, RecordKind::TermStart { term: 7 }],
    };
    for (seq, kind) in [
        (1u64, RecordKind::Noop),
        (2u64, append.clone()),
        (3u64, batch),
        (4u64, RecordKind::TermStart { term: 7 }),
    ] {
        let rec = LogRecord::new_with_leader(seq, 7, 3, kind);
        let frame = crate::repl::log::encode_frame_bytes(&rec).expect("encode frame");
        let fast = raw_frame_to_entry(&frame, seq)
            .unwrap_or_else(|| panic!("fast path must accept kind at seq {seq}"));
        let slow = record_to_entry(&rec).expect("decode path");
        assert_eq!(fast, slow, "seq {seq}: fast entry must equal decode entry");
    }

    // Membership entries stay on the decode path (parsed Membership).
    let mrec =
        LogRecord::new_with_leader(9, 7, 3, RecordKind::RaftMembership { bytes: vec![1, 2] });
    let mframe = crate::repl::log::encode_frame_bytes(&mrec).expect("encode membership frame");
    assert!(
        raw_frame_to_entry(&mframe, 9).is_none(),
        "membership must fall back to the decode path"
    );

    // CRC damage and seq disagreement refuse the fast path.
    let rec = LogRecord::new_with_leader(2, 7, 3, append);
    let mut damaged = crate::repl::log::encode_frame_bytes(&rec).expect("encode frame");
    let last = damaged.len() - 1;
    damaged[last] ^= 0xFF;
    assert!(raw_frame_to_entry(&damaged, 2).is_none());
    let good = crate::repl::log::encode_frame_bytes(&rec).expect("encode frame");
    assert!(raw_frame_to_entry(&good, 3).is_none());
    assert!(raw_frame_to_entry(&good[..10], 2).is_none());
}

/// 405-1 regression for S405-1 (the 405-0(i) probe on main
/// fabricated leader 0 here: `term_leaders` had no entry for
/// term 7 — see the harness probe log). Frame v3 now carries
/// the leader in every frame, so reconstruction must return the
/// stored leader (3), never 0, with no meta side map at all.
/// Negative control: on the pre-fix tree this same shape
/// produced `LogId(7, 0, 0)` (probe409 log: fabricated
/// leader_node=0, N=1, PASS on main).
#[test]
fn frame_v3_leader_preserved_in_reconstructed_log_id() {
    let rec = LogRecord::new_with_leader(1, 7, 3, RecordKind::Noop);
    let frame = crate::repl::log::encode_frame_bytes(&rec).expect("encode frame");
    // v3 flag + v2 flag set on the kind byte at frame offset 32.
    assert_ne!(frame[32] & 0x40, 0, "v3 flag must be set");
    assert_ne!(frame[32] & 0x80, 0, "v2 flag remains set");
    let entry = raw_frame_to_entry(&frame, 1).expect("fast path");
    let decoded = crate::repl::log::decode_frame_bytes(&frame)
        .expect("decode")
        .expect("record");
    let via_decode = record_to_entry(&decoded).expect("decode path");
    println!(
        "405-1 frame-v3 leader check N=3 (raw, decode, entry_to_record) leader={} log_id={:?}",
        entry.log_id.leader_id.node_id, entry.log_id
    );
    assert_eq!(
        entry.log_id.leader_id.node_id, 3,
        "leader must come from the frame"
    );
    assert_eq!(decoded.leader, 3);
    assert_eq!(via_decode.log_id.leader_id.node_id, 3);
    assert_eq!(entry, via_decode);
    // Follower-side stamp: an entry carrying LogId(7,3) stores
    // leader 3 in its WAL record (and a different leader would
    // be a different record at the same seq — see log.rs tests).
    let stored = entry_to_record(&entry).expect("entry to record");
    assert_eq!((stored.term, stored.leader, stored.seq), (7, 3, 1));
}

/// Issue #405 leader note 3: openraft does not enable
/// `single-term-leader`, so `LeaderId` is `(term, node_id)` and
/// ONE term can have more than one leader (split vote / leader
/// completeness edge). The deleted `term_leaders: BTreeMap<term,
/// node>` could not represent that at all; frame v3 carries the
/// leader per frame. Two leaders (3 and 4) in term 7 must both
/// survive the WAL (append_at + reopen) with exact distinct
/// LogIds. N=2 records.
#[test]
fn two_leaders_one_term_survive_in_frames_405() {
    use crate::repl::log::{Wal, WalConfig, WalSync};
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = || WalConfig {
        segment_bytes: 1 << 20,
        sync: WalSync::Batch,
    };
    let r1 = LogRecord::new_with_leader(1, 7, 3, RecordKind::Noop);
    let r2 = LogRecord::new_with_leader(2, 7, 4, RecordKind::Noop);
    {
        let wal = Wal::open(dir.path(), cfg()).expect("open wal");
        assert!(wal.append_at(&r1).expect("append r1"));
        assert!(wal.append_at(&r2).expect("append r2"));
        assert_eq!(wal.term_leader_at(1), Some((7, 3)));
        assert_eq!(wal.term_leader_at(2), Some((7, 4)));
        wal.close().expect("close");
    }
    let wal = Wal::open(dir.path(), cfg()).expect("reopen wal");
    assert_eq!(wal.term_leader_at(1), Some((7, 3)), "leader 3 after reopen");
    assert_eq!(wal.term_leader_at(2), Some((7, 4)), "leader 4 after reopen");
    for (seq, leader) in [(1u64, 3u64), (2, 4)] {
        let rec = wal.read_at(seq).expect("read").expect("record");
        assert_eq!((rec.term, rec.leader), (7, leader));
        let frame = crate::repl::log::encode_frame_bytes(&rec).expect("encode");
        let entry = raw_frame_to_entry(&frame, seq).expect("fast path");
        assert_eq!(
            entry.log_id,
            make_log_id(7, leader, seq - 1),
            "exact LogId for leader {leader} in term 7"
        );
        assert_eq!(entry_to_record(&entry).expect("entry").leader, leader);
    }
    wal.close().expect("close reopened");
    println!("405-1 two-leaders-one-term cases N=2 (leaders 3,4 in term 7)");
}

/// Build a v3 WAL frame with an arbitrary kind byte (used to model
/// old-version payloads in a v3 header, and forged/forward kind
/// bytes) without going through `encode_frame`. The kind byte is
/// stored with the v2+v3 flag bits set, as `encode_frame` does.
fn raw_frame(kind_byte: u8, payload: &[u8], term: u64, leader: u64, seq: u64) -> Vec<u8> {
    let mut body = Vec::with_capacity(25 + payload.len());
    body.extend_from_slice(&term.to_le_bytes());
    body.extend_from_slice(&leader.to_le_bytes());
    body.extend_from_slice(&seq.to_le_bytes());
    body.push(kind_byte | 0xC0);
    body.extend_from_slice(payload);
    let crc = crate::repl::log::crc32c(&body);
    let mut frame = Vec::with_capacity(8 + body.len());
    // The length field counts the CRC word too (crc + term +
    // leader + seq + kind + payload), like `log::encode_frame`.
    frame.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&body);
    frame
}

/// Every record kind the current encoders can write must take the
/// fast path and land on exactly the record the decode path would
/// have produced. The comparison is semantic (the state machine
/// applies `entry_to_record`) because an old-version CREATE_TABLE
/// payload is re-encoded to v2 by `record_to_entry`; that case is
/// covered separately below. Membership is the documented
/// exception and must fall back.
#[test]
fn raw_frame_to_entry_all_record_kinds_are_semantically_equal() {
    use super::super::record::{
        AlterOp, DeletePartitionCommit, TxPartitionChunk, TxPartitionCommit, TxPlacement,
        TxPurpose, KIND_ALTER_TABLE, KIND_APPEND, KIND_CLOSE_PARTITION, KIND_CREATE_TABLE,
        KIND_DELETE_COMMIT, KIND_DROP_TABLE, KIND_RENAME_TABLE, KIND_REPAIR_PARTITIONS,
        KIND_SEAL_PARTITION, KIND_SEQ_ALLOC, KIND_SEQ_SETVAL, KIND_TERM_START, KIND_TX_ABORT,
        KIND_TX_BEGIN, KIND_TX_CHUNK, KIND_TX_COMMIT,
    };
    use crate::partition::LayoutDesc;
    use crate::types::{ColumnDef, ColumnType};

    let date = Date::parse("2026.12.11").expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
    ];
    let columns = vec![
        crate::ColumnData::Long(vec![1, 2]),
        crate::ColumnData::SymbolStr(vec![Some("AAPL".into()), None]),
    ];
    let kinds: Vec<(u8, RecordKind)> = vec![
        (KIND_NOOP, RecordKind::Noop),
        (KIND_TERM_START, RecordKind::TermStart { term: 7 }),
        (
            KIND_CREATE_TABLE,
            RecordKind::CreateTable {
                name: "t".into(),
                schema: schema.clone(),
                cluster_by: Some("sym".into()),
                primary_key: Vec::new(),
            },
        ),
        (KIND_DROP_TABLE, RecordKind::DropTable { name: "t".into() }),
        (
            KIND_APPEND,
            RecordKind::Append {
                table: "t".into(),
                date,
                start_row: 0,
                columns: columns.clone(),
            },
        ),
        (
            KIND_CLOSE_PARTITION,
            RecordKind::ClosePartition {
                table: "t".into(),
                date,
            },
        ),
        (
            KIND_SEAL_PARTITION,
            RecordKind::SealPartition {
                table: "t".into(),
                date,
                target_rows: Some(3),
                expected_epoch: Some(1),
            },
        ),
        (
            KIND_BATCH,
            RecordKind::Batch {
                entries: vec![RecordKind::Noop, RecordKind::TermStart { term: 7 }],
            },
        ),
        (
            KIND_TX_BEGIN,
            RecordKind::TxBegin {
                txid: 5,
                table: "t".into(),
                schema_version: 1,
                purpose: TxPurpose::Copy,
            },
        ),
        (
            KIND_TX_CHUNK,
            RecordKind::TxChunk {
                txid: 5,
                chunk_seq: 1,
                partitions: vec![TxPartitionChunk {
                    date,
                    placement: TxPlacement::InPlace,
                    start_row: 0,
                    columns: columns.clone(),
                }],
            },
        ),
        (
            KIND_TX_COMMIT,
            RecordKind::TxCommit {
                txid: 5,
                table: "t".into(),
                schema_version: 1,
                partitions: vec![TxPartitionCommit {
                    date,
                    placement: TxPlacement::InPlace,
                    start_row: 0,
                    row_count: 2,
                }],
            },
        ),
        (KIND_TX_ABORT, RecordKind::TxAbort { txid: 5 }),
        (
            KIND_ALTER_TABLE,
            RecordKind::AlterTable {
                txid: 6,
                table: "t".into(),
                expected_version: 1,
                final_schema: schema,
                final_cluster_by: None,
                ops: vec![AlterOp::SetGrouped { id: 1 }],
            },
        ),
        (
            KIND_RENAME_TABLE,
            RecordKind::RenameTable {
                txid: 7,
                table_id: 9,
                old_name: "t".into(),
                new_name: "u".into(),
            },
        ),
        (
            KIND_REPAIR_PARTITIONS,
            RecordKind::RepairPartitions {
                txid: 8,
                table: "t".into(),
                schema_version: 1,
            },
        ),
        (
            KIND_DELETE_COMMIT,
            RecordKind::DeleteCommit {
                txid: 9,
                table: "t".into(),
                schema_version: 1,
                now_ns: 1_700_000_000_000_000_000,
                partitions: vec![DeletePartitionCommit {
                    date,
                    layout: LayoutDesc {
                        epoch: 1,
                        body_rows: 2,
                        parted_crc: 3,
                        body_crc: 4,
                        codec_crc: 0,
                    },
                    snapshot_end: 2,
                    deleted_count: 1,
                    bitmap: vec![1],
                }],
            },
        ),
        (
            KIND_SEQ_ALLOC,
            RecordKind::SeqAlloc {
                seq_id: 2,
                high_water: 10,
            },
        ),
        (
            KIND_SEQ_SETVAL,
            RecordKind::SeqSetVal {
                seq_id: 2,
                value: 9,
                is_called: true,
            },
        ),
    ];
    for (i, (_byte, kind)) in kinds.into_iter().enumerate() {
        let seq = i as u64 + 1;
        let rec = LogRecord::new_with_leader(seq, 7, 3, kind);
        let frame = crate::repl::log::encode_frame_bytes(&rec).expect("encode frame");
        let fast = raw_frame_to_entry(&frame, seq)
            .unwrap_or_else(|| panic!("fast path refused kind byte at seq {seq}"));
        let decoded = crate::repl::log::decode_frame_bytes(&frame)
            .expect("decode frame")
            .expect("record");
        let replayed = entry_to_record(&fast).expect("fast entry decodes");
        assert_eq!(
            format!("{:?}", replayed.kind),
            format!("{:?}", decoded.kind),
            "seq {seq}: fast path must replay to the decoded record"
        );
        assert_eq!(
            (replayed.seq, replayed.term, replayed.leader),
            (decoded.seq, decoded.term, decoded.leader)
        );
        // Current encoders write v3 frames, so the fast path is
        // byte-identical to the decode+re-encode path.
        assert_eq!(
            fast,
            record_to_entry(&decoded).expect("decode path"),
            "seq {seq}: fast path must equal the decode path byte-for-byte"
        );
    }
}

/// Version-bit and old-version frames (updated for frame v3,
/// #405): clearing the v2 flag (bit 7, CRC recomputed) must not
/// change the entry, but clearing the v3 flag (bit 6) makes the
/// frame pre-v3 and both paths must refuse it — old formats are
/// refused loudly, never guessed. A pre-v2 CREATE_TABLE *payload*
/// inside a v3 header decodes to the same record but is
/// re-encoded to current form by the slow path; both must replay
/// to the same record. Unknown kind bytes refuse the fast path.
#[test]
fn raw_frame_to_entry_version_bits_and_old_version_payload() {
    // (a) A current v3 frame carries both flag bits.
    let rec = LogRecord::new_with_leader(
        1,
        7,
        3,
        RecordKind::Append {
            table: "t".into(),
            date: Date::parse("2026.12.11").expect("date"),
            start_row: 0,
            columns: vec![crate::ColumnData::Long(vec![1])],
        },
    );
    let v3 = crate::repl::log::encode_frame_bytes(&rec).expect("encode");
    assert_ne!(v3[32] & 0x80, 0, "current frames carry the v2 flag");
    assert_ne!(v3[32] & 0x40, 0, "current frames carry the v3 flag");
    let fast_v3 = raw_frame_to_entry(&v3, 1).expect("v3 fast path");

    // (b) Clearing only the v2 flag keeps the v3 header valid.
    let mut no_v2 = v3.clone();
    no_v2[32] &= 0x7F;
    let body_crc = crate::repl::log::crc32c(&no_v2[8..]);
    no_v2[4..8].copy_from_slice(&body_crc.to_le_bytes());
    let fast_no_v2 = raw_frame_to_entry(&no_v2, 1).expect("v3 fast path without v2 bit");
    assert_eq!(fast_no_v2, fast_v3, "v2 bit must not change the entry");
    assert_eq!(
        format!("{:?}", entry_to_record(&fast_no_v2).expect("replay").kind),
        format!("{:?}", entry_to_record(&fast_v3).expect("replay v3").kind),
    );

    // (b2) Clearing the v3 flag: pre-v3 frame, refused everywhere.
    let mut pre_v3 = v3.clone();
    pre_v3[32] &= !0x40;
    let body_crc = crate::repl::log::crc32c(&pre_v3[8..]);
    pre_v3[4..8].copy_from_slice(&body_crc.to_le_bytes());
    assert!(
        raw_frame_to_entry(&pre_v3, 1).is_none(),
        "pre-v3 frame must refuse the fast path"
    );
    assert!(
        crate::repl::log::decode_frame_bytes(&pre_v3).is_err(),
        "pre-v3 frame must refuse decode (old format refused)"
    );
    println!("405-1 version-bit cases N=4 (v3, no-v2, pre-v3 fast, pre-v3 decode)");

    // (c) A genuine pre-v2 CREATE_TABLE payload (no marker, no
    // typmods/ids/defaults, trailing cluster flag). Decode path
    // normalises ids and re-encodes v2; the fast path ships the
    // original bytes. Both must replay to the same record.
    let mut p = Vec::new();
    p.extend_from_slice(&6u32.to_le_bytes());
    p.extend_from_slice(b"trades");
    p.extend_from_slice(&2u32.to_le_bytes());
    p.extend_from_slice(&2u32.to_le_bytes());
    p.extend_from_slice(b"ts");
    p.push(4); // timestamp
    p.extend_from_slice(&3u32.to_le_bytes());
    p.extend_from_slice(b"sym");
    p.push(3); // symbol
    p.push(0); // no cluster column
    let old = raw_frame(super::super::record::KIND_CREATE_TABLE, &p, 7, 3, 2);
    let fast_old = raw_frame_to_entry(&old, 2).expect("old fast path");
    let decoded_old = crate::repl::log::decode_frame_bytes(&old)
        .expect("decode old")
        .expect("record");
    let replayed = entry_to_record(&fast_old).expect("replay old");
    assert_eq!(
        format!("{:?}", replayed.kind),
        format!("{:?}", decoded_old.kind),
        "old-version frame must replay to the decode path's record"
    );

    // (d) Unknown kind bytes refuse the fast path (regression:
    // they used to be shipped verbatim while the decode path
    // rejected them on the leader).
    let unknown = raw_frame(63, &[], 7, 3, 3);
    assert!(raw_frame_to_entry(&unknown, 3).is_none());
    let reserved = raw_frame(0, &[], 7, 3, 3);
    assert!(raw_frame_to_entry(&reserved, 3).is_none());
}

/// A batch with a failing entry in the middle must apply the
/// prefix in order (advancing `applied_seq`/`last_write_seq`),
/// stop at that entry, and report the failure to Openraft
/// (`apply` returns Err) rather than claiming the suffix applied.
#[tokio::test]
async fn apply_batch_partial_failure_notes_prefix_and_errors() {
    use super::super::record::KIND_APPEND;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let meta = RaftMetaFile::open(&state).expect("meta open");
    let wal = state.wal().expect("wal attached");
    append_blanks(&wal, &meta, 0, 4);

    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::new(FaultControl::new()),
    );
    // A valid Blank, another Blank, then an Append to a table
    // that does not exist (apply fails), then a Blank that must
    // never be applied.
    let bad = RecordKind::Append {
        table: "missing".into(),
        date: Date::parse("2026.12.11").expect("date"),
        start_row: 0,
        columns: vec![crate::ColumnData::Long(vec![1])],
    };
    let bad_data = {
        let body = encode_payload(&bad).expect("encode bad append");
        let mut d = vec![KIND_APPEND];
        d.extend_from_slice(&body);
        RaftData(d)
    };
    let entries: Vec<RaftEntry> = vec![
        blank_entry(1, 1, 0),
        blank_entry(1, 1, 1),
        RaftEntry {
            log_id: make_log_id(1, 1, 2),
            payload: EntryPayload::Normal(bad_data),
        },
        blank_entry(1, 1, 3),
    ];
    assert!(
        sm.apply(entries).await.is_err(),
        "apply must surface the mid-batch failure"
    );
    assert_eq!(state.applied_seq(), 2, "only the two prefix blanks applied");
    assert_eq!(
        state.last_write_seq(),
        2,
        "the applied prefix must be noted before the failure"
    );
}

// ---- snap1: snapshot package v2 framing (fail-closed) ----

fn snap1_test_manifest(
    entries: Vec<crate::repl::snapshot::SnapshotEntry>,
) -> crate::repl::snapshot::SnapshotManifest {
    crate::repl::snapshot::SnapshotManifest {
        seq: 1,
        term: 1,
        base_leader: None,
        entries,
        visible: Vec::new(),
        open_tx: Vec::new(),
        tables: Vec::new(),
        base_record_crc: None,
        cluster_tag: None,
        missing_columns: Vec::new(),
    }
}

fn snap1_write_pkg(dir: &Path) -> PathBuf {
    let staged = dir.join("staged");
    std::fs::create_dir_all(&staged).expect("staged dir");
    // Boundary cases: an empty file and a multi-buffer file.
    let big: Vec<u8> = (0..700_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(staged.join("empty.bin"), b"").expect("write empty");
    std::fs::write(staged.join("big.bin"), &big).expect("write big");
    let manifest = snap1_test_manifest(vec![
        crate::repl::snapshot::SnapshotEntry {
            path: "empty.bin".into(),
            len: 0,
            crc: crate::partition::crc32c_fast(b""),
        },
        crate::repl::snapshot::SnapshotEntry {
            path: "big.bin".into(),
            len: big.len() as u64,
            crc: crate::partition::crc32c_fast(&big),
        },
    ]);
    let pkg = dir.join("pkg.esyosnp2");
    let (total, _digest) = package_snapshot_file(&staged, &manifest, &pkg).expect("package");
    assert_eq!(total, std::fs::metadata(&pkg).expect("pkg meta").len());
    pkg
}

#[test]
fn snap1_package_roundtrip_validates() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pkg = snap1_write_pkg(dir.path());
    validate_package_file(&pkg).expect("fresh package must validate");
}

#[test]
fn snap1_package_truncated_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pkg = snap1_write_pkg(dir.path());
    let len = std::fs::metadata(&pkg).expect("meta").len();
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(&pkg)
        .expect("open");
    f.set_len(len - 1).expect("truncate");
    assert!(
        validate_package_file(&pkg).is_err(),
        "truncated package must be refused"
    );
}

#[test]
fn snap1_package_corrupt_byte_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pkg = snap1_write_pkg(dir.path());
    let mut bytes = std::fs::read(&pkg).expect("read pkg");
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    std::fs::write(&pkg, &bytes).expect("rewrite pkg");
    assert!(
        validate_package_file(&pkg).is_err(),
        "corrupted file body must fail its CRC check"
    );
}

#[test]
fn snap1_package_bad_version_and_magic_are_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pkg = snap1_write_pkg(dir.path());
    let orig = std::fs::read(&pkg).expect("read pkg");
    // Version mismatch (bytes 8..12).
    let mut bad = orig.clone();
    bad[8] = 99;
    std::fs::write(&pkg, &bad).expect("rewrite");
    assert!(validate_package_file(&pkg).is_err(), "bad version refused");
    // Bad magic (bytes 0..8) — e.g. a v1 package file.
    let mut bad = orig;
    bad[0] = b'X';
    std::fs::write(&pkg, &bad).expect("rewrite");
    assert!(validate_package_file(&pkg).is_err(), "bad magic refused");
}

#[test]
fn snap1_chunk_crc_detects_flipped_data_byte() {
    // Mirror of the wire chunk CRC (offset||total||flags||data):
    // the sender's fault hook flips a byte after computing it and
    // the receiver must see a mismatch.
    let offset: u64 = 0;
    let total: u64 = 10;
    let flags: u8 = 3;
    let mut data = b"0123456789".to_vec();
    let mut h = crate::partition::Crc32cStream::new();
    h.update(&offset.to_le_bytes());
    h.update(&total.to_le_bytes());
    h.update(&[flags]);
    h.update(&data);
    let good = h.finish();
    data[9] ^= 0xFF;
    let mut h2 = crate::partition::Crc32cStream::new();
    h2.update(&offset.to_le_bytes());
    h2.update(&total.to_le_bytes());
    h2.update(&[flags]);
    h2.update(&data);
    assert_ne!(h2.finish(), good, "flipped chunk byte must change CRC");
}

/// #526 (lib level): `wait_applied_after_commit_cancellable` — the
/// shared post-commit apply wait behind the maintenance wait —
/// returns Ok at once for an already-applied index, and ends
/// promptly with a clear core-stopped error (not the 65 s deadline)
/// once the Raft core has stopped. N=1 stopped-core wait + N=1
/// already-applied wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wait_applied_after_commit_ends_on_core_stopped_526() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let rcfg = RaftConfig {
        raft_id: 1,
        peers: vec![(1, "127.0.0.1:1".to_string())],
        dial_overrides: BTreeMap::new(),
        election_timeout_min_ms: 300,
        election_timeout_max_ms: 600,
        heartbeat_ms: 60,
        read_mode: RaftReadMode::default(),
        write_timeout_ms: 10_000,
        secret: None,
        faults: Arc::new(FaultControl::new()),
    };
    let runtime = start_raft_node(Arc::clone(&engine), Arc::clone(&state), rcfg)
        .await
        .expect("raft node starts");
    // Already-applied index: Ok at once (poll until the single node
    // has applied its first entry so applied_seq >= 1).
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while state.applied_seq() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "#526: single node never applied its first entry"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let applied = state.applied_seq();
    runtime
        .wait_applied_after_commit_cancellable(&state, applied - 1, &|| Ok(()))
        .expect("#526: already-applied index must wait Ok");
    runtime.shutdown().await;
    assert!(
        runtime.core_stopped(),
        "#526: core must report stopped after shutdown (N=1)"
    );
    // Unreachable index on the stopped core: must end promptly with
    // a core-stopped error, in a thread bounded by recv_timeout.
    let (tx, rx) = std::sync::mpsc::channel();
    let rt2 = Arc::clone(&runtime);
    let state2 = Arc::clone(&state);
    let t0 = std::time::Instant::now();
    std::thread::spawn(move || {
        let r = rt2
            .wait_applied_after_commit_cancellable(&state2, u64::MAX / 2, &|| Ok(()))
            .map_err(|e| format!("{e:?}"));
        let _ = tx.send((t0.elapsed(), r));
    });
    let (elapsed, res) = rx
        .recv_timeout(Duration::from_secs(10))
        .unwrap_or_else(|_| {
            panic!(
                "#526: post-commit apply wait did not end within 10 s on a \
             stopped core (pre-fix shape burns the full 65 s deadline)"
            )
        });
    eprintln!("526-lib: N=1 stopped-core wait returned in {elapsed:?} res={res:?}");
    assert!(
        elapsed < Duration::from_secs(10),
        "#526: stopped-core wait took {elapsed:?}"
    );
    let err = res.expect_err("#526: unreachable index on stopped core must error");
    assert!(
        err.contains("core stopped"),
        "#526: error must name the stopped core, got: {err}"
    );
    // Already-applied target still succeeds (applied check wins).
    runtime
        .wait_applied_after_commit_cancellable(&state, applied - 1, &|| Ok(()))
        .expect("#526: already-applied index stays Ok on a stopped core");
}

/// #539: the user-facing `SELECT esuyo_wait_for_seq(seq, timeout_ms)`
/// must end promptly with a clear error when the Raft core stops
/// (mid-wait or already stopped), instead of parking the session
/// thread for the caller's full timeout. N=2 stopped-core waits
/// (one parked mid-wait at shutdown, one started after), plus the
/// running-core controls: reached -> true, short timeout -> false.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wait_for_seq_sql_ends_on_core_stopped_539() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let rcfg = RaftConfig {
        raft_id: 1,
        peers: vec![(1, "127.0.0.1:1".to_string())],
        dial_overrides: BTreeMap::new(),
        election_timeout_min_ms: 300,
        election_timeout_max_ms: 600,
        heartbeat_ms: 60,
        read_mode: RaftReadMode::default(),
        write_timeout_ms: 10_000,
        secret: None,
        faults: Arc::new(FaultControl::new()),
    };
    let runtime = start_raft_node(Arc::clone(&engine), Arc::clone(&state), rcfg)
        .await
        .expect("raft node starts");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while state.applied_seq() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "#539: single node never applied its first entry"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let applied = state.applied_seq();
    // Running-core controls (N=2): reached -> Bool(true); a short
    // timeout on an unreachable seq -> Bool(false), not an error.
    let reached = engine
        .execute(&format!("SELECT esuyo_wait_for_seq({applied}, 1000)"))
        .expect("#539: reached wait on running core");
    assert!(
        format!("{reached:?}").contains("Some(true)"),
        "#539: reached wait must be Bool(true), got {reached:?}"
    );
    let timed_out = engine
        .execute("SELECT esuyo_wait_for_seq(999999999, 10)")
        .expect("#539: short timeout on running core");
    assert!(
        format!("{timed_out:?}").contains("Some(false)"),
        "#539: genuine timeout must stay Bool(false), got {timed_out:?}"
    );
    // Parked mid-wait (60 s caller timeout), then stop the core:
    // the wait must end promptly with a core-stopped error.
    let (tx, rx) = std::sync::mpsc::channel();
    let engine2 = Arc::clone(&engine);
    let t0 = std::time::Instant::now();
    std::thread::spawn(move || {
        let out = match engine2.execute("SELECT esuyo_wait_for_seq(999999999, 60000)") {
            Ok(qr) => format!("Ok({qr:?})"),
            Err(e) => format!("Err({e:?})"),
        };
        let _ = tx.send((t0.elapsed(), out));
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    runtime.shutdown().await;
    assert!(
        runtime.core_stopped(),
        "#539: core must report stopped after shutdown (N=1)"
    );
    let (elapsed, out) = rx
        .recv_timeout(Duration::from_secs(10))
        .unwrap_or_else(|_| {
            panic!(
                "#539: esuyo_wait_for_seq did not end within 10 s on a stopped core \
             (pre-fix shape burns the caller's 60 s timeout)"
            )
        });
    eprintln!("539-sql: mid-wait stopped-core wait returned in {elapsed:?} out={out}");
    assert!(
        elapsed < Duration::from_secs(10),
        "#539: stopped-core wait took {elapsed:?}"
    );
    assert!(
        out.contains("core stopped"),
        "#539: error must name the stopped core, got: {out}"
    );
    // A wait started after the stop ends the same way (N=2), and an
    // already-applied seq still succeeds at once (applied wins).
    let (tx, rx) = std::sync::mpsc::channel();
    let engine3 = Arc::clone(&engine);
    let t0 = std::time::Instant::now();
    std::thread::spawn(move || {
        let out = match engine3.execute("SELECT esuyo_wait_for_seq(999999999, 60000)") {
            Ok(qr) => format!("Ok({qr:?})"),
            Err(e) => format!("Err({e:?})"),
        };
        let _ = tx.send((t0.elapsed(), out));
    });
    let (elapsed, out) = rx
        .recv_timeout(Duration::from_secs(10))
        .unwrap_or_else(|_| {
            panic!("#539: esuyo_wait_for_seq started on a stopped core did not end within 10 s")
        });
    eprintln!("539-sql: post-stop wait returned in {elapsed:?} out={out}");
    assert!(
        out.contains("core stopped"),
        "#539: post-stop error must name the stopped core, got: {out}"
    );
    let reached = engine
        .execute(&format!("SELECT esuyo_wait_for_seq({applied}, 1000)"))
        .expect("#539: already-applied wait on stopped core");
    assert!(
        format!("{reached:?}").contains("Some(true)"),
        "#539: already-applied seq must stay Bool(true), got {reached:?}"
    );
}

/// #539 (same pattern): the pipeline waits that park on Raft-driven
/// progress with only the statement cancel check — the barrier
/// drain over stuck in-flight entries and a reserve whose counters
/// are already seeded — must end promptly with a core-stopped
/// error once the core stops, not wait forever / succeed into a
/// dead pipeline. N=2 waits (barrier drain, seeded reserve).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipeline_waits_end_on_core_stopped_539() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let (engine, state) = make_engine_and_state(&root, 1);
    engine.init_replication().expect("init replication");
    let rcfg = RaftConfig {
        raft_id: 1,
        peers: vec![(1, "127.0.0.1:1".to_string())],
        dial_overrides: BTreeMap::new(),
        election_timeout_min_ms: 300,
        election_timeout_max_ms: 600,
        heartbeat_ms: 60,
        read_mode: RaftReadMode::default(),
        write_timeout_ms: 10_000,
        secret: None,
        faults: Arc::new(FaultControl::new()),
    };
    let runtime = start_raft_node(Arc::clone(&engine), Arc::clone(&state), rcfg)
        .await
        .expect("raft node starts");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while state.applied_seq() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "#539: single node never applied its first entry"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let date = Date::parse("2026.12.11").expect("date");
    // Seed one counter and leave one entry in flight forever (no
    // pipeline_complete): the barrier drain below can never drain
    // it by progress alone.
    let starts = runtime
        .pipeline_reserve_cancellable(
            &state,
            &[("t539".to_string(), date, 1)],
            &|_, _| Ok(0),
            &|| Ok(()),
        )
        .expect("#539: seeded reserve on running core");
    assert_eq!(starts, vec![0], "#539: seeded start row (N=1 reserve)");
    runtime.shutdown().await;
    assert!(
        runtime.core_stopped(),
        "#539: core must report stopped after shutdown (N=1)"
    );
    let mut failures: Vec<String> = Vec::new();
    // Barrier drain over the stuck in-flight entry (N=1): bounded
    // thread, must end with a core-stopped error within 10 s.
    let (tx, rx) = std::sync::mpsc::channel();
    let rt2 = Arc::clone(&runtime);
    let state2 = Arc::clone(&state);
    let t0 = std::time::Instant::now();
    std::thread::spawn(move || {
        let out = match rt2.pipeline_barrier_begin_cancellable(&state2, &|| Ok(())) {
            Ok(_) => "Ok(barrier)".to_string(),
            Err(e) => format!("Err({e:?})"),
        };
        let _ = tx.send((t0.elapsed(), out));
    });
    match rx.recv_timeout(Duration::from_secs(10)) {
        Ok((elapsed, out)) => {
            eprintln!("539-pipe: barrier drain returned in {elapsed:?} out={out}");
            if !out.contains("core stopped") {
                failures.push(format!("barrier drain must name stopped core, got: {out}"));
            }
        }
        Err(_) => {
            failures.push("barrier drain did not end within 10 s on a stopped core".to_string())
        }
    }
    // Reserve with the counter already seeded (N=1): pre-fix this
    // succeeds straight into the dead pipeline.
    match runtime.pipeline_reserve_cancellable(
        &state,
        &[("t539".to_string(), date, 1)],
        &|_, _| Ok(0),
        &|| Ok(()),
    ) {
        Ok(starts) => failures.push(format!(
            "seeded reserve on stopped core must error, got Ok({starts:?})"
        )),
        Err(e) => {
            let out = format!("{e:?}");
            eprintln!("539-pipe: seeded reserve out={out}");
            if !out.contains("core stopped") {
                failures.push(format!(
                    "seeded reserve error must name stopped core, got: {out}"
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "#539 pipeline waits on stopped core: {}",
        failures.join("; ")
    );
}
