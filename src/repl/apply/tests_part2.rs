#[test]
fn sync_and_mark_synced_refuses_corrupt_tier_bytes_399() {
    // Retention-sync certification (sync_and_mark_synced_to)
    // fsyncs tier roots and advances synced_seq the same way;
    // it must refuse over corrupted tier bytes too.
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&tier).expect("tier");
    let (engine, state) = tier399_setup_tiered(&root, &tier);
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11T10:05:00', 9.5)")
        .expect("append past tier checkpoint");
    let synced_before = state.persisted_synced_seq();
    let applied = state.applied_seq_now();
    assert!(applied > synced_before, "append must be uncertified");
    let part = tier.join("2026.12.11").join("trades");
    let victim = tier399_find_col_file(&part);
    tier399_flip_first_byte(&victim);
    assert!(
        !state.sync_and_mark_synced_to(applied),
        "retention sync must refuse to certify corrupted tier bytes (#399)"
    );
    assert_eq!(
        state.persisted_synced_seq(),
        synced_before,
        "refused retention sync must not advance synced_seq"
    );
    eprintln!("tier399: N=1 retention-sync corrupt byte refused");
}

/// #449: a byte flipped through a shared mmap is invisible to
/// inode stamps on tmpfs (stamps unchanged, bytes changed) —
/// the falsification of the #443 stamp-trust basis. The
/// whole-tree sync gate must nonetheless refuse (it CRC-checks
/// every recorded prefix; no stamp shortcut), on any
/// filesystem. The independent CRC recovery oracle is asserted
/// to detect the flip first, so a pass cannot be vacuous.
/// `checkpoint_applied` must never (re)certify the flipped tier
/// partition: its sidecar+manifest stay byte-identical whether
/// the flip dirtied it (stamp changed, ext4: certify refuses) or
/// not (stamp unchanged, tmpfs: partition not in the dirty set,
/// so this checkpoint does not recertify it and the floor
/// advance publishes no new per-partition record for it — the
/// #449 floor rule).
#[test]
#[cfg(unix)]
fn sync_and_mark_refuses_mmap_flipped_tier_bytes_449() {
    use std::os::unix::fs::MetadataExt as _;
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&tier).expect("tier");
    let (engine, state) = tier399_setup_tiered(&root, &tier);
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:00', 3.5)")
        .expect("hot live insert");
    let part = tier.join("2026.12.11").join("trades");
    let victim = tier399_find_col_file(&part);
    let stamp = |p: &std::path::Path| {
        let m = std::fs::metadata(p).expect("victim metadata");
        (
            m.dev(),
            m.ino(),
            m.len(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )
    };
    let orig = std::fs::read(&victim).expect("victim before");
    let before = stamp(&victim);
    {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&victim)
            .expect("victim open for mmap");
        unsafe {
            let mut m = memmap2::MmapMut::map_mut(&f).expect("victim mmap");
            m[0] ^= 0xFF;
            m.flush().expect("victim mmap flush");
        }
    }
    let after = stamp(&victim);
    let stamp_equal = before == after;
    let now = std::fs::read(&victim).expect("victim after");
    assert_ne!(now[0], orig[0], "mmap flip must change the byte on disk");
    // CRC oracle capability (negative control): recovery's
    // sidecar check must detect the flipped recorded prefix.
    let storage = victim.parent().expect("victim storage");
    let schema = crate::types::parse_schema_file_text(
        &std::fs::read_to_string(storage.join(".schema")).expect("schema text"),
    )
    .expect("schema parse")
    .columns;
    let report = crate::partition::verify_partition_checksums_report(storage, &schema)
        .expect("crc oracle report");
    assert!(
        report.corruption().is_some(),
        "CRC oracle must detect the mmap-flipped recorded prefix"
    );
    let synced_before = state.persisted_synced_seq();
    let applied = state.applied_seq_now();
    assert!(applied > synced_before, "live insert must be uncertified");
    assert!(
        !state.sync_and_mark_synced_to(applied),
        "whole-tree sync must refuse mmap-flipped tier bytes by CRC (#449)"
    );
    assert_eq!(
        state.persisted_synced_seq(),
        synced_before,
        "refused sync must not advance synced_seq"
    );
    // checkpoint_applied never (re)certifies the flipped tier
    // partition: both of its records stay byte-identical.
    let sidecar_before = std::fs::read(part.join(".checksums")).expect("tier sidecar");
    let manifest_before = std::fs::read(part.join(".manifest")).expect("tier manifest");
    let cp = engine.checkpoint_applied();
    assert_eq!(
        std::fs::read(part.join(".checksums")).expect("tier sidecar after"),
        sidecar_before,
        "checkpoint_applied must not recertify the mmap-flipped tier sidecar"
    );
    assert_eq!(
        std::fs::read(part.join(".manifest")).expect("tier manifest after"),
        manifest_before,
        "checkpoint_applied must not recertify the mmap-flipped tier manifest"
    );
    if stamp_equal {
        // Tier not dirtied: not (re)certified this round, and
        // the floor advance over the dirty hot partition's
        // record publishes nothing new for the tier partition.
        assert!(
            cp.is_ok(),
            "stamp-unchanged tier is outside this checkpoint's dirty set: {cp:?}"
        );
    } else {
        assert!(
            cp.is_err(),
            "stamp-changed tier partition must be dirty-certified and refuse"
        );
        assert_eq!(state.persisted_synced_seq(), synced_before);
    }
    eprintln!("tier449: N=1 mmap tier flip refused by sync CRC (stamp_equal={stamp_equal})");
}

/// #446×#399: the off-lock verify passes pin the captured
/// `(date, tier)` location for the whole capture+CRC window,
/// so a tier MOVE finalizing mid-verify cannot delete the
/// captured copy under the reads (the #446 ENOENT race on the
/// #399 path). While the pin is held the move switches the
/// live location but the tier source copy survives and still
/// verifies by CRC; after the pin drops, certification/sync
/// complete against the live hot copy.
#[test]
fn verify_holds_tier_pin_across_move_446() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&tier).expect("tier");
    let (engine, state) = tier399_setup_tiered(&root, &tier);
    let part = tier.join("2026.12.11").join("trades");
    assert!(part.is_dir(), "partition starts tier-resident");
    let reg = engine.tier_registry().expect("engine tier registry");
    let date = crate::types::Date::parse("2026.12.11").expect("date parse");
    let pin = reg
        .pin_for_root(date, &tier)
        .expect("pin for the captured tier root (#446)");
    engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER hot")
        .expect("move to hot while pin held");
    assert!(
        root.join("2026.12.11").join("trades").is_dir(),
        "live copy must switch to hot"
    );
    assert!(
        part.is_dir(),
        "pinned tier source copy must survive until the pin drops (#446)"
    );
    let verified = crate::manifest_writer::verify_partition_prefixes(&part, Some(&reg))
        .expect("pinned tier copy must still verify by CRC");
    assert!(verified, "pinned tier copy is present and clean");
    drop(pin);
    engine
        .checkpoint_applied()
        .expect("checkpoint completes the move after pin drop");
    let applied = state.applied_seq_now();
    assert!(
        state.sync_and_mark_synced_to(applied),
        "quiescent whole-tree sync must succeed after the move settles"
    );
    eprintln!("tier446x399: N=1 pinned tier copy verified across MOVE, sync recovered");
}

/// #439/#449 (review probes rev399_a, rev399r3_g5): the
/// post-vacuum checkpoint (`bg_seal::checkpoint_after_vacuum`)
/// verify-before-certifies exactly the partition its publish
/// (re)certified — its focus. Clean focus bytes advance
/// synced_seq; a corrupted FOCUS recorded byte refuses. A
/// corrupted NON-focus (tier) byte is not reread by the vacuum
/// checkpoint (it keeps its old certification; the floor
/// advance publishes no new per-partition record for it), so
/// the vacuum checkpoint advances over it while the whole-tree
/// gates refuse: `sync_and_mark_synced_to` (full CRC) and
/// `checkpoint_applied` (the pwrite flip dirties the tier
/// partition, whose Strict certify then refuses).
///
/// Oracle change vs rounds 2–3, explained: rounds 2–3 verified
/// the whole tree in the post-vacuum checkpoint, so this test
/// expected a corrupt tier byte to refuse it. #449's rule
/// scopes post-vacuum verification to the focus partition
/// (whole-tree reread was the #443 speed blocker, and
/// non-focus partitions are not (re)certified here), so the
/// expected outcome for the non-focus case flips to "advances,
/// tier records untouched" — asserted below, not assumed.
#[test]
fn checkpoint_after_vacuum_refuses_corrupt_tier_bytes_439() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&tier).expect("tier");
    let (engine, state) = tier399_setup_tiered(&root, &tier);
    fn tier399_walk_bytes(p: &std::path::Path) -> u64 {
        if let Ok(md) = std::fs::metadata(p) {
            if md.is_file() {
                return md.len();
            }
        }
        if let Ok(rd) = std::fs::read_dir(p) {
            return rd.flatten().map(|e| tier399_walk_bytes(&e.path())).sum();
        }
        0
    }
    // Hot partition for the vacuum path to resolve its engine.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:00', 3.5)")
        .expect("hot insert");
    engine.checkpoint_applied().expect("hot checkpoint");
    let clean_before = state.persisted_synced_seq();
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:01', 4.5)")
        .expect("hot insert 2");
    let applied_clean = state.applied_seq_now();
    assert!(applied_clean > clean_before, "clean control needs progress");
    let vac_root = root.join("2026.12.12").join("trades");
    let t0 = std::time::Instant::now();
    crate::bg_seal::checkpoint_after_vacuum(&vac_root);
    let vac_ms = t0.elapsed().as_millis();
    let clean_after = state.persisted_synced_seq();
    let tier_bytes = tier399_walk_bytes(&tier);
    eprintln!(
        "tier439: N=1 clean vacuum synced {clean_before}->{clean_after} applied={applied_clean} \
             vacuum_ms={vac_ms} tier_bytes={tier_bytes}"
    );
    assert!(
        clean_after > clean_before,
        "clean post-vacuum checkpoint must advance synced_seq"
    );
    // Corrupt FOCUS (hot vacuum) bytes: verify-before-certify
    // refuses, synced_seq unchanged (#439 hole, #449). The
    // byte is flipped back afterwards (XOR is its own inverse)
    // so the rest of the test runs on clean focus bytes.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:02', 5.5)")
        .expect("hot insert 3");
    let synced_focus = state.persisted_synced_seq();
    let focus_victim = tier399_find_col_file(&vac_root);
    tier399_flip_first_byte(&focus_victim);
    crate::bg_seal::checkpoint_after_vacuum(&vac_root);
    assert_eq!(
        state.persisted_synced_seq(),
        synced_focus,
        "post-vacuum checkpoint must refuse corrupt FOCUS bytes (#439/#449)"
    );
    tier399_flip_first_byte(&focus_victim);
    eprintln!("tier439: N=1 post-vacuum corrupt FOCUS byte refused, synced unchanged");
    // Corrupt NON-focus tier bytes (#449 scoping): the
    // whole-tree sync gate refuses (full CRC), the synchronous
    // checkpoint refuses (pwrite flip dirties the tier
    // partition; its Strict certify verifies the recorded
    // prefix first), but the post-vacuum checkpoint — which
    // (re)certifies only its clean focus partition — advances
    // the floor and leaves the tier records untouched.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:03', 6.5)")
        .expect("hot insert 4");
    let synced_before = state.persisted_synced_seq();
    let applied = state.applied_seq_now();
    assert!(applied > synced_before);
    let part = tier.join("2026.12.11").join("trades");
    let victim = tier399_find_col_file(&part);
    tier399_flip_first_byte(&victim);
    let tier_sidecar = std::fs::read(part.join(".checksums")).expect("tier sidecar");
    let tier_manifest = std::fs::read(part.join(".manifest")).expect("tier manifest");
    assert!(
        !state.sync_and_mark_synced_to(applied),
        "whole-tree retention sync must refuse corrupt tier bytes (full CRC, #449)"
    );
    assert_eq!(state.persisted_synced_seq(), synced_before);
    assert!(
        engine.checkpoint_applied().is_err(),
        "checkpoint_applied must refuse corrupt tier bytes (#439 control)"
    );
    crate::bg_seal::checkpoint_after_vacuum(&vac_root);
    assert_eq!(
        state.persisted_synced_seq(),
        applied,
        "post-vacuum checkpoint certifies only its (clean) focus; floor advances (#449)"
    );
    assert_eq!(
        std::fs::read(part.join(".checksums")).expect("tier sidecar after"),
        tier_sidecar,
        "post-vacuum checkpoint must not recertify the non-focus tier partition"
    );
    assert_eq!(
        std::fs::read(part.join(".manifest")).expect("tier manifest after"),
        tier_manifest,
        "post-vacuum checkpoint must not recertify the non-focus tier partition"
    );
    eprintln!("tier439: N=1 post-vacuum non-focus corrupt tier byte not reread, synced advanced, tier records untouched");
}

/// #443: the incremental verify must not transiently refuse
/// certification merely because a concurrent append landed
/// mid-verify. Writer thread appends (with pauses) while the
/// main thread calls `sync_and_mark_synced_to` N=20 times;
/// per-partition capture-retry absorbs the races, and a
/// quiescent sync afterwards must succeed.
#[test]
fn sync_and_mark_under_concurrent_appends_443() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let (engine, state) = tier399_open(&root, None);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, v DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11T10:00:00', 1.5)")
        .expect("insert");
    engine.checkpoint_applied().expect("baseline checkpoint");
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_w = Arc::clone(&stop);
    let eng_w = Arc::clone(&engine);
    let writer = std::thread::spawn(move || {
        let mut n = 0usize;
        while !stop_w.load(std::sync::atomic::Ordering::Relaxed) && n < 400 {
            let stmt = format!(
                "INSERT INTO t VALUES ('2026-12-11T10:00:{:02}', {})",
                (n % 60) + 1,
                n as f64
            );
            if eng_w.execute(&stmt).is_ok() {
                n += 1;
            } else {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(3));
        }
        n
    });
    let (mut ok, mut fail) = (0usize, 0usize);
    for _ in 0..20 {
        if state.sync_and_mark_synced_to(state.applied_seq_now()) {
            ok += 1;
        } else {
            fail += 1;
        }
        std::thread::yield_now();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let writes = writer.join().expect("writer join");
    let applied = state.applied_seq_now();
    let recovered = state.sync_and_mark_synced_to(applied);
    eprintln!(
            "tier443: N=20 concurrent-append syncs ok={ok} fail={fail} writes={writes} recovered={recovered}"
        );
    assert!(writes > 0 && applied > 0, "appends must progress");
    assert_eq!(
        fail, 0,
        "transient append races must not refuse certification (#443)"
    );
    assert!(recovered, "quiescent sync must recover");
}

/// #412/#397 Step 1b: a checkpoint sampled while a transaction is
/// open (the open-COPY window: `blocked_before_seq` pinned) must
/// certify NO rows beyond the recorded lsn — the writer defers
/// certification entirely while blocked (rows on disk may include
/// the open transaction's uncommitted tail), and the persisted
/// `.repl_state` applied seq stops at durable while synced keeps
/// its uncapped replay-floor value (#412 floor-tolerant
/// invariant). Clearing the block lets the next checkpoint
/// certify in full at the applied seq, and a restart in the
/// blocked window reloads the floor pair whose next
/// certification does not trip the invariant.
/// (Oracle note: an earlier Step 1b draft certified at the capped
/// lsn with live rows; the leader's rows-beyond-lsn note replaced
/// that with deferral — this test pins the stronger semantics.)
#[test]
fn checkpoint_manifest_caps_lsn_below_blocked_before_412() {
    use crate::repl::state::{ReplConfig, ReplMode};
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-412-cap".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5), ('2026-12-11T10:01:00', 2.5)",
        )
        .expect("insert");
    let applied = state.applied_seq_now();
    assert!(applied >= 2, "create+insert applied, got {applied}");
    let part_root = root.join("2026.12.11").join("trades");
    // Open-transaction window: durable stops at applied-1.
    state.set_blocked_before(applied);
    engine.checkpoint_applied().expect("checkpoint under block");
    let manifest =
        crate::manifest::PartitionManifest::read_from(&part_root).expect("read manifest");
    assert!(
        manifest.is_none(),
        "no manifest rows may be certified while a transaction is open (#412): {manifest:?}"
    );
    // Persisted applied stops at durable (below the block); the
    // persisted synced watermark intentionally runs uncapped —
    // it is the restart replay/heal floor (#412 floor-tolerant
    // invariant; see `mark_synced_to`).
    assert_eq!(
        state.persisted_applied_seq(),
        applied - 1,
        "persisted applied capped below the open transaction"
    );
    {
        let (synced, inmem_applied, floor) = state.synced_applied_floors();
        assert!(
            synced <= inmem_applied.max(floor),
            "in-memory pair synced {synced} <= max(applied {inmem_applied}, floor {floor})"
        );
    }
    // Restart view of the pair (the #412 panic shape): the
    // loaded synced floor exceeds the capped applied seq;
    // certification after reopen must not trip the invariant.
    drop(engine);
    drop(state);
    let reopened = ReplState::new(root.clone(), ReplConfig::default()).expect("reopen");
    {
        let (synced, inmem_applied, floor) = reopened.synced_applied_floors();
        assert!(
            synced <= inmem_applied.max(floor),
            "reopened pair synced {synced} <= max(applied {inmem_applied}, floor {floor})"
        );
        assert_eq!(floor, synced, "replay floor is the loaded synced");
    }
    reopened
        .mark_synced_to(u64::MAX)
        .expect("certification after restart must not trip the invariant");
    drop(reopened);
    // Block clears on a fresh open (blocked_before is in-memory
    // only): the next checkpoint certifies in full.
    let (engine, state) = {
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "ckpt-412-cap".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("reopen state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("reopen engine"),
        );
        (engine, state)
    };
    engine
        .checkpoint_applied()
        .expect("checkpoint after block clears");
    let manifest = crate::manifest::PartitionManifest::read_from(&part_root)
        .expect("read manifest")
        .expect("manifest certified after block clears");
    assert_eq!(manifest.rows, 2);
    assert_eq!(
        manifest.lsn,
        state.applied_seq_now(),
        "full certification at the applied seq once unblocked"
    );
    eprintln!("412-cap: deferred-under-block + persisted-pair + reopen + full-after-clear N=4");
}

/// #397 Step 1b (plan §4.2 rule 6): while a replay loop is in
/// progress a checkpoint must certify NO manifest (replayed
/// pieces may be shape-skipped against a newer generation);
/// after the replay guard clears, the end-of-replay checkpoint
/// certifies replay-written bytes normally. N=2 checks (during,
/// after).
#[test]
fn checkpoint_during_replay_certifies_nothing_397() {
    use crate::repl::state::{ReplConfig, ReplMode};
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-replay-guard".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5)")
        .expect("insert");
    let part_root = root.join("2026.12.11").join("trades");
    {
        let _guard = state.begin_replay();
        engine
            .checkpoint_applied()
            .expect("checkpoint during replay");
        let manifest =
            crate::manifest::PartitionManifest::read_from(&part_root).expect("read manifest");
        assert!(
            manifest.is_none(),
            "no manifest may be certified during replay (rule 6): {manifest:?}"
        );
    }
    engine
        .checkpoint_applied()
        .expect("checkpoint after replay");
    let manifest = crate::manifest::PartitionManifest::read_from(&part_root)
        .expect("read manifest")
        .expect("manifest certified after replay guard clears");
    assert_eq!(manifest.rows, 1);
    eprintln!("replay-guard: N=2 checks (during replay, after replay)");
}

/// Merge safety (integ/safety1): the detached periodic
/// checkpoint must certify ONLY the `applied_seq` it sampled
/// before its sync work. A root-keyed pause hook parks the
/// worker after the sample; more records are applied while it
/// is parked (rows arriving during the sync); after release the
/// persisted `synced_seq` must equal the sample, never the
/// later applied seq — so a power cut cannot make `synced` run
/// ahead of the data this sync covered.
#[test]
fn checkpoint_worker_certifies_only_sampled_prefix() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-sampled-prefix".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    let wal = state.wal().expect("wal open");
    // Push applied progress past the claim floor (1024 seqs).
    let mut last_seq = 0;
    for _ in 0..1030 {
        let r = wal
            .append_no_wait(RecordKind::Noop, 1)
            .expect("append noop");
        engine.apply_log_record(&r).expect("apply noop");
        last_seq = r.seq;
    }
    // Park the detached worker between sampling and certifying.
    let (sampled_tx, sampled_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    set_checkpoint_pause_hook(
        root.clone(),
        Box::new(move || {
            let _ = sampled_tx.send(());
            let _ = release_rx.recv();
        }),
    );
    engine.maybe_checkpoint_applied();
    sampled_rx
        .recv_timeout(Duration::from_secs(60))
        .expect("checkpoint worker must sample then park at the hook");
    // More rows arrive while the sync is notionally running.
    let mut later_seq = last_seq;
    for _ in 0..5 {
        let r = wal
            .append_no_wait(RecordKind::Noop, 1)
            .expect("append noop during sync");
        engine.apply_log_record(&r).expect("apply noop during sync");
        later_seq = r.seq;
    }
    assert!(
        state.applied_seq_now() >= later_seq && later_seq > last_seq,
        "applied must have advanced past the sample: {} > {last_seq}",
        state.applied_seq_now()
    );
    release_tx.send(()).expect("release checkpoint worker");
    // The worker may now only certify the sampled prefix.
    let synced = |state: &ReplState| -> u64 {
        let txt = std::fs::read_to_string(state.state_path()).unwrap_or_default();
        txt.lines()
            .find_map(|l| l.strip_prefix("synced_seq="))
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0)
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut marked = synced(&state);
    while marked != last_seq && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
        marked = synced(&state);
    }
    assert_eq!(
        marked, last_seq,
        "worker must certify only its sampled prefix ({last_seq}), \
             not records applied during the sync (applied {later_seq})"
    );
    // No second claim was made: the watermark must not creep.
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        synced(&state),
        last_seq,
        "synced must stay at the sampled prefix without a new checkpoint"
    );
}

/// #431 (reviewer repro, round 2): a manifest must never certify
/// rows from records beyond its recorded `lsn`. The detached
/// checkpoint worker samples its candidate, parks at the pause
/// hook, and a concurrent INSERT lands before capture. Pre-fix
/// the writer capped the manifest at the stale pre-lock
/// candidate while capturing the new row (`rows=3 lsn=2`).
/// Post-fix the effective lsn comes from the lock sample taken
/// in the same hold as the capture, so `rows=3` implies
/// `lsn >= applied_after`. N=1 deterministic case.
#[test]
fn manifest_never_certifies_rows_beyond_lsn_431() {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = Arc::new(
        ReplState::new(
            root.clone(),
            crate::repl::state::ReplConfig {
                mode: crate::repl::state::ReplMode::Manual,
                node_id: "lsn-431".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state"),
    );
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5), ('2026-12-11T10:01:00', 2.5)",
        )
        .expect("insert 2");
    let applied_before = state.applied_seq_now();

    let (sampled_tx, sampled_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    set_checkpoint_pause_hook(
        root.clone(),
        Box::new(move || {
            let _ = sampled_tx.send(());
            let _ = release_rx.recv();
        }),
    );
    // Byte-bound claim bypasses the progress/interval gates.
    state.record_checkpoint_dirty_bytes(64 * 1024 * 1024);
    engine.maybe_checkpoint_applied();
    sampled_rx
        .recv_timeout(Duration::from_secs(60))
        .expect("detached worker parked after candidate sample");

    // A concurrent INSERT lands AFTER the candidate was sampled.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11T10:02:00', 3.5)")
        .expect("insert 3 during checkpoint");
    let applied_after = state.applied_seq_now();
    assert!(applied_after > applied_before, "applied advanced");

    release_tx.send(()).expect("release worker");

    let part = root.join("2026.12.11").join("trades");
    let deadline = Instant::now() + Duration::from_secs(60);
    let manifest = loop {
        if let Ok(Some(m)) = crate::manifest::PartitionManifest::read_from(&part) {
            break m;
        }
        assert!(
            Instant::now() < deadline,
            "no manifest published within 60s"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    eprintln!(
            "431 manifest rows={} lsn={} applied_before={applied_before} applied_after={applied_after} N=1",
            manifest.rows, manifest.lsn
        );
    assert!(
        !(manifest.rows == 3 && manifest.lsn < applied_after),
        "MANIFEST CERTIFIES ROWS BEYOND ITS LSN: rows={} lsn={} (insert 3 at seq {})",
        manifest.rows,
        manifest.lsn,
        applied_after
    );
    assert_eq!(
        manifest.rows, 3,
        "capture after release must see all three rows"
    );
    assert!(
        manifest.lsn >= applied_after,
        "manifest lsn {} must cover the last captured record {}",
        manifest.lsn,
        applied_after
    );
}

/// W3/syncfs regression (finance1, kept through the merge): a
/// claimed periodic checkpoint must not run the filesystem sync
/// on the writer thread. The merged worker runs detached,
/// refreshes sidecars best-effort, honours the epoch-marker
/// fault gate, and certifies exactly the prefix it sampled.
/// While the epoch-marker fault is armed the watermark must
/// not advance (the gate mirrors the synchronous checkpoint).
#[test]
fn periodic_checkpoint_marks_sampled_prefix_off_writer_thread() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let state = ReplState::new(
        dir.path().to_path_buf(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-async-test".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    let synced = |state: &ReplState| -> u64 {
        let txt = std::fs::read_to_string(state.state_path()).unwrap_or_default();
        txt.lines()
            .find_map(|l| l.strip_prefix("synced_seq="))
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0)
    };
    // Enough applied progress for a claim (1024 seqs), then arm
    // the fault: the claimed checkpoint runs on its thread but
    // must mark nothing.
    state.set_applied_for_test(2048).expect("set applied");
    set_epoch_marker_fault(true);
    engine.maybe_checkpoint_applied();
    // Wait for the gated worker to exit (its in-flight post is
    // claimed synchronously by the spawn path) instead of
    // sleeping with the process-global fault armed — parallel
    // tests' checkpoints must not observe a long armed window.
    let armed_deadline = std::time::Instant::now() + Duration::from_secs(10);
    while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < armed_deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !state.checkpoint_in_flight_for_test(),
        "gated checkpoint worker must exit promptly"
    );
    let synced_while_armed = synced(&state);
    set_epoch_marker_fault(false);
    assert_eq!(synced_while_armed, 0, "armed fault must suppress marking");
    // A fresh claim (more progress + interval elapsed) marks
    // the sampled prefix from the detached thread.
    state.set_applied_for_test(3072).expect("set applied");
    std::thread::sleep(Duration::from_millis(2_100));
    engine.maybe_checkpoint_applied();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut marked = synced(&state);
    while marked == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
        marked = synced(&state);
    }
    assert_eq!(
        marked, 3072,
        "detached checkpoint must certify the sampled prefix"
    );
}

/// F-R1 regression (cut427 shape): the durable epoch map and WAL
/// carry a table generation (CREATE at seq2, appends) whose persisted
/// watermark stops before a later Append, while an interrupted DROP
/// left only `.schema` on disk (column files gone). Startup replay
/// used to fail with `LogGap ... start_row=3 ahead of current
/// rows=0`; it must now discard the damaged generation, rewind to
/// the CREATE epoch and replay it from the WAL, booting with every
/// acknowledged row exactly once. A second restart is idempotent,
/// and an epoch that does NOT point at a CreateTable still refuses
/// loudly instead of guessing.
#[test]
fn startup_replay_rebuilds_partially_deleted_table_from_create() {
    use std::path::Path;

    use crate::{ColumnData, ColumnDef, ColumnType, Error, QueryResult};

    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("id", ColumnType::Long).expect("c"),
    ];
    let date = Date::new(1970, 1, 1).expect("date");
    let make_state = |root: &Path, node: &str| -> Arc<ReplState> {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: node.to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        state
    };
    let open_engine = |root: &Path, state: &Arc<ReplState>| -> Result<Arc<Engine>> {
        Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(Arc::clone(state)),
                ..Default::default()
            },
        )
        .map(Arc::new)
    };
    let build_damaged = |root: &Path, node: &str| -> Arc<ReplState> {
        let state = make_state(root, node);
        let engine = open_engine(root, &state).expect("phase1 open");
        let wal = state.wal().expect("wal");
        let next =
            |kind: RecordKind| -> LogRecord { wal.append_no_wait(kind, 1).expect("wal append") };
        let create_t = next(RecordKind::CreateTable {
            name: "t".to_string(),
            schema: schema.clone(),
            cluster_by: None,
            primary_key: Vec::new(),
        });
        engine.apply_log_record(&create_t).expect("apply create t");
        let create_t2 = next(RecordKind::CreateTable {
            name: "t2".to_string(),
            schema: schema.clone(),
            cluster_by: None,
            primary_key: Vec::new(),
        });
        engine
            .apply_log_record(&create_t2)
            .expect("apply create t2");
        let append0 = next(RecordKind::Append {
            table: "t2".to_string(),
            date,
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(vec![1, 2, 3]),
                ColumnData::Long(vec![1, 2, 3]),
            ],
        });
        engine.apply_log_record(&append0).expect("apply t2 rows");
        let append_t = next(RecordKind::Append {
            table: "t".to_string(),
            date,
            start_row: 0,
            columns: vec![ColumnData::Timestamp(vec![10]), ColumnData::Long(vec![10])],
        });
        engine.apply_log_record(&append_t).expect("apply t row");
        // Persist applied=4 / synced=4, then log the 4th t2 row at
        // seq5 WITHOUT applying it (the crash cut landed before it
        // could be applied to a surviving partition).
        state.mark_synced().expect("mark synced");
        let _late = next(RecordKind::Append {
            table: "t2".to_string(),
            date,
            start_row: 3,
            columns: vec![ColumnData::Timestamp(vec![4]), ColumnData::Long(vec![4])],
        });
        drop(engine);
        // Simulate the interrupted DROP: remove every file in t2's
        // partition except `.schema`.
        let t2_dir = root.join("1970.01.01").join("t2");
        for entry in std::fs::read_dir(&t2_dir).expect("read t2 dir") {
            let p = entry.expect("entry").path();
            if p.file_name().and_then(|n| n.to_str()) == Some(".schema") {
                continue;
            }
            if p.is_dir() {
                let _ = std::fs::remove_dir_all(&p);
            } else {
                std::fs::remove_file(&p).expect("remove t2 file");
            }
        }
        assert!(t2_dir.join(".schema").is_file());
        assert!(!t2_dir.join("ts").exists());
        state
    };
    let ids = |engine: &Engine, table: &str| -> Vec<String> {
        match engine
            .execute(&format!("SELECT id FROM {table} ORDER BY id"))
            .expect("query")
        {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten().unwrap_or_default())
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    };

    // Happy path.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    drop(build_damaged(&root, "fr1-heal"));
    let state = make_state(&root, "fr1-heal");
    let engine =
        open_engine(&root, &state).expect("startup replay must heal the damaged generation");
    assert_eq!(ids(&engine, "t2"), vec!["1", "2", "3", "4"]);
    assert_eq!(ids(&engine, "t"), vec!["10"]);
    assert!(state.applied_seq() >= 5);
    drop(engine);
    // Second restart: no duplicates / no re-replay loop.
    let state = make_state(&root, "fr1-heal");
    let engine = open_engine(&root, &state).expect("second restart");
    assert_eq!(ids(&engine, "t2"), vec!["1", "2", "3", "4"]);
    assert_eq!(ids(&engine, "t"), vec!["10"]);

    // Negative: epoch map points at seq3 (an Append, not a
    // CreateTable) -> refuse loudly instead of guessing a rebuild.
    let dir2 = tempfile::tempdir().expect("tempdir");
    let root2 = dir2.path().to_path_buf();
    drop(build_damaged(&root2, "fr1-invalid-epoch"));
    let state_path = root2.join(".repl_state");
    let text = std::fs::read_to_string(&state_path).expect("read state");
    let bad = text.replace("name_epoch=7432\t2\t", "name_epoch=7432\t3\t");
    assert_ne!(bad, text, "expected t2 epoch line in state:\n{text}");
    // Strip the stale CRC trailer and recompute a fresh one
    // over the rewritten body (the loader requires it; the
    // epoch fault below must be what refuses the boot).
    let bad_body: String = bad
        .lines()
        .filter(|l| !l.starts_with("crc="))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    let bad = format!(
        "{bad_body}crc={:08x}\n",
        crate::repl::log::crc32c(bad_body.as_bytes())
    );
    std::fs::write(&state_path, bad).expect("write bad state");
    let state = make_state(&root2, "fr1-invalid-epoch");
    let err = match open_engine(&root2, &state) {
        Ok(_) => panic!("unproven epoch must refuse to boot"),
        Err(e) => e,
    };
    assert!(
        matches!(&err, Error::LogGap(m) if m.contains("ahead of current rows=0")),
        "expected LogGap from replay, got {err:?}"
    );
}

/// Regression: a raft-mode restart between a matview staging
/// CREATE and its APPEND leaves the staging table swept away
/// by discovery while the persisted applied watermark already
/// covers the CREATE, so openraft re-delivers only the APPEND.
/// The append must reconstruct the staging table from its
/// CREATE record in the local WAL and land its rows — with the
/// schema epoch persisted it previously dropped the rows
/// silently; with the epoch persist lost (fault-armed CREATE)
/// it previously fail-stopped as `LogGap … no CREATE in this
/// node's log`. N=4 cases: both restart variants, a genuine
/// no-CREATE gap (must still LogGap), and an ordinary
/// dropped-table append (must still skip silently).
#[test]
fn raft_restart_mid_refresh_staging_append_reconstructs_from_wal() {
    use std::path::Path;

    use crate::{ColumnData, ColumnDef, ColumnType, Error, QueryResult};

    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("qty", ColumnType::Long).expect("c"),
    ];
    let date = Date::new(1970, 1, 1).expect("date");
    let staging = "__mvstage_src_999_0";
    let make_state = |root: &Path, node: &str| -> Arc<ReplState> {
        ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Raft,
                node_id: node.to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state")
    };
    let open_engine = |root: &Path, state: &Arc<ReplState>| -> Arc<Engine> {
        Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(state)),
                    ..Default::default()
                },
            )
            .expect("open"),
        )
    };
    let create_kind = || RecordKind::CreateTable {
        name: staging.to_string(),
        schema: schema.clone(),
        cluster_by: None,
        primary_key: Vec::new(),
    };
    let append_kind = || RecordKind::Append {
        table: staging.to_string(),
        date,
        start_row: 0,
        columns: vec![ColumnData::Timestamp(vec![10]), ColumnData::Long(vec![7])],
    };
    // One restart scenario: apply CREATE (epoch commit faulted
    // away when `fault_epoch`), checkpoint the watermark past
    // the CREATE (as a concurrent checkpoint persisting
    // `applied_seq` does), drop the engine (the kill), reopen
    // in raft mode (discovery sweep, no WAL replay), then
    // deliver only the APPEND — openraft's view, since its
    // applied watermark already covers the CREATE. The row
    // must land exactly once.
    let scenario = |label: &str, fault_epoch: bool| {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = make_state(&root, "probe");
        let engine = open_engine(&root, &state);
        let wal = state.wal().expect("wal phase1");
        let create = wal.append_no_wait(create_kind(), 1).expect("append create");
        if fault_epoch {
            set_epoch_marker_fault(true);
        }
        let r1 = engine.apply_log_record(&create);
        if fault_epoch {
            set_epoch_marker_fault(false);
        }
        r1.expect("phase1 create apply");
        state.mark_synced().expect("mark synced");
        drop(engine);
        drop(state);
        drop(wal);
        let state2 = make_state(&root, "probe");
        let engine2 = open_engine(&root, &state2);
        assert!(
            !engine2.table_exists(staging),
            "{label}: discovery sweep must have removed the staging table"
        );
        let wal2 = state2.wal().expect("wal phase2");
        let append = wal2
            .append_no_wait(append_kind(), 1)
            .expect("append append");
        engine2
            .apply_log_record(&append)
            .unwrap_or_else(|e| panic!("{label}: staging append after restart failed: {e:?}"));
        let rows = match engine2
            .execute(&format!("SELECT qty FROM {staging}"))
            .expect("query reconstructed staging")
        {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten().unwrap_or_default())
                .collect::<Vec<_>>(),
            other => panic!("{label}: expected rows, got {other:?}"),
        };
        assert_eq!(rows, vec!["7"], "{label}: append rows must land once");
        eprintln!("PROBE {label}: reconstructed, rows={rows:?}");
        drop(engine2);
        drop(state2);
    };
    let mut n = 0;
    scenario("epoch-persisted", false);
    n += 1;
    scenario("epoch-lost", true);
    n += 1;

    // Edge 1: a staging append with no CREATE anywhere in the
    // WAL is a genuine gap and must still fail loudly.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = make_state(&root, "probe-gap");
        let engine = open_engine(&root, &state);
        let wal = state.wal().expect("wal");
        let append = wal.append_no_wait(append_kind(), 1).expect("append append");
        let err = engine.apply_log_record(&append).expect_err("gap must fail");
        assert!(
            matches!(&err, Error::LogGap(m) if m.contains("no CREATE in this node's log")),
            "expected LogGap no-CREATE, got {err:?}"
        );
        n += 1;
    }

    // Edge 2: an ordinary table created and dropped earlier in
    // the log keeps the silent-skip replay behaviour (the
    // reconstruction is staging-only).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = make_state(&root, "probe-drop");
        let engine = open_engine(&root, &state);
        let wal = state.wal().expect("wal");
        let mk_append = |table: &str| RecordKind::Append {
            table: table.to_string(),
            date,
            start_row: 0,
            columns: vec![ColumnData::Timestamp(vec![10]), ColumnData::Long(vec![7])],
        };
        let create = wal
            .append_no_wait(
                RecordKind::CreateTable {
                    name: "ordinary_t".to_string(),
                    schema: schema.clone(),
                    cluster_by: None,
                    primary_key: Vec::new(),
                },
                1,
            )
            .expect("append create");
        engine.apply_log_record(&create).expect("apply create");
        let drop = wal
            .append_no_wait(
                RecordKind::DropTable {
                    name: "ordinary_t".to_string(),
                },
                1,
            )
            .expect("append drop");
        engine.apply_log_record(&drop).expect("apply drop");
        let append = wal
            .append_no_wait(mk_append("ordinary_t"), 1)
            .expect("append append");
        engine
            .apply_log_record(&append)
            .expect("dropped-table append must skip silently");
        n += 1;
    }
    eprintln!("raft_restart_mid_refresh_staging_append_reconstructs_from_wal N={n}");
    assert_eq!(n, 4, "every case must have run");
}

/// Regression: a raft restart after the staging APPENDs applied
/// but before `MatViewPublish` applies leaves the publish
/// naming a physical table the restart orphan sweep deleted.
/// The publish must rebuild that staging table from the WAL
/// (CREATE + its APPENDs, replayed in order) and swap it in —
/// exactly the state a from-scratch replay ends in — never
/// store the new definition over a missing table while reads
/// silently serve the stale generation (or nothing). N=5 cases:
/// create-window rebuild over two appends (+ idempotent
/// re-apply and a second restart), refresh-window rebuild over
/// a live old generation, a genuine no-CREATE gap (must fail
/// loudly and store nothing), and an empty staging publish.
#[test]
fn raft_restart_after_staging_append_publish_reconstructs_from_wal() {
    use std::path::Path;

    use crate::{ColumnData, ColumnDef, ColumnType, Error, QueryResult};

    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("qty", ColumnType::Long).expect("c"),
    ];
    let day1 = Date::new(1970, 1, 1).expect("date");
    let day2 = Date::new(1970, 1, 2).expect("date");
    let make_state = |root: &Path, node: &str| -> Arc<ReplState> {
        ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Raft,
                node_id: node.to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state")
    };
    let open_engine = |root: &Path, state: &Arc<ReplState>| -> Arc<Engine> {
        Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(state)),
                    ..Default::default()
                },
            )
            .expect("open"),
        )
    };
    let create_kind = |name: &str| RecordKind::CreateTable {
        name: name.to_string(),
        schema: schema.clone(),
        cluster_by: None,
        primary_key: Vec::new(),
    };
    let append_kind = |name: &str, date: Date, ts: i64, qty: i64| RecordKind::Append {
        table: name.to_string(),
        date,
        start_row: 0,
        columns: vec![ColumnData::Timestamp(vec![ts]), ColumnData::Long(vec![qty])],
    };
    let publish_kind = |name: &str, physical: &str| RecordKind::MatViewPublish {
        name: name.to_string(),
        physical: physical.to_string(),
        populated: true,
        auto_refresh_secs: 0,
        last_refresh_ms: 1,
        invalid: String::new(),
        query: "SELECT qty FROM src".to_string(),
        sources: vec!["src".to_string()],
        key_columns: Vec::new(),
        watermarks: Vec::new(),
    };
    let qty_rows = |engine: &Engine, table: &str| -> Vec<String> {
        match engine
            .execute(&format!("SELECT qty FROM {table} ORDER BY qty"))
            .unwrap_or_else(|e| panic!("query {table} failed: {e:?}"))
        {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten().unwrap_or_default())
                .collect(),
            other => panic!("expected rows from {table}, got {other:?}"),
        }
    };
    let mut n = 0;

    // Case 1: CREATE window — CREATE + two APPENDs applied, kill,
    // restart (sweep), then only the PUBLISH is delivered.
    {
        let staging = "__mvstage_src_555_0";
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = make_state(&root, "pub-create");
        let engine = open_engine(&root, &state);
        let wal = state.wal().expect("wal phase1");
        for kind in [
            create_kind(staging),
            append_kind(staging, day1, 10, 7),
            append_kind(staging, day2, 86_400_000_000_000, 8),
        ] {
            let rec = wal.append_no_wait(kind, 1).expect("append phase1");
            engine.apply_log_record(&rec).expect("phase1 apply");
        }
        state.mark_synced().expect("mark synced");
        drop(engine);
        drop(state);
        drop(wal);
        let state2 = make_state(&root, "pub-create");
        let engine2 = open_engine(&root, &state2);
        assert!(
            !engine2.table_exists(staging),
            "discovery sweep must have removed the staging table"
        );
        let wal2 = state2.wal().expect("wal phase2");
        let publish = wal2
            .append_no_wait(publish_kind("mv_pub", staging), 1)
            .expect("append publish");
        engine2
            .apply_log_record(&publish)
            .unwrap_or_else(|e| panic!("publish after restart must reconstruct, got: {e:?}"));
        assert_eq!(
            qty_rows(&engine2, "mv_pub"),
            vec!["7", "8"],
            "rebuilt publish must serve both replayed appends"
        );
        assert_eq!(
            engine2
                .matview_def("mv_pub")
                .expect("def stored")
                .current_physical,
            staging,
            "stored def must name the rebuilt physical table"
        );
        n += 1;
        // Idempotent re-apply of the same PUBLISH record: the
        // generation is already swapped in, rows must not change.
        engine2
            .apply_log_record(&publish)
            .expect("re-applied publish must be a no-op");
        assert_eq!(qty_rows(&engine2, "mv_pub"), vec!["7", "8"]);
        n += 1;
        drop(engine2);
        drop(state2);
        drop(wal2);
        // Second restart: discovery maps the rebuilt generation
        // onto the logical name from the persisted record.
        let state3 = make_state(&root, "pub-create");
        let engine3 = open_engine(&root, &state3);
        assert_eq!(qty_rows(&engine3, "mv_pub"), vec!["7", "8"]);
    }

    // Case 2: REFRESH window — old generation live, new staging
    // appended, kill, restart, publish must swap to the new
    // rows, not silently keep serving the old ones.
    {
        let old_staging = "__mvstage_src_111_0";
        let new_staging = "__mvstage_src_222_0";
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = make_state(&root, "pub-refresh");
        let engine = open_engine(&root, &state);
        let wal = state.wal().expect("wal phase1");
        for kind in [
            create_kind(old_staging),
            append_kind(old_staging, day1, 10, 1),
            publish_kind("mv_ref", old_staging),
            create_kind(new_staging),
            append_kind(new_staging, day1, 10, 2),
        ] {
            let rec = wal.append_no_wait(kind, 1).expect("append phase1");
            engine.apply_log_record(&rec).expect("phase1 apply");
        }
        assert_eq!(qty_rows(&engine, "mv_ref"), vec!["1"]);
        state.mark_synced().expect("mark synced");
        drop(engine);
        drop(state);
        drop(wal);
        let state2 = make_state(&root, "pub-refresh");
        let engine2 = open_engine(&root, &state2);
        assert!(
            !engine2.table_exists(new_staging),
            "sweep must have removed the unsubmitted staging build"
        );
        assert_eq!(
            qty_rows(&engine2, "mv_ref"),
            vec!["1"],
            "old generation serves until the publish applies"
        );
        let wal2 = state2.wal().expect("wal phase2");
        let publish = wal2
            .append_no_wait(publish_kind("mv_ref", new_staging), 1)
            .expect("append publish");
        engine2.apply_log_record(&publish).unwrap_or_else(|e| {
            panic!("refresh publish after restart must reconstruct, got: {e:?}")
        });
        assert_eq!(
            qty_rows(&engine2, "mv_ref"),
            vec!["2"],
            "publish must serve the rebuilt generation, not stale rows"
        );
        drop(engine2);
        drop(state2);
        drop(wal2);
        let state3 = make_state(&root, "pub-refresh");
        let engine3 = open_engine(&root, &state3);
        assert_eq!(qty_rows(&engine3, "mv_ref"), vec!["2"]);
        n += 1;
    }

    // Case 3: genuine gap — PUBLISH naming a staging table with
    // no CREATE anywhere in the WAL must fail loudly and store
    // no definition.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = make_state(&root, "pub-gap");
        let engine = open_engine(&root, &state);
        let wal = state.wal().expect("wal");
        let publish = wal
            .append_no_wait(publish_kind("mv_gap", "__mvstage_src_999_9"), 1)
            .expect("append publish");
        let err = engine
            .apply_log_record(&publish)
            .expect_err("publish with no backing table and no CREATE must fail");
        assert!(
            matches!(&err, Error::LogGap(m) if m.contains("physical table")
                    && m.contains("missing")),
            "expected loud LogGap for missing physical table, got {err:?}"
        );
        assert!(
            engine.matview_def("mv_gap").is_none(),
            "no definition may be stored for a publish with no backing table"
        );
        n += 1;
    }

    // Case 4: empty staging generation (CREATE only, no APPENDs)
    // swept at restart rebuilds to an empty published view.
    {
        let staging = "__mvstage_src_777_0";
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = make_state(&root, "pub-empty");
        let engine = open_engine(&root, &state);
        let wal = state.wal().expect("wal phase1");
        let rec = wal
            .append_no_wait(create_kind(staging), 1)
            .expect("append create");
        engine.apply_log_record(&rec).expect("phase1 create");
        state.mark_synced().expect("mark synced");
        drop(engine);
        drop(state);
        drop(wal);
        let state2 = make_state(&root, "pub-empty");
        let engine2 = open_engine(&root, &state2);
        assert!(!engine2.table_exists(staging));
        let wal2 = state2.wal().expect("wal phase2");
        let publish = wal2
            .append_no_wait(publish_kind("mv_empty", staging), 1)
            .expect("append publish");
        engine2
            .apply_log_record(&publish)
            .expect("empty publish must reconstruct");
        assert_eq!(
            qty_rows(&engine2, "mv_empty"),
            Vec::<String>::new(),
            "empty generation must publish as an empty view"
        );
        n += 1;
    }

    eprintln!("raft_restart_after_staging_append_publish_reconstructs_from_wal N={n}");
    assert_eq!(n, 5, "every case must have run");
}

/// F-R1 kill -9 regression: a chunked DELETE's staging anchor must
/// stay pinned through the marker's apply (so a concurrent
/// persist cannot record `applied_seq` past the marker while the
/// synced/seal floors still stop at the last chunk), AND a data
/// dir already left in that split state (`applied_seq=marker`,
/// `synced_seq=seal_synced_seq=last chunk`) must still boot by
/// rebuilding the staging from the WAL Begin/Chunks instead of
/// failing with "DeleteCommitMarker ... without a staged
/// DeleteBegin".
#[test]
fn chunked_delete_marker_replay_survives_split_watermark() {
    // Serialized with the other checkpoint/fault tests: the
    // process-global epoch-marker fault (armed briefly by
    // `periodic_checkpoint_marks_sampled_prefix_off_writer_thread`)
    // interacts with the checkpoint worker this test's restart
    // paths can spawn, so keep the same exclusion.
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    use std::path::Path;

    use crate::QueryResult;

    let make_state = |root: &Path, node: &str| -> Arc<ReplState> {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: node.to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        state
    };
    let open_engine = |root: &Path, state: &Arc<ReplState>| -> Arc<Engine> {
        Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(state)),
                    ..Default::default()
                },
            )
            .expect("engine open"),
        )
    };
    let ids = |engine: &Engine| -> Vec<String> {
        match engine
            .execute("SELECT id FROM t ORDER BY id")
            .expect("select ids")
        {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten().unwrap_or_default())
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    };
    let state_field = |text: &str, key: &str| -> u64 {
        text.lines()
            .find_map(|l| l.strip_prefix(&format!("{key}=")))
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or_else(|| panic!("missing {key} in state:\n{text}"))
    };
    let set_fields = |text: &str, fields: &[(&str, u64)]| -> String {
        let mut out = String::new();
        for line in text.lines() {
            if let Some((k, _)) = line.split_once('=') {
                if let Some((_, v)) = fields.iter().find(|(key, _)| *key == k.trim()) {
                    out.push_str(&format!("{k}={v}\n"));
                    continue;
                }
            }
            out.push_str(line);
            out.push('\n');
        }
        out
    };

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = make_state(&root, "split-watermark");
    let engine = open_engine(&root, &state);
    engine
        .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES \
                 (1,'2026-12-11 10:00:00','AAA',1.5), \
                 (2,'2026-12-11 10:00:01','BBB',2.5), \
                 (3,'2026-12-11 10:00:02','CCC',3.5)",
        )
        .expect("insert");
    engine
        .execute("DELETE FROM t WHERE id = 2")
        .expect("chunked delete");
    assert_eq!(ids(&engine), ["1", "3"]);
    let state_path = root.join(".repl_state");
    let wal = state.wal().expect("wal");
    let marker_seq = state.applied_seq();
    let marker_rec = wal
        .read_at(marker_seq)
        .expect("read marker")
        .expect("marker record");
    assert!(
        matches!(marker_rec.kind, RecordKind::DeleteCommitMarker { .. }),
        "last record must be the delete marker, got {:?}",
        marker_rec.kind
    );
    let mut begin_seq = None;
    let mut last_chunk = None;
    for seq in 1..marker_seq {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            match rec.kind {
                RecordKind::DeleteBegin { .. } => begin_seq = Some(seq),
                RecordKind::DeleteChunk { .. } => last_chunk = Some(seq),
                _ => {}
            }
        }
    }
    let begin_seq = begin_seq.expect("DeleteBegin in WAL");
    let last_chunk = last_chunk.expect("DeleteChunk in WAL");
    assert!(begin_seq < last_chunk && last_chunk < marker_seq);
    let text = std::fs::read_to_string(&state_path).expect("read state");
    let applied = state_field(&text, "applied_seq");
    let synced = state_field(&text, "synced_seq");
    let seal = state_field(&text, "seal_synced_seq");
    // `#397 Step 2a oracle change:` the marker no longer
    // checkpoints synchronously (the O(tree) walk per delete
    // commit measured 273/535/1064 ms at 1.1/2.2/4.3 GB), so
    // this test's first-state asserts were rewritten: the
    // unblocked `applied_seq` persist is KEPT (the next boot
    // must not re-iterate settled records and rewrite
    // `.checksums`), while the synced/seal floors lag at or
    // below the last chunk until the throttled checkpoint
    // certifies them. (An earlier 2a draft advanced the seal
    // floor past `synced_seq` instead; that broke the
    // `seal_synced_seq <= synced_seq` state audit pinned by
    // `raft_diverge_362`'s verify-data, so restart replay now
    // skips already-applied positional records via the
    // persisted-applied floor — see `is_on_disk`.)
    // Before: synced==seal==marker_seq.
    // After: applied==marker_seq, synced/seal <= last_chunk.
    // The restart and forged-split halves below are unchanged:
    // they are the safety property (boot exact from the split
    // state), and they pass under both policies.
    assert_eq!(
        applied, marker_seq,
        "unblocked watermark must be persisted after the marker \
             so the next boot does not re-iterate settled records \
             and rewrite `.checksums`:\n{text}"
    );
    assert!(
        synced <= last_chunk && seal <= last_chunk,
        "#397 2a: marker floors defer to the throttled checkpoint \
             (synced={synced}, seal={seal}, last_chunk={last_chunk}, \
             marker={marker_seq}):\n{text}"
    );
    drop(engine);
    drop(state);

    // Natural restart from that pinned state boots cleanly.
    let state = make_state(&root, "split-watermark");
    let engine = open_engine(&root, &state);
    assert_eq!(ids(&engine), ["1", "3"]);
    drop(engine);
    drop(state);

    // Legacy/bad split state (exact shape preserved from kill -9):
    // applied_seq already past the marker while synced/seal floors
    // stop at the last chunk, so replay starts AT the marker.
    let text = std::fs::read_to_string(&state_path).expect("read state");
    let bad = set_fields(
        &text,
        &[
            ("applied_seq", marker_seq),
            ("synced_seq", last_chunk),
            ("seal_synced_seq", last_chunk),
        ],
    );
    // Strip the stale CRC trailer and recompute a fresh one
    // over the rewritten body (the loader requires it).
    let bad_body: String = bad
        .lines()
        .filter(|l| !l.starts_with("crc="))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    let bad = format!(
        "{bad_body}crc={:08x}\n",
        crate::repl::log::crc32c(bad_body.as_bytes())
    );
    std::fs::write(&state_path, bad).expect("write split state");
    let state = make_state(&root, "split-watermark");
    let engine = open_engine(&root, &state);
    assert_eq!(
        ids(&engine),
        ["1", "3"],
        "replay at marker must rebuild staging from WAL and keep the delete"
    );
    drop(engine);
    drop(state);
    // Idempotent second restart.
    let state = make_state(&root, "split-watermark");
    let engine = open_engine(&root, &state);
    assert_eq!(ids(&engine), ["1", "3"]);
}

/// #332 round 4: the synchronous apply checkpoint is scoped
/// to files dirtied since the last certified seq (stat-diff),
/// instead of sweeping+syncing the whole tree per positional
/// commit (round-3 time-window coalescing broke snapshot/
/// replay fidelity). A delete touching only t1 must rewrite
/// t1's `.checksums` sidecar and advance the synced floor
/// (both now via the driven detached worker, #397 Step 2a),
/// while t2's sidecar (unchanged files) is NOT rewritten.
/// Chunked-delete marker staging finishes synchronously at
/// its apply (no deferral). N = 2 partitions examined.
#[test]
fn apply_checkpoint_scoped_to_dirty_partitions() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-scoped-test".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine open"),
    );
    engine
        .execute("CREATE TABLE t1 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create t1");
    engine
        .execute("CREATE TABLE t2 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create t2");
    engine
        .execute(
            "INSERT INTO t1 VALUES \
                 (1,'2026-12-11 10:00:00','AAA',1.5), \
                 (2,'2026-12-11 10:00:01','BBB',2.5)",
        )
        .expect("insert t1");
    engine
        .execute(
            "INSERT INTO t2 VALUES \
                 (1,'2026-12-11 10:00:00','AAA',1.5), \
                 (2,'2026-12-11 10:00:01','BBB',2.5)",
        )
        .expect("insert t2");
    let synced_field = |engine_root: &std::path::Path| -> u64 {
        let text =
            std::fs::read_to_string(engine_root.join(".repl_state")).expect("read state file");
        text.lines()
            .find_map(|l| l.strip_prefix("synced_seq="))
            .and_then(|v| v.trim().parse().ok())
            .expect("synced_seq field")
    };
    let sidecar = |table: &str| -> (String, Option<(u64, i64, u32)>) {
        let p = root.join("2026.12.11").join(table).join(".checksums");
        let text = std::fs::read_to_string(&p).unwrap_or_default();
        let stamp = std::fs::metadata(&p).ok().map(|m| {
            use std::os::unix::fs::MetadataExt;
            (m.len(), m.mtime(), m.mtime_nsec() as u32)
        });
        (text, stamp)
    };
    // `#397 round-2 oracle change:` certification of a delete
    // is no longer synchronous. Round 2 removed the second
    // synchronous checkpoint under `repl_write_lock` (the
    // review measured DELETE latency +51%..+73% for it, #382);
    // the delete's synchronous checkpoint now defers
    // manifest/sidecar certification (`blocked_before` still
    // pinned) and the detached checkpoint worker certifies at
    // its next claim. So drive that worker explicitly (the
    // 64 MiB byte-bound claim bypasses the progress/interval
    // gates — same forcing as the #431 test) and poll for its
    // published state instead of asserting it at DELETE
    // return. The scoped property under test is unchanged:
    // dirty t1 re-certified, clean t2 sidecar untouched. The
    // detached sweep publishes both partitions' manifests,
    // but `ensure_sidecar` leaves an unchanged sidecar's
    // bytes — and therefore its stamp — in place, so the t2
    // stamp assertions below still prove scoping in effect.
    let drive_checkpoint_until = |cond: &dyn Fn() -> bool| {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            if cond() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "detached checkpoint worker did not certify within 60s"
            );
            if !state.checkpoint_in_flight_for_test() {
                state.record_checkpoint_dirty_bytes(64 * 1024 * 1024);
                engine.maybe_checkpoint_applied();
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        // Drain any still-running sweep before stamps are
        // read, so a late publish cannot move a stamp after
        // it was sampled.
        while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    };
    // Baseline: a positional delete on t2 certifies both
    // partitions' then-current state (via the detached worker).
    engine
        .execute("DELETE FROM t2 WHERE id = 2")
        .expect("baseline delete t2");
    drive_checkpoint_until(&|| {
        let (t1, _) = sidecar("t1");
        let (t2, _) = sidecar("t2");
        !t1.is_empty() && !t2.is_empty()
    });
    let (t1_before, t1_stamp_before) = sidecar("t1");
    let (t2_before, t2_stamp_before) = sidecar("t2");
    assert!(
        !t1_before.is_empty() && !t2_before.is_empty(),
        "both sidecars must exist after baseline checkpoint"
    );
    std::thread::sleep(std::time::Duration::from_millis(20));
    // Delete on t1 only: t1 sidecar rewritten + synced floor
    // advances past the marker; t2 sidecar untouched.
    engine
        .execute("DELETE FROM t1 WHERE id = 2")
        .expect("delete t1");
    let seq = state.applied_seq();
    let rec = state
        .wal()
        .expect("wal")
        .read_at(seq)
        .expect("read marker")
        .expect("marker record");
    let txid = match rec.kind {
        RecordKind::DeleteCommitMarker { txid, .. } => txid,
        other => panic!("expected marker at {seq}, got {other:?}"),
    };
    assert!(
        engine.peek_delete_staging(txid).is_none(),
        "marker staging must finish synchronously at its checkpoint (no deferral)"
    );
    // `#397 Step 2a oracle change:` before, the synced floor
    // was still synchronous here (the delete's own checkpoint
    // synced the files and `mark_synced` covered the marker at
    // DELETE return). Positional commits no longer checkpoint
    // at all, so the floor defers with the certification:
    // assert it has NOT covered the delete yet, and (after the
    // driven worker below) that it eventually does.
    assert!(
        synced_field(&root) < seq,
        "synced floor must defer past the delete ({} < seq {})",
        synced_field(&root),
        seq
    );
    // Round-2: drive the deferred certification to completion.
    drive_checkpoint_until(&|| {
        let (_, stamp) = sidecar("t1");
        if stamp.is_some() && stamp != t1_stamp_before {
            return true;
        }
        // Fallback for a byte-identical sidecar (see below):
        // t1's manifest lsn covering the delete marker's seq
        // proves a post-delete checkpoint certified t1.
        let part = root.join("2026.12.11").join("t1");
        matches!(
            crate::manifest::PartitionManifest::read_from(&part),
            Ok(Some(m)) if m.lsn >= seq
        )
    });
    // The stamp condition above can fire on the apply-time
    // sidecar rewrite alone, before any worker ran; drive
    // until the floor itself covers the delete.
    drive_checkpoint_until(&|| synced_field(&root) >= seq);
    assert!(
        synced_field(&root) >= seq,
        "driven checkpoint must eventually cover the delete (synced {} < seq {})",
        synced_field(&root),
        seq
    );
    let (t1_after, t1_stamp_after) = sidecar("t1");
    let (t2_after, t2_stamp_after) = sidecar("t2");
    // t1 must be RE-certified by a checkpoint covering the
    // delete. Normally its sidecar is rewritten (stamp
    // moves); but `ensure_sidecar` leaves a byte-identical
    // sidecar untouched (a positional delete can leave
    // column bytes unchanged), in which case t1's manifest
    // lsn advancing past the marker is the certification
    // proof. Either signal alone would also pass spuriously
    // only if a post-delete checkpoint ran — which is the
    // property under test.
    let _ = t1_before;
    let _ = &t1_after;
    let t1_manifest =
        crate::manifest::PartitionManifest::read_from(&root.join("2026.12.11").join("t1"))
            .expect("read t1 manifest after delete")
            .expect("t1 manifest must exist after delete checkpoint");
    assert!(
            t1_stamp_after != t1_stamp_before || t1_manifest.lsn >= seq,
            "t1 must be re-certified covering the delete (stamp {:?} -> {:?}, manifest lsn {} < seq {})",
            t1_stamp_before,
            t1_stamp_after,
            t1_manifest.lsn,
            seq
        );
    assert_eq!(t2_after, t2_before, "t2 sidecar content must be untouched");
    assert_eq!(
        t2_stamp_after, t2_stamp_before,
        "t2 sidecar must NOT be rewritten by a t1-only checkpoint (scoped checkpoint)"
    );
    eprintln!(
            "332r4: N=2 partitions examined (t1 rewritten, t2 untouched; t1 manifest lsn={}, t1 stamp moved={}, t2 stamp moved={})",
            t1_manifest.lsn,
            t1_stamp_after != t1_stamp_before,
            t2_stamp_after != t2_stamp_before
        );
}

/// #332 round 5: the scoped checkpoint must detect a file
/// REPLACED (new inode) with same-length content and restored
/// mtime — the advisor's check case for the `(dev, ino)` stamp
/// component. Generation publishes rename new files over old
/// paths; if the stamp missed the replacement, the partition
/// sidecar would keep certifying the OLD bytes' CRCs. Since
/// #388 landed (merge with main), detection surfaces as a
/// REFUSAL: the dirty partition's rewrite verifies the recorded
/// prefix CRC first, so flipped bytes refuse re-certification
/// ("checksum mismatch", old sidecar untouched) instead of
/// being silently re-certified. A stamp that missed the
/// replacement would let the checkpoint succeed — that is the
/// failure this test guards. N=2 files examined.
#[test]
fn apply_checkpoint_detects_replaced_file_same_size_restored_mtime() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-replaced-test".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine open"),
    );
    for t in ["t1", "t2"] {
        engine
            .execute(&format!(
                "CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
            ))
            .expect("create table");
        engine
            .execute(&format!(
                "INSERT INTO {t} VALUES \
                     (1,'2026-12-11 10:00:00','AAA',1.5), \
                     (2,'2026-12-11 10:00:01','BBB',2.5)"
            ))
            .expect("insert rows");
    }
    // Baseline checkpoint certifies the current files.
    engine
        .execute("DELETE FROM t2 WHERE id = 2")
        .expect("baseline delete t2");
    engine.checkpoint_applied().expect("baseline checkpoint");
    let sidecar_text = |table: &str| -> String {
        std::fs::read_to_string(root.join("2026.12.11").join(table).join(".checksums"))
            .unwrap_or_default()
    };
    fn find_file(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(found) = find_file(&path, name) {
                    return Some(found);
                }
            } else if entry.file_name() == name {
                return Some(path);
            }
        }
        None
    }
    let mut replaced = 0usize;
    for t in ["t1", "t2"] {
        let before = sidecar_text(t);
        assert!(!before.is_empty(), "sidecar must exist for {t}");
        // First data line of the sidecar names a column file.
        let colname = before
            .lines()
            .find(|l| !l.starts_with('#') && !l.is_empty())
            .and_then(|l| l.split_whitespace().next())
            .expect("column name in sidecar")
            .to_string();
        let part = root.join("2026.12.11").join(t);
        let path =
            find_file(&part, &colname).unwrap_or_else(|| panic!("column file {colname} for {t}"));
        let bytes = std::fs::read(&path).expect("read column file");
        assert!(!bytes.is_empty(), "column file must be non-empty");
        let (mtime_s, mtime_ns) = {
            use std::os::unix::fs::MetadataExt;
            let m = std::fs::metadata(&path).expect("metadata");
            (m.mtime(), m.mtime_nsec())
        };
        let mut flipped = bytes.clone();
        flipped[0] ^= 0xFF;
        let tmp = path.with_extension("tmp-repl");
        std::fs::write(&tmp, &flipped).expect("write replacement");
        std::fs::rename(&tmp, &path).expect("rename replacement over original");
        // Restore the ORIGINAL mtime (same size, same mtime:
        // only dev/ino/ctime can tell this file apart).
        let when = format!("@{mtime_s}.{mtime_ns:09}");
        let st = std::process::Command::new("touch")
            .args(["-d", &when])
            .arg(&path)
            .status()
            .expect("run touch");
        assert!(st.success(), "touch -d to restore mtime failed");
        // Certify: the checkpoint must notice the replacement —
        // under #388 that surfaces as a refusal to re-certify
        // the flipped prefix, leaving the old sidecar untouched.
        // (Stamps are restored on error, so the t2 iteration
        // still detects its own replacement independently.)
        let err = engine
            .checkpoint_applied()
            .expect_err("checkpoint must refuse same-size replacement with flipped bytes (#388)");
        assert!(
            err.to_string().contains("checksum mismatch"),
            "expected #388 checksum-mismatch refusal, got: {err}"
        );
        assert_eq!(
            sidecar_text(t),
            before,
            "refused checkpoint must leave {t}'s sidecar untouched"
        );
        replaced += 1;
    }
    assert_eq!(replaced, 2, "both partitions replaced");
    eprintln!("332r5: N=2 replaced files detected+refused (same size, restored mtime, #388)");
}

/// #332 round 5: `forget_synced` (data dir/log replaced) must
/// clear checkpoint stamps: they describe the discarded tree
/// and must never certify files in the replacement tree.
/// N=2 checks (stored map, then empty after forget).
/// #332 send-back (leader decision): a recorded column file
/// that VANISHES from an otherwise unchanged partition must be
/// detected by the scoped checkpoint: the partition is marked
/// dirty via its deleted files, the sidecar rewrite hits
/// main's #388 refusal ("recorded in .checksums … is missing"),
/// and the old sidecar stays untouched. Without the
/// deleted-file dirty union the checkpoint would succeed
/// silently around the hole. Case B (partition dropped
/// wholesale) must NOT refuse. N=2 cases examined.
#[test]
fn apply_checkpoint_refuses_when_recorded_file_vanishes() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-vanished-test".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine open"),
    );
    for t in ["t1", "t2"] {
        engine
            .execute(&format!(
                "CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
            ))
            .expect("create table");
        engine
            .execute(&format!(
                "INSERT INTO {t} VALUES \
                     (1,'2026-12-11 10:00:00','AAA',1.5), \
                     (2,'2026-12-11 10:00:01','BBB',2.5)"
            ))
            .expect("insert rows");
    }
    engine
        .execute("DELETE FROM t2 WHERE id = 2")
        .expect("baseline delete t2");
    engine.checkpoint_applied().expect("baseline checkpoint");
    fn find_file(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(found) = find_file(&path, name) {
                    return Some(found);
                }
            } else if entry.file_name() == name {
                return Some(path);
            }
        }
        None
    }
    // Case B first (independent order): whole t2 partition
    // removed — checkpoint must succeed (nothing to recertify).
    std::fs::remove_dir_all(root.join("2026.12.11").join("t2")).expect("remove t2 partition");
    engine
        .checkpoint_applied()
        .expect("checkpoint after wholesale partition removal must succeed");
    // Case A: one recorded t1 column file vanishes.
    let sidecar_path = root.join("2026.12.11").join("t1").join(".checksums");
    let before = std::fs::read(&sidecar_path).expect("read t1 sidecar");
    let colname = String::from_utf8_lossy(&before)
        .lines()
        .find(|l| !l.starts_with('#') && !l.is_empty())
        .and_then(|l| l.split_whitespace().next())
        .expect("column name in sidecar")
        .to_string();
    let victim = find_file(&root.join("2026.12.11").join("t1"), &colname)
        .unwrap_or_else(|| panic!("column file {colname} for t1"));
    std::fs::remove_file(&victim).expect("delete recorded column file");
    let err = engine
        .checkpoint_applied()
        .expect_err("checkpoint must refuse when a recorded file vanished (#388)");
    assert!(
        err.to_string().contains("missing"),
        "expected #388 missing-file refusal, got: {err}"
    );
    assert_eq!(
        std::fs::read(&sidecar_path).expect("reread t1 sidecar"),
        before,
        "refused checkpoint must leave the old sidecar untouched"
    );
    eprintln!("332sb: N=2 cases (dropped partition ok, vanished recorded file refused)");
}

#[test]
fn forget_synced_clears_checkpoint_stamps() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "forget-stamps-test".to_string(),
            initial_role: Some(Role::Replica),
            ..Default::default()
        },
    )
    .expect("repl state");
    let mut stamps: crate::repl::state::CheckpointStamps = std::collections::HashMap::new();
    stamps.insert(
        root.join("2026.12.11").join("t1").join("id"),
        (0, 0, 0, 0, 0, 0, 0),
    );
    state.store_checkpoint_stamps(stamps);
    state.forget_synced();
    assert!(
        state.take_checkpoint_stamps().is_empty(),
        "forget_synced must clear checkpoint stamps"
    );
    eprintln!("332r5: N=2 stamp checks (cleared by forget_synced)");
}

#[test]
fn leader_layout_mismatch_rolls_back_wal_and_staging_without_poison() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "leader-layout-rollback-test".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0)",
        )
        .expect("insert");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);

    let handle = engine.lookup_table("cap").expect("handle");
    let date = Date::new(2026, 1, 5).expect("date");
    let live = handle.current_layout_desc_for_date(date).expect("layout");
    let mut stale = live;
    stale.epoch += 1;
    let schema_version = handle.schema_version();
    let physical = handle.physical_row_count_for_date(date).expect("rows") as u64;
    let wal = state.wal().expect("wal");

    let _lock = engine.repl_write_lock().lock();

    let prev_seq = wal.last_seq();
    let update = crate::repl::RecordKind::UpdateCommit {
        txid: 601,
        table: "cap".to_string(),
        schema_version,
        now_ns: 0,
        partitions: vec![crate::repl::UpdatePartitionCommit {
            date,
            layout: stale,
            snapshot_end: physical,
            patches: vec![crate::repl::UpdateColumnPatch {
                column: "px".to_string(),
                positions: vec![1],
                values: crate::types::ColumnData::Float(vec![9.0]),
            }],
        }],
    };
    let err = engine
        .log_and_apply_batch_locked(vec![crate::repl::RecordKind::Noop, update])
        .expect_err("stale UpdateCommit must fail");
    assert!(
        matches!(err, Error::SchemaChanged(_)),
        "expected SchemaChanged, got {err:?}"
    );
    assert!(
        state.apply_poison().is_none(),
        "leader poisoned: {:?}",
        state.apply_poison()
    );
    assert_eq!(
        wal.last_seq(),
        prev_seq,
        "failed UpdateCommit must be truncated"
    );

    let meta = crate::repl::DeletePartitionMeta {
        date,
        layout: stale,
        snapshot_end: physical,
        deleted_count: 0,
        bitmap_len: 0,
    };
    engine
        .log_and_apply_locked(crate::repl::RecordKind::DeleteBegin {
            txid: 77,
            table: "cap".to_string(),
            schema_version,
            now_ns: 0,
            partitions: vec![meta.clone()],
        })
        .expect("DeleteBegin");
    assert!(
        engine.peek_delete_staging(77).is_some(),
        "DeleteBegin must stage tx 77"
    );
    let seq_after_begin = wal.last_seq();
    let marker = crate::repl::RecordKind::DeleteCommitMarker {
        txid: 77,
        table: "cap".to_string(),
        schema_version,
        now_ns: 0,
        partitions: vec![meta],
    };
    let err = engine
        .log_and_apply_batch_locked(vec![crate::repl::RecordKind::Noop, marker])
        .expect_err("stale DeleteCommitMarker must fail");
    assert!(
        matches!(err, Error::SchemaChanged(_)),
        "expected SchemaChanged, got {err:?}"
    );
    assert!(
        engine.peek_delete_staging(77).is_none(),
        "marker rollback must drop staging"
    );
    assert_eq!(
        wal.last_seq(),
        seq_after_begin,
        "failed marker must be truncated"
    );
    assert!(
        state.apply_poison().is_none(),
        "leader poisoned after marker: {:?}",
        state.apply_poison()
    );

    drop(_lock);

    engine
        .execute("INSERT INTO cap VALUES ('2026-01-05 11:00:00', 'CCC', 3.0)")
        .expect("insert after rollback");
    assert_eq!(handle.physical_row_count_for_date(date).expect("rows"), 3);
}

/// CompressPartition replay after a lagged checkpoint: the record
/// must accept (a) the exact post-event layout, (b) the post-event
/// layout persisted over a raw generation flipped by a later
/// ALTER, and (c) an epoch already superseded by a later logged
/// layout event (a SEAL after the COMPRESS bumps epoch+1 over the
/// compressed generation, rewriting body_crc). A same-epoch
/// codec mismatch and an epoch ahead of the live layout are
/// genuinely different layouts and must still fence.
#[test]
fn compress_replay_accepts_applied_and_superseded_but_fences_mismatch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "compress-replay-test".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0), \
                 ('2026-01-06 09:00:00', 'AAA', 3.0)",
        )
        .expect("insert");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);

    let date = Date::new(2026, 1, 5).expect("date");
    let handle = engine.lookup_table("cap").expect("handle");
    let source_desc = handle
        .current_layout_desc_for_date(date)
        .expect("source layout");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("compress");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let post = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("post layout");
    assert_eq!(post.epoch, source_desc.epoch + 1, "compress bumps epoch");
    assert_ne!(post.codec_crc, 0, "compress sets codec_crc");

    let record =
        |expected_desc: crate::partition::LayoutDesc| crate::repl::RecordKind::CompressPartition {
            table: "cap".to_string(),
            date,
            source_desc,
            expected_desc,
            suite: crate::compress::SUITE_VERSION,
            plan_id: expected_desc.codec_crc,
        };

    // (a) Exact post-event replay over the compressed generation.
    engine
        .log_and_apply_locked(record(post))
        .expect("exact post-event replay must be idempotent");

    // (c) A later SEAL-after-COMPRESS bumped the epoch past the
    // record's expected epoch and rewrote body_crc with the
    // run-based derivation from the live generation (the healed
    // on-disk state a lagged-checkpoint restart replays
    // against): accept, do not fail-stop. This runs while the
    // live generation is still the compressed one, which is the
    // generation the seal heal derives from.
    let part_root = root.join("2026.01.05").join("cap");
    let storage = crate::partition::resolve_storage_dir(&part_root);
    let parted = crate::attributes::PartedIndex::load(&storage, "sym")
        .expect("parted load")
        .expect("parted present");
    let mut bumped = post;
    bumped.epoch += 1;
    bumped.body_crc = crate::partition::body_crc(
        parted.offsets(),
        &crate::partition::dictionary_strings(&part_root),
    );
    bumped
        .write_atomic(&part_root)
        .expect("write bumped layout");
    engine
        .log_and_apply_locked(record(post))
        .expect("superseded-epoch replay must be idempotent");
    // Restore the post-event descriptor for case (b).
    post.write_atomic(&part_root).expect("restore post layout");

    // (b) A later ALTER flips a rebuilt raw generation over the
    // compressed one (`.layout` still names the post-event
    // descriptor): replaying the compress record accepts it.
    engine
        .execute("ALTER TABLE cap ADD COLUMN zz SYMBOL DEFAULT 'ZZ1' NOT NULL")
        .expect("alter");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    engine
        .log_and_apply_locked(record(post))
        .expect("post-event layout over raw generation must replay");

    // Negative: same epoch as live, different codec_crc — a
    // genuinely different layout. Must fence loudly.
    let mut bad_codec = bumped;
    bad_codec.codec_crc ^= 1;
    let err = engine
        .log_and_apply_locked(record(bad_codec))
        .expect_err("same-epoch codec mismatch must fence");
    assert!(
        err.to_string().contains("CompressPartition"),
        "unexpected error: {err}"
    );

    // Negative: expected epoch ahead of the live layout — this
    // compress never applied here. Must fence loudly.
    let mut future = bumped;
    future.epoch += 1;
    let err = engine
        .log_and_apply_locked(record(future))
        .expect_err("epoch ahead of live layout must fence");
    assert!(
        err.to_string().contains("CompressPartition"),
        "unexpected error: {err}"
    );
}

/// Compressed-table fixture for the replay-fence tests below:
/// returns the tempdir, root, engine, partition date, and the
/// raw source / compressed post layout descriptors.
fn compress_replay_setup() -> (
    tempfile::TempDir,
    std::path::PathBuf,
    Arc<Engine>,
    Date,
    crate::partition::LayoutDesc,
    crate::partition::LayoutDesc,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "compress-replay-fence-test".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0), \
                 ('2026-01-06 09:00:00', 'AAA', 3.0)",
        )
        .expect("insert");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let date = Date::new(2026, 1, 5).expect("date");
    let source = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("source layout");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("compress");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let post = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("post layout");
    (dir, root, engine, date, source, post)
}

fn compress_replay_record(
    date: Date,
    source: crate::partition::LayoutDesc,
    expected: crate::partition::LayoutDesc,
) -> crate::repl::RecordKind {
    crate::repl::RecordKind::CompressPartition {
        table: "cap".to_string(),
        date,
        source_desc: source,
        expected_desc: expected,
        suite: crate::compress::SUITE_VERSION,
        plan_id: expected.codec_crc,
    }
}

fn compress_replay_write(root: &std::path::Path, desc: crate::partition::LayoutDesc) {
    desc.write_atomic(&root.join("2026.01.05").join("cap"))
        .expect("write layout");
}

/// Replay the FIRST CompressPartition record for `date` whose
/// expected_desc is `expected`, read back from the WAL at its
/// original seq (the crash-restart position: later records are
/// already in the WAL after it, which is exactly what the
/// supersession lookahead scans). Resets the persisted floor to
/// just before the record first, as a lagged checkpoint would
/// leave it.
fn replay_first_compress(
    engine: &Engine,
    date: Date,
    expected: crate::partition::LayoutDesc,
) -> Result<()> {
    let state = engine.replication().expect("repl state");
    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    fn matches(kind: &RecordKind, date: Date, expected: &crate::partition::LayoutDesc) -> bool {
        match kind {
            RecordKind::CompressPartition {
                date: d,
                expected_desc,
                ..
            } => *d == date && expected_desc == expected,
            RecordKind::Batch { entries } => entries.iter().any(|e| matches(e, date, expected)),
            _ => false,
        }
    }
    let mut found = None;
    for seq in 1..=last {
        let rec = wal.read_at(seq).expect("read").expect("record");
        if matches(&rec.kind, date, &expected) {
            found = Some(rec);
            break;
        }
    }
    let rec = found.expect("first compress record must be in the WAL");
    state
        .force_set_applied_persisted(rec.seq - 1)
        .expect("crash floor");
    engine.apply_log_record(&rec)
}

fn assert_compress_fences(
    engine: &Engine,
    date: Date,
    source: crate::partition::LayoutDesc,
    expected: crate::partition::LayoutDesc,
    what: &str,
) {
    let err = engine
        .log_and_apply_locked(compress_replay_record(date, source, expected))
        .expect_err(what);
    assert!(
        err.to_string().contains("CompressPartition"),
        "unexpected error for {what}: {err}"
    );
}

/// An epoch-ahead layout from a different codec/plan is not the
/// seal-heal supersession: replay must fence, not silently accept.
#[test]
fn compress_replay_fences_epoch_ahead_different_codec() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    let mut live = post;
    live.epoch += 1;
    live.codec_crc ^= 0x1234_5678;
    live.body_crc ^= 0xdead_beef;
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "different codec at epoch ahead must fence",
    );
}

/// A seal/vacuum rebuild that removed tombstones produces a
/// genuinely different body at a later epoch: replaying the
/// earlier compress record against it must fence.
#[test]
fn compress_replay_fences_seal_vacuum_tombstone_supersession() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    for sql in [
        "DELETE FROM cap WHERE px = 2.0",
        "VACUUM TABLE cap FOR DATE '2026-01-05'",
        "SEAL TABLE cap",
    ] {
        engine.execute(sql).expect("statement");
    }
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let mut live = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    if live.epoch <= post.epoch {
        live.epoch = post.epoch + 1;
    }
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "seal/vacuum tombstone supersession must fence",
    );
}

/// #197: COMPRESS, then ALTER (DROP/ADD rebuilds the generation
/// raw while root `.layout` still names the compress post-state),
/// then COMPRESS again publishes a new epoch with the new
/// schema's codec_crc. A lagged-checkpoint restart replays the
/// first CompressPartition against that final state: the sealed
/// body positions (`body_rows`/`parted_crc`) are unchanged and
/// the live codec_crc genuinely describes the live containers,
/// so the replay must accept it as superseded — and likewise
/// against the raw generation a further ALTER leaves behind.
#[test]
fn compress_replay_accepts_alter_recompress_supersession() {
    let (_dir, _root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap DROP COLUMN px")
        .expect("drop");
    crate::bg_seal::wait_all_settled(&_root);
    crate::bg_vacuum::wait_all_settled(&_root);
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("recompress after DROP");
    crate::bg_seal::wait_all_settled(&_root);
    crate::bg_vacuum::wait_all_settled(&_root);
    replay_first_compress(&engine, date, post).expect("alter+recompress supersession must replay");
    // Raw live generation after a further ALTER (root `.layout`
    // still names the second compress post-state).
    engine
        .execute("ALTER TABLE cap ADD COLUMN zz DOUBLE DEFAULT 1.5")
        .expect("add after recompress");
    crate::bg_seal::wait_all_settled(&_root);
    crate::bg_vacuum::wait_all_settled(&_root);
    replay_first_compress(&engine, date, post)
        .expect("alter-after-recompress raw supersession must replay");
}

/// #197 variant: a SEAL between the ALTER and the second COMPRESS
/// recomputes `body_crc` over the new schema, so the final
/// descriptor differs from the first compress post-state in
/// body_crc as well as codec_crc/epoch; rows/parted_crc still
/// pin the same sealed body and the codec is genuine.
#[test]
fn compress_replay_accepts_alter_seal_recompress_supersession() {
    let (_dir, _root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap DROP COLUMN px")
        .expect("drop");
    engine
        .execute("SEAL TABLE cap FOR DATE '2026-01-05'")
        .expect("seal after drop");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("recompress after seal");
    crate::bg_seal::wait_all_settled(&_root);
    crate::bg_vacuum::wait_all_settled(&_root);
    replay_first_compress(&engine, date, post)
        .expect("alter+seal+recompress supersession must replay");
}

/// Negative control for the ALTER-rebuild supersession pin: an
/// epoch-ahead descriptor whose codec_crc alone was flipped
/// (rows/parted/body unchanged) does not describe the live
/// containers and must still fence.
#[test]
fn compress_replay_fences_epoch_ahead_flipped_codec_only() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    let mut live = post;
    live.epoch += 1;
    live.codec_crc ^= 0x1234_5678;
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "flipped codec at epoch ahead must fence",
    );
}

/// #204 hole (a): on a compressed live generation the round-1
/// predicate ignored `body_crc` entirely (only the computed
/// codec was pinned), so flipping `body_crc` at epoch+1 over an
/// ALTER+recompress tree replayed cleanly. No later WAL record
/// explains the flipped descriptor: it must fence with the
/// original live-layout message.
#[test]
fn compress_replay_fences_flipped_body_crc_after_alter_recompress() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap DROP COLUMN px")
        .expect("drop");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("recompress after DROP");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let mut live = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    live.epoch += 1;
    live.body_crc ^= 0x0100_0000;
    compress_replay_write(&root, live);
    let err = replay_first_compress(&engine, date, post)
        .expect_err("flipped body_crc over recompress must fence");
    assert!(
        err.to_string().contains("live layout"),
        "expected the original live-layout fence, got: {err}"
    );
}

/// #204 hole (c): a bogus codec that open-time heal rewrites to
/// the genuine computed codec (bumping the epoch again) must not
/// become an accepted replay merely because the healed codec is
/// genuine. The healed descriptor (epoch past every later
/// CompressPartition record) is explained by no record: fence.
#[test]
fn compress_replay_fences_healed_bogus_codec_after_alter_recompress() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap DROP COLUMN px")
        .expect("drop");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("recompress after DROP");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let genuine = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    // Simulate the reviewer's tree + open heal: bogus codec at
    // epoch+1 is healed to (epoch+2, genuine codec, genuine body).
    let mut live = genuine;
    live.epoch += 2;
    compress_replay_write(&root, live);
    let err =
        replay_first_compress(&engine, date, post).expect_err("healed bogus codec must fence");
    assert!(
        err.to_string().contains("live layout"),
        "expected the original live-layout fence, got: {err}"
    );
}

/// #204 hole (b): on a raw live generation the round-1 predicate
/// accepted ANY `body_crc` at `epoch >= expected+2`. A v1-style
/// descriptor with an arbitrary body at epoch+3 over the raw
/// rebuild a further ALTER flipped in must fence.
#[test]
fn compress_replay_fences_arbitrary_body_raw_epoch_ahead() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap DROP COLUMN px")
        .expect("drop");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("recompress after DROP");
    engine
        .execute("ALTER TABLE cap ADD COLUMN zz DOUBLE DEFAULT 1.5")
        .expect("add after recompress");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let mut live = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    live.epoch = post.epoch + 3;
    live.body_crc = 0xfeed_face;
    live.codec_crc = 0;
    compress_replay_write(&root, live);
    let err = replay_first_compress(&engine, date, post)
        .expect_err("arbitrary raw body at epoch+3 must fence");
    assert!(
        err.to_string().contains("source layout"),
        "expected the original source-layout fence, got: {err}"
    );
}

/// #204 hole (a), isolated: epoch+1 with the genuine codec but a
/// flipped `body_crc` over the record's own compressed generation
/// (no later record exists). The legacy heal pin requires the
/// flipped body to be the run-based derivation; an arbitrary flip
/// is neither the expected content CRC nor the derivation: fence.
#[test]
fn compress_replay_fences_epoch_ahead_flipped_body_only() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    let mut live = post;
    live.epoch += 1;
    live.body_crc ^= 0x0100_0000;
    compress_replay_write(&root, live);
    let err = replay_first_compress(&engine, date, post)
        .expect_err("flipped body_crc at epoch ahead must fence");
    assert!(
        err.to_string().contains("CompressPartition"),
        "unexpected error: {err}"
    );
}

/// Regression: a crash after a delete/update commit's
/// tombstone files land but before its checkpoint persists `applied_seq`
/// leaves the persisted floor behind the COMPRESS-time
/// `ClosePartition`. Restart replay re-applies that close
/// against a tree already carrying the commit's tombstones: the
/// close's inline seal vacuum-filtered them into a new
/// generation, and the following `CompressPartition` replay
/// fail-stopped on the survivor shape. The close replay must
/// reproduce its first apply (no overlay was live then): flush
/// and mark closed only, leaving the compressed body for the
/// compress record's idempotent skip and the commit's positional
/// re-apply. Fails on the pre-fix tree at the compress record.
#[test]
fn close_replay_skips_seal_over_future_tombstones() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    // Plain DELETE/UPDATE commits stand in for the explicit-tx
    // TxDmlCommit of the field sequence: both are overlay commits
    // whose checkpoint is the only thing certifying the COMPRESS
    // seq, and both sides of the replay see the same records.
    engine
        .execute("DELETE FROM cap WHERE px = 2.0")
        .expect("delete");
    engine
        .execute("UPDATE cap SET px = px + 10.0 WHERE px = 1.0")
        .expect("update");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);

    let state = engine.replication().expect("repl state");
    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    fn find_close(kind: &RecordKind, date: Date) -> bool {
        match kind {
            RecordKind::ClosePartition { table, date: d } => table == "cap" && *d == date,
            RecordKind::Batch { entries } => entries.iter().any(|e| find_close(e, date)),
            _ => false,
        }
    }
    let mut close_seq = None;
    for seq in 1..=last {
        let rec = wal.read_at(seq).expect("read").expect("record");
        if find_close(&rec.kind, date) {
            close_seq = Some(seq);
            break;
        }
    }
    let close_seq = close_seq.expect("COMPRESS must log a ClosePartition");

    // Crash floor: the TxDmlCommit checkpoint never persisted.
    state
        .force_set_applied_persisted(close_seq - 1)
        .expect("crash floor");
    for seq in close_seq..=last {
        let rec = wal.read_at(seq).expect("read").expect("record");
        engine
            .apply_log_record(&rec)
            .unwrap_or_else(|e| panic!("replay of seq {seq} must succeed: {e}"));
    }
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);

    let handle = engine.lookup_table("cap").expect("handle");
    assert_eq!(
        handle.current_layout_desc_for_date(date).expect("layout"),
        post,
        "replay must not publish a survivor generation"
    );
    assert!(
        handle.is_closed(date),
        "close replay must still mark closed"
    );
    match engine
        .execute("SELECT px FROM cap ORDER BY ts")
        .expect("query")
    {
        crate::QueryResult::Rows(rs) => {
            let got: Vec<Option<String>> = rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten())
                .collect();
            assert_eq!(
                got,
                vec![Some("11".to_string()), Some("3".to_string())],
                "tombstone consumed once, update applied exactly once"
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

/// A second compress with different parameters (different codec
/// and parted table at epoch+1) does not justify replaying the
/// first compress record: it must fence.
#[test]
fn compress_replay_fences_epoch_ahead_other_params() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    let mut live = post;
    live.epoch += 1;
    live.codec_crc = post.codec_crc.wrapping_add(7);
    live.body_crc ^= 0x0f0f_0f0f;
    live.parted_crc ^= 0x0000_00ff;
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "other-params epoch-ahead layout must fence",
    );
}

/// An ALTER between propose and replay rebuilds a raw generation
/// with a different body: replaying the compress record against
/// that layout must fence.
#[test]
fn compress_replay_fences_alter_superseded_layout() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap ADD COLUMN zz SYMBOL DEFAULT 'ZZ1' NOT NULL")
        .expect("alter");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let mut live = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    if live.epoch <= post.epoch {
        live.epoch = post.epoch + 1;
    }
    live.body_crc ^= 0x5a5a_5a5a;
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "ALTER-superseded layout must fence",
    );
}

/// Two-table fixture for the #207 foreign-generation tests:
/// both tables run SEAL(by COMPRESS close) -> COMPRESS -> ALTER
/// DROP px -> COMPRESS on 2026-01-05. Table `u`'s symbols (or,
/// with `same_syms`, its `i` values) differ from `t`'s. Returns
/// the tempdir guard, root, engine, date, and `t`'s first
/// compress post-state descriptor.
fn compress_replay_setup_two_tables(
    same_syms: bool,
) -> (
    tempfile::TempDir,
    std::path::PathBuf,
    Arc<Engine>,
    Date,
    crate::partition::LayoutDesc,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "compress-replay-207-test".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    let date = Date::new(2026, 1, 5).expect("date");
    let mut t_post = crate::partition::LayoutDesc::default();
    for (tbl, sym_a, sym_b, ival) in [
        ("t", "AAA", "BBB", 10),
        (
            "u",
            if same_syms { "AAA" } else { "CCC" },
            if same_syms { "BBB" } else { "DDD" },
            if same_syms { 99 } else { 10 },
        ),
    ] {
        engine
            .execute(&format!(
                "CREATE TABLE {tbl} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, i INT) CLUSTER BY (sym)"
            ))
            .expect("create");
        engine
            .execute(&format!(
                "INSERT INTO {tbl} VALUES \
                     ('2026-01-05 09:00:00', '{sym_a}', 1.0, {ival}), \
                     ('2026-01-05 10:00:00', '{sym_b}', 2.0, {}), \
                     ('2026-01-06 09:00:00', '{sym_a}', 3.0, {ival})",
                ival + 10
            ))
            .expect("insert");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        engine
            .execute(&format!("COMPRESS TABLE {tbl} FOR DATE '2026-01-05'"))
            .expect("compress");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        if tbl == "t" {
            t_post = engine
                .lookup_table("t")
                .expect("handle t")
                .current_layout_desc_for_date(date)
                .expect("t post layout");
        }
        engine
            .execute(&format!("ALTER TABLE {tbl} DROP COLUMN px"))
            .expect("drop px");
        engine
            .execute(&format!("COMPRESS TABLE {tbl} FOR DATE '2026-01-05'"))
            .expect("recompress");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
    }
    (dir, root, engine, date, t_post)
}

/// Replay table `t`'s first CompressPartition record (expected
/// descriptor `expected`) at its original WAL seq.
fn replay_first_compress_t(
    engine: &Engine,
    date: Date,
    expected: crate::partition::LayoutDesc,
) -> Result<()> {
    let state = engine.replication().expect("repl state");
    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    let mut found = None;
    for seq in 1..=last {
        let rec = wal.read_at(seq).expect("read").expect("record");
        let m = matches!(
            &rec.kind,
            RecordKind::CompressPartition { table, date: d, expected_desc, .. }
            if table == "t" && *d == date && expected_desc == &expected
        );
        if m {
            found = Some(rec);
            break;
        }
    }
    let rec = found.expect("t first compress record must be in the WAL");
    state
        .force_set_applied_persisted(rec.seq - 1)
        .expect("crash floor");
    engine.apply_log_record(&rec)
}

/// Copy every file of `u`'s live generation over `t`'s live
/// generation in the two-table fixture (the #207 partial-restore
/// shape: column files + genuine `.checksums` + manifest, no
/// forgery, `t`'s root `.layout` untouched).
fn swap_u_generation_into_t(root: &std::path::Path) {
    for tbl in ["t", "u"] {
        let _ = tbl;
    }
    let pt = root.join("2026.01.05").join("t");
    let pu = root.join("2026.01.05").join("u");
    let gt = pt.join(
        std::fs::read_to_string(pt.join("CURRENT"))
            .expect("t CURRENT")
            .trim(),
    );
    let gu = pu.join(
        std::fs::read_to_string(pu.join("CURRENT"))
            .expect("u CURRENT")
            .trim(),
    );
    for entry in std::fs::read_dir(&gu).expect("u gen") {
        let entry = entry.expect("u entry");
        if entry.file_type().expect("file type").is_file() {
            std::fs::copy(entry.path(), gt.join(entry.file_name())).expect("copy file");
        }
    }
}

/// #207 (deterministic): the genuine two-table tree replays
/// (positive control), but after `u`'s whole live generation is
/// copied over `t`'s — same schemas, different symbols, no
/// forged checksum — replaying `t`'s first CompressPartition
/// must fence with the original live-layout message instead of
/// serving `u`'s rows under `t`.
#[test]
fn compress_replay_fences_foreign_generation_swap_207() {
    let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(false);
    replay_first_compress_t(&engine, date, t_post)
        .expect("genuine supersession must replay (positive control)");
    swap_u_generation_into_t(&root);
    let err = replay_first_compress_t(&engine, date, t_post)
        .expect_err("foreign generation swap must fence");
    assert!(
        err.to_string().contains("live layout"),
        "expected the original live-layout fence, got: {err}"
    );
}

/// #207 stronger variant: `u` shares `t`'s symbols and row
/// structure (identical `.parted` offsets and manifest) and
/// differs only in `i` values, so the parted pin alone cannot
/// refuse it — the seal-body content pin must.
#[test]
fn compress_replay_fences_foreign_same_parted_swap_207() {
    let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(true);
    replay_first_compress_t(&engine, date, t_post)
        .expect("genuine supersession must replay (positive control)");
    swap_u_generation_into_t(&root);
    let err = replay_first_compress_t(&engine, date, t_post)
        .expect_err("same-parted foreign generation must fence");
    assert!(
        err.to_string().contains("live layout"),
        "expected the original live-layout fence, got: {err}"
    );
}

/// Residual (b) decision (#207): deleting the all-Raw
/// `.compression` manifest from the recompress generation is
/// accepted only when the content pin proves the remaining
/// bytes are exactly the sealed body the log describes; flip
/// one surviving column byte and the same shape fences.
#[test]
fn compress_replay_missing_manifest_accepted_only_when_content_proven_207b() {
    let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(false);
    let pt = root.join("2026.01.05").join("t");
    let gt = pt.join(
        std::fs::read_to_string(pt.join("CURRENT"))
            .expect("CURRENT")
            .trim(),
    );
    std::fs::remove_file(gt.join(".compression")).expect("delete manifest");
    replay_first_compress_t(&engine, date, t_post)
        .expect("content-proven missing-manifest shape must replay");
    // Flip one byte of a surviving column: bytes no longer
    // proven, same shape must now fence.
    let i_path = gt.join("i");
    let mut bytes = std::fs::read(&i_path).expect("read i");
    bytes[0] ^= 0xff;
    std::fs::write(&i_path, &bytes).expect("flip i");
    let err = replay_first_compress_t(&engine, date, t_post)
        .expect_err("byte-flipped missing-manifest shape must fence");
    assert!(
        err.to_string().contains("CompressPartition"),
        "expected a CompressPartition fence, got: {err}"
    );
}

/// #413/#397 Step 1b: a checkpoint between generation publish
/// and WAL proof must not turn the compress fence into a
/// checksum mismatch. With the `.compression` manifest deleted
/// and one surviving column byte flipped (bytes no longer
/// proven), a checkpoint runs first; the compress replay must
/// still fence as `CompressPartition` (never accepted, never a
/// sidecar/manifest-blessed pass). N=1 case examined.
#[test]
fn checkpoint_between_compress_publish_and_proof_still_fences_413() {
    let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(false);
    let pt = root.join("2026.01.05").join("t");
    let gt = pt.join(
        std::fs::read_to_string(pt.join("CURRENT"))
            .expect("CURRENT")
            .trim(),
    );
    std::fs::remove_file(gt.join(".compression")).expect("delete manifest");
    let i_path = gt.join("i");
    let mut bytes = std::fs::read(&i_path).expect("read i");
    bytes[0] ^= 0xff;
    std::fs::write(&i_path, &bytes).expect("flip i");
    // The checkpoint under test: whatever it decides about the
    // flipped bytes (refuse on prefix verify, or skip the
    // generation-change partition), it must not bless them past
    // the fence below.
    let ckpt = engine.checkpoint_applied();
    eprintln!("413: checkpoint between publish and proof outcome: {ckpt:?}");
    let err = replay_first_compress_t(&engine, date, t_post)
        .expect_err("byte-flipped missing-manifest shape must fence after checkpoint");
    assert!(
        err.to_string().contains("CompressPartition"),
        "expected a CompressPartition fence, got: {err}"
    );
    eprintln!("413: checkpoint-does-not-bless case examined: N=1");
}

/// Positive control: the genuine seal-heal supersession — the
/// descriptor a seal over the compressed generation derives from
/// the live generation (epoch+1, same codec/parted/rows, body_crc
/// replaced by the run-based derivation) — still replays.
#[test]
fn compress_replay_accepts_seal_heal_superseded_layout() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    let part_root = root.join("2026.01.05").join("cap");
    let storage = crate::partition::resolve_storage_dir(&part_root);
    let parted = crate::attributes::PartedIndex::load(&storage, "sym")
        .expect("parted load")
        .expect("parted present");
    let run_body_crc = crate::partition::body_crc(
        parted.offsets(),
        &crate::partition::dictionary_strings(&part_root),
    );
    let mut healed = post;
    healed.epoch += 1;
    healed.body_crc = run_body_crc;
    compress_replay_write(&root, healed);
    engine
        .log_and_apply_locked(compress_replay_record(date, source, post))
        .expect("seal-heal superseded replay must be idempotent");
    // A second seal heals the same generation again at epoch+2
    // with the same derived body: still the heal's output.
    let mut healed2 = healed;
    healed2.epoch += 1;
    compress_replay_write(&root, healed2);
    engine
        .log_and_apply_locked(compress_replay_record(date, source, post))
        .expect("twice-healed superseded replay must be idempotent");
    // Later compress cycles over the same body re-publish the
    // identical codec/parted/content body at a much higher
    // epoch: still the same layout identity, still replayable.
    let mut republished = post;
    republished.epoch += 5;
    compress_replay_write(&root, republished);
    engine
        .log_and_apply_locked(compress_replay_record(date, source, post))
        .expect("multi-epoch republished-body replay must be idempotent");
}

/// Later raw publishes (seals over a raw generation) advance the
/// epoch while preserving the recorded source body identity —
/// same rows, parted/body CRCs and codec(0), only the epoch
/// moved. Replaying the compress record against that layout is
/// justified supersession, not a different body: accept.
#[test]
fn compress_replay_accepts_raw_supersession_preserving_source_body() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "compress-replay-raw-test".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0), \
                 ('2026-01-06 09:00:00', 'AAA', 3.0)",
        )
        .expect("insert");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let date = Date::new(2026, 1, 5).expect("date");
    engine
        .close_partition("cap", date)
        .expect("close partition");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let source = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("source layout");
    let mut post = source;
    post.epoch += 1;
    post.codec_crc = 0x0bad_5eed;
    // The persisted descriptor is the recorded source body at a
    // later epoch (raw seal publishes advanced only the epoch
    // counter), over the still-raw live generation.
    let mut live = source;
    live.epoch = post.epoch + 2;
    compress_replay_write(&root, live);
    engine
        .log_and_apply_locked(compress_replay_record(date, source, post))
        .expect("raw supersession preserving the source body must replay");
}

/// Differential test for the batched overlay scan: the chunked
/// `overlay_commit_after_seq` must decide exactly as the old
/// per-record `read_at` loop on every random WAL shape, including
/// empty ranges, boundary `record_seq` values, nested batches,
/// torn tails (garbage appended past the last indexed frame,
/// ignored by both) and a CRC-damaged early frame (both skip it
/// and still find a later match; the batched read refuses the
/// chunk and the scan falls back per-record there).
#[test]
fn overlay_scan_matches_per_record_loop_on_random_wals() {
    use crate::repl::log::{Wal, WalConfig, WalSync};
    use std::io::{Seek, SeekFrom, Write};

    fn old_overlay(wal: &Wal, table: &str, txids: &[u64], record_seq: u64) -> bool {
        (record_seq + 1..=wal.last_seq()).any(|seq| {
            wal.read_at(seq)
                .ok()
                .flatten()
                .is_some_and(|r| overlay_commits_txid(&r.kind, table, txids))
        })
    }
    // xorshift64*: deterministic shapes, no external crates.
    let mut rng: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next = move || {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        rng.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };
    let tables = ["cap", "other"];
    let kind_for = |r: u64, txids: &[u64]| {
        let txid = txids[(r >> 8) as usize % txids.len()];
        let table = tables[(r >> 16) as usize % tables.len()].to_string();
        let other = txids[(r >> 24) as usize % txids.len()];
        match r % 8 {
            0 => RecordKind::Noop,
            1 => RecordKind::TxAbort { txid },
            2 => RecordKind::SeqAlloc {
                seq_id: 1,
                high_water: r as i64,
            },
            3 => RecordKind::TxCommit {
                txid,
                table,
                schema_version: 1,
                partitions: Vec::new(),
            },
            4 => RecordKind::DeleteCommit {
                txid,
                table: table.clone(),
                schema_version: 1,
                now_ns: 0,
                partitions: vec![DeletePartitionCommit {
                    date: Date::new(2026, 1, 5).expect("date"),
                    layout: crate::partition::LayoutDesc {
                        epoch: 1,
                        body_rows: 8,
                        parted_crc: 0,
                        body_crc: 0,
                        codec_crc: 0,
                    },
                    snapshot_end: 8,
                    deleted_count: 1,
                    bitmap: vec![0b0000_0010],
                }],
            },
            5 => RecordKind::Batch {
                entries: vec![
                    RecordKind::Noop,
                    RecordKind::DeleteCommitMarker {
                        txid: other,
                        table: table.clone(),
                        schema_version: 1,
                        now_ns: 0,
                        partitions: vec![crate::repl::record::DeletePartitionMeta {
                            date: Date::new(2026, 1, 5).expect("date"),
                            layout: crate::partition::LayoutDesc {
                                epoch: 1,
                                body_rows: 8,
                                parted_crc: 0,
                                body_crc: 0,
                                codec_crc: 0,
                            },
                            snapshot_end: 8,
                            deleted_count: 1,
                            bitmap_len: 1,
                        }],
                    },
                ],
            },
            6 => RecordKind::UpdateCommit {
                txid,
                table,
                schema_version: 1,
                now_ns: 0,
                partitions: vec![UpdatePartitionCommit {
                    date: Date::new(2026, 1, 5).expect("date"),
                    layout: crate::partition::LayoutDesc {
                        epoch: 1,
                        body_rows: 8,
                        parted_crc: 0,
                        body_crc: 0,
                        codec_crc: 0,
                    },
                    snapshot_end: 8,
                    patches: vec![crate::repl::record::UpdateColumnPatch {
                        column: "px".to_string(),
                        positions: vec![0],
                        values: ColumnData::Long(vec![1]),
                    }],
                }],
            },
            _ => RecordKind::TxCommit {
                txid: other,
                table: tables[(r >> 32) as usize % tables.len()].to_string(),
                schema_version: 1,
                partitions: Vec::new(),
            },
        }
    };
    let pool = [11_u64, 22, 33];
    let mut cases = 0_usize;
    for _case in 0..2000 {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 2048,
                sync: WalSync::None,
            },
        )
        .expect("open wal");
        let len = (next() % 24) as usize;
        for _ in 0..len {
            wal.append(kind_for(next(), &pool), 1).expect("append");
        }
        let table = tables[(next() % 2) as usize];
        let txids: Vec<u64> = pool.iter().copied().filter(|_| next() % 2 == 0).collect();
        let record_seq = next() % (len as u64 + 3);
        let want = old_overlay(&wal, table, &txids, record_seq);
        let got = overlay_commit_after_seq(&wal, table, &txids, record_seq);
        assert_eq!(
            got, want,
            "case {cases}: len={len} table={table} txids={txids:?} record_seq={record_seq}"
        );
        cases += 1;
        wal.close().expect("close");
    }
    // Torn tail: garbage past the last indexed frame is ignored
    // by both scans; a match before it is still found.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::None,
            },
        )
        .expect("open wal");
        for i in 0..5 {
            let kind = if i == 4 {
                RecordKind::TxCommit {
                    txid: 77,
                    table: "cap".to_string(),
                    schema_version: 1,
                    partitions: Vec::new(),
                }
            } else {
                RecordKind::Noop
            };
            wal.append(kind, 1).expect("append");
        }
        let seg = std::fs::read_dir(dir.path())
            .expect("list")
            .flatten()
            .map(|e| e.path())
            .find(|p| p.extension().is_some_and(|x| x == "seg"))
            .expect("segment");
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&seg)
            .expect("open seg");
        f.write_all(b"\xff\x00garbage-torn-tail-not-a-frame")
            .expect("write garbage");
        drop(f);
        for record_seq in [0_u64, 3, 4, 5, 99] {
            let want = old_overlay(&wal, "cap", &[77], record_seq);
            let got = overlay_commit_after_seq(&wal, "cap", &[77], record_seq);
            assert_eq!(got, want, "torn tail record_seq={record_seq}");
            cases += 1;
        }
        wal.close().expect("close");
    }
    // CRC-damaged early frame: both scans skip the damaged
    // record and still find the later match.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::None,
            },
        )
        .expect("open wal");
        wal.append(RecordKind::Noop, 1).expect("append");
        wal.append(
            RecordKind::TxCommit {
                txid: 88,
                table: "cap".to_string(),
                schema_version: 1,
                partitions: Vec::new(),
            },
            1,
        )
        .expect("append");
        wal.append(RecordKind::Noop, 1).expect("append");
        let seg = std::fs::read_dir(dir.path())
            .expect("list")
            .flatten()
            .map(|e| e.path())
            .find(|p| p.extension().is_some_and(|x| x == "seg"))
            .expect("segment");
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&seg)
            .expect("open seg");
        f.seek(SeekFrom::Start(10)).expect("seek");
        let mut byte = [0_u8; 1];
        std::io::Read::read_exact(&mut f, &mut byte).expect("read byte");
        byte[0] ^= 0xff;
        f.seek(SeekFrom::Start(10)).expect("seek back");
        f.write_all(&byte).expect("flip byte");
        drop(f);
        let want = old_overlay(&wal, "cap", &[88], 0);
        let got = overlay_commit_after_seq(&wal, "cap", &[88], 0);
        assert_eq!(got, want, "crc-damaged early frame");
        assert!(got, "later match must be found past the damage");
        cases += 1;
        wal.close().expect("close");
    }
    assert!(cases >= 2000, "differential cases examined: {cases}");
    eprintln!("overlay differential cases examined: {cases}");
}

/// Regression for the rewound-watermark DELETE+DDL shape: after
/// COMPRESS, a DELETE tombstone and an ALTER land on disk; a
/// restart replay rewound behind the COMPRESS-time close then
/// re-applies `ClosePartition` (no-seal: future overlay) and
/// `CompressPartition` against a tree whose local compress
/// preflight now refuses (live tombstone / schema past the
/// manifest). The live descriptor is still exactly the record's
/// post-state, so the compress replay must accept it idempotently
/// instead of fail-stopping the node.
#[test]
fn close_replay_with_future_delete_and_alter_replays_compress() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("DELETE FROM cap WHERE px = 2.0")
        .expect("delete");
    engine
        .execute("ALTER TABLE cap ADD COLUMN extra LONG")
        .expect("alter");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let handle = engine.lookup_table("cap").expect("handle");
    // The ALTER flip can still be landing when the settle waits
    // return under suite load: wait until the live descriptor is
    // stable at the compressed post-state (three equal reads)
    // before fixing the replay fixture, so the replay below
    // starts from a quiesced tree.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut stable_reads = 0_u32;
    let live_before = loop {
        let desc = handle
            .current_layout_desc_for_date(date)
            .expect("live layout before replay");
        if desc == post {
            stable_reads += 1;
            if stable_reads >= 3 {
                break desc;
            }
        } else {
            stable_reads = 0;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "live layout never settled at the compressed post-state: {desc:?} vs {post:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(
        live_before, post,
        "fixture: ALTER must leave the compressed descriptor intact"
    );

    let state = engine.replication().expect("repl state");
    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    fn find_kind(kind: &RecordKind, date: Date, want_compress: bool) -> bool {
        match kind {
            RecordKind::ClosePartition { table, date: d } => {
                !want_compress && table == "cap" && *d == date
            }
            RecordKind::CompressPartition { table, date: d, .. } => {
                want_compress && table == "cap" && *d == date
            }
            RecordKind::Batch { entries } => {
                entries.iter().any(|e| find_kind(e, date, want_compress))
            }
            _ => false,
        }
    }
    let (mut close_seq, mut compress_seq) = (None, None);
    for seq in 1..=last {
        let rec = wal.read_at(seq).expect("read").expect("record");
        if close_seq.is_none() && find_kind(&rec.kind, date, false) {
            close_seq = Some(seq);
        }
        if compress_seq.is_none() && find_kind(&rec.kind, date, true) {
            compress_seq = Some(seq);
        }
    }
    let close_seq = close_seq.expect("COMPRESS must log a ClosePartition");
    let compress_seq = compress_seq.expect("COMPRESS must log CompressPartition");

    state
        .force_set_applied_persisted(close_seq - 1)
        .expect("rewound floor");
    for seq in close_seq..=compress_seq {
        let rec = wal.read_at(seq).expect("read").expect("record");
        engine.apply_log_record(&rec).unwrap_or_else(|e| {
            panic!(
                "replay of seq {seq} must succeed: {e}; live layout then: {:?}",
                engine
                    .lookup_table("cap")
                    .expect("handle")
                    .current_layout_desc_for_date(date)
            )
        });
    }
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);

    let handle = engine.lookup_table("cap").expect("handle");
    assert_eq!(
        handle.current_layout_desc_for_date(date).expect("layout"),
        post,
        "replay must leave the compressed post-state untouched"
    );
    match engine
        .execute("SELECT px FROM cap ORDER BY ts")
        .expect("query")
    {
        crate::QueryResult::Rows(rs) => {
            let got: Vec<Option<String>> = rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten())
                .collect();
            assert_eq!(
                got,
                vec![Some("1".to_string()), Some("3".to_string())],
                "tombstone consumed once by the positional replay"
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

/// Negative companion: the same future DELETE+ALTER shape but
/// with a live descriptor that is NOT the compress record's
/// post-state must still fence, not silently accept.
#[test]
fn compress_replay_fences_future_alter_with_mismatched_layout() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    engine
        .execute("DELETE FROM cap WHERE px = 2.0")
        .expect("delete");
    engine
        .execute("ALTER TABLE cap ADD COLUMN extra LONG")
        .expect("alter");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let mut live = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    live.body_crc ^= 0x0bad_f00d;
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "mismatched layout over future DELETE+ALTER must fence",
    );
}

/// #366 mechanism (apply): applying a root-wide-barrier record
/// (`CreateTable` — DDL stays in the else branch after #404 F3)
/// whose pre-apply settle snapshot contains seal A must complete
/// while seal B — scheduled directly after the snapshot was
/// gathered and held at publish — is still parked. Apply is
/// serial, so B belongs to a later log position than the record
/// being applied; waiting for the snapshot set in full preserves
/// log-order determinism without letting B's stream freeze the
/// apply thread. On the pre-fix code the else branch re-gathers B
/// in `wait_all_settled` and the apply wedges behind the held B.
/// (The record was a `SealPartition` before #404 F3 moved seal
/// records to the partition-targeted barrier, whose wait does not
/// take this gather snapshot; the targeted class is pinned by
/// `tests/intent_404.rs`.)
/// N=1 record examined; exact row/seal state asserted after the
/// stream is released.
#[test]
fn apply_else_branch_snapshot_ignores_later_held_seal_366() {
    use std::sync::mpsc;
    use std::time::Duration;
    let _serial = crate::bg_seal::serial366_lock();

    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            node_id: "a366".into(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("open"),
    );
    engine
        .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    // Descending seeding: day11 first, then day10 (no rollover seals).
    engine
        .execute(
            "INSERT INTO t VALUES (201,'2026-12-11T10:00:00','MSFT',2.0),\
                 (202,'2026-12-11T10:00:01','MSFT',3.0)",
        )
        .expect("day11");
    engine
        .execute(
            "INSERT INTO t VALUES (101,'2026-12-10T10:00:00','AAPL',1.0),\
                 (102,'2026-12-10T10:00:01','AAPL',1.5)",
        )
        .expect("day10");
    let handle = engine.lookup_table("t").expect("handle");
    let d10 = crate::types::Date::new(2026, 12, 10).expect("d10");
    let d11 = crate::types::Date::new(2026, 12, 11).expect("d11");
    let part10 = root.join("2026.12.10").join("t");
    let part11 = root.join("2026.12.11").join("t");
    let wal = state.wal().expect("wal");
    let record = wal
        .append_no_wait(
            RecordKind::CreateTable {
                name: "u366".to_string(),
                schema: vec![
                    crate::types::ColumnDef::new("id", crate::types::ColumnType::Long)
                        .expect("id col"),
                ],
                cluster_by: None,
                primary_key: vec![],
            },
            1,
        )
        .expect("append create record");

    // Park seal A (day10) before build.
    crate::bg_seal::set_pause_for_root(1, Some(&part10));
    crate::bg_seal::schedule_handle_auto(Arc::clone(&handle), d10).expect("schedule seal A");
    assert!(
        crate::bg_seal::wait_pause(1, Duration::from_secs(15)),
        "seal A never parked"
    );
    // Arm the gather park, then start the apply: its snapshot
    // gather contains {A} and parks inside the checkpoint.
    crate::bg_seal::set_gather_park_for_root(Some(&root));
    let (tx, rx) = mpsc::channel::<String>();
    let eng = Arc::clone(&engine);
    let rec = record.clone();
    let applier = std::thread::spawn(move || {
        let out = match eng.apply_log_record(&rec) {
            Ok(()) => "ok".to_string(),
            Err(e) => format!("err:{e}"),
        };
        let _ = tx.send(out);
    });
    let gathered = crate::bg_seal::wait_gather_park(Duration::from_secs(20));
    // Schedule seal B (day11) after the snapshot; B queues behind
    // the parked A on the single bg-seal worker and parks held at
    // publish once A is released. Collect flags first and release
    // everything before asserting.
    crate::bg_seal::set_hold_stream_for_root(true, Some(&part11));
    crate::bg_seal::schedule_handle_auto(Arc::clone(&handle), d11).expect("schedule seal B");
    // Release gather (snapshot = {A}) and A: A publishes, then B
    // builds and parks held at publish.
    crate::bg_seal::release_gather_park();
    crate::bg_seal::release_pause();
    let b_parked = crate::bg_seal::wait_pause(3, Duration::from_secs(20));
    // Apply must complete while B is still held.
    let first = rx.recv_timeout(Duration::from_secs(6)).ok();
    crate::bg_seal::set_hold_stream_for_root(false, Some(&part11));
    crate::bg_seal::release_pause();
    assert!(
        gathered,
        "apply settle snapshot gather never reached (N=1 record)"
    );
    assert!(b_parked, "seal B never parked at publish");
    assert!(applier.join().is_ok(), "apply thread panicked");
    assert!(
        first.is_some(),
        "apply blocked behind held seal B scheduled after its \
             snapshot (#366 unbounded re-gather; N=1 record)"
    );
    assert_eq!(first.expect("checked above"), "ok");
    engine
        .lookup_table("u366")
        .expect("the applied CreateTable record must land");
    assert!(
        crate::bg_seal::wait_for_seal(&part11, d11, Duration::from_secs(20)),
        "seal B never settled after release"
    );
    assert!(
        crate::bg_seal::wait_for_seal(&part10, d10, Duration::from_secs(20)),
        "seal A never settled"
    );
    let total = match engine.execute("SELECT COUNT(*) FROM t").expect("count") {
        crate::QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(crate::Value::Long(n)) => *n,
            other => panic!("count shape: {other:?}"),
        },
        other => panic!("count result: {other:?}"),
    };
    println!("REPL366_APPLY total={total} N=1");
    assert_eq!(total, 4, "all rows intact after snapshot apply");
}

/// #498 (rehearsal2-316 kill9-follower104): a `SealPartition`
/// publish for a TIERED (warm) partition is still queued when a
/// checkpoint certifies the tree. The seal-watermark clamp must
/// hold `seal_synced_seq` below the seal record until the publish
/// lands; otherwise a kill-9 + restart replays the seal record as
/// already-published (`is_on_disk` against the seal floor), the
/// publish is lost for good, and the first post-seal Append
/// (`start_row` fenced against the sealed layout on the leader)
/// diverges against this node's pre-seal layout and failed-stops
/// the Raft SM. The clamp registration resolved the owning
/// replication state by engine-root prefix only, which a warm
/// tier root (a sibling of the data root) never matches; the
/// publish was parked deterministically at the bg-seal pause
/// point so the checkpoint races nothing.
#[test]
fn tiered_seal_publish_clamps_seal_watermark_498() {
    use crate::{ColumnData, ColumnDef, ColumnType};

    let _serial = crate::bg_seal::serial366_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let warm = dir.path().join("warm");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::create_dir_all(&warm).expect("warm");
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "div498-tier-seal".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                tiers: vec![("warm".to_string(), warm.clone())],
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts col"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("sym col"),
        ColumnDef::new("px", ColumnType::Float).expect("px col"),
    ];
    let wal = state.wal().expect("wal");
    let create = wal
        .append_no_wait(
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: schema.clone(),
                cluster_by: Some("sym".to_string()),
                primary_key: Vec::new(),
            },
            1,
        )
        .expect("append create");
    engine.apply_log_record(&create).expect("apply create");
    let append = |start_row: u64, syms: Vec<&str>, base: i64| {
        let n = syms.len() as i64;
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row,
            columns: vec![
                ColumnData::Timestamp((0..n).map(|i| base + i).collect()),
                ColumnData::SymbolStr(
                    syms.into_iter().map(|s| Some(s.to_string())).collect(),
                ),
                ColumnData::Float((0..n).map(|i| (base + i) as f64).collect()),
            ],
        }
    };
    for rec in [
        wal.append_no_wait(append(0, vec!["AAA", "BBB", "AAA"], 100), 1)
            .expect("append 1"),
        wal.append_no_wait(append(3, vec!["BBB"], 200), 1)
            .expect("append 2"),
    ] {
        engine.apply_log_record(&rec).expect("apply append");
    }
    let handle = engine.lookup_table("trades").expect("handle");
    assert_eq!(handle.physical_row_count_for_date(date).expect("rows"), 4);

    // Move the partition to the warm tier (sibling of the data
    // root) BEFORE the seal record, exactly as in the incident.
    let tiers = engine.tier_registry().expect("tier registry");
    tiers
        .move_date(
            date,
            "warm",
            crate::tiering::MoveOptions {
                rate_bytes_per_sec: 0,
                pin_wait: Duration::from_millis(300),
                finalize_check: None,
            },
        )
        .expect("tier move to warm");
    let warm_part = warm.join("2026.12.11").join("trades");
    assert!(
        warm_part.join(".schema").exists(),
        "partition must live under the warm root after the move"
    );

    // Park the seal publish (bg-seal pause point 3 = before
    // publish), then apply the seal record: the job is queued and
    // parked with its publish NOT landed.
    crate::bg_seal::set_pause_for_root_skipping(3, Some(&warm_part), 0);
    let seal_rec = wal
        .append_no_wait(
            RecordKind::SealPartition {
                table: "trades".to_string(),
                date,
                target_rows: Some(4),
                expected_epoch: Some(1),
            },
            1,
        )
        .expect("append seal");
    let seal_seq = seal_rec.seq;
    engine.apply_log_record(&seal_rec).expect("apply seal");
    assert!(
        crate::bg_seal::wait_pause(3, Duration::from_secs(30)),
        "seal publish must park at the pause point"
    );

    // A checkpoint now must NOT certify the seal record: the
    // watermark stays below it while the publish is queued.
    engine.checkpoint_applied().expect("checkpoint");
    assert!(
        state.persisted_seal_synced_seq() < seal_seq,
        "seal_synced_seq {} must stay below the unpublished seal record {} (#498)",
        state.persisted_seal_synced_seq(),
        seal_seq
    );

    // Release the publish; it lands the sealed generation.
    crate::bg_seal::release_pause();
    crate::bg_seal::wait_all_settled(&root);
    let layout = handle
        .current_layout_desc_for_date(date)
        .expect("layout after seal");
    assert_eq!(layout.epoch, 1, "seal publish must land at epoch 1");
    assert_eq!(layout.body_rows, 4, "sealed body covers all rows");

    // Now certification may pass the seal record.
    engine.checkpoint_applied().expect("checkpoint after seal");
    assert!(
        state.persisted_seal_synced_seq() >= seal_seq,
        "published seal record must certify (seal_synced={} seal_seq={seal_seq})",
        state.persisted_seal_synced_seq()
    );

    // The first post-seal Append (start_row fenced against the
    // sealed layout, as the leader logs it) applies cleanly —
    // no divergent-overlap failure.
    let post = wal
        .append_no_wait(append(4, vec!["AAA"], 300), 1)
        .expect("append post-seal");
    engine
        .apply_log_record(&post)
        .expect("post-seal append must apply cleanly (#498)");
    assert_eq!(handle.physical_row_count_for_date(date).expect("rows"), 5);
    eprintln!("tier498: N=1 tiered seal clamp + post-seal append");
}

// ---- #495 round 2: boot seeding from durable evidence -----------

fn boot495_open(
    root: &std::path::Path,
    tier: &std::path::Path,
) -> (Arc<Engine>, Arc<ReplState>) {
    use crate::repl::state::{ReplConfig, ReplMode};
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "boot495-unit".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let engine = Arc::new(
        Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                tiers: vec![("cold".to_string(), tier.to_path_buf())],
                ..Default::default()
        },
        )
        .expect("engine"),
    );
    (engine, state)
}

fn boot495_drain(state: &ReplState) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !state.checkpoint_in_flight_for_test(),
        "detached checkpoint worker did not drain within 60s"
    );
}

/// Two tables x two dates, 2026-12-11 tier-moved to cold, then a
/// synchronous checkpoint certifying all four live partitions.
fn boot495_setup(root: &std::path::Path, tier: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
    let (engine, state) = boot495_open(root, tier);
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, tag TEXT)")
        .expect("create trades");
    engine
        .execute("CREATE TABLE quotes (ts TIMESTAMP, px DOUBLE)")
        .expect("create quotes");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11T10:00:00','AAA',1.5,'x'), \
             ('2026-12-11T10:01:00','BBB',2.5,'yy'), \
             ('2026-12-11T10:02:00','CCC',3.5,'zzz')",
        )
        .expect("insert trades cold-to-be");
    engine
        .execute(
            "INSERT INTO quotes VALUES \
             ('2026-12-11T10:00:00',10.5), ('2026-12-11T10:01:00',11.5)",
        )
        .expect("insert quotes cold-to-be");
    engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER cold")
        .expect("move 2026-12-11 to cold tier");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-12T10:00:00','DDD',4.5,'a'), \
             ('2026-12-12T10:01:00','EEE',5.5,'bb')",
        )
        .expect("insert trades hot");
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-12T10:00:00',12.5)")
        .expect("insert quotes hot");
    engine
        .checkpoint_applied()
        .expect("certifying checkpoint");
    boot495_drain(&state);
    (engine, state)
}

fn boot495_manifests(
    root: &std::path::Path,
    tier: &std::path::Path,
) -> Vec<(String, std::path::PathBuf, Vec<u8>)> {
    [
        ("cold-trades", tier.join("2026.12.11/trades/.manifest")),
        ("cold-quotes", tier.join("2026.12.11/quotes/.manifest")),
        ("hot-trades", root.join("2026.12.12/trades/.manifest")),
        ("hot-quotes", root.join("2026.12.12/quotes/.manifest")),
    ]
    .into_iter()
    .map(|(name, p)| {
        let bytes = std::fs::read(&p).unwrap_or_else(|e| panic!("{name} manifest {p:?}: {e}"));
        (name.to_string(), p, bytes)
    })
    .collect()
}

/// #495 round 2: after a restart (engine reopened on the same
/// tree), the first checkpoint must only re-certify the partition
/// changed by the uncertified tail — the other partitions keep
/// their manifest byte-for-byte and their files are not re-synced.
/// Pre-fix (empty stamps at open) this checkpoint re-synced the
/// whole tree (~85 syncs on this shape, round-1 test) and rewrote
/// every manifest at the new lsn.
#[cfg(unix)]
#[test]
fn restart_seeded_checkpoint_only_recertifies_changed_partition_495() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::create_dir_all(&tier).expect("tier");

    let (engine, state) = boot495_setup(&root, &tier);
    let synced0 = state.persisted_synced_seq();
    assert!(synced0 > 0, "setup checkpoint must certify");
    let manifests_before = boot495_manifests(&root, &tier);
    drop(engine);
    drop(state);

    // Restart: reopen on the same tree. Boot seeding must stamp
    // the certified partitions from durable evidence.
    let (engine, state) = boot495_open(&root, &tier);
    let seeded = state.take_checkpoint_stamps();
    let seeded_n = seeded.len();
    state.store_checkpoint_stamps(seeded);
    eprintln!(
        "boot495r2: seeded {seeded_n} checkpoint stamps at reopen (cases examined: N=1 restart)"
    );
    assert!(
        seeded_n >= 20,
        "reopen must seed stamps for the certified partitions, got {seeded_n}"
    );

    // Uncertified tail: one row in ONE partition (hot trades).
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
        .expect("tail insert");
    boot495_drain(&state);

    crate::set_checkpoint_fsync_watch(true);
    let result = engine.checkpoint_applied();
    let counts = crate::checkpoint_fsync_counts();
    crate::set_checkpoint_fsync_watch(false);
    result.expect("seeded first checkpoint must certify the tail partition");
    let syncs: u64 = counts.iter().sum();
    eprintln!(
        "boot495r2: seeded restart checkpoint syncs={syncs} sites={counts:?} \
         (cases examined: N=1 seeded restart checkpoint)"
    );
    assert_eq!(
        counts[1], 0,
        "seeded checkpoint must not whole-tree sweep (syncfs site fired)"
    );
    assert!(
        syncs <= 48,
        "seeded first checkpoint must stay proportional to the one changed \
         partition, got {syncs} syncs (sites {counts:?}); whole-tree stamp \
         loss re-syncs ~85 on this shape"
    );
    assert!(
        state.persisted_synced_seq() > synced0,
        "checkpoint must advance synced past {synced0}"
    );

    // Only the tail partition's manifest may change.
    for (name, path, before) in &manifests_before {
        let after = std::fs::read(path).expect("manifest after");
        if name == "hot-trades" {
            assert_ne!(&after, before, "tail partition manifest must advance");
        } else {
            assert_eq!(
                &after, before,
                "{name} manifest must stay byte-identical (not re-certified)"
            );
        }
    }
    let text = format!(
        "{:?}",
        engine
            .execute("SELECT px FROM trades ORDER BY px")
            .expect("select trades")
    );
    for px in ["1.5", "2.5", "3.5", "4.5", "5.5", "8.8"] {
        assert!(text.contains(px), "trades must contain px={px}: {text}");
    }
    eprintln!("boot495r2: N=1 seeded restart checkpoint proportional, other manifests untouched");
}

/// #495 round 2 edges, all after a seeded reopen:
/// (a) a pwrite-flipped certified byte (stamp-changing) re-dirties
///     its partition and the Strict certify refuses (verify-before-
///     certify intact; synced + records unchanged);
/// (b) an mmap-flipped byte (stamp-unchanged on tmpfs) is NOT
///     re-certified by checkpoint_applied (records byte-identical —
///     the accepted #449 intra-session class) but the whole-tree
///     CRC gate still refuses it;
/// (c) a partition with no manifest evidence is not seeded and the
///     first checkpoint republishes its manifest (fallback path).
#[cfg(unix)]
#[test]
fn restart_seeded_checkpoint_refuses_damage_and_fallback_495() {
    use std::os::unix::fs::MetadataExt as _;
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);

    // (a) pwrite flip after seeding.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = boot495_setup(&root, &tier);
        drop(engine);
        drop(state);
        let (engine, state) = boot495_open(&root, &tier);
        let synced_before = state.persisted_synced_seq();
        let part = tier.join("2026.12.11/trades");
        let manifest_before = std::fs::read(part.join(".manifest")).expect("cold manifest");
        let sidecar_before = std::fs::read(part.join(".checksums")).expect("cold sidecar");
        let victim = tier399_find_col_file(&part);
        tier399_flip_first_byte(&victim);
        let cp = engine.checkpoint_applied();
        assert!(
            cp.is_err(),
            "pwrite-flipped seeded partition must refuse Strict certify: {cp:?}"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            synced_before,
            "refused checkpoint must not advance synced_seq"
        );
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("manifest after"),
            manifest_before,
            "refused partition manifest must stay byte-identical"
        );
        assert_eq!(
            std::fs::read(part.join(".checksums")).expect("sidecar after"),
            sidecar_before,
            "refused partition sidecar must stay byte-identical"
        );
        eprintln!("boot495r2: N=1 pwrite flip after seeding refused by certify");
    }

    // (b) mmap flip after seeding (the #449 class).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = boot495_setup(&root, &tier);
        drop(engine);
        drop(state);
        let (engine, state) = boot495_open(&root, &tier);
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
            .expect("hot tail insert");
        let part = tier.join("2026.12.11/trades");
        let victim = tier399_find_col_file(&part);
        let stamp = |p: &std::path::Path| {
            let m = std::fs::metadata(p).expect("victim metadata");
            (
                m.dev(),
                m.ino(),
                m.len(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec(),
            )
        };
        let before = stamp(&victim);
        {
            let f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&victim)
                .expect("victim open for mmap");
            unsafe {
                let mut m = memmap2::MmapMut::map_mut(&f).expect("victim mmap");
                m[0] ^= 0xFF;
                m.flush().expect("victim mmap flush");
            }
        }
        let stamp_equal = before == stamp(&victim);
        let manifest_before = std::fs::read(part.join(".manifest")).expect("cold manifest");
        let sidecar_before = std::fs::read(part.join(".checksums")).expect("cold sidecar");
        let synced_before = state.persisted_synced_seq();
        let cp = engine.checkpoint_applied();
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("manifest after"),
            manifest_before,
            "mmap-flipped partition must never be re-certified"
        );
        assert_eq!(
            std::fs::read(part.join(".checksums")).expect("sidecar after"),
            sidecar_before,
            "mmap-flipped partition sidecar must stay byte-identical"
        );
        if stamp_equal {
            assert!(
                cp.is_ok(),
                "stamp-unchanged tier is outside the dirty set (accepted #449 class): {cp:?}"
            );
        } else {
            assert!(
                cp.is_err(),
                "stamp-changed mmap flip must be dirty-certified and refuse"
            );
            assert_eq!(state.persisted_synced_seq(), synced_before);
        }
        let applied = state.applied_seq_now();
        assert!(
            !state.sync_and_mark_synced_to(applied),
            "whole-tree CRC gate must still refuse the mmap-flipped bytes"
        );
        eprintln!(
            "boot495r2: N=1 mmap flip after seeding not recertified, whole-tree gate refuses (stamp_equal={stamp_equal})"
        );
    }

    // (c) manifest deleted while down: not seeded, first
    // checkpoint republishes it and rows stay intact.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = boot495_setup(&root, &tier);
        let synced0 = state.persisted_synced_seq();
        drop(engine);
        drop(state);
        let cold_manifest = tier.join("2026.12.11/trades/.manifest");
        std::fs::remove_file(&cold_manifest).expect("delete cold manifest while down");
        let (engine, state) = boot495_open(&root, &tier);
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
            .expect("hot tail insert");
        boot495_drain(&state);
        engine
            .checkpoint_applied()
            .expect("fallback checkpoint must republish the missing manifest");
        assert!(
            cold_manifest.is_file(),
            "first checkpoint must republish the deleted manifest"
        );
        assert!(
            state.persisted_synced_seq() > synced0,
            "fallback checkpoint must advance synced"
        );
        let text = format!(
            "{:?}",
            engine
                .execute("SELECT px FROM trades ORDER BY px")
                .expect("select trades")
        );
        for px in ["1.5", "2.5", "3.5", "4.5", "5.5", "8.8"] {
            assert!(text.contains(px), "trades must contain px={px}: {text}");
        }
        eprintln!("boot495r2: N=1 missing-manifest partition republished by fallback checkpoint");
    }
}

/// #495 round 3 (review NO-GO): damage planted while the server is
/// DOWN must never be seeded at reopen. Round 2 seeded from
/// length/identity evidence alone, capturing post-damage stamps, so
/// the first checkpoint skipped Strict certify for the damaged
/// partition and advanced `synced_seq` over corrupted certified
/// bytes (reviewer matrix: `synced 1611->1661`, main refused #388).
/// Each case asserts after reopen: the damaged partition holds NO
/// seeded stamps, `checkpoint_applied` refuses, `synced_seq` is
/// unchanged, and the partition's manifest/sidecar stay
/// byte-identical (failure direction: refuse, never bless).
#[cfg(unix)]
#[test]
fn restart_seeded_refuses_while_down_damage_495() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);

    fn seeded_contains(state: &ReplState, part: &std::path::Path) -> bool {
        let s = state.take_checkpoint_stamps();
        let hit = s.keys().any(|k| k.starts_with(part));
        state.store_checkpoint_stamps(s);
        hit
    }

    // One while-down damage case against the cold trades partition.
    // `plant` receives (partition root, victim column file).
    fn case<F>(label: &str, plant: F)
    where
        F: FnOnce(&std::path::Path, &std::path::Path),
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = boot495_setup(&root, &tier);
        let synced0 = state.persisted_synced_seq();
        drop(engine);
        drop(state);

        let part = tier.join("2026.12.11/trades");
        let victim = tier399_find_col_file(&part);
        plant(&part, &victim);
        // Records as found at reopen (post-damage) must survive the
        // refused checkpoint byte-for-byte.
        let manifest_after_plant =
            std::fs::read(part.join(".manifest")).expect("cold manifest post-plant");
        let sidecar_path = victim
            .parent()
            .expect("victim storage")
            .join(".checksums");
        let sidecar_after_plant =
            std::fs::read(&sidecar_path).expect("cold sidecar post-plant");

        let (engine, state) = boot495_open(&root, &tier);
        assert!(
            !seeded_contains(&state, &part),
            "{label}: damaged-while-down partition must NOT be seeded at reopen"
        );
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
            .expect("hot tail insert");
        let cp = engine.checkpoint_applied();
        assert!(
            cp.is_err(),
            "{label}: first checkpoint must refuse over damaged certified bytes: {cp:?}"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            synced0,
            "{label}: refused checkpoint must not advance synced_seq"
        );
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("manifest after"),
            manifest_after_plant,
            "{label}: damaged partition manifest must stay byte-identical"
        );
        assert_eq!(
            std::fs::read(&sidecar_path).expect("sidecar after"),
            sidecar_after_plant,
            "{label}: damaged partition sidecar must stay byte-identical"
        );
        eprintln!("boot495r3: N=1 while-down case {label} refused, not seeded, synced unchanged");
    }

    case("pwrite_prefix", |_part, victim| {
        tier399_flip_first_byte(victim);
    });
    case("mmap_prefix", |_part, victim| {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(victim)
            .expect("victim open for mmap");
        unsafe {
            let mut m = memmap2::MmapMut::map_mut(&f).expect("victim mmap");
            m[0] ^= 0xFF;
            m.flush().expect("victim mmap flush");
        }
    });
    case("backdate_mtime", |_part, victim| {
        let before = std::fs::metadata(victim)
            .expect("victim metadata")
            .modified()
            .expect("victim mtime");
        tier399_flip_first_byte(victim);
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(victim)
            .expect("victim reopen");
        f.set_times(std::fs::FileTimes::new().set_modified(before))
            .expect("restore mtime");
    });
    case("sidecar_crc_damage", |_part, victim| {
        let sc = victim.parent().expect("victim storage").join(".checksums");
        let mut b = std::fs::read(&sc).expect("read sidecar");
        // Flip one hex digit of the first entry's CRC (same length),
        // mirroring the reviewer matrix plant.
        let first_sp = b.iter().position(|&c| c == b' ').expect("sidecar space 1");
        let second_sp = b[first_sp + 1..]
            .iter()
            .position(|&c| c == b' ')
            .map(|i| first_sp + 1 + i)
            .expect("sidecar space 2");
        b[second_sp + 2] ^= 1;
        std::fs::write(&sc, &b).expect("write damaged sidecar");
    });
    case("torn_short_aligned", |_part, victim| {
        let len = std::fs::metadata(victim).expect("victim metadata").len();
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(victim)
            .expect("victim reopen");
        f.set_len(len - 8).expect("truncate victim");
    });
}

/// #495 round 4: the verify->stamp TOCTOU. An external writer flips a
/// certified byte *while* `verify_partition_prefixes` is reading the
/// partition at boot seeding. Round 3 captured stamps after the
/// verify pass, so a flip landing between the CRC read and
/// `stamp_partition_files` was stamped as "unchanged since
/// certification" and the first checkpoint advanced `synced_seq`
/// over corrupted bytes (reviewer's inotify race probe, k=6/k=9).
/// Round 4 captures each partition's stamps BEFORE verifying and
/// stores those, so any flip in the window either fails the CRC
/// (partition left unseeded) or mismatches the stored stamp at the
/// first checkpoint (dirty -> Strict certify refuses).
///
/// The flipper is an inotify thread in this test (no server hook):
/// it counts `IN_OPEN`s of the victim column and flips byte 0 on
/// the `FLIP_AT`th open — the open issued by boot seeding's
/// recorded-prefix verify (calibrated against the recovery opens
/// that precede it; see the probe print). The victim `tag` column
/// is made large so the verify pass lasts long enough for the
/// flip to land inside it deterministically.
#[cfg(unix)]
#[test]
fn restart_seeded_verify_stamp_race_refused_495() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc as StdArc;

    // The victim-column open (1-based, counted from just before the
    // reopening `Engine::open`) at which the flipper strikes: the
    // boot-seeding verify open, after the recovery opens.
    const FLIP_AT: usize = 6; // calibrated: 5 recovery opens, then seeding verify

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::create_dir_all(&tier).expect("tier");
    let (engine, state) = boot495_open(&root, &tier);
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, tag TEXT)")
        .expect("create trades");
    engine
        .execute("CREATE TABLE quotes (ts TIMESTAMP, px DOUBLE)")
        .expect("create quotes");
    // Large cold `tag` column so the recorded-prefix CRC pass over
    // it takes milliseconds: one row whose tag is 8M high-entropy
    // hex chars (xorshift64), plus ordinary rows. Repeated-char
    // padding would lz4-collapse and defeat the purpose.
    let mut values = String::with_capacity(16 * 1024 * 1024);
    for i in 0..3_000 {
        values.push_str(&format!(
            "('2026-12-11T10:00:{:02}','S{}',{i}.5,'{i:06}{}'),",
            i % 60,
            i % 1000,
            "x".repeat(50)
        ));
    }
    let mut rng_state = 0x1234_5678_9abc_def0u64;
    let mut big_tag = String::with_capacity(8 * 1024 * 1024);
    while big_tag.len() < 8 * 1024 * 1024 {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        big_tag.push_str(&format!("{rng_state:016x}"));
    }
    values.push_str(&format!(
        "('2026-12-11T10:01:00','BIG',9.9,'{big_tag}')"
    ));
    engine
        .execute(&format!("INSERT INTO trades VALUES {values}"))
        .expect("insert large cold trades");
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-11T10:00:00',10.5), ('2026-12-11T10:01:00',11.5)")
        .expect("insert quotes cold-to-be");
    engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER cold")
        .expect("move 2026-12-11 to cold tier");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:00','DDD',4.5,'a')")
        .expect("insert trades hot");
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-12T10:00:00',12.5)")
        .expect("insert quotes hot");
    engine.checkpoint_applied().expect("certifying checkpoint");
    boot495_drain(&state);
    let synced0 = state.persisted_synced_seq();
    drop(engine);
    drop(state);

    let part = tier.join("2026.12.11/trades");
    // Victim = the largest column file in the partition (the
    // 8M-char tag lives in the `tag~var` overflow segment, not the
    // small `tag` dictionary file).
    fn find_largest_col(dir: &std::path::Path) -> std::path::PathBuf {
        let mut best = std::path::PathBuf::from("/nonexistent-495");
        let mut best_len = 0u64;
        let mut stack = vec![dir.to_path_buf()];
        while let Some(d) = stack.pop() {
            for entry in std::fs::read_dir(&d).expect("read_dir").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else if let Ok(m) = std::fs::metadata(&path) {
                    if m.len() > best_len {
                        best_len = m.len();
                        best = path;
                    }
                }
            }
        }
        best
    }
    let victim = find_largest_col(&part);
    assert!(victim.exists(), "victim column must exist: {victim:?}");
    let victim_len = std::fs::metadata(&victim).expect("victim metadata").len();
    eprintln!("boot495r4: victim tag len={victim_len}");

    // Flipper thread: inotify on the victim's storage dir, flip
    // byte 0 (pwrite + fsync, like an external writer) on the
    // FLIP_AT-th IN_OPEN of the victim file.
    let stop = StdArc::new(AtomicBool::new(false));
    let flipped = StdArc::new(AtomicBool::new(false));
    let stop_t = StdArc::clone(&stop);
    let flipped_t = StdArc::clone(&flipped);
    let victim_t = victim.clone();
    let flipper = std::thread::spawn(move || {
        let mut opens: Vec<(usize, u128)> = Vec::new();
        unsafe {
            let fd = libc::inotify_init1(libc::IN_CLOEXEC);
            assert!(fd >= 0, "inotify_init1 failed");
            let store = victim_t.parent().expect("victim storage");
            let cpath = std::ffi::CString::new(store.as_os_str().as_encoded_bytes())
                .expect("storage cstring");
            let wd = libc::inotify_add_watch(fd, cpath.as_ptr(), libc::IN_OPEN);
            assert!(wd >= 0, "inotify_add_watch failed");
            let mut buf = vec![0u8; 8192];
            let victim_name = victim_t
                .file_name()
                .expect("victim name")
                .to_string_lossy()
                .into_owned();
            'outer: while !stop_t.load(Ordering::SeqCst) {
                // Blocking poll (20 ms timeout only to notice the
                // stop flag): wake the instant an event lands.
                let mut pfd = libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                let pr = libc::poll(&mut pfd, 1, 20);
                if pr <= 0 {
                    continue;
                }
                let n = libc::read(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len());
                if n <= 0 {
                    continue;
                }
                let buf = &buf[..n as usize];
                let mut off = 0;
                while off + 16 <= buf.len() {
                    let mask = u32::from_ne_bytes(buf[off + 4..off + 8].try_into().unwrap());
                    let len = u32::from_ne_bytes(buf[off + 12..off + 16].try_into().unwrap())
                        as usize;
                    let name = buf[off + 16..off + 16 + len]
                        .split(|&b| b == 0)
                        .next()
                        .unwrap_or_default();
                    off += 16 + len;
                    if mask & libc::IN_OPEN == 0 {
                        continue;
                    }
                    if name != victim_name.as_bytes() {
                        continue;
                    }
                    let abs_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis())
                        .unwrap_or(0);
                    opens.push((opens.len() + 1, abs_ms));
                    if opens.len() >= FLIP_AT {
                        let mut f = std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(&victim_t)
                            .expect("flipper opens victim");
                        use std::io::{Read, Seek, SeekFrom, Write};
                        let mut b = [0u8; 1];
                        f.read_exact(&mut b).expect("flipper reads victim");
                        f.seek(SeekFrom::Start(0)).expect("flipper seeks");
                        f.write_all(&[b[0] ^ 0xFF]).expect("flipper flips victim");
                        f.sync_all().expect("flipper syncs victim");
                        flipped_t.store(true, Ordering::SeqCst);
                        break 'outer;
                    }
                }
            }
            libc::close(fd);
        }
        opens
    });

    let (engine, state) = boot495_open(&root, &tier);
    stop.store(true, Ordering::SeqCst);
    let opens = flipper.join().expect("flipper thread");
    eprintln!("boot495r4: victim opens during reopen: {opens:?}");

    assert!(
        flipped.load(Ordering::SeqCst),
        "flipper must have fired during reopen (opens: {opens:?})"
    );
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
        .expect("hot tail insert");
    let cp = engine.checkpoint_applied();
    assert!(
        cp.is_err(),
        "flip during seed verify must refuse at first checkpoint: {cp:?}"
    );
    assert_eq!(
        state.persisted_synced_seq(),
        synced0,
        "refused checkpoint must not advance synced_seq"
    );
    eprintln!("boot495r4: verify-stamp race refused, synced unchanged");
}
