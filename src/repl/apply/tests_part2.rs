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
        let (birth_s, birth_ns) = crate::partition::path_birth_time(p);
        (
            m.dev(),
            m.ino(),
            m.len(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
            birth_s,
            birth_ns,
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
    let verified = crate::manifest_writer::verify_partition_prefixes(
        &part,
        Some(&reg),
        state.wal_dir().is_dir(),
    )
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
