use super::*;

#[test]
fn any_move_in_progress_tracks_move_guards() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    fs::create_dir_all(&hot).expect("hot");
    let registry = TierRegistry::load(&hot, &[], true).expect("load registry");
    let date = Date::new(2026, 12, 11).expect("date");
    assert!(!registry.any_move_in_progress());
    {
        let guard = registry.begin_move(date).expect("begin move");
        assert!(registry.any_move_in_progress());
        // A second move for the same date is refused and must not
        // clear the first move's in-progress marker.
        let err = registry.begin_move(date).err().expect("duplicate move");
        assert!(err.to_string().contains("already in progress"), "{err}");
        assert!(registry.any_move_in_progress());
        drop(guard);
    }
    assert!(!registry.any_move_in_progress());
}

/// #497: the move catch-up (`sync_tree_incremental`) fsyncs every
/// copied file, but must also fsync the staging directories whose
/// entries it creates/removes. Without the dir syncs a power loss
/// after the staging rename + COMMIT can lose a catch-up-created
/// file (acked by the move, source already deleted) even though its
/// contents were synced. Proven via the sync recorder: the staging
/// root and every copied subdirectory must appear in the recorded
/// dir syncs after a catch-up that creates a new subdir + file.
#[test]
fn move_catch_up_syncs_staging_dirs_497() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    let gen = src.join("t").join("gen-000001");
    fs::create_dir_all(&gen).expect("src gen dir");
    fs::write(gen.join("px"), b"px-bytes").expect("src px");
    fs::write(src.join("t").join("CURRENT"), b"gen-000001\n").expect("src CURRENT");
    // Prefix-copy-like staging: the `t` dir exists, the catch-up
    // must create `gen-000001/` + its file inside it.
    fs::create_dir_all(dst.join("t")).expect("dst t dir");

    crate::set_sync_recording(true);
    let _ = crate::take_synced_files();
    super::copy::sync_tree_incremental(&src, &dst, "warm", Date::new(2026, 3, 8).expect("date"))
        .expect("catch-up copy");
    let synced = crate::take_synced_files();
    crate::set_sync_recording(false);

    assert_eq!(
        fs::read(dst.join("t").join("gen-000001").join("px")).expect("dst px"),
        b"px-bytes"
    );
    for dir in [dst.clone(), dst.join("t"), dst.join("t").join("gen-000001")] {
        assert!(
            synced.contains(&dir),
            "catch-up must sync staging dir {dir:?}; synced={synced:?}"
        );
    }
}

#[test]
fn parse_move_partition() {
    let s = parse_tier_statement("MOVE PARTITION '2024-01-05' TO TIER cold").expect("some");
    assert_eq!(
        s.expect("ok"),
        TierStatement::MovePartition {
            date: Date::new(2024, 1, 5).expect("date"),
            tier: "cold".to_string()
        }
    );
}

#[test]
fn parse_move_older_than_with_table() {
    let s = parse_tier_statement(
        "MOVE PARTITIONS OLDER THAN INTERVAL '30 days' TO TIER warm TABLE trades",
    )
    .expect("some")
    .expect("ok");
    assert_eq!(
        s,
        TierStatement::MoveOlderThan {
            days: 30,
            tier: "warm".to_string(),
            table: Some("trades".to_string())
        }
    );
}

#[test]
fn parse_set_policy_and_show() {
    let s = parse_tier_statement("set tier policy warm after '30 days', cold after '365 days';")
        .expect("some")
        .expect("ok");
    assert_eq!(
        s,
        TierStatement::SetPolicy(vec![("warm".to_string(), 30), ("cold".to_string(), 365)])
    );
    assert_eq!(
        parse_tier_statement("SHOW TIERS")
            .expect("some")
            .expect("ok"),
        TierStatement::ShowTiers
    );
    assert!(parse_tier_statement("SELECT 1").is_none());
    assert!(parse_tier_statement("SHOW esuyo_status").is_none());
    assert!(parse_tier_statement("SET statement_timeout = 5").is_none());
}

#[test]
fn parse_age_weeks_is_a_duration() {
    // '2 weeks' as a tier age is a 14-day duration back from the
    // cutoff instant, never a Monday-bucket label (#272 audit).
    let s = parse_tier_statement("MOVE PARTITIONS OLDER THAN INTERVAL '2 weeks' TO TIER cold")
        .expect("some")
        .expect("ok");
    assert_eq!(
        s,
        TierStatement::MoveOlderThan {
            days: 14,
            tier: "cold".to_string(),
            table: None,
        }
    );
    let s = parse_tier_statement("set tier policy cold after '1 week';")
        .expect("some")
        .expect("ok");
    assert_eq!(s, TierStatement::SetPolicy(vec![("cold".to_string(), 7)]));
}

#[test]
fn parse_malformed_tier_statement_errors() {
    assert!(parse_tier_statement("MOVE PARTITION 2024-01-05 WARM")
        .expect("some")
        .is_err());
}

#[test]
fn parse_tier_prefix_gate_preserves_recognition() {
    // Multi-whitespace / tab / mixed-case forms the tokenizing
    // parser has always recognized must still parse.
    assert_eq!(
        parse_tier_statement("  SHOW\t  TIERS")
            .expect("some")
            .expect("ok"),
        TierStatement::ShowTiers
    );
    assert_eq!(
        parse_tier_statement("move\tpartition '2024-01-05' TO TIER cold;")
            .expect("some")
            .expect("ok"),
        TierStatement::MovePartition {
            date: Date::new(2024, 1, 5).expect("date"),
            tier: "cold".to_string()
        }
    );
    // A `"`-quoted identifier is a word token in the tokenizer,
    // so this shape was recognized before the R5 gate too.
    assert_eq!(
        parse_tier_statement("\"MOVE\" PARTITION '2024-01-05' TO TIER cold")
            .expect("some")
            .expect("ok"),
        TierStatement::MovePartition {
            date: Date::new(2024, 1, 5).expect("date"),
            tier: "cold".to_string()
        }
    );
    // Tier-shaped but tokenization fails (unterminated string):
    // still the malformed-tier-statement error, not a fallthrough.
    assert!(parse_tier_statement("MOVE PARTITION '2024-01-05")
        .expect("some")
        .is_err());
    // Near-miss prefixes are not tier statements.
    for sql in [
        "movepartition '2024-01-05'",
        "MOVE PARTITIONX '2024-01-05' TO TIER cold",
        "SHOW TIERSX",
        "SHOW esuyo_tiers",
        "SET tiers = 1",
        "'MOVE' PARTITION '2024-01-05' TO TIER cold",
        "INSERT INTO t VALUES (1)",
    ] {
        assert!(parse_tier_statement(sql).is_none(), "gate leak: {sql}");
    }
}

#[test]
fn parse_tier_gate_rejects_large_insert_without_tokenizing() {
    // R5 regression shape: a batch INSERT must be rejected by the
    // first-two-words gate (its result is `None` either way; the
    // speed proof is the ABBA benchmark, this pins the result
    // and that no tier error leaks for non-tier SQL).
    let mut sql = String::from("INSERT INTO trades VALUES ");
    for i in 0..2000 {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!(
            "('2026-12-11 10:00:{:02}','S{}',1.5,{})",
            i % 60,
            i % 100,
            i
        ));
    }
    assert!(parse_tier_statement(&sql).is_none());
}

#[test]
fn free_bytes_missing_path_fails_closed() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let missing = tmp.path().join("no-such-tier-root");
    let err = free_bytes(&missing).expect_err("missing path must not yield u64::MAX");
    assert!(
        matches!(err, Error::TierUnavailable(_)),
        "expected TierUnavailable, got {err:?}"
    );
    assert!(
        err.to_string().to_lowercase().contains("tier root"),
        "error must name the tier root: {err}"
    );
}

#[test]
fn date_root_unconfigured_tier_fails_closed_343() {
    // #343: a date recorded in a tier with no root in this
    // registry must fail TierUnavailable naming tier + date —
    // never resolve to the hot root.
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    fs::create_dir_all(&hot).expect("hot");
    let registry = TierRegistry::load(&hot, &[], true).expect("load hot-only registry");
    let date = Date::new(2026, 12, 11).expect("date");
    // Hot-only dates still resolve to the hot root.
    assert_eq!(
        registry.date_root(date).expect("hot date_root"),
        hot.join("2026.12.11")
    );
    // Programmatically record the date in an unconfigured tier
    // (normal opens refuse this state at load; the resolver is
    // the last line of defence).
    registry
        .locations
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(date, "cold".to_string());
    let err = registry
        .date_root(date)
        .expect_err("unconfigured tier must fail closed");
    assert!(
        matches!(err, Error::TierUnavailable(_)),
        "expected TierUnavailable, got {err:?}"
    );
    let msg = err.to_string();
    assert!(
        msg.contains("cold") && msg.contains("2026.12.11"),
        "error must name tier and date: {msg}"
    );
    let err = registry
        .tier_root_of_date(date)
        .expect_err("tier_root_of_date must fail closed");
    assert!(matches!(err, Error::TierUnavailable(_)), "{err:?}");
}

#[test]
fn date_root_on_disk_unconfigured_tier_fails_closed_343() {
    // #343 (disk resolver): placement names `cold` but the
    // persisted `.tiers` has no cold root — fail closed instead
    // of returning the hot date dir.
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    fs::create_dir_all(&hot).expect("hot");
    fs::write(
        hot.join(LOCATIONS_FILE),
        "# esuyo partition tiers (<date><TAB><tier>)\n2026.12.11\tcold\n",
    )
    .expect("write locations");
    let date = Date::new(2026, 12, 11).expect("date");
    let err = date_root_on_disk(&hot, date)
        .expect_err("disk resolver must fail closed for an unconfigured tier");
    assert!(
        matches!(err, Error::TierUnavailable(_)),
        "expected TierUnavailable, got {err:?}"
    );
    assert!(
        err.to_string().contains("cold") && err.to_string().contains("2026.12.11"),
        "error must name tier and date: {err}"
    );
    // An unrecorded date still resolves to the hot root.
    let other = Date::new(2026, 12, 12).expect("date");
    assert_eq!(
        date_root_on_disk(&hot, other).expect("hot date_root_on_disk"),
        hot.join("2026.12.12")
    );
}

#[test]
fn switch_location_restores_previous_on_persist_failure() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    fs::create_dir_all(&hot).expect("hot");
    fs::create_dir_all(&warm).expect("warm");
    let registry = TierRegistry::load(&hot, &[("warm".to_string(), warm.clone())], true)
        .expect("load registry");
    let date = Date::new(2026, 12, 11).expect("date");
    // First switch succeeds: date is now warm.
    registry.switch_location(date, "warm").expect("switch warm");
    assert_eq!(registry.tier_of(date), "warm");

    // Injected durable-write failure switching back to hot must
    // restore the PREVIOUS warm placement, not drop to hot.
    set_tier_fault(Some(TIER_FAULT_PERSIST_LOCATIONS));
    let err = registry
        .switch_location(date, HOT_TIER)
        .expect_err("persist fault must fail switch");
    set_tier_fault(None);
    assert!(
        err.to_string().contains("injected"),
        "unexpected error: {err}"
    );
    assert_eq!(
        registry.tier_of(date),
        "warm",
        "failed switch must restore previous placement"
    );
    assert_eq!(
        load_persisted_locations(&hot)
            .get(&date)
            .map(String::as_str),
        Some("warm"),
        "durable record must still hold the previous tier"
    );

    // Previous = None case: failure restores default hot.
    let date2 = Date::new(2026, 12, 12).expect("date2");
    set_tier_fault(Some(TIER_FAULT_PERSIST_LOCATIONS));
    let err = registry
        .switch_location(date2, "warm")
        .expect_err("persist fault must fail switch");
    set_tier_fault(None);
    assert!(err.to_string().contains("injected"), "{err}");
    assert_eq!(registry.tier_of(date2), HOT_TIER);
    assert!(!load_persisted_locations(&hot).contains_key(&date2));
}

#[test]
fn rate_limit_delay_matches_byte_schedule() {
    // (total admitted bytes, rate B/s, elapsed, expected delay)
    let cases: &[(u64, u64, Duration, Duration)] = &[
        (0, 1000, Duration::ZERO, Duration::ZERO),
        (1000, 1000, Duration::ZERO, Duration::from_secs(1)),
        (
            1000,
            1000,
            Duration::from_millis(400),
            Duration::from_millis(600),
        ),
        (1000, 1000, Duration::from_secs(1), Duration::ZERO),
        // Ahead of schedule: never a negative (panic) delay.
        (1000, 1000, Duration::from_secs(2), Duration::ZERO),
        // Low caps: sub-second schedules stay exact.
        (512, 1024, Duration::ZERO, Duration::from_millis(500)),
        (1, 2, Duration::ZERO, Duration::from_millis(500)),
        (3, 2, Duration::from_secs(1), Duration::from_millis(500)),
        // One 256 KiB chunk at 1 KiB/s is 256 s of schedule.
        (256 * 1024, 1024, Duration::ZERO, Duration::from_secs(256)),
        // No cap configured: never delay.
        (u64::MAX, 0, Duration::ZERO, Duration::ZERO),
    ];
    for &(total, rate, elapsed, want) in cases {
        let got = rate_limit_delay(total, rate, elapsed);
        assert_eq!(got, want, "total={total} rate={rate} elapsed={elapsed:?}");
        if rate > 0 {
            // State invariant: after waiting the delay, the
            // admitted bytes are on schedule (never ahead).
            let admitted_by = rate as f64 * (elapsed + got).as_secs_f64();
            assert!(
                total as f64 <= admitted_by + 1.0,
                "total={total} admitted ahead of schedule after delay {got:?}"
            );
        }
    }
    // Fractional low-cap schedule: 1 byte at 3 B/s is 1/3 s.
    let d = rate_limit_delay(1, 3, Duration::ZERO);
    assert!(
        d > Duration::from_millis(333) && d < Duration::from_millis(334),
        "1 byte at 3 B/s must schedule ~1/3 s, got {d:?}"
    );
}

#[test]
fn prefix_copy_tolerates_vanishing_entries_and_skips_transients() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    fs::create_dir_all(&src).expect("src");
    // A slow first file keeps the copy walking its captured entry list
    // while the churn files below are removed.
    fs::write(src.join("aaa-big"), vec![7u8; 1_000_000]).expect("big");
    for i in 0..20 {
        fs::write(src.join(format!("churn-{i:02}")), b"x").expect("churn");
    }
    for transient in [
        ".attrs.tmp",
        "CURRENT.tmp",
        ".upd-9.bin.tmp",
        ".seal-tmp-gen-000001",
    ] {
        let p = src.join(transient);
        if transient.starts_with(".seal-") {
            fs::create_dir_all(&p).expect("seal dir");
            fs::write(p.join("f"), b"x").expect("seal file");
        } else {
            fs::write(&p, b"x").expect("transient file");
        }
    }
    assert!(is_transient_move_entry(".updated.tmp"));
    assert!(!is_transient_move_entry(".schema"));
    let src2 = src.clone();
    let dst2 = dst.clone();
    let deleter = std::thread::spawn(move || {
        // Wait until the copy has captured its entry list and started
        // writing the slow first file, then delete the churn files.
        let big_out = dst2.join("aaa-big");
        let deadline = Instant::now() + Duration::from_secs(10);
        while !big_out.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(Duration::from_millis(20));
        for i in 0..20 {
            let _ = fs::remove_file(src2.join(format!("churn-{i:02}")));
        }
    });
    let copied = copy_tree_rate_limited(&src, &dst, 2_000_000).expect("copy");
    deleter.join().expect("deleter");
    assert_eq!(copied, 1_000_000, "only the stable file's bytes");
    assert_eq!(
        fs::read(dst.join("aaa-big")).expect("copied big").len(),
        1_000_000
    );
    for transient in [
        ".attrs.tmp",
        "CURRENT.tmp",
        ".upd-9.bin.tmp",
        ".seal-tmp-gen-000001",
    ] {
        assert!(
            fs::symlink_metadata(dst.join(transient)).is_err(),
            "transient {transient} must not be copied by the prefix pass"
        );
    }
}

#[test]
fn transient_derived_state_temps_are_not_copied_into_snapshots() {
    for rel in [
        "2026.12.11/t/uq_t_a.sidx.tmp",
        "2026.12.11/t/c.gidx.tmp",
        "2026.12.11/t/c.parted.tmp",
        "2026.12.11/t/.attrs.tmp",
        "t.cluster.tmp",
        "t.primarykey.tmp",
        "2026.12.11/t/.manifest.tmp-1234-0",
        "trades.durable.tmp-1234-0",
    ] {
        assert!(is_tier_state_rel(rel), "{rel} must be skipped");
    }
    for rel in [
        "2026.12.11/t/uq_t_a.sidx",
        "2026.12.11/t/a",
        "2026.12.11/t/.manifest",
        "trades.durable",
        ".tier-move-1.journal",
        ".tier-locations",
    ] {
        if rel == ".tier-move-1.journal" || rel == ".tier-locations" {
            assert!(is_tier_state_rel(rel), "{rel} must be skipped");
        } else {
            assert!(!is_tier_state_rel(rel), "{rel} must be copied");
        }
    }
}

/// #433/#438: the background mover can be stopped (bounded)
/// and the registry reports it down; a stopped mover does not
/// run passes. #438 changes the respawn half of the original
/// #433 expectation: a stop is the shutdown path, so once it
/// has begun `ensure_mover_started` on THIS instance is a
/// no-op (that respawn was the race that defeated shutdown).
/// Re-opening in-process loads a fresh registry, and that
/// instance's mover starts normally.
#[test]
fn mover_stop_bounded_stops_thread_and_ensure_respawns_433() {
    let dir = tempfile::tempdir().expect("tempdir");
    let registry = registry_with_warm(dir.path());
    // Never started: stop is an immediate success, and (being
    // the shutdown path) it is terminal for this instance.
    assert!(
        registry.stop_mover_bounded(Duration::from_secs(1)),
        "stop before start must succeed at once"
    );
    assert!(!registry.mover_running());
    registry.ensure_mover_started(3600, 0);
    assert!(
        !registry.mover_running(),
        "#438: ensure after a begun stop must not start a mover on this instance"
    );
    drop(registry);
    // Re-open-in-process: a fresh registry over the same roots
    // starts its mover normally.
    let registry = registry_with_warm(dir.path());
    registry.ensure_mover_started(3600, 0);
    assert!(registry.mover_running(), "mover thread must be running");
    let t0 = std::time::Instant::now();
    assert!(
        registry.stop_mover_bounded(Duration::from_secs(5)),
        "mover sleeping in its scan must stop well within the bound"
    );
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "interruptible sleep: stop took {:?}",
        t0.elapsed()
    );
    assert!(!registry.mover_running(), "mover must be down after stop");
    assert!(!registry.mover_pass_in_progress());
    // No respawn on the stopped instance (#438).
    registry.ensure_mover_started(3600, 0);
    assert!(!registry.mover_running(), "mover must stay down after stop");
    assert!(registry.stop_mover_bounded(Duration::from_secs(5)));
    assert!(!registry.mover_running());
}

/// #438: a concurrent `ensure_mover_started` (SET TIER POLICY
/// on a live engine) racing `stop_mover_bounded` (shutdown)
/// must never revive the mover or make the stop expire. N=20
/// races, each on a fresh registry (a stop is terminal per
/// instance). On the pre-fix tree the respawn path cleared
/// the stop flag after the mover exited, so stops expired
/// (review probe: 11 of 20 at a 200 ms bound) and shutdown
/// panicked instead of completing.
#[test]
fn mover_start_racing_stop_cannot_revive_it_438() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut stops_ok = 0usize;
    let mut live_after_ok_stop = 0usize;
    for _ in 0..20 {
        let registry = registry_with_warm(dir.path());
        registry.ensure_mover_started(3600, 0);
        assert!(registry.mover_running(), "mover must be running");
        let r2 = Arc::clone(&registry);
        let respawn = std::thread::spawn(move || r2.ensure_mover_started(3600, 0));
        let ok = registry.stop_mover_bounded(Duration::from_secs(1));
        if ok {
            stops_ok += 1;
        }
        let _ = respawn.join();
        if ok && registry.mover_running() {
            live_after_ok_stop += 1;
        }
        // Clean up any thread a (pre-fix) revival left behind
        // before the next race; counts above use the first stop.
        let _ = registry.stop_mover_bounded(Duration::from_secs(5));
        assert!(
            !registry.mover_running(),
            "#438: mover must stay down once its stop has completed"
        );
    }
    eprintln!("438 RESULT N=20 stops_ok={stops_ok} live_after_ok_stop={live_after_ok_stop}");
    assert_eq!(live_after_ok_stop, 0, "#438: Ok stop left mover alive");
    assert_eq!(stops_ok, 20, "#438: stop expired under a racing start");
}

fn registry_with_warm(tmp: &Path) -> Arc<TierRegistry> {
    let hot = tmp.join("hot");
    let warm = tmp.join("warm");
    fs::create_dir_all(&hot).expect("hot");
    fs::create_dir_all(&warm).expect("warm");
    TierRegistry::load(&hot, &[("warm".to_string(), warm)], true).expect("load registry")
}

fn wait_for_move_wanted(registry: &TierRegistry, date: Date) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if crate::lock(&registry.write_state)
            .move_wanted
            .contains(&date)
        {
            return;
        }
        assert!(Instant::now() < deadline, "move_wanted never set");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Deterministic finalization gate (barriers/channels, no sleeps
/// for ordering): a writer holding a guard blocks finalization;
/// a writer arriving after `move_wanted` queues behind the
/// mover, and is admitted only after the fence opens. Event
/// order on one channel pins the ordering.
#[test]
fn finalization_gate_queues_new_writers_until_fence_opens() {
    use std::sync::mpsc;
    let tmp = tempfile::tempdir().expect("tempdir");
    let registry = registry_with_warm(tmp.path());
    let date = Date::new(2026, 12, 11).expect("date");

    // Writer A holds an active write guard.
    let (a_tx, a_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let a = {
        let registry = Arc::clone(&registry);
        std::thread::spawn(move || {
            let guard = registry.begin_write(date).expect("A begin_write");
            a_tx.send(()).expect("A acquired signal");
            release_rx.recv().expect("A release signal");
            drop(guard);
        })
    };
    a_rx.recv_timeout(Duration::from_secs(10))
        .expect("writer A must acquire");

    #[derive(Debug, PartialEq)]
    enum Ev {
        FinalizeDone,
        FenceOpen,
        BAcquired,
    }
    let (ev_tx, ev_rx) = mpsc::channel::<Ev>();
    let (open_tx, open_rx) = mpsc::channel::<()>();
    let mover = {
        let registry = Arc::clone(&registry);
        let ev_tx = ev_tx.clone();
        std::thread::spawn(move || {
            let mut guard = registry.begin_move(date).expect("begin_move");
            guard
                .begin_finalize_within(Duration::from_secs(10))
                .expect("finalize must drain once A releases");
            ev_tx.send(Ev::FinalizeDone).expect("finalize event");
            open_rx.recv().expect("open signal");
            // Send FenceOpen BEFORE waking writers: the wakeup in
            // `open_writer_fence` can admit writer B (and let it
            // log BAcquired) before this thread gets to send, so
            // event order after the wakeup is not an invariant
            // (#243 review F1). Announcing first makes the
            // observed order deterministic.
            ev_tx.send(Ev::FenceOpen).expect("fence-open event");
            guard.open_writer_fence();
            drop(guard);
        })
    };
    let (b_tx, b_rx) = mpsc::channel::<()>();
    let waiter = {
        let registry = Arc::clone(&registry);
        std::thread::spawn(move || {
            // Start only after the mover has set `move_wanted`:
            // a writer arriving earlier legitimately acquires.
            b_rx.recv().expect("B start signal");
            let guard = registry.begin_write(date).expect("B begin_write");
            ev_tx.send(Ev::BAcquired).expect("B acquired event");
            drop(guard);
        })
    };

    wait_for_move_wanted(&registry, date);
    b_tx.send(()).expect("start writer B");
    // While A holds its guard, finalization cannot have drained
    // and B cannot have been admitted: both are impossible by
    // the gate invariant, not by timing.
    assert!(
        ev_rx.try_recv().is_err(),
        "no gate event may fire while writer A holds its guard"
    );
    release_tx.send(()).expect("release A");
    assert_eq!(
        ev_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("finalize must complete after drain"),
        Ev::FinalizeDone
    );
    // `moving` now holds the date: B is still queued (again an
    // invariant, checked without waiting).
    assert!(
        ev_rx.try_recv().is_err(),
        "writer B must stay queued while the fence is moving"
    );
    open_tx.send(()).expect("open the fence");
    assert_eq!(
        ev_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("fence-open event"),
        Ev::FenceOpen
    );
    assert_eq!(
        ev_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("B must acquire after the fence opens"),
        Ev::BAcquired
    );
    a.join().expect("writer A thread");
    mover.join().expect("mover thread");
    waiter.join().expect("writer B thread");
}

/// Bounded drain: a writer that never drops its guard makes
/// finalization fail with a retryable error (never a wedge),
/// `move_wanted` is cleared, and a queued writer is released.
#[test]
fn finalization_bounded_wait_fails_cleanly_and_releases_writers() {
    use std::sync::mpsc;
    let tmp = tempfile::tempdir().expect("tempdir");
    let registry = registry_with_warm(tmp.path());
    let date = Date::new(2026, 12, 11).expect("date");
    let held = registry.begin_write(date).expect("held guard");

    #[derive(Debug, PartialEq)]
    enum Ev {
        FinalizeErr(String),
        BAcquired,
    }
    let (ev_tx, ev_rx) = mpsc::channel::<Ev>();
    let mover = {
        let registry = Arc::clone(&registry);
        let ev_tx = ev_tx.clone();
        std::thread::spawn(move || {
            let mut guard = registry.begin_move(date).expect("begin_move");
            let err = guard
                .begin_finalize_within(Duration::from_millis(150))
                .expect_err("drain must time out while guard is held");
            ev_tx
                .send(Ev::FinalizeErr(err.to_string()))
                .expect("err event");
            drop(guard);
        })
    };
    let (b_tx, b_rx) = mpsc::channel::<()>();
    let waiter = {
        let registry = Arc::clone(&registry);
        std::thread::spawn(move || {
            b_rx.recv().expect("B start signal");
            let guard = registry.begin_write(date).expect("B begin_write");
            ev_tx.send(Ev::BAcquired).expect("B acquired event");
            drop(guard);
        })
    };

    wait_for_move_wanted(&registry, date);
    b_tx.send(()).expect("start writer B");
    // B cannot be admitted yet: the mover's timeout path (which
    // clears `move_wanted` and wakes B) has not run — it fires
    // only at the 150 ms bound, and this checks immediately
    // after B starts. (Invariant, not a timing hope.)
    assert!(
        ev_rx.try_recv().is_err(),
        "writer B must stay queued while the bounded wait runs"
    );
    // After the timeout path wakes B, B's acquisition event and
    // the mover's error event race on the channel (the wakeup
    // precedes the mover's send by construction), so accept
    // either order and assert both events arrive (#243).
    let mut saw_err = false;
    let mut saw_b = false;
    for _ in 0..2 {
        match ev_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("bounded wait must fail, not wedge")
        {
            Ev::FinalizeErr(msg) => {
                assert!(msg.contains("timed out"), "err must say timed out: {msg}");
                assert!(msg.contains("retry"), "err must be retryable: {msg}");
                saw_err = true;
            }
            Ev::BAcquired => saw_b = true,
        }
    }
    assert!(
        saw_err && saw_b,
        "need both events (err={saw_err}, b={saw_b})"
    );
    drop(held);
    mover.join().expect("mover thread");
    waiter.join().expect("writer B thread");
    assert!(!registry.any_move_in_progress());
}

/// Starvation: continuous writers (acquire/drop in a tight loop)
/// cannot starve finalization — writers arriving after
/// `move_wanted` queue, in-flight writers drain, and the move
/// finalizes well within the bound.
#[test]
fn continuous_writers_do_not_starve_finalization() {
    use std::sync::atomic::AtomicUsize;
    let tmp = tempfile::tempdir().expect("tempdir");
    let registry = registry_with_warm(tmp.path());
    let date = Date::new(2026, 12, 11).expect("date");
    let stop = Arc::new(AtomicBool::new(false));
    let acquisitions = Arc::new(AtomicUsize::new(0));
    let mut writers = Vec::new();
    for _ in 0..8 {
        let registry = Arc::clone(&registry);
        let stop = Arc::clone(&stop);
        let acquisitions = Arc::clone(&acquisitions);
        writers.push(std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let guard = registry.begin_write(date).expect("writer guard");
                acquisitions.fetch_add(1, Ordering::SeqCst);
                drop(guard);
            }
        }));
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while acquisitions.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "writers never ran");
        std::thread::sleep(Duration::from_millis(1));
    }
    let mut guard = registry.begin_move(date).expect("begin_move");
    let started = Instant::now();
    guard
        .begin_finalize_within(Duration::from_secs(10))
        .expect("finalization must not starve under continuous writers");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "finalization took {:?}",
        started.elapsed()
    );
    stop.store(true, Ordering::SeqCst);
    guard.open_writer_fence();
    drop(guard);
    for w in writers {
        w.join().expect("writer thread");
    }
    assert!(acquisitions.load(Ordering::SeqCst) > 0);
}

/// #524: a refused tier add (tier root owned by another live
/// server in this process) must leave nothing persisted in the
/// adding hot root: no `.tiers` record, so a later restart of the
/// same hot root WITHOUT `--tier` opens normally even after the
/// other server's root is removed.
#[test]
fn refused_tier_add_persists_nothing_524() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let live_root = tmp.path().join("live");
    let hot = tmp.path().join("outer");
    fs::create_dir_all(&live_root).expect("live root");
    // Server A lives on `live_root`.
    let a = crate::Database::open(&live_root).expect("A open");
    // B tries to add A's live root as its warm tier: refused.
    let refused =
        crate::Database::open_with_tiers(&hot, &[("warm".to_string(), live_root.clone())]);
    let err = match refused {
        Ok(_) => panic!("tier add of a root owned by a live server must refuse"),
        Err(e) => e,
    };
    eprintln!("524 refused add error: {err}");
    assert!(
        !hot.join(TIERS_FILE).exists(),
        "#524: refused tier add must not persist {} (found: {:?})",
        TIERS_FILE,
        fs::read_to_string(hot.join(TIERS_FILE))
    );
    drop(a);
    // Remove the other server's root entirely; B's hot root must
    // still open plainly (the pre-fix `.tiers` made this refuse
    // with "tier warm root ... is missing").
    fs::remove_dir_all(&live_root).expect("remove live root");
    let b = crate::Database::open(&hot).expect("B plain reopen after refused add");
    drop(b);
    eprintln!("524 CASES N=1 refused_add_no_persist=true reopen_ok=true");
}

/// #524 (happy path control): a successful tier add DOES persist
/// `.tiers`, and a later plain open reloads the tier.
#[test]
fn successful_tier_add_persists_tiers_524() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    fs::create_dir_all(&warm).expect("warm");
    let db = crate::Database::open_with_tiers(&hot, &[("warm".to_string(), warm.clone())])
        .expect("open with tier");
    let persisted = fs::read_to_string(hot.join(TIERS_FILE)).expect(".tiers persisted");
    assert!(
        persisted.contains("warm\t"),
        ".tiers content: {persisted:?}"
    );
    drop(db);
    let db2 = crate::Database::open(&hot).expect("plain reopen reloads tier");
    assert!(db2.tiers().tier_root("warm").is_some());
    drop(db2);
}

/// #524: a tier-add validation refusal (second tier overlaps the
/// hot root) must create NOTHING for the first, valid tier either:
/// all roots are validated before any directory is created.
#[test]
fn refused_tier_add_creates_no_tier_dirs_524() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let aaa = tmp.path().join("aaa");
    let inside_hot = hot.join("nested");
    fs::create_dir_all(&hot).expect("hot");
    let loaded = TierRegistry::load(
        &hot,
        &[
            ("aaa".to_string(), aaa.clone()),
            ("zzz".to_string(), inside_hot),
        ],
        true,
    );
    assert!(loaded.is_err(), "overlapping tier must refuse");
    assert!(
        !aaa.exists(),
        "#524: refused add must not create the valid tier's dir"
    );
    assert!(
        !hot.join(TIERS_FILE).exists(),
        "#524: refused add must not persist .tiers"
    );
}

/// #524: refused moves leave nothing persisted: unknown tier,
/// destination-exists and inside-fence authorization denial all
/// refuse before (or clean up after) any journal/location write.
#[test]
fn refused_moves_persist_nothing_524() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let registry = registry_with_warm(tmp.path());
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let date = Date::new(2026, 12, 11).expect("date");
    let src_dir = hot.join(date.to_string());
    fs::create_dir_all(src_dir.join("t")).expect("src date dir");
    fs::write(src_dir.join("t").join("f"), b"data").expect("src file");

    let no_journal = |reg_hot: &Path| -> bool {
        fs::read_dir(reg_hot)
            .expect("hot dir")
            .flatten()
            .all(|e| !e.file_name().to_string_lossy().starts_with(".tier-move-"))
    };
    let locations = || load_persisted_locations(&hot);

    // Unknown target tier.
    let err = registry
        .move_date(date, "bogus", MoveOptions::default())
        .expect_err("unknown tier must refuse");
    assert!(err.to_string().contains("unknown tier"), "{err}");
    assert!(no_journal(&hot), "unknown-tier move wrote a journal");
    assert!(
        locations().is_empty(),
        "unknown-tier move persisted a location"
    );
    assert!(
        src_dir.join("t").join("f").exists(),
        "source must stay intact"
    );

    // Destination already exists.
    let dst_dir = warm.join(date.to_string());
    fs::create_dir_all(dst_dir.join("t")).expect("dst date dir");
    fs::write(dst_dir.join("t").join("other"), b"other").expect("dst file");
    let err = registry
        .move_date(date, "warm", MoveOptions::default())
        .expect_err("existing destination must refuse");
    assert!(err.to_string().contains("already exists"), "{err}");
    assert!(no_journal(&hot), "dst-exists move wrote a journal");
    assert!(
        locations().is_empty(),
        "dst-exists move persisted a location"
    );
    assert!(
        src_dir.join("t").join("f").exists() && dst_dir.join("t").join("other").exists(),
        "both copies must stay intact"
    );
    fs::remove_dir_all(&dst_dir).expect("remove dst");

    // Authorization denied inside the finalization fence: the
    // copy happened, but staging + journal must be cleaned up and
    // no location switch persisted.
    let deny = |_d: Date| -> Result<()> { Err(Error::Repl("denied-524".to_string())) };
    let opts = MoveOptions {
        finalize_check: Some(&deny),
        ..MoveOptions::default()
    };
    let err = registry
        .move_date(date, "warm", opts)
        .expect_err("fence denial must refuse the move");
    assert!(err.to_string().contains("denied-524"), "{err}");
    assert!(no_journal(&hot), "denied move left a journal");
    assert!(locations().is_empty(), "denied move persisted a location");
    assert!(!warm.join(STAGING_DIR).exists(), "denied move left staging");
    assert!(!dst_dir.exists(), "denied move published a destination");
    assert!(
        src_dir.join("t").join("f").exists(),
        "source must stay intact"
    );

    // Refused policy (unknown tier) leaves `.tier-policy` untouched.
    registry
        .set_policy(vec![("warm".to_string(), 30)])
        .expect("valid policy");
    let before = fs::read_to_string(hot.join(POLICY_FILE)).expect("policy file");
    let err = registry
        .set_policy(vec![("bogus".to_string(), 7)])
        .expect_err("unknown-tier policy must refuse");
    assert!(err.to_string().contains("unknown tier"), "{err}");
    assert_eq!(
        fs::read_to_string(hot.join(POLICY_FILE)).expect("policy file after refusal"),
        before,
        "refused policy must not rewrite .tier-policy"
    );
    assert_eq!(registry.policy(), vec![("warm".to_string(), 30)]);
    eprintln!("524 MOVE CASES N=4 refusals_clean=true");
}

#[test]
fn today_date_local_matches_session_zone_conversion() {
    let zone = crate::sql::tz::current_zone();
    let wall = zone.utc_to_wall(crate::sql::value::now_ns());
    let days = wall.div_euclid(86_400_000_000_000);
    let (y, m, d) = crate::sql::value::civil_from_days(days);
    let expected = Date::new(y as u16, m as u8, d as u8).expect("date");
    assert_eq!(today_date_local(), expected);
}
