use super::*;
use crate::partition::{journal_parse, CopyJournalRecord};

/// F2 (durability audit): `discard` must STRICT-sync the journal
/// dir. Best-effort let a discarded COMMIT resurrect after power
/// loss and redo over the rollback; the injected dir-sync fault
/// must now surface as an Err (before the fix it was swallowed).
#[test]
fn copy_journal_discard_surfaces_dir_sync_failure() {
    let dir = tempfile::tempdir().expect("tempdir");
    let journal = CopyJournal::create(dir.path(), 99, "trades", 1).expect("create");
    crate::partition::set_sync_dir_fault(true);
    let res = journal.discard();
    crate::partition::set_sync_dir_fault(false);
    assert!(
        res.is_err(),
        "discard must fail when the strict dir sync fails, got {res:?}"
    );
    assert!(
        !copy_journal_path(dir.path(), 99).exists(),
        "unlink happens before the dir sync"
    );
}

#[test]
fn copy_journal_writer_roundtrip_and_discard() {
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::parse("2026.12.11").expect("date");
    let mut journal = CopyJournal::create(dir.path(), 42, "trades", 1).expect("create");
    journal.touch(date, TxPlacement::InPlace, 5).expect("touch");
    journal
        .commit(
            "trades",
            1,
            &[TxPartitionCommit {
                date,
                placement: TxPlacement::InPlace,
                start_row: 5,
                row_count: 3,
            }],
        )
        .expect("commit");

    let bytes = std::fs::read(copy_journal_path(dir.path(), 42)).expect("read journal");
    let records = journal_parse(&bytes);
    assert_eq!(
        records,
        vec![
            CopyJournalRecord::Begin {
                txid: 42,
                table: "trades".to_string(),
                schema_version: 1,
            },
            CopyJournalRecord::Touch {
                txid: 42,
                date,
                placement: 0,
                start_row: 5,
            },
            CopyJournalRecord::Commit {
                txid: 42,
                table: "trades".to_string(),
                schema_version: 1,
                partitions: vec![(date, 0, 5, 3)],
            },
        ]
    );

    journal.discard().expect("discard");
    assert!(
        !copy_journal_path(dir.path(), 42).exists(),
        "discard deletes the journal file"
    );
}

fn tx_test_engine(dir: &Path) -> Arc<crate::Engine> {
    let engine = Arc::new(crate::Engine::open(dir).expect("engine"));
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 1.0), \
                 ('2026-12-11 10:00:01', 'MSFT', 2.0)",
        )
        .expect("seed");
    engine
}

/// Residual risk from review-drain-400 (A3): if the live-cut
/// refusal ever fires inside `tx_discard_registered` (its
/// `start_row` is normally the pre-tx watermark, so it cannot
/// in serialized operation), the discard must STILL finish its
/// cleanup — registry entry removed, blocked watermark rebuilt
/// — and only then surface the error. Crafted here by
/// registering an InPlace partition at start_row 0 over a
/// partition whose published watermark is 2 (seed), so the
/// discard's live cut to 0 is refused. Pre-fix: the `?` after
/// the truncate returned early, the registry entry survived,
/// and a second discard failed the same way.
#[test]
fn tx_discard_registered_cleans_registry_when_live_cut_refused_414() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = tx_test_engine(dir.path());
    let date = Date::parse("2026.12.11").expect("date");
    let version = engine
        .lookup_table("trades")
        .expect("lookup trades")
        .schema_version();
    let txid = 777_001u64;
    engine
        .tx_begin_local(txid, "trades", version)
        .expect("tx begin local");
    {
        let mut reg = engine.tx_registry_lock();
        let tx = reg.txs.get_mut(&txid).expect("registered tx");
        tx.partitions.insert(
            date,
            TxPartitionState {
                placement: TxPlacement::InPlace,
                start_row: 0,
                rows_so_far: 0,
                allocated_start: None,
                mem_columns: Vec::new(),
            },
        );
    }
    let first = engine.tx_discard_registered(txid);
    let err = first.expect_err("live cut below published watermark must be refused");
    assert!(
        err.to_string().contains("#414"),
        "refusal must name #414, got: {err}"
    );
    // Published rows intact (refusal happens before any cut).
    let counted = engine
        .execute("SELECT COUNT(*) FROM trades")
        .expect("count after refused discard");
    let crate::QueryResult::Rows(rs) = counted else {
        panic!("expected rows, got {counted:?}");
    };
    let got: Vec<i64> = rs
        .rows()
        .iter()
        .map(|row| match &row[0] {
            crate::Value::Long(v) => *v,
            other => panic!("expected Long count, got {other:?}"),
        })
        .collect();
    assert_eq!(got, vec![2], "seed rows must survive the refused cut");
    // Cleanup ran despite the error: the registry entry is gone,
    // so a second discard is an idempotent no-op, not a retry
    // of the same refusal.
    assert!(
        !engine.tx_registry_lock().txs.contains_key(&txid),
        "registry entry must be removed even when the live cut is refused"
    );
    engine
        .tx_discard_registered(txid)
        .expect("second discard after cleanup must be Ok");
}

fn tx_test_chunk(date: Date, start_row: u64, rows: usize) -> TxPartitionChunk {
    TxPartitionChunk {
        date,
        placement: TxPlacement::InPlace,
        start_row,
        columns: vec![
            ColumnData::Timestamp(
                (0..rows)
                    .map(|i| 1_765_440_000_000_000_000 + i as i64)
                    .collect(),
            ),
            ColumnData::SymbolStr(vec![Some("NVDA".to_string()); rows]),
            ColumnData::Float(vec![9.0; rows]),
        ],
    }
}

/// #338: a TxChunk whose BEGIN never reached the replayed
/// registry (pruned below the replay floor, or its discard
/// outcome evicted from the bounded cache) is skipped with a
/// recorded outcome — never a restart-fatal LogGap. Later
/// chunks and the commit skip via the outcome peek. A sequence
/// gap for a KNOWN tx still fails loud.
#[test]
fn tx_chunk_unknown_tx_skipped_at_replay() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = tx_test_engine(&root);
    let date = Date::new(2026, 12, 11).expect("date");

    engine
        .apply_tx_chunk(9999, 0, &[tx_test_chunk(date, 2, 2)])
        .expect("unknown-tx chunk 0 skipped, not LogGap");
    engine
        .apply_tx_chunk(9999, 1, &[tx_test_chunk(date, 4, 2)])
        .expect("unknown-tx chunk 1 skipped via recorded outcome");
    let published = engine
        .apply_tx_commit(9999, "trades", 1, &[], 0)
        .expect("unknown-tx commit poison-skips");
    assert!(published.is_empty(), "discarded tx publishes nothing");
    match engine.take_tx_outcome(9999) {
        Some(TxOutcome::Failed(msg)) => {
            assert!(msg.contains("unknown tx"), "outcome names the cause: {msg}");
        }
        other => panic!("expected Failed outcome, got {other:?}"),
    }

    engine.tx_begin_local(7003, "trades", 1).expect("begin");
    let gap = engine.apply_tx_chunk(7003, 5, &[tx_test_chunk(date, 2, 1)]);
    assert!(
        matches!(gap, Err(crate::Error::LogGap(_))),
        "known-tx sequence gap still fails loud: {gap:?}"
    );
}

fn tx_test_segment_chunk(date: Date, rows: usize) -> TxPartitionChunk {
    TxPartitionChunk {
        date,
        placement: TxPlacement::Segment,
        start_row: 0,
        columns: vec![
            ColumnData::Timestamp(
                (0..rows)
                    .map(|i| 1_765_440_000_000_000_000 + i as i64)
                    .collect(),
            ),
            ColumnData::SymbolStr(vec![Some("NVDA".to_string()); rows]),
            ColumnData::Float(vec![9.0; rows]),
        ],
    }
}

/// Issue #418: landing the first COPY segment into a brand-new
/// date partition creates `<root>/<date>/trades`; the new entries
/// (table in date dir, date in root) must be journaled with a
/// strict parent sync before the land can count as durable. With
/// the dir-sync fault armed the land must FAIL — on the pre-fix
/// tree no parent sync was attempted at all and it succeeded,
/// leaving acked rows in a partition a power loss could drop
/// wholesale. Issue #426: a RETRY with the fault still armed must
/// also fail — the failed first attempt must not leave leftover
/// directories a retry can ack into without syncing (rollback +
/// unproven registry). N=3 cases (fault, armed retry, clean).
#[test]
fn segment_land_new_date_syncs_parent_dirs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = tx_test_engine(&root);
    let date = Date::new(2026, 3, 9).expect("date");
    assert!(
        !root.join(date.to_string()).exists(),
        "test premise: the date dir must not exist yet"
    );
    engine.tx_begin_local(7301, "trades", 1).expect("begin");
    crate::partition::set_sync_dir_fault(true);
    let res = engine.tx_land_local_chunk(7301, 0, &[tx_test_segment_chunk(date, 2)]);
    crate::partition::set_sync_dir_fault(false);
    assert!(
        res.is_err(),
        "segment land into a NEW date must sync its parent dirs; \
             a dir-sync failure must fail the land, got {res:?}"
    );
    // #426: the failed attempt rolled its created chain back
    // (empty-only removal), so no unsynced leftover partition
    // remains for a retry to ack into.
    assert!(
        !root.join(date.to_string()).join("trades").is_dir(),
        "failed land must not leave the created partition dir behind"
    );
    // #426: retry with the fault STILL armed must fail again —
    // it must re-attempt the parent syncs (recreating the
    // chain), never ack rows into leftover directories.
    engine
        .tx_begin_local(7302, "trades", 1)
        .expect("begin armed retry");
    crate::partition::set_sync_dir_fault(true);
    let res2 = engine.tx_land_local_chunk(7302, 0, &[tx_test_segment_chunk(date, 2)]);
    crate::partition::set_sync_dir_fault(false);
    assert!(
        res2.is_err(),
        "retry with dir-sync fault armed must re-sync parents and fail, got {res2:?}"
    );
    // Clean retry under a fresh tx lands and creates the partition.
    engine
        .tx_begin_local(7304, "trades", 1)
        .expect("begin clean retry");
    engine
        .tx_land_local_chunk(7304, 0, &[tx_test_segment_chunk(date, 2)])
        .expect("clean segment land into the new date");
    assert!(
        root.join(date.to_string()).join("trades").is_dir(),
        "partition dir created by the clean land"
    );
}

/// Issue #418 (fewest syncs): landing a segment into a partition
/// that already exists needs no parent-dir sync — with the
/// dir-sync fault armed the land still succeeds, so the hot
/// existing-partition path pays no extra fsync.
#[test]
fn segment_land_existing_date_needs_no_parent_sync() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = tx_test_engine(&root);
    let date = Date::new(2026, 12, 11).expect("date");
    assert!(
        root.join(date.to_string()).join("trades").is_dir(),
        "test premise: the seeded partition exists"
    );
    engine.tx_begin_local(7303, "trades", 1).expect("begin");
    crate::partition::set_sync_dir_fault(true);
    let res = engine.tx_land_local_chunk(7303, 0, &[tx_test_segment_chunk(date, 2)]);
    crate::partition::set_sync_dir_fault(false);
    assert!(
        res.is_ok(),
        "segment land into an EXISTING partition must not sync parents, got {res:?}"
    );
}

/// Review item 2: discard must truncate the in-place tail (under
/// `commit_guard`) BEFORE removing the tx from the registry, so
/// a concurrent rebuild can never drop the registry hold while
/// the tail is still physically present. With the commit lock
/// held externally, the abort thread must block and the tx must
/// stay registered until truncation happens.
#[test]
fn tx_discard_truncates_before_deregistering() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = tx_test_engine(&root);
    let date = Date::new(2026, 12, 11).expect("date");
    engine.tx_begin_local(7001, "trades", 1).expect("begin");
    engine
        .tx_land_local_chunk(7001, 0, &[tx_test_chunk(date, 2, 2)])
        .expect("land");
    let handle = engine.lookup_table("trades").expect("handle");
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        4,
        "seed 2 + invisible tail 2"
    );

    let held = handle.commit_guard();
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    {
        let eng = Arc::clone(&engine);
        std::thread::spawn(move || {
            let _ = eng.tx_abort_local(7001);
            let _ = tx.send(());
        });
    }
    std::thread::sleep(std::time::Duration::from_millis(500));
    let still_registered = engine.open_tx_ids_snapshot().contains(&7001);
    let abort_blocked = rx.try_recv().is_err();
    drop(held);
    rx.recv_timeout(std::time::Duration::from_secs(15))
        .expect("abort completes after commit lock release");
    assert!(
        still_registered,
        "tx deregistered before its tail was truncated"
    );
    assert!(
        abort_blocked,
        "discard did not wait for the commit lock to truncate"
    );
    assert!(!engine.open_tx_ids_snapshot().contains(&7001));
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        2,
        "tail truncated back to seed"
    );
}

/// Review item 2 (table-gone branch): discarding a tx whose
/// table was dropped cleans its staging files and registry
/// state instead of stranding them.
#[test]
fn tx_discard_table_gone_cleans_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = tx_test_engine(&root);
    let date = Date::new(2026, 12, 11).expect("date");
    engine.tx_begin_local(7002, "trades", 1).expect("begin");
    engine
        .tx_land_local_chunk(7002, 0, &[tx_test_chunk(date, 2, 1)])
        .expect("land");

    engine.execute("DROP TABLE trades").expect("drop");
    engine.tx_abort_local(7002).expect("abort table-gone tx");
    assert!(
        !engine.open_tx_ids_snapshot().contains(&7002),
        "table-gone tx deregistered"
    );
    let part_root = root.join(date.to_string()).join("trades");
    let staging_left = std::fs::read_dir(&part_root)
        .map(|rd| {
            rd.flatten()
                .filter(|e| {
                    e.file_name()
                        .to_str()
                        .is_some_and(|n| n.starts_with(".seg-7002--"))
                })
                .count()
        })
        .unwrap_or(0);
    assert_eq!(staging_left, 0, "table-gone discard deletes staging");
}

/// Issue #303: a Segment COPY chunk landing in a brand-new
/// partition must write NO `.schema` (metadata is a commit-publish
/// act), so a tx aborted before commit leaves no skeleton for
/// verify-data to flag; committing the same shape writes the
/// `.schema` and merges the rows; and aborting a second tx
/// against the now-committed day leaves committed rows untouched.
#[test]
fn segment_land_writes_no_schema_until_commit_and_abort_leaves_no_skeleton() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = tx_test_engine(&root);
    let date = Date::new(2024, 1, 1).expect("date");
    let part_root = root.join(date.to_string()).join("trades");
    let seg_chunk = |rows: usize| TxPartitionChunk {
        date,
        placement: TxPlacement::Segment,
        start_row: 0,
        columns: vec![
            ColumnData::Timestamp(
                (0..rows)
                    .map(|i| 1_704_067_200_000_000_000 + i as i64)
                    .collect(),
            ),
            ColumnData::SymbolStr(vec![Some("NVDA".to_string()); rows]),
            ColumnData::Float(vec![9.0; rows]),
        ],
    };

    // Land into the new day, then abort: no `.schema`, no staging.
    engine.tx_begin_local(7101, "trades", 1).expect("begin");
    engine
        .tx_land_local_chunk(7101, 0, &[seg_chunk(2)])
        .expect("segment land");
    assert!(
        part_root.join(".seg-7101--ts").exists(),
        "segment bytes landed invisibly"
    );
    assert!(
        !part_root.join(".schema").exists(),
        "land must not write partition metadata before commit (#303)"
    );
    engine.tx_abort_local(7101).expect("abort");
    assert!(
        !part_root.join(".seg-7101--ts").exists(),
        "abort deletes segment staging"
    );
    assert!(
        !part_root.join(".schema").exists(),
        "abort of an uncommitted new-day COPY leaves no skeleton"
    );

    // Land again and commit: `.schema` appears at publish and the
    // rows merge into live files.
    engine.tx_begin_local(7102, "trades", 1).expect("begin");
    engine
        .tx_land_local_chunk(7102, 0, &[seg_chunk(2)])
        .expect("segment land");
    engine
        .apply_tx_commit(
            7102,
            "trades",
            1,
            &[crate::repl::record::TxPartitionCommit {
                date,
                placement: TxPlacement::Segment,
                start_row: 0,
                row_count: 2,
            }],
            0,
        )
        .expect("segment commit");
    assert!(part_root.join(".schema").exists(), "commit writes .schema");
    let handle = engine.lookup_table("trades").expect("handle");
    assert_eq!(handle.row_count_for_date(date).expect("rows"), 2);

    // Mixed case: a second tx lands in the same (now committed)
    // day and aborts; committed rows are never touched.
    engine.tx_begin_local(7103, "trades", 1).expect("begin");
    engine
        .tx_land_local_chunk(7103, 0, &[seg_chunk(1)])
        .expect("segment land same day");
    engine.tx_abort_local(7103).expect("abort second tx");
    assert_eq!(
        handle.row_count_for_date(date).expect("rows"),
        2,
        "committed rows survive a rolled-back same-day COPY"
    );
    // #556: the start-0 commit publishes by CURRENT flip, so live
    // columns sit in the resolved generation dir, not the root.
    let live_storage = crate::partition::resolve_storage_dir(&part_root);
    assert_eq!(
        std::fs::metadata(live_storage.join("ts"))
            .expect("live ts")
            .len(),
        16,
        "live column bytes untouched by same-day abort"
    );

    // Whole-tree verify (the verify-data walk) is clean.
    let reports = crate::partition::verify_data_dir(&root).expect("verify walk");
    assert!(!reports.is_empty());
    for (path, report) in &reports {
        assert!(
            report.corruption().is_none(),
            "verify-data must be clean after segment aborts, corruption at {}",
            path.display()
        );
    }
    eprintln!("segment skeleton cases examined: N=3");
}

/// KNOWN BUG (DELETE design §1.7, task 5b owns the fix — do not
/// "fix" this by editing the abort path here): TX-abort
/// truncation cuts the wrong rows when a seal runs while an
/// in-place TX tail is open. `tx_discard_registered` truncates
/// the partition to the recorded `start_row`, assuming nothing
/// permuted it since; the append-triggered auto-seal now holds
/// off such partitions (`set_auto_seal_hold`, taken at chunk
/// land), but the standalone explicit seal path does not: it
/// consults neither the hold nor `tx_must_defer_seal` (only
/// replicated apply defers), so `SEAL TABLE` permutes the
/// partition *including the invisible TX tail*, and the abort
/// cut then lands in sealed order — tail rows survive, pre-TX
/// rows are discarded, silently.
///
/// Expected (correct) behaviour after the task-5b fix
/// (standalone seal defers/discards while an InPlace tail is
/// open, §8.4.3 / §12): abort restores exactly the pre-TX row
/// set {101..=106}. Today this test fails with the
/// sealed-prefix set {101,103,105,201,202,203} — that failure
/// is the bug report. Remove `#[ignore]` when 5b lands the
/// deferral.
#[test]
#[ignore = "known bug (DELETE §1.7): TX abort truncates wrong rows after a standalone seal permutes an open InPlace tail; fix owned by task 5b"]
fn tx_abort_after_auto_seal_keeps_exactly_pre_tx_rows() {
    use crate::sql::value::parse_timestamp_ns;
    use crate::Value;

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = crate::Engine::open(dir.path()).expect("disk engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)")
        .expect("create clustered");
    let date = Date::parse("2026.12.01").expect("date");
    // Pre-TX rows: BBB interned first (id 0), AAA second (id 1),
    // so a seal sorts BBB before AAA regardless of append order.
    for (ts, sym, n) in [
        ("2026-12-01 10:00:00", "BBB", 101),
        ("2026-12-01 10:01:00", "AAA", 102),
        ("2026-12-01 10:02:00", "BBB", 103),
        ("2026-12-01 10:03:00", "AAA", 104),
        ("2026-12-01 10:04:00", "BBB", 105),
        ("2026-12-01 10:05:00", "AAA", 106),
    ] {
        engine
            .execute(&format!("INSERT INTO t VALUES ('{ts}', '{sym}', {n})"))
            .expect("pre-TX insert");
    }
    // In-place TX tail at start_row 6: BBB rows with earlier
    // timestamps (09:00) and marker values 201..=203. Sealed,
    // they sort into the prefix — exactly what makes a blind
    // truncate-to-6 abort keep the wrong rows.
    let txid = 99;
    engine.tx_begin_local(txid, "t", 1).expect("tx begin");
    let tail_ts: Vec<i64> = [
        "2026-12-01 09:00:00",
        "2026-12-01 09:01:00",
        "2026-12-01 09:02:00",
    ]
    .iter()
    .map(|s| parse_timestamp_ns(s).expect("ts"))
    .collect();
    engine
        .apply_tx_chunk(
            txid,
            0,
            &[TxPartitionChunk {
                date,
                placement: TxPlacement::InPlace,
                start_row: 6,
                columns: vec![
                    ColumnData::Timestamp(tail_ts),
                    ColumnData::SymbolStr(vec![
                        Some("BBB".to_string()),
                        Some("BBB".to_string()),
                        Some("BBB".to_string()),
                    ]),
                    ColumnData::Long(vec![201, 202, 203]),
                ],
            }],
        )
        .expect("tx chunk lands invisibly");
    // Seal trigger: the append-triggered auto-seal is held off
    // this partition (chunk land took the hold; a newer-date
    // INSERT would defer), but the standalone explicit SEAL
    // path consults neither the hold nor the TX registry, so
    // it permutes D1 including its invisible TX tail.
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-01'")
        .expect("explicit seal permutes the open-tail partition");
    let part_root = dir.path().join("2026.12.01").join("t");
    assert!(
        part_root.join(crate::partition::CURRENT_FILE).exists(),
        "explicit seal must have flipped CURRENT for the bug to engage"
    );
    // Abort: must restore exactly the pre-TX rows.
    engine.apply_tx_abort(txid).expect("tx abort");
    let result = engine
        .execute("SELECT n FROM t WHERE ts >= '2026-12-01' AND ts < '2026-12-02' ORDER BY n")
        .expect("select after abort");
    let crate::QueryResult::Rows(rs) = result else {
        panic!("expected rows, got {result:?}");
    };
    let got: Vec<i64> = rs
        .rows()
        .iter()
        .map(|row| match &row[0] {
            Value::Long(v) => *v,
            other => panic!("expected Long n, got {other:?}"),
        })
        .collect();
    assert_eq!(
        got,
        vec![101, 102, 103, 104, 105, 106],
        "abort after standalone seal must keep exactly the pre-TX rows \
             (bug: sealed-prefix truncation keeps TX tail 201..=203 \
             and drops pre-TX AAA rows)"
    );
}

// -----------------------------------------------------------------
// Standalone VACUUM deferral under an open in-place COPY tail
// (mirror of the replicated VacuumPartition barrier in apply):
// a vacuum flip permutes physical rows, which would scramble
// the tail's recorded start_row — commit would publish against
// shifted rows and abort-truncate would cut the wrong rows.
// Standalone VACUUM must defer to the pending-vacuum queue and
// drain exactly on tx resolution.
// -----------------------------------------------------------------

fn standalone_vacuum_defer_setup(
    txid: u64,
) -> (tempfile::TempDir, Arc<crate::Engine>, Date, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = tx_test_engine(&root);
    let date = Date::new(2026, 12, 11).expect("date");
    // One tombstone (px 1.0): a vacuum has reclaimable waste.
    engine
        .execute("DELETE FROM trades WHERE px < 2.0")
        .expect("delete");
    engine.tx_begin_local(txid, "trades", 1).expect("begin");
    engine
        .tx_land_local_chunk(txid, 0, &[tx_test_chunk(date, 2, 2)])
        .expect("land in-place tail");
    let part_root = root.join(date.to_string()).join("trades");
    (dir, engine, date, part_root)
}

fn select_px(engine: &crate::Engine) -> Vec<f64> {
    let result = engine
        .execute("SELECT px FROM trades ORDER BY px")
        .expect("select px");
    let crate::QueryResult::Rows(rs) = result else {
        panic!("expected rows, got {result:?}");
    };
    rs.rows()
        .iter()
        .map(|row| match &row[0] {
            crate::Value::Float(v) => *v,
            other => panic!("expected Float px, got {other:?}"),
        })
        .collect()
}

fn wait_standalone_vacuum_drained(part_root: &Path) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while part_root.join(".deleted").exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "deferred standalone vacuum did not drain after tx resolution"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[test]
fn standalone_vacuum_defers_under_inplace_tail_abort_exact() {
    let (_dir, engine, date, part_root) = standalone_vacuum_defer_setup(7201);
    assert_eq!(select_px(&engine), vec![2.0], "tail invisible pre-vacuum");
    let handle = engine.lookup_table("trades").expect("handle");
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        4,
        "seed 2 + invisible tail 2"
    );

    // VACUUM must defer (pending queue), not flip under the tail.
    engine
        .execute("VACUUM TABLE trades FOR DATE '2026-12-11'")
        .expect("vacuum defers");
    assert!(
        part_root.join(".deleted").exists(),
        "vacuum must not publish while the in-place tail is open"
    );
    assert_eq!(select_px(&engine), vec![2.0]);

    // Abort truncates the tail, then drains the deferred vacuum.
    engine.tx_abort_local(7201).expect("abort");
    wait_standalone_vacuum_drained(&part_root);
    assert_eq!(
        select_px(&engine),
        vec![2.0],
        "survivor exact after abort + drained vacuum"
    );
    // Post-abort INSERT lands exactly after the survivors: no
    // resurrected tail bytes, no phantom row.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'AAPL', 7.0)")
        .expect("post-abort insert");
    assert_eq!(select_px(&engine), vec![2.0, 7.0]);
}

#[test]
fn standalone_vacuum_defers_under_inplace_tail_commit_exact() {
    let (_dir, engine, date, part_root) = standalone_vacuum_defer_setup(7202);
    engine
        .execute("VACUUM TABLE trades FOR DATE '2026-12-11'")
        .expect("vacuum defers");
    assert!(
        part_root.join(".deleted").exists(),
        "vacuum must not publish while the in-place tail is open"
    );

    // Standalone commit exactly as the COPY frontend sequences
    // it: reentrant commit lock across merge + visibility
    // publish (so the drained vacuum's publish, which takes the
    // same lock, adjusts an already-published watermark), then
    // the deferred live fsync completion.
    let parts = [TxPartitionCommit {
        date,
        placement: TxPlacement::InPlace,
        start_row: 2,
        row_count: 2,
    }];
    let handle = engine.lookup_table("trades").expect("handle");
    let targets = {
        let _commit = handle.commit_guard();
        let targets = engine
            .tx_commit_local(7202, "trades", 1, &parts)
            .expect("commit");
        let batch: Vec<(Date, usize)> = targets.iter().map(|(_, d, r)| (*d, *r)).collect();
        handle.publish_visible_batch(&batch);
        targets
    };
    assert_eq!(targets.len(), 1, "one published partition target");
    engine
        .tx_finish_deferred_sync(&handle, 7202, &parts)
        .expect("deferred sync");
    wait_standalone_vacuum_drained(&part_root);
    assert_eq!(
        select_px(&engine),
        vec![2.0, 9.0, 9.0],
        "survivor + committed tail exact after drained vacuum"
    );
}

fn tx_test_var_engine(dir: &Path) -> Arc<crate::Engine> {
    let engine = Arc::new(crate::Engine::open(dir).expect("engine"));
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, n NUMERIC)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 1), \
                 ('2026-12-11 10:00:01', 'MSFT', 2)",
        )
        .expect("seed");
    engine
}

/// A TX abort must cut back BOTH files of a variable numeric
/// column: no offsets or blob residue from the invisible tail may
/// survive (design §5.4, task N6 proving test).
#[test]
fn tx_abort_truncates_numeric_var_pair() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = tx_test_var_engine(&root);
    let date = Date::new(2026, 12, 11).expect("date");
    let part_root = root.join(date.to_string()).join("trades");
    let storage = crate::partition::resolve_storage_dir(&part_root);
    let offsets_path = storage.join("n");
    let blob_path = PathBuf::from(crate::types::var_blob_file_name(
        &offsets_path.to_string_lossy(),
    ));
    let committed_offsets = std::fs::read(&offsets_path).expect("committed offsets");
    let committed_blob = std::fs::read(&blob_path).expect("committed blob");

    engine.tx_begin_local(7120, "trades", 1).expect("begin");
    let chunk = TxPartitionChunk {
        date,
        placement: TxPlacement::InPlace,
        start_row: 2,
        columns: vec![
            ColumnData::Timestamp((0..2).map(|i| 1_765_440_000_000_000_000 + i).collect()),
            ColumnData::SymbolStr(vec![Some("NVDA".to_string()); 2]),
            ColumnData::NumericVar(vec![Some(crate::Decimal::from_i64(99)); 2]),
        ],
    };
    engine
        .tx_land_local_chunk(7120, 0, &[chunk])
        .expect("land var tail");
    let handle = engine.lookup_table("trades").expect("handle");
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        4,
        "invisible var tail is physically present before abort"
    );

    engine.tx_abort_local(7120).expect("abort");
    assert_eq!(
        handle.physical_row_count_for_date(date).expect("physical"),
        2,
        "abort restores the committed row count"
    );
    assert_eq!(
        std::fs::read(&offsets_path).expect("offsets after abort"),
        committed_offsets,
        "no offsets residue"
    );
    assert_eq!(
        std::fs::read(&blob_path).expect("blob after abort"),
        committed_blob,
        "no blob residue"
    );
}

/// The chunked-DELETE blocked watermark: `blocked_before` tracks
/// the earliest open delete's `Begin` seq, so snapshot seq clamps
/// below it while staging is in flight and releases once the
/// delete resolves (marker or abort). A resolved txid never
/// reopens staging.
#[test]
fn delete_registry_blocked_watermark_tracks_open_deletes() {
    fn staging(first_seq: u64) -> DeleteStaging {
        DeleteStaging {
            table: "t".to_string(),
            schema_version: 1,
            first_seq,
            partitions: std::collections::BTreeMap::new(),
        }
    }
    let mut reg = DeleteRegistry::default();
    assert_eq!(reg.blocked_before(), 0, "no open deletes: unblocked");
    reg.txs.insert(11, staging(50));
    assert_eq!(reg.blocked_before(), 50);
    reg.txs.insert(12, staging(30));
    assert_eq!(
        reg.blocked_before(),
        30,
        "earliest Begin pins the watermark"
    );
    reg.mark_resolved(12);
    reg.txs.remove(&12);
    assert_eq!(reg.blocked_before(), 50, "next-earliest delete takes over");
    assert!(reg.resolved.contains(&12));
    reg.txs.remove(&11);
    assert_eq!(reg.blocked_before(), 0, "all resolved: watermark released");
}

/// N2: explicit SQL transactions (staged INSERT, SAVEPOINT rollback,
/// UPDATE, COMMIT) must take the same TierWriteGuard
/// as autocommit writes and must not deadlock with a concurrent
/// rate-limited MOVE. Before the fix, tx landing/commit bypassed the
/// move fence: a concurrent MOVE raced the `.seg-*` files with ENOENT
/// (or a drain took a layout guard while holding a write guard and
/// deadlocked against the MOVE waiting for active == 0).
#[test]
fn n2_explicit_tx_savepoint_update_commit_during_move() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("hot");
    let warm = dir.path().join("warm");
    let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<(i64, i64), String>>();
    let hot_bg = hot.clone();
    let warm_bg = warm.clone();
    std::thread::spawn(move || {
        let engine = match crate::Engine::open_with_options(
            &hot_bg,
            crate::EngineOptions {
                tiers: vec![("warm".to_string(), warm_bg.clone())],
                tier_move_rate_bytes_per_sec: 12_000,
                ..Default::default()
            },
        ) {
            Ok(e) => Arc::new(e),
            Err(e) => {
                let _ = tx.send(Err(format!("open: {e}")));
                return;
            }
        };
        if let Err(e) = engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        {
            let _ = tx.send(Err(format!("create: {e}")));
            return;
        }
        for chunk in 0..6 {
            let mut vals = String::new();
            for j in 0..200 {
                let i = chunk * 200 + j;
                if !vals.is_empty() {
                    vals.push_str(", ");
                }
                vals.push_str(&format!(
                    "('2026-12-11 10:{:02}:{:02}', 'S{}', {:.2})",
                    (i / 60) % 60,
                    i % 60,
                    i % 37,
                    100.0 + (i % 100) as f64
                ));
            }
            if let Err(e) = engine.execute(&format!("INSERT INTO trades VALUES {vals}")) {
                let _ = tx.send(Err(format!("seed: {e}")));
                return;
            }
        }
        let date = Date::new(2026, 12, 11).expect("date");
        let staged = |sym: &str, px: f64| {
            vec![(
                date,
                vec![
                    ColumnData::Timestamp(vec![1_796_947_200_000_000_000]),
                    ColumnData::SymbolStr(vec![Some(sym.to_string())]),
                    ColumnData::Float(vec![px]),
                ],
            )]
        };
        let mover = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || engine.execute("MOVE PARTITION '2026-12-11' TO TIER warm"))
        };
        std::thread::sleep(std::time::Duration::from_millis(100));
        let sid = 8801u64;
        const ROUNDS: i64 = 6;
        for round in 0..ROUNDS {
            engine.explicit_tx_begin(sid);
            if let Err(e) =
                engine.explicit_tx_stage(sid, "trades", staged("LIVE", 1_000_000.0 + round as f64))
            {
                let _ = tx.send(Err(format!("stage A: {e}")));
                return;
            }
            if let Err(e) = engine.explicit_tx_savepoint(sid, "sp") {
                let _ = tx.send(Err(format!("savepoint: {e}")));
                return;
            }
            if let Err(e) = engine.explicit_tx_stage(sid, "trades", staged("DROPPED", 2_000_000.0))
            {
                let _ = tx.send(Err(format!("stage B: {e}")));
                return;
            }
            if let Err(e) = engine.explicit_tx_rollback_to_savepoint(sid, "sp") {
                let _ = tx.send(Err(format!("rollback to sp: {e}")));
                return;
            }
            // UPDATE inside a block stages into the session disk
            // overlay (it does not publish-first staged inserts):
            // row A therefore stays staged until COMMIT. This is
            // the merged mainline semantics — the same SQL on
            // pristine main and PostgreSQL publishes A and C and
            // discards B, which the final counts below assert.
            if let Err(e) =
                engine.execute_in_session("UPDATE trades SET px = px + 0.5 WHERE sym = 'S0'", sid)
            {
                let _ = tx.send(Err(format!("update: {e}")));
                return;
            }
            if let Err(e) =
                engine.explicit_tx_stage(sid, "trades", staged("LIVE", 3_000_000.0 + round as f64))
            {
                let _ = tx.send(Err(format!("stage C: {e}")));
                return;
            }
            match engine.explicit_tx_commit(sid, None) {
                // A (staged before the savepoint) and C (stage
                // after the UPDATE) publish here; B was discarded
                // by ROLLBACK TO sp and must never reappear (the
                // dropped-count assertion below proves it).
                Ok(2) => {}
                Ok(n) => {
                    let _ = tx.send(Err(format!("commit round {round}: published {n}")));
                    return;
                }
                Err(e) => {
                    let _ = tx.send(Err(format!("commit round {round}: {e}")));
                    return;
                }
            }
        }
        if let Err(e) = mover.join().expect("mover thread") {
            let _ = tx.send(Err(format!("move: {e}")));
            return;
        }
        let text_count = |sql: &str| -> std::result::Result<i64, String> {
            match engine.execute(sql) {
                Ok(crate::QueryResult::Rows(rs)) => rs.to_text_rows()[0][0]
                    .as_deref()
                    .ok_or_else(|| "null count".to_string())?
                    .parse::<i64>()
                    .map_err(|e| format!("count parse: {e}")),
                Ok(other) => Err(format!("unexpected result: {other:?}")),
                Err(e) => Err(format!("query {sql}: {e}")),
            }
        };
        let total = match text_count("SELECT COUNT(*) FROM trades") {
            Ok(n) => n,
            Err(e) => {
                let _ = tx.send(Err(e));
                return;
            }
        };
        let live = match text_count("SELECT COUNT(*) FROM trades WHERE sym = 'LIVE'") {
            Ok(n) => n,
            Err(e) => {
                let _ = tx.send(Err(e));
                return;
            }
        };
        let dropped = match text_count("SELECT COUNT(*) FROM trades WHERE sym = 'DROPPED'") {
            Ok(n) => n,
            Err(e) => {
                let _ = tx.send(Err(e));
                return;
            }
        };
        if dropped != 0 {
            let _ = tx.send(Err(format!("savepoint discarded rows visible: {dropped}")));
            return;
        }
        let _ = tx.send(Ok((total, live)));
    });
    let (total, live) = match rx.recv_timeout(std::time::Duration::from_secs(45)) {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => panic!("{e}"),
        Err(_) => panic!(
            "explicit tx + MOVE deadlocked or exceeded 45s (tx holding a tier \
                 write guard waited on the MOVE that waits for active == 0)"
        ),
    };
    assert_eq!(
        live, 12,
        "each round publishes A and C at COMMIT (B discarded at the savepoint)"
    );
    assert_eq!(total, 1200 + 12, "seed + committed explicit-tx rows");
    assert!(
        warm.join("2026.12.11").join("trades").is_dir(),
        "move landed in warm"
    );
    assert!(
        !hot.join("2026.12.11").exists(),
        "source removed after move"
    );
    let journals: Vec<_> = std::fs::read_dir(&hot)
        .map(|rd| {
            rd.flatten()
                .filter(|e| {
                    let n = e.file_name().to_string_lossy().into_owned();
                    n.starts_with(".tier-move-") && n.ends_with(".journal")
                })
                .collect()
        })
        .unwrap_or_default();
    assert!(journals.is_empty(), "no journal left: {journals:?}");
}

/// A tier MOVE is a node-local layout change that never enters
/// the WAL, so it cannot run inside an explicit transaction:
/// executing it mid-block would move files under the
/// transaction's staged rows (the poison-replay hazard). The
/// statement must be refused with a clear error, the partition
/// must stay put, and the same MOVE must work once the block
/// has rolled back.
#[test]
fn move_partition_inside_explicit_transaction_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("hot");
    let warm = dir.path().join("warm");
    let engine = crate::Engine::open_with_options(
        &hot,
        crate::EngineOptions {
            tiers: vec![("warm".to_string(), warm.clone())],
            ..Default::default()
        },
    )
    .expect("open tiered engine");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'S0', 1.0, 1000)")
        .expect("seed");
    let sid = 77002u64;
    let date = Date::new(2026, 12, 12).expect("date");
    engine.explicit_tx_begin(sid);
    engine
        .explicit_tx_stage(
            sid,
            "trades",
            vec![(
                date,
                vec![
                    ColumnData::Timestamp(vec![1_796_947_200_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("TX".to_string())]),
                    ColumnData::Float(vec![2.0]),
                    ColumnData::Long(vec![4242]),
                ],
            )],
        )
        .expect("stage insert");
    let err = engine
        .execute_in_session("MOVE PARTITION '2026-12-12' TO TIER warm", sid)
        .expect_err("MOVE inside an explicit transaction must be refused");
    let msg = err.to_string();
    assert!(
        msg.contains("cannot run inside an explicit transaction"),
        "refusal must be clear: {msg}"
    );
    assert!(
        hot.join("2026.12.12").join("trades").is_dir(),
        "partition must stay in hot after the refused MOVE"
    );
    assert!(
        !warm.join("2026.12.12").exists(),
        "nothing may land in warm after the refused MOVE"
    );
    let _ = engine.explicit_tx_rollback(sid);
    engine
        .execute("MOVE PARTITION '2026-12-12' TO TIER warm")
        .expect("MOVE outside a transaction works");
    assert!(
        warm.join("2026.12.12").join("trades").is_dir(),
        "move landed in warm after rollback"
    );
}
