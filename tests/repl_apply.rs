//! Phase 5a positional-apply tests (no network): leader logging, replica
//! read-only rejection, idempotent/overlap/gap apply, torn recovery and
//! kill-and-restart replay.

use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    ColumnData, Engine, EngineOptions, Error, LogRecord, QueryResult, RecordKind, ReplConfig,
    ReplState, Value,
};

fn ts(ns: i64) -> i64 {
    // 2026-12-11 10:00:00 UTC-ish base + offset seconds.
    1_765_440_000_000_000_000 + ns
}

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    if role == Role::Leader {
        let _ = state.set_role(Role::Leader);
    }
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("open engine");
    (Arc::new(engine), state)
}

fn count(engine: &Engine, table: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

fn seed(engine: &Engine) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, ok BOOLEAN, n LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 191.5, true, 7), \
             ('2026-12-11 10:00:01', 'MSFT', 402.25, false, 8), \
             ('2026-12-12 09:00:00', 'AAPL', 192.0, true, 9)",
        )
        .expect("insert");
}

#[test]
fn leader_writes_are_logged_and_applied() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Leader, "leader-1");
    seed(&engine);
    assert_eq!(count(&engine, "trades"), 3);
    // Create (seq 1) + the INSERT as ONE Batch record (seq 2, two
    // partition entries): Phase 5b statement atomicity in the log.
    assert_eq!(state.applied_seq(), 2);
    assert_eq!(state.last_write_seq(), 2);
    let wal = state.wal().expect("wal");
    assert_eq!(wal.last_seq(), 2);
    let rec2 = wal.read_at(2).expect("read seq2").expect("record2");
    assert!(
        matches!(rec2.kind, RecordKind::Batch { .. }),
        "multi-partition INSERT must be one Batch record, got {:?}",
        rec2.kind
    );
    // Persisted state file exists.
    assert!(dir.path().join(".repl_state").exists());
    assert!(dir.path().join("wal").exists());
}

#[test]
fn replica_rejects_writes_with_read_only_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "replica-1");
    state
        .set_leader_addr(Some("127.0.0.1:5433".to_string()))
        .expect("leader addr");
    let err = engine.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)");
    assert!(
        matches!(err, Err(Error::ReadOnlyReplica(ref m)) if m.contains("127.0.0.1:5433")),
        "expected ReadOnlyReplica naming leader, got {err:?}"
    );
    let err2 = engine.execute("INSERT INTO t VALUES ('2026-12-11 00:00:00', 1)");
    assert!(
        matches!(err2, Err(Error::ReadOnlyReplica(_))),
        "got {err2:?}"
    );
}

fn trades_schema() -> Vec<esuyo_tsdb::ColumnDef> {
    vec![
        esuyo_tsdb::ColumnDef::new("ts", esuyo_tsdb::ColumnType::Timestamp).expect("c"),
        esuyo_tsdb::ColumnDef::new("sym", esuyo_tsdb::ColumnType::Symbol).expect("c"),
        esuyo_tsdb::ColumnDef::new("px", esuyo_tsdb::ColumnType::Float).expect("c"),
    ]
}

fn append_record(seq: u64, start_row: u64, rows: &[(i64, &str, f64)]) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date: esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
            start_row,
            columns: vec![
                ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
                ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
                ColumnData::Float(rows.iter().map(|r| r.2).collect()),
            ],
        },
    )
}

#[test]
fn positional_apply_overlap_gap_and_idempotency() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = repl_engine(dir.path(), Role::Replica, "r-apply");
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    engine.apply_log_record(&create).expect("create");
    // Idempotent create re-apply.
    engine.apply_log_record(&create).expect("create again");

    let a = append_record(2, 0, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    engine.apply_log_record(&a).expect("append a");
    assert_eq!(count(&engine, "trades"), 2);
    // Fully overlapping re-apply of the same rows at start_row=0: skip.
    let a2 = append_record(3, 0, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    engine.apply_log_record(&a2).expect("overlap skip");
    assert_eq!(count(&engine, "trades"), 2);
    // Partial overlap: start_row=1 carries [dup, new] -> only new appended.
    let b = append_record(4, 1, &[(ts(1), "MSFT", 2.0), (ts(2), "AAPL", 3.0)]);
    engine.apply_log_record(&b).expect("partial overlap");
    assert_eq!(count(&engine, "trades"), 3);
    // Gap: start_row ahead of current rows.
    let gap = append_record(5, 99, &[(ts(3), "AAPL", 4.0)]);
    let err = engine.apply_log_record(&gap);
    assert!(
        matches!(err, Err(Error::LogGap(_))),
        "expected LogGap, got {err:?}"
    );
    assert_eq!(count(&engine, "trades"), 3);
}

/// Promote-vs-append_at ghost (regression): a follower record
/// that reached the WAL (`append_at`) but had not applied yet
/// when promote truncates the unapplied tail and reuses its seq
/// for TermStart must NOT apply afterwards. The pre-fix path
/// applied the stale record positionally on top of TermStart —
/// ghost rows no WAL record contains, invisible to peers
/// following the new leader (and resurrected differently on
/// restart replay). The follower lock (append_at+apply atomic
/// under the repl lock, which promote also holds) closes the
/// race; the apply identity guard makes even the sequential
/// interleaving below safe.
#[test]
fn promote_truncated_tail_record_does_not_apply_as_ghost() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "r-ghost");
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    let wal = state.wal().expect("wal");
    wal.append_at(&create).expect("append create");
    engine.apply_log_record(&create).expect("apply create");
    assert_eq!(state.applied_seq(), 1);

    // The racing follower frame: WAL-appended, not yet applied.
    let ghost = append_record(2, 0, &[(ts(0), "AAPL", 1.0)]);
    wal.append_at(&ghost).expect("append ghost");
    assert_eq!(wal.last_seq(), 2);
    assert_eq!(state.applied_seq(), 1);

    // Promote: truncates the unapplied tail, TermStart reuses seq 2.
    let term = engine.promote().expect("promote");
    assert_eq!(state.applied_seq(), 2);
    let slot2 = wal.read_at(2).expect("read slot2").expect("seq2 present");
    assert!(
        matches!(slot2.kind, RecordKind::TermStart { term: t } if t == term),
        "seq 2 must now hold TermStart {{ term: {term} }}, got {:?}",
        slot2.kind
    );

    // The stale follower applies its record late: must be a no-op.
    engine
        .apply_log_record(&ghost)
        .expect("ghost apply must be skipped, not error");
    assert_eq!(
        count(&engine, "trades"),
        0,
        "ghost rows from the truncated tail must not land"
    );
    assert_eq!(state.applied_seq(), 2);

    // The promoted node still applies its own next record normally.
    let real = append_record(3, 0, &[(ts(1), "MSFT", 2.0)]);
    wal.append_at(&real).expect("append real");
    engine.apply_log_record(&real).expect("apply real");
    assert_eq!(count(&engine, "trades"), 1);
}

#[test]
fn torn_column_append_recovered_on_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, _state) = repl_engine(&root, Role::Leader, "leader-torn");
        seed(&engine);
        assert_eq!(count(&engine, "trades"), 3);
    }
    // Simulate a torn batch: one extra element in ts only + partial bytes in px.
    let part = root.join("2026.12.11").join("trades");
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(part.join("ts"))
            .expect("ts");
        f.write_all(&ts(50).to_le_bytes()).expect("w");
        let mut g = std::fs::OpenOptions::new()
            .append(true)
            .open(part.join("px"))
            .expect("px");
        g.write_all(&[0xAA, 0xBB, 0xCC]).expect("w2");
    }
    let (engine2, _s2) = repl_engine(&root, Role::Leader, "leader-torn");
    // Recovery truncated ts to the common row count (2 rows that day, 1 next day = 3 total).
    assert_eq!(count(&engine2, "trades"), 3);
    // And new writes still work after recovery.
    engine2
        .execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'NVDA', 500.0, true, 1)")
        .expect("insert after recovery");
    assert_eq!(count(&engine2, "trades"), 4);
}

#[test]
fn kill_and_restart_replays_wal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let applied_before;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-kill");
        seed(&engine);
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 12:00:00', 'AAPL', 1.0, true, 1)")
            .expect("insert2");
        applied_before = state.applied_seq();
        // Simulate a crash: leak the engine/state without any close/flush
        // calls. Column + WAL writes are unbuffered-to-OS on this path, so
        // a fresh open must replay exactly the acknowledged records.
        engine.abandon_replication();
        std::mem::forget(engine);
        std::mem::forget(state);
    }
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-kill");
    assert_eq!(state2.applied_seq(), applied_before);
    assert_eq!(count(&engine2, "trades"), 4);
    // No duplicates after replay.
}

#[test]
fn kill_restart_replays_create_or_replace_with_stale_persisted_applied() {
    // Regression (crash-torture finding): the persisted `applied_seq`
    // lags the true applied watermark across a crash (lazy
    // persistence), so startup replay reaches the table's FIRST
    // CreateTable (schema A) while disk already holds the later
    // CREATE OR REPLACE schema B. CreateTable used to answer
    // CorruptLog ("different schema than exists") here, bricking the
    // data dir on every restart; it must replace the stale
    // generation and let replay continue to the final one.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let applied_before;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-replace");
        engine
            .execute("CREATE TABLE victim (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create A");
        engine
            .execute(
                "INSERT INTO victim VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 1.0, 1), \
                 ('2026-12-11 10:01:00', 'MSFT', 2.0, 2)",
            )
            .expect("insert A");
        engine
            .execute(
                "CREATE OR REPLACE TABLE victim \
                 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, note SYMBOL)",
            )
            .expect("replace with B");
        engine
            .execute(
                "INSERT INTO victim VALUES \
                 ('2026-12-11 11:00:00', 'NVDA', 3.0, 3, 'n1'), \
                 ('2026-12-12 11:00:00', 'AAPL', 4.0, 4, 'n2')",
            )
            .expect("insert B");
        applied_before = state.applied_seq();
        // Crash: leak without close/flush. `.repl_state` still
        // claims only the lazily persisted watermark (0), so the
        // reopen below replays from seq 1 against on-disk schema B.
        engine.abandon_replication();
        std::mem::forget(engine);
        std::mem::forget(state);
    }
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-replace");
    assert_eq!(state2.applied_seq(), applied_before);
    // Final generation is B with exactly the B rows: no schema-A
    // residue, no duplicates from the replayed history.
    assert_eq!(count(&engine2, "victim"), 2);
    match engine2
        .execute("SELECT note FROM victim")
        .expect("select note")
    {
        QueryResult::Rows(rs) => assert_eq!(rs.to_text_rows().len(), 2),
        other => panic!("expected rows selecting note, got {other:?}"),
    }
    // And the reopened node still accepts B-shaped writes.
    engine2
        .execute("INSERT INTO victim VALUES ('2026-12-11 12:00:00', 'TSLA', 5.0, 5, 'n3')")
        .expect("insert B after restart");
    assert_eq!(count(&engine2, "victim"), 3);
}

#[test]
fn torn_seal_publish_replay_heals_layout_without_new_generation() {
    // Serialize with the checkpoint test below: it arms the global
    // bg-seal pause hooks, and a publish landing in its pause
    // window would stall this test's seal on the single worker.
    let _g = tx_lock();
    // A seal publish flips CURRENT to the new generation before
    // writing `.layout`; a kill in between leaves gen-000002 live
    // under epoch 1's descriptor. The epoch fence alone reads that
    // as "not yet published" and a replay would publish gen-000003
    // (epoch 2) — silently diverging generation numbering from
    // peers that finished the first publish in one step. The
    // replay must instead complete the torn `.layout` write.
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = repl_engine(dir.path(), Role::Replica, "r-torn-publish");
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: Some("sym".to_string()),
            primary_key: Vec::new(),
        },
    );
    engine.apply_log_record(&create).expect("create clustered");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    let part = dir.path().join("2026.12.11").join("trades");
    let layout_epoch = |part: &std::path::Path| -> String {
        let text = std::fs::read_to_string(part.join(".layout")).expect(".layout");
        text.split_whitespace()
            .nth(1)
            .expect("epoch field")
            .to_string()
    };
    let wait_sealed = |part: &std::path::Path| {
        assert!(
            esuyo_tsdb::bg_seal::wait_for_seal(part, d11(), std::time::Duration::from_secs(10)),
            "seal never published"
        );
    };
    let seal1 = LogRecord::new(
        3,
        1,
        RecordKind::SealPartition {
            table: "trades".to_string(),
            date: d11(),
            target_rows: Some(2),
            expected_epoch: Some(1),
        },
    );
    engine.apply_log_record(&seal1).expect("seal 1");
    wait_sealed(&part);
    assert_eq!(
        std::fs::read_to_string(part.join("CURRENT"))
            .expect("current")
            .trim(),
        "gen-000001"
    );
    assert_eq!(layout_epoch(&part), "1");

    engine
        .apply_log_record(&append_record(
            4,
            2,
            &[(ts(2), "NVDA", 3.0), (ts(3), "AAPL", 4.0)],
        ))
        .expect("append tail");
    let seal2 = LogRecord::new(
        5,
        1,
        RecordKind::SealPartition {
            table: "trades".to_string(),
            date: d11(),
            target_rows: Some(4),
            expected_epoch: Some(2),
        },
    );
    engine.apply_log_record(&seal2).expect("seal 2");
    wait_sealed(&part);
    assert_eq!(
        std::fs::read_to_string(part.join("CURRENT"))
            .expect("current")
            .trim(),
        "gen-000002"
    );
    assert_eq!(layout_epoch(&part), "2");
    assert_eq!(count(&engine, "trades"), 4);

    // Simulate the kill landing after the CURRENT flip to gen-000002
    // but before the `.layout` epoch-2 write. The real publish also
    // invalidates `.attrs` BEFORE the flip (cluster line dropped,
    // `sorted ts` forced 0 — see `publish_sealed` in cluster.rs), so
    // the torn state has neither; a heal that re-derives the
    // descriptor from `.attrs` (as `derive_layout_desc` does) reads
    // a zero descriptor here and must not persist it.
    let healthy_layout = std::fs::read_to_string(part.join(".layout")).expect(".layout");
    let healthy_fields: Vec<&str> = healthy_layout.split_whitespace().collect();
    assert_eq!(healthy_fields[2], "4", "body_rows in healthy .layout");
    assert_ne!(healthy_fields[3], "00000000", "parted_crc healthy");
    assert_ne!(healthy_fields[4], "00000000", "body_crc healthy");
    let healthy_attrs = std::fs::read_to_string(part.join(".attrs")).expect(".attrs");
    assert!(
        healthy_attrs.contains("cluster sym"),
        "healthy .attrs names the cluster column: {healthy_attrs:?}"
    );
    let layout_text = healthy_layout.clone();
    let mut fields: Vec<&str> = layout_text.split_whitespace().collect();
    fields[1] = "1";
    std::fs::write(part.join(".layout"), format!("{}\n", fields.join(" "))).expect("tear layout");
    let torn_attrs: String = healthy_attrs
        .lines()
        .filter(|l| !l.starts_with("cluster "))
        .map(|l| {
            if l.starts_with("sorted ts ") {
                "sorted ts 0".to_string()
            } else {
                l.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(part.join(".attrs"), format!("{torn_attrs}\n")).expect("tear attrs");
    assert_eq!(layout_epoch(&part), "1");
    assert!(
        !std::fs::read_to_string(part.join(".attrs"))
            .expect(".attrs torn")
            .contains("cluster sym"),
        "torn .attrs must lack the cluster line"
    );

    // Replay/duplicate delivery of the same seal record: heal the
    // layout, do NOT publish a gen-000003.
    engine.apply_log_record(&seal2).expect("seal 2 replay");
    wait_sealed(&part);
    assert_eq!(
        std::fs::read_to_string(part.join("CURRENT"))
            .expect("current")
            .trim(),
        "gen-000002",
        "torn publish must heal in place, not republish"
    );
    assert!(
        !part.join("gen-000003").exists(),
        "replay must not create a third generation"
    );
    assert_eq!(layout_epoch(&part), "2", "heal completes the .layout write");
    // The healed descriptor must be the peers' descriptor, not a
    // zeroed epoch-only line: every field restored from the live
    // generation, byte-identical to the healthy pre-tear line. And
    // the interrupted publish's `.attrs` rewrite must be completed
    // too (cluster line restored).
    let healed_layout = std::fs::read_to_string(part.join(".layout")).expect(".layout healed");
    assert_eq!(
        healed_layout, healthy_layout,
        "heal must reproduce the healthy descriptor exactly"
    );
    let healed_fields: Vec<&str> = healed_layout.split_whitespace().collect();
    assert_ne!(healed_fields[2], "0", "healed body_rows must be real");
    assert_ne!(
        healed_fields[3], "00000000",
        "healed parted_crc must be real"
    );
    assert_ne!(healed_fields[4], "00000000", "healed body_crc must be real");
    let healed_attrs = std::fs::read_to_string(part.join(".attrs")).expect(".attrs healed");
    assert!(
        healed_attrs.contains("cluster sym"),
        "heal must restore the .attrs cluster line: {healed_attrs:?}"
    );
    assert_eq!(count(&engine, "trades"), 4);
}

#[test]
fn seal_publishes_previous_generation_when_gen_number_is_epoch_plus_one() {
    // Regression (manual-chaos gen-000001-vs-gen-000002): the torn-
    // publish heal must never fire on the PREVIOUS complete
    // generation. When a COPY created the partition, generation
    // numbering runs one ahead of layout epochs (live gen-000002
    // at epoch 1), so the bare `gen == epoch + 1` heuristic
    // mistook the still-unpublished source generation for a torn
    // new generation whenever this seal's target rows equalled
    // its body size (nothing appended between seals) — healing
    // epoch 2 in place on gen-000002 and suppressing the real
    // publish every peer executed. The hand-copied gen-000002
    // below reproduces that numbering offset deterministically.
    let _g = tx_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = repl_engine(dir.path(), Role::Replica, "r-offset-gen");
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: Some("sym".to_string()),
            primary_key: Vec::new(),
        },
    );
    engine.apply_log_record(&create).expect("create clustered");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    let part = dir.path().join("2026.12.11").join("trades");
    let seal1 = LogRecord::new(
        3,
        1,
        RecordKind::SealPartition {
            table: "trades".to_string(),
            date: d11(),
            target_rows: Some(2),
            expected_epoch: Some(1),
        },
    );
    engine.apply_log_record(&seal1).expect("seal 1");
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(
            part.as_path(),
            d11(),
            std::time::Duration::from_secs(10)
        ),
        "seal 1 never published"
    );
    assert_eq!(
        std::fs::read_to_string(part.join("CURRENT"))
            .expect("current")
            .trim(),
        "gen-000001"
    );

    // Hand-flip CURRENT to a byte copy of gen-000001 named
    // gen-000002 (the COPY-created numbering offset): live
    // generation 2 at layout epoch 1, descriptor describing it
    // exactly, body_rows equal to the next seal's target.
    let gen2 = part.join("gen-000002");
    std::fs::create_dir_all(&gen2).expect("gen2 dir");
    for entry in std::fs::read_dir(part.join("gen-000001")).expect("read gen1") {
        let entry = entry.expect("gen1 entry");
        std::fs::copy(entry.path(), gen2.join(entry.file_name())).expect("copy gen file");
    }
    std::fs::write(part.join("CURRENT"), "gen-000002\n").expect("flip to gen2 copy");

    // Seal again with NO intervening writes: target rows == the
    // live body's rows. This must PUBLISH gen-000003 at epoch 2,
    // exactly as a peer without the offset numbering does —
    // never heal in place on gen-000002.
    let seal2 = LogRecord::new(
        4,
        1,
        RecordKind::SealPartition {
            table: "trades".to_string(),
            date: d11(),
            target_rows: Some(2),
            expected_epoch: Some(2),
        },
    );
    engine.apply_log_record(&seal2).expect("seal 2");
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(
            part.as_path(),
            d11(),
            std::time::Duration::from_secs(10)
        ),
        "seal 2 never published"
    );
    assert_eq!(
        std::fs::read_to_string(part.join("CURRENT"))
            .expect("current")
            .trim(),
        "gen-000003",
        "previous generation must not be healed in place"
    );
    assert!(part.join("gen-000003").is_dir(), "seal 2 publish lands");
    let layout = std::fs::read_to_string(part.join(".layout")).expect(".layout");
    let fields: Vec<&str> = layout.split_whitespace().collect();
    assert_eq!(fields[1], "2", "epoch 2 publish: {layout}");
    assert_eq!(fields[2], "2", "body_rows: {layout}");
    assert_ne!(fields[3], "00000000", "parted_crc real: {layout}");
    assert_ne!(fields[4], "00000000", "body_crc real: {layout}");
    assert_eq!(count(&engine, "trades"), 2);
}

fn persisted_seqs(dir: &std::path::Path) -> (u64, u64) {
    // (synced_seq, seal_synced_seq) from `.repl_state`; a missing
    // seal floor (pre-dual-watermark files) reads as the synced
    // watermark, matching the loader's legacy fallback.
    let text = std::fs::read_to_string(dir.join(".repl_state")).expect(".repl_state");
    let get = |k: &str| -> Option<u64> {
        text.lines()
            .find_map(|l| l.strip_prefix(k))
            .and_then(|v| v.trim().parse().ok())
    };
    let synced = get("synced_seq=").unwrap_or(0);
    (synced, get("seal_synced_seq=").unwrap_or(synced))
}

#[cfg(feature = "fault-inject")]
#[test]
fn replay_end_checkpoint_does_not_synced_past_queued_seal_record() {
    // A SealPartition apply only SCHEDULES its rewrite. The
    // startup-replay-end checkpoint (and, likewise,
    // `checkpoint_after_vacuum` after an unrelated publish) persist
    // `synced_seq = applied_seq` without waiting for queued seals.
    // If the process dies after that checkpoint and before the
    // queued seal publishes, a single-watermark replay floor skips
    // the seal record forever: this node keeps the partition
    // unsealed while peers seal it. The data watermark may jump
    // (pre-vacuum appends must stay covered), but the seal
    // watermark must never pass an unpublished seal record's seq —
    // a later restart must re-apply that record.
    //
    // The records are WAL-appended (not applied) and replayed by an
    // engine reopen, with the bg-seal worker frozen just before
    // publishing: the SQL VACUUM route cannot be used here because
    // non-insert apply waits for all seals to settle first.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let seal_seq;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "r-lost-seal");
        engine
            .execute("CREATE TABLE tb (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create tb");
        let wal = state.wal().expect("wal");
        // Phase-1 rows are WAL-appended directly (not via INSERT):
        // an INSERT into this past-dated partition would log an
        // auto-seal record and schedule an auto-seal job on the
        // global bg-seal worker, and that job races the phase-2
        // reopen's pause — whichever seal reaches publish first
        // consumes the one-shot pause, and the other publishes
        // `gen-000001` before the "still unpublished" assert
        // (~10–20% flake either way the pause is armed). With only
        // the manual seal record below in the log, the single job
        // the reopen schedules is the one that parks at the pause.
        wal.append(
            RecordKind::Append {
                table: "tb".to_string(),
                date: d11(),
                start_row: 0,
                columns: vec![
                    ColumnData::Timestamp(vec![ts(0), ts(1)]),
                    ColumnData::SymbolStr(vec![Some("AAPL".to_string()), Some("MSFT".to_string())]),
                    ColumnData::Float(vec![1.0, 2.0]),
                ],
            },
            1,
        )
        .expect("append head record");
        let seal = wal
            .append(
                RecordKind::SealPartition {
                    table: "tb".to_string(),
                    date: d11(),
                    target_rows: Some(2),
                    expected_epoch: Some(1),
                },
                1,
            )
            .expect("append seal record");
        seal_seq = seal.seq;
        wal.append(
            RecordKind::Append {
                table: "tb".to_string(),
                date: d11(),
                start_row: 2,
                columns: vec![
                    ColumnData::Timestamp(vec![ts(2), ts(3)]),
                    ColumnData::SymbolStr(vec![Some("NVDA".to_string()), Some("AAPL".to_string())]),
                    ColumnData::Float(vec![3.0, 4.0]),
                ],
            },
            1,
        )
        .expect("append tail record");
        // Engine + state drop here: the reopen below is the restart.
    }

    // Freeze the bg-seal worker just before publishing tb's seal,
    // then reopen: open auto-replays the WAL, applying (scheduling)
    // the seal and landing the tail appends behind it.
    let _g = tx_lock();
    // Root-scoped pause: only this data root's seal job may park, so a
    // concurrent seal from a sibling test in this binary (the pause
    // state is process-global) can neither consume the one-shot pause
    // nor satisfy `wait_pause` on this test's behalf.
    esuyo_tsdb::bg_seal::set_pause_for_root(3, Some(&root));
    let (engine, _state) = repl_engine(&root, Role::Leader, "r-lost-seal");
    assert!(
        esuyo_tsdb::bg_seal::wait_pause(3, std::time::Duration::from_secs(10)),
        "bg-seal worker never reached the pre-publish pause"
    );
    let tb_part = root.join("2026.12.11").join("tb");
    assert!(
        !tb_part.join("gen-000001").exists(),
        "tb seal must still be unpublished at the pause"
    );
    // The replay-end checkpoint is durable by now (it ran during
    // open). The DATA watermark may cover the seal record (the
    // appends before/after it are on disk and must not replay);
    // the SEAL watermark must not, or a kill here loses the seal.
    let (synced, seal_synced) = persisted_seqs(&root);
    assert!(
        synced >= seal_seq,
        "data watermark {synced} should cover the replayed log through the tail append"
    );
    assert!(
        seal_synced < seal_seq,
        "seal watermark {seal_synced} must stay below queued seal seq {seal_seq}"
    );

    esuyo_tsdb::bg_seal::release_pause();
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(&tb_part, d11(), std::time::Duration::from_secs(10)),
        "tb seal never published after release"
    );
    assert_eq!(
        std::fs::read_to_string(tb_part.join("CURRENT"))
            .expect("current")
            .trim(),
        "gen-000001"
    );
    assert_eq!(count(&engine, "tb"), 4);
}

#[test]
fn lost_seal_then_delete_fences_loudly_not_silently() {
    // Companion to the checkpoint test: IF a node somehow misses a
    // seal (its partition stays unsealed under epoch 0 while peers
    // sealed epoch 1), the next DeleteCommitMarker — whose tombstone
    // positions were computed against the sealed layout — must
    // fence loudly (layout mismatch → snapshot resync), never
    // apply bits against the wrong physical order.
    // (tx_lock: the leader's SEAL publishes on the global bg-seal
    // worker the checkpoint test pauses.)
    let _g = tx_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-lost-seal");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    leader
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 1.0), \
             ('2026-12-11 10:00:01', 'MSFT', 2.0), \
             ('2026-12-11 10:00:02', 'AAPL', 3.0)",
        )
        .expect("insert");
    leader
        .execute("SEAL TABLE trades FOR DATE '2026-12-11'")
        .expect("seal");
    leader
        .execute("DELETE FROM trades WHERE sym = 'MSFT'")
        .expect("delete sealed row");
    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 10_000).expect("read leader wal");
    assert!(
        records
            .iter()
            .any(|r| matches!(r.kind, RecordKind::SealPartition { .. })),
        "leader WAL must carry the seal record"
    );
    // Replicated DELETE ships chunked (DeleteBegin/DeleteChunk staging
    // + DeleteCommitMarker point of no return); the legacy bare
    // DeleteCommit record is never written by this path any more.
    assert!(
        records
            .iter()
            .any(|r| matches!(r.kind, RecordKind::DeleteCommitMarker { .. })),
        "leader WAL must carry the delete commit marker"
    );

    let rdir = tempfile::tempdir().expect("replica dir");
    let (replica, rstate) = repl_engine(rdir.path(), Role::Replica, "replica-lost-seal");
    for rec in &records {
        if matches!(rec.kind, RecordKind::SealPartition { .. }) {
            continue; // simulate the lost seal
        }
        let res = replica.apply_log_record(rec);
        if matches!(rec.kind, RecordKind::DeleteCommitMarker { .. }) {
            assert!(
                res.is_err(),
                "DeleteCommitMarker against an unsealed layout must fence, not silently apply"
            );
        } else {
            res.expect("pre-delete records apply");
        }
    }
    assert!(
        rstate.needs_snapshot(),
        "layout fence must durably mark the replica for snapshot resync"
    );
}

#[test]
fn snapshot_install_registers_empty_renamed_table_for_later_alter() {
    // The chaos DDL pattern: CREATE, RENAME, ALTER, DROP with no
    // INSERT anywhere. The table lives only in the catalog — no
    // partition `.schema` exists on any node — so a snapshot's
    // files alone cannot rediscover it at install. Pre-fix the
    // installing follower lost the handle, and the next ALTER
    // record fail-stopped it permanently (`ALTER_TABLE for unknown
    // table "ddl_1_127_r": no CREATE in this node's log`, Raft
    // soak node2). The manifest now carries the catalog; install
    // must register the handle (writing no files) so the ALTER
    // applies.
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    let lbase = tempfile::tempdir().expect("leader base");
    let (leader, lstate) = repl_engine(lbase.path(), Role::Leader, "leader-empty-ddl");
    leader
        .execute("CREATE TABLE ddl_x (ts TIMESTAMP, v LONG)")
        .expect("create");
    leader
        .execute("ALTER TABLE ddl_x RENAME TO ddl_x_r")
        .expect("rename");
    // Deliberately no INSERT: no `.schema` file exists anywhere.
    let snap_dir = lbase.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create snapshot");
    assert!(
        manifest.tables.iter().any(|t| t.name == "ddl_x_r"),
        "manifest catalog must carry the empty renamed table: {:?}",
        manifest.tables
    );
    assert_eq!(manifest.seq, lstate.applied_seq());

    // The ALTER lands after the snapshot point.
    leader
        .execute("ALTER TABLE ddl_x_r ADD COLUMN extra SYMBOL")
        .expect("alter");
    let alter_seq = lstate.applied_seq();
    let alter_rec = lstate
        .wal()
        .expect("wal")
        .read_at(alter_seq)
        .expect("read alter")
        .expect("alter record present");
    assert!(manifest.seq < alter_rec.seq);

    let rbase = tempfile::tempdir().expect("replica base");
    let (replica, rstate) = repl_engine(rbase.path(), Role::Replica, "replica-empty-ddl");
    install_snapshot(&replica, &rstate, &snap_dir, &manifest, false).expect("install snapshot");
    // The empty table exists in the catalog (count works, no files).
    assert_eq!(count(&replica, "ddl_x_r"), 0);
    // And the post-snapshot ALTER applies instead of LogGap.
    replica.apply_log_record(&alter_rec).expect("apply alter");
    match replica.execute("SELECT extra FROM ddl_x_r") {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.to_text_rows().len(), 0),
        other => panic!("expected empty rows with new column, got {other:?}"),
    }
    assert_eq!(count(&replica, "ddl_x_r"), 0);
}

#[test]
fn torn_create_replay_recreates_missing_epoch_column_files() {
    // SIGKILL between the `.schema` write and empty column-file
    // creation in `open_writer` leaves an epoch partition with
    // `.schema` only. Discovery registers the table (the date is
    // present), so the replay heal must not gate on "no dates
    // yet": a replayed same-schema CreateTable recreates the
    // empty column files, or this node stays physically divergent
    // from peers that finished the create (missing vs empty
    // files, identical query answers) — exactly the silent
    // physical divergence the strict byte comparison catches.
    let dir = tempfile::tempdir().expect("tempdir");
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    {
        let (engine, _state) = repl_engine(dir.path(), Role::Replica, "r-torn-create");
        engine.apply_log_record(&create).expect("create");
    }
    let epoch = dir.path().join("1970.01.01").join("trades");
    for col in ["ts", "sym", "px"] {
        std::fs::remove_file(epoch.join(col)).expect("remove torn column");
    }
    assert!(epoch.join(".schema").is_file(), "torn epoch keeps .schema");
    let (engine, _state) = repl_engine(dir.path(), Role::Replica, "r-torn-create");
    assert_eq!(count(&engine, "trades"), 0, "schema-only table opens empty");
    engine
        .apply_log_record(&create)
        .expect("create replay heals torn epoch");
    for col in ["ts", "sym", "px"] {
        let meta = std::fs::metadata(epoch.join(col)).expect("column file recreated");
        assert_eq!(meta.len(), 0, "{col} recreated empty");
    }
    assert_eq!(count(&engine, "trades"), 0);
}

#[test]
fn create_table_reapply_same_schema_noop_mismatch_replaces() {
    // Direct-apply pin for the replay-reconciliation semantics: a
    // same-schema/cluster re-delivery is a no-op that keeps rows
    // (duplicate delivery must not wipe data), while a mismatched
    // CreateTable (schema OR cluster) replaces the generation.
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = repl_engine(dir.path(), Role::Replica, "r-create-replace");
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    engine.apply_log_record(&create).expect("create");
    let a = append_record(2, 0, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    engine.apply_log_record(&a).expect("append");
    assert_eq!(count(&engine, "trades"), 2);

    // Same-schema re-delivery: no-op, rows survive.
    engine.apply_log_record(&create).expect("create re-apply");
    assert_eq!(count(&engine, "trades"), 2);

    // Schema mismatch: replaces the generation (rows gone, new
    // shape live).
    let mut schema_b = trades_schema();
    schema_b.push(esuyo_tsdb::ColumnDef::new("note", esuyo_tsdb::ColumnType::Symbol).expect("c"));
    let create_b = LogRecord::new(
        3,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: schema_b.clone(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    engine
        .apply_log_record(&create_b)
        .expect("mismatched create replaces");
    assert_eq!(count(&engine, "trades"), 0);
    let b = LogRecord::new(
        4,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date: esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(vec![ts(0)]),
                ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                ColumnData::Float(vec![1.0]),
                ColumnData::SymbolStr(vec![Some("n1".to_string())]),
            ],
        },
    );
    engine.apply_log_record(&b).expect("append B shape");
    assert_eq!(count(&engine, "trades"), 1);

    // Cluster-only mismatch also replaces.
    let create_c = LogRecord::new(
        5,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: schema_b,
            cluster_by: Some("sym".to_string()),
            primary_key: Vec::new(),
        },
    );
    engine
        .apply_log_record(&create_c)
        .expect("cluster mismatch replaces");
    assert_eq!(count(&engine, "trades"), 0);
}

#[test]
fn drop_table_replicates_and_recreates() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Leader, "leader-drop");
    seed(&engine);
    engine.execute("DROP TABLE trades").expect("drop");
    assert!(matches!(
        engine.execute("SELECT COUNT(*) FROM trades"),
        Err(Error::TableNotFound(_))
    ));
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, ok BOOLEAN, n LONG)")
        .expect("recreate");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0, true, 1)")
        .expect("insert");
    assert_eq!(count(&engine, "trades"), 1);
    assert_eq!(state.applied_seq(), state.last_write_seq());
}

#[test]
fn wait_for_seq_function_and_show_at_engine_level() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Leader, "leader-show");
    seed(&engine);
    match engine.execute("SHOW esuyo_applied_seq").expect("show") {
        QueryResult::Rows(rs) => {
            let rows = rs.to_text_rows();
            assert_eq!(
                rows[0][0].as_deref(),
                Some(state.applied_seq().to_string().as_str())
            );
        }
        other => panic!("expected rows {other:?}"),
    }
    match engine
        .execute(&format!(
            "SELECT esuyo_wait_for_seq({}, 1000)",
            state.applied_seq()
        ))
        .expect("wait")
    {
        QueryResult::Rows(rs) => assert_eq!(rs.rows()[0][0], Value::Bool(true)),
        other => panic!("expected rows {other:?}"),
    }
    match engine
        .execute("SELECT esuyo_wait_for_seq(999999, 10)")
        .expect("wait timeout")
    {
        QueryResult::Rows(rs) => assert_eq!(rs.rows()[0][0], Value::Bool(false)),
        other => panic!("expected rows {other:?}"),
    }
    // Virtual replication table.
    match engine
        .execute("SELECT role, applied_seq FROM esuyo_replication")
        .expect("repl table")
    {
        QueryResult::Rows(rs) => {
            assert!(!rs.rows().is_empty());
        }
        other => panic!("expected rows {other:?}"),
    }
}

#[test]
fn batch_record_applies_atomically_and_idempotently() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "r-batch");
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
        ))
        .expect("create");
    // One Batch record carrying appends for two partitions.
    let batch = LogRecord::new(
        2,
        1,
        RecordKind::Batch {
            entries: vec![
                RecordKind::Append {
                    table: "trades".to_string(),
                    date: esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
                    start_row: 0,
                    columns: vec![
                        ColumnData::Timestamp(vec![ts(0)]),
                        ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                        ColumnData::Float(vec![1.0]),
                    ],
                },
                RecordKind::Append {
                    table: "trades".to_string(),
                    date: esuyo_tsdb::Date::new(2026, 12, 12).expect("date"),
                    start_row: 0,
                    columns: vec![
                        ColumnData::Timestamp(vec![ts(86_400)]),
                        ColumnData::SymbolStr(vec![Some("MSFT".to_string())]),
                        ColumnData::Float(vec![2.0]),
                    ],
                },
            ],
        },
    );
    engine.apply_log_record(&batch).expect("apply batch");
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(state.applied_seq(), 2);
    // Whole-batch re-apply is idempotent (positional overlap skip).
    engine.apply_log_record(&batch).expect("re-apply batch");
    assert_eq!(count(&engine, "trades"), 2);
    // A Batch with a gap in its second entry surfaces LogGap.
    let gapped = LogRecord::new(
        3,
        1,
        RecordKind::Batch {
            entries: vec![RecordKind::Append {
                table: "trades".to_string(),
                date: esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
                start_row: 99,
                columns: vec![
                    ColumnData::Timestamp(vec![ts(1)]),
                    ColumnData::SymbolStr(vec![Some("X".to_string())]),
                    ColumnData::Float(vec![3.0]),
                ],
            }],
        },
    );
    assert!(matches!(
        engine.apply_log_record(&gapped),
        Err(Error::LogGap(_))
    ));
    assert_eq!(count(&engine, "trades"), 2);
}

#[test]
fn randomized_kill_points_replay_exactly() {
    // >= 5 seeded kill points (Phase 5b finding 3): at each point we
    // "hard kill" by leaking the engine without any close/flush, reopen
    // on the same root, and require the row stream to be an exact
    // prefix with no duplicates and applied_seq to survive intact.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mut rng_state: u64 = 0x5EED_2026_0517;
    let mut next_u64 = move || {
        // xorshift64*
        rng_state ^= rng_state >> 12;
        rng_state ^= rng_state << 25;
        rng_state ^= rng_state >> 27;
        rng_state.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };
    let mut total_written: i64 = 0;
    let (mut engine, mut state) = repl_engine(&root, Role::Leader, "leader-randkill");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, ok BOOLEAN, n LONG)")
        .expect("create");
    let mut kill_points = 0;
    for phase in 0..7 {
        // Write a seeded number of single-row statements (each spans
        // up to two partitions via ts offsets below).
        let writes = 3 + (next_u64() % 9) as usize;
        for w in 0..writes {
            let idx = total_written as usize + w;
            let day = 11 + (idx % 3);
            engine
                .execute(&format!(
                    "INSERT INTO trades VALUES ('2026-12-{:02} 10:{:02}:00', 'S{}', {}, true, {})",
                    day,
                    idx % 60,
                    idx % 5,
                    100.0 + idx as f64,
                    idx
                ))
                .expect("insert");
        }
        total_written += writes as i64;
        let applied_before = state.applied_seq();
        assert_eq!(count(&engine, "trades"), total_written, "phase {phase}");
        // Hard kill: leak without close (mirrors taskkill /F).
        engine.abandon_replication();
        std::mem::forget(engine);
        std::mem::forget(state);
        kill_points += 1;
        let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-randkill");
        engine = engine2;
        state = state2;
        assert_eq!(
            count(&engine, "trades"),
            total_written,
            "after kill point {kill_points} (phase {phase})"
        );
        assert_eq!(
            state.applied_seq(),
            applied_before,
            "applied_seq after kill point {kill_points}"
        );
    }
    assert!(
        kill_points >= 5,
        "expected >=5 kill points, got {kill_points}"
    );
}

// ---------------------------------------------------------------------------
// Atomic-COPY transaction substrate (design §§2,3,5; task A2)
// ---------------------------------------------------------------------------

use esuyo_tsdb::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
use esuyo_tsdb::TxOutcome;
#[cfg(feature = "fault-inject")]
use esuyo_tsdb::{
    set_partition_truncate_fault, set_tx_fault, TX_FAULT_AFTER_CHUNK_LAND,
    TX_FAULT_AFTER_COMMIT_VERIFY, TX_FAULT_AFTER_PUBLISH_MOVES, TX_FAULT_MID_MERGE_COLUMN,
    TX_FAULT_MID_PUBLISH, TX_FAULT_MID_SEGMENT_RENAME,
};

/// Serialize TX tests: fault injection is a process-global one-shot,
/// so a chunk landing in a concurrent test could steal an armed
/// fault. Holding this lock for every TX test keeps fault windows
/// exclusive (other test binaries are separate processes).
static TX_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn tx_lock() -> std::sync::MutexGuard<'static, ()> {
    match TX_TEST_LOCK.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

fn d11() -> esuyo_tsdb::Date {
    esuyo_tsdb::Date::new(2026, 12, 11).expect("date")
}
fn d12() -> esuyo_tsdb::Date {
    esuyo_tsdb::Date::new(2026, 12, 12).expect("date")
}

fn tx_cols(rows: &[(i64, &str, f64)]) -> Vec<ColumnData> {
    vec![
        ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
        ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
        ColumnData::Float(rows.iter().map(|r| r.2).collect()),
    ]
}

fn tx_cols5(rows: &[(i64, &str, f64, bool, i64)]) -> Vec<ColumnData> {
    vec![
        ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
        ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
        ColumnData::Float(rows.iter().map(|r| r.2).collect()),
        ColumnData::Bool(rows.iter().map(|r| r.3 as u8).collect()),
        ColumnData::Long(rows.iter().map(|r| r.4).collect()),
    ]
}

fn tx_part(
    date: esuyo_tsdb::Date,
    placement: TxPlacement,
    start_row: u64,
    rows: &[(i64, &str, f64)],
) -> TxPartitionChunk {
    TxPartitionChunk {
        date,
        placement,
        start_row,
        columns: tx_cols(rows),
    }
}

fn tx_begin(seq: u64, txid: u64) -> LogRecord {
    tx_begin_v(seq, txid, 1)
}

fn tx_begin_v(seq: u64, txid: u64, schema_version: u64) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::TxBegin {
            txid,
            table: "trades".to_string(),
            schema_version,
            purpose: TxPurpose::Copy,
        },
    )
}

fn tx_chunk(seq: u64, txid: u64, chunk_seq: u64, partitions: Vec<TxPartitionChunk>) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::TxChunk {
            txid,
            chunk_seq,
            partitions,
        },
    )
}

fn tx_commit(
    seq: u64,
    txid: u64,
    partitions: &[(esuyo_tsdb::Date, TxPlacement, u64, u64)],
) -> LogRecord {
    tx_commit_v(seq, txid, 1, partitions)
}

fn tx_commit_v(
    seq: u64,
    txid: u64,
    schema_version: u64,
    partitions: &[(esuyo_tsdb::Date, TxPlacement, u64, u64)],
) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::TxCommit {
            txid,
            table: "trades".to_string(),
            schema_version,
            partitions: partitions
                .iter()
                .map(
                    |(date, placement, start_row, row_count)| TxPartitionCommit {
                        date: *date,
                        placement: *placement,
                        start_row: *start_row,
                        row_count: *row_count,
                    },
                )
                .collect(),
        },
    )
}

fn tx_abort(seq: u64, txid: u64) -> LogRecord {
    LogRecord::new(seq, 1, RecordKind::TxAbort { txid })
}

/// Replica engine with the 3-column `trades` table created (seq 1).
fn tx_engine(
    node: &str,
) -> (
    tempfile::TempDir,
    Arc<Engine>,
    Arc<ReplState>,
    std::path::PathBuf,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = repl_engine(dir.path(), Role::Replica, node);
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    engine.apply_log_record(&create).expect("create");
    (dir, engine, state, root)
}

fn seed_append(engine: &Engine, seq: u64, rows: &[(i64, &str, f64)]) {
    let rec = LogRecord::new(
        seq,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date: d11(),
            start_row: 0,
            columns: tx_cols(rows),
        },
    );
    engine.apply_log_record(&rec).expect("seed append");
}

#[test]
fn tx_inplace_invisible_until_commit_and_blocked_applied() {
    let _g = tx_lock();
    let (_dir, engine, state, _root) = tx_engine("tx-inplace");
    engine.apply_log_record(&tx_begin(2, 100)).expect("begin");
    // Blocked: applied_seq must not reach the BEGIN seq while open.
    assert_eq!(state.durable_applied_seq(), 1);
    assert_eq!(state.blocked_before_seq(), 2);

    engine
        .apply_log_record(&tx_chunk(
            3,
            100,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                0,
                &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)],
            )],
        ))
        .expect("chunk0");
    engine
        .apply_log_record(&tx_chunk(
            4,
            100,
            1,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                2,
                &[(ts(2), "AAPL", 3.0)],
            )],
        ))
        .expect("chunk1");
    // Landed bytes are invisible and the watermark is still blocked.
    assert_eq!(count(&engine, "trades"), 0);
    assert_eq!(state.durable_applied_seq(), 1);

    engine
        .apply_log_record(&tx_commit(5, 100, &[(d11(), TxPlacement::InPlace, 0, 3)]))
        .expect("commit");
    assert_eq!(count(&engine, "trades"), 3);
    assert_eq!(state.durable_applied_seq(), 5);
    assert_eq!(state.blocked_before_seq(), 0);
    assert_eq!(engine.take_tx_outcome(100), Some(TxOutcome::Committed));
}

#[test]
fn tx_abort_truncates_tail_and_releases() {
    let _g = tx_lock();
    let (_dir, engine, state, root) = tx_engine("tx-abort");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    assert_eq!(count(&engine, "trades"), 2);

    engine.apply_log_record(&tx_begin(3, 101)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            4,
            101,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                2,
                &[(ts(2), "NVDA", 3.0), (ts(3), "NVDA", 4.0)],
            )],
        ))
        .expect("chunk");
    assert_eq!(count(&engine, "trades"), 2, "tail invisible before abort");

    engine.apply_log_record(&tx_abort(5, 101)).expect("abort");
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(state.durable_applied_seq(), 5);
    assert_eq!(engine.take_tx_outcome(101), Some(TxOutcome::Aborted));
    // Physical tail truncated back to the recorded start (2 rows).
    let ts_len = std::fs::metadata(root.join("2026.12.11").join("trades").join("ts"))
        .expect("ts file")
        .len();
    assert_eq!(ts_len, 16, "in-place tail physically truncated on abort");
}

/// Restart-replay regression (COMPRESS auto-close): a segment COPY
/// chunk re-landedahead of its abort record — against final on-disk
/// state where the partition was closed (and possibly compressed)
/// after the abort — must apply (staging only), the abort must
/// discard it, and an eventual commit onto the closed partition must
/// discard the whole tx with a PartitionClosed outcome, never wedge
/// replay with a PartitionClosed error.
#[test]
fn tx_segment_chunk_replay_onto_closed_partition_applies_and_discards() {
    let _g = tx_lock();
    let (_dir, engine, _state, _root) = tx_engine("tx-seg-closed-replay");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    assert_eq!(count(&engine, "trades"), 2);

    // Final on-disk state at restart: the partition is closed.
    engine
        .apply_log_record(&LogRecord::new(
            3,
            1,
            RecordKind::ClosePartition {
                table: "trades".to_string(),
                date: d11(),
            },
        ))
        .expect("close");

    // Replayed segment chunk lands staging only — no error.
    engine.apply_log_record(&tx_begin(4, 103)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            5,
            103,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::Segment,
                0,
                &[
                    (ts(2), "NVDA", 3.0),
                    (ts(3), "NVDA", 4.0),
                    (ts(4), "NVDA", 5.0),
                ],
            )],
        ))
        .expect("segment chunk onto closed partition must apply");
    assert_eq!(count(&engine, "trades"), 2, "staging stays invisible");

    engine.apply_log_record(&tx_abort(6, 103)).expect("abort");
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(engine.take_tx_outcome(103), Some(TxOutcome::Aborted));

    // A commit onto the closed partition applies as a discard.
    engine.apply_log_record(&tx_begin(7, 104)).expect("begin2");
    engine
        .apply_log_record(&tx_chunk(
            8,
            104,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::Segment,
                0,
                &[(ts(5), "NVDA", 6.0)],
            )],
        ))
        .expect("segment chunk2");
    engine
        .apply_log_record(&tx_commit(9, 104, &[(d11(), TxPlacement::Segment, 2, 1)]))
        .expect("commit onto closed applies as discard");
    assert_eq!(count(&engine, "trades"), 2, "discarded rows never land");
    assert_eq!(
        engine.take_tx_outcome(104),
        Some(TxOutcome::PartitionClosed(d11()))
    );
}

#[test]
fn tx_chunk_gap_is_loggap_and_duplicate_skips() {
    let _g = tx_lock();
    let (_dir, engine, state, _root) = tx_engine("tx-gap");
    engine.apply_log_record(&tx_begin(2, 102)).expect("begin");

    // chunk_seq=1 before 0 is a gap: fail-stop, nothing landed.
    let gap = tx_chunk(
        3,
        102,
        1,
        vec![tx_part(
            d11(),
            TxPlacement::InPlace,
            0,
            &[(ts(0), "AAPL", 1.0)],
        )],
    );
    let err = engine.apply_log_record(&gap);
    assert!(
        matches!(err, Err(Error::LogGap(_))),
        "gap must LogGap, got {err:?}"
    );
    assert_eq!(count(&engine, "trades"), 0);

    let c0 = tx_chunk(
        4,
        102,
        0,
        vec![tx_part(
            d11(),
            TxPlacement::InPlace,
            0,
            &[(ts(0), "AAPL", 1.0)],
        )],
    );
    engine.apply_log_record(&c0).expect("chunk0");
    // Duplicate chunk_seq (redo) skips the bytes.
    let dup = tx_chunk(
        5,
        102,
        0,
        vec![tx_part(
            d11(),
            TxPlacement::InPlace,
            0,
            &[(ts(0), "AAPL", 1.0)],
        )],
    );
    engine
        .apply_log_record(&dup)
        .expect("duplicate chunk skipped");
    assert_eq!(state.durable_applied_seq(), 1, "still blocked at BEGIN-1");

    engine
        .apply_log_record(&tx_commit(6, 102, &[(d11(), TxPlacement::InPlace, 0, 1)]))
        .expect("commit");
    assert_eq!(
        count(&engine, "trades"),
        1,
        "duplicate must not double-land"
    );
}

#[test]
fn tx_newpartition_commit_and_redo() {
    let _g = tx_lock();
    let (_dir, engine, state, _root) = tx_engine("tx-newpart");
    engine.apply_log_record(&tx_begin(2, 103)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            3,
            103,
            0,
            vec![tx_part(
                d12(),
                TxPlacement::NewPartition,
                0,
                &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)],
            )],
        ))
        .expect("chunk");
    assert_eq!(count(&engine, "trades"), 0, "staging generation invisible");

    let commit = tx_commit(4, 103, &[(d12(), TxPlacement::NewPartition, 0, 2)]);
    engine.apply_log_record(&commit).expect("commit");
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(state.durable_applied_seq(), 4);

    // Redo (same commit record again, and a late chunk): no-ops via
    // the cached outcome.
    engine.apply_log_record(&commit).expect("commit redo");
    let late = tx_chunk(
        5,
        103,
        0,
        vec![tx_part(
            d12(),
            TxPlacement::NewPartition,
            0,
            &[(ts(0), "AAPL", 1.0)],
        )],
    );
    engine
        .apply_log_record(&late)
        .expect("chunk after resolve skipped");
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(engine.take_tx_outcome(103), Some(TxOutcome::Committed));
}

#[test]
fn tx_segment_merge_at_visible_end_and_redo() {
    let _g = tx_lock();
    let (_dir, engine, state, _root) = tx_engine("tx-segment");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    engine.apply_log_record(&tx_begin(3, 104)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            4,
            104,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::Segment,
                2,
                &[(ts(2), "NVDA", 3.0), (ts(3), "NVDA", 4.0)],
            )],
        ))
        .expect("chunk");
    assert_eq!(count(&engine, "trades"), 2, "segment invisible until merge");

    let commit = tx_commit(5, 104, &[(d11(), TxPlacement::Segment, 2, 2)]);
    engine.apply_log_record(&commit).expect("commit");
    assert_eq!(count(&engine, "trades"), 4);
    assert_eq!(state.durable_applied_seq(), 5);

    engine.apply_log_record(&commit).expect("commit redo no-op");
    assert_eq!(count(&engine, "trades"), 4, "redo must not re-merge");
    assert_eq!(engine.take_tx_outcome(104), Some(TxOutcome::Committed));
}

#[test]
fn tx_stale_schema_commit_discards_whole() {
    let _g = tx_lock();
    let (_dir, engine, state, root) = tx_engine("tx-stale");
    engine.apply_log_record(&tx_begin(2, 105)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            3,
            105,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                0,
                &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)],
            )],
        ))
        .expect("chunk");

    // Stale schema_version at COMMIT: whole tx discarded, outcome
    // recorded, watermark advances (never wedged).
    engine
        .apply_log_record(&tx_commit_v(
            4,
            105,
            999,
            &[(d11(), TxPlacement::InPlace, 0, 2)],
        ))
        .expect("stale commit discards, does not fail-stop");
    assert_eq!(count(&engine, "trades"), 0);
    assert_eq!(state.durable_applied_seq(), 4);
    assert!(matches!(
        engine.take_tx_outcome(105),
        Some(TxOutcome::SchemaChanged(_))
    ));
    let ts_len = std::fs::metadata(root.join("2026.12.11").join("trades").join("ts"))
        .expect("ts file")
        .len();
    assert_eq!(ts_len, 0, "stale-schema tail physically discarded");
}

#[test]
fn tx_duplicate_begin_and_unknown_abort_are_noops() {
    let _g = tx_lock();
    let (_dir, engine, state, _root) = tx_engine("tx-dupbegin");
    engine.apply_log_record(&tx_begin(2, 106)).expect("begin");
    engine
        .apply_log_record(&tx_begin(3, 106))
        .expect("duplicate begin no-op");
    assert_eq!(state.blocked_before_seq(), 2, "anchor stays at first BEGIN");

    // Same txid, different schema_version: discard + LogGap.
    let err = engine.apply_log_record(&tx_begin_v(4, 106, 2));
    assert!(
        matches!(err, Err(Error::LogGap(_))),
        "txid reuse must LogGap, got {err:?}"
    );
    assert_eq!(state.blocked_before_seq(), 0, "old staging discarded");

    // Abort of an unknown tx: no-op success, outcome recorded.
    engine
        .apply_log_record(&tx_abort(5, 9999))
        .expect("unknown abort");
    assert_eq!(state.durable_applied_seq(), 5);
    assert_eq!(engine.take_tx_outcome(9999), Some(TxOutcome::Aborted));
}

#[test]
fn tx_seal_deferred_while_inplace_open_then_drained_on_abort() {
    let _g = tx_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "tx-seal");
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: Some("sym".to_string()),
            primary_key: Vec::new(),
        },
    );
    engine.apply_log_record(&create).expect("create clustered");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);

    engine.apply_log_record(&tx_begin(3, 107)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            4,
            107,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                2,
                &[(ts(2), "NVDA", 3.0)],
            )],
        ))
        .expect("chunk");
    let seal = LogRecord::new(
        5,
        1,
        RecordKind::SealPartition {
            table: "trades".to_string(),
            date: d11(),
            target_rows: None,
            expected_epoch: None,
        },
    );
    engine.apply_log_record(&seal).expect("seal record defers");
    let current = root.join("2026.12.11").join("trades").join("CURRENT");
    assert!(
        !current.exists(),
        "seal must defer while the in-place tail is open"
    );
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(
        state.durable_applied_seq(),
        2,
        "watermark still blocked at BEGIN-1"
    );

    engine.apply_log_record(&tx_abort(6, 107)).expect("abort");
    // The drained seal runs through the background-seal pipeline
    // (like a non-deferred SealPartition apply), so its publish lands
    // asynchronously — wait for it instead of assuming inline sealing.
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(
            &root.join("2026.12.11").join("trades"),
            d11(),
            std::time::Duration::from_secs(10),
        ),
        "deferred seal never published"
    );
    assert!(current.exists(), "deferred seal drains after abort");
    assert_eq!(
        count(&engine, "trades"),
        2,
        "seal must not resurrect the tail"
    );
    assert_eq!(state.durable_applied_seq(), 6);
}

#[test]
fn tx_batch_chunk_packing_and_nested_batch_rejected() {
    let _g = tx_lock();
    let (_dir, engine, state, _root) = tx_engine("tx-batch");
    let batch = LogRecord::new(
        2,
        1,
        RecordKind::Batch {
            entries: vec![
                RecordKind::TxBegin {
                    txid: 108,
                    table: "trades".to_string(),
                    schema_version: 1,
                    purpose: TxPurpose::Copy,
                },
                RecordKind::TxChunk {
                    txid: 108,
                    chunk_seq: 0,
                    partitions: vec![tx_part(
                        d11(),
                        TxPlacement::InPlace,
                        0,
                        &[(ts(0), "AAPL", 1.0)],
                    )],
                },
            ],
        },
    );
    engine.apply_log_record(&batch).expect("batch begin+chunk");
    assert_eq!(count(&engine, "trades"), 0);
    assert_eq!(
        state.durable_applied_seq(),
        1,
        "batch seq blocked by its BEGIN"
    );
    engine
        .apply_log_record(&tx_commit(3, 108, &[(d11(), TxPlacement::InPlace, 0, 1)]))
        .expect("commit");
    assert_eq!(count(&engine, "trades"), 1);

    let nested = LogRecord::new(
        4,
        1,
        RecordKind::Batch {
            entries: vec![RecordKind::Batch {
                entries: vec![RecordKind::Noop],
            }],
        },
    );
    let err = engine.apply_log_record(&nested);
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "nested Batch must be rejected, got {err:?}"
    );
}

#[test]
fn tx_wal_restart_abandons_open_tx() {
    let _g = tx_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let wal_last;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-txrestart");
        seed(&engine); // seq1 create(5col) + seq2 insert batch; 3 rows total
        let wal = state.wal().expect("wal");
        let term = state.term();
        let begin = wal
            .append(
                RecordKind::TxBegin {
                    txid: 777,
                    table: "trades".to_string(),
                    schema_version: 1,
                    purpose: TxPurpose::Copy,
                },
                term,
            )
            .expect("wal begin");
        let chunk = wal
            .append(
                RecordKind::TxChunk {
                    txid: 777,
                    chunk_seq: 0,
                    partitions: vec![TxPartitionChunk {
                        date: d11(),
                        placement: TxPlacement::InPlace,
                        start_row: 2,
                        columns: tx_cols5(&[
                            (ts(9), "NVDA", 9.0, true, 9),
                            (ts(10), "NVDA", 10.0, true, 10),
                        ]),
                    }],
                },
                term,
            )
            .expect("wal chunk");
        wal_last = chunk.seq;
        // Leader applied both, then "crashed" (scope drop, no abort).
        engine.apply_log_record(&begin).expect("apply begin");
        engine.apply_log_record(&chunk).expect("apply chunk");
        assert_eq!(count(&engine, "trades"), 3, "tail invisible pre-crash");
        assert_eq!(begin.seq, 3);
    }
    // Restart: replay rebuilds the registry, abandons the open tx,
    // truncates the tail, and advances applied to the log tail.
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-txrestart");
    assert_eq!(count(&engine2, "trades"), 3, "abandoned tail must not leak");
    // The abort is logged, so followers discard the tx too.
    assert_eq!(state2.durable_applied_seq(), wal_last + 1);
    let abort = state2
        .wal()
        .expect("wal")
        .read_at(wal_last + 1)
        .expect("read")
        .expect("abort record");
    assert!(matches!(abort.kind, RecordKind::TxAbort { txid: 777 }));
    assert_eq!(state2.blocked_before_seq(), 0);
    let ts_len = std::fs::metadata(root.join("2026.12.11").join("trades").join("ts"))
        .expect("ts file")
        .len();
    assert_eq!(ts_len, 16, "2026.12.11 partition back to its 2 seeded rows");
}

/// Reads, acks and replica lag follow `applied_seq`; only the
/// persisted value waits for the open tx. A restarted replica keeps the
/// tx, because its leader is still streaming it.
#[test]
fn tx_replica_restart_keeps_open_tx() {
    let _g = tx_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let chunk = |seq, chunk_seq, start_row, when| {
        tx_chunk(
            seq,
            55,
            chunk_seq,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                start_row,
                &[(ts(when), "AAPL", 1.0)],
            )],
        )
    };
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    {
        let (engine, state) = repl_engine(&root, Role::Replica, "tx-replica-restart");
        let wal = state.wal().expect("wal");
        for record in [create, tx_begin(2, 55), chunk(3, 0, 0, 0)] {
            wal.append_at(&record).expect("log");
            engine.apply_log_record(&record).expect("apply");
        }
        assert_eq!(state.applied_seq(), 3, "in memory: not held back");
        assert_eq!(state.durable_applied_seq(), 1);
        state.persist_state().expect("persist");
    }
    let (engine, state) = repl_engine(&root, Role::Replica, "tx-replica-restart");
    assert_eq!(state.durable_applied_seq(), 1, "tx still open");
    assert_eq!(count(&engine, "trades"), 0);
    engine
        .apply_log_record(&chunk(4, 1, 1, 1))
        .expect("next chunk");
    engine
        .apply_log_record(&tx_commit(5, 55, &[(d11(), TxPlacement::InPlace, 0, 2)]))
        .expect("commit");
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(state.durable_applied_seq(), 5);
}

/// Startup tx scan over a long tail: the persisted applied watermark
/// was rewound far behind an open transaction, so the restart scan
/// must walk every record above it (hundreds of plain appends) and
/// still find the open TxBegin/TxChunk, pin the blocked watermark,
/// and truncate the tx tail — a scan that stops early or skips a
/// range would leak the uncommitted rows or lose the pin.
#[test]
fn tx_restart_scan_finds_open_tx_behind_long_tail() {
    let _g = tx_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    const PLAIN: u64 = 300;
    let begin_seq = PLAIN + 2;
    {
        let (engine, state) = repl_engine(&root, Role::Replica, "tx-long-tail");
        let wal = state.wal().expect("wal");
        wal.append_at(&create).expect("log create");
        engine.apply_log_record(&create).expect("apply create");
        for i in 0..PLAIN {
            let rec = append_record(2 + i, i, &[(ts(i as i64), "AAPL", 1.0)]);
            wal.append_at(&rec).expect("log plain");
            engine.apply_log_record(&rec).expect("apply plain");
        }
        let begin = tx_begin(begin_seq, 55);
        let chunk = tx_chunk(
            begin_seq + 1,
            55,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                PLAIN,
                &[(ts(9_000), "NVDA", 9.0), (ts(9_001), "NVDA", 10.0)],
            )],
        );
        for record in [&begin, &chunk] {
            wal.append_at(record).expect("log tx");
            engine.apply_log_record(record).expect("apply tx");
        }
        assert_eq!(count(&engine, "trades"), PLAIN as i64, "tx tail invisible");
        state.persist_state().expect("persist");
    }
    // Rewind the persisted watermarks to just after CREATE, as a hard
    // stop with a lagging checkpoint would leave them.
    let state_path = root.join(".repl_state");
    let text = std::fs::read_to_string(&state_path).expect("read state");
    let mut out = String::new();
    for line in text.lines() {
        // Strip the stale CRC trailer; a fresh one is recomputed
        // over the rewritten body below (loader requires it).
        if line.starts_with("crc=") {
            continue;
        }
        if let Some((k, _)) = line.split_once('=') {
            match k {
                "applied_seq" => {
                    out.push_str("applied_seq=1\n");
                    continue;
                }
                "synced_seq" | "seal_synced_seq" => {
                    out.push_str(&format!("{k}=0\n"));
                    continue;
                }
                _ => {}
            }
        }
        out.push_str(line);
        out.push('\n');
    }
    out.push_str(&format!(
        "crc={:08x}\n",
        esuyo_tsdb::repl::log::crc32c(out.as_bytes())
    ));
    std::fs::write(&state_path, out).expect("rewrite state");
    let (engine, state) = repl_engine(&root, Role::Replica, "tx-long-tail");
    assert_eq!(
        count(&engine, "trades"),
        PLAIN as i64,
        "open tx tail must not leak after long-tail scan"
    );
    assert_eq!(
        state.durable_applied_seq(),
        begin_seq - 1,
        "blocked watermark pinned below the open tx"
    );
    engine
        .apply_log_record(&tx_commit(
            begin_seq + 2,
            55,
            &[(d11(), TxPlacement::InPlace, PLAIN, 2)],
        ))
        .expect("commit");
    assert_eq!(count(&engine, "trades"), PLAIN as i64 + 2);
}

/// Gap 1 (A3): a snapshot created while a COPY transaction is open
/// must report the blocked-clamped seq in its manifest, expose none
/// of the uncommitted rows on install, and let WAL replay after
/// install redo the chunks and publish at TX_COMMIT — no LogGap on
/// the next chunk.
#[test]
fn tx_snapshot_while_open_installs_blocked_and_replays_without_gap() {
    let _g = tx_lock();
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "snap-leader");
    seed(&leader); // seq1 create + seq2 insert; 3 rows (2 on d11, 1 on d12)
    let base_seq = lstate.applied_seq();
    assert_eq!(base_seq, 2);
    let cols = |rows: &[(i64, &str, f64, bool, i64)]| tx_cols5(rows);
    let begin = leader
        .log_and_apply(RecordKind::TxBegin {
            txid: 900,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        })
        .expect("begin");
    // Segment-only frontend shape: chunks carry start_row 0 (a chunk
    // offset within the segment); the commit record carries the live
    // start allocated under the mode's commit serialization.
    let chunk0 = leader
        .log_and_apply(RecordKind::TxChunk {
            txid: 900,
            chunk_seq: 0,
            partitions: vec![TxPartitionChunk {
                date: d11(),
                placement: TxPlacement::Segment,
                start_row: 0,
                columns: cols(&[
                    (ts(9), "NVDA", 9.0, true, 9),
                    (ts(10), "NVDA", 10.0, true, 10),
                ]),
            }],
        })
        .expect("chunk0");
    assert_eq!(count(&leader, "trades"), 3, "open TX segments invisible");
    assert_eq!(lstate.blocked_before_seq(), begin.seq);

    // Snapshot mid-COPY: manifest seq must clamp below the BEGIN.
    let snap_dir = ldir.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create snapshot");
    assert_eq!(
        manifest.seq, base_seq,
        "snapshot seq must be the durable (blocked-clamped) seq, not applied_seq"
    );

    // Leader keeps streaming after the snapshot.
    let chunk1 = leader
        .log_and_apply(RecordKind::TxChunk {
            txid: 900,
            chunk_seq: 1,
            partitions: vec![TxPartitionChunk {
                date: d11(),
                placement: TxPlacement::Segment,
                start_row: 0,
                columns: cols(&[(ts(11), "NVDA", 11.0, true, 11)]),
            }],
        })
        .expect("chunk1");
    let commit = leader
        .log_and_apply(RecordKind::TxCommit {
            txid: 900,
            table: "trades".to_string(),
            schema_version: 1,
            partitions: vec![TxPartitionCommit {
                date: d11(),
                placement: TxPlacement::Segment,
                start_row: 2, // allocated at commit (d11 visible after the seed)
                row_count: 3,
            }],
        })
        .expect("commit");
    assert_eq!(count(&leader, "trades"), 6);

    // Install on a fresh replica: uncommitted rows stay invisible...
    let (replica, rstate) = repl_engine(rdir.path(), Role::Replica, "snap-replica");
    install_snapshot(&replica, &rstate, &snap_dir, &manifest, false).expect("install snapshot");
    assert_eq!(
        count(&replica, "trades"),
        3,
        "install must not expose the open segment rows"
    );
    // ...and replay from manifest.seq + 1 redoes every chunk without
    // a gap, publishing all rows at the commit.
    for rec in [begin, chunk0, chunk1, commit] {
        replica.apply_log_record(&rec).expect("replay chunk/commit");
    }
    assert_eq!(
        count(&replica, "trades"),
        6,
        "replayed TX publishes atomically"
    );
}

/// Install swaps the whole root tree, so stale local files from
/// the previous tree (e.g. `.txbound` visibility bounds written
/// by older versions) cannot survive at the new root.
#[test]
fn tx_snapshot_install_drops_stale_local_txbounds() {
    let _g = tx_lock();
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    let ldir = tempfile::tempdir().expect("ldir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "snap-stale-leader");
    seed(&leader);
    let snap_dir = ldir.path().join("snap-stale");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create snapshot");

    let rdir = tempfile::tempdir().expect("rdir");
    let (replica, rstate) = repl_engine(rdir.path(), Role::Replica, "snap-stale-replica");
    let stale = rdir
        .path()
        .join(".txbound")
        .join("424242-2026-12-11-trades");
    std::fs::create_dir_all(stale.parent().expect("parent")).expect("bound dir");
    std::fs::write(&stale, "0").expect("stale bound");

    install_snapshot(&replica, &rstate, &snap_dir, &manifest, false).expect("install snapshot");
    assert!(
        !stale.exists(),
        "snapshot install left a stale local .txbound file behind"
    );
    assert_eq!(count(&replica, "trades"), 3);
}

/// Gap 3 (A3): a read-only open (root locked by the writer) serves
/// only published rows; an unresolved COPY's rows sit in segment
/// files and never touch the live generation, so nothing leaks.
#[test]
fn tx_readonly_open_hides_unresolved_tail() {
    let _g = tx_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, _state) = repl_engine(&root, Role::Leader, "ro-leader");
        seed(&engine);
        engine
            .log_and_apply(RecordKind::TxBegin {
                txid: 901,
                table: "trades".to_string(),
                schema_version: 1,
                purpose: TxPurpose::Copy,
            })
            .expect("begin");
        engine
            .log_and_apply(RecordKind::TxChunk {
                txid: 901,
                chunk_seq: 0,
                partitions: vec![TxPartitionChunk {
                    date: d11(),
                    placement: TxPlacement::Segment,
                    start_row: 0,
                    columns: tx_cols5(&[
                        (ts(9), "NVDA", 9.0, true, 9),
                        (ts(10), "NVDA", 10.0, true, 10),
                    ]),
                }],
            })
            .expect("chunk");
        assert_eq!(
            count(&engine, "trades"),
            3,
            "segment rows invisible pre-restart"
        );
        // Mechanism under test: the rows live only in segment
        // files; no visibility bound is written anymore.
        let part_root = root.join("2026.12.11").join("trades");
        let seg_count = std::fs::read_dir(&part_root)
            .map(|rd| {
                rd.flatten()
                    .filter(|e| {
                        e.file_name()
                            .to_str()
                            .is_some_and(|n| n.starts_with(".seg-901--") && !n.ends_with("--start"))
                    })
                    .count()
            })
            .unwrap_or(0);
        assert_eq!(seg_count, 5, "one segment file per column for the open tx");
        assert!(
            !root.join(".txbound").exists(),
            "no .txbound visibility bounds in the segment-only design"
        );
    }
    // Writer process gone; hold the OS writer lock so the next open
    // is read-only (the atomic_insert_visibility pattern).
    let lock_file = std::fs::File::create(root.join(".lock")).expect("create .lock");
    lock_file.try_lock().expect("test holds the writer lock");
    let ro = Engine::open(&root).expect("read-only open");
    assert!(ro.is_read_only(), "locked root must open read-only");
    assert_eq!(
        count(&ro, "trades"),
        3,
        "read-only open serves only published rows; segment rows stay hidden"
    );
    drop(ro);
    drop(lock_file);
}

/// Owner decision (INSERT priority, supersedes review item 1):
/// an open Segment transaction inherited through apply (no COPY
/// frontend on this node) must NOT hold INSERTs out of its
/// partition — segment bytes never touch live files, so the
/// INSERT lands immediately at the visible end while the segment
/// is still open, and a later abort discards only the segment.
#[test]
fn tx_open_segment_does_not_block_insert() {
    let _g = tx_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = repl_engine(dir.path(), Role::Leader, "tx-seghold");
    seed(&engine); // seq1 create + seq2 insert; 3 rows (2 on d11)
    engine
        .log_and_apply(RecordKind::TxBegin {
            txid: 1000,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        })
        .expect("begin");
    engine
        .log_and_apply(RecordKind::TxChunk {
            txid: 1000,
            chunk_seq: 0,
            partitions: vec![TxPartitionChunk {
                date: d11(),
                placement: TxPlacement::Segment,
                start_row: 0,
                columns: tx_cols5(&[
                    (ts(9), "NVDA", 9.0, true, 9),
                    (ts(10), "NVDA", 10.0, true, 10),
                ]),
            }],
        })
        .expect("chunk");
    assert_eq!(
        count(&engine, "trades"),
        3,
        "segment rows invisible while open"
    );

    // No COPY frontend exists for tx 1000 on this node, and none is
    // needed: the INSERT must complete while the segment is open.
    let (tx, rx) = std::sync::mpsc::channel::<bool>();
    {
        let eng = Arc::clone(&engine);
        std::thread::spawn(move || {
            let ok = eng
                .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:09', 'IBM', 1.0, true, 1)")
                .is_ok();
            let _ = tx.send(ok);
        });
    }
    assert!(
        rx.recv_timeout(std::time::Duration::from_secs(15))
            .expect("INSERT must complete while the segment tx is open"),
        "INSERT failed"
    );
    assert_eq!(
        count(&engine, "trades"),
        4,
        "INSERT visible; segment rows still invisible"
    );

    engine
        .log_and_apply(RecordKind::TxAbort { txid: 1000 })
        .expect("abort");
    assert_eq!(
        count(&engine, "trades"),
        4,
        "abort discarded only the segment; the INSERT row stays"
    );
}

/// Gap 2 (manual mode, A3): promotion aborts transactions inherited
/// from the old leader, logging TX_ABORT, unpinning the durable
/// watermark and discarding the tail.
#[test]
fn tx_promote_aborts_inherited_open_tx() {
    let _g = tx_lock();
    let (_dir, engine, state, _root) = tx_engine("tx-promote");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    engine.apply_log_record(&tx_begin(3, 902)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            4,
            902,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                2,
                &[(ts(9), "NVDA", 9.0)],
            )],
        ))
        .expect("chunk");
    assert!(
        state.blocked_before_seq() > 0,
        "watermark pinned while open"
    );
    assert_eq!(count(&engine, "trades"), 2);

    engine.promote().expect("promote");
    assert_eq!(
        state.blocked_before_seq(),
        0,
        "promote unpins the watermark"
    );
    assert_eq!(
        state.durable_applied_seq(),
        state.applied_seq(),
        "durable watermark catches up after abort"
    );
    assert_eq!(count(&engine, "trades"), 2, "inherited tail discarded");
}

#[test]
fn tx_mem_table_commit_and_abort() {
    let _g = tx_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let rcfg = ReplConfig {
        node_id: "mem-tx".to_string(),
        initial_role: Some(Role::Replica),
        wal_dir: Some(dir.path().join("wal")),
        ..Default::default()
    };
    let state = ReplState::new(dir.path().to_path_buf(), rcfg).expect("state");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    };
    let engine = Engine::in_memory_with_options(opts);
    engine.init_replication().expect("init");
    let engine = Arc::new(engine);
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
        ))
        .expect("create");

    // Commit path.
    engine.apply_log_record(&tx_begin(2, 500)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            3,
            500,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                0,
                &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)],
            )],
        ))
        .expect("chunk");
    assert_eq!(count(&engine, "trades"), 0, "mem staging invisible");
    engine
        .apply_log_record(&tx_commit(4, 500, &[(d11(), TxPlacement::InPlace, 0, 2)]))
        .expect("commit");
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(engine.take_tx_outcome(500), Some(TxOutcome::Committed));

    // Abort path.
    engine.apply_log_record(&tx_begin(5, 501)).expect("begin2");
    engine
        .apply_log_record(&tx_chunk(
            6,
            501,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                2,
                &[(ts(2), "NVDA", 3.0)],
            )],
        ))
        .expect("chunk2");
    engine.apply_log_record(&tx_abort(7, 501)).expect("abort");
    assert_eq!(count(&engine, "trades"), 2, "aborted mem staging discarded");
    assert_eq!(engine.take_tx_outcome(501), Some(TxOutcome::Aborted));
}

#[cfg(feature = "fault-inject")]
#[test]
fn tx_fault1_inplace_chunk_redo() {
    let _g = tx_lock();
    set_tx_fault(0);
    let (_dir, engine, _state, _root) = tx_engine("tx-f1-inplace");
    engine.apply_log_record(&tx_begin(2, 200)).expect("begin");
    let chunk = tx_chunk(
        3,
        200,
        0,
        vec![tx_part(
            d11(),
            TxPlacement::InPlace,
            0,
            &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)],
        )],
    );
    set_tx_fault(TX_FAULT_AFTER_CHUNK_LAND);
    let err = engine.apply_log_record(&chunk);
    assert!(
        matches!(err, Err(Error::Io(_))),
        "fault1 must fire, got {err:?}"
    );
    assert_eq!(count(&engine, "trades"), 0);
    // Redo of the same chunk lands exactly once (overlap-verify).
    engine.apply_log_record(&chunk).expect("chunk redo");
    engine
        .apply_log_record(&tx_commit(4, 200, &[(d11(), TxPlacement::InPlace, 0, 2)]))
        .expect("commit");
    assert_eq!(count(&engine, "trades"), 2);
}

#[cfg(feature = "fault-inject")]
#[test]
fn tx_fault1_segment_chunk_redo() {
    let _g = tx_lock();
    set_tx_fault(0);
    let (_dir, engine, _state, _root) = tx_engine("tx-f1-segment");
    engine.apply_log_record(&tx_begin(2, 201)).expect("begin");
    let chunk = tx_chunk(
        3,
        201,
        0,
        vec![tx_part(
            d11(),
            TxPlacement::Segment,
            0,
            &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)],
        )],
    );
    set_tx_fault(TX_FAULT_AFTER_CHUNK_LAND);
    let err = engine.apply_log_record(&chunk);
    assert!(
        matches!(err, Err(Error::Io(_))),
        "fault1 must fire, got {err:?}"
    );
    engine
        .apply_log_record(&chunk)
        .expect("chunk redo truncates segment");
    engine
        .apply_log_record(&tx_commit(4, 201, &[(d11(), TxPlacement::Segment, 0, 2)]))
        .expect("commit");
    assert_eq!(
        count(&engine, "trades"),
        2,
        "segment redo must not duplicate"
    );
}

#[cfg(feature = "fault-inject")]
#[test]
fn tx_fault1_newpartition_chunk_redo() {
    let _g = tx_lock();
    set_tx_fault(0);
    let (_dir, engine, _state, _root) = tx_engine("tx-f1-newpart");
    engine.apply_log_record(&tx_begin(2, 202)).expect("begin");
    let chunk = tx_chunk(
        3,
        202,
        0,
        vec![tx_part(
            d12(),
            TxPlacement::NewPartition,
            0,
            &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)],
        )],
    );
    set_tx_fault(TX_FAULT_AFTER_CHUNK_LAND);
    let err = engine.apply_log_record(&chunk);
    assert!(
        matches!(err, Err(Error::Io(_))),
        "fault1 must fire, got {err:?}"
    );
    engine.apply_log_record(&chunk).expect("chunk redo");
    engine
        .apply_log_record(&tx_commit(
            4,
            202,
            &[(d12(), TxPlacement::NewPartition, 0, 2)],
        ))
        .expect("commit");
    assert_eq!(count(&engine, "trades"), 2);
}

#[cfg(feature = "fault-inject")]
#[test]
fn tx_fault2_after_commit_verify_redo() {
    let _g = tx_lock();
    set_tx_fault(0);
    let (_dir, engine, _state, _root) = tx_engine("tx-f2");
    engine.apply_log_record(&tx_begin(2, 203)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            3,
            203,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::InPlace,
                0,
                &[(ts(0), "AAPL", 1.0)],
            )],
        ))
        .expect("chunk");
    let commit = tx_commit(4, 203, &[(d11(), TxPlacement::InPlace, 0, 1)]);
    set_tx_fault(TX_FAULT_AFTER_COMMIT_VERIFY);
    let err = engine.apply_log_record(&commit);
    assert!(
        matches!(err, Err(Error::Io(_))),
        "fault2 must fire, got {err:?}"
    );
    assert_eq!(count(&engine, "trades"), 0, "nothing published at fault2");
    assert_eq!(engine.take_tx_outcome(203), None, "no outcome at fault2");
    engine.apply_log_record(&commit).expect("commit redo");
    assert_eq!(count(&engine, "trades"), 1);
    assert_eq!(engine.take_tx_outcome(203), Some(TxOutcome::Committed));
}

#[cfg(feature = "fault-inject")]
#[test]
fn tx_fault3_mid_publish_redo() {
    let _g = tx_lock();
    set_tx_fault(0);
    let (_dir, engine, _state, _root) = tx_engine("tx-f3");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0)]);
    engine.apply_log_record(&tx_begin(3, 204)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            4,
            204,
            0,
            vec![
                tx_part(
                    d11(),
                    TxPlacement::Segment,
                    1,
                    &[(ts(1), "MSFT", 2.0), (ts(2), "MSFT", 3.0)],
                ),
                tx_part(
                    d12(),
                    TxPlacement::Segment,
                    0,
                    &[
                        (ts(0), "AAPL", 1.0),
                        (ts(1), "AAPL", 2.0),
                        (ts(2), "AAPL", 3.0),
                    ],
                ),
            ],
        ))
        .expect("chunk");
    let commit = tx_commit(
        5,
        204,
        &[
            (d11(), TxPlacement::Segment, 1, 2),
            (d12(), TxPlacement::Segment, 0, 3),
        ],
    );
    set_tx_fault(TX_FAULT_MID_PUBLISH);
    let err = engine.apply_log_record(&commit);
    assert!(
        matches!(err, Err(Error::Io(_))),
        "fault3 must fire, got {err:?}"
    );
    assert_eq!(
        count(&engine, "trades"),
        1,
        "deferred publish: first merge landed physically but stays invisible"
    );
    // Redo: first segment truncates to its meta start and re-merges,
    // second segment merges for the first time.
    engine.apply_log_record(&commit).expect("commit redo");
    assert_eq!(count(&engine, "trades"), 6, "1 seed + 2 + 3 segment rows");
    assert_eq!(engine.take_tx_outcome(204), Some(TxOutcome::Committed));
}

#[cfg(feature = "fault-inject")]
#[test]
fn tx_fault4_after_publish_moves_redo() {
    let _g = tx_lock();
    set_tx_fault(0);
    let (_dir, engine, _state, _root) = tx_engine("tx-f4");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0)]);
    engine.apply_log_record(&tx_begin(3, 205)).expect("begin");
    let chunk = tx_chunk(
        4,
        205,
        0,
        vec![
            tx_part(
                d11(),
                TxPlacement::InPlace,
                1,
                &[(ts(1), "MSFT", 2.0), (ts(2), "MSFT", 3.0)],
            ),
            tx_part(
                d12(),
                TxPlacement::Segment,
                0,
                &[(ts(0), "AAPL", 1.0), (ts(1), "AAPL", 2.0)],
            ),
        ],
    );
    engine.apply_log_record(&chunk).expect("chunk");
    let commit = tx_commit(
        5,
        205,
        &[
            (d11(), TxPlacement::InPlace, 1, 2),
            (d12(), TxPlacement::Segment, 0, 2),
        ],
    );
    set_tx_fault(TX_FAULT_AFTER_PUBLISH_MOVES);
    let err = engine.apply_log_record(&commit);
    assert!(
        matches!(err, Err(Error::Io(_))),
        "fault4 must fire, got {err:?}"
    );
    assert_eq!(
        count(&engine, "trades"),
        1,
        "moves rolled back, publish never happened"
    );
    assert_eq!(
        engine.take_tx_outcome(205),
        None,
        "outcome not yet recorded"
    );
    // Redo after the rollback: WAL replay re-sends the chunk first
    // (duplicate-skipped: in-place tail bytes stayed invisible
    // beyond the watermark, segment bytes survived in their
    // segment files), then the commit re-applies exactly.
    engine.apply_log_record(&chunk).expect("chunk replay");
    engine.apply_log_record(&commit).expect("commit redo");
    assert_eq!(
        count(&engine, "trades"),
        5,
        "1 seed + 2 in-place + 2 segment"
    );
    assert_eq!(engine.take_tx_outcome(205), Some(TxOutcome::Committed));
}

/// Zero-copy publish crash safety (owner decision): committing a
/// Segment tx into an empty partition renames segment files into
/// the live generation column by column. A crash after the first
/// rename leaves a torn live generation (renamed column full,
/// the rest still segments); redo must finish exactly the
/// remaining renames — never re-copy, never duplicate, never lose.
#[cfg(feature = "fault-inject")]
#[test]
fn tx_fault5_mid_segment_rename_redo() {
    let _g = tx_lock();
    set_tx_fault(0);
    let (_dir, engine, _state, root) = tx_engine("tx-f5-rename");
    engine.apply_log_record(&tx_begin(2, 206)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            3,
            206,
            0,
            vec![tx_part(
                d12(),
                TxPlacement::Segment,
                0,
                &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)],
            )],
        ))
        .expect("chunk");
    let commit = tx_commit(4, 206, &[(d12(), TxPlacement::Segment, 0, 2)]);
    set_tx_fault(TX_FAULT_MID_SEGMENT_RENAME);
    let err = engine.apply_log_record(&commit);
    assert!(
        matches!(err, Err(Error::Io(_))),
        "fault5 must fire, got {err:?}"
    );
    // Rolled-back state: the failed commit renames the already
    // renamed column back to its segment name before returning,
    // so the live generation is empty again and every segment is
    // intact for a redo (a real crash would stop mid-rename; the
    // in-process rollback is the P1 fix this test now pins).
    let part_root = root.join("2026.12.12").join("trades");
    let ts_len = std::fs::metadata(part_root.join("ts"))
        .map(|m| m.len())
        .unwrap_or(0);
    assert_eq!(ts_len, 0, "renamed column rolled back to its segment name");
    assert!(
        part_root.join(".seg-206--ts").exists(),
        "first column restored as a segment file"
    );
    assert!(
        part_root.join(".seg-206--sym").exists(),
        "remaining columns still segment files"
    );
    assert!(
        !part_root.join(".seg-206--start").exists(),
        "replicated apply writes no --start meta (#287 round 4): \
         the commit record's start_row is the allocation evidence"
    );
    assert_eq!(
        engine.take_tx_outcome(206),
        None,
        "outcome not yet recorded"
    );
    // Redo: columns already renamed verify against the live width,
    // the rest rename now; publish lands both rows exactly once.
    engine.apply_log_record(&commit).expect("commit redo");
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(engine.take_tx_outcome(206), Some(TxOutcome::Committed));
    let part_root = root.join("2026.12.12").join("trades");
    let seg_left = std::fs::read_dir(&part_root)
        .map(|rd| {
            rd.flatten()
                .filter(|e| {
                    e.file_name()
                        .to_str()
                        .is_some_and(|n| n.starts_with(".seg-206--"))
                })
                .count()
        })
        .unwrap_or(0);
    assert_eq!(
        seg_left, 0,
        "every segment renamed into the live generation"
    );
}

/// P1 (reviewer): a failure mid-merge (after the first column's
/// bytes landed in the live file, before the rest) must roll the
/// partition back to its allocated start — the failed COPY leaves
/// zero rows — and a following INSERT must land aligned right
/// after the pre-existing rows (never interleaved with the torn
/// merge). Redo of the same commit after the rollback also works.
#[cfg(feature = "fault-inject")]
#[test]
fn tx_fault6_mid_merge_column_rolls_back() {
    let _g = tx_lock();
    set_tx_fault(0);
    let (_dir, engine, _state, root) = tx_engine("tx-f6-merge");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0)]);
    engine.apply_log_record(&tx_begin(3, 207)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            4,
            207,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::Segment,
                1,
                &[(ts(1), "MSFT", 2.0), (ts(2), "MSFT", 3.0)],
            )],
        ))
        .expect("chunk");
    let commit = tx_commit(5, 207, &[(d11(), TxPlacement::Segment, 1, 2)]);
    set_tx_fault(TX_FAULT_MID_MERGE_COLUMN);
    let err = engine.apply_log_record(&commit);
    assert!(
        matches!(err, Err(Error::Io(_))),
        "fault6 must fire, got {err:?}"
    );
    // Rolled back: only the seed row is physically present, every
    // column file cut to the allocated start (1 row).
    assert_eq!(count(&engine, "trades"), 1, "seed only after rollback");
    let part_root = root.join("2026.12.11").join("trades");
    assert_eq!(
        std::fs::metadata(part_root.join("ts"))
            .expect("ts file")
            .len(),
        8,
        "ts column truncated back to the seed row"
    );
    assert_eq!(
        std::fs::metadata(part_root.join("px"))
            .expect("px file")
            .len(),
        8,
        "px column truncated back to the seed row"
    );
    // Segments retained for redo.
    assert!(
        part_root.join(".seg-207--ts").exists(),
        "segment retained for redo after rollback"
    );
    // Redo of the same commit now succeeds and lands exactly the
    // segment rows, aligned after the seed.
    engine.apply_log_record(&commit).expect("commit redo");
    assert_eq!(count(&engine, "trades"), 3, "seed + 2 segment rows");
    let rows = match engine
        .execute("SELECT sym, px FROM trades ORDER BY ts")
        .expect("select")
    {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| (format!("{:?}", r[0]), format!("{:?}", r[1])))
            .collect::<Vec<_>>(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(rows.len(), 3);
    assert!(rows[0].0.contains("AAPL"), "seed row first: {rows:?}");
    assert!(rows[1].0.contains("MSFT"), "segment rows aligned: {rows:?}");
    assert!(rows[2].0.contains("MSFT"), "segment rows aligned: {rows:?}");
    assert_eq!(engine.take_tx_outcome(207), Some(TxOutcome::Committed));
}

/// P1 (reviewer), failure-of-rollback branch: when the rollback
/// truncate itself fails, writes are banned engine-wide until
/// restart (reads keep working) instead of serving uncertain
/// physical state.
#[cfg(feature = "fault-inject")]
#[test]
fn tx_failed_rollback_bans_writes() {
    let _g = tx_lock();
    set_tx_fault(0);
    let (_dir, engine, _state, _root) = tx_engine("tx-rb-ban");
    seed_append(&engine, 2, &[(ts(0), "AAPL", 1.0)]);
    engine.apply_log_record(&tx_begin(3, 208)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            4,
            208,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::Segment,
                1,
                &[(ts(1), "MSFT", 2.0), (ts(2), "MSFT", 3.0)],
            )],
        ))
        .expect("chunk");
    let commit = tx_commit(5, 208, &[(d11(), TxPlacement::Segment, 1, 2)]);
    set_tx_fault(TX_FAULT_MID_MERGE_COLUMN);
    set_partition_truncate_fault();
    let err = engine.apply_log_record(&commit);
    assert!(
        matches!(err, Err(Error::Io(_))),
        "fault6 must fire, got {err:?}"
    );
    set_tx_fault(0);
    assert!(
        engine.writes_banned(),
        "failed rollback must ban writes until restart"
    );
    // Reads stay available at the SQL layer (SHOW), but a table
    // SELECT hits the torn column state left by the failed
    // rollback — that uncertainty is exactly why writes are banned.
    assert!(engine.execute("SHOW esuyo_status").is_ok());
    // Writes are refused at the SQL entry point...
    let ins = engine.execute("INSERT INTO trades VALUES ('2026-12-11 10:00:09', 'MSFT', 9.0)");
    assert!(
        matches!(ins, Err(Error::Repl(_))),
        "INSERT must be refused under the ban, got {ins:?}"
    );
    // ...and at log apply.
    let append = LogRecord::new(
        6,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date: d11(),
            start_row: 1,
            columns: tx_cols(&[(ts(9), "MSFT", 9.0)]),
        },
    );
    assert!(
        matches!(engine.apply_log_record(&append), Err(Error::Repl(_))),
        "log Append must be refused under the ban"
    );
}

/// P2 (reviewer): a Segment backfill COPY of OLDER timestamps into
/// a partition whose `.attrs` says `sorted ts 1` must clear the
/// flag (prefix + segment boundary breaks monotonicity), so
/// ORDER BY ... LIMIT and LATEST ON stay correct — in-session and
/// after reopen.
#[test]
fn tx_segment_backfill_clears_sorted_flag() {
    let _g = tx_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let part_root = root.join("2026.12.11").join("trades");
    let attrs_path = part_root.join(".attrs");
    {
        let (engine, _state) = tx_engine_in(&dir, "tx-sorted-backfill");
        seed_append(&engine, 2, &[(ts(10), "AAPL", 1.0), (ts(11), "AAPL", 2.0)]);
        // Persist the sorted flag exactly as a flushed writer would.
        std::fs::create_dir_all(&part_root).expect("part dir");
        std::fs::write(&attrs_path, "sorted ts 1\n").expect("write attrs");
        engine.apply_log_record(&tx_begin(3, 209)).expect("begin");
        engine
            .apply_log_record(&tx_chunk(
                4,
                209,
                0,
                vec![tx_part(
                    d11(),
                    TxPlacement::Segment,
                    2,
                    &[(ts(5), "AAPL", 99.0), (ts(6), "MSFT", 98.0)],
                )],
            ))
            .expect("chunk");
        engine
            .apply_log_record(&tx_commit(5, 209, &[(d11(), TxPlacement::Segment, 2, 2)]))
            .expect("commit");
        assert_eq!(count(&engine, "trades"), 4);
        // The flag must now record unsorted.
        let attrs = std::fs::read_to_string(&attrs_path).expect("attrs after merge");
        assert!(
            attrs.contains("sorted ts 0"),
            "backfill of older ts must clear the sorted flag, got: {attrs}"
        );
        // ORDER BY ts LIMIT 2 must return the backfilled (oldest) rows.
        let first_two = ts_values(&engine, "SELECT ts FROM trades ORDER BY ts LIMIT 2");
        assert_eq!(
            first_two,
            vec![ts(5), ts(6)],
            "ORDER BY ts LIMIT uses true order"
        );
        // LATEST ON must return the true latest AAPL row (ts(11), px 2),
        // not the physically-last backfilled row.
        let latest = match engine
            .execute("SELECT ts, px FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym")
            .expect("latest")
        {
            QueryResult::Rows(rs) => rs
                .rows()
                .iter()
                .map(|r| (format!("{:?}", r[0]), format!("{:?}", r[1])))
                .collect::<Vec<_>>(),
            other => panic!("unexpected {other:?}"),
        };
        assert!(
            latest.iter().any(|(_, px)| px.contains('2')),
            "LATEST ON AAPL must be the ts(11) row: {latest:?}"
        );
    }
    // Reopen: the cleared flag is durable, results stay correct.
    let engine = Engine::open(&root).expect("reopen");
    let attrs = std::fs::read_to_string(&attrs_path).expect("attrs after reopen");
    assert!(attrs.contains("sorted ts 0"), "flag stays cleared: {attrs}");
    let first_two = ts_values(&engine, "SELECT ts FROM trades ORDER BY ts LIMIT 2");
    assert_eq!(first_two, vec![ts(5), ts(6)]);
}

/// A commit whose allocated start is carried in the record replays
/// idempotently even after the registry entry and the `.seg-*--start`
/// meta are gone (as they are after a restart's staging GC). Without
/// the recorded start, apply re-allocates at the current visible
/// count and merges the rows a second time — the duplicate rows then
/// fail-stop a follower with a divergent-overlap on a sealed
/// partition (`replica_consistency` failover tests saw this).
#[test]
fn tx_commit_recorded_start_replays_idempotently_after_meta_gone() {
    let _g = tx_lock();
    let (_dir, engine, _state, root) = tx_engine("tx-replay-idempotent");
    seed_append(&engine, 2, &[(ts(10), "AAPL", 1.0), (ts(11), "AAPL", 2.0)]);
    engine.apply_log_record(&tx_begin(3, 300)).expect("begin");
    engine
        .apply_log_record(&tx_chunk(
            4,
            300,
            0,
            vec![tx_part(
                d11(),
                TxPlacement::Segment,
                0,
                &[(ts(12), "AAPL", 3.0), (ts(13), "AAPL", 4.0)],
            )],
        ))
        .expect("chunk");
    let commit = tx_commit(5, 300, &[(d11(), TxPlacement::Segment, 2, 2)]);
    engine.apply_log_record(&commit).expect("commit");
    assert_eq!(count(&engine, "trades"), 4);

    // Simulate post-restart staging GC: the allocated-start meta file
    // is gone and the commit's registry entry was dropped at publish.
    let meta = root
        .join("2026.12.11")
        .join("trades")
        .join(".seg-300--start");
    let _ = std::fs::remove_file(&meta);

    // Replaying the same WAL record must be a no-op: the committed
    // start (2) still describes the already-published rows.
    engine.apply_log_record(&commit).expect("commit redo");
    assert_eq!(
        count(&engine, "trades"),
        4,
        "replay must not duplicate rows"
    );
}

fn contig_append_entry(start_row: u64, rows: &[(i64, &str, f64)]) -> RecordKind {
    RecordKind::Append {
        table: "trades".to_string(),
        date: esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
        start_row,
        columns: vec![
            ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
            ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
            ColumnData::Float(rows.iter().map(|r| r.2).collect()),
        ],
    }
}

fn px_values(engine: &Engine, sql: &str) -> Vec<f64> {
    match engine.execute(sql).expect("query") {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| match &r[0] {
                Value::Float(v) => *v,
                other => panic!("expected float, got {other:?}"),
            })
            .collect(),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn batch_contiguous_same_partition_appends_apply_as_one_run() {
    // Raft bridge batches look like this at apply: consecutive
    // Append entries for one partition at contiguous start_rows.
    // They must land -- in order -- exactly as the per-entry path
    // landed them, and whole-batch replay must stay idempotent.
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "r-contig-batch");
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
        ))
        .expect("create");
    let batch = LogRecord::new(
        2,
        1,
        RecordKind::Batch {
            entries: vec![
                contig_append_entry(0, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]),
                contig_append_entry(2, &[(ts(2), "AAPL", 3.0)]),
                contig_append_entry(3, &[(ts(3), "GOOG", 4.0), (ts(4), "MSFT", 5.0)]),
            ],
        },
    );
    engine.apply_log_record(&batch).expect("apply batch");
    assert_eq!(count(&engine, "trades"), 5);
    assert_eq!(state.applied_seq(), 2);
    assert_eq!(
        px_values(&engine, "SELECT px FROM trades ORDER BY ts"),
        vec![1.0, 2.0, 3.0, 4.0, 5.0],
        "rows must land in log order"
    );
    // Idempotent replay of the same grouped batch (fully
    // overlapping merged append) must not duplicate rows.
    engine.apply_log_record(&batch).expect("re-apply batch");
    assert_eq!(count(&engine, "trades"), 5);
    // A follow-on batch continuing at the new tail still chains.
    let next = LogRecord::new(
        3,
        1,
        RecordKind::Batch {
            entries: vec![
                contig_append_entry(5, &[(ts(5), "AAPL", 6.0)]),
                contig_append_entry(6, &[(ts(6), "MSFT", 7.0)]),
            ],
        },
    );
    engine.apply_log_record(&next).expect("apply next batch");
    assert_eq!(count(&engine, "trades"), 7);
    assert_eq!(
        px_values(&engine, "SELECT px FROM trades ORDER BY ts"),
        vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0]
    );
}

#[test]
fn batch_non_contiguous_or_mismatched_appends_fall_back_and_error() {
    // Grouping must never paper over a gap between entries (the
    // merged append would silently "fill" rows that were never
    // logged) nor a per-column variant mismatch: both keep the
    // per-entry semantics and surface the usual errors.
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = repl_engine(dir.path(), Role::Replica, "r-contig-gap");
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
        ))
        .expect("create");
    // Gap: second entry claims start 5 after a 1-row first entry.
    let gapped = LogRecord::new(
        2,
        1,
        RecordKind::Batch {
            entries: vec![
                contig_append_entry(0, &[(ts(0), "AAPL", 1.0)]),
                contig_append_entry(5, &[(ts(5), "MSFT", 2.0)]),
            ],
        },
    );
    assert!(
        matches!(engine.apply_log_record(&gapped), Err(Error::LogGap(_))),
        "gap between batch entries must surface LogGap, nothing hidden"
    );
    // Deferred publish: the first entry's physical rows stay
    // invisible after the failed record (existing semantics).
    assert_eq!(count(&engine, "trades"), 0);
    // Variant mismatch on a contiguous entry (Real where the schema
    // says Float/DOUBLE): not groupable, per-entry CorruptLog.
    let mismatched = LogRecord::new(
        3,
        1,
        RecordKind::Batch {
            entries: vec![
                contig_append_entry(0, &[(ts(0), "AAPL", 1.0)]),
                RecordKind::Append {
                    table: "trades".to_string(),
                    date: esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
                    start_row: 1,
                    columns: vec![
                        ColumnData::Timestamp(vec![ts(1)]),
                        ColumnData::SymbolStr(vec![Some("MSFT".to_string())]),
                        ColumnData::Real(vec![2.0]),
                    ],
                },
            ],
        },
    );
    assert!(
        matches!(
            engine.apply_log_record(&mismatched),
            Err(Error::CorruptLog(_))
        ),
        "variant-mismatched contiguous entry must fail per-entry validation"
    );
}

/// Minimal `tx_engine` variant over a caller-provided tempdir root
/// (so the test above can reopen the same root afterwards).
fn tx_engine_in(dir: &tempfile::TempDir, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let (engine, state) = repl_engine(dir.path(), Role::Replica, node);
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    engine.apply_log_record(&create).expect("create");
    (engine, state)
}

fn ts_values(engine: &Engine, sql: &str) -> Vec<i64> {
    match engine.execute(sql).expect("query") {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| match &r[0] {
                Value::Timestamp(v) => *v,
                other => panic!("expected timestamp, got {other:?}"),
            })
            .collect(),
        other => panic!("unexpected {other:?}"),
    }
}

/// Grouped apply must number new symbols exactly as entry-by-entry
/// apply does: a replica that replayed the same appends one record at
/// a time has to hold identical dictionary and column bytes.
#[test]
fn grouped_batch_numbers_symbols_like_single_appends() {
    let column = |name: &str, ty| esuyo_tsdb::ColumnDef::new(name, ty).expect("c");
    let schema = vec![
        column("ts", esuyo_tsdb::ColumnType::Timestamp),
        column("sym", esuyo_tsdb::ColumnType::Symbol),
        column("venue", esuyo_tsdb::ColumnType::Symbol),
    ];
    let text = |v: &str| Some(v.to_string());
    let entry = |start_row: u64, sym: &str, venue: &str| RecordKind::Append {
        table: "quotes".to_string(),
        date: esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
        start_row,
        columns: vec![
            ColumnData::Timestamp(vec![ts(start_row as i64)]),
            ColumnData::SymbolStr(vec![text(sym)]),
            ColumnData::SymbolStr(vec![text(venue)]),
        ],
    };
    let entries = vec![
        entry(0, "AAPL", "XNAS"),
        entry(1, "IBM", "XNYS"),
        entry(2, "MSFT", "BATS"),
    ];
    let apply = |records: Vec<RecordKind>| {
        let dir = tempfile::tempdir().expect("tempdir");
        let (engine, _state) = repl_engine(dir.path(), Role::Replica, "r-sym-order");
        let create = RecordKind::CreateTable {
            name: "quotes".to_string(),
            schema: schema.clone(),
            cluster_by: None,
            primary_key: Vec::new(),
        };
        for (seq, kind) in std::iter::once(create).chain(records).enumerate() {
            engine
                .apply_log_record(&LogRecord::new(seq as u64 + 1, 1, kind))
                .expect("apply");
        }
        let part = dir.path().join("2026.12.11").join("quotes");
        let columns: Vec<Vec<u8>> = ["sym", "venue"]
            .iter()
            .map(|c| std::fs::read(part.join(c)).expect("column"))
            .collect();
        (
            std::fs::read(dir.path().join("sym")).expect("dictionary"),
            columns,
        )
    };
    let one_by_one = apply(entries.clone());
    let grouped = apply(vec![RecordKind::Batch { entries }]);
    assert_eq!(one_by_one, grouped);
}
