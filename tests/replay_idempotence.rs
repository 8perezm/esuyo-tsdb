//! Replay idempotence property (Raft soak follow-up).
//!
//! A node may be asked to re-apply any already-applied suffix of the
//! committed log onto its *current* on-disk state: manual WAL recovery
//! with a stale applied watermark, a Raft follower re-applying committed
//! entries after a restart, or a streaming catch-up that overlaps what
//! is already on disk. Starting from every position, this must succeed
//! and leave schemas and rows byte-for-byte identical.
//!
//! The complementary property is that a *genuine* gap — a node that
//! never saw the CREATE and has no snapshot — must still fail loudly.
//! Silently treating every missing table as a replay would hide such a
//! node forever, which is worse than a fail-stop.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::repl::record::AlterOp;
use esuyo_tsdb::{
    ColumnDef, ColumnType, Date, Engine, EngineOptions, Error, LogRecord, QueryResult, RecordKind,
    ReplConfig, ReplState, Role, Value,
};

/// Tiny deterministic xorshift generator: the history is reproducible
/// from a seed, so a failing replay can be re-run verbatim.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9e37_79b9_7f4a_7c15)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len())]
    }
}

const D0: &str = "2026-12-11";
const D1: &str = "2026-12-12";
const NAMES: &[&str] = &["t0", "t1", "t2"];

fn replicated_engine(root: &Path) -> (Engine, Arc<ReplState>) {
    let cfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("replicated engine");
    (engine, state)
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.rows().to_vec(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn scalar(v: &Value) -> String {
    v.to_text().unwrap_or_else(|| "<null>".to_string())
}

/// Sequence records are logged inside a Batch on the serial INSERT
/// commit path, so look through batch entries too.
fn has_seq(kind: &RecordKind) -> bool {
    match kind {
        RecordKind::SeqAlloc { .. } | RecordKind::SeqSetVal { .. } => true,
        RecordKind::Batch { entries } => entries.iter().any(has_seq),
        _ => false,
    }
}

/// The complete observable state: the set of user tables, every column's
/// name and SQL type (in ordinal order), every row as a sorted multiset,
/// and the serial sequence high-water file.
#[derive(Debug, PartialEq, Eq, Clone)]
struct Snapshot {
    tables: Vec<(String, Vec<(String, String)>)>,
    data: Vec<(String, Vec<String>)>,
    seq: Vec<u8>,
}

fn snapshot(engine: &Engine, root: &Path) -> Snapshot {
    let names: BTreeSet<String> = rows(
        engine,
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'",
    )
    .into_iter()
    .filter_map(|r| r.first().map(scalar))
    .collect();
    let mut tables = Vec::new();
    let mut data = Vec::new();
    for name in names {
        let cols = rows(
            engine,
            &format!(
                "SELECT column_name, data_type FROM information_schema.columns \
                 WHERE table_name = '{name}' ORDER BY ordinal_position"
            ),
        )
        .into_iter()
        .map(|r| (scalar(&r[0]), scalar(&r[1])))
        .collect::<Vec<_>>();
        let mut r = rows(engine, &format!("SELECT * FROM {name}"))
            .into_iter()
            .map(|r| r.iter().map(scalar).collect::<Vec<_>>().join("|"))
            .collect::<Vec<_>>();
        r.sort();
        tables.push((name.clone(), cols));
        data.push((name, r));
    }
    Snapshot {
        tables,
        data,
        seq: std::fs::read(root.join(".seq")).unwrap_or_default(),
    }
}

#[derive(Clone)]
struct LiveTable {
    /// Effective name (rename updates this).
    name: String,
    columns: Vec<String>,
    retyped: bool,
    repaired: bool,
}

/// Generate one random workload and return all committed WAL records in
/// log order. Only statements the engine accepted are logged, so a
/// random op that is invalid for the current shape simply contributes
/// nothing (the next op might become valid after a CREATE/ALTER).
fn build_history(rng: &mut Rng, engine: &Engine, state: &Arc<ReplState>) -> Vec<LogRecord> {
    let mut live: Vec<LiveTable> = Vec::new();
    let mut used_serial = false;
    let mut history = Vec::new();
    let mut prev_seq = state.wal().expect("wal").last_seq();

    for _ in 0..26 {
        let choice = rng.below(12);
        let sql = match choice {
            0 | 1 if live.len() < NAMES.len() => {
                let free = NAMES
                    .iter()
                    .find(|n| !live.iter().any(|t| t.name == **n))
                    .copied();
                let Some(name) = free else {
                    continue;
                };
                // Reusing a name that was previously CREATEd and DROPped
                // is intentional: it exercises stale-generation replay.
                let serial = !used_serial && rng.below(3) == 0;
                let id = if serial {
                    used_serial = true;
                    " id SERIAL,"
                } else {
                    ""
                };
                live.push(LiveTable {
                    name: name.to_string(),
                    columns: if serial {
                        vec!["id".into(), "ts".into(), "sym".into(), "qty".into()]
                    } else {
                        vec!["ts".into(), "sym".into(), "qty".into()]
                    },
                    retyped: false,
                    repaired: false,
                });
                Some(format!(
                    "CREATE TABLE {name} ({id} ts TIMESTAMP, sym SYMBOL, qty LONG) CLUSTER BY (sym)"
                ))
            }
            2..=4 if !live.is_empty() => {
                let t = rng.pick(&live).clone();
                let date = *rng.pick(&[D0, D1]);
                let q = rng.below(50) as i64;
                // The serial `id` column is auto-generated, so inserts
                // never name it regardless of the table's generation.
                let cols = "ts, sym, qty";
                Some(format!(
                    "INSERT INTO {} ({cols}) VALUES ('{date} 10:00:00', 'S{}', {q})",
                    t.name,
                    rng.below(3)
                ))
            }
            5 if !live.is_empty() => {
                // Multi-date INSERT: logs a tx (or a Batch) spanning two
                // partitions, i.e. rollover through the tx apply path.
                let t = rng.pick(&live).clone();
                let q = rng.below(50) as i64;
                let cols = "ts, sym, qty";
                Some(format!(
                    "INSERT INTO {} ({cols}) VALUES ('{D0} 11:00:00', 'M', {q}), ('{D1} 11:00:00', 'M', {})",
                    t.name,
                    q + 1
                ))
            }
            6 if !live.is_empty() => {
                let t = rng.pick(&live).clone();
                // Match existing rows (qty values generated above are
                // all non-negative) so a DELETE actually commits a
                // DeleteCommit record instead of deleting nothing.
                Some(format!("DELETE FROM {} WHERE qty >= 0", t.name))
            }
            7 if !live.is_empty() => {
                let t = rng.pick(&live).clone();
                Some(format!(
                    "SEAL TABLE {} FOR DATE '{}'",
                    t.name,
                    *rng.pick(&[D0, D1])
                ))
            }
            8 if !live.is_empty() => {
                let idx = rng.below(live.len());
                let mut t = live[idx].clone();
                match rng.below(5) {
                    0 if !t.columns.iter().any(|c| c == "px") => {
                        live[idx].columns.push("px".into());
                        Some(format!(
                            "ALTER TABLE {} ADD COLUMN px DOUBLE DEFAULT 1.5",
                            t.name
                        ))
                    }
                    1 if t.columns.len() > 3 => {
                        let col = t.columns.pop().expect("nonempty");
                        Some(format!("ALTER TABLE {} DROP COLUMN {col}", t.name))
                    }
                    2 if t.columns.iter().any(|c| c == "qty") => {
                        let to = if rng.below(2) == 0 { "amount" } else { "qty" };
                        if to != "qty" {
                            if let Some(c) = live[idx].columns.iter_mut().find(|c| **c == "qty") {
                                *c = to.to_string();
                            }
                        }
                        Some(format!("ALTER TABLE {} RENAME COLUMN qty TO {to}", t.name))
                    }
                    3 if !t.retyped => {
                        live[idx].retyped = true;
                        Some(format!(
                            "ALTER TABLE {} ALTER COLUMN qty SET DATA TYPE DOUBLE USING qty * 10",
                            t.name
                        ))
                    }
                    _ if !t.repaired => {
                        live[idx].repaired = true;
                        Some(format!("ALTER TABLE {} REPAIR PARTITIONS", t.name))
                    }
                    _ => None,
                }
            }
            9 if !live.is_empty() => {
                let idx = rng.below(live.len());
                let old = live[idx].name.clone();
                let free = NAMES
                    .iter()
                    .find(|n| !live.iter().any(|t| t.name == **n))
                    .copied();
                let Some(new) = free else { continue };
                live[idx].name = new.to_string();
                Some(format!("ALTER TABLE {old} RENAME TO {new}"))
            }
            10 if !live.is_empty() => {
                let idx = rng.below(live.len());
                let name = live[idx].name.clone();
                live.remove(idx);
                Some(format!("DROP TABLE {name}"))
            }
            _ => None,
        };
        let Some(sql) = sql else { continue };
        // An op can be invalid for the current physical shape (e.g. SEAL
        // of an empty date, or a retype after a RENAME away from `qty`).
        // A rejected statement logs nothing; skip it and keep generating.
        if engine.execute(&sql).is_err() {
            continue;
        }
        let wal = state.wal().expect("wal");
        let last = wal.last_seq();
        for seq in prev_seq + 1..=last {
            if let Some(rec) = wal.read_at(seq).expect("read committed record") {
                history.push(rec);
            }
        }
        prev_seq = last;
    }
    history
}

fn assert_same(before: &Snapshot, after: &Snapshot, label: &str) {
    assert_eq!(
        before.tables, after.tables,
        "{label}: schema changed after replay"
    );
    assert_eq!(
        before.data, after.data,
        "{label}: rows changed after replay"
    );
    assert_eq!(
        before.seq, after.seq,
        "{label}: sequence high-water changed"
    );
}

/// Property: for a random history, replaying every suffix `[k..]` onto
/// the final state succeeds and leaves schemas, rows and sequence state
/// exactly as they were.
#[test]
fn replay_every_suffix_is_idempotent() {
    let mut covered: BTreeSet<&'static str> = BTreeSet::new();
    for seed in 0..8u64 {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state) = replicated_engine(&root);
        let mut rng = Rng::new(seed);
        let history = build_history(&mut rng, &engine, &state);
        for rec in &history {
            let label = match &rec.kind {
                RecordKind::CreateTable { .. } => "CREATE",
                RecordKind::DropTable { .. } => "DROP",
                RecordKind::Append { .. } => "INSERT",
                RecordKind::SealPartition { .. } => "SEAL",
                RecordKind::AlterTable { .. } => "ALTER",
                RecordKind::RepairPartitions { .. } => "REPAIR",
                RecordKind::RenameTable { .. } => "RENAME",
                _ if has_seq(&rec.kind) => "SERIAL",
                // A multi-date INSERT logs as a single Batch of Appends
                // (the atomic "copy" of rows across partitions).
                RecordKind::Batch { .. }
                | RecordKind::TxBegin { .. }
                | RecordKind::TxCommit { .. } => "COPY",
                RecordKind::DeleteCommit { .. }
                | RecordKind::DeleteBegin { .. }
                | RecordKind::DeleteCommitMarker { .. } => "DELETE",
                _ => "other",
            };
            covered.insert(label);
        }
        assert!(
            history.len() >= 5,
            "seed {seed}: too short a history ({} records)",
            history.len()
        );
        let before = snapshot(&engine, &root);
        // Close and reopen before replaying: a stale in-memory epoch map
        // must not be what makes replay idempotent.
        let tip = history.last().expect("history").seq;
        drop(engine);
        drop(state);
        let (engine, engine_state) = replicated_engine(&root);
        engine_state
            .set_applied_for_test(tip)
            .expect("restore applied after restart");
        for k in 0..history.len() {
            for (i, rec) in history[k..].iter().enumerate() {
                engine.apply_log_record(rec).unwrap_or_else(|e| {
                    panic!(
                        "seed {seed}: replay from {k} failed at offset {i} \
                         (seq {}, kind {:?}): {e}",
                        rec.seq, rec.kind
                    )
                });
            }
            let after = snapshot(&engine, &root);
            assert_same(&before, &after, &format!("seed {seed}, replay from {k}"));
        }
    }
    // The property is only meaningful if the histories actually contain
    // every kind we claim to replay idempotently.
    for kind in [
        "CREATE", "DROP", "INSERT", "SEAL", "ALTER", "REPAIR", "RENAME", "COPY", "DELETE",
    ] {
        assert!(
            covered.contains(kind),
            "no {kind} record was ever generated"
        );
    }
}

/// Serial columns are covered deterministically: the random generator
/// only creates one with some probability, but a SERIAL CREATE + INSERT
/// must also replay idempotently (the SeqAlloc high-water is max-set).
#[test]
fn serial_column_replay_is_idempotent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let (engine, state) = replicated_engine(&root);
    engine
        .execute("CREATE TABLE s (id SERIAL, ts TIMESTAMP, sym SYMBOL, qty LONG) CLUSTER BY (sym)")
        .expect("serial create");
    engine
        .execute("INSERT INTO s (ts, sym, qty) VALUES ('2026-12-11 10:00:00', 'A', 1), ('2026-12-11 11:00:00', 'B', 2)")
        .expect("serial insert");
    engine
        .execute("INSERT INTO s (ts, sym, qty) VALUES ('2026-12-11 12:00:00', 'C', 3)")
        .expect("serial insert continuing the sequence");

    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    let mut history = Vec::new();
    for seq in 1..=last {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            history.push(rec);
        }
    }
    assert!(
        history.iter().any(|r| has_seq(&r.kind)),
        "serial inserts must log SeqAlloc records (possibly inside a Batch)"
    );
    let before = snapshot(&engine, &root);
    drop(engine);
    drop(state);
    let (engine, _) = replicated_engine(&root);
    for k in 0..history.len() {
        for rec in &history[k..] {
            engine.apply_log_record(rec).unwrap_or_else(|e| {
                panic!("serial replay from {k} failed at seq {}: {e}", rec.seq)
            });
        }
        assert_same(
            &before,
            &snapshot(&engine, &root),
            &format!("serial replay from {k}"),
        );
    }
}

/// All committed records in a leader's WAL, in order.
fn wal_history(state: &Arc<ReplState>) -> Vec<LogRecord> {
    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    (1..=last)
        .filter_map(|seq| wal.read_at(seq).expect("read wal"))
        .collect()
}

/// The reviewer's counterexample: a fresh replica applying
/// `CREATE t; INSERT t; RENAME t->u; CREATE t` in order must build both
/// `u` (with its row) and the new `t`; and a node that already applied
/// the whole log must be able to re-apply every suffix without losing
/// either. A forward-log-scanning staleness check fails the fresh node
/// here because it skips the ancestor records before they ever landed.
#[test]
fn name_reuse_sequence_matches_leader_fresh_and_every_replay_position() {
    let dir = tempfile::tempdir().expect("tempdir");
    let leader_root = dir.path().join("leader");
    let (leader, state) = replicated_engine(&leader_root);

    leader
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("first CREATE t");
    leader
        .execute("INSERT INTO t (ts, sym, qty) VALUES ('2026-12-11 10:00:00', 'A', 42)")
        .expect("INSERT into original t");
    leader
        .execute("ALTER TABLE t RENAME TO u")
        .expect("RENAME t->u");
    leader
        .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
        .expect("re-CREATE t with a different shape");
    leader
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.5)")
        .expect("INSERT into new t");

    let history = wal_history(&state);
    assert!(
        history.len() >= 5,
        "expected the full lifecycle in the log, got {} records",
        history.len()
    );
    let expected = snapshot(&leader, &leader_root);
    assert!(
        expected.tables.iter().any(|(n, _)| n == "t")
            && expected.tables.iter().any(|(n, _)| n == "u"),
        "leader must end with both t and u: {:?}",
        expected.tables
    );
    assert!(
        expected
            .data
            .iter()
            .any(|(n, rows)| n == "u" && rows.len() == 1),
        "renamed u must keep its row: {:?}",
        expected.data
    );

    // Fresh replica: a real follower receives the whole log into its
    // WAL, then applies it from seq 1. Nothing is on disk yet, so no
    // record may be skipped as a "stale ancestor".
    let fresh_root = dir.path().join("fresh");
    let (fresh, fresh_state) = replicated_engine(&fresh_root);
    let fresh_wal = fresh_state.wal().expect("fresh wal");
    for rec in &history {
        fresh_wal
            .append_at(rec)
            .expect("seed fresh WAL with the leader's log");
    }
    fresh_state
        .force_set_applied_persisted(0)
        .expect("reset applied");
    for rec in &history {
        fresh
            .apply_log_record(rec)
            .unwrap_or_else(|e| panic!("fresh apply seq {} ({:?}): {e}", rec.seq, rec.kind));
    }
    // Close and reopen from disk: the durable epoch map, not in-memory
    // state or a WAL scan, must still describe the built tables.
    drop(fresh);
    drop(fresh_state);
    let (fresh, _) = replicated_engine(&fresh_root);
    assert_eq!(
        snapshot(&fresh, &fresh_root),
        expected,
        "fresh replica diverged from leader after restart"
    );

    // Replayed node: apply all, close/reopen from disk, then re-apply
    // every suffix onto the state that was actually persisted.
    let replay_root = dir.path().join("replay");
    let (node, node_state) = replicated_engine(&replay_root);
    for rec in &history {
        node.apply_log_record(rec)
            .unwrap_or_else(|e| panic!("initial apply seq {}: {e}", rec.seq));
    }
    drop(node);
    drop(node_state);
    let (node, _) = replicated_engine(&replay_root);
    for k in 0..history.len() {
        for rec in &history[k..] {
            node.apply_log_record(rec).unwrap_or_else(|e| {
                panic!(
                    "replay from {k} failed at seq {} ({:?}): {e}",
                    rec.seq, rec.kind
                )
            });
        }
        assert_eq!(
            snapshot(&node, &replay_root),
            expected,
            "replay from {k} diverged from leader"
        );
    }
}

/// Randomised differential: for each generated history, both a fresh
/// replica (applying the log from seq 1) and a node replaying every suffix
/// onto its already-applied state must match the leader byte-for-byte.
#[test]
fn random_history_fresh_and_replayed_match_leader() {
    for seed in 0..8u64 {
        let dir = tempfile::tempdir().expect("tempdir");
        let leader_root = dir.path().join("leader");
        let (leader, state) = replicated_engine(&leader_root);
        let mut rng = Rng::new(seed);
        let history = build_history(&mut rng, &leader, &state);
        assert!(history.len() >= 5, "seed {seed}: history too short");
        let expected = snapshot(&leader, &leader_root);

        let fresh_root = dir.path().join("fresh");
        let (fresh, fresh_state) = replicated_engine(&fresh_root);
        for rec in &history {
            fresh
                .apply_log_record(rec)
                .unwrap_or_else(|e| panic!("seed {seed}: fresh apply seq {}: {e}", rec.seq));
        }
        drop(fresh);
        drop(fresh_state);
        let (fresh, _) = replicated_engine(&fresh_root);
        assert_eq!(
            snapshot(&fresh, &fresh_root),
            expected,
            "seed {seed}: fresh replica diverged from leader after restart"
        );

        let replay_root = dir.path().join("replay");
        let (node, node_state) = replicated_engine(&replay_root);
        for rec in &history {
            node.apply_log_record(rec)
                .unwrap_or_else(|e| panic!("seed {seed}: initial apply seq {}: {e}", rec.seq));
        }
        drop(node);
        drop(node_state);
        let (node, node_state) = replicated_engine(&replay_root);
        // These records were applied from a slice, not the node's own WAL,
        // so startup replay cannot advance the watermark: restore it to
        // the tip before re-applying suffixes (a real node has this via
        // WAL replay). The epoch map itself came from the state file.
        node_state
            .set_applied_for_test(history.last().expect("history").seq)
            .expect("restore applied after restart");
        for k in 0..history.len() {
            for rec in &history[k..] {
                node.apply_log_record(rec).unwrap_or_else(|e| {
                    panic!(
                        "seed {seed}: replay from {k} failed at seq {}: {e}",
                        rec.seq
                    )
                });
            }
            assert_eq!(
                snapshot(&node, &replay_root),
                expected,
                "seed {seed}: replay from {k} diverged from leader"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Genuine gaps must still be loud. A fresh replicated node with a WAL that
// does not contain the CREATE (no snapshot installed) is the canonical case.
// ---------------------------------------------------------------------------

fn ghost_schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef {
            name: "ts".into(),
            ty: ColumnType::Timestamp,
            id: 1,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "qty".into(),
            ty: ColumnType::Long,
            id: 2,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "px".into(),
            ty: ColumnType::Float,
            id: 3,
            default: None,
            typmod: -1,
        },
    ]
}

#[test]
fn genuine_gap_alter_without_create_fails_loudly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = replicated_engine(&dir.path().join("db"));
    let rec = LogRecord::new(
        1,
        1,
        RecordKind::AlterTable {
            txid: 11,
            table: "ghost".into(),
            expected_version: 1,
            final_schema: ghost_schema(),
            final_cluster_by: None,
            ops: vec![AlterOp::AddColumn { id: 3 }],
        },
    );
    let err = engine.apply_log_record(&rec).expect_err("gap must fail");
    assert!(
        matches!(err, Error::LogGap(_)),
        "expected LogGap for a node that never saw CREATE, got {err:?}"
    );
}

#[test]
fn genuine_gap_repair_without_create_fails_loudly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = replicated_engine(&dir.path().join("db"));
    let rec = LogRecord::new(
        1,
        1,
        RecordKind::RepairPartitions {
            txid: 12,
            table: "ghost".into(),
            schema_version: 1,
        },
    );
    let err = engine.apply_log_record(&rec).expect_err("gap must fail");
    assert!(
        matches!(err, Error::LogGap(_)),
        "expected LogGap for a node that never saw CREATE, got {err:?}"
    );
}

#[test]
fn genuine_gap_rename_without_create_fails_loudly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = replicated_engine(&dir.path().join("db"));
    let rec = LogRecord::new(
        1,
        1,
        RecordKind::RenameTable {
            txid: 13,
            table_id: 0,
            old_name: "ghost".into(),
            new_name: "ghost2".into(),
        },
    );
    let err = engine.apply_log_record(&rec).expect_err("gap must fail");
    assert!(
        matches!(err, Error::LogGap(_)),
        "expected LogGap for a node that never saw CREATE, got {err:?}"
    );
}

#[test]
fn genuine_gap_append_without_create_fails_loudly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = replicated_engine(&dir.path().join("db"));
    let rec = LogRecord::new(
        1,
        1,
        RecordKind::Append {
            table: "ghost".into(),
            date: Date::new(2026, 12, 11).expect("date"),
            start_row: 0,
            columns: vec![
                esuyo_tsdb::ColumnData::Timestamp(vec![1_796_979_600_000_000_000]),
                esuyo_tsdb::ColumnData::Long(vec![1]),
            ],
        },
    );
    let err = engine.apply_log_record(&rec).expect_err("gap must fail");
    assert!(
        matches!(err, Error::LogGap(_)),
        "expected LogGap for a node that never saw CREATE, got {err:?}"
    );
}

// ---------------------------------------------------------------------------
// Direct DDL paths and real restarts (blockers 2 and 3).
// ---------------------------------------------------------------------------

#[cfg(feature = "fault-inject")]
use esuyo_tsdb::set_epoch_marker_fault;

const DDL_CREATE: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)";
const DDL_INSERT: &str = "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)";
const DDL_ALTER: &str = "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5";
const DDL_RENAME: &str = "ALTER TABLE t RENAME TO u";
const DDL_DROP_U: &str = "DROP TABLE u";
const DDL_DROP_T: &str = "DROP TABLE t";
const DDL_RECREATE: &str = "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)";

/// Show that DDL executed directly on a replicated leader (not through a
/// caller-supplied `apply_log_record` loop) still records its durable name
/// epochs: CREATE establishes an id, RENAME carries it to the new name,
/// DROP resets it to 0.
#[test]
#[cfg(feature = "fault-inject")]
fn leader_direct_ddl_records_name_epochs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = replicated_engine(&dir.path().join("db"));
    engine.execute(DDL_CREATE).expect("CREATE t");
    let (_, create_id) = state.name_epoch_for_test("t").expect("CREATE epoch for t");
    assert_ne!(create_id, 0, "a created table has a non-zero generation id");
    engine.execute(DDL_ALTER).expect("ALTER t");
    engine.execute(DDL_RENAME).expect("RENAME t -> u");
    let (_, u_id) = state.name_epoch_for_test("u").expect("RENAME epoch for u");
    assert_eq!(u_id, create_id, "RENAME must carry the table id to u");
    engine.execute(DDL_DROP_U).expect("DROP u");
    let (drop_seq, drop_id) = state.name_epoch_for_test("u").expect("DROP epoch for u");
    assert_eq!(drop_id, 0, "a dropped name is generation 0");
    assert!(state.name_epoch_for_test("t").is_some());
    let t_seq = state.name_epoch_for_test("t").unwrap().0;
    assert!(drop_seq >= t_seq);
}

/// A standalone server has no replication state, but it must still survive
/// a hard kill after each DDL sequence and reopen with identical data.
/// `Engine::open` is dropped without any graceful marker write — the same
/// disk image an abrupt process exit leaves behind.
#[test]
fn standalone_server_ddl_restart_converges() {
    let sequences: [&[&str]; 2] = [
        &[DDL_CREATE, DDL_INSERT, DDL_ALTER, DDL_DROP_T],
        &[
            DDL_CREATE,
            DDL_INSERT,
            DDL_ALTER,
            DDL_RENAME,
            DDL_DROP_U,
            DDL_RECREATE,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 9.5)",
        ],
    ];
    for (i, statements) in sequences.into_iter().enumerate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let expected = {
            let engine = Engine::open(&root).expect("standalone engine");
            for sql in statements {
                engine
                    .execute(sql)
                    .unwrap_or_else(|e| panic!("case {i} {sql}: {e}"));
            }
            snapshot(&engine, &root)
        }; // abrupt drop: no graceful close or marker flush
        let reopened = Engine::open(&root).expect("standalone reopen after kill");
        assert_eq!(
            snapshot(&reopened, &root),
            expected,
            "standalone case {i} diverged after restart"
        );
    }
}

/// Crash simulation for a manual-replication leader: arm a fault that skips
/// the epoch/applied-marker persistence after the schema change's data has
/// been fsynced, drop the engine (kill -9), and reopen. Startup must replay
/// the lagging suffix and converge to the exact data an uncrashed leader has.
/// Both sequences end in a name being reused, the case that used to lose a
/// generation when replay leaned on a forward WAL scan.
#[test]
#[cfg(feature = "fault-inject")]
fn manual_leader_crash_before_marker_restart_converges() {
    // (statements before the faulted one, the faulted DDL)
    let cases: [(&[&str], &str); 2] = [
        (
            &[DDL_CREATE, DDL_INSERT, DDL_ALTER],
            DDL_DROP_T, // CREATE, ALTER, DROP
        ),
        (
            &[DDL_CREATE, DDL_INSERT, DDL_ALTER, DDL_RENAME, DDL_DROP_U],
            DDL_RECREATE, // CREATE, ALTER, RENAME, DROP, CREATE
        ),
    ];
    for (i, (before, faulted)) in cases.into_iter().enumerate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ref_root = dir.path().join("ref");
        let db_root = dir.path().join("db");

        let (reference, _) = replicated_engine(&ref_root);
        for sql in before.iter().copied().chain(std::iter::once(faulted)) {
            reference
                .execute(sql)
                .unwrap_or_else(|e| panic!("case {i} ref {sql}: {e}"));
        }
        let expected = snapshot(&reference, &ref_root);

        let (engine, state) = replicated_engine(&db_root);
        for sql in before {
            engine
                .execute(sql)
                .unwrap_or_else(|e| panic!("case {i} db {sql}: {e}"));
        }
        // Data change lands on disk but the durable marker lags.
        set_epoch_marker_fault(true);
        engine
            .execute(faulted)
            .unwrap_or_else(|e| panic!("case {i} faulted {faulted}: {e}"));
        let last_wal = state.wal().expect("wal").last_seq();
        // Read the marker from disk with a fresh state (no WAL attached,
        // so nothing is replayed): the in-memory applied seq advanced,
        // but persistence was skipped by the fault.
        let probe = ReplState::new(
            db_root.clone(),
            ReplConfig {
                node_id: "marker-probe".into(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("persisted-state probe");
        let persisted_applied = probe.applied_seq();
        assert!(
            persisted_applied < last_wal,
            "case {i}: fault must leave the persisted marker lagging ({persisted_applied} < {last_wal})"
        );
        drop(engine);
        drop(state);
        set_epoch_marker_fault(false);

        // Reopen replays from the lagging marker.
        let (reopened, reopened_state) = replicated_engine(&db_root);
        assert_eq!(
            reopened_state.applied_seq(),
            last_wal,
            "case {i}: restart must replay through the whole committed log"
        );
        assert_eq!(
            snapshot(&reopened, &db_root),
            expected,
            "case {i}: leader diverged after crash/restart"
        );
    }
}
