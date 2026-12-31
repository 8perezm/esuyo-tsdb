//! CREATE/DROP INDEX: secondary indexes on SYMBOL and non-SYMBOL
//! columns, UNIQUE enforcement (23505) on INSERT/UPDATE/COPY,
//! catalog visibility (pg_class/pg_index/pg_indexes), EXPLAIN,
//! persistence across restart, DROP TABLE/RENAME interplay,
//! manual replication, COPY and explicit-transaction enforcement,
//! and SIGKILL durability — on both backends where applicable.
//! Expected values are computed by an independent in-Rust model
//! (brute-force filter over the inserted tuples), never by the
//! engine under test.

use esuyo_tsdb::{Engine, Error, QueryResult, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn affected(engine: &Engine, sql: &str) -> u64 {
    match ok(engine, sql) {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("expected command for {sql:?}, got {other:?}"),
    }
}

/// Run `f` against a fresh in-memory engine and a fresh on-disk engine.
fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

fn l(n: i64) -> Value {
    Value::Long(n)
}

fn t(s: &str) -> Value {
    Value::Text(s.to_string())
}

fn unique_err(engine: &Engine, sql: &str) -> String {
    match engine.execute(sql) {
        Err(Error::UniqueViolation(m)) => m,
        other => panic!("expected UniqueViolation for {sql:?}, got {other:?}"),
    }
}

fn count(engine: &Engine, table: &str) -> i64 {
    let rows = value_rows(engine, &format!("SELECT COUNT(*) FROM {table}"));
    match &rows[0][0] {
        Value::Long(n) => *n,
        other => panic!("count not Long: {other:?}"),
    }
}

/// 100 rows into `t (a LONG, v LONG)`: `a = 1` on 49 rows, `a = 2`
/// on one row, the rest unique; `v` is unique. Used by the EXPLAIN
/// gate repros — a = 1 is too common to seek, a = 2 is selective.
fn seed_heavy_a(engine: &Engine) {
    let mut bulk = String::from("INSERT INTO t VALUES ");
    for i in 1..=100i64 {
        if i > 1 {
            bulk.push_str(", ");
        }
        let a = if i == 2 {
            2
        } else if i <= 50 {
            1
        } else {
            i
        };
        bulk.push_str(&format!("({a}, {i})"));
    }
    ok(engine, &bulk);
}

/// EXPLAIN text of `sql` (a SELECT) joined into one string.
fn explain_text(engine: &Engine, sql: &str) -> String {
    text_rows(engine, sql)
        .iter()
        .map(|r| r[0].clone().unwrap_or_default())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Cumulative `idx_scan` for `idx` from `pg_stat_user_indexes`.
fn idx_scan(engine: &Engine, idx: &str) -> i64 {
    let rows = value_rows(
        engine,
        &format!("SELECT idx_scan FROM pg_stat_user_indexes WHERE indexrelname = '{idx}'"),
    );
    match &rows[0][0] {
        Value::Long(n) => *n,
        other => panic!("idx_scan not Long: {other:?}"),
    }
}

/// Poll until the background build for `idx` is no longer reported as
/// building. The executor's ≤10% selectivity gate means EXPLAIN may
/// legitimately decline to claim an Index Scan even for a ready index
/// (e.g. a 2-row table), so readiness is observed by the *absence* of
/// the `(index … building)` annotation. Executing the probe is what
/// schedules lazy builds, so keep doing that each iteration (EXPLAIN
/// alone must not mutate anything).
fn wait_index_ready(engine: &Engine, probe_sql: &str, idx: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let _ = engine.execute(probe_sql);
        let plan = explain_text(engine, &format!("EXPLAIN {probe_sql}"));
        if !plan.contains(&format!("index {idx} building")) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "index {idx} never became ready; last plan:\n{plan}"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

/// Find a file whose name ends with `suffix` anywhere under `dir`.
///
/// Deterministic pick (#679, same fix as `text_storage.rs`):
/// collect every match, then prefer a real partition over the
/// empty `1970.01.01` schema stamp, a non-empty file over a
/// zero-length one, and the greatest path among the rest —
/// never the first entry the directory happens to list, which
/// on disk is often the stamp. Stamp/empty matches are still
/// returned when nothing else exists, so existence checks
/// (`is_some`/`is_none`) are unchanged.
fn find_file(dir: &std::path::Path, suffix: &str) -> Option<std::path::PathBuf> {
    let mut matches: Vec<std::path::PathBuf> = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(suffix))
            {
                matches.push(path);
            }
        }
    }
    if matches.is_empty() {
        return None;
    }
    matches.sort();
    let stamp = std::ffi::OsStr::new("1970.01.01");
    let non_stamp: Vec<std::path::PathBuf> = matches
        .iter()
        .filter(|p| !p.components().any(|c| c.as_os_str() == stamp))
        .cloned()
        .collect();
    let mut pool = if non_stamp.is_empty() {
        matches
    } else {
        non_stamp
    };
    let non_empty: Vec<std::path::PathBuf> = pool
        .iter()
        .filter(|p| std::fs::metadata(p).is_ok_and(|m| m.len() > 0))
        .cloned()
        .collect();
    if !non_empty.is_empty() {
        pool = non_empty;
    }
    pool.into_iter().last()
}

// ---------------------------------------------------------------------------
// Differential model: indexed queries must equal brute-force scans.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct MRow {
    sym: String,
    acct: Option<i64>,
    px: f64,
    qty: i64,
}

impl MRow {
    fn values(&self) -> Vec<Value> {
        vec![
            Value::Text(self.sym.clone()),
            self.acct.map_or(Value::Null, Value::Long),
            Value::Float(self.px),
            Value::Long(self.qty),
        ]
    }
}

/// Deterministic pseudo-random rows (LCG; no external crates).
fn gen_rows(n: usize) -> Vec<MRow> {
    let syms = ["S0", "S1", "S2", "S3", "S4", "S5"];
    let mut state: u64 = 0x243F_6A88_85A3_08D3;
    let mut next = move || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as u32
    };
    (0..n)
        .map(|_| {
            let r = next();
            let acct = if r % 11 == 0 {
                None // ~9% NULLs in the indexed column
            } else {
                Some((r % 30) as i64 - 10)
            };
            MRow {
                sym: syms[(r as usize / 30) % syms.len()].to_string(),
                acct,
                px: ((r / 7) % 160) as f64 * 0.25,
                qty: (r % 100) as i64,
            }
        })
        .collect()
}

fn sort_key(row: &[Value]) -> (String, i64, u64, i64) {
    let sym = match &row[0] {
        Value::Text(s) => s.clone(),
        other => panic!("sym not Text: {other:?}"),
    };
    let acct = match &row[1] {
        Value::Long(n) => *n,
        Value::Null => i64::MIN,
        other => panic!("acct not Long/Null: {other:?}"),
    };
    let px = match &row[2] {
        Value::Float(x) => x.to_bits(),
        other => panic!("px not Float: {other:?}"),
    };
    let qty = match &row[3] {
        Value::Long(n) => *n,
        other => panic!("qty not Long: {other:?}"),
    };
    (sym, acct, px, qty)
}

fn sorted(mut rows: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    rows.sort_by_key(|r| sort_key(r));
    rows
}

fn seed_table(engine: &Engine, rows: &[MRow]) {
    ok(
        engine,
        "CREATE TABLE t (sym SYMBOL, acct LONG, px DOUBLE, qty LONG)",
    );
    for chunk in rows.chunks(40) {
        let tuples: Vec<String> = chunk
            .iter()
            .map(|r| {
                let acct = r.acct.map_or("NULL".into(), |a| a.to_string());
                format!("('{}', {}, {:?}, {})", r.sym, acct, r.px, r.qty)
            })
            .collect();
        ok(
            engine,
            &format!("INSERT INTO t VALUES {}", tuples.join(", ")),
        );
    }
}

fn probe(
    engine: &Engine,
    rows: &[MRow],
    where_sql: &str,
    keep: impl Fn(&MRow) -> bool,
    label: &str,
) {
    let got = sorted(value_rows(
        engine,
        &format!("SELECT sym, acct, px, qty FROM t WHERE {where_sql}"),
    ));
    let want = sorted(rows.iter().filter(|r| keep(r)).map(MRow::values).collect());
    assert_eq!(got, want, "probe {label} diverged from brute-force model");
}

fn run_probes(engine: &Engine, rows: &[MRow]) {
    probe(engine, rows, "sym = 'S2'", |r| r.sym == "S2", "sym eq");
    probe(
        engine,
        rows,
        "sym IN ('S1', 'S4')",
        |r| matches!(r.sym.as_str(), "S1" | "S4"),
        "sym in",
    );
    probe(engine, rows, "acct = 7", |r| r.acct == Some(7), "acct eq");
    probe(
        engine,
        rows,
        "acct IN (3, 9, 3)",
        |r| matches!(r.acct, Some(3) | Some(9)),
        "acct in dup",
    );
    probe(
        engine,
        rows,
        "acct = -4",
        |r| r.acct == Some(-4),
        "acct eq negative",
    );
    probe(
        engine,
        rows,
        "acct >= 5 AND acct < 12",
        |r| r.acct.is_some_and(|a| (5..12).contains(&a)),
        "acct range",
    );
    probe(
        engine,
        rows,
        "acct < 0",
        |r| r.acct.is_some_and(|a| a < 0),
        "acct lt zero",
    );
    probe(
        engine,
        rows,
        "acct > 1000",
        |r| r.acct.is_some_and(|a| a > 1000),
        "acct empty range",
    );
    probe(
        engine,
        rows,
        "sym = 'S2' AND acct >= 3 AND acct < 9",
        |r| r.sym == "S2" && r.acct.is_some_and(|a| (3..9).contains(&a)),
        "sym+range",
    );
    probe(
        engine,
        rows,
        "acct IS NULL",
        |r| r.acct.is_none(),
        "acct is null",
    );
    probe(
        engine,
        rows,
        "px >= 10.5 AND px < 11.5",
        |r| (10.5..11.5).contains(&r.px),
        "px range",
    );
    probe(engine, rows, "px = 7.25", |r| r.px == 7.25, "px eq");
    // Type-coercion probes: an integer literal against the DOUBLE
    // column and a float literal against the LONG column must find
    // the same rows as the scan (planner does not fully normalize
    // these; the index layer must).
    probe(engine, rows, "px = 7", |r| r.px == 7.0, "px eq int literal");
    probe(
        engine,
        rows,
        "acct = 7.0",
        |r| r.acct == Some(7),
        "acct eq float literal",
    );
    probe(
        engine,
        rows,
        "px > 39",
        |r| r.px > 39.0,
        "px gt int literal",
    );
    probe(
        engine,
        rows,
        "sym = 'ZZZ'",
        |r| r.sym == "ZZZ",
        "sym no match",
    );
    probe(
        engine,
        rows,
        "acct >= 0 AND acct <= 4 AND sym IN ('S0', 'S5')",
        |r| r.acct.is_some_and(|a| (0..=4).contains(&a)) && matches!(r.sym.as_str(), "S0" | "S5"),
        "range+in",
    );
    // Non-leading column of the composite index alone: must stay exact.
    probe(
        engine,
        rows,
        "acct = 10 AND qty > 50",
        |r| r.acct == Some(10) && r.qty > 50,
        "non-leading",
    );
}

#[test]
fn indexed_queries_match_brute_force_both_backends() {
    both_backends(|engine| {
        let mut rows = gen_rows(240);
        seed_table(engine, &rows);
        // Scan path first (no indexes yet)...
        run_probes(engine, &rows);
        // ...then the indexed paths must agree exactly.
        ok(engine, "CREATE INDEX idx_t_sym ON t (sym)");
        ok(engine, "CREATE INDEX idx_t_acct ON t (acct)");
        ok(engine, "CREATE INDEX idx_t_sym_acct ON t (sym, acct)");
        ok(engine, "CREATE INDEX idx_t_px ON t (px)");
        run_probes(engine, &rows);

        // Maintenance: appends, UPDATE and DELETE after indexing.
        let extra = vec![
            MRow {
                sym: "S2".into(),
                acct: Some(7),
                px: 1.5,
                qty: 42,
            },
            MRow {
                sym: "S9".into(),
                acct: None,
                px: 10.75,
                qty: 7,
            },
            MRow {
                sym: "S1".into(),
                acct: Some(-4),
                px: 0.0,
                qty: 99,
            },
        ];
        seed_extra(engine, &extra);
        rows.extend(extra);
        run_probes(engine, &rows);

        assert_eq!(
            affected(engine, "UPDATE t SET qty = qty + 1 WHERE acct = 7"),
            rows.iter().filter(|r| r.acct == Some(7)).count() as u64
        );
        for r in rows.iter_mut() {
            if r.acct == Some(7) {
                r.qty += 1;
            }
        }
        let n = affected(engine, "DELETE FROM t WHERE sym = 'S0' AND acct = 3");
        let before = rows.len() as u64;
        rows.retain(|r| !(r.sym == "S0" && r.acct == Some(3)));
        assert_eq!(n, before - rows.len() as u64);
        run_probes(engine, &rows);
    });
}

fn seed_extra(engine: &Engine, rows: &[MRow]) {
    let tuples: Vec<String> = rows
        .iter()
        .map(|r| {
            let acct = r.acct.map_or("NULL".into(), |a| a.to_string());
            format!("('{}', {}, {:?}, {})", r.sym, acct, r.px, r.qty)
        })
        .collect();
    ok(
        engine,
        &format!("INSERT INTO t VALUES {}", tuples.join(", ")),
    );
}

#[test]
fn clustered_table_indexes_and_latest_on_stay_correct() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, acct LONG, px DOUBLE) CLUSTER BY (sym)",
        );
        ok(
            engine,
            "INSERT INTO c VALUES \
             ('2026-01-01 00:00:03', 'BBB', 30, 300.0), \
             ('2026-01-01 00:00:01', 'AAA', 10, 100.0), \
             ('2026-01-02 00:00:02', 'AAA', 20, 200.0), \
             ('2026-01-01 00:00:04', 'BBB', 40, 400.0), \
             ('2026-01-02 00:00:05', 'AAA', 10, 150.0)",
        );
        // Seal day 1 (per-symbol slices on disk), day 2 stays a tail.
        let _ = engine.execute("SEAL TABLE c FOR DATE '2026-01-01'");
        let latest_sql = "SELECT sym, px FROM c LATEST ON ts PARTITION BY sym ORDER BY sym";
        let before = value_rows(engine, latest_sql);
        ok(engine, "CREATE INDEX idx_c_sym ON c (sym)");
        ok(engine, "CREATE INDEX idx_c_acct ON c (acct)");
        assert_eq!(
            value_rows(engine, latest_sql),
            before,
            "LATEST ON changed after CREATE INDEX"
        );
        assert_eq!(
            before,
            vec![
                vec![t("AAA"), Value::Float(150.0)],
                vec![t("BBB"), Value::Float(400.0)]
            ]
        );
        // Equality on the int column across sealed + tail rows.
        assert_eq!(
            value_rows(engine, "SELECT sym, px FROM c WHERE acct = 10 ORDER BY px"),
            vec![
                vec![t("AAA"), Value::Float(100.0)],
                vec![t("AAA"), Value::Float(150.0)],
            ]
        );
        assert_eq!(count(engine, "c"), 5);
        // Text-literal timestamp range (normalization path).
        assert_eq!(
            value_rows(
                engine,
                "SELECT count(*) FROM c WHERE ts >= '2026-01-01 00:00:02'"
            ),
            vec![vec![l(4)]]
        );
        assert_eq!(
            value_rows(
                engine,
                "SELECT count(*) FROM c WHERE ts = '2026-01-01 00:00:03'"
            ),
            vec![vec![l(1)]]
        );
        // ts range + indexed equality on the clustered (parted)
        // table: the secondary index bounds candidates and the ts
        // window intersects them.
        wait_index_ready(engine, "SELECT sym FROM c WHERE acct = 10", "idx_c_acct");
        assert_eq!(
            value_rows(
                engine,
                "SELECT sym, px FROM c WHERE ts >= '2026-01-01 00:00:02' AND acct = 10 ORDER BY px"
            ),
            vec![vec![t("AAA"), Value::Float(150.0)]]
        );
        assert_eq!(
            value_rows(
                engine,
                "SELECT sym, px FROM c WHERE ts < '2026-01-02 00:00:00' AND acct = 10 ORDER BY px"
            ),
            vec![vec![t("AAA"), Value::Float(100.0)]]
        );
    });
}

// ---------------------------------------------------------------------------
// UNIQUE enforcement.
// ---------------------------------------------------------------------------

#[test]
fn unique_single_column_insert_batch_atomic() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (1, 10), (2, 20)");
        let msg = unique_err(engine, "INSERT INTO t VALUES (1, 99)");
        assert!(msg.contains("uq_t_a"), "violation names the index: {msg}");
        assert_eq!(count(engine, "t"), 2, "failed insert changed data");
        // Within-batch duplicate: whole statement rejected.
        let _ = unique_err(engine, "INSERT INTO t VALUES (3, 30), (3, 31)");
        assert_eq!(count(engine, "t"), 2, "batch partially landed");
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM t WHERE a = 3"),
            vec![vec![l(0)]]
        );
    });
}

#[test]
fn unique_composite_null_components_exempt() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, b LONG, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_ab ON t (a, b)");
        // PostgreSQL NULLS DISTINCT: any NULL component exempts the row.
        ok(engine, "INSERT INTO t VALUES (1, NULL, 1), (1, NULL, 2), (NULL, 2, 3), (NULL, 2, 4), (NULL, NULL, 5), (NULL, NULL, 6)");
        ok(engine, "INSERT INTO t VALUES (1, 2, 7)");
        let _ = unique_err(engine, "INSERT INTO t VALUES (1, 2, 8)");
        ok(engine, "INSERT INTO t VALUES (2, 1, 9)");
        assert_eq!(count(engine, "t"), 8);
    });
}

#[test]
fn unique_on_symbol_column() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (sym SYMBOL, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_sym ON t (sym)");
        ok(engine, "INSERT INTO t VALUES ('AAA', 1)");
        let _ = unique_err(engine, "INSERT INTO t VALUES ('AAA', 2)");
        ok(engine, "INSERT INTO t VALUES ('BBB', 3)");
        assert_eq!(count(engine, "t"), 2);
    });
}

#[test]
fn create_unique_over_duplicates_fails_and_registers_nothing() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(engine, "INSERT INTO t VALUES (5, 1), (5, 2), (6, 3)");
        let _ = unique_err(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        // Not registered: duplicates still insert, and a non-unique
        // index may take the same name.
        ok(engine, "INSERT INTO t VALUES (5, 4)");
        ok(engine, "CREATE INDEX uq_t_a ON t (a)");
        assert_eq!(count(engine, "t"), 4);
    });
}

#[test]
fn unique_update_conflict_swap_and_noop() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (1, 10), (2, 20)");
        let _ = unique_err(engine, "UPDATE t SET a = 2 WHERE a = 1");
        assert_eq!(
            value_rows(engine, "SELECT a, v FROM t ORDER BY a"),
            vec![vec![l(1), l(10)], vec![l(2), l(20)]],
            "failed UPDATE mutated rows"
        );
        // No-op assignment is legal.
        ok(engine, "UPDATE t SET a = a WHERE a = 1");
        // Key swap inside one statement is legal (1<->2 via 3-a).
        ok(engine, "UPDATE t SET a = 3 - a WHERE a IN (1, 2)");
        assert_eq!(
            value_rows(engine, "SELECT a, v FROM t ORDER BY a"),
            vec![vec![l(1), l(20)], vec![l(2), l(10)]]
        );
        // Updating a non-indexed column then colliding via a later
        // statement still fails.
        ok(engine, "UPDATE t SET v = 99 WHERE a = 1");
        let _ = unique_err(engine, "UPDATE t SET a = 1 WHERE a = 2");
    });
}

#[test]
fn unique_delete_then_reinsert_allowed() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (7, 70)");
        ok(engine, "DELETE FROM t WHERE a = 7");
        ok(engine, "INSERT INTO t VALUES (7, 71)");
        assert_eq!(
            value_rows(engine, "SELECT v FROM t WHERE a = 7"),
            vec![vec![l(71)]]
        );
    });
}

/// HIGH-2 regression: a deleted row must not remain in the built
/// index entry cache (neither the sorted main run nor the append
/// tail). Insert a key, let the index build, delete the row(s),
/// delete everything, reseed, then re-insert the old key: this used
/// to fail with a false 23505 until the stale cache was invalidated.
#[test]
fn deleted_keys_do_not_survive_unique_index_rebuild() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (id LONG PRIMARY KEY, a LONG, v LONG)",
        );
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        let seed = "INSERT INTO t VALUES (1,10,100),(2,20,200),(3,30,300)";
        for cycle in 0..10 {
            ok(engine, "DELETE FROM t");
            wait_index_ready(engine, "SELECT v FROM t WHERE a = 10", "uq_t_a");
            ok(engine, seed);
            // Build over the reseeded rows, then add a tail key.
            wait_index_ready(engine, "SELECT v FROM t WHERE a = 10", "uq_t_a");
            ok(engine, "INSERT INTO t VALUES (7, 80, 999)");
            wait_index_ready(engine, "SELECT v FROM t WHERE a = 80", "uq_t_a");
            // Delete the tail key and everything else, then rebuild.
            ok(engine, "DELETE FROM t WHERE id = 7");
            ok(engine, "DELETE FROM t");
            wait_index_ready(engine, "SELECT v FROM t WHERE a = 10", "uq_t_a");
            ok(engine, seed);
            wait_index_ready(engine, "SELECT v FROM t WHERE a = 10", "uq_t_a");
            // The previously deleted key is free again; live keys
            // are still enforced.
            ok(engine, "INSERT INTO t VALUES (7, 80, 999)");
            let _ = unique_err(engine, "INSERT INTO t VALUES (8, 80, 1000)");
            let _ = unique_err(engine, "INSERT INTO t VALUES (8, 10, 1000)");
            assert_eq!(
                scalar_count(engine, "t"),
                4,
                "cycle {cycle}: unexpected row count"
            );
        }
    });
}

fn scalar_count(engine: &Engine, table: &str) -> i64 {
    match &value_rows(engine, &format!("SELECT COUNT(*) FROM {table}"))[0][0] {
        Value::Long(n) => *n,
        other => panic!("count not Long: {other:?}"),
    }
}

/// Batch UNIQUE check across types and key orderings: keys are
/// encoded once, sorted, and merge-checked — every type's ordered
/// encoding must agree with the values the scan fallback and the
/// built index runs produce (differential vs a hand-written model).
#[test]
fn unique_batch_across_types_and_orderings() {
    both_backends(|engine| {
        // LONG: shuffled batch, then probes at head/middle/tail of
        // the sorted order, plus an intra-batch duplicate.
        ok(engine, "CREATE TABLE tl (a LONG, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_tl ON tl (a)");
        ok(
            engine,
            "INSERT INTO tl VALUES (5,0),(1,0),(9,0),(-3,0),(7,0),(3,0)",
        );
        for dup in [5, 1, 9, -3, 7, 3] {
            let _ = unique_err(engine, &format!("INSERT INTO tl VALUES ({dup}, 1)"));
        }
        ok(engine, "INSERT INTO tl VALUES (4, 0), (6, 0)");
        let _ = unique_err(engine, "INSERT INTO tl VALUES (8, 0), (2, 0), (8, 1)");
        assert_eq!(count(engine, "tl"), 8, "dup batch partially landed");
        ok(engine, "INSERT INTO tl VALUES (8, 0), (2, 0)");
        assert_eq!(count(engine, "tl"), 10);

        // DOUBLE: -0.0 and 0.0 are the same key; NULLs exempt.
        ok(engine, "CREATE TABLE td (a DOUBLE, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_td ON td (a)");
        ok(
            engine,
            "INSERT INTO td VALUES (0.0, 1), (1.5, 2), (-2.5, 3)",
        );
        let _ = unique_err(engine, "INSERT INTO td VALUES (-0.0, 4)");
        let _ = unique_err(engine, "INSERT INTO td VALUES (1.5, 4)");
        ok(
            engine,
            "INSERT INTO td VALUES (NULL, 5), (NULL, 6), (2.5, 7)",
        );
        assert_eq!(count(engine, "td"), 6);

        // TIMESTAMP + SYMBOL composite.
        ok(engine, "CREATE TABLE tt (ts TIMESTAMP, sym SYMBOL, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_tt ON tt (ts, sym)");
        ok(
            engine,
            "INSERT INTO tt VALUES ('2026-01-05 10:00:00', 'AAA', 1), ('2026-01-05 11:00:00', 'AAA', 2), ('2026-01-05 10:00:00', 'BBB', 3)",
        );
        let _ = unique_err(
            engine,
            "INSERT INTO tt VALUES ('2026-01-05 10:00:00', 'AAA', 4)",
        );
        ok(
            engine,
            "INSERT INTO tt VALUES ('2026-01-05 11:00:00', 'BBB', 5)",
        );
        assert_eq!(count(engine, "tt"), 4);

        // SYMBOL single-column (grouped path) via the same seam.
        ok(engine, "CREATE TABLE tss (sym SYMBOL, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_tss ON tss (sym)");
        ok(
            engine,
            "INSERT INTO tss VALUES ('CCC', 1), ('AAA', 2), ('BBB', 3)",
        );
        let _ = unique_err(engine, "INSERT INTO tss VALUES ('BBB', 4), ('DDD', 5)");
        assert_eq!(count(engine, "tss"), 3);
        ok(engine, "INSERT INTO tss VALUES ('DDD', 5)");
        assert_eq!(count(engine, "tss"), 4);
    });
}

/// Sustained appends past the tail-consolidation threshold: the
/// sorted-prefix + unsorted-suffix tail must keep answering
/// membership probes exactly (no stale merge, no missed dup).
#[test]
fn unique_tail_consolidation_keeps_probes_exact() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        // 40 batches x 250 rows = 10_000 appends, keys in reverse
        // order per batch (worst case for the unsorted suffix).
        for batch in 0..40 {
            let lo = batch * 250;
            let vals: Vec<String> = (0..250).map(|k| format!("({}, 0)", lo + 249 - k)).collect();
            ok(engine, &format!("INSERT INTO t VALUES {}", vals.join(", ")));
            // Probes against the first key ever landed, the latest
            // batch's head, and a not-yet-landed key.
            let _ = unique_err(engine, "INSERT INTO t VALUES (0, 1)");
            let _ = unique_err(engine, &format!("INSERT INTO t VALUES ({lo}, 1)"));
            let _ = unique_err(engine, &format!("INSERT INTO t VALUES ({}, 1)", lo + 249));
        }
        assert_eq!(count(engine, "t"), 10_000);
        ok(engine, "INSERT INTO t VALUES (10_000, 1)");
        assert_eq!(count(engine, "t"), 10_001);
    });
}

// ---------------------------------------------------------------------------
// DDL surface: names, IF [NOT] EXISTS, DROP TABLE / RENAME / DROP COLUMN.
// ---------------------------------------------------------------------------

#[test]
fn default_name_if_exists_and_drop_semantics() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, b LONG)");
        ok(engine, "CREATE INDEX ON t (a, b)");
        let names: Vec<String> = text_rows(
            engine,
            "SELECT indexname FROM pg_indexes WHERE tablename = 't'",
        )
        .iter()
        .filter_map(|r| r.first().cloned().flatten())
        .collect();
        assert!(
            names.iter().any(|n| n == "t_a_b_idx"),
            "default name missing: {names:?}"
        );
        // Duplicate name is an error; IF NOT EXISTS is a no-op.
        assert!(engine.execute("CREATE INDEX t_a_b_idx ON t (a)").is_err());
        ok(engine, "CREATE INDEX IF NOT EXISTS t_a_b_idx ON t (a)");
        ok(engine, "DROP INDEX t_a_b_idx");
        assert!(engine.execute("DROP INDEX t_a_b_idx").is_err());
        ok(engine, "DROP INDEX IF EXISTS t_a_b_idx");
        ok(engine, "DROP INDEX IF EXISTS never_existed_idx");
        assert!(engine.execute("DROP INDEX never_existed_idx").is_err());
    });
}

#[test]
fn create_index_validation_errors() {
    both_backends(|engine| {
        assert!(
            engine.execute("CREATE INDEX i1 ON missing (a)").is_err(),
            "missing table"
        );
        ok(engine, "CREATE TABLE t (a LONG)");
        assert!(
            engine.execute("CREATE INDEX i1 ON t (nope)").is_err(),
            "missing column"
        );
        ok(engine, "CREATE VIEW v AS SELECT a FROM t");
        assert!(
            engine.execute("CREATE INDEX i1 ON v (a)").is_err(),
            "index on view"
        );
        // Name colliding with a table is refused.
        assert!(
            engine.execute("CREATE INDEX t ON t (a)").is_err(),
            "name collides with table"
        );
    });
}

#[test]
fn empty_table_index_lifecycle() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG)");
        ok(engine, "CREATE INDEX idx_t_a ON t (a)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (1), (2)");
        let _ = unique_err(engine, "INSERT INTO t VALUES (1)");
        assert_eq!(
            value_rows(engine, "SELECT a FROM t WHERE a = 2"),
            vec![vec![l(2)]]
        );
        ok(engine, "DROP INDEX idx_t_a");
        ok(engine, "DROP INDEX uq_t_a");
    });
}

#[test]
fn drop_table_removes_its_indexes() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (1)");
        ok(engine, "DROP TABLE t");
        ok(engine, "CREATE TABLE t (a LONG)");
        // No stale enforcement, and the name is reusable.
        ok(engine, "INSERT INTO t VALUES (1), (1)");
        assert_eq!(count(engine, "t"), 2);
        // The name is free to take again: a fresh CREATE UNIQUE INDEX
        // attempt fails only because the new rows duplicate (23505),
        // not because a stale definition exists.
        assert!(matches!(
            engine.execute("CREATE UNIQUE INDEX uq_t_a ON t (a)"),
            Err(Error::UniqueViolation(_))
        ));
        let names: Vec<String> = text_rows(
            engine,
            "SELECT indexname FROM pg_indexes WHERE tablename = 't'",
        )
        .iter()
        .filter_map(|r| r.first().cloned().flatten())
        .collect();
        assert!(
            !names.iter().any(|n| n == "uq_t_a"),
            "stale index row after DROP TABLE: {names:?}"
        );
    });
}

#[test]
fn rename_table_keeps_indexes_working() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (1, 10)");
        ok(engine, "ALTER TABLE t RENAME TO t2");
        let _ = unique_err(engine, "INSERT INTO t2 VALUES (1, 99)");
        assert_eq!(
            value_rows(engine, "SELECT v FROM t2 WHERE a = 1"),
            vec![vec![l(10)]]
        );
        let rows = text_rows(
            engine,
            "SELECT tablename FROM pg_indexes WHERE indexname = 'uq_t_a'",
        );
        assert_eq!(rows, vec![vec![Some("t2".into())]]);
    });
}

#[test]
fn drop_column_drops_dependent_index() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, b LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (1, 10)");
        ok(engine, "ALTER TABLE t DROP COLUMN a");
        // The dependent index definition is dropped with the column
        // (catalog + registry + persisted file agree), so the name
        // is free again and enforcement on `a` stops.
        let names = text_rows(
            engine,
            "SELECT indexname FROM pg_indexes WHERE tablename = 't'",
        );
        assert!(names.is_empty(), "index survived DROP COLUMN: {names:?}");
        ok(engine, "INSERT INTO t VALUES (20)");
        assert_eq!(
            value_rows(engine, "SELECT b FROM t WHERE b = 10"),
            vec![vec![l(10)]]
        );
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (b)");
        let _ = unique_err(engine, "INSERT INTO t VALUES (10)");
    });
}

#[test]
fn alter_rename_and_retype_column_indexes() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (1, 10), (2, 20)");
        // RENAME COLUMN rewrites the definition in place.
        ok(engine, "ALTER TABLE t RENAME COLUMN a TO x");
        let defs = text_rows(
            engine,
            "SELECT indexdef FROM pg_indexes WHERE indexname = 'uq_t_a'",
        );
        assert_eq!(defs.len(), 1, "renamed index missing: {defs:?}");
        assert!(
            defs[0][0].as_deref().unwrap_or("").contains("\"x\""),
            "indexdef after rename: {defs:?}"
        );
        let _ = unique_err(engine, "INSERT INTO t VALUES (1, 99)");
        wait_index_ready(engine, "SELECT v FROM t WHERE x = 2", "uq_t_a");
        assert_eq!(
            value_rows(engine, "SELECT v FROM t WHERE x = 2"),
            vec![vec![l(20)]]
        );
        // ALTER TYPE (retype) drops the dependent index.
        ok(engine, "ALTER TABLE t ALTER COLUMN x TYPE DOUBLE");
        let names = text_rows(
            engine,
            "SELECT indexname FROM pg_indexes WHERE tablename = 't'",
        );
        assert!(names.is_empty(), "retyped index survived: {names:?}");
        ok(engine, "INSERT INTO t VALUES (1.0, 99)");
        assert_eq!(count(engine, "t"), 3);
    });
}

#[test]
fn truncate_keeps_indexes_consistent() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(engine, "INSERT INTO t VALUES (1, 10), (2, 20)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        wait_index_ready(engine, "SELECT v FROM t WHERE a = 1", "uq_t_a");
        ok(engine, "TRUNCATE TABLE t");
        assert_eq!(count(engine, "t"), 0);
        // Pre-truncate keys are free again; new keys still enforce.
        ok(engine, "INSERT INTO t VALUES (1, 11)");
        let _ = unique_err(engine, "INSERT INTO t VALUES (1, 12)");
        wait_index_ready(engine, "SELECT v FROM t WHERE a = 1", "uq_t_a");
        assert_eq!(
            value_rows(engine, "SELECT v FROM t WHERE a = 1"),
            vec![vec![l(11)]]
        );
    });
}

// ---------------------------------------------------------------------------
// Catalogs + EXPLAIN.
// ---------------------------------------------------------------------------

#[test]
fn catalog_rows_for_secondary_indexes() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, b LONG)");
        ok(engine, "CREATE INDEX idx_t_a ON t (a)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_b ON t (b)");
        let defs = text_rows(
            engine,
            "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 't' ORDER BY indexname",
        );
        assert_eq!(defs.len(), 2, "pg_indexes rows: {defs:?}");
        assert!(
            defs[0][1].as_deref().unwrap_or("").contains("idx_t_a"),
            "indexdef: {defs:?}"
        );
        assert!(
            defs[1][1].as_deref().unwrap_or("").contains("UNIQUE"),
            "indexdef: {defs:?}"
        );
        // pg_index joined through pg_class relkind 'i'.
        let flags = text_rows(
            engine,
            "SELECT c.relname, i.indisunique FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid \
             WHERE c.relname IN ('idx_t_a', 'uq_t_b') ORDER BY c.relname",
        );
        assert_eq!(
            flags,
            vec![
                vec![Some("idx_t_a".into()), Some("f".into())],
                vec![Some("uq_t_b".into()), Some("t".into())],
            ],
            "pg_class/pg_index rows: {flags:?}"
        );
        let kinds = text_rows(
            engine,
            "SELECT relname, relkind FROM pg_class WHERE relname = 'idx_t_a'",
        );
        assert_eq!(kinds, vec![vec![Some("idx_t_a".into()), Some("i".into())]]);
        // pg_stat_user_indexes + size functions once the index has
        // served seeks. 100 rows so a point seek passes the ≤10%
        // selectivity gate that guards real seeks.
        let mut bulk = String::from("INSERT INTO t VALUES ");
        for i in 1..=100i64 {
            if i > 1 {
                bulk.push_str(", ");
            }
            bulk.push_str(&format!("({i}, {})", i * 10));
        }
        ok(engine, &bulk);
        wait_index_ready(engine, "SELECT b FROM t WHERE a = 1", "idx_t_a");
        let _ = value_rows(engine, "SELECT b FROM t WHERE a = 1");
        let _ = value_rows(engine, "SELECT b FROM t WHERE a = 2");
        let scans = value_rows(
            engine,
            "SELECT idx_scan, idx_tup_read FROM pg_stat_user_indexes \
             WHERE indexrelname = 'idx_t_a'",
        );
        assert_eq!(scans.len(), 1, "pg_stat_user_indexes rows: {scans:?}");
        match (&scans[0][0], &scans[0][1]) {
            (Value::Long(s), Value::Long(r)) => {
                assert!(*s >= 1, "idx_scan should count seeks: {scans:?}");
                assert!(*r >= 1, "idx_tup_read should count candidates: {scans:?}");
            }
            other => panic!("unexpected stat row {other:?}"),
        }
        let rel_size = value_rows(engine, "SELECT pg_relation_size('idx_t_a')");
        match &rel_size[0][0] {
            Value::Long(n) => assert!(*n >= 0, "negative relation size"),
            other => panic!("pg_relation_size not Long: {other:?}"),
        }
        let idx_bytes = value_rows(engine, "SELECT pg_indexes_size('t')");
        match &idx_bytes[0][0] {
            Value::Long(n) => assert!(*n >= 0, "negative indexes size"),
            other => panic!("pg_indexes_size not Long: {other:?}"),
        }
    });
}

#[test]
fn explain_text_shows_index_scan() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        // 100 rows with unique `a` so the a = 1 point seek (1 row)
        // passes the executor's ≤10% selectivity gate.
        let mut bulk = String::from("INSERT INTO t VALUES ");
        for i in 1..=100i64 {
            if i > 1 {
                bulk.push_str(", ");
            }
            bulk.push_str(&format!("({i}, {})", i * 10));
        }
        ok(engine, &bulk);
        let plan = |sql: &str| explain_text(engine, sql);
        let before = plan("EXPLAIN SELECT v FROM t WHERE a = 1");
        assert!(!before.contains("Index Scan"), "no index yet:\n{before}");
        ok(engine, "CREATE INDEX idx_t_a ON t (a)");
        // Background build: immediately after CREATE the plan must
        // not claim a scan it cannot do yet — it says building
        // (or, if the tiny build already finished, ready).
        let during = plan("EXPLAIN SELECT v FROM t WHERE a = 1");
        assert!(
            during.contains("(ready)") || during.contains("building"),
            "plan must state readiness:\n{during}"
        );
        wait_index_ready(engine, "SELECT v FROM t WHERE a = 1", "idx_t_a");
        let after = plan("EXPLAIN SELECT v FROM t WHERE a = 1");
        assert!(after.contains("Index Scan using idx_t_a"), "plan:\n{after}");
        // JSON form carries the index node too.
        let json = plan("EXPLAIN (FORMAT JSON) SELECT v FROM t WHERE a = 1");
        assert!(json.contains("Index Scan"), "json plan node:\n{json}");
        assert!(json.contains("idx_t_a"), "json index name:\n{json}");
        let unfiltered = plan("EXPLAIN SELECT v FROM t");
        assert!(
            !unfiltered.contains("Index Scan"),
            "unfiltered plan:\n{unfiltered}"
        );
        ok(engine, "DROP INDEX idx_t_a");
        let dropped = plan("EXPLAIN SELECT v FROM t WHERE a = 1");
        assert!(!dropped.contains("Index Scan"), "after drop:\n{dropped}");
    });
}

// ---------------------------------------------------------------------------
// EXPLAIN vs executor: selectivity gate and index choice (review F1/F2).
// ---------------------------------------------------------------------------

/// Review F1: `a = 1` matches ~half the table so the executor declines
/// the seek and `idx_scan` must not move. EXPLAIN (text, JSON and
/// ANALYZE) must not claim `ix_a`; selective predicates must still
/// claim it and increment the counter.
#[test]
fn explain_matches_executor_selectivity_gate() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        seed_heavy_a(engine);
        ok(engine, "CREATE INDEX ix_a ON t (a)");
        wait_index_ready(engine, "SELECT v FROM t WHERE a = 2", "ix_a");

        let unselective = [
            "SELECT v FROM t WHERE a = 1",          // 49 / 100 rows
            "SELECT v FROM t WHERE a IN (1, 2, 3)", // 51 / 100 rows
            "SELECT v FROM t WHERE a >= 1",         // 100 / 100 rows
        ];
        for sql in unselective {
            let plan = explain_text(engine, &format!("EXPLAIN {sql}"));
            assert!(
                !plan.contains("Index Scan") && !plan.contains("ix_a"),
                "gate must decline the seek for {sql}:\n{plan}"
            );
            let json = explain_text(engine, &format!("EXPLAIN (FORMAT JSON) {sql}"));
            assert!(
                !json.contains("Index Scan") && !json.contains("ix_a"),
                "JSON gate must decline for {sql}:\n{json}"
            );
            let analyze = explain_text(engine, &format!("EXPLAIN ANALYZE {sql}"));
            assert!(
                !analyze.contains("Index Scan"),
                "ANALYZE must not claim a declined seek for {sql}:\n{analyze}"
            );
            let before = idx_scan(engine, "ix_a");
            let _ = value_rows(engine, sql);
            assert_eq!(
                idx_scan(engine, "ix_a"),
                before,
                "idx_scan moved for a declined seek: {sql}"
            );
        }

        for sql in [
            "SELECT v FROM t WHERE a = 2",
            "SELECT v FROM t WHERE a = 999",
        ] {
            let plan = explain_text(engine, &format!("EXPLAIN {sql}"));
            assert!(
                plan.contains("Index Scan using ix_a"),
                "selective plan for {sql}:\n{plan}"
            );
            let json = explain_text(engine, &format!("EXPLAIN (FORMAT JSON) {sql}"));
            assert!(
                json.contains("Index Scan") && json.contains("ix_a"),
                "selective JSON plan for {sql}:\n{json}"
            );
            let before = idx_scan(engine, "ix_a");
            let _ = value_rows(engine, sql);
            assert_eq!(
                idx_scan(engine, "ix_a"),
                before + 1,
                "selective seek must increment idx_scan: {sql}"
            );
        }
    });
}

/// Review F2 (and three indexes): with several indexes EXPLAIN must
/// name the one execution seeks through — the first whose gate passes,
/// not the first usable index in registration order.
#[test]
fn explain_names_the_index_executor_uses() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG, w LONG)");
        let mut bulk = String::from("INSERT INTO t VALUES ");
        for i in 1..=100i64 {
            if i > 1 {
                bulk.push_str(", ");
            }
            let a = if i <= 50 { 1 } else { i };
            let w = if i <= 90 { 9 } else { i };
            bulk.push_str(&format!("({a}, {i}, {w})"));
        }
        ok(engine, &bulk);
        ok(engine, "CREATE INDEX ix_a2 ON t (a)");
        ok(engine, "CREATE INDEX ix_v2 ON t (v)");
        ok(engine, "CREATE INDEX ix_w2 ON t (w)");
        wait_index_ready(engine, "SELECT v FROM t WHERE a = 51", "ix_a2");
        wait_index_ready(engine, "SELECT a FROM t WHERE v = 7", "ix_v2");
        wait_index_ready(engine, "SELECT a FROM t WHERE w = 91", "ix_w2");

        // a = 1 (50 rows) and w = 9 (90 rows) fail the gate; v = 7
        // (one row) passes, so execution uses ix_v2.
        let sql = "SELECT a FROM t WHERE a = 1 AND v = 7 AND w = 9";
        let plan = explain_text(engine, &format!("EXPLAIN {sql}"));
        assert!(plan.contains("Index Scan using ix_v2"), "plan:\n{plan}");
        assert!(
            !plan.contains("ix_a2") && !plan.contains("ix_w2"),
            "wrong index in plan:\n{plan}"
        );
        let json = explain_text(engine, &format!("EXPLAIN (FORMAT JSON) {sql}"));
        assert!(json.contains("ix_v2"), "json:\n{json}");
        assert!(
            !json.contains("ix_a2") && !json.contains("ix_w2"),
            "wrong json index:\n{json}"
        );

        let (a0, v0, w0) = (
            idx_scan(engine, "ix_a2"),
            idx_scan(engine, "ix_v2"),
            idx_scan(engine, "ix_w2"),
        );
        let _ = value_rows(engine, sql);
        assert_eq!(idx_scan(engine, "ix_v2"), v0 + 1, "ix_v2 should seek");
        assert_eq!(idx_scan(engine, "ix_a2"), a0, "ix_a2 must not seek");
        assert_eq!(idx_scan(engine, "ix_w2"), w0, "ix_w2 must not seek");
    });
}

/// A composite index obeys the same gate: both columns bound is
/// selective, leading column alone (50 rows) is not.
#[test]
fn explain_composite_index_gate() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, b LONG, v LONG)");
        let mut bulk = String::from("INSERT INTO t VALUES ");
        for i in 1..=100i64 {
            if i > 1 {
                bulk.push_str(", ");
            }
            let a = if i <= 50 { 1 } else { i };
            bulk.push_str(&format!("({a}, {i}, {i})"));
        }
        ok(engine, &bulk);
        ok(engine, "CREATE INDEX ix_ab ON t (a, b)");
        wait_index_ready(engine, "SELECT v FROM t WHERE a = 51 AND b = 51", "ix_ab");

        let selective = "SELECT v FROM t WHERE a = 1 AND b = 7";
        let plan = explain_text(engine, &format!("EXPLAIN {selective}"));
        assert!(
            plan.contains("Index Scan using ix_ab"),
            "selective composite plan:\n{plan}"
        );
        let before = idx_scan(engine, "ix_ab");
        let _ = value_rows(engine, selective);
        assert_eq!(idx_scan(engine, "ix_ab"), before + 1);

        let wide = "SELECT v FROM t WHERE a = 1";
        let plan = explain_text(engine, &format!("EXPLAIN {wide}"));
        assert!(
            !plan.contains("Index Scan"),
            "leading-column-only plan:\n{plan}"
        );
        let json = explain_text(engine, &format!("EXPLAIN (FORMAT JSON) {wide}"));
        assert!(
            !json.contains("Index Scan") && !json.contains("ix_ab"),
            "leading-column-only json:\n{json}"
        );
        let before = idx_scan(engine, "ix_ab");
        let _ = value_rows(engine, wide);
        assert_eq!(idx_scan(engine, "ix_ab"), before);
    });
}

/// A ts range plus an indexed equality still names and uses the index
/// when the indexed predicate is selective, and declines it when wide.
#[test]
fn explain_ts_range_with_index_gate() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, acct LONG) CLUSTER BY (sym)",
        );
        let mut bulk = String::from("INSERT INTO c VALUES ");
        for i in 1..=100i64 {
            if i > 1 {
                bulk.push_str(", ");
            }
            let day = if i <= 50 { 1 } else { 2 };
            let ts = format!("'2026-01-0{day} 00:00:{:02}'", i % 60);
            bulk.push_str(&format!("({ts}, 'S{}', {i})", i % 4));
        }
        ok(engine, &bulk);
        ok(engine, "CREATE INDEX ix_acct ON c (acct)");
        wait_index_ready(engine, "SELECT ts FROM c WHERE acct = 7", "ix_acct");

        let sql = "SELECT sym FROM c WHERE ts >= '2026-01-01 00:00:00' AND acct = 7";
        let plan = explain_text(engine, &format!("EXPLAIN {sql}"));
        assert!(plan.contains("Index Scan using ix_acct"), "plan:\n{plan}");
        let before = idx_scan(engine, "ix_acct");
        let _ = value_rows(engine, sql);
        // Two partitions (sealed day 1 + tail day 2) each seek once.
        assert!(
            idx_scan(engine, "ix_acct") > before,
            "indexed ts-range query must seek"
        );

        let wide = "SELECT sym FROM c WHERE ts >= '2026-01-01 00:00:00' AND acct <= 100";
        let plan = explain_text(engine, &format!("EXPLAIN {wide}"));
        assert!(!plan.contains("Index Scan"), "wide plan:\n{plan}");
    });
}

/// IN lists: a list covering half the table declines; a small list
/// passes, is named in JSON, and increments idx_scan.
#[test]
fn explain_in_list_gate() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        seed_heavy_a(engine);
        ok(engine, "CREATE INDEX ix_a ON t (a)");
        wait_index_ready(engine, "SELECT v FROM t WHERE a = 2", "ix_a");

        let wide = "SELECT v FROM t WHERE a IN (1, 2, 3)";
        let plan = explain_text(engine, &format!("EXPLAIN {wide}"));
        assert!(!plan.contains("Index Scan"), "wide IN plan:\n{plan}");
        let before = idx_scan(engine, "ix_a");
        let _ = value_rows(engine, wide);
        assert_eq!(idx_scan(engine, "ix_a"), before);

        let narrow = "SELECT v FROM t WHERE a IN (2, 51)";
        let plan = explain_text(engine, &format!("EXPLAIN {narrow}"));
        assert!(
            plan.contains("Index Scan using ix_a"),
            "narrow IN plan:\n{plan}"
        );
        let json = explain_text(engine, &format!("EXPLAIN (FORMAT JSON) {narrow}"));
        assert!(json.contains("ix_a"), "narrow IN json:\n{json}");
        let before = idx_scan(engine, "ix_a");
        let _ = value_rows(engine, narrow);
        assert_eq!(idx_scan(engine, "ix_a"), before + 1);
    });
}

/// The gate flips as data changes: a point seek is used while the
/// value is rare, and is declined (text, JSON and ANALYZE) once
/// enough rows carry it.
#[test]
fn explain_gate_flips_as_data_changes() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, v LONG)");
        let mut bulk = String::from("INSERT INTO t VALUES ");
        for i in 1..=100i64 {
            if i > 1 {
                bulk.push_str(", ");
            }
            let a = if i == 1 { 1 } else { i + 1 };
            bulk.push_str(&format!("({a}, {i})"));
        }
        ok(engine, &bulk);
        ok(engine, "CREATE INDEX ix_a ON t (a)");
        wait_index_ready(engine, "SELECT v FROM t WHERE a = 1", "ix_a");

        let sql = "SELECT v FROM t WHERE a = 1";
        let plan = explain_text(engine, &format!("EXPLAIN {sql}"));
        assert!(
            plan.contains("Index Scan using ix_a"),
            "before flip:\n{plan}"
        );
        let before = idx_scan(engine, "ix_a");
        let _ = value_rows(engine, sql);
        assert_eq!(idx_scan(engine, "ix_a"), before + 1);

        // 50 more a = 1 rows: 51 / 150 > 10%, so the gate flips.
        let mut bulk = String::from("INSERT INTO t VALUES ");
        for i in 1..=50i64 {
            if i > 1 {
                bulk.push_str(", ");
            }
            bulk.push_str(&format!("(1, {})", 1000 + i));
        }
        ok(engine, &bulk);
        let plan = explain_text(engine, &format!("EXPLAIN {sql}"));
        assert!(!plan.contains("Index Scan"), "after flip:\n{plan}");
        let json = explain_text(engine, &format!("EXPLAIN (FORMAT JSON) {sql}"));
        assert!(
            !json.contains("Index Scan") && !json.contains("ix_a"),
            "after flip json:\n{json}"
        );
        let analyze = explain_text(engine, &format!("EXPLAIN ANALYZE {sql}"));
        assert!(
            !analyze.contains("Index Scan"),
            "after flip analyze:\n{analyze}"
        );
        let before = idx_scan(engine, "ix_a");
        let _ = value_rows(engine, sql);
        assert_eq!(
            idx_scan(engine, "ix_a"),
            before,
            "idx_scan moved after the gate flipped"
        );
    });
}

// ---------------------------------------------------------------------------
// Persistence across restart (disk).
// ---------------------------------------------------------------------------

#[test]
fn indexes_and_unique_enforcement_survive_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open 1");
        ok(&engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(&engine, "INSERT INTO t VALUES (1, 10), (2, 20), (2, 21)");
        ok(&engine, "CREATE INDEX idx_t_a ON t (a)");
        // (2,20)/(2,21) share a=2: unique creation over dups must fail
        // even on a fresh engine, and the non-unique one persists.
        let _ = unique_err(&engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(&engine, "DELETE FROM t WHERE v = 21");
        ok(&engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
    }
    {
        let engine = Engine::open(dir.path()).expect("open 2");
        assert_eq!(count(&engine, "t"), 2);
        let _ = unique_err(&engine, "INSERT INTO t VALUES (1, 99)");
        let names: Vec<String> = text_rows(
            &engine,
            "SELECT indexname FROM pg_indexes WHERE tablename = 't'",
        )
        .iter()
        .filter_map(|r| r.first().cloned().flatten())
        .collect();
        assert!(names.iter().any(|n| n == "idx_t_a"), "persisted: {names:?}");
        assert!(names.iter().any(|n| n == "uq_t_a"), "persisted: {names:?}");
        ok(&engine, "DROP INDEX uq_t_a");
    }
    {
        let engine = Engine::open(dir.path()).expect("open 3");
        // Drop persisted: duplicates accepted again.
        ok(&engine, "INSERT INTO t VALUES (1, 100)");
        assert_eq!(count(&engine, "t"), 3);
    }
}

#[test]
fn sidecar_persists_and_corruption_rebuilds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut expected: Vec<Vec<Value>> = Vec::new();
    {
        let engine = Engine::open(dir.path()).expect("open 1");
        ok(&engine, "CREATE TABLE t (a LONG, v LONG)");
        let mut sql = String::from("INSERT INTO t VALUES ");
        for i in 0..2000i64 {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format!("({i}, {})", i * 10));
            expected.push(vec![l(i), l(i * 10)]);
        }
        ok(&engine, &sql);
        ok(&engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        wait_index_ready(&engine, "SELECT v FROM t WHERE a = 7", "uq_t_a");
        // The background build persisted a sidecar next to the data.
        let sidecar =
            find_file(dir.path(), "uq_t_a.sidx").expect("sidecar written by background build");
        assert!(
            std::fs::metadata(&sidecar).expect("sidecar meta").len() > 44,
            "sidecar too small: {sidecar:?}"
        );
    }
    {
        // Restart: ready again from the sidecar without a query
        // having to rebuild (correctness spot-checks included).
        let engine = Engine::open(dir.path()).expect("open 2");
        wait_index_ready(&engine, "SELECT v FROM t WHERE a = 7", "uq_t_a");
        assert_eq!(
            value_rows(
                &engine,
                "SELECT a, v FROM t WHERE a IN (7, 1999) ORDER BY a"
            ),
            vec![vec![l(7), l(70)], vec![l(1999), l(19990)]]
        );
        let size = value_rows(&engine, "SELECT pg_relation_size('uq_t_a')");
        match &size[0][0] {
            Value::Long(n) => assert!(*n > 44, "sidecar bytes reported: {n}"),
            other => panic!("pg_relation_size not Long: {other:?}"),
        }
    }
    // Corrupt every sidecar byte stream; a reopen must detect the
    // checksum mismatch and rebuild — never trust.
    let sidecar = find_file(dir.path(), "uq_t_a.sidx").expect("sidecar still there");
    std::fs::write(&sidecar, b"garbage-garbage").expect("corrupt sidecar");
    {
        let engine = Engine::open(dir.path()).expect("open 3");
        wait_index_ready(&engine, "SELECT v FROM t WHERE a = 7", "uq_t_a");
        assert_eq!(
            value_rows(&engine, "SELECT v FROM t WHERE a = 7"),
            vec![vec![l(70)]]
        );
        let _ = unique_err(&engine, "INSERT INTO t VALUES (7, 999)");
        assert_eq!(count(&engine, "t"), 2000);
    }
    assert_eq!(expected.len(), 2000);
}

/// Differential fuzz vs a reference set: random batches (sorted /
/// shuffled / with intra-batch and cross-batch duplicates) on a
/// LONG key, plus NULL-component rows which are exempt. Every
/// accepted/rejected statement and the final row set must match the
/// model exactly.
#[test]
fn unique_differential_random_batches_and_null_exempt() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (a LONG, b LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        let mut model: std::collections::BTreeSet<i64> = std::collections::BTreeSet::new();
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as i64
        };
        for op in 0..120i64 {
            let n = 1 + (next() % 11) as usize;
            let mut keys = Vec::with_capacity(n);
            let mut vals = Vec::with_capacity(n);
            for _ in 0..n {
                let k = if next() % 5 == 0 {
                    // bias toward an existing key
                    model
                        .iter()
                        .nth((next().unsigned_abs() as usize) % model.len().max(1))
                        .copied()
                        .unwrap_or(0)
                } else {
                    next() % 60
                };
                keys.push(k);
                vals.push(format!("({k}, {op})"));
            }
            let unique_in_batch =
                keys.iter().collect::<std::collections::HashSet<_>>().len() == keys.len();
            let fresh = keys.iter().all(|k| !model.contains(k));
            let sql = format!("INSERT INTO t VALUES {}", vals.join(", "));
            if unique_in_batch && fresh {
                ok(engine, &sql);
                for k in keys {
                    model.insert(k);
                }
            } else {
                let msg = unique_err(engine, &sql);
                assert!(msg.contains("uq_t_a"), "violation names index: {msg}");
            }
            if op % 17 == 0 {
                // NULL components are exempt, even repeatedly.
                ok(engine, "INSERT INTO t VALUES (NULL, 1), (NULL, 2)");
            }
        }
        let rows = value_rows(engine, "SELECT a FROM t WHERE a IS NOT NULL ORDER BY a");
        let expected: Vec<Vec<Value>> = model.iter().map(|k| vec![l(*k)]).collect();
        assert_eq!(rows, expected, "final unique keys diverge from model");
        // Index remains valid after the fuzz: every live key is still
        // rejected.
        for k in model {
            let _ = unique_err(engine, &format!("INSERT INTO t VALUES ({k}, -1)"));
        }
    });
}

/// Keys across types: TEXT, DOUBLE incl -0.0 and NaN-as-NULL,
/// NUMERIC fixed precision (1.5 == 1.50), TIMESTAMP + TEXT
/// composite, and multi-column NULL exemption.
#[test]
fn unique_differential_types_float_text_numeric_timestamp_composite() {
    both_backends(|engine| {
        // TEXT
        ok(engine, "CREATE TABLE tt (s TEXT, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_tt_s ON tt (s)");
        ok(engine, "INSERT INTO tt VALUES ('aa', 1), ('ab', 2)");
        let _ = unique_err(engine, "INSERT INTO tt VALUES ('aa', 3)");
        ok(
            engine,
            "INSERT INTO tt VALUES ('ac', 4), (NULL, 5), (NULL, 6)",
        );
        assert_eq!(count(engine, "tt"), 5);

        // DOUBLE: -0.0 == 0.0; 'NaN'::DOUBLE is the NULL sentinel and
        // therefore exempt from UNIQUE.
        ok(engine, "CREATE TABLE td (a DOUBLE, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_td_a ON td (a)");
        ok(
            engine,
            "INSERT INTO td VALUES (0.0, 1), (1.25, 2), ('NaN'::DOUBLE, 3), (-2.5, 4)",
        );
        let _ = unique_err(engine, "INSERT INTO td VALUES (-0.0, 5)");
        let _ = unique_err(engine, "INSERT INTO td VALUES (-2.5, 5)");
        ok(
            engine,
            "INSERT INTO td VALUES ('NaN'::DOUBLE, 6), ('NaN'::DOUBLE, 7), (2.5, 8)",
        );
        assert_eq!(count(engine, "td"), 7);

        // NUMERIC fixed precision: 1.5 and 1.50 are the same key.
        ok(engine, "CREATE TABLE tn (n NUMERIC(10,2), v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_tn_n ON tn (n)");
        ok(engine, "INSERT INTO tn VALUES (1.50, 1), (-3.25, 2)");
        let _ = unique_err(engine, "INSERT INTO tn VALUES (1.5, 3)");
        ok(
            engine,
            "INSERT INTO tn VALUES (NULL, 4), (NULL, 5), (2.00, 6)",
        );
        assert_eq!(count(engine, "tn"), 5);

        // TIMESTAMP + TEXT composite, NULL component exempt; both
        // column orders reject the same existing composite key.
        ok(engine, "CREATE TABLE tc (ts TIMESTAMP, s TEXT, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_tc ON tc (ts, s)");
        ok(
            engine,
            "INSERT INTO tc VALUES ('2026-01-05 10:00:00', 'a', 1), \
             ('2026-01-05 10:00:00', 'b', 2), \
             ('2026-01-05 10:00:00', NULL, 3), \
             ('2026-01-05 10:00:00', NULL, 4)",
        );
        let _ = unique_err(
            engine,
            "INSERT INTO tc VALUES ('2026-01-05 10:00:00', 'a', 5)",
        );
        // A batch whose second row collides must fail atomically.
        let _ = unique_err(
            engine,
            "INSERT INTO tc VALUES ('2026-01-05 11:00:00', 'a', 6), \
             ('2026-01-05 10:00:00', 'b', 7)",
        );
        ok(
            engine,
            "INSERT INTO tc VALUES ('2026-01-05 11:00:00', 'a', 6)",
        );
        assert_eq!(count(engine, "tc"), 5);
    });
}

/// Keyed table with a UNIQUE secondary index: ON CONFLICT DO NOTHING
/// and DO UPDATE must still respect the secondary UNIQUE key (both
/// accepted and rejected updates, atomically).
#[test]
fn unique_secondary_with_on_conflict_do_nothing_and_update() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (id LONG PRIMARY KEY, a LONG, v LONG)",
        );
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (1, 10, 1), (2, 20, 2)");

        // DO NOTHING on a PK conflict skips the row (no secondary
        // check needed); a fresh PK whose a collides must still fail.
        assert_eq!(
            affected(
                engine,
                "INSERT INTO t VALUES (1, 30, 3) ON CONFLICT (id) DO NOTHING"
            ),
            0
        );
        let msg = unique_err(
            engine,
            "INSERT INTO t VALUES (3, 10, 3) ON CONFLICT (id) DO NOTHING",
        );
        assert!(msg.contains("uq_t_a"), "{msg}");
        assert_eq!(count(engine, "t"), 2);

        // DO UPDATE changing a onto another row's key: rejected, no
        // partial mutation.
        let msg = unique_err(
            engine,
            "INSERT INTO t VALUES (1, 20, 9) ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a, v = EXCLUDED.v",
        );
        assert!(msg.contains("uq_t_a"), "{msg}");
        assert_eq!(
            value_rows(engine, "SELECT id, a, v FROM t ORDER BY id"),
            vec![vec![l(1), l(10), l(1)], vec![l(2), l(20), l(2)]]
        );

        // Legal DO UPDATE moves a off 10; a later insert can then use
        // 10 while 30 is now taken.
        assert_eq!(
            affected(
                engine,
                "INSERT INTO t VALUES (1, 30, 9) ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a, v = EXCLUDED.v"
            ),
            1
        );
        let _ = unique_err(engine, "INSERT INTO t VALUES (4, 30, 1)");
        ok(engine, "INSERT INTO t VALUES (4, 10, 1)");
        assert_eq!(count(engine, "t"), 3);
    });
}

/// MED-2: `ON CONFLICT DO NOTHING` without a target
/// must catch conflicts on ANY unique index (PostgreSQL semantics,
/// verified against PG 18.7), on keyed and unkeyed tables alike.
#[test]
fn on_conflict_no_target_do_nothing_catches_secondary_unique() {
    both_backends(|engine| {
        // Keyed table: secondary-only conflict is skipped.
        ok(
            engine,
            "CREATE TABLE t (id LONG PRIMARY KEY, a LONG, v LONG)",
        );
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (1, 10, 100), (2, 20, 200)");
        assert_eq!(
            affected(
                engine,
                "INSERT INTO t VALUES (3, 10, 300) ON CONFLICT DO NOTHING"
            ),
            0
        );
        assert_eq!(count(engine, "t"), 2);
        // Non-conflicting rows still insert; PK conflicts skip too.
        assert_eq!(
            affected(
                engine,
                "INSERT INTO t VALUES (3, 30, 300), (1, 40, 400), (4, 50, 500) \
                 ON CONFLICT DO NOTHING"
            ),
            2
        );
        assert_eq!(
            value_rows(engine, "SELECT id, a, v FROM t ORDER BY id"),
            vec![
                vec![l(1), l(10), l(100)],
                vec![l(2), l(20), l(200)],
                vec![l(3), l(30), l(300)],
                vec![l(4), l(50), l(500)],
            ]
        );

        // Unkeyed table with only a secondary UNIQUE index: the
        // same no-target semantics (previously a hard 23505).
        ok(engine, "CREATE TABLE u (a LONG, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_u_a ON u (a)");
        ok(engine, "INSERT INTO u VALUES (10, 100), (20, 200)");
        assert_eq!(
            affected(
                engine,
                "INSERT INTO u VALUES (10, 999) ON CONFLICT DO NOTHING"
            ),
            0
        );
        assert_eq!(
            affected(
                engine,
                "INSERT INTO u VALUES (30, 300), (20, 201) ON CONFLICT DO NOTHING"
            ),
            1
        );
        assert_eq!(count(engine, "u"), 3);
    });
}

/// MED-2: a secondary UNIQUE index as conflict arbiter
/// (`ON CONFLICT (a) ...`), including PG's arbiter precedence:
/// an arbiter hit decides the row without consulting other unique
/// indexes; other-index conflicts error only on the insert path
/// (all verified against PostgreSQL 18.7).
#[test]
fn on_conflict_secondary_unique_index_as_arbiter() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (id LONG PRIMARY KEY, a LONG, v LONG)",
        );
        ok(engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(engine, "INSERT INTO t VALUES (1, 10, 100), (2, 20, 200)");

        // Secondary arbiter DO UPDATE updates the row matched by
        // `a`; the proposed id is NOT inserted.
        assert_eq!(
            value_rows(
                engine,
                "INSERT INTO t VALUES (7, 10, 999) \
                 ON CONFLICT (a) DO UPDATE SET v = EXCLUDED.v RETURNING id, a, v"
            ),
            vec![vec![l(1), l(10), l(999)]]
        );
        assert_eq!(count(engine, "t"), 2);

        // Secondary arbiter DO NOTHING skips.
        assert_eq!(
            affected(
                engine,
                "INSERT INTO t VALUES (8, 10, 555) ON CONFLICT (a) DO NOTHING"
            ),
            0
        );

        // PG precedence: arbiter (a) matches row 1 while the
        // proposed PRIMARY KEY collides with row 2 — the arbiter
        // row is updated, no error.
        assert_eq!(
            value_rows(
                engine,
                "INSERT INTO t VALUES (2, 10, 111) \
                 ON CONFLICT (a) DO UPDATE SET v = EXCLUDED.v RETURNING id, a, v"
            ),
            vec![vec![l(1), l(10), l(111)]]
        );

        // PG precedence, DO NOTHING: PRIMARY KEY arbiter matches
        // row 1 while `a` collides with row 2 — silently skipped.
        assert_eq!(
            affected(
                engine,
                "INSERT INTO t VALUES (1, 20, 222) ON CONFLICT (id) DO NOTHING"
            ),
            0
        );

        // No arbiter hit, other-index conflict: hard 23505 naming
        // the violated index, statement atomic.
        let msg = unique_err(
            engine,
            "INSERT INTO t VALUES (2, 30, 300) \
             ON CONFLICT (a) DO UPDATE SET v = EXCLUDED.v",
        );
        assert!(msg.contains("_pkey"), "{msg}");
        assert_eq!(
            value_rows(engine, "SELECT id, a, v FROM t ORDER BY id"),
            vec![vec![l(1), l(10), l(111)], vec![l(2), l(20), l(200)]]
        );

        // A fresh arbiter key inserts normally through DO UPDATE.
        assert_eq!(
            affected(
                engine,
                "INSERT INTO t VALUES (8, 80, 800) \
                 ON CONFLICT (a) DO UPDATE SET v = EXCLUDED.v"
            ),
            1
        );

        // Unkeyed table: secondary arbiter DO UPDATE.
        ok(engine, "CREATE TABLE u (a LONG, v LONG)");
        ok(engine, "CREATE UNIQUE INDEX uq_u_a ON u (a)");
        ok(engine, "INSERT INTO u VALUES (10, 100)");
        assert_eq!(
            value_rows(
                engine,
                "INSERT INTO u VALUES (10, 999) \
                 ON CONFLICT (a) DO UPDATE SET v = EXCLUDED.v RETURNING a, v"
            ),
            vec![vec![l(10), l(999)]]
        );
        assert_eq!(count(engine, "u"), 1);
    });
}

// ---------------------------------------------------------------------------
// Server-feature tests: COPY, explicit transactions, manual replication,
// SIGKILL durability.
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
mod server_tests {
    use super::*;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
    use esuyo_tsdb::repl::net::{start_node, NodeConfig};
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{EngineOptions, ReplConfig, ReplState};

    fn pg_config(replication: Option<Arc<ReplState>>) -> PgConfig {
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".into(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 5,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication,
            copy_chunk_rows: 2,
            result_memory_limit_bytes: 0,
            ..Default::default()
        }
    }

    async fn connect(port: u16) -> tokio_postgres::Client {
        let (client, connection) = tokio_postgres::connect(
            &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
            tokio_postgres::NoTls,
        )
        .await
        .expect("connect");
        tokio::spawn(connection);
        client
    }

    fn db_code(err: &tokio_postgres::Error) -> Option<String> {
        err.as_db_error().map(|d| d.code().code().to_string())
    }

    async fn copy_in(
        client: &tokio_postgres::Client,
        sql: &str,
        data: &str,
    ) -> Result<u64, tokio_postgres::Error> {
        use futures::SinkExt;
        let sink = client.copy_in::<_, bytes::Bytes>(sql).await?;
        tokio::pin!(sink);
        sink.send(bytes::Bytes::copy_from_slice(data.as_bytes()))
            .await?;
        sink.finish().await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn copy_enforces_unique_index() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("open"));
        ok(&engine, "CREATE TABLE t (a LONG, b LONG)");
        ok(&engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(&engine, "INSERT INTO t VALUES (1, 10)");
        let server = pg_start(Arc::clone(&engine), pg_config(None))
            .await
            .expect("pg start");
        let port = server.local_addr().port();
        let client = connect(port).await;

        // Duplicate against committed data: 23505, nothing lands.
        let err = copy_in(&client, "COPY t FROM STDIN", "1\t99\n")
            .await
            .expect_err("copy dup");
        assert_eq!(
            db_code(&err).as_deref(),
            Some("23505"),
            "copy dup error: {err:?}"
        );
        assert_eq!(count(&engine, "t"), 1);

        // Duplicate within the payload: whole COPY rejected.
        let err = copy_in(&client, "COPY t FROM STDIN", "3\t1\n3\t2\n")
            .await
            .expect_err("copy batch dup");
        assert_eq!(
            db_code(&err).as_deref(),
            Some("23505"),
            "copy batch error: {err:?}"
        );
        assert_eq!(count(&engine, "t"), 1);

        // Clean payload (incl. a NULL component) lands.
        copy_in(&client, "COPY t FROM STDIN", "2\t20\n\\N\t30\n\\N\t31\n")
            .await
            .expect("copy ok");
        assert_eq!(count(&engine, "t"), 4);
        // NULL components copy freely even repeatedly.
        copy_in(&client, "COPY t FROM STDIN", "\\N\t32\n")
            .await
            .expect("copy null again");
        assert_eq!(count(&engine, "t"), 5);

        drop(client);
        server.shutdown().await;
    }

    /// Multi-chunk COPY (test server chunk = 2 rows): duplicates
    /// across chunk boundaries are caught by the sorted-accumulator
    /// merge at `land`; duplicates against committed data by the
    /// commit check. Either way the COPY lands zero rows.
    #[tokio::test(flavor = "multi_thread")]
    async fn copy_unique_across_chunks_atomic() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("open"));
        ok(&engine, "CREATE TABLE t (a LONG, b LONG)");
        ok(&engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(&engine, "INSERT INTO t VALUES (100, 1)");
        let server = pg_start(Arc::clone(&engine), pg_config(None))
            .await
            .expect("pg start");
        let port = server.local_addr().port();
        let client = connect(port).await;

        // Duplicate across chunks (rows 1 and 5, chunk size 2): fail, 0 landed.
        let err = copy_in(
            &client,
            "COPY t FROM STDIN",
            "10\t1\n11\t1\n12\t1\n13\t1\n10\t2\n",
        )
        .await
        .expect_err("cross-chunk dup");
        assert_eq!(db_code(&err).as_deref(), Some("23505"), "{err:?}");
        assert_eq!(count(&engine, "t"), 1, "failed COPY landed rows");
        // The failed COPY left the UNIQUE index unchanged: the
        // committed key still collides and none of the aborted
        // payload keys became visible.
        let _ = unique_err(&engine, "INSERT INTO t VALUES (100, 2)");
        for k in [10, 11, 12, 13, 20, 21, 22] {
            assert_eq!(
                value_rows(&engine, &format!("SELECT COUNT(*) FROM t WHERE a = {k}")),
                vec![vec![l(0)]],
                "failed COPY leaked key {k} into the table/index"
            );
        }

        // Duplicate vs committed data in a later chunk: fail, 0 landed.
        let err = copy_in(
            &client,
            "COPY t FROM STDIN",
            "20\t1\n21\t1\n22\t1\n100\t1\n",
        )
        .await
        .expect_err("dup vs committed in later chunk");
        assert_eq!(db_code(&err).as_deref(), Some("23505"), "{err:?}");
        assert_eq!(count(&engine, "t"), 1);
        let _ = unique_err(&engine, "INSERT INTO t VALUES (100, 2)");
        for k in [20, 21, 22] {
            assert_eq!(
                value_rows(&engine, &format!("SELECT COUNT(*) FROM t WHERE a = {k}")),
                vec![vec![l(0)]],
                "second failed COPY leaked key {k}"
            );
        }

        // Clean multi-chunk payload lands fully, unsorted keys included.
        copy_in(
            &client,
            "COPY t FROM STDIN",
            "9\t1\n3\t1\n7\t1\n1\t1\n8\t1\n2\t1\n",
        )
        .await
        .expect("clean copy");
        assert_eq!(count(&engine, "t"), 7);

        drop(client);
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn explicit_tx_unique_violation_at_commit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("open"));
        ok(&engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(&engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        ok(&engine, "INSERT INTO t VALUES (1, 10)");
        let server = pg_start(Arc::clone(&engine), pg_config(None))
            .await
            .expect("pg start");
        let port = server.local_addr().port();
        let client = connect(port).await;

        // Duplicate of a committed key inside a transaction must
        // surface as 23505 (at INSERT or at COMMIT per the tx
        // machinery's staging rules) and never land. Simple
        // protocol throughout (the staging path).
        client.simple_query("BEGIN").await.expect("begin");
        match client.simple_query("INSERT INTO t VALUES (1, 99)").await {
            Ok(_) => {
                let commit = client
                    .simple_query("COMMIT")
                    .await
                    .expect_err("commit must reject dup");
                assert_eq!(
                    db_code(&commit).as_deref(),
                    Some("23505"),
                    "commit error: {commit:?}"
                );
            }
            Err(e) => {
                assert_eq!(db_code(&e).as_deref(), Some("23505"), "insert error: {e:?}");
                // COMMIT of an aborted block discards it (ROLLBACK tag).
                let _ = client.simple_query("COMMIT").await;
            }
        }
        assert_eq!(count(&engine, "t"), 1, "tx dup landed");
        assert_eq!(
            value_rows(&engine, "SELECT v FROM t WHERE a = 1"),
            vec![vec![l(10)]]
        );

        // A clean transaction commits normally (fresh connection:
        // session reuse after an aborted block is the pg layer's
        // business, not this contract's).
        let client = connect(port).await;
        client.simple_query("BEGIN").await.expect("begin 2");
        client
            .simple_query("INSERT INTO t VALUES (2, 20)")
            .await
            .expect("insert 2");
        client.simple_query("COMMIT").await.expect("commit 2");
        assert_eq!(count(&engine, "t"), 2);

        drop(client);
        server.shutdown().await;
    }

    #[test]
    fn snapshot_carries_index_definitions() {
        // A follower catching up by snapshot (having missed the WAL
        // DDL) must receive the index definition in the snapshot
        // payload tree: `.indexes/<name>.sql` rides the same
        // tree-walk as table data.
        let base = tempfile::tempdir().expect("tempdir");
        let leader_root = base.path().join("leader");
        let snap_dir = base.path().join("snap");
        let (leader, lstate) = repl_engine(&leader_root, Role::Leader, "snap-leader");
        ok(&leader, "CREATE TABLE t (a LONG, v LONG)");
        ok(&leader, "INSERT INTO t VALUES (1, 10), (2, 20)");
        ok(&leader, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        // Determinism (test-only; the product fix for the underlying
        // race — background index builds renaming `.sidx.tmp` during
        // a snapshot copy — lives on fix/raft-fatal / fix/backup4 and
        // is deliberately not duplicated here): CREATE INDEX only
        // registers the definition; the sidecar build runs on a
        // background thread and writes `<name>.sidx.tmp` before
        // renaming it into place. Snapshotting while that build is
        // in flight lets the snapshot walk list a temp file that
        // vanishes before the capture read ("create snapshot:
        // NotFound", ~1 in 5 runs). Wait for the build to report
        // ready, then for every index temp file to be gone, before
        // taking the snapshot. The assertions below are unchanged.
        wait_index_ready(&leader, "SELECT v FROM t WHERE a = 1", "uq_t_a");
        {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                let has_tmp = find_file(&leader_root, ".sidx.tmp").is_some()
                    || find_file(&leader_root, ".gidx.tmp").is_some()
                    || find_file(&leader_root, ".sql.tmp").is_some();
                if !has_tmp {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "background index build temp files never settled under {leader_root:?}"
                );
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
        let _manifest = esuyo_tsdb::repl::snapshot::create_snapshot(&leader, &lstate, &snap_dir)
            .expect("create snapshot");
        let def_file = find_file(&snap_dir, "uq_t_a.sql")
            .expect("index definition file inside snapshot payload");
        let text = std::fs::read_to_string(&def_file).expect("read snapshotted def");
        assert!(text.contains("uq_t_a"), "snapshotted def: {text}");
        // And the manifest lists it (install verifies per-file
        // lengths/CRCs from this list).
        let manifest_text =
            std::fs::read_to_string(snap_dir.join("snapshot.manifest")).expect("manifest");
        assert!(
            manifest_text.contains("uq_t_a"),
            "manifest must list the index definition file"
        );
    }

    #[test]
    fn snapshot_skips_index_temp_files() {
        // Regression for the ~1-in-6 `create snapshot: Io(NotFound)`
        // flake in `snapshot_carries_index_definitions`: background
        // index builds write `<index>.sidx.tmp` beside the partition
        // data and definition publishes write `<index>.sql.tmp`,
        // both renamed into place without the snapshot's locks, so
        // a temp can vanish between the snapshot walk and its
        // phase-1 read. Temps are staging, never snapshot data:
        // they must be excluded from the copy plan.
        let base = tempfile::tempdir().expect("tempdir");
        let leader_root = base.path().join("leader");
        let snap_dir = base.path().join("snap");
        let (leader, lstate) = repl_engine(&leader_root, Role::Leader, "snap-leader-tmp");
        ok(&leader, "CREATE TABLE t (a LONG, v LONG)");
        ok(&leader, "INSERT INTO t VALUES (1, 10), (2, 20)");
        ok(&leader, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        // Leftover build/publish temps, as a background build in
        // flight would leave them at walk time.
        let sidecar_tmp_dir = leader_root.join("2099-01-01").join("t");
        std::fs::create_dir_all(&sidecar_tmp_dir).expect("sidecar tmp dir");
        std::fs::write(sidecar_tmp_dir.join("uq_t_a.sidx.tmp"), b"partial")
            .expect("write sidx tmp");
        std::fs::write(
            leader_root.join(".indexes").join("uq_t_a.sql.tmp"),
            b"partial",
        )
        .expect("write sql tmp");
        let _manifest = esuyo_tsdb::repl::snapshot::create_snapshot(&leader, &lstate, &snap_dir)
            .expect("create snapshot with index temps present");
        assert!(
            find_file(&snap_dir, "uq_t_a.sidx.tmp").is_none(),
            "sidx temp must not ride the snapshot"
        );
        assert!(
            find_file(&snap_dir, "uq_t_a.sql.tmp").is_none(),
            "sql temp must not ride the snapshot"
        );
        assert!(
            find_file(&snap_dir, "uq_t_a.sql").is_some(),
            "index definition file still carried"
        );
        let manifest_text =
            std::fs::read_to_string(snap_dir.join("snapshot.manifest")).expect("manifest");
        assert!(
            !manifest_text.contains(".sidx.tmp") && !manifest_text.contains(".sql.tmp"),
            "manifest must not list index temps: {manifest_text}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_writers_exactly_one_wins_unique_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("open"));
        ok(&engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(&engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        let server = pg_start(Arc::clone(&engine), pg_config(None))
            .await
            .expect("pg start");
        let port = server.local_addr().port();

        // 4 racing single-statement inserts of the same key (the
        // test server caps connections at 5): exactly one lands;
        // the rest get 23505.
        let mut joins = Vec::new();
        for v in 0..4 {
            joins.push(tokio::spawn(async move {
                let client = connect(port).await;
                client
                    .simple_query(&format!("INSERT INTO t VALUES (42, {v})"))
                    .await
                    .map_err(|e| db_code(&e))
            }));
        }
        let mut wins = 0usize;
        for j in joins {
            match j.await.expect("join") {
                Ok(_) => wins += 1,
                Err(code) => assert_eq!(code.as_deref(), Some("23505"), "loser error: {code:?}"),
            }
        }
        assert_eq!(wins, 1, "exactly one racing insert may win");
        assert_eq!(count(&engine, "t"), 1);

        // Two explicit transactions racing the same key: exactly
        // one commit succeeds; the loser surfaces 23505 (at INSERT
        // or COMMIT depending on staging) and nothing extra lands.
        let c1 = connect(port).await;
        let c2 = connect(port).await;
        c1.simple_query("BEGIN").await.expect("begin 1");
        c2.simple_query("BEGIN").await.expect("begin 2");
        let r1 = c1.simple_query("INSERT INTO t VALUES (77, 1)").await;
        let r2 = c2.simple_query("INSERT INTO t VALUES (77, 2)").await;
        let ok1 = r1.is_ok() && c1.simple_query("COMMIT").await.is_ok();
        let ok2 = r2.is_ok() && c2.simple_query("COMMIT").await.is_ok();
        assert_ne!(
            ok1, ok2,
            "exactly one racing tx may commit (r1={r1:?} r2={r2:?})"
        );
        let _ = c1.simple_query("ROLLBACK").await;
        let _ = c2.simple_query("ROLLBACK").await;
        assert_eq!(
            value_rows(&engine, "SELECT COUNT(*) FROM t WHERE a = 77"),
            vec![vec![l(1)]],
            "racing txs landed both rows"
        );

        drop(c1);
        drop(c2);
        server.shutdown().await;
    }

    /// 32 concurrent sessions racing 200 distinct keys: every round
    /// has exactly one winner (the other 31 get 23505), the final
    /// table has exactly one row per key, and the built index still
    /// rejects duplicates afterwards.
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_32_sessions_overlapping_keys_200_rounds() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("open"));
        ok(&engine, "CREATE TABLE t (a LONG, v LONG)");
        ok(&engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        let mut cfg = pg_config(None);
        cfg.max_connections = 40;
        let server = pg_start(Arc::clone(&engine), cfg).await.expect("pg start");
        let port = server.local_addr().port();
        let sessions = 32usize;
        let rounds = 200usize;
        let barrier = Arc::new(tokio::sync::Barrier::new(sessions));
        let mut joins = Vec::new();
        for sid in 0..sessions {
            let barrier = Arc::clone(&barrier);
            joins.push(tokio::spawn(async move {
                let client = connect(port).await;
                let mut results = Vec::with_capacity(rounds);
                for round in 0..rounds {
                    barrier.wait().await;
                    let key = 10_000 + round as i64;
                    let r = client
                        .simple_query(&format!("INSERT INTO t VALUES ({key}, {sid})"))
                        .await;
                    let outcome = match r {
                        Ok(_) => Ok(()),
                        Err(e) => Err(db_code(&e).unwrap_or_else(|| format!("{e:?}"))),
                    };
                    results.push(outcome);
                    barrier.wait().await;
                }
                results
            }));
        }
        let mut all = Vec::with_capacity(sessions);
        for j in joins {
            all.push(j.await.expect("join session"));
        }
        let mut winners = vec![0usize; rounds];
        for (sid, results) in all.iter().enumerate() {
            assert_eq!(results.len(), rounds, "session {sid} result count");
            for (round, outcome) in results.iter().enumerate() {
                match outcome {
                    Ok(()) => winners[round] += 1,
                    Err(code) => assert_eq!(
                        code, "23505",
                        "session {sid} round {round}: unexpected error {code}"
                    ),
                }
            }
        }
        for (round, &w) in winners.iter().enumerate() {
            assert_eq!(w, 1, "round {round}: expected exactly one winner, got {w}");
        }
        assert_eq!(count(&engine, "t"), rounds as i64);
        assert_eq!(
            value_rows(&engine, "SELECT COUNT(DISTINCT a) FROM t"),
            vec![vec![l(rounds as i64)]],
            "duplicate keys landed after concurrent stress"
        );
        let _ = unique_err(&engine, "INSERT INTO t VALUES (10000, 99)");
        ok(&engine, "INSERT INTO t VALUES (999999, 99)");
        assert_eq!(count(&engine, "t"), rounds as i64 + 1);
        server.shutdown().await;
    }

    // --- manual replication -------------------------------------------------

    fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ack_mode: esuyo_tsdb::AckMode::Local,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        let engine = Engine::open_with_options(root, opts).expect("engine");
        (Arc::new(engine), state)
    }

    fn index_names(engine: &Engine, table: &str) -> Vec<String> {
        text_rows(
            engine,
            &format!(
                "SELECT indexname FROM pg_indexes WHERE tablename = '{table}' ORDER BY indexname"
            ),
        )
        .iter()
        .filter_map(|r| r.first().cloned().flatten())
        .collect()
    }

    fn converge2(leader: &Engine, follower: &Engine, lstate: &ReplState, fstate: &ReplState) {
        assert!(
            fstate.wait_for_seq(lstate.applied_seq(), Duration::from_secs(30)),
            "follower did not converge: {:?}",
            fstate.status_rows()
        );
        assert_eq!(
            value_rows(leader, "SELECT a, v FROM t ORDER BY a"),
            value_rows(follower, "SELECT a, v FROM t ORDER BY a"),
            "rows diverged"
        );
        assert_eq!(
            index_names(leader, "t"),
            index_names(follower, "t"),
            "index catalogs diverged"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn create_and_drop_index_replicate_manual() {
        let secret = b"index-repl-secret".to_vec();
        let ldir = tempfile::tempdir().expect("ldir");
        let rdir = tempfile::tempdir().expect("rdir");

        let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
        ok(&leader, "CREATE TABLE t (a LONG, v LONG)");
        ok(&leader, "INSERT INTO t VALUES (1, 10), (2, 20)");
        let leader_node = start_node(
            Arc::clone(&leader),
            Arc::clone(&lstate),
            NodeConfig {
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: None,
                allow_insecure_loopback: false,
            },
        )
        .await
        .expect("leader node");
        let laddr = leader_node.repl_addr().unwrap().to_string();

        let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
        assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
        let _fnode = start_node(
            Arc::clone(&follower),
            Arc::clone(&fstate),
            NodeConfig {
                secret: Some(secret),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: Some(laddr),
                allow_insecure_loopback: false,
            },
        )
        .await
        .expect("follower node");
        converge2(&leader, &follower, &lstate, &fstate);

        // CREATE UNIQUE INDEX replicates (definition + enforcement
        // state), and the follower's catalog shows it.
        ok(&leader, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        converge2(&leader, &follower, &lstate, &fstate);
        assert!(index_names(&follower, "t").iter().any(|n| n == "uq_t_a"));
        // Enforcement on the leader; dup never replicates.
        let _ = unique_err(&leader, "INSERT INTO t VALUES (1, 99)");
        ok(&leader, "INSERT INTO t VALUES (3, 30)");
        converge2(&leader, &follower, &lstate, &fstate);

        // A second (non-unique) index replicates too, then DROP INDEX.
        ok(&leader, "CREATE INDEX idx_t_v ON t (v)");
        converge2(&leader, &follower, &lstate, &fstate);
        assert!(index_names(&follower, "t").iter().any(|n| n == "idx_t_v"));
        ok(&leader, "DROP INDEX idx_t_v");
        converge2(&leader, &follower, &lstate, &fstate);
        assert!(!index_names(&follower, "t").iter().any(|n| n == "idx_t_v"));

        // Failed CREATE UNIQUE INDEX (over dups) must not replicate.
        ok(&leader, "DROP INDEX uq_t_a");
        ok(&leader, "INSERT INTO t VALUES (3, 31)");
        converge2(&leader, &follower, &lstate, &fstate);
        assert!(leader
            .execute("CREATE UNIQUE INDEX uq_t_a2 ON t (a)")
            .is_err());
        converge2(&leader, &follower, &lstate, &fstate);
        assert!(!index_names(&follower, "t").iter().any(|n| n == "uq_t_a2"));
    }

    // --- SIGKILL durability ---------------------------------------------------

    fn kill_child_main(dir: &PathBuf, progress: &PathBuf) {
        use std::io::Write;
        let engine = Engine::open(dir).expect("child open");
        engine
            .execute("CREATE TABLE t (a LONG, v LONG)")
            .expect("child create");
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(progress)
            .expect("progress file");
        for i in 0..20_000i64 {
            engine
                .execute(&format!("INSERT INTO t VALUES ({i}, {})", i * 2))
                .expect("child insert");
            writeln!(f, "ins {i}").expect("progress write");
            f.flush().expect("progress flush");
            if i == 100 {
                engine
                    .execute("CREATE UNIQUE INDEX uq_t_a ON t (a)")
                    .expect("child create index");
                writeln!(f, "idx").expect("progress write");
                f.flush().expect("progress flush");
            }
        }
    }

    #[test]
    fn kill9_during_create_index_and_inserts() {
        use std::process::{Command, Stdio};
        use std::time::Instant;
        if std::env::var("ESUYO_INDEX_KILL9_CHILD").ok().as_deref() == Some("1") {
            let dir = PathBuf::from(std::env::var("ESUYO_INDEX_KILL9_DIR").expect("child dir env"));
            let progress = PathBuf::from(
                std::env::var("ESUYO_INDEX_KILL9_PROGRESS").expect("child progress env"),
            );
            kill_child_main(&dir, &progress);
            return;
        }

        for seed in 0..4u64 {
            let base = tempfile::tempdir().expect("tempdir");
            let dir = base.path().join("data");
            std::fs::create_dir_all(&dir).expect("data dir");
            let progress = base.path().join("progress");
            let mut child = Command::new(std::env::current_exe().expect("current exe"))
                .args([
                    "--exact",
                    "server_tests::kill9_during_create_index_and_inserts",
                    "--nocapture",
                ])
                .env("ESUYO_INDEX_KILL9_CHILD", "1")
                .env("ESUYO_INDEX_KILL9_DIR", &dir)
                .env("ESUYO_INDEX_KILL9_PROGRESS", &progress)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn child");

            let deadline = Instant::now() + Duration::from_secs(20);
            while !progress.exists() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            let delay = Duration::from_millis(10 + (seed * 53) % 160);
            std::thread::sleep(delay);
            child.kill().expect("kill child");
            let _ = child.wait();

            let recorded = std::fs::read_to_string(&progress).unwrap_or_default();
            let idx_recorded = recorded.lines().any(|ln| ln == "idx");
            let max_ins: i64 = recorded
                .lines()
                .filter_map(|ln| ln.strip_prefix("ins ").and_then(|n| n.parse::<i64>().ok()))
                .max()
                .unwrap_or(-1);

            // Reopen must succeed regardless of where the kill landed.
            let engine = Engine::open(&dir).expect("reopen after kill");
            let names = index_names(&engine, "t");
            let idx_present = names.iter().any(|n| n == "uq_t_a");
            if idx_recorded {
                assert!(
                    idx_present,
                    "seed {seed}: CREATE INDEX returned but index lost"
                );
            }
            // Every surviving row is intact (v == 2a). Survivors are
            // acknowledged inserts plus at most the one in flight
            // when the kill landed (executed but not yet recorded).
            let rows = value_rows(&engine, "SELECT a, v FROM t");
            for r in &rows {
                match (&r[0], &r[1]) {
                    (Value::Long(a), Value::Long(v)) => {
                        assert_eq!(*v, a * 2, "seed {seed}: torn row {r:?}");
                        assert!(
                            *a <= max_ins + 1,
                            "seed {seed}: surviving row {a} beyond acknowledged {max_ins} + in-flight"
                        );
                    }
                    other => panic!("seed {seed}: unexpected row {other:?}"),
                }
            }
            if idx_present {
                // Present => valid + enforced (never half-registered):
                // duplicating a surviving key must be rejected.
                if let Some(Value::Long(a0)) = rows.first().and_then(|r| r.first()) {
                    let _ = unique_err(&engine, &format!("INSERT INTO t VALUES ({a0}, -1)"));
                }
            }
            assert!(
                rows.len() as i64 <= max_ins + 2,
                "seed {seed}: more rows than acknowledged + in-flight"
            );
            // Engine fully usable after reopen.
            ok(&engine, "INSERT INTO t VALUES (999999, 1999998)");
            assert_eq!(
                value_rows(&engine, "SELECT v FROM t WHERE a = 999999"),
                vec![vec![l(1999998)]]
            );
        }
    }

    /// Real SIGKILL of the server process while a multi-chunk COPY
    /// into a UNIQUE-indexed table is still streaming: after restart
    /// the COPY leaves zero rows, the unique index is present and
    /// consistent (duplicate rejected, fresh key accepted).
    #[tokio::test(flavor = "multi_thread")]
    async fn kill9_mid_copy_unique_consistent() {
        use std::process::{Command, Stdio};
        use std::time::Instant;
        let progress = std::env::var("ESUYO_COPY_KILL_PROGRESS")
            .ok()
            .map(PathBuf::from);
        if std::env::var("ESUYO_COPY_KILL_CHILD").ok().as_deref() == Some("1") {
            let dir = PathBuf::from(std::env::var("ESUYO_COPY_KILL_DIR").expect("child dir env"));
            let progress = progress.expect("child progress env");
            let engine = Arc::new(Engine::open(&dir).expect("open"));
            ok(&engine, "CREATE TABLE t (a LONG, v LONG)");
            ok(&engine, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
            ok(&engine, "INSERT INTO t VALUES (0, 0)");
            let server = pg_start(Arc::clone(&engine), pg_config(None))
                .await
                .expect("pg start");
            let port = server.local_addr().port();
            std::fs::write(&progress, port.to_string()).expect("write port");
            // Serve until the parent SIGKILLs this process.
            std::future::pending::<()>().await;
            return;
        }

        let base = tempfile::tempdir().expect("tempdir");
        let dir = base.path().join("data");
        std::fs::create_dir_all(&dir).expect("data dir");
        let progress = base.path().join("port");
        let mut child = Command::new(std::env::current_exe().expect("current exe"))
            .args([
                "--exact",
                "server_tests::kill9_mid_copy_unique_consistent",
                "--nocapture",
            ])
            .env("ESUYO_COPY_KILL_CHILD", "1")
            .env("ESUYO_COPY_KILL_DIR", &dir)
            .env("ESUYO_COPY_KILL_PROGRESS", &progress)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn child");
        let deadline = Instant::now() + Duration::from_secs(20);
        let port: u16 = loop {
            if let Ok(text) = std::fs::read_to_string(&progress) {
                if let Ok(p) = text.trim().parse::<u16>() {
                    break p;
                }
            }
            assert!(
                Instant::now() < deadline,
                "child server never reported its port"
            );
            std::thread::sleep(Duration::from_millis(10));
        };
        let client = connect(port).await;
        let copy = tokio::spawn(async move {
            use futures::SinkExt;
            let Ok(sink) = client.copy_in::<_, bytes::Bytes>("COPY t FROM STDIN").await else {
                return;
            };
            tokio::pin!(sink);
            for chunk in 0..4000u32 {
                let base = 1 + chunk * 500;
                let mut payload = String::with_capacity(500 * 16);
                use std::fmt::Write;
                for i in base..base + 500 {
                    let _ = writeln!(payload, "{i}\t{i}");
                }
                if sink.send(bytes::Bytes::from(payload)).await.is_err() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let _ = sink.finish().await;
        });
        // Let the COPY stream multiple chunks, then SIGKILL the server.
        tokio::time::sleep(Duration::from_millis(250)).await;
        let _ = child.kill();
        let _ = child.wait();
        copy.abort();
        let _ = copy.await;

        let engine = Engine::open(&dir).expect("reopen after SIGKILL");
        assert!(
            index_names(&engine, "t").iter().any(|n| n == "uq_t_a"),
            "unique index lost across mid-COPY SIGKILL"
        );
        assert_eq!(
            value_rows(&engine, "SELECT a, v FROM t"),
            vec![vec![l(0), l(0)]],
            "SIGKILLed COPY must leave zero landed rows"
        );
        let _ = unique_err(&engine, "INSERT INTO t VALUES (0, 99)");
        ok(&engine, "INSERT INTO t VALUES (1, 1)");
        assert_eq!(count(&engine, "t"), 2);
    }

    /// Manual-replication: a unique-indexed table receives a COPY on
    /// the leader; the follower converges to identical rows and index
    /// catalog, and a duplicate COPY is rejected on the leader with
    /// nothing replicated.
    #[tokio::test(flavor = "multi_thread")]
    async fn copy_unique_replicates_identically_to_replica() {
        let secret = b"unique-copy-repl-secret".to_vec();
        let ldir = tempfile::tempdir().expect("ldir");
        let rdir = tempfile::tempdir().expect("rdir");
        let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
        let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
        ok(&leader, "CREATE TABLE t (a LONG, v LONG)");
        ok(&leader, "CREATE UNIQUE INDEX uq_t_a ON t (a)");
        let leader_node = start_node(
            Arc::clone(&leader),
            Arc::clone(&lstate),
            NodeConfig {
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: None,
                allow_insecure_loopback: false,
            },
        )
        .await
        .expect("leader node");
        let laddr = leader_node.repl_addr().unwrap().to_string();
        assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
        let _fnode = start_node(
            Arc::clone(&follower),
            Arc::clone(&fstate),
            NodeConfig {
                secret: Some(secret),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: Some(laddr),
                allow_insecure_loopback: false,
            },
        )
        .await
        .expect("follower node");
        converge2(&leader, &follower, &lstate, &fstate);

        let mut cfg = pg_config(Some(Arc::clone(&lstate)));
        cfg.copy_chunk_rows = 2;
        let server = pg_start(Arc::clone(&leader), cfg).await.expect("pg start");
        let port = server.local_addr().port();
        let client = connect(port).await;
        // Duplicate COPY first: rejected, replica unchanged.
        let err = copy_in(&client, "COPY t FROM STDIN", "1\t1\n2\t2\n1\t3\n")
            .await
            .expect_err("duplicate COPY");
        assert_eq!(db_code(&err).as_deref(), Some("23505"), "{err:?}");
        converge2(&leader, &follower, &lstate, &fstate);
        assert_eq!(count(&leader, "t"), 0);

        // Clean multi-chunk COPY (chunk 2) replicates identically.
        let payload: String = (10..40).map(|i| format!("{i}\t{}\n", i * 10)).collect();
        copy_in(&client, "COPY t FROM STDIN", &payload)
            .await
            .expect("clean copy");
        converge2(&leader, &follower, &lstate, &fstate);
        assert_eq!(count(&leader, "t"), 30);
        assert_eq!(count(&follower, "t"), 30);
        // Unique index is enforced on the leader and its definition is
        // present on the replica (replica writes are rejected as
        // read-only before index checks).
        let _ = unique_err(&leader, "INSERT INTO t VALUES (15, 999)");
        assert!(index_names(&follower, "t").iter().any(|n| n == "uq_t_a"));
        drop(client);
        server.shutdown().await;
    }
}
