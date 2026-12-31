//! Write-outcome tester (#689, quick tier).
//!
//! States the promises a writer can rely on and checks them by counting
//! rows, whatever code path produced the answer:
//!
//! * P1 retry-safe means nothing happened: a statement (or pipelined
//!   batch) that fails with a retry-safe SQLSTATE left none of its
//!   effects behind.
//! * P2 acknowledged means exactly once: CommandComplete / COMMIT-ok
//!   effects exist exactly once, on every node, after restart.
//! * P3 unknown means at most once: after an unknown-outcome code, a
//!   lost connection or a kill, each row was applied zero or one time;
//!   a statement documented as atomic is all-or-nothing.
//! * P4 a retrying client is safe: a client that retries exactly on
//!   the retry-safe codes ends with no duplicate effect.
//! * P5 nodes agree after settling and after restart (restart-agreement
//!   for the cluster route is exercised by the long tier,
//!   `scripts/write_outcomes.py`; the quick tier checks agreement
//!   after settling).
//! * P6 every code is classified: `CLASSIFICATION_TABLE` below is the
//!   one table (code -> retry-safe or not); a code seen but not listed
//!   fails the run, and the table must agree with the retry table in
//!   `services/website/src/content/docs/docs/reference/error-codes.mdx`.
//!
//! Every row carries `(case_id, stmt_id, row_id)` so effects are
//! countable; UPDATE increments `cnt` so a double apply shows as 2.
//!
//! Matrix cells print `MATRIX op=... route=... fault=... fired=...`.
//! A case whose fault never fired panics with `NOT COVERED` instead of
//! passing. Cells this tier does not reach (kill -9 mid-statement,
//! leader change, gateway backend loss mid-batch) are the long tier's
//! (`scripts/write_outcomes.py`); they are listed as NOT COVERED in
//! the #689 report, not silently skipped here.
//!
//! Round 2 (#688 merged): the former `#[ignore]`d sweep cases are now
//! deterministic fault-point cases (insert-many pause + a real
//! CancelRequest packet; per-row pause + a cancel token) and run in
//! the quick tier. Timeout sweeps that remain print their fired
//! counts instead of relying on luck.

use std::collections::{BTreeMap, BTreeSet};

// ---------------------------------------------------------------------
// P6: the classification table (code -> retry class), and its
// agreement check against docs/reference/error-codes.mdx.
// ---------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryClass {
    /// Safe to send again as-is: nothing of the statement/batch applied.
    RetrySafe,
    /// May or may not have applied: check first, never blind-retry.
    Unknown,
    /// Do not retry as-is (fix the cause/data first).
    NotRetrySafe,
}

struct ClassEntry {
    code: &'static str,
    /// Required substring of the error message (disambiguates codes
    /// the docs list twice, e.g. `XX000` ack-timeout vs internal error).
    msg_contains: Option<&'static str>,
    class: RetryClass,
}

/// The single classification table. Since #688, `40001` means only
/// schema-changed (retry-safe, nothing applied) and `40003` is the
/// outcome-unknown code (never blind-retry).
const CLASSIFICATION_TABLE: &[ClassEntry] = &[
    ClassEntry {
        code: "40001",
        msg_contains: None,
        class: RetryClass::RetrySafe,
    },
    ClassEntry {
        code: "40003",
        msg_contains: None,
        class: RetryClass::Unknown,
    },
    ClassEntry {
        code: "40P01",
        msg_contains: None,
        class: RetryClass::RetrySafe,
    },
    ClassEntry {
        code: "55P03",
        msg_contains: None,
        class: RetryClass::RetrySafe,
    },
    ClassEntry {
        code: "25006",
        msg_contains: None,
        class: RetryClass::RetrySafe,
    },
    ClassEntry {
        code: "57P03",
        msg_contains: None,
        class: RetryClass::RetrySafe,
    },
    ClassEntry {
        code: "53300",
        msg_contains: None,
        class: RetryClass::RetrySafe,
    },
    ClassEntry {
        code: "08006",
        msg_contains: None,
        class: RetryClass::Unknown,
    },
    ClassEntry {
        code: "08007",
        msg_contains: None,
        class: RetryClass::Unknown,
    },
    ClassEntry {
        code: "57014",
        msg_contains: None,
        class: RetryClass::RetrySafe,
    },
    ClassEntry {
        code: "XX000",
        msg_contains: Some("ack-mode"),
        class: RetryClass::Unknown,
    },
    ClassEntry {
        code: "XX000",
        msg_contains: None,
        class: RetryClass::Unknown,
    },
    ClassEntry {
        code: "53100",
        msg_contains: None,
        class: RetryClass::NotRetrySafe,
    },
    ClassEntry {
        code: "53200",
        msg_contains: None,
        class: RetryClass::NotRetrySafe,
    },
    ClassEntry {
        code: "58030",
        msg_contains: None,
        class: RetryClass::NotRetrySafe,
    },
];

/// Codes in the table that may legitimately be absent from the docs
/// retry table: `08007` (connection-loss class; the docs list
/// `08006`) and `XX000` (the docs dropped its ack-mode row when
/// #688 made ack timeouts report 40003; generic XX000 stays
/// classified Unknown here, conservatively). `40003` is NOT in this
/// list: the docs list it, and the agreement check requires the
/// table to carry it with the docs' class.
/// The agreement check still requires every *docs* row to match.
const ABSENT_FROM_DOCS_OK: &[&str] = &["08007", "XX000"];

/// Classify a wire error. Message-specific entries win over the
/// generic entry for the code. The docs' "most `22`, `23` and `42`
/// codes: no" family rule is part of the table. Anything else is an
/// unlisted code and fails the run (P6).
fn classify_wire(code: &str, message: &str) -> Result<RetryClass, String> {
    let mut generic: Option<RetryClass> = None;
    for e in CLASSIFICATION_TABLE {
        if e.code != code {
            continue;
        }
        match e.msg_contains {
            Some(needle) if message.contains(needle) => return Ok(e.class),
            Some(_) => {}
            None => generic = Some(e.class),
        }
    }
    if let Some(c) = generic {
        return Ok(c);
    }
    if code.starts_with("22") || code.starts_with("23") || code.starts_with("42") {
        return Ok(RetryClass::NotRetrySafe);
    }
    Err(format!(
        "P6: SQLSTATE {code} seen but not in classification table (message: {message}) [repro: cargo test --all-features --test write_outcomes]"
    ))
}

/// One row of the docs "Can you retry?" table.
struct DocsRow {
    code: String,
    /// Second column text (disambiguates the two `40001` rows).
    why: String,
    class: RetryClass,
}

fn docs_retry_class(retry_cell: &str) -> Option<RetryClass> {
    let cell = retry_cell.trim().to_lowercase();
    if cell == "yes" || cell.starts_with("yes,") || cell.starts_with("yes ") {
        Some(RetryClass::RetrySafe)
    } else if cell.starts_with("check first") {
        Some(RetryClass::Unknown)
    } else if cell.starts_with("after fixing") {
        Some(RetryClass::NotRetrySafe)
    } else {
        None
    }
}

/// Parse the retry table out of error-codes.mdx text.
fn parse_docs_retry_table(docs: &str) -> Result<Vec<DocsRow>, String> {
    let start = docs
        .find("## Can you retry?")
        .ok_or("docs: no 'Can you retry?' section")?;
    let rest = &docs[start..];
    let end = rest.find("\n## ").ok_or("docs: retry section never ends")?;
    let section = &rest[..end];
    let mut rows = Vec::new();
    for line in section.lines() {
        let line = line.trim();
        if !line.starts_with('|') || line.contains("---") || line.contains("Code") {
            continue;
        }
        let cells: Vec<&str> = line
            .trim_matches('|')
            .split('|')
            .map(|c| c.trim())
            .collect();
        if cells.len() < 3 {
            continue;
        }
        // "most `22`, `23` and `42` codes" is a family row, handled by
        // classify_wire's family rule, not a per-code entry.
        if cells[0].contains("most") {
            continue;
        }
        let Some(class) = docs_retry_class(cells[1]) else {
            continue;
        };
        // First cell may list several codes: `25006`, `57P03` (and
        // may append a quoted qualifier: `40001` "schema changed").
        for tok in cells[0].split('`').skip(1).step_by(2) {
            let code = tok.trim();
            if code.len() == 5 && code.bytes().all(|b| b.is_ascii_alphanumeric()) {
                rows.push(DocsRow {
                    code: code.to_string(),
                    // First cell + why column: the `40001` rows are
                    // qualified in the first cell (`"outcome unknown"`),
                    // the ack-mode `XX000` row in the why column.
                    why: format!("{} {}", cells[0], cells[2]),
                    class,
                });
            }
        }
    }
    if rows.is_empty() {
        return Err("docs: retry table parsed to zero rows".to_string());
    }
    Ok(rows)
}

/// Every docs retry row must be matched by the table with the same
/// class (and, for the twice-listed codes, the same qualifier).
/// Returns the number of docs rows checked.
fn check_docs_agreement(docs: &str) -> Result<usize, String> {
    let rows = parse_docs_retry_table(docs)?;
    for row in &rows {
        // The qualifier picks the matching table entry where needed.
        let qualified: Option<&ClassEntry> = CLASSIFICATION_TABLE.iter().find(|e| {
            e.code == row.code
                && e.msg_contains.is_some_and(|n| {
                    row.why.contains(n) || {
                        // e.g. docs `XX000` "ack-mode ... timeout" row: the
                        // needle appears in the why column itself.
                        row.code == "XX000" && n == "ack-mode" && row.why.contains("ack-mode")
                    }
                })
        });
        let entry = qualified.or_else(|| {
            CLASSIFICATION_TABLE
                .iter()
                .find(|e| e.code == row.code && e.msg_contains.is_none())
        });
        let Some(entry) = entry else {
            return Err(format!(
                "P6: docs row `{}` ({}) has no classification-table entry",
                row.code, row.why
            ));
        };
        if entry.class != row.class {
            return Err(format!(
                "P6: docs row `{}` ({}) says {:?} but the classification table says {:?}",
                row.code, row.why, row.class, entry.class
            ));
        }
        // The outcome-unknown docs row is 40003 since #688; it must
        // not be satisfied by a non-Unknown entry.
        if row.code == "40003" && entry.class != RetryClass::Unknown {
            return Err("P6: docs outcome-unknown 40003 row matched a non-Unknown entry".into());
        }
    }
    // Reverse direction (codes on this tree): every table code that
    // the docs list at all must agree above; codes absent from the
    // docs are allowed only when named in ABSENT_FROM_DOCS_OK.
    let docs_codes: BTreeSet<&str> = rows.iter().map(|r| r.code.as_str()).collect();
    for e in CLASSIFICATION_TABLE {
        if !docs_codes.contains(e.code) && !ABSENT_FROM_DOCS_OK.contains(&e.code) {
            return Err(format!(
                "P6: table code {} is absent from the docs retry table and not in ABSENT_FROM_DOCS_OK",
                e.code
            ));
        }
    }
    Ok(rows.len())
}

#[test]
fn classification_table_agrees_with_docs() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/services/website/src/content/docs/docs/reference/error-codes.mdx"
    );
    let docs = std::fs::read_to_string(path).expect("read error-codes.mdx");
    let n = check_docs_agreement(&docs).expect("classification table must agree with docs [repro: cargo test --all-features --test write_outcomes classification_table_agrees_with_docs]");
    assert!(n > 0, "docs agreement checked zero rows");
    eprintln!("CLASSIFICATION_DOCS_AGREEMENT rows={n}");
}

#[test]
fn classification_negative_controls() {
    let mut n = 0usize;
    // Unlisted code: must fail (P6). N counts every probe below.
    n += 1;
    assert!(
        classify_wire("58P01", "something odd").is_err(),
        "unlisted code 58P01 must fail classification"
    );
    n += 1;
    assert!(classify_wire("57014", "canceling statement").is_ok_and(|c| c == RetryClass::RetrySafe));
    n += 1;
    assert!(classify_wire("40001", "schema changed").is_ok_and(|c| c == RetryClass::RetrySafe));
    n += 1;
    assert!(classify_wire("40003", "outcome unknown").is_ok_and(|c| c == RetryClass::Unknown));
    n += 1;
    assert!(classify_wire("23505", "duplicate key").is_ok_and(|c| c == RetryClass::NotRetrySafe));
    n += 1;
    assert!(classify_wire("XX000", "ack-mode timeout").is_ok_and(|c| c == RetryClass::Unknown));
    // Tampered docs: flipping 57014 to "no" must be caught.
    n += 1;
    let tampered = "## Can you retry?\n\n| Code | Retry | Why |\n|---|---|---|\n| `57014` | no | tampered |\n\n## Connection and login\n";
    assert!(
        check_docs_agreement(tampered).is_err(),
        "tampered docs (57014: no) must fail the agreement check"
    );
    eprintln!("CLASSIFICATION_NEGATIVE_CONTROLS N={n}");
}

// ---------------------------------------------------------------------
// The oracle (P1-P5) over countable rows.
// ---------------------------------------------------------------------

type RowKey = (i64, i64, i64); // (case_id, stmt_id, row_id)

fn sorted_counts(obs: &[RowKey]) -> BTreeMap<RowKey, usize> {
    let mut m = BTreeMap::new();
    for k in obs {
        *m.entry(*k).or_insert(0) += 1;
    }
    m
}

/// D1: every violation message carries one reproducing command.
fn viol(msg: String) -> String {
    format!("{msg} [repro: cargo test --all-features --test write_outcomes]")
}

/// P1: a retry-safe failure left nothing of this (case, stmt) behind.
fn check_no_effect(obs: &[RowKey], case: i64, stmt: i64) -> Result<(), String> {
    let left = obs.iter().filter(|k| k.0 == case && k.1 == stmt).count();
    if left > 0 {
        return Err(viol(format!(
            "P1: retry-safe failure but {left} row(s) of case={case} stmt={stmt} exist"
        )));
    }
    Ok(())
}

/// P2/P4: exactly the expected rows, each exactly once.
fn check_exactly_once(obs: &[RowKey], expected: &[RowKey]) -> Result<(), String> {
    let got = sorted_counts(obs);
    for (k, c) in &got {
        if *c > 1 {
            return Err(viol(format!("P2: row {k:?} applied {c} times (duplicate)")));
        }
    }
    let got_set: BTreeSet<RowKey> = got.keys().copied().collect();
    let want_set: BTreeSet<RowKey> = expected.iter().copied().collect();
    if got_set != want_set {
        let missing: Vec<_> = want_set.difference(&got_set).take(5).collect();
        let extra: Vec<_> = got_set.difference(&want_set).take(5).collect();
        return Err(viol(format!(
            "P2: row set mismatch (missing={missing:?} extra={extra:?}; got {} want {})",
            got_set.len(),
            want_set.len()
        )));
    }
    Ok(())
}

/// P3: each attempted row applied zero or one time; if `atomic`, the
/// statement is all-or-nothing.
fn check_at_most_once(obs: &[RowKey], attempted: &[RowKey], atomic: bool) -> Result<(), String> {
    let got = sorted_counts(obs);
    for (k, c) in &got {
        if *c > 1 {
            return Err(viol(format!(
                "P3: row {k:?} applied {c} times (>1 after unknown outcome)"
            )));
        }
        if !attempted.contains(k) {
            return Err(viol(format!("P3: unattempted row {k:?} appeared")));
        }
    }
    if atomic {
        let present = attempted.iter().filter(|k| got.contains_key(k)).count();
        if present != 0 && present != attempted.len() {
            return Err(viol(format!(
                "P3: atomic statement half-applied ({present} of {} rows)",
                attempted.len()
            )));
        }
    }
    Ok(())
}

/// P3 for UPDATE: the counter column shows the number of applies.
fn check_counter(obs: &[(RowKey, i64)], key: RowKey, expect: i64) -> Result<(), String> {
    let vals: Vec<i64> = obs
        .iter()
        .filter(|(k, _)| *k == key)
        .map(|(_, v)| *v)
        .collect();
    if vals.len() != 1 || vals[0] != expect {
        return Err(viol(format!(
            "P3/counter: row {key:?} cnt values {vals:?}, want exactly [{expect}]"
        )));
    }
    Ok(())
}

/// P5: every node holds the same row set.
fn check_nodes_agree(snaps: &[Vec<RowKey>]) -> Result<(), String> {
    let sets: Vec<BTreeSet<RowKey>> = snaps.iter().map(|s| s.iter().copied().collect()).collect();
    for (i, s) in sets.iter().enumerate().skip(1) {
        if *s != sets[0] {
            return Err(viol(format!(
                "P5: node 0 and node {i} disagree ({} vs {} rows; symmetric diff {})",
                sets[0].len(),
                s.len(),
                sets[0].symmetric_difference(s).count()
            )));
        }
    }
    Ok(())
}

#[test]
fn oracle_negative_controls_p1_p2_p3_p5() {
    let mut n = 0usize;
    let attempted: Vec<RowKey> = (0..3).map(|r| (1, 1, r)).collect();

    // P1 fires: leftover row after a retry-safe failure.
    n += 1;
    assert!(
        check_no_effect(&attempted[..1], 1, 1).is_err(),
        "P1 detector did not fire on leftover row"
    );

    // P2 fires: duplicate, missing and extra rows each rejected.
    n += 1;
    let dup = vec![attempted[0], attempted[0], attempted[1]];
    assert!(
        check_exactly_once(&dup, &attempted[..2]).is_err(),
        "P2 detector did not fire on duplicate"
    );
    n += 1;
    assert!(
        check_exactly_once(&attempted[..2], &attempted).is_err(),
        "P2 detector did not fire on missing row"
    );
    n += 1;
    let mut extra = attempted.clone();
    extra.push((9, 9, 9));
    assert!(
        check_exactly_once(&extra, &attempted).is_err(),
        "P2 detector did not fire on extra row"
    );

    // P3 fires: double apply rejected; half-applied atomic rejected.
    n += 1;
    assert!(
        check_at_most_once(&dup, &attempted, false).is_err(),
        "P3 detector did not fire on double apply"
    );
    n += 1;
    assert!(
        check_at_most_once(&attempted[..2], &attempted, true).is_err(),
        "P3 detector did not fire on half-applied atomic statement"
    );
    n += 1;
    assert!(
        check_counter(&[(attempted[0], 2)], attempted[0], 1).is_err(),
        "counter detector did not fire on cnt=2"
    );

    // P5 fires: diverged node rejected.
    n += 1;
    assert!(
        check_nodes_agree(&[attempted.clone(), attempted[..2].to_vec()]).is_err(),
        "P5 detector did not fire on diverged node"
    );

    // And the clean inputs pass (the detectors are not just "always err").
    n += 1;
    check_exactly_once(&attempted, &attempted).expect("clean P2 input must pass");
    check_at_most_once(&attempted[..2], &attempted, false)
        .expect("clean non-atomic P3 input must pass");
    check_nodes_agree(&[attempted.clone(), attempted.clone()]).expect("clean P5 input must pass");

    eprintln!("ORACLE_NEGATIVE_CONTROLS N={n}");
    assert!(n >= 8, "negative controls must examine N>=8 cases, ran {n}");
}

/// Print one matrix cell. `fired=false` is never a pass: the caller
/// must treat it as NOT COVERED (see `require_fired`).
fn matrix(op: &str, route: &str, fault: &str, fired: bool) {
    eprintln!("MATRIX op={op} route={route} fault={fault} fired={fired}");
}

fn require_fired(op: &str, route: &str, fault: &str, fired: bool) {
    matrix(op, route, fault, fired);
    assert!(
        fired,
        "NOT COVERED: op={op} route={route} fault={fault} never fired [repro: cargo test --all-features --test write_outcomes]"
    );
}

// ---------------------------------------------------------------------
// Shared engine helpers (single-server quick tier).
// ---------------------------------------------------------------------

#[cfg(feature = "server")]
const WO_DDL: &str =
    "CREATE TABLE wo (ts TIMESTAMP, sym SYMBOL, case_id LONG, stmt_id LONG, row_id LONG, cnt LONG)";

#[cfg(feature = "server")]
fn wo_insert_sql(case: i64, stmt: i64, rows: i64) -> String {
    let vals: Vec<String> = (0..rows)
        .map(|r| {
            format!(
                "('2026-12-11 10:00:00', 'S{}', {case}, {stmt}, {r}, 0)",
                r % 7
            )
        })
        .collect();
    format!("INSERT INTO wo VALUES {}", vals.join(", "))
}

#[cfg(feature = "server")]
fn wo_keys(case: i64, stmt: i64, rows: std::ops::Range<i64>) -> Vec<RowKey> {
    rows.map(|r| (case, stmt, r)).collect()
}

#[cfg(feature = "server")]
fn engine_rows(engine: &esuyo_tsdb::Engine, sql: &str) -> Vec<Vec<esuyo_tsdb::Value>> {
    match engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"))
    {
        esuyo_tsdb::QueryResult::Rows(rs) => rs.rows().to_vec(),
        other => panic!("unexpected result for {sql:?}: {other:?}"),
    }
}

#[cfg(feature = "server")]
fn observed(engine: &esuyo_tsdb::Engine, case: i64, stmt: i64) -> Vec<RowKey> {
    let rows = engine_rows(
        engine,
        &format!(
            "SELECT case_id, stmt_id, row_id FROM wo WHERE case_id = {case} AND stmt_id = {stmt} ORDER BY row_id"
        ),
    );
    rows.iter()
        .map(|r| {
            let g = |v: &esuyo_tsdb::Value| match v {
                esuyo_tsdb::Value::Long(n) => *n,
                other => panic!("unexpected value shape {other:?}"),
            };
            (g(&r[0]), g(&r[1]), g(&r[2]))
        })
        .collect()
}

#[cfg(feature = "server")]
fn observed_cnt(engine: &esuyo_tsdb::Engine, case: i64, stmt: i64) -> Vec<(RowKey, i64)> {
    let rows = engine_rows(
        engine,
        &format!(
            "SELECT case_id, stmt_id, row_id, cnt FROM wo WHERE case_id = {case} AND stmt_id = {stmt} ORDER BY row_id"
        ),
    );
    rows.iter()
        .map(|r| {
            let g = |v: &esuyo_tsdb::Value| match v {
                esuyo_tsdb::Value::Long(n) => *n,
                other => panic!("unexpected value shape {other:?}"),
            };
            ((g(&r[0]), g(&r[1]), g(&r[2])), g(&r[3]))
        })
        .collect()
}

/// Map an engine-level error to (wire code, message, class) for the
/// variants this tester can produce. Unmapped variants fail (P6).
#[cfg(all(feature = "server", feature = "fault-inject"))]
fn classify_engine_error(e: &esuyo_tsdb::Error) -> Result<(&'static str, RetryClass), String> {
    use esuyo_tsdb::Error as E;
    let (code, msg): (&str, String) = match e {
        E::Cancelled(_) => ("57014", e.to_string()),
        E::OutcomeUnknown(m) => ("40003", format!("outcome unknown: {m}")),
        E::SchemaChanged(m) => ("40001", format!("schema changed: {m}")),
        E::ReadOnlyReplica(_) | E::NotLeader(_) => ("25006", e.to_string()),
        E::DeadlockDetected(_) => ("40P01", e.to_string()),
        E::LockNotAvailable(_) => ("55P03", e.to_string()),
        E::Io(io)
            if matches!(
                io.kind(),
                std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
            ) =>
        {
            ("53100", e.to_string())
        }
        E::UniqueViolation(_) => ("23505", e.to_string()),
        E::TypeError(_) => ("42804", e.to_string()),
        E::WrongObjectType(_) => ("42809", e.to_string()),
        other => {
            return Err(format!(
                "P6: engine error {other:?} has no classification-table entry"
            ))
        }
    };
    Ok((code, classify_wire(code, &msg)?))
}

/// All fault-inject hooks are process-global one-shots; every fault
/// case in this binary serialises on this lock.
#[cfg(all(feature = "server", feature = "fault-inject"))]
static FAULT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(all(feature = "server", feature = "fault-inject"))]
fn fault_lock() -> std::sync::MutexGuard<'static, ()> {
    FAULT_LOCK.lock().unwrap_or_else(|p| p.into_inner())
}

/// P1+P4: a mid-batch disk-full INSERT applies nothing; once the
/// cause is fixed the identical retry lands exactly once, and a
/// restart keeps exactly that.
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn insert_diskfull_mid_batch_p1_retry_p4_restart_p2() {
    use esuyo_tsdb::{set_column_write_fault, Engine};
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let sql = wo_insert_sql(1, 1, 3);
    {
        let engine = Engine::open(dir.path()).expect("open");
        engine.execute(WO_DDL).expect("create wo");
        engine.execute(&wo_insert_sql(0, 0, 1)).expect("seed");

        set_column_write_fault(1);
        let err = engine
            .execute(&sql)
            .expect_err("disk-full must fail the INSERT");
        set_column_write_fault(-1);
        let (code, class) = classify_engine_error(&err).expect("classify disk-full error");
        let fired = code == "53100";
        require_fired("insert-multirow", "single", "column-write-fault", fired);
        assert_eq!(
            class,
            RetryClass::NotRetrySafe,
            "53100 is retry-after-fix, got {class:?} for {err:?}"
        );
        check_no_effect(&observed(&engine, 1, 1), 1, 1)
            .unwrap_or_else(|m| panic!("P1 violated by disk-full insert: {m}"));

        // P4: the retrying client resends after fixing the cause.
        engine.execute(&sql).expect("retry after fault clears");
        check_exactly_once(&observed(&engine, 1, 1), &wo_keys(1, 1, 0..3))
            .expect("retried insert must land exactly once");
    }
    let engine = Engine::open(dir.path()).expect("reopen");
    check_exactly_once(&observed(&engine, 1, 1), &wo_keys(1, 1, 0..3))
        .expect("restart must keep exactly the acked retry");
    check_exactly_once(&observed(&engine, 0, 0), &wo_keys(0, 0, 0..1))
        .expect("seed row must survive restart exactly once");
}

/// P1: a symbol-dictionary flush failure applies nothing; retry lands
/// exactly once.
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn insert_symbol_flush_fault_p1_then_retry() {
    use esuyo_tsdb::{set_symbol_flush_fault, Engine};
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine.execute(WO_DDL).expect("create wo");
    let sql = "INSERT INTO wo VALUES ('2026-12-11 10:00:00', 'BRAND-NEW-SYM-689', 2, 1, 0, 0)";
    set_symbol_flush_fault(true);
    let err = engine
        .execute(sql)
        .expect_err("symbol flush fault must fail INSERT");
    set_symbol_flush_fault(false);
    let (code, _) = classify_engine_error(&err).expect("classify symbol-flush error");
    require_fired(
        "insert-single",
        "single",
        "symbol-flush-fault",
        code == "53100",
    );
    check_no_effect(&observed(&engine, 2, 1), 2, 1).expect("P1: flushed-fault insert left a row");
    engine.execute(sql).expect("retry after fault clears");
    check_exactly_once(&observed(&engine, 2, 1), &[(2, 1, 0)])
        .expect("retry must land exactly once");
}

/// P1: a pre-cancelled INSERT (and INSERT ... SELECT) applies nothing
/// and reports the retry-safe 57014 class.
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn insert_precancelled_p1_57014() {
    use esuyo_tsdb::{CancelToken, Engine, Error};
    use std::sync::Arc;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine.execute(WO_DDL).expect("create wo");
    engine.execute(&wo_insert_sql(0, 0, 2)).expect("seed");

    let cancelled = || {
        let t = Arc::new(CancelToken::new());
        t.cancel();
        t
    };
    let err = engine
        .execute_with_cancel(&wo_insert_sql(3, 1, 4), cancelled())
        .expect_err("pre-cancelled INSERT must fail");
    assert!(
        matches!(err, Error::Cancelled(_)),
        "expected Cancelled, got {err:?}"
    );
    let (code, class) = classify_engine_error(&err).expect("classify cancel");
    require_fired(
        "insert-multirow",
        "single",
        "cancel-token",
        code == "57014" && class == RetryClass::RetrySafe,
    );
    check_no_effect(&observed(&engine, 3, 1), 3, 1).expect("P1: cancelled INSERT left rows");

    let err = engine
        .execute_with_cancel(
            "INSERT INTO wo SELECT ts, sym, 4, 1, row_id, cnt FROM wo WHERE case_id = 0",
            cancelled(),
        )
        .expect_err("pre-cancelled INSERT...SELECT must fail");
    assert!(
        matches!(err, Error::Cancelled(_)),
        "expected Cancelled, got {err:?}"
    );
    require_fired("insert-select", "single", "cancel-token", true);
    check_no_effect(&observed(&engine, 4, 1), 4, 1)
        .expect("P1: cancelled INSERT...SELECT left rows");
}

#[cfg(all(feature = "server", feature = "fault-inject"))]
fn repl_open(
    root: &std::path::Path,
    node: &str,
) -> (
    std::sync::Arc<esuyo_tsdb::Engine>,
    std::sync::Arc<esuyo_tsdb::ReplState>,
) {
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{ReplConfig, ReplState};
    std::fs::create_dir_all(root).expect("root dir");
    while esuyo_tsdb::Database::lock_data_dir(root).is_err() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = esuyo_tsdb::Engine::open_with_options(
        root,
        esuyo_tsdb::EngineOptions {
            replication: Some(std::sync::Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open engine");
    (std::sync::Arc::new(engine), state)
}

/// P3: WAL fsync ENOSPC *after* logging is an unknown outcome; after
/// restart the atomic statement is either wholly there or wholly
/// absent, each row at most once.
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn wal_fsync_enospc_outcome_unknown_p3_atomic_restart() {
    use esuyo_tsdb::Error;
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let attempted = wo_keys(5, 1, 0..3);
    {
        let (engine, state) = repl_open(&root, "wo-wal-fsync");
        engine.execute(WO_DDL).expect("create wo");
        let wal = state.wal().expect("wal");
        wal.set_fault_fsync(true);
        let err = engine
            .execute(&wo_insert_sql(5, 1, 3))
            .expect_err("WAL fsync fault must fail INSERT");
        wal.set_fault_fsync(false);
        assert!(
            matches!(&err, Error::OutcomeUnknown(_)),
            "post-logging fsync failure must be OutcomeUnknown, got {err:?}"
        );
        let (code, class) = classify_engine_error(&err).expect("classify OutcomeUnknown");
        require_fired(
            "insert-multirow",
            "cluster-leader",
            "wal-fsync-fault",
            code == "40003" && class == RetryClass::Unknown,
        );
        check_at_most_once(&observed(&engine, 5, 1), &attempted, true)
            .expect("P3 violated in poisoned process");
    }
    let (engine, _state) = repl_open(&root, "wo-wal-fsync");
    let obs = observed(&engine, 5, 1);
    check_at_most_once(&obs, &attempted, true)
        .unwrap_or_else(|m| panic!("P3 atomicity violated after restart: {m}; obs={obs:?}"));
    eprintln!("WAL_FSYNC_OUTCOME rows_after_restart={}", obs.len());
}

/// P1/P3 for DELETE: fault before the WAL marker deletes nothing
/// (retry then deletes exactly the target set); fault after the
/// marker replays the whole delete on restart, survivors exact.
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn delete_faults_before_and_after_log_p1_p3() {
    use esuyo_tsdb::{
        delete_fault_checkpoint_disarm, set_delete_fault, DELETE_FAULT_AFTER_LOG,
        DELETE_FAULT_BEFORE_LOG,
    };
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, _state) = repl_open(&root, "wo-del");
        engine.execute(WO_DDL).expect("create wo");
        engine.execute(&wo_insert_sql(6, 1, 10)).expect("seed");

        set_delete_fault(DELETE_FAULT_BEFORE_LOG);
        let err = engine
            .execute("DELETE FROM wo WHERE case_id = 6 AND stmt_id = 1 AND row_id < 5")
            .expect_err("before-log fault must abort DELETE");
        delete_fault_checkpoint_disarm();
        require_fired(
            "delete",
            "cluster-leader",
            "delete-fault-before-log",
            err.to_string().contains("injected"),
        );
        assert_eq!(
            observed(&engine, 6, 1).len(),
            10,
            "P1: pre-marker DELETE removed rows: {err:?}"
        );

        engine
            .execute("DELETE FROM wo WHERE case_id = 6 AND stmt_id = 1 AND row_id < 5")
            .expect("retry DELETE after fault clears");
        assert_eq!(
            observed(&engine, 6, 1),
            wo_keys(6, 1, 5..10),
            "retry must delete exactly rows 0..5, survivors exact"
        );

        set_delete_fault(DELETE_FAULT_AFTER_LOG);
        assert!(
            engine
                .execute("DELETE FROM wo WHERE case_id = 6 AND stmt_id = 1")
                .is_err(),
            "after-log fault must abort the statement (simulated crash)"
        );
        delete_fault_checkpoint_disarm();
    }
    let (engine, _state) = repl_open(&root, "wo-del");
    assert_eq!(
        observed(&engine, 6, 1),
        Vec::<RowKey>::new(),
        "post-marker DELETE must replay whole on restart; survivors must be empty"
    );
    require_fired("delete", "cluster-leader", "delete-fault-after-log", true);
}

/// P3 for UPDATE: counter shows exactly one apply after restart,
/// pre-marker nothing, post-journal whole statement.
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn update_fault_crash_points_counter_p3() {
    use esuyo_tsdb::{
        set_update_fault, update_fault_checkpoint_disarm, Engine, UPDATE_FAULT_AFTER_JOURNAL,
        UPDATE_FAULT_AFTER_STAGING,
    };
    let _g = fault_lock();
    for (point, expect_cnt, label) in [
        (UPDATE_FAULT_AFTER_STAGING, 0i64, "after-staging"),
        (UPDATE_FAULT_AFTER_JOURNAL, 1i64, "after-journal"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let engine = Engine::open(dir.path()).expect("open");
            engine.execute(WO_DDL).expect("create wo");
            engine.execute(&wo_insert_sql(7, 1, 4)).expect("seed");
            set_update_fault(point);
            assert!(
                engine
                    .execute("UPDATE wo SET cnt = cnt + 1 WHERE case_id = 7 AND stmt_id = 1 AND row_id < 3")
                    .is_err(),
                "fault {label} must abort UPDATE"
            );
            update_fault_checkpoint_disarm();
        }
        let engine = Engine::open(dir.path()).expect("reopen");
        let obs = observed_cnt(&engine, 7, 1);
        for r in 0..3 {
            check_counter(&obs, (7, 1, r), expect_cnt)
                .unwrap_or_else(|m| panic!("{m}; fault={label} obs={obs:?}"));
        }
        check_counter(&obs, (7, 1, 3), 0).expect("unmatched row must stay 0");
        require_fired("update", "single", &format!("update-fault-{label}"), true);
    }
}

/// P1 for DDL: an ALTER fault before the flip leaves the old schema
/// and every row; the retry then applies exactly once.
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn alter_fault_pre_flip_p1_then_retry() {
    use esuyo_tsdb::{set_alter_fault, Engine, ALTER_FAULT_PRE_FLIP};
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine.execute(WO_DDL).expect("create wo");
    engine.execute(&wo_insert_sql(8, 1, 3)).expect("seed");
    set_alter_fault(ALTER_FAULT_PRE_FLIP);
    let res = engine.execute("ALTER TABLE wo ADD COLUMN extra LONG DEFAULT 7");
    set_alter_fault(0);
    assert!(res.is_err(), "pre-flip fault must abort ALTER, got {res:?}");
    require_fired("ddl-alter", "single", "alter-fault-pre-flip", true);
    assert!(
        engine.execute("SELECT extra FROM wo").is_err(),
        "P1: failed ALTER took effect"
    );
    assert_eq!(
        observed(&engine, 8, 1).len(),
        3,
        "failed ALTER changed rows"
    );
    engine
        .execute("ALTER TABLE wo ADD COLUMN extra LONG DEFAULT 7")
        .expect("retry ALTER");
    let rows = engine_rows(
        &engine,
        "SELECT extra FROM wo WHERE case_id = 8 ORDER BY row_id",
    );
    assert_eq!(rows.len(), 3);
    for r in &rows {
        assert_eq!(
            r[0],
            esuyo_tsdb::Value::Long(7),
            "retried ALTER must fill default"
        );
    }
}

/// Run `sql` on a spawned thread with `pause_at` armed on the
/// per-row pause hook (#689 round 2): wait until the statement parks
/// with exactly `pause_at` applied, cancel its token, then release
/// it. Returns the statement error (the cancel must produce one).
#[cfg(all(feature = "server", feature = "fault-inject"))]
fn run_paused_cancel(
    engine: std::sync::Arc<esuyo_tsdb::Engine>,
    sql: &str,
    pause_at: u64,
    arm: fn(u64),
    reached: fn() -> bool,
    release: fn(),
) -> esuyo_tsdb::Error {
    use esuyo_tsdb::CancelToken;
    let token = std::sync::Arc::new(CancelToken::new());
    let thread_token = std::sync::Arc::clone(&token);
    let sql_owned = sql.to_string();
    arm(pause_at);
    let handle = std::thread::spawn(move || engine.execute_with_cancel(&sql_owned, thread_token));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !reached() {
        if std::time::Instant::now() >= deadline {
            release();
            let _ = handle.join();
            panic!("per-row pause at {pause_at} never reached for: {sql}");
        }
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    token.cancel();
    std::thread::sleep(std::time::Duration::from_millis(20));
    release();
    match handle.join().expect("statement thread panicked") {
        Err(e) => e,
        Ok(r) => panic!("paused-cancelled statement must fail, got {r:?}"),
    }
}

#[cfg(all(feature = "server", feature = "fault-inject"))]
fn count_long(engine: &esuyo_tsdb::Engine, sql: &str) -> i64 {
    let rows = engine_rows(engine, sql);
    match rows.first().and_then(|r| r.first()) {
        Some(esuyo_tsdb::Value::Long(n)) => *n,
        other => panic!("count query {sql:?} bad shape: {other:?}"),
    }
}

/// #688 F5 deterministic: UPDATE … FROM commits per row; a cancel
/// after 3 applied rows must surface 40003 (unknown), never the
/// retry-safe 57014, and exactly those 3 rows keep cnt=1.
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn update_from_cancel_after_applied_is_40003() {
    use esuyo_tsdb::Engine;
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = std::sync::Arc::new(Engine::open(dir.path()).expect("open"));
    engine
        .execute("CREATE TABLE t40 (id LONG PRIMARY KEY, v LONG)")
        .expect("create t");
    engine
        .execute("CREATE TABLE s40 (id LONG, nv LONG)")
        .expect("create s");
    let tv: Vec<String> = (1..=10).map(|i| format!("({i},0)")).collect();
    let sv: Vec<String> = (1..=10).map(|i| format!("({i},{})", i * 100)).collect();
    engine
        .execute(&format!("INSERT INTO t40 VALUES {}", tv.join(", ")))
        .expect("seed t");
    engine
        .execute(&format!("INSERT INTO s40 VALUES {}", sv.join(", ")))
        .expect("seed s");
    let err = run_paused_cancel(
        std::sync::Arc::clone(&engine),
        "UPDATE t40 SET v = s40.nv FROM s40 WHERE s40.id = t40.id",
        3,
        esuyo_tsdb::arm_update_from_pause_after,
        esuyo_tsdb::update_from_pause_reached,
        esuyo_tsdb::release_update_from_pause,
    );
    let (code, class) = classify_engine_error(&err).expect("classify UPDATE FROM cancel");
    let applied = count_long(&engine, "SELECT count(*) FROM t40 WHERE v = id * 100");
    eprintln!("UPDATE_FROM_CANCEL code={code} class={class:?} applied={applied} err={err:?}");
    require_fired(
        "update-from",
        "single",
        "per-row-pause-cancel-after-3",
        applied == 3 && code == "40003" && class == RetryClass::Unknown,
    );
    assert_eq!(applied, 3, "exactly the 3 pre-cancel rows may be applied");
}

/// #688 F5 deterministic: DELETE … USING, same shape — cancel after
/// 3 deleted rows is 40003, and exactly 7 rows remain.
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn delete_using_cancel_after_applied_is_40003() {
    use esuyo_tsdb::Engine;
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = std::sync::Arc::new(Engine::open(dir.path()).expect("open"));
    engine
        .execute("CREATE TABLE t41 (id LONG PRIMARY KEY, v LONG)")
        .expect("create t");
    engine
        .execute("CREATE TABLE s41 (id LONG)")
        .expect("create s");
    let tv: Vec<String> = (1..=10).map(|i| format!("({i},0)")).collect();
    let sv: Vec<String> = (1..=10).map(|i| format!("({i})")).collect();
    engine
        .execute(&format!("INSERT INTO t41 VALUES {}", tv.join(", ")))
        .expect("seed t");
    engine
        .execute(&format!("INSERT INTO s41 VALUES {}", sv.join(", ")))
        .expect("seed s");
    let err = run_paused_cancel(
        std::sync::Arc::clone(&engine),
        "DELETE FROM t41 USING s41 WHERE s41.id = t41.id",
        3,
        esuyo_tsdb::arm_delete_using_pause_after,
        esuyo_tsdb::delete_using_pause_reached,
        esuyo_tsdb::release_delete_using_pause,
    );
    let (code, class) = classify_engine_error(&err).expect("classify DELETE USING cancel");
    let remaining = count_long(&engine, "SELECT count(*) FROM t41");
    eprintln!("DELETE_USING_CANCEL code={code} class={class:?} remaining={remaining} err={err:?}");
    require_fired(
        "delete-using",
        "single",
        "per-row-pause-cancel-after-3",
        remaining == 7 && code == "40003" && class == RetryClass::Unknown,
    );
    assert_eq!(remaining, 7, "exactly the 3 pre-cancel deletions may stand");
}

/// #688 F5 deterministic (same shape): standalone ON CONFLICT DO
/// UPDATE applies per row; cancel after 3 conflict updates is
/// 40003, with exactly those 3 rows updated. (10 rows stays under
/// the coalesced-batch threshold, so the per-row path runs.)
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn on_conflict_do_update_cancel_after_applied_is_40003() {
    use esuyo_tsdb::Engine;
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = std::sync::Arc::new(Engine::open(dir.path()).expect("open"));
    engine
        .execute("CREATE TABLE t42 (id LONG PRIMARY KEY, v LONG)")
        .expect("create t");
    let seed: Vec<String> = (1..=10).map(|i| format!("({i},0)")).collect();
    engine
        .execute(&format!("INSERT INTO t42 VALUES {}", seed.join(", ")))
        .expect("seed");
    let vals: Vec<String> = (1..=10).map(|i| format!("({i},100)")).collect();
    let sql = format!(
        "INSERT INTO t42 VALUES {} ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        vals.join(", ")
    );
    let err = run_paused_cancel(
        std::sync::Arc::clone(&engine),
        &sql,
        3,
        esuyo_tsdb::arm_on_conflict_pause_after,
        esuyo_tsdb::on_conflict_pause_reached,
        esuyo_tsdb::release_on_conflict_pause,
    );
    let (code, class) = classify_engine_error(&err).expect("classify ON CONFLICT cancel");
    let updated = count_long(&engine, "SELECT count(*) FROM t42 WHERE v = 100");
    eprintln!("ON_CONFLICT_CANCEL code={code} class={class:?} updated={updated} err={err:?}");
    require_fired(
        "insert-on-conflict-do-update",
        "single",
        "per-row-pause-cancel-after-3",
        updated == 3 && code == "40003" && class == RetryClass::Unknown,
    );
    assert_eq!(updated, 3, "exactly the 3 pre-cancel updates may stand");
}

/// #688 F5 deterministic (same shape): multi-table TRUNCATE applies
/// per table; cancel before the second table is 40003, the first
/// table stays truncated and the rest are intact.
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[test]
fn truncate_multi_cancel_after_first_table_is_40003() {
    use esuyo_tsdb::Engine;
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = std::sync::Arc::new(Engine::open(dir.path()).expect("open"));
    for t in ["t43a", "t43b", "t43c"] {
        engine
            .execute(&format!("CREATE TABLE {t} (id LONG)"))
            .expect("create");
        engine
            .execute(&format!("INSERT INTO {t} VALUES (1), (2), (3)"))
            .expect("seed");
    }
    // Pause at done==1: first table truncated, parked before second.
    let err = run_paused_cancel(
        std::sync::Arc::clone(&engine),
        "TRUNCATE TABLE t43a, t43b, t43c",
        1,
        esuyo_tsdb::arm_truncate_pause_after,
        esuyo_tsdb::truncate_pause_reached,
        esuyo_tsdb::release_truncate_pause,
    );
    let (code, class) = classify_engine_error(&err).expect("classify TRUNCATE cancel");
    let a = count_long(&engine, "SELECT count(*) FROM t43a");
    let b = count_long(&engine, "SELECT count(*) FROM t43b");
    let c = count_long(&engine, "SELECT count(*) FROM t43c");
    eprintln!("TRUNCATE_CANCEL code={code} class={class:?} a={a} b={b} c={c} err={err:?}");
    require_fired(
        "truncate-multi",
        "single",
        "per-row-pause-cancel-after-first-table",
        a == 0 && b == 3 && c == 3 && code == "40003" && class == RetryClass::Unknown,
    );
}

// ---------------------------------------------------------------------
// pgwire-hosted cases (COPY, explicit transactions, task panic).
// ---------------------------------------------------------------------

#[cfg(feature = "server")]
mod wire {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
    use esuyo_tsdb::Engine;
    use tokio_postgres::{Client, Config, NoTls};

    pub(super) async fn start_wo_server(
        root: &std::path::Path,
    ) -> (SocketAddr, ServerHandle, Arc<Engine>) {
        let engine = Arc::new(Engine::open(root).expect("open engine"));
        engine.execute(WO_DDL).expect("create wo");
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            copy_chunk_rows: 100_000,
            ..Default::default()
        };
        let server = start(engine.clone(), cfg).await.expect("start pg");
        (server.local_addr(), server, engine)
    }

    pub(super) async fn connect(addr: SocketAddr) -> Client {
        let mut cfg = Config::new();
        cfg.host("127.0.0.1")
            .port(addr.port())
            .user("esuyo")
            .dbname("esuyo");
        let (client, connection) = cfg.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }

    pub(super) fn err_code(e: &tokio_postgres::Error) -> String {
        e.as_db_error()
            .map(|d| d.code().code().to_string())
            .unwrap_or_else(|| format!("no-db-error: {e}"))
    }

    pub(super) fn err_msg(e: &tokio_postgres::Error) -> String {
        e.as_db_error()
            .map(|d| d.message().to_string())
            .unwrap_or_else(|| e.to_string())
    }

    #[cfg(feature = "fault-inject")]
    async fn copy_in_wo(client: &Client, payload: &[u8]) -> Result<u64, tokio_postgres::Error> {
        use futures::SinkExt;
        let stmt = client.prepare("COPY wo FROM STDIN").await?;
        let sink = client.copy_in(&stmt).await?;
        tokio::pin!(sink);
        sink.as_mut()
            .send(bytes::Bytes::copy_from_slice(payload))
            .await?;
        sink.as_mut().finish().await
    }

    /// P3 (+retry): a COPY faulted mid-merge lands zero rows; the
    /// identical retry lands exactly once, also after restart.
    #[cfg(feature = "fault-inject")]
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn copy_mid_merge_fault_atomic_p3_then_retry() {
        use esuyo_tsdb::{set_tx_fault, TX_FAULT_MID_MERGE_COLUMN};
        let _g = fault_lock();
        set_tx_fault(0);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (addr, server, engine) = start_wo_server(&root).await;
        let client = connect(addr).await;
        client
            .simple_query("INSERT INTO wo VALUES ('2026-12-11 09:00:00', 'SEED', 0, 0, 0, 0)")
            .await
            .expect("seed");

        let payload: &[u8] = b"2026-12-11 10:00:00\tS1\t9\t1\t0\t0\n2026-12-11 10:00:01\tS2\t9\t1\t1\t0\n2026-12-11 10:00:02\tS3\t9\t1\t2\t0\n";
        set_tx_fault(TX_FAULT_MID_MERGE_COLUMN);
        let err = copy_in_wo(&client, payload)
            .await
            .expect_err("COPY must fail on injected fault");
        set_tx_fault(0);
        require_fired("copy-stdin", "single", "tx-fault-mid-merge-column", true);
        eprintln!(
            "COPY_FAULT_ERROR code={} msg={}",
            err_code(&err),
            err_msg(&err)
        );
        check_no_effect(&observed(&engine, 9, 1), 9, 1)
            .expect("atomic COPY fault left rows behind");

        copy_in_wo(&client, payload)
            .await
            .expect("COPY retry after fault clears");
        check_exactly_once(&observed(&engine, 9, 1), &wo_keys(9, 1, 0..3))
            .expect("retried COPY must land exactly once");

        drop(client);
        server.shutdown().await;
        drop(engine);
        let engine = Engine::open(&root).expect("reopen");
        check_exactly_once(&observed(&engine, 9, 1), &wo_keys(9, 1, 0..3))
            .expect("restart must keep exactly the retried COPY");
    }

    /// P2/P1: explicit COMMIT acked rows exist exactly once; a
    /// rolled-back block leaves nothing. Multi-statement simple
    /// query: both statements acked, both exactly once.
    #[tokio::test]
    async fn explicit_tx_commit_and_rollback_p2_p1() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (addr, server, engine) = start_wo_server(dir.path()).await;
        let client = connect(addr).await;

        client.simple_query("BEGIN").await.expect("begin");
        client
            .simple_query(&wo_insert_sql(11, 1, 3))
            .await
            .expect("insert in tx");
        client.simple_query("COMMIT").await.expect("commit");
        check_exactly_once(&observed(&engine, 11, 1), &wo_keys(11, 1, 0..3))
            .expect("committed rows must exist exactly once");
        matrix("insert-explicit-tx-commit", "single", "none", true);

        client.simple_query("BEGIN").await.expect("begin2");
        client
            .simple_query(&wo_insert_sql(12, 1, 3))
            .await
            .expect("insert in tx2");
        client.simple_query("ROLLBACK").await.expect("rollback");
        check_no_effect(&observed(&engine, 12, 1), 12, 1).expect("rolled-back rows must not exist");
        matrix("insert-explicit-tx-rollback", "single", "none", true);

        // Multi-statement simple query (one request, two statements).
        client
            .simple_query(&format!(
                "{}; {}",
                wo_insert_sql(13, 1, 2),
                wo_insert_sql(13, 2, 2)
            ))
            .await
            .expect("multi-statement simple query");
        check_exactly_once(&observed(&engine, 13, 1), &wo_keys(13, 1, 0..2))
            .expect("stmt1 exactly once");
        check_exactly_once(&observed(&engine, 13, 2), &wo_keys(13, 2, 0..2))
            .expect("stmt2 exactly once");
        matrix("insert-multi-statement", "single", "none", true);

        // Acked INSERT ... SELECT.
        client
            .simple_query(
                "INSERT INTO wo SELECT ts, sym, 14, 1, row_id, cnt FROM wo WHERE case_id = 11",
            )
            .await
            .expect("insert-select");
        check_exactly_once(&observed(&engine, 14, 1), &wo_keys(14, 1, 0..3))
            .expect("insert-select acked rows exactly once");
        matrix("insert-select", "single", "none", true);

        drop(client);
        server.shutdown().await;
    }

    /// P3: an engine task panic after the write body ran (the F1/F2
    /// shape from the #688 review: implicit/explicit COMMIT and COPY
    /// finish panics) must never surface as a retry-safe code, and
    /// the effect is applied at most once.
    #[cfg(feature = "fault-inject")]
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn engine_task_panic_after_write_p3_unknown() {
        let _g = fault_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (addr, server, engine) = start_wo_server(dir.path()).await;
        let client = connect(addr).await;

        esuyo_tsdb::pg::set_engine_task_panic_after_once();
        let err = client
            .simple_query(&wo_insert_sql(15, 1, 1))
            .await
            .expect_err("panicked engine task must surface an error");
        let (code, msg) = (err_code(&err), err_msg(&err));
        let class = classify_wire(&code, &msg).expect("panic code must be classified");
        require_fired(
            "insert-single",
            "single",
            "engine-task-panic-after",
            class != RetryClass::RetrySafe,
        );
        eprintln!("TASK_PANIC_INSERT code={code} class={class:?} msg={msg}");
        check_at_most_once(&observed(&engine, 15, 1), &[(15, 1, 0)], false)
            .expect("P3: panicked INSERT applied a row more than once");

        // COMMIT arm: staged row + panicked publish task.
        client.simple_query("BEGIN").await.expect("begin");
        client
            .simple_query(&wo_insert_sql(16, 1, 2))
            .await
            .expect("insert in tx");
        esuyo_tsdb::pg::set_engine_task_panic_after_once();
        let err = client
            .simple_query("COMMIT")
            .await
            .expect_err("panicked COMMIT task must surface an error");
        let (code, msg) = (err_code(&err), err_msg(&err));
        let class = classify_wire(&code, &msg).expect("COMMIT panic code must be classified");
        require_fired(
            "explicit-tx-commit",
            "single",
            "engine-task-panic-after",
            class != RetryClass::RetrySafe,
        );
        eprintln!("TASK_PANIC_COMMIT code={code} class={class:?} msg={msg}");
        check_at_most_once(&observed(&engine, 16, 1), &wo_keys(16, 1, 0..2), true)
            .expect("P3: panicked COMMIT half-applied or duplicated");

        drop(client);
        server.shutdown().await;
    }

    /// P1 shape for the panic-before hook: task dies before the body,
    /// nothing applied, code never retry-safe.
    #[cfg(feature = "fault-inject")]
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn engine_task_panic_before_write_p3() {
        let _g = fault_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (addr, server, engine) = start_wo_server(dir.path()).await;
        let client = connect(addr).await;
        esuyo_tsdb::pg::set_engine_task_panic_before_once();
        let err = client
            .simple_query(&wo_insert_sql(17, 1, 2))
            .await
            .expect_err("panicked engine task must surface an error");
        let (code, msg) = (err_code(&err), err_msg(&err));
        let class = classify_wire(&code, &msg).expect("panic code must be classified");
        require_fired(
            "insert-multirow",
            "single",
            "engine-task-panic-before",
            class != RetryClass::RetrySafe,
        );
        check_no_effect(&observed(&engine, 17, 1), 17, 1)
            .expect("panic-before body must apply nothing");
        drop(client);
        server.shutdown().await;
        let _ = Duration::from_millis(1);
    }

    /// #688 F2 deterministic: a panic after the COPY finish body
    /// (rows already committed by `finish`) must surface 40003 on
    /// COPY DONE — never a retry-safe code inviting a re-copy.
    #[cfg(feature = "fault-inject")]
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn copy_finish_panic_is_40003_p3() {
        let _g = fault_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (addr, server, engine) = start_wo_server(dir.path()).await;
        let client = connect(addr).await;
        let payload: &[u8] = b"2026-12-11 10:00:00\tS1\t18\t1\t0\t0\n2026-12-11 10:00:01\tS2\t18\t1\t1\t0\n2026-12-11 10:00:02\tS3\t18\t1\t2\t0\n";
        esuyo_tsdb::pg::arm_copy_finish_panic_after_once();
        let err = copy_in_wo(&client, payload)
            .await
            .expect_err("panicked COPY finish must surface an error");
        let (code, msg) = (err_code(&err), err_msg(&err));
        let class = classify_wire(&code, &msg).expect("COPY finish panic code must be classified");
        eprintln!("COPY_FINISH_PANIC code={code} class={class:?} msg={msg}");
        require_fired(
            "copy-stdin",
            "single",
            "copy-finish-panic-after",
            code == "40003" && class == RetryClass::Unknown,
        );
        check_at_most_once(&observed(&engine, 18, 1), &wo_keys(18, 1, 0..3), false)
            .expect("P3: panicked COPY finish applied a row more than once");
        drop(client);
        server.shutdown().await;
    }

    /// #688 F1 deterministic: a panic after the implicit COMMIT
    /// publish body must surface 40003 (the publish may have
    /// landed), never a retry-safe code. The query is a
    /// multi-statement simple Query on purpose: only a multi-piece
    /// implicit segment reaches `implicit_tx_commit` at end of
    /// string (query.rs guards it with `multi`); a single-statement
    /// query never spawns that publish task.
    #[cfg(feature = "fault-inject")]
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn implicit_commit_panic_is_40003_p3() {
        let _g = fault_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (addr, server, engine) = start_wo_server(dir.path()).await;
        let client = connect(addr).await;
        esuyo_tsdb::pg::arm_implicit_commit_panic_after_once();
        let sql = format!("{}; {}", wo_insert_sql(19, 1, 2), wo_insert_sql(19, 2, 1));
        let err = client
            .simple_query(&sql)
            .await
            .expect_err("panicked implicit COMMIT must surface an error");
        let (code, msg) = (err_code(&err), err_msg(&err));
        let class =
            classify_wire(&code, &msg).expect("implicit COMMIT panic code must be classified");
        eprintln!("IMPLICIT_COMMIT_PANIC code={code} class={class:?} msg={msg}");
        require_fired(
            "insert-multirow",
            "single",
            "implicit-commit-panic-after",
            code == "40003" && class == RetryClass::Unknown,
        );
        check_at_most_once(&observed(&engine, 19, 1), &wo_keys(19, 1, 0..2), true)
            .expect("P3: panicked implicit COMMIT half-applied or duplicated");
        check_at_most_once(&observed(&engine, 19, 2), &wo_keys(19, 2, 0..1), true)
            .expect("P3: second statement of panicked implicit segment half-applied");
        drop(client);
        server.shutdown().await;
    }

    /// COPY FROM file (#688 F2 shape): acked load lands exactly
    /// once; a data error applies nothing (atomic); a panic after
    /// the load body surfaces 40003 with at-most-once effect.
    #[cfg(feature = "fault-inject")]
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn copy_from_file_acked_error_atomic_and_panic_40003() {
        let _g = fault_lock();
        let dir = tempfile::tempdir().expect("data tempdir");
        let copy_dir = tempfile::tempdir().expect("copy tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("open engine"));
        engine.execute(WO_DDL).expect("create wo");
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            copy_dir: Some(copy_dir.path().to_path_buf()),
            copy_file_max_bytes: 1 << 20,
            ..Default::default()
        };
        let server = start(engine.clone(), cfg).await.expect("start pg");
        let addr = server.local_addr();
        let client = connect(addr).await;
        let lit = |name: &str| {
            format!(
                "'{}'",
                copy_dir
                    .path()
                    .join(name)
                    .to_string_lossy()
                    .replace('\'', "''")
            )
        };

        // Acked: exactly once.
        std::fs::write(
            copy_dir.path().join("wo20.txt"),
            b"2026-12-11 10:00:00\tS1\t20\t1\t0\t0\n2026-12-11 10:00:01\tS2\t20\t1\t1\t0\n2026-12-11 10:00:02\tS3\t20\t1\t2\t0\n",
        )
        .expect("write good file");
        client
            .simple_query(&format!("COPY wo FROM {}", lit("wo20.txt")))
            .await
            .expect("COPY FROM file acked");
        check_exactly_once(&observed(&engine, 20, 1), &wo_keys(20, 1, 0..3))
            .expect("acked COPY FROM file must land exactly once");
        matrix("copy-from-file", "single", "none", true);

        // Data error: atomic, nothing applied, not-retry-safe class.
        std::fs::write(
            copy_dir.path().join("wo21.txt"),
            b"2026-12-11 10:00:00\tS1\t21\t1\t0\t0\n2026-12-11 10:00:01\tS2\t21\t1\t1\tnotlong\n",
        )
        .expect("write bad file");
        let err = client
            .simple_query(&format!("COPY wo FROM {}", lit("wo21.txt")))
            .await
            .expect_err("COPY FROM file with bad row must fail");
        let (code, msg) = (err_code(&err), err_msg(&err));
        let class = classify_wire(&code, &msg).expect("COPY FROM file error must be classified");
        eprintln!("COPY_FROM_FILE_ERROR code={code} class={class:?} msg={msg}");
        check_no_effect(&observed(&engine, 21, 1), 21, 1)
            .expect("errored COPY FROM file must apply nothing (atomic)");
        require_fired(
            "copy-from-file",
            "single",
            "data-error-atomic",
            class == RetryClass::NotRetrySafe,
        );

        // Panic after the load body: 40003, at most once.
        std::fs::write(
            copy_dir.path().join("wo22.txt"),
            b"2026-12-11 10:00:00\tS1\t22\t1\t0\t0\n2026-12-11 10:00:01\tS2\t22\t1\t1\t0\n",
        )
        .expect("write panic file");
        esuyo_tsdb::pg::arm_copy_from_file_panic_after_once();
        let err = client
            .simple_query(&format!("COPY wo FROM {}", lit("wo22.txt")))
            .await
            .expect_err("panicked COPY FROM file must surface an error");
        let (code, msg) = (err_code(&err), err_msg(&err));
        let class =
            classify_wire(&code, &msg).expect("COPY FROM file panic code must be classified");
        eprintln!("COPY_FROM_FILE_PANIC code={code} class={class:?} msg={msg}");
        require_fired(
            "copy-from-file",
            "single",
            "copy-from-file-panic-after",
            code == "40003" && class == RetryClass::Unknown,
        );
        check_at_most_once(&observed(&engine, 22, 1), &wo_keys(22, 1, 0..2), false)
            .expect("P3: panicked COPY FROM file applied a row more than once");

        drop(client);
        server.shutdown().await;
    }

    /// Extended-protocol transaction accounting (#688 shapes on the
    /// extended route): BEGIN/INSERT/COMMIT all extended ack rows
    /// exactly once; extended ROLLBACK leaves nothing; an extended
    /// COMMIT whose publish task panics surfaces 40003, at most once.
    #[cfg(feature = "fault-inject")]
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn extended_tx_commit_rollback_and_commit_panic() {
        let _g = fault_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (addr, server, engine) = start_wo_server(dir.path()).await;
        let client = connect(addr).await;
        async fn run_insert(
            client: &Client,
            case: i64,
            row: i64,
        ) -> Result<u64, tokio_postgres::Error> {
            let sql = "INSERT INTO wo VALUES (CAST($1::text AS timestamp), $2, CAST($3::text AS int8), CAST($4::text AS int8), CAST($5::text AS int8), CAST($6::text AS int8))";
            let ts = "2026-12-11 10:00:00".to_string();
            let sym = "SX".to_string();
            let c = case.to_string();
            let st = "1".to_string();
            let r = row.to_string();
            let cnt = "0".to_string();
            client.execute(sql, &[&ts, &sym, &c, &st, &r, &cnt]).await
        }

        // Extended BEGIN/INSERT/COMMIT: acked exactly once.
        client.execute("BEGIN", &[]).await.expect("extended BEGIN");
        for r in 0..2 {
            run_insert(&client, 23, r)
                .await
                .expect("extended INSERT in tx");
        }
        client
            .execute("COMMIT", &[])
            .await
            .expect("extended COMMIT");
        check_exactly_once(&observed(&engine, 23, 1), &wo_keys(23, 1, 0..2))
            .expect("extended COMMIT rows must exist exactly once");
        matrix("insert-explicit-tx-commit", "single-extended", "none", true);

        // Extended BEGIN/INSERT/ROLLBACK: nothing.
        client
            .execute("BEGIN", &[])
            .await
            .expect("extended BEGIN 2");
        for r in 0..2 {
            run_insert(&client, 24, r)
                .await
                .expect("extended INSERT in tx 2");
        }
        client
            .execute("ROLLBACK", &[])
            .await
            .expect("extended ROLLBACK");
        check_no_effect(&observed(&engine, 24, 1), 24, 1)
            .expect("extended ROLLBACK must leave nothing");
        matrix(
            "insert-explicit-tx-rollback",
            "single-extended",
            "none",
            true,
        );

        // Extended COMMIT panic after publish: 40003, at most once.
        client
            .execute("BEGIN", &[])
            .await
            .expect("extended BEGIN 3");
        for r in 0..2 {
            run_insert(&client, 25, r)
                .await
                .expect("extended INSERT in tx 3");
        }
        esuyo_tsdb::pg::set_engine_task_panic_after_once();
        let err = client
            .execute("COMMIT", &[])
            .await
            .expect_err("panicked extended COMMIT must surface an error");
        let (code, msg) = (err_code(&err), err_msg(&err));
        let class =
            classify_wire(&code, &msg).expect("extended COMMIT panic code must be classified");
        eprintln!("EXTENDED_COMMIT_PANIC code={code} class={class:?} msg={msg}");
        require_fired(
            "explicit-tx-commit",
            "single-extended",
            "engine-task-panic-after",
            code == "40003" && class == RetryClass::Unknown,
        );
        check_at_most_once(&observed(&engine, 25, 1), &wo_keys(25, 1, 0..2), true)
            .expect("P3: panicked extended COMMIT half-applied or duplicated");

        drop(client);
        server.shutdown().await;
    }
}

// ---------------------------------------------------------------------
// Raw-pgwire pipelined INSERT cases (chunk-boundary sizes, the
// deterministic bad-param prefix, and the #688 57014 sweep).
// ---------------------------------------------------------------------

#[cfg(feature = "server")]
mod pipeline {
    use super::*;
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
    use esuyo_tsdb::Engine;

    const INSERT_SQL: &str =
        "INSERT INTO wo (ts, sym, case_id, stmt_id, row_id, cnt) VALUES ($1,$2,$3,$4,$5,$6)";

    fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(payload.len() + 5);
        out.push(kind);
        out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    fn cstr(s: &str) -> Vec<u8> {
        let mut v = s.as_bytes().to_vec();
        v.push(0);
        v
    }

    fn startup_packet(user: &str, database: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&196_608i32.to_be_bytes());
        body.extend_from_slice(&cstr("user"));
        body.extend_from_slice(&cstr(user));
        body.extend_from_slice(&cstr("database"));
        body.extend_from_slice(&cstr(database));
        body.push(0);
        let mut out = Vec::new();
        out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(&body);
        out
    }

    async fn read_backend_msg(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
        let mut header = [0u8; 5];
        match tokio::time::timeout(Duration::from_secs(60), stream.read_exact(&mut header)).await {
            Ok(Ok(_)) => {}
            _ => return None,
        }
        let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
        if !(4..=64 * 1024 * 1024).contains(&len) {
            return None;
        }
        let mut payload = vec![0u8; (len - 4) as usize];
        match tokio::time::timeout(Duration::from_secs(60), stream.read_exact(&mut payload)).await {
            Ok(Ok(_)) => Some((header[0], payload)),
            _ => None,
        }
    }

    async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
        let mut msgs = Vec::new();
        loop {
            match read_backend_msg(stream).await {
                Some((kind, payload)) => {
                    let done = kind == b'Z';
                    msgs.push((kind, payload));
                    if done {
                        return msgs;
                    }
                }
                None => panic!(
                    "connection closed before ReadyForQuery; got {} msgs",
                    msgs.len()
                ),
            }
        }
    }

    fn parse_fields(payload: &[u8]) -> HashMap<u8, String> {
        let mut fields = HashMap::new();
        let mut i = 0usize;
        while i < payload.len() && payload[i] != 0 {
            let tag = payload[i];
            i += 1;
            let start = i;
            while i < payload.len() && payload[i] != 0 {
                i += 1;
            }
            fields.insert(
                tag,
                String::from_utf8_lossy(&payload[start..i]).into_owned(),
            );
            i += 1; // skip the field's NUL terminator
        }
        fields
    }

    fn error_info(msgs: &[(u8, Vec<u8>)]) -> Option<(String, String)> {
        msgs.iter()
            .find(|(kind, _)| *kind == b'E')
            .map(|(_, payload)| {
                let f = parse_fields(payload);
                (
                    f.get(&b'C').cloned().unwrap_or_default(),
                    f.get(&b'M').cloned().unwrap_or_default(),
                )
            })
    }

    async fn raw_connect(addr: SocketAddr) -> TcpStream {
        raw_connect_with_key(addr).await.0
    }

    /// Connect and also return the BackendKeyData (pid, secret) from
    /// the startup batch, for a real CancelRequest packet.
    async fn raw_connect_with_key(addr: SocketAddr) -> (TcpStream, i32, i32) {
        let mut stream = TcpStream::connect(addr).await.expect("raw connect");
        stream
            .write_all(&startup_packet("esuyo", "esuyo"))
            .await
            .expect("write startup");
        let msgs = read_until_ready(&mut stream).await;
        assert!(error_info(&msgs).is_none(), "startup failed: {msgs:?}");
        let key = msgs
            .iter()
            .find(|(kind, _)| *kind == b'K')
            .map(|(_, p)| {
                (
                    i32::from_be_bytes(p[0..4].try_into().unwrap()),
                    i32::from_be_bytes(p[4..8].try_into().unwrap()),
                )
            })
            .expect("BackendKeyData in startup messages");
        (stream, key.0, key.1)
    }

    /// Send a real CancelRequest packet (length, code 80877102, pid,
    /// secret — no type byte) on a fresh connection.
    async fn send_cancel_request(addr: SocketAddr, pid: i32, secret: i32) {
        let mut cancel = TcpStream::connect(addr).await.expect("cancel connect");
        let mut pkt = Vec::new();
        pkt.extend_from_slice(&16i32.to_be_bytes());
        pkt.extend_from_slice(&80877102i32.to_be_bytes());
        pkt.extend_from_slice(&pid.to_be_bytes());
        pkt.extend_from_slice(&secret.to_be_bytes());
        cancel.write_all(&pkt).await.expect("write cancel");
    }

    fn parse_frame(stmt: &str, sql: &str) -> Vec<u8> {
        let mut p = cstr(stmt);
        p.extend_from_slice(&cstr(sql));
        p.extend_from_slice(&0i16.to_be_bytes());
        frame(b'P', &p)
    }

    /// One Bind+Execute pair (unnamed portal, named statement `ins`,
    /// text params) for row `row_id` of (case, stmt); `cnt` is the raw
    /// text so a bad-parameter case can inject a non-number.
    fn insert_pair(case: i64, stmt: i64, row_id: i64, cnt: &str) -> Vec<u8> {
        let params: [&[u8]; 6] = [
            b"2026-12-11 10:00:00",
            b"SX",
            case.to_string().leak().as_bytes(),
            stmt.to_string().leak().as_bytes(),
            row_id.to_string().leak().as_bytes(),
            cnt.as_bytes(),
        ];
        let mut p = cstr("");
        p.extend_from_slice(&cstr("ins"));
        p.extend_from_slice(&1i16.to_be_bytes());
        p.extend_from_slice(&0i16.to_be_bytes());
        p.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in params {
            p.extend_from_slice(&(param.len() as i32).to_be_bytes());
            p.extend_from_slice(param);
        }
        p.extend_from_slice(&0i16.to_be_bytes());
        let mut w = frame(b'B', &p);
        let mut e = cstr("");
        e.extend_from_slice(&0i32.to_be_bytes());
        w.extend_from_slice(&frame(b'E', &e));
        w
    }

    async fn prepare_insert(stream: &mut TcpStream) {
        let mut blob = parse_frame("ins", INSERT_SQL);
        blob.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&blob).await.expect("write parse");
        let msgs = read_until_ready(stream).await;
        assert!(error_info(&msgs).is_none(), "parse ins failed: {msgs:?}");
    }

    /// Send `sets` Bind/Execute pairs + one Sync; return (completes, error).
    async fn run_pipeline(
        stream: &mut TcpStream,
        case: i64,
        stmt: i64,
        sets: i64,
        bad_at: Option<i64>,
    ) -> (usize, Option<(String, String)>) {
        let mut blob = Vec::new();
        for r in 0..sets {
            let cnt = if bad_at == Some(r) { "notlong" } else { "0" };
            blob.extend_from_slice(&insert_pair(case, stmt, r, cnt));
        }
        blob.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&blob).await.expect("write pipeline");
        let msgs = read_until_ready(stream).await;
        let completes = msgs.iter().filter(|(k, _)| *k == b'C').count();
        let err = error_info(&msgs);
        if let Some((code, _)) = &err {
            if code.is_empty() {
                let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
                eprintln!("PIPELINE_RAW kinds={kinds:?} msgs={msgs:?}");
            }
        }
        (completes, err)
    }

    async fn start_disk_server(root: &std::path::Path) -> (SocketAddr, ServerHandle, Arc<Engine>) {
        let engine = Arc::new(Engine::open(root).expect("open engine"));
        engine.execute(WO_DDL).expect("create wo");
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            copy_chunk_rows: 100_000,
            ..Default::default()
        };
        let server = start(engine.clone(), cfg).await.expect("start pg");
        (server.local_addr(), server, engine)
    }

    /// Serialise raw-pipeline tests against the shared insert-many
    /// pause one-shot (round 3 F5): a concurrent pipeline crossing a
    /// 32-set boundary would otherwise consume a park armed by the
    /// cancel tests.
    #[cfg(feature = "fault-inject")]
    fn pipeline_guard() -> Option<std::sync::MutexGuard<'static, ()>> {
        Some(fault_lock())
    }

    #[cfg(not(feature = "fault-inject"))]
    fn pipeline_guard() -> Option<std::sync::MutexGuard<'static, ()>> {
        None
    }

    /// P2: pipelined batches straddling the 32-set internal chunk
    /// boundary all land exactly once with one complete per set.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn pipelined_insert_sizes_straddling_chunk_boundary_p2() {
        let _g = pipeline_guard();
        let dir = tempfile::tempdir().expect("tempdir");
        let (addr, server, engine) = start_disk_server(dir.path()).await;
        let mut stream = raw_connect(addr).await;
        prepare_insert(&mut stream).await;
        for (i, sets) in [31i64, 32, 33, 64].iter().enumerate() {
            let case = 20 + i as i64;
            let (completes, err) = run_pipeline(&mut stream, case, 1, *sets, None).await;
            assert!(err.is_none(), "pipeline sets={sets} errored: {err:?}");
            assert_eq!(completes, *sets as usize, "pipeline sets={sets}: completes");
            check_exactly_once(&observed(&engine, case, 1), &wo_keys(case, 1, 0..*sets))
                .unwrap_or_else(|m| panic!("pipeline sets={sets}: {m}"));
            matrix("insert-extended-pipeline", "single", "none", true);
        }
        drop(stream);
        server.shutdown().await;
    }

    /// The deterministic prefix shape: a bad parameter at set 47 of
    /// 100 commits the acked prefix (47 completes) and fails with a
    /// not-retry-safe code — never a retry-safe one.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn pipelined_insert_bad_param_prefix_not_retry_safe() {
        let _g = pipeline_guard();
        let dir = tempfile::tempdir().expect("tempdir");
        let (addr, server, engine) = start_disk_server(dir.path()).await;
        let mut stream = raw_connect(addr).await;
        prepare_insert(&mut stream).await;
        let (completes, err) = run_pipeline(&mut stream, 30, 1, 100, Some(47)).await;
        let (code, msg) = err.expect("bad param must fail the pipeline");
        let class = classify_wire(&code, &msg).expect("bad-param code must be classified");
        require_fired(
            "insert-extended-pipeline",
            "single",
            "bad-param-at-47",
            class == RetryClass::NotRetrySafe,
        );
        eprintln!("PIPELINE_BAD_PARAM code={code} class={class:?} completes={completes} msg={msg}");
        let obs = observed(&engine, 30, 1);
        assert_eq!(
            obs.len(),
            completes,
            "committed rows must equal acked completes"
        );
        check_exactly_once(&obs, &wo_keys(30, 1, 0..completes as i64))
            .expect("acked prefix must exist exactly once, nothing beyond it");
        drop(stream);
        server.shutdown().await;
    }

    /// #688 (review F3), deterministic: a coalesced pipelined INSERT
    /// cancelled after a 512-execute prefix committed must report
    /// 512 CommandCompletes plus 40003 — never the retry-safe 57014,
    /// which would invite resending the batch and duplicating the
    /// prefix. The fault-inject pause parks the build at execute
    /// 512; the test sends a real CancelRequest packet, then
    /// releases the build (the #688 fix's own forcing point).
    #[cfg(feature = "fault-inject")]
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn pipelined_insert_cancel_after_prefix_40003_deterministic() {
        use esuyo_tsdb::{
            arm_insert_many_pause, insert_many_pause_reached, release_insert_many_pause,
        };
        let _g = fault_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (addr, server, engine) = start_disk_server(dir.path()).await;
        let (mut stream, backend_pid, backend_secret) = raw_connect_with_key(addr).await;
        prepare_insert(&mut stream).await;

        arm_insert_many_pause(512);
        let mut blob = Vec::new();
        for r in 0..1024i64 {
            blob.extend_from_slice(&insert_pair(95, 1, r, "0"));
        }
        blob.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&blob).await.expect("write pipeline");

        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !insert_many_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "insert-many pause never reached"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        send_cancel_request(addr, backend_pid, backend_secret).await;
        // Let the cancel watcher set the token before releasing, so
        // the cancel lands exactly at the 512 boundary.
        tokio::time::sleep(Duration::from_millis(100)).await;
        release_insert_many_pause();

        let msgs = read_until_ready(&mut stream).await;
        let completes = msgs.iter().filter(|(k, _)| *k == b'C').count();
        let (code, msg) = error_info(&msgs).expect("cancelled pipeline must error");
        let class = classify_wire(&code, &msg).expect("pipeline cancel code must be classified");
        eprintln!(
            "PIPELINE_CANCEL_512 completes={completes} code={code} class={class:?} msg={msg}"
        );
        require_fired(
            "insert-extended-pipeline",
            "single",
            "insert-many-pause-cancel-at-512",
            code == "40003" && class == RetryClass::Unknown,
        );
        assert_eq!(
            completes, 512,
            "512 committed executes must each report CommandComplete"
        );
        assert_eq!(
            code, "40003",
            "prefix-committed cancel must be 40003, never 57014"
        );
        let obs = observed(&engine, 95, 1);
        assert_eq!(obs.len(), 512, "exactly the acked prefix may exist");
        check_exactly_once(&obs, &wo_keys(95, 1, 0..512))
            .expect("acked prefix must exist exactly once, nothing beyond it");
        drop(stream);
        server.shutdown().await;
    }

    /// Negative control for the deterministic case above, and P1
    /// for the cancel-before-anything shape: the insert-many build
    /// parks at boundary 0 (nothing appended/committed yet), a
    /// real CancelRequest lands, and the pipeline must report the
    /// honest retry-safe 57014 with zero completes and zero rows.
    /// (Round-2 first version swept a 1ms statement_timeout over a
    /// 10-set batch; on dev-02 the batch always finished inside
    /// 1ms — 5/5 attempts completed — so the pause replaces the
    /// luck. The assertion is unchanged: 57014 means no effect.)
    #[cfg(feature = "fault-inject")]
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn pipelined_insert_cancel_before_first_execute_57014_no_effect() {
        use esuyo_tsdb::{
            arm_insert_many_pause, insert_many_pause_reached, release_insert_many_pause,
        };
        let _g = fault_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (addr, server, engine) = start_disk_server(dir.path()).await;
        let (mut stream, backend_pid, backend_secret) = raw_connect_with_key(addr).await;
        prepare_insert(&mut stream).await;

        // The checkpoint fires only at 32-set boundaries
        // (`s & 31 == 0` in the build loop), so 0 is the
        // before-the-first-execute park: nothing is appended yet.
        arm_insert_many_pause(0);
        let mut blob = Vec::new();
        for r in 0..100i64 {
            blob.extend_from_slice(&insert_pair(90, 1, r, "0"));
        }
        blob.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&blob).await.expect("write pipeline");

        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !insert_many_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "insert-many pause at 0 never reached"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        send_cancel_request(addr, backend_pid, backend_secret).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        release_insert_many_pause();

        let msgs = read_until_ready(&mut stream).await;
        let completes = msgs.iter().filter(|(k, _)| *k == b'C').count();
        let (code, msg) = error_info(&msgs).expect("cancelled pipeline must error");
        let class = classify_wire(&code, &msg).expect("pipeline cancel code must be classified");
        let rows = observed(&engine, 90, 1).len();
        eprintln!(
            "PIPELINE_CANCEL_EARLY completes={completes} code={code} class={class:?} rows={rows} msg={msg}"
        );
        require_fired(
            "insert-extended-pipeline",
            "single",
            "insert-many-pause-cancel-at-0",
            code == "57014" && class == RetryClass::RetrySafe && completes == 0 && rows == 0,
        );
        assert_eq!(
            completes, 0,
            "nothing may be acked before the first execute lands"
        );
        assert_eq!(rows, 0, "57014 must mean nothing applied (P1)");
        check_no_effect(&observed(&engine, 90, 1), 90, 1).expect("P1 violated");
        drop(stream);
        server.shutdown().await;
    }
}

// ---------------------------------------------------------------------
// Cluster + gateway quick cases (in-process nodes behind real pgwire).
// P2 acknowledged exactly once on leader and replica (P5 after
// settling), P1 replica refusal 25006, P4 retry-to-leader.
// ---------------------------------------------------------------------

#[cfg(feature = "server")]
mod cluster {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use esuyo_tsdb::gateway::{start as gw_start, GatewayConfig, GatewayHandle, NodeSpec};
    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};
    use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{AckMode, Engine, EngineOptions, ReplConfig, ReplState};
    use tokio_postgres::{Client, NoTls};

    fn repl_engine(
        root: &std::path::Path,
        role: Role,
        node: &str,
    ) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            wal_segment_bytes: 1 << 20,
            ack_mode: AckMode::Local,
            ack_timeout_ms: 400,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("state");
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        let engine = Engine::open_with_options(root, opts).expect("engine");
        (Arc::new(engine), state)
    }

    struct Node {
        _dir: tempfile::TempDir,
        engine: Arc<Engine>,
        #[allow(dead_code)]
        state: Arc<ReplState>,
        node: Option<NodeHandle>,
        pg: Option<ServerHandle>,
        pg_addr: SocketAddr,
        repl_addr: SocketAddr,
    }

    impl Node {
        fn spec(&self) -> NodeSpec {
            NodeSpec {
                pg_addr: self.pg_addr,
                repl_addr: self.repl_addr,
            }
        }
        async fn start_pg(&mut self) {
            let cfg = PgConfig {
                result_memory_limit_bytes: 0,
                listen: "127.0.0.1:0".parse().expect("listen"),
                user: "esuyo".to_string(),
                password: None,
                auth: AuthMode::Trust,
                max_connections: 50,
                idle_timeout_secs: 0,
                statement_timeout_ms: 0,
                max_message_bytes: 16 * 1024 * 1024,
                log_queries: false,
                replication: Some(Arc::clone(&self.state)),
                copy_chunk_rows: 100_000,
                ..Default::default()
            };
            let server = pg_start(Arc::clone(&self.engine), cfg)
                .await
                .expect("pg start");
            self.pg_addr = server.local_addr();
            self.pg = Some(server);
        }
    }

    struct Cluster {
        leader: Node,
        replica: Node,
        secret: Vec<u8>,
    }

    impl Cluster {
        async fn start() -> Self {
            let secret = b"write-outcomes-secret".to_vec();
            let mk = |role: Role, name: &str| {
                let dir = tempfile::tempdir().expect("tempdir");
                let (engine, state) = repl_engine(dir.path(), role, name);
                Node {
                    _dir: dir,
                    engine,
                    state,
                    node: None,
                    pg: None,
                    pg_addr: "127.0.0.1:0".parse().expect("addr"),
                    repl_addr: "127.0.0.1:0".parse().expect("addr"),
                }
            };
            let mut leader = mk(Role::Leader, "leader");
            let mut replica = mk(Role::Replica, "replica");

            let leader_node = start_node(
                Arc::clone(&leader.engine),
                Arc::clone(&leader.state),
                NodeConfig {
                    allow_insecure_loopback: false,
                    secret: Some(secret.clone()),
                    listen_addr: Some("127.0.0.1:0".into()),
                    follow_addr: None,
                },
            )
            .await
            .expect("leader node");
            leader.repl_addr = leader_node.repl_addr().expect("leader repl addr");
            leader.node = Some(leader_node);
            let leader_repl = leader.repl_addr.to_string();

            replica
                .state
                .set_leader_addr(Some(leader_repl.clone()))
                .expect("replica leader addr");
            let replica_node = start_node(
                Arc::clone(&replica.engine),
                Arc::clone(&replica.state),
                NodeConfig {
                    allow_insecure_loopback: false,
                    secret: Some(secret.clone()),
                    listen_addr: Some("127.0.0.1:0".into()),
                    follow_addr: Some(leader_repl),
                },
            )
            .await
            .expect("replica node");
            replica.repl_addr = replica_node.repl_addr().expect("replica repl addr");
            replica.node = Some(replica_node);

            leader.start_pg().await;
            replica.start_pg().await;
            Cluster {
                leader,
                replica,
                secret,
            }
        }

        fn gw_config(&self) -> GatewayConfig {
            GatewayConfig {
                listen: "127.0.0.1:0".parse().expect("listen"),
                user: "esuyo".to_string(),
                password: None,
                auth: AuthMode::Trust,
                nodes: vec![self.leader.spec(), self.replica.spec()],
                cluster_secret: Some(self.secret.clone()),
                backend_user: "esuyo".to_string(),
                backend_password: None,
                backend_auth: AuthMode::Trust,
                max_lag_records: 100_000,
                max_lag_ms: 0,
                poll_interval_ms: 100,
                wait_for_seq_timeout_ms: 600,
                max_connections: 50,
                idle_timeout_secs: 0,
                log_routing: false,
                max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
            }
        }
    }

    async fn client_at(addr: SocketAddr) -> Client {
        let (client, conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=esuyo dbname=esuyo",
                addr.port()
            ),
            NoTls,
        )
        .await
        .expect("connect");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        client
    }

    /// Poll a node's engine until (case, stmt) shows `want` rows.
    /// A failed query (table not yet replicated) is not `want=0`.
    fn wait_rows(engine: &Engine, case: i64, stmt: i64, want: usize) -> Vec<RowKey> {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let mut last_len = 0usize;
        loop {
            if let Ok(esuyo_tsdb::QueryResult::Rows(rs)) = engine.execute(&format!(
                "SELECT case_id, stmt_id, row_id FROM wo WHERE case_id = {case} AND stmt_id = {stmt} ORDER BY row_id"
            )) {
                let got: Vec<RowKey> = rs
                    .rows()
                    .iter()
                    .map(|r| {
                        let g = |v: &esuyo_tsdb::Value| match v {
                            esuyo_tsdb::Value::Long(n) => *n,
                            other => panic!("unexpected {other:?}"),
                        };
                        (g(&r[0]), g(&r[1]), g(&r[2]))
                    })
                    .collect();
                last_len = got.len();
                if got.len() == want {
                    return got;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "node never reached {want} rows for case={case} stmt={stmt} (last {last_len})"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cluster_leader_acked_replica_refused_gateway_p2_p5_p1() {
        let cluster = Cluster::start().await;
        let leader_client = client_at(cluster.leader.pg_addr).await;
        let replica_client = client_at(cluster.replica.pg_addr).await;

        leader_client
            .simple_query(WO_DDL)
            .await
            .expect("create wo on leader");
        // Wait until the DDL is visible on the replica.
        let _ = wait_rows(&cluster.replica.engine, 40, 1, 0);

        // P1: a write sent straight to the replica is refused with
        // the retry-safe 25006 and applies nothing anywhere.
        let err = replica_client
            .simple_query(&wo_insert_sql(41, 1, 2))
            .await
            .expect_err("replica must refuse writes");
        let code = err
            .as_db_error()
            .map(|d| d.code().code().to_string())
            .unwrap_or_default();
        let msg = err
            .as_db_error()
            .map(|d| d.message().to_string())
            .unwrap_or_else(|| err.to_string());
        let class = classify_wire(&code, &msg).expect("replica-refusal code must be classified");
        require_fired(
            "insert-single",
            "cluster-replica",
            "write-to-replica",
            code == "25006" && class == RetryClass::RetrySafe,
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        check_no_effect(&observed(&cluster.leader.engine, 41, 1), 41, 1)
            .expect("P1: refused replica write reached the leader");
        check_no_effect(&observed(&cluster.replica.engine, 41, 1), 41, 1)
            .expect("P1: refused replica write applied on the replica");

        // P4: the client's retry (to the leader) lands exactly once;
        // P2+P5: acked rows exist exactly once on both nodes.
        leader_client
            .simple_query(&wo_insert_sql(41, 1, 2))
            .await
            .expect("retry to leader");
        let leader_obs = wait_rows(&cluster.leader.engine, 41, 1, 2);
        let replica_obs = wait_rows(&cluster.replica.engine, 41, 1, 2);
        check_exactly_once(&leader_obs, &wo_keys(41, 1, 0..2)).expect("P2 leader");
        check_nodes_agree(&[leader_obs, replica_obs]).expect("P5 leader/replica after settle");
        matrix("insert-multirow", "cluster-leader", "none", true);

        // Gateway route: acked write lands exactly once on both nodes.
        let gw: GatewayHandle = gw_start(cluster.gw_config()).await.expect("gateway");
        let gw_client = client_at(gw.local_addr()).await;
        gw_client
            .simple_query(&wo_insert_sql(42, 1, 3))
            .await
            .expect("gateway insert");
        let leader_obs = wait_rows(&cluster.leader.engine, 42, 1, 3);
        let replica_obs = wait_rows(&cluster.replica.engine, 42, 1, 3);
        check_exactly_once(&leader_obs, &wo_keys(42, 1, 0..3)).expect("P2 via gateway on leader");
        check_nodes_agree(&[leader_obs, replica_obs]).expect("P5 via gateway after settle");
        matrix("insert-multirow", "gateway", "none", true);

        drop(gw_client);
        drop(leader_client);
        drop(replica_client);
        gw.shutdown().await;
    }

    // ---- raw pgwire helpers for the gateway F7 case (extended
    // pipeline through the gateway, literal SQL, no params) ----

    #[cfg(feature = "fault-inject")]
    fn gw_frame(kind: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(payload.len() + 5);
        out.push(kind);
        out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    #[cfg(feature = "fault-inject")]
    fn gw_cstr(s: &str) -> Vec<u8> {
        let mut v = s.as_bytes().to_vec();
        v.push(0);
        v
    }

    #[cfg(feature = "fault-inject")]
    async fn gw_read_until_ready(stream: &mut tokio::net::TcpStream) -> Vec<(u8, Vec<u8>)> {
        use tokio::io::AsyncReadExt;
        let mut msgs = Vec::new();
        loop {
            let mut header = [0u8; 5];
            tokio::time::timeout(Duration::from_secs(60), stream.read_exact(&mut header))
                .await
                .expect("read header timeout")
                .expect("read header");
            let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
            assert!((4..=64 * 1024 * 1024).contains(&len), "bad frame len {len}");
            let mut payload = vec![0u8; (len - 4) as usize];
            stream.read_exact(&mut payload).await.expect("read payload");
            let done = header[0] == b'Z';
            msgs.push((header[0], payload));
            if done {
                return msgs;
            }
        }
    }

    #[cfg(feature = "fault-inject")]
    fn gw_error_info(msgs: &[(u8, Vec<u8>)]) -> Option<(String, String)> {
        msgs.iter()
            .find(|(kind, _)| *kind == b'E')
            .map(|(_, payload)| {
                let (mut code, mut msg) = (String::new(), String::new());
                let mut i = 0usize;
                while i < payload.len() && payload[i] != 0 {
                    let tag = payload[i];
                    let start = i + 1;
                    let mut end = start;
                    while end < payload.len() && payload[end] != 0 {
                        end += 1;
                    }
                    let val = String::from_utf8_lossy(&payload[start..end]).into_owned();
                    match tag {
                        b'C' => code = val,
                        b'M' => msg = val,
                        _ => {}
                    }
                    i = end + 1;
                }
                (code, msg)
            })
    }

    #[cfg(feature = "fault-inject")]
    async fn gw_raw_connect(addr: SocketAddr) -> tokio::net::TcpStream {
        use tokio::io::AsyncWriteExt;
        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("raw gateway connect");
        let mut body = Vec::new();
        body.extend_from_slice(&196_608i32.to_be_bytes());
        body.extend_from_slice(&gw_cstr("user"));
        body.extend_from_slice(&gw_cstr("esuyo"));
        body.extend_from_slice(&gw_cstr("database"));
        body.extend_from_slice(&gw_cstr("esuyo"));
        body.push(0);
        let mut pkt = Vec::new();
        pkt.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        pkt.extend_from_slice(&body);
        stream.write_all(&pkt).await.expect("write startup");
        let msgs = gw_read_until_ready(&mut stream).await;
        assert!(
            gw_error_info(&msgs).is_none(),
            "gateway startup failed: {msgs:?}"
        );
        stream
    }

    #[cfg(feature = "fault-inject")]
    fn gw_parse(stmt: &str, sql: &str) -> Vec<u8> {
        let mut pl = gw_cstr(stmt);
        pl.extend_from_slice(&gw_cstr(sql));
        pl.extend_from_slice(&0i16.to_be_bytes());
        gw_frame(b'P', &pl)
    }

    #[cfg(feature = "fault-inject")]
    fn gw_bind_execute(stmt: &str) -> Vec<u8> {
        let mut pl = gw_cstr("");
        pl.extend_from_slice(&gw_cstr(stmt));
        pl.extend_from_slice(&0i16.to_be_bytes());
        pl.extend_from_slice(&0i16.to_be_bytes());
        pl.extend_from_slice(&0i16.to_be_bytes());
        let mut out = gw_frame(b'B', &pl);
        let mut ex = gw_cstr("");
        ex.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&gw_frame(b'E', &ex));
        out
    }

    /// #688 F7 deterministic: an unpinned gateway extended pipeline
    /// whose first statement completes (its CommandComplete reaches
    /// the client through the gateway) and whose second statement
    /// then gets the leader-side poison refusal (25006) must NOT be
    /// resent to another node — stmt1 would apply twice. Forcing:
    /// `arm_update_pause_for("wo2")` parks stmt2 on the leader; the
    /// test poisons the leader's apply path, then releases the
    /// pause. (A multi-statement simple Query cannot show this:
    /// its implicit segment rolls stmt1 back with stmt2, which the
    /// first version of this case observed — cnt stayed 0.)
    #[cfg(feature = "fault-inject")]
    #[tokio::test(flavor = "multi_thread")]
    async fn gateway_batch_stmt2_refused_after_stmt1_not_resent_688f7() {
        use tokio::io::AsyncWriteExt;
        let cluster = Cluster::start().await;
        let leader_client = client_at(cluster.leader.pg_addr).await;
        leader_client
            .simple_query(WO_DDL)
            .await
            .expect("create wo on leader");
        leader_client
            .simple_query(&WO_DDL.replace("TABLE wo", "TABLE wo2"))
            .await
            .expect("create wo2 on leader");
        leader_client
            .simple_query(&wo_insert_sql(50, 1, 1))
            .await
            .expect("seed wo");
        leader_client
            .simple_query("INSERT INTO wo2 VALUES ('2026-12-11 10:00:00', 'S1', 51, 1, 0, 0)")
            .await
            .expect("seed wo2");

        let gw: GatewayHandle = gw_start(cluster.gw_config()).await.expect("gateway");
        let mut stream = gw_raw_connect(gw.local_addr()).await;

        // Parse both UPDATEs first (own Sync), then pipeline them.
        let mut prep = gw_parse("s1", "UPDATE wo SET cnt = cnt + 1 WHERE case_id = 50");
        prep.extend_from_slice(&gw_parse(
            "s2",
            "UPDATE wo2 SET cnt = cnt + 1 WHERE case_id = 51",
        ));
        prep.extend_from_slice(&gw_frame(b'S', &[]));
        stream.write_all(&prep).await.expect("write parses");
        let msgs = gw_read_until_ready(&mut stream).await;
        assert!(
            gw_error_info(&msgs).is_none(),
            "gateway parse failed: {msgs:?}"
        );

        esuyo_tsdb::arm_update_pause_for("wo2");
        let mut blob = gw_bind_execute("s1");
        blob.extend_from_slice(&gw_bind_execute("s2"));
        blob.extend_from_slice(&gw_frame(b'S', &[]));
        stream.write_all(&blob).await.expect("write pipeline");

        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !esuyo_tsdb::update_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "wo2 UPDATE pause never reached"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Poison the leader's apply path, then let stmt2 proceed:
        // its commit must be refused leader-side (25006).
        cluster
            .leader
            .state
            .poison_apply("write-outcomes F7 poison".to_string());
        esuyo_tsdb::release_update_pause();

        let msgs = gw_read_until_ready(&mut stream).await;
        let completes_before_error = msgs
            .iter()
            .take_while(|(kind, _)| *kind != b'E')
            .filter(|(kind, _)| *kind == b'C')
            .count();
        let (code, msg) = gw_error_info(&msgs).expect("stmt2 must error on poisoned leader");
        let class = classify_wire(&code, &msg).expect("gateway stmt2 code must be classified");
        eprintln!(
            "GATEWAY_F7 completes_before_error={completes_before_error} code={code} class={class:?} msg={msg}"
        );
        // stmt1 is already committed, so the refusal must not be
        // reported as safe to retry: the batch would apply stmt1 twice.
        assert_eq!(code, "40003", "committed prefix must be unknown: {msg}");
        assert_eq!(class, RetryClass::Unknown, "40003 is not retry-safe");
        assert!(
            completes_before_error >= 1,
            "stmt1 CommandComplete must reach the client before stmt2 fails: {msgs:?}"
        );

        let obs1 = observed_cnt(&cluster.leader.engine, 50, 1);
        eprintln!("GATEWAY_F7 stmt1 observed={obs1:?}");
        assert_eq!(
            obs1,
            vec![((50, 1, 0), 1)],
            "stmt1 must be applied exactly once (batch must not be resent)"
        );
        let rows2 = engine_rows(
            &cluster.leader.engine,
            "SELECT case_id, stmt_id, row_id, cnt FROM wo2 WHERE case_id = 51",
        );
        eprintln!("GATEWAY_F7 stmt2 rows={rows2:?}");
        assert_eq!(
            rows2.first().and_then(|r| r.get(3)),
            Some(&esuyo_tsdb::Value::Long(0)),
            "refused stmt2 must apply nothing"
        );
        // Give any (buggy) resent batch a moment to land, then
        // re-check stmt1 was not applied a second time.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let obs1_after = observed_cnt(&cluster.leader.engine, 50, 1);
        assert_eq!(
            obs1_after,
            vec![((50, 1, 0), 1)],
            "stmt1 applied more than once after settle (resent batch?)"
        );
        require_fired(
            "gateway-extended-pipeline",
            "gateway",
            "stmt2-poisoned-25006-after-stmt1",
            msg.contains("write-outcomes F7 poison") && completes_before_error >= 1,
        );

        drop(leader_client);
        gw.shutdown().await;
    }
}
