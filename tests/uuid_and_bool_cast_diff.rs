//! Regression tests for defects surfaced by the `scripts/sqldiff`
//! differential harness (independent Python reference vs. the engine over
//! both the simple and extended PostgreSQL wire protocols).
//!
//! 1. Projecting a UUID column from more than one chunk failed with
//!    `internal: direct chunk column kind mismatch`.  Date-partitioned
//!    scans produce one chunk per date, so a handful of rows spread over
//!    a few dates is enough to trigger it.  A column-wise chunk append
//!    (with and without ORDER BY) and a filtered append are covered.
//! 2. PostgreSQL permits `bool::int2/int4/int8/float4/float8/numeric`
//!    as 1 / 0; the engine used to reject these casts outright.

use esuyo_tsdb::{Engine, QueryResult, Value};

const A: &str = "3f2504e0-4f89-11d3-9a0c-0305e82c3301";
const B: &str = "00000000-0000-0000-0000-000000000002";
const C: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    f(&Engine::open(dir.path()).expect("open disk engine"));
}

/// Rows on 3 distinct dates => 3 partition sources => 3 direct chunks,
/// each carrying a UUID result column that must be appended in order.
fn seed_uuids(engine: &Engine) {
    ok(engine, "CREATE TABLE t (ts TIMESTAMP, u UUID, n LONG)");
    ok(
        engine,
        &format!(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', '{A}', 1), \
             ('2026-12-11 10:01:00', '{B}', 2), \
             ('2026-12-12 10:00:00', '{C}', 3), \
             ('2026-12-13 10:00:00', '{A}', 4), \
             ('2026-12-13 10:01:00', NULL, 5)"
        ),
    );
}

#[test]
fn uuid_projection_across_date_chunks() {
    both_backends(|engine| {
        seed_uuids(engine);

        // No ORDER BY: finalize_direct_chunks concatenates per-date chunks.
        // Compare as a multiset so scan order between partitions is not
        // part of the assertion.
        let mut rows = text_rows(engine, "SELECT u FROM t");
        rows.sort();
        let mut expected = vec![
            vec![some(A)],
            vec![some(A)],
            vec![some(B)],
            vec![some(C)],
            vec![None],
        ];
        expected.sort();
        assert_eq!(rows, expected, "UUIDs lost across chunk append");

        // With ORDER BY: the sorted-key append path carries UUID cells too.
        assert_eq!(
            text_rows(engine, "SELECT u, n FROM t ORDER BY n"),
            vec![
                vec![some(A), some("1")],
                vec![some(B), some("2")],
                vec![some(C), some("3")],
                vec![some(A), some("4")],
                vec![None, some("5")],
            ],
            "UUIDs lost across sorted chunk append"
        );

        // A filtered projection still spans two date chunks.
        assert_eq!(
            text_rows(engine, "SELECT u FROM t WHERE n >= 3 ORDER BY n"),
            vec![vec![some(C)], vec![some(A)], vec![None]],
            "UUIDs lost across filtered chunk append"
        );
    });
}

#[test]
fn bool_casts_to_numeric_types() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE b (ts TIMESTAMP, flag BOOL)");
        // BOOL has no in-band NULL sentinel in this engine, so only the
        // two genuine boolean values are seeded here.
        ok(
            engine,
            "INSERT INTO b VALUES \
             ('2026-12-11 10:00:00', TRUE), \
             ('2026-12-11 10:01:00', FALSE)",
        );

        // Integer targets widen to a Long carrying 1 / 0.
        for expr in ["flag::SMALLINT", "flag::INTEGER", "flag::LONG"] {
            let rs = match ok(engine, &format!("SELECT {expr} FROM b ORDER BY ts")) {
                QueryResult::Rows(rs) => rs,
                other => panic!("expected rows for {expr}, got {other:?}"),
            };
            let got = rs.rows();
            assert_eq!(
                got,
                vec![vec![Value::Long(1)], vec![Value::Long(0)]],
                "{expr}"
            );
        }

        // Float and numeric targets keep their own result representations.
        let rs = match ok(engine, "SELECT flag::DOUBLE FROM b ORDER BY ts") {
            QueryResult::Rows(rs) => rs,
            _other => panic!("expected rows"),
        };
        assert_eq!(
            rs.rows(),
            vec![vec![Value::Float(1.0)], vec![Value::Float(0.0)]],
            "flag::DOUBLE"
        );

        let rs = match ok(engine, "SELECT flag::NUMERIC FROM b ORDER BY ts") {
            QueryResult::Rows(rs) => rs,
            _other => panic!("expected rows"),
        };
        let got: Vec<Option<String>> = rs
            .rows()
            .into_iter()
            .flat_map(|r| r.into_iter().map(|v| v.to_text()))
            .collect();
        assert_eq!(got, vec![some("1"), some("0")], "flag::NUMERIC");
    });
}

/// Non-numeric cast targets keep their original rejection (PostgreSQL does
/// not allow `true::uuid`), so the widening must not be over-broad.
#[test]
fn bool_cast_to_non_numeric_target_still_errors() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE b (ts TIMESTAMP, flag BOOL)");
        ok(engine, "INSERT INTO b VALUES ('2026-12-11', TRUE)");
        assert!(
            engine.execute("SELECT flag::UUID FROM b").is_err(),
            "boolean to uuid must remain a type error"
        );
    });
}
