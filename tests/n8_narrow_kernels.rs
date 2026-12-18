//! N8: narrow-type fused predicates and sum kernels must return exactly
//! what the bigint kernels return for the same rows, including NULLs,
//! out-of-range constants, filters and grouping. These pin the kernel
//! shape change that closes the "int2/int4 scan rows/s >= int8" gate
//! (design the numeric-types design notes §9.3/§15-N8).

use esuyo_tsdb::{Engine, QueryResult};

fn text(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

/// One table of `SMALLINT`/`INTEGER` and one of `BIGINT` with the same
/// values (and the same NULL pattern). Every query below must agree.
fn check_pair(engine: &Engine, narrow_ty: &str, stage: &str) {
    let values = "-3, -1, 0, 2, 5, NULL, 32766";
    for (name, ty) in [("n", narrow_ty), ("w", "BIGINT")] {
        engine
            .execute(&format!("CREATE TABLE {name} (ts TIMESTAMP, v {ty})"))
            .unwrap_or_else(|e| panic!("create {name}: {e}"));
        let rows: Vec<String> = values
            .split(", ")
            .enumerate()
            .map(|(i, v)| format!("('2026-12-11 10:{i:02}:00', {v})"))
            .collect();
        engine
            .execute(&format!("INSERT INTO {name} VALUES {}", rows.join(", ")))
            .unwrap_or_else(|e| panic!("insert {name}: {e}"));
    }

    // COUNT(*) with a fused comparison: >, >=, <, =, out-of-range
    // constant (declines the fused path), and a NULL constant.
    let predicates = [
        "v > 0",
        "v >= -1",
        "v < 2",
        "v = 5",
        "v != 0",
        "v > 40000", // out of i16 range -> tri fallback
        "v > NULL",
    ];
    for pred in predicates {
        let a = text(engine, &format!("SELECT COUNT(*) FROM n WHERE {pred}"));
        let b = text(engine, &format!("SELECT COUNT(*) FROM w WHERE {pred}"));
        assert_eq!(a, b, "{stage} ({narrow_ty}): COUNT WHERE {pred}");
    }

    // Plain aggregate sum uses the new narrow slice kernel; filtered
    // sum exercises the fused/tri mask path with the same kernel.
    let aggs = [
        "SELECT SUM(v) FROM {t}",
        "SELECT SUM(v) FROM {t} WHERE v > 0",
        "SELECT MIN(v), MAX(v) FROM {t}",
    ];
    for agg in aggs {
        let a = text(engine, &agg.replace("{t}", "n"));
        let b = text(engine, &agg.replace("{t}", "w"));
        assert_eq!(a, b, "{stage} ({narrow_ty}): {}", agg.replace("{t}", ""));
    }

    // Grouped sum takes the generic fallback inside the narrow kernel.
    let a = text(
        engine,
        "SELECT v, SUM(v) FROM n WHERE v > 0 GROUP BY v ORDER BY v",
    );
    let b = text(
        engine,
        "SELECT v, SUM(v) FROM w WHERE v > 0 GROUP BY v ORDER BY v",
    );
    assert_eq!(a, b, "{stage} ({narrow_ty}): grouped sum");

    engine.execute("DROP TABLE n").expect("drop n");
    engine.execute("DROP TABLE w").expect("drop w");
}

/// Fixed-tier numeric predicates take the fused same-scale kernel too;
/// they must agree with a bigint column holding the same scaled values,
/// including NULLs, a NULL constant and a constant needing rescaling.
#[test]
fn fixed_numeric_fused_predicates_match_bigint() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    engine
        .execute("CREATE TABLE n (ts TIMESTAMP, v NUMERIC(10,2))")
        .expect("create numeric");
    engine
        .execute("CREATE TABLE w (ts TIMESTAMP, v BIGINT)")
        .expect("create bigint");
    // Values are multiples of 0.25, exact at scale 2. The bigint column
    // stores the same values as integers.
    let vals = ["1.00", "-3.00", "0.00", "2.00", "12.00", "NULL"];
    let big = ["1", "-3", "0", "2", "12", "NULL"];
    let nrows: Vec<String> = vals
        .iter()
        .enumerate()
        .map(|(i, v)| format!("('2026-12-11 10:{i:02}:00', {v})"))
        .collect();
    let wrows: Vec<String> = big
        .iter()
        .enumerate()
        .map(|(i, v)| format!("('2026-12-11 10:{i:02}:00', {v})"))
        .collect();
    engine
        .execute(&format!("INSERT INTO n VALUES {}", nrows.join(", ")))
        .expect("insert numeric");
    engine
        .execute(&format!("INSERT INTO w VALUES {}", wrows.join(", ")))
        .expect("insert bigint");

    // Same-scale constants use the fused coefficient kernel.
    for pred in ["v > 0.00", "v >= -3.5", "v = 2.00", "v != 0.0"] {
        let a = text(&engine, &format!("SELECT COUNT(*) FROM n WHERE {pred}"));
        let b = text(&engine, &format!("SELECT COUNT(*) FROM w WHERE {pred}"));
        assert_eq!(a, b, "numeric predicate {pred}");
    }
    // A NULL constant must match no rows.
    let a = text(&engine, "SELECT COUNT(*) FROM n WHERE v > NULL");
    let b = text(&engine, "SELECT COUNT(*) FROM w WHERE v > NULL");
    assert_eq!(a, b, "numeric NULL constant");
}

#[test]
fn narrow_fused_predicates_and_sums_match_bigint() {
    // On disk — the gate workload.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    check_pair(&engine, "SMALLINT", "disk");
    check_pair(&engine, "INTEGER", "disk");
}
