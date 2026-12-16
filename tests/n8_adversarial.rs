//! N8 adversarial differential review of the typed numeric aggregate
//! kernels against the generic path.
//!
//! The generic path is forced without changing any of the aggregates
//! under test: adding a `COUNT(DISTINCT ...)` makes `agg_mode` route the
//! whole plan generic (see `src/sql/exec.rs::agg_mode`), while the extra
//! result column is ignored. Every other query is byte-for-byte the same
//! SQL, so any difference in the compared columns is a typed-kernel bug.
//!
//! Covers: random schemas across numeric precisions/scales (incl. the
//! i64/i128 boundary tiers and negative scales), values near the limits,
//! NULLs, tombstones, filters, GROUP BY symbol and other keys, SAMPLE BY
//! with FILL, window frames, multiple partitions and sparse chunks.

use esuyo_tsdb::{Engine, QueryResult};

type Rows = Vec<Vec<Option<String>>>;

fn text(engine: &Engine, sql: &str) -> Rows {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

/// Deterministic LCG so failures are reproducible from the seed.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 11
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Run `sql` in both modes. `generic` is `sql` with a DISTINCT poison
/// aggregate inserted just before FROM; the poison column is dropped.
fn both(engine: &Engine, sql: &str, poison: &str) -> (Rows, Rows) {
    let typed = text(engine, sql);
    let gsql = if let Some(pos) = sql.find(" FROM ") {
        format!("{}, {} FROM {}", &sql[..pos], poison, &sql[pos + 6..])
    } else {
        panic!("no FROM in {sql}")
    };
    let mut generic = text(engine, &gsql);
    for row in &mut generic {
        row.pop();
    }
    (typed, generic)
}

fn cmp(engine: &Engine, sql: &str, poison: &str, label: &str) {
    let (typed, generic) = both(engine, sql, poison);
    assert_eq!(typed, generic, "{label}: typed vs generic for {sql}");
}

/// Format an exact decimal literal from an i128 coefficient at `scale`.
fn coeff_str(coeff: i128, scale: i32) -> String {
    let neg = coeff < 0;
    let mag = coeff.unsigned_abs();
    if scale <= 0 {
        let mul = 10u128.pow((-scale) as u32);
        format!("{}{}", if neg { "-" } else { "" }, mag * mul)
    } else {
        let unit = 10u128.pow(scale as u32);
        let whole = mag / unit;
        let frac = mag % unit;
        format!(
            "{}{whole}.{frac:0w$}",
            if neg { "-" } else { "" },
            w = scale as usize
        )
    }
}

/// A curated typmod list spanning narrow/wide tiers, negative scales,
/// and the p=18/19 boundary where F8 -> F16 promotion happens.
/// Each entry is (SQL type, precision, scale).
fn typmods() -> &'static [(&'static str, u32, i32)] {
    &[
        ("NUMERIC(1,0)", 1, 0),
        ("NUMERIC(4,2)", 4, 2),
        ("NUMERIC(9,4)", 9, 4),
        ("NUMERIC(10,-2)", 10, -2),
        ("NUMERIC(18,0)", 18, 0),
        ("NUMERIC(18,9)", 18, 9),
        ("NUMERIC(19,0)", 19, 0),
        ("NUMERIC(20,4)", 20, 4),
        ("NUMERIC(28,10)", 28, 10),
        ("NUMERIC(37,2)", 37, 2),
        ("NUMERIC(38,0)", 38, 0),
        ("NUMERIC(38,4)", 38, 4),
        ("NUMERIC(38,38)", 38, 38),
    ]
}

/// Values spanning small, mid and near-limit magnitudes that fit the
/// given precision (the coefficient may have at most `p` decimal digits).
fn test_coeffs(p: u32, scale: i32, rng: &mut Lcg) -> Vec<i128> {
    let mut v = vec![0, 1, -1, 2, -2, 9, -9];
    let limit = 10i128.pow(p) - 1;
    v.extend([
        limit,
        -limit,
        limit / 2,
        -(limit / 2),
        limit - 1,
        -(limit - 1),
    ]);
    for i in 0..24 {
        let r = (rng.next() as u128 % (limit as u128).max(1)) as i128;
        v.push(if i % 2 == 0 { r } else { -r });
    }
    let _ = scale;
    v
}

#[test]
fn adversarial_typed_vs_generic_ungrouped_and_grouped() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    let mut rng = Lcg(0xdead_beef_cafe_1234);

    for (ti, &(ty, precision, scale)) in typmods().iter().enumerate() {
        let table = format!("n{ti}");
        engine
            .execute(&format!(
                "CREATE TABLE {table} (ts TIMESTAMP, g SYMBOL, k LONG, v {ty})"
            ))
            .unwrap_or_else(|e| panic!("create {table} {ty}: {e}"));

        let coeffs = test_coeffs(precision, scale, &mut rng);
        let mut rows = Vec::new();
        for (i, &c) in coeffs.iter().enumerate() {
            let day = if i % 7 < 4 {
                "2026-12-11"
            } else {
                "2026-12-12"
            };
            let v = if i % 11 == 0 {
                "NULL".to_string()
            } else {
                coeff_str(c, scale)
            };
            rows.push(format!(
                "('{day} 09:{:02}:{:02}', '{}', {}, {v})",
                (i / 60) % 60,
                i % 60,
                if i % 3 == 0 { "A" } else { "B" },
                i % 37
            ));
        }
        engine
            .execute(&format!("INSERT INTO {table} VALUES {}", rows.join(", ")))
            .unwrap_or_else(|e| panic!("insert {table}: {e}"));

        let poison = "COUNT(DISTINCT ts)";
        // Ungrouped, filtered and unfiltered.
        cmp(
            &engine,
            &format!("SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM {table}"),
            poison,
            &format!("{ty} ungrouped"),
        );
        cmp(
            &engine,
            &format!("SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM {table} WHERE v > 0"),
            poison,
            &format!("{ty} filtered"),
        );
        // Grouped by symbol (scatter order) and by a Long key.
        cmp(
            &engine,
            &format!("SELECT g, SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM {table} GROUP BY g ORDER BY g"),
            poison,
            &format!("{ty} group symbol"),
        );
        cmp(
            &engine,
            &format!("SELECT k, SUM(v), AVG(v) FROM {table} GROUP BY k ORDER BY k"),
            poison,
            &format!("{ty} group long"),
        );
        // Tombstones: delete a subset, then re-check.
        engine
            .execute(&format!("DELETE FROM {table} WHERE k > 20"))
            .unwrap_or_else(|e| panic!("delete {table}: {e}"));
        cmp(
            &engine,
            &format!("SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM {table}"),
            poison,
            &format!("{ty} after delete"),
        );
    }
}

#[test]
fn adversarial_sample_by_and_windows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    let mut rng = Lcg(0x0123_4567_89ab_cdef);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, g SYMBOL, v NUMERIC(20,4), w BIGINT)")
        .expect("create");
    let mut rows = Vec::new();
    for i in 0..400 {
        let day = if i % 9 < 5 {
            "2026-12-11"
        } else {
            "2026-12-12"
        };
        let c = (rng.below(1_000_000_000) as i128) - 500_000_000;
        let v = coeff_str(c, 4);
        rows.push(format!(
            "('{day} 09:{:02}:{:02}', '{}', {}, {})",
            (i / 60) % 60,
            i % 60,
            if i % 4 == 0 { "A" } else { "B" },
            v,
            c
        ));
    }
    engine
        .execute(&format!("INSERT INTO t VALUES {}", rows.join(", ")))
        .expect("insert");

    // SAMPLE BY 1h with FILL (NULL buckets and grouped buckets).
    cmp(
        &engine,
        "SELECT ts, SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM t SAMPLE BY 1h FILL(NULL) ORDER BY ts",
        "COUNT(DISTINCT ts)",
        "sample by fill ungrouped",
    );
    cmp(
        &engine,
        "SELECT ts, g, SUM(v), AVG(v), MIN(v), MAX(v) FROM t SAMPLE BY 1h FILL(NULL) ORDER BY ts, g",
        "COUNT(DISTINCT ts)",
        "sample by fill grouped",
    );
    // Window frames over numeric. A DISTINCT poison is rejected alongside
    // window functions, so force the generic path with an expression
    // argument (`v + 0`): `numeric_typed_ok` requires a plain column, so
    // the derived argument routes these aggregates generic while keeping
    // the exact same values and display scale.
    let frames = [
        "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
        "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW",
        "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
        "ROWS UNBOUNDED PRECEDING",
    ];
    for (fi, frame) in frames.iter().enumerate() {
        let mk = |expr: &str| {
            format!(
                "SELECT SUM({expr}) OVER (ORDER BY ts {frame}), \
                        AVG({expr}) OVER (ORDER BY ts {frame}), \
                        MIN({expr}) OVER (ORDER BY ts {frame}), \
                        MAX({expr}) OVER (ORDER BY ts {frame}) FROM t"
            )
        };
        let typed = text(&engine, &mk("v"));
        let generic = text(&engine, &mk("v + 0"));
        assert_eq!(
            typed, generic,
            "window frame {fi} ({frame}): typed vs generic"
        );
    }
}

/// A broader randomized sweep: many seeds, random precision/scale,
/// values at the coefficient limit, NULLs, several day partitions,
/// batched/sparse inserts, DELETE tombstones, and a battery of query
/// shapes. Typed results must be byte-identical to the forced-generic
/// results on every comparison.
#[test]
fn adversarial_random_rounds() {
    const SEEDS: u64 = 24;
    for seed in 0..SEEDS {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open");
        let mut rng = Lcg(0x1234_5678_9abc_def0 ^ seed.wrapping_mul(0x9e37_79b9));
        let p = 1 + rng.below(38) as u32;
        let scales = [-2i32, 0, 1, 2, 4, 8, (p / 2) as i32, p as i32];
        let s = scales[rng.below(scales.len() as u64) as usize].min(p as i32);
        let table = "r";
        engine
            .execute(&format!(
                "CREATE TABLE {table} (ts TIMESTAMP, g SYMBOL, k LONG, v NUMERIC({p},{s}))"
            ))
            .unwrap_or_else(|e| panic!("seed {seed}: create NUMERIC({p},{s}): {e}"));

        let coeffs = test_coeffs(p, s, &mut rng);
        // Batched inserts across 5 day partitions; symbol/k scattered.
        for (base, chunk) in coeffs.chunks(17).enumerate() {
            let mut rows = Vec::new();
            for (j, &c) in chunk.iter().enumerate() {
                let i = base * 17 + j;
                let day = [
                    "2026-12-11",
                    "2026-12-12",
                    "2026-12-13",
                    "2026-12-14",
                    "2026-12-15",
                ][i % 5];
                let v = if i % 13 == 0 {
                    "NULL".to_string()
                } else {
                    coeff_str(c, s)
                };
                rows.push(format!(
                    "('{day} {:02}:{:02}:00', '{}', {}, {v})",
                    i % 24,
                    (i * 7) % 60,
                    if i % 5 == 0 { "A" } else { "B" },
                    i % 11
                ));
            }
            engine
                .execute(&format!("INSERT INTO {table} VALUES {}", rows.join(", ")))
                .unwrap_or_else(|e| panic!("seed {seed}: insert batch {base}: {e}"));
        }
        if seed % 3 == 0 {
            engine
                .execute(&format!("DELETE FROM {table} WHERE k > 6"))
                .unwrap_or_else(|e| panic!("seed {seed}: delete: {e}"));
        }

        let poison = "COUNT(DISTINCT ts)";
        for (label, q) in [
            (
                "ungrouped",
                format!("SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM {table}"),
            ),
            (
                "filtered pos",
                format!("SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM {table} WHERE v > 0"),
            ),
            (
                "filtered neg",
                format!("SELECT SUM(v), COUNT(v) FROM {table} WHERE v < 0"),
            ),
            (
                "group symbol",
                format!("SELECT g, SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM {table} GROUP BY g ORDER BY g"),
            ),
            (
                "group long",
                format!("SELECT k, SUM(v), AVG(v) FROM {table} GROUP BY k ORDER BY k"),
            ),
            (
                "group two",
                format!("SELECT g, k, SUM(v), AVG(v) FROM {table} GROUP BY g, k ORDER BY g, k"),
            ),
            (
                "sample by fill",
                format!("SELECT ts, SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM {table} SAMPLE BY 1h FILL(NULL) ORDER BY ts"),
            ),
        ] {
            cmp(
                &engine,
                &q,
                poison,
                &format!("seed {seed} NUMERIC({p},{s}) {label}"),
            );
        }
    }
}

/// Sums that overflow i128 mid-kernel promote to exact `Decimal`.
/// The typed kernel and the generic path must agree on the promoted
/// result and its scale for both SUM and AVG.
#[test]
fn adversarial_overflow_promotion() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, v NUMERIC(38,0), g SYMBOL)")
        .expect("create");
    let big = "99999999999999999999999999999999999999"; // 38 nines, < 10^38
    let mut rows = Vec::new();
    for i in 0..40 {
        rows.push(format!(
            "('2026-12-11 10:{:02}:00', {big}, '{}')",
            i % 60,
            if i % 2 == 0 { "A" } else { "B" }
        ));
    }
    engine
        .execute(&format!("INSERT INTO t VALUES {}", rows.join(", ")))
        .expect("insert");
    let poison = "COUNT(DISTINCT ts)";
    cmp(
        &engine,
        "SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM t",
        poison,
        "overflow ungrouped",
    );
    cmp(
        &engine,
        "SELECT g, SUM(v), AVG(v), MIN(v), MAX(v) FROM t GROUP BY g ORDER BY g",
        poison,
        "overflow grouped",
    );
    cmp(
        &engine,
        "SELECT ts, SUM(v), AVG(v) FROM t SAMPLE BY 1h FILL(NULL) ORDER BY ts",
        poison,
        "overflow sample by",
    );
}

/// All SAMPLE BY FILL modes with typed numeric aggregates must agree
/// with the generic path, including linear interpolation of numeric
/// values across empty buckets and const-fill scale handling.
#[test]
fn adversarial_sample_by_fill_modes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, g SYMBOL, v NUMERIC(20,4))")
        .expect("create");
    // Sparse buckets with large gaps across two days, plus NULLs.
    let rows = [
        "('2026-12-11 08:00:00', 'A', 1.5000)",
        "('2026-12-11 11:00:00', 'A', 9.2500)",
        "('2026-12-11 15:00:00', 'A', -3.1250)",
        "('2026-12-12 09:00:00', 'A', NULL)",
        "('2026-12-12 13:00:00', 'A', 7.7500)",
        "('2026-12-11 10:00:00', 'B', 2.0000)",
        "('2026-12-12 10:00:00', 'B', -8.5000)",
    ];
    engine
        .execute(&format!("INSERT INTO t VALUES {}", rows.join(", ")))
        .expect("insert");

    for fill in ["NULL", "PREV", "LINEAR", "2.5000"] {
        let q = format!(
            "SELECT ts, SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) \
             FROM t SAMPLE BY 1h FILL({fill}) ORDER BY ts"
        );
        cmp(
            &engine,
            &q,
            "COUNT(DISTINCT ts)",
            &format!("fill {fill} ungrouped"),
        );
        let qg = format!(
            "SELECT ts, g, SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) \
             FROM t SAMPLE BY 1h FILL({fill}) ORDER BY ts, g"
        );
        cmp(
            &engine,
            &qg,
            "COUNT(DISTINCT ts)",
            &format!("fill {fill} grouped"),
        );
    }
}

/// Regression: a DISTINCT aggregate inside SAMPLE BY must not be
/// computed as its non-distinct counterpart by the parallel/streaming
/// fast paths. Both the clustered (parted) and plain (streaming) layouts
/// are checked against the materialised generic result.
#[test]
fn sample_by_distinct_is_not_dropped_by_fast_paths() {
    for clustered in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open");
        let c = if clustered { " CLUSTER BY (sym)" } else { "" };
        engine
            .execute(&format!(
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, k LONG, v NUMERIC(10,2)){c}"
            ))
            .expect("create");
        // Duplicate k values within each (bucket, sym) group, inserted
        // clustered by symbol when the clustered layout is requested.
        let mut rows = Vec::new();
        for sym in ["A", "B"] {
            for i in 0..6 {
                let k = i % 2; // only two distinct k values
                rows.push(format!(
                    "('2026-12-11 10:{:02}:00', '{sym}', {k}, {})",
                    i,
                    i as f64 / 4.0
                ));
            }
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {}", rows.join(", ")))
            .expect("insert");
        if clustered {
            engine.execute("SEAL TABLE t").expect("seal");
        }

        let distinct = text(
            &engine,
            "SELECT ts, sym, COUNT(DISTINCT k) FROM t SAMPLE BY 1h ORDER BY ts, sym",
        );
        let plain = text(
            &engine,
            "SELECT ts, sym, COUNT(k) FROM t SAMPLE BY 1h ORDER BY ts, sym",
        );
        assert_ne!(
            distinct, plain,
            "clustered={clustered}: DISTINCT count was computed as plain COUNT"
        );
        // The distinct count per (bucket, sym) must be exactly 2.
        assert!(
            distinct.iter().all(|r| r[2].as_deref() == Some("2")),
            "clustered={clustered}: bad distinct counts {distinct:?}"
        );
    }
}

/// Sparse clustered chunks: a CLUSTER BY + SEAL table whose symbol
/// slices have been thinned by DELETE tombstones. The typed numeric
/// kernels must mask deleted rows exactly like the generic path for
/// grouped, filtered and SAMPLE BY aggregates.
#[test]
fn adversarial_clustered_delete_sparse_chunks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    let mut rng = Lcg(0x5eed_1234_5678_9abc);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v NUMERIC(38,4)) CLUSTER BY (sym)")
        .expect("create");
    let mut rows = Vec::new();
    for sym in ["A", "B", "C"] {
        for i in 0..120 {
            let c = (rng.below(1_000_000_000_000) as i128) - 500_000_000_000;
            let v = if i % 17 == 0 {
                "NULL".to_string()
            } else {
                coeff_str(c, 4)
            };
            let day = if i % 61 < 30 {
                "2026-12-11"
            } else {
                "2026-12-12"
            };
            rows.push(format!(
                "('{day} 09:{:02}:{:02}', '{sym}', {v})",
                (i / 60) % 60,
                i % 60
            ));
        }
    }
    engine
        .execute(&format!("INSERT INTO t VALUES {}", rows.join(", ")))
        .expect("insert");
    engine.execute("SEAL TABLE t").expect("seal");
    engine.execute("DELETE FROM t WHERE v < 0").expect("delete");

    let poison = "COUNT(DISTINCT ts)";
    cmp(
        &engine,
        "SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM t",
        poison,
        "clustered sparse ungrouped",
    );
    cmp(
        &engine,
        "SELECT sym, SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM t GROUP BY sym ORDER BY sym",
        poison,
        "clustered sparse grouped",
    );
    cmp(
        &engine,
        "SELECT ts, sym, SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM t SAMPLE BY 1h ORDER BY ts, sym",
        poison,
        "clustered sparse sample by",
    );
}

/// AVG display scale follows PostgreSQL's `select_div_scale`: at least
/// 16 significant digits and at least the operand dscale, with at
/// least one fractional digit floor. These vectors are hardcoded from
/// PG `numeric.c`, not derived from the engine's generic path, so a
/// shared scale bug in both paths would still be caught.
#[test]
fn avg_scale_matches_postgresql_vectors() {
    let engine = Engine::in_memory();
    let cases: &[(&str, &str)] = &[
        // 3/1: first digits 3 > 1 -> qweight 0 -> rscale 16.
        ("3", "3.0000000000000000"),
        // 4/1: 4 > 1 -> rscale 16.
        ("1, 3", "2.0000000000000000"),
        // 3/3: first digits tie -> qweight -1 -> rscale 20.
        ("1, 1, 1", "1.00000000000000000000"),
        // 3.00/2: 3 > 2, dscale 2 -> rscale 16.
        ("1.00, 2.00", "1.5000000000000000"),
        // 103/2: 103 > 2 -> rscale 16.
        ("100, 3", "51.5000000000000000"),
    ];
    for (i, &(vals, want)) in cases.iter().enumerate() {
        let table = format!("a{i}");
        engine
            .execute(&format!(
                "CREATE TABLE {table} (ts TIMESTAMP, v NUMERIC(10,2))"
            ))
            .unwrap_or_else(|e| panic!("create {table}: {e}"));
        let rows: Vec<String> = vals
            .split(", ")
            .enumerate()
            .map(|(j, v)| format!("('2026-12-11 10:{j:02}:00', {v})"))
            .collect();
        engine
            .execute(&format!("INSERT INTO {table} VALUES {}", rows.join(", ")))
            .unwrap_or_else(|e| panic!("insert {table}: {e}"));
        let got = text(&engine, &format!("SELECT AVG(v) FROM {table}"));
        assert_eq!(got, vec![vec![Some(want.to_string())]], "AVG({vals})");
    }
}
