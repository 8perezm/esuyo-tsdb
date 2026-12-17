//! Phase 2b randomised tests: hash join vs a naive nested-loop
//! reference (seeded xorshift data, duplicates and NULL keys), and
//! stddev/variance accuracy with a large mean offset across many
//! partitions/chunks vs a two-pass reference.

use std::collections::BTreeMap;

use esuyo_tsdb::{Engine, QueryResult};

/// Deterministic xorshift64* generator (no external crates).
struct XorShift(u64);

impl XorShift {
    fn new(seed: u64) -> Self {
        XorShift(seed | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// Uniform float in [0, 1).
    fn unit_f64(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect(sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn insert_batches(engine: &Engine, table: &str, rows: &[String], batch: usize) {
    for chunk in rows.chunks(batch) {
        let sql = format!("INSERT INTO {table} VALUES {}", chunk.join(", "));
        engine.execute(&sql).expect("insert batch");
    }
}

/// One generated row: `(key, value)`; `None` key inserts SQL NULL.
type GenRow = (Option<i64>, i64);

fn gen_rows(rng: &mut XorShift, n: usize, key_space: u64) -> Vec<GenRow> {
    let mut rows = Vec::with_capacity(n);
    for _ in 0..n {
        let key = if rng.below(20) == 0 {
            None // 5% NULL keys (must never match)
        } else {
            Some(rng.below(key_space) as i64)
        };
        rows.push((key, rng.below(1_000_000) as i64));
    }
    rows
}

fn values_sql(rows: &[GenRow]) -> Vec<String> {
    rows.iter()
        .map(|(k, v)| {
            let ks = match k {
                Some(k) => k.to_string(),
                None => "NULL".to_string(),
            };
            format!("('2026-12-11 10:00:00', {ks}, {v})")
        })
        .collect()
}

/// Expected inner-join multiset `(a.v, b.w)` via a naive nested loop
/// within each equal-key block (blocks obtained by sorting; the pair
/// enumeration itself is the straightforward double loop).
fn expected_inner(a: &[GenRow], b: &[GenRow]) -> Vec<Vec<Option<String>>> {
    let mut a_sorted: Vec<GenRow> = a.to_vec();
    let mut b_sorted: Vec<GenRow> = b.to_vec();
    a_sorted.sort_by_key(|r| r.0);
    b_sorted.sort_by_key(|r| r.0);
    let mut out = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < a_sorted.len() && j < b_sorted.len() {
        match (a_sorted[i].0, b_sorted[j].0) {
            (Some(ka), Some(kb)) if ka == kb => {
                let (mut i2, mut j2) = (i, j);
                while i2 < a_sorted.len() && a_sorted[i2].0 == Some(ka) {
                    i2 += 1;
                }
                while j2 < b_sorted.len() && b_sorted[j2].0 == Some(kb) {
                    j2 += 1;
                }
                // Naive nested loop over the equal-key block.
                for x in &a_sorted[i..i2] {
                    for y in &b_sorted[j..j2] {
                        out.push(vec![Some(x.1.to_string()), Some(y.1.to_string())]);
                    }
                }
                i = i2;
                j = j2;
            }
            (Some(ka), Some(kb)) if ka < kb => {
                while i < a_sorted.len() && a_sorted[i].0.is_some_and(|k| k < kb) {
                    i += 1;
                }
            }
            (Some(ka), Some(kb)) if kb < ka => {
                while j < b_sorted.len() && b_sorted[j].0.is_some_and(|k| k < ka) {
                    j += 1;
                }
            }
            _ => {
                // NULL keys never match; skip the NULL block.
                if a_sorted[i].0.is_none() {
                    while i < a_sorted.len() && a_sorted[i].0.is_none() {
                        i += 1;
                    }
                }
                if b_sorted[j].0.is_none() {
                    while j < b_sorted.len() && b_sorted[j].0.is_none() {
                        j += 1;
                    }
                }
            }
        }
    }
    out
}

/// Expected left-join multiset `(a.v, b.w or NULL)`.
fn expected_left(a: &[GenRow], b: &[GenRow]) -> Vec<Vec<Option<String>>> {
    let by_key: BTreeMap<i64, Vec<i64>> = {
        let mut m: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
        for &(k, w) in b {
            if let Some(k) = k {
                m.entry(k).or_default().push(w);
            }
        }
        m
    };
    let mut out = Vec::new();
    for &(k, v) in a {
        match k.and_then(|k| by_key.get(&k)) {
            Some(ws) => {
                for &w in ws {
                    out.push(vec![Some(v.to_string()), Some(w.to_string())]);
                }
            }
            None => out.push(vec![Some(v.to_string()), None]),
        }
    }
    out
}

#[test]
fn hash_join_matches_naive_nested_loop_randomised() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE ja (ts TIMESTAMP, k LONG, v LONG)")
        .unwrap();
    engine
        .execute("CREATE TABLE jb (ts TIMESTAMP, k LONG, w LONG)")
        .unwrap();

    let mut rng = XorShift::new(0x853c_49e6_748f_ea9b);
    // 120k rows/side over a 50k key space: plenty of duplicates
    // (~2-3 rows per key per side) while keeping the joined output
    // (~300k rows) comfortably inside the debug time budget.
    let a = gen_rows(&mut rng, 120_000, 50_000);
    let b = gen_rows(&mut rng, 120_000, 50_000);
    insert_batches(&engine, "ja", &values_sql(&a), 1_000);
    insert_batches(&engine, "jb", &values_sql(&b), 1_000);

    // INNER JOIN (hash join in the engine) vs naive reference.
    let mut got = text_rows(&engine, "SELECT a.v, b.w FROM ja a JOIN jb b ON a.k = b.k");
    let mut want = expected_inner(&a, &b);
    assert!(!want.is_empty(), "expected some matches");
    got.sort();
    want.sort();
    assert_eq!(got.len(), want.len(), "inner join row count");
    assert_eq!(got, want, "inner join multiset mismatch");

    // LEFT JOIN vs naive reference (NULL keys never match; unmatched
    // left rows appear once with NULL right side).
    let mut got = text_rows(
        &engine,
        "SELECT a.v, b.w FROM ja a LEFT JOIN jb b ON a.k = b.k",
    );
    let mut want = expected_left(&a, &b);
    got.sort();
    want.sort();
    assert_eq!(got.len(), want.len(), "left join row count");
    assert_eq!(got, want, "left join multiset mismatch");

    // ---- streaming aggregate-over-join vs naive (same data) ----
    // Naive references computed directly from the generated rows.
    let by_key: BTreeMap<i64, Vec<i64>> = {
        let mut m: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
        for &(k, w) in &b {
            if let Some(k) = k {
                m.entry(k).or_default().push(w);
            }
        }
        m
    };
    let parse_i64 = |s: &Option<String>| -> i64 { s.as_deref().unwrap().parse().unwrap() };
    let parse_f64 = |s: &Option<String>| -> f64 { s.as_deref().unwrap().parse().unwrap() };

    // INNER aggregates (count/sum/avg/min/max over both sides).
    let (mut icount, mut isum_v, mut isum_w) = (0i64, 0i128, 0i128);
    let (mut imin_v, mut imax_w) = (i64::MAX, i64::MIN);
    let mut igroup: BTreeMap<i64, (i64, i128)> = BTreeMap::new();
    for &(k, v) in &a {
        if let Some(ws) = k.and_then(|key| by_key.get(&key)) {
            for &w in ws {
                icount += 1;
                isum_v += v as i128;
                isum_w += w as i128;
                imin_v = imin_v.min(v);
                imax_w = imax_w.max(w);
                let e = igroup.entry(k.unwrap()).or_insert((0, 0));
                e.0 += 1;
                e.1 += w as i128;
            }
        }
    }
    assert!(icount > 0);
    let (qr, stats) = engine
        .execute_with_stats(
            "SELECT COUNT(*), SUM(a.v), SUM(b.w), AVG(a.v), MIN(a.v), MAX(b.w) \
             FROM ja a JOIN jb b ON a.k = b.k",
        )
        .unwrap();
    assert_eq!(
        stats.materialised_join_rows, 0,
        "streaming pipeline must not materialise the join output"
    );
    let rows = match qr {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(parse_i64(&rows[0][0]), icount);
    assert_eq!(parse_i64(&rows[0][1]), isum_v as i64);
    assert_eq!(parse_i64(&rows[0][2]), isum_w as i64);
    let want_avg = isum_v as f64 / icount as f64;
    assert!(
        approx_eq_f64(parse_f64(&rows[0][3]), want_avg),
        "inner avg: got {}, want {want_avg}",
        rows[0][3].as_deref().unwrap()
    );
    assert_eq!(parse_i64(&rows[0][4]), imin_v);
    assert_eq!(parse_i64(&rows[0][5]), imax_w);

    // INNER GROUP BY on the left key.
    let mut got = text_rows(
        &engine,
        "SELECT a.k, COUNT(*), SUM(b.w) FROM ja a JOIN jb b ON a.k = b.k GROUP BY a.k",
    );
    let mut want: Vec<Vec<Option<String>>> = igroup
        .iter()
        .map(|(k, (c, s))| {
            vec![
                Some(k.to_string()),
                Some(c.to_string()),
                Some(s.to_string()),
            ]
        })
        .collect();
    got.sort();
    want.sort();
    assert_eq!(got, want, "inner group-by mismatch");

    // LEFT aggregates + GROUP BY (NULL keys / unmatched preserved rows).
    let (mut lcount, mut lcount_w, mut lsum_w) = (0i64, 0i64, 0i128);
    let (mut lmin_w, mut lmax_v) = (i64::MAX, i64::MIN);
    let mut lgroup: BTreeMap<Option<i64>, (i64, i64, i128)> = BTreeMap::new();
    for &(k, v) in &a {
        match k.and_then(|key| by_key.get(&key)) {
            Some(ws) => {
                for &w in ws {
                    lcount += 1;
                    lcount_w += 1;
                    lsum_w += w as i128;
                    lmin_w = lmin_w.min(w);
                    lmax_v = lmax_v.max(v);
                    let e = lgroup.entry(k).or_insert((0, 0, 0));
                    e.0 += 1;
                    e.1 += 1;
                    e.2 += w as i128;
                }
            }
            None => {
                lcount += 1;
                lmax_v = lmax_v.max(v);
                let e = lgroup.entry(k).or_insert((0, 0, 0));
                e.0 += 1;
            }
        }
    }
    let rows = text_rows(
        &engine,
        "SELECT COUNT(*), COUNT(b.w), SUM(b.w), MIN(b.w), MAX(a.v) \
         FROM ja a LEFT JOIN jb b ON a.k = b.k",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(parse_i64(&rows[0][0]), lcount);
    assert_eq!(parse_i64(&rows[0][1]), lcount_w);
    assert_eq!(parse_i64(&rows[0][2]), lsum_w as i64);
    assert_eq!(parse_i64(&rows[0][3]), lmin_w);
    assert_eq!(parse_i64(&rows[0][4]), lmax_v);

    let mut got = text_rows(
        &engine,
        "SELECT a.k, COUNT(*), COUNT(b.w), SUM(b.w) \
         FROM ja a LEFT JOIN jb b ON a.k = b.k GROUP BY a.k",
    );
    let mut want: Vec<Vec<Option<String>>> = lgroup
        .iter()
        .map(|(k, (c, cw, s))| {
            vec![
                k.map(|x| x.to_string()),
                Some(c.to_string()),
                Some(cw.to_string()),
                if *cw == 0 { None } else { Some(s.to_string()) },
            ]
        })
        .collect();
    got.sort();
    want.sort();
    assert_eq!(got, want, "left group-by mismatch");

    // ---- small-table edge cases: empty sides, one-sided keys ----
    engine
        .execute("CREATE TABLE sp (ts TIMESTAMP, k LONG, v LONG)")
        .unwrap();
    engine
        .execute("CREATE TABLE sq (ts TIMESTAMP, k LONG, w LONG)")
        .unwrap();
    engine
        .execute("CREATE TABLE se (ts TIMESTAMP, k LONG, x LONG)")
        .unwrap();
    engine
        .execute("INSERT INTO sp VALUES ('2026-12-11 10:00:00', 1, 10), ('2026-12-11 10:00:00', 1, 20), ('2026-12-11 10:00:00', 9, 90), ('2026-12-11 10:00:00', NULL, 7)")
        .unwrap();
    engine
        .execute("INSERT INTO sq VALUES ('2026-12-11 10:00:00', 1, 100), ('2026-12-11 10:00:00', 8, 800)")
        .unwrap();

    // Inner: only k=1 matches (twice); NULL key never matches.
    let rows = text_rows(
        &engine,
        "SELECT COUNT(*), SUM(p.v * q.w) FROM sp p JOIN sq q ON p.k = q.k",
    );
    assert_eq!(rows, vec![vec![Some("2".into()), Some("3000".into())]]);

    // Left: k=9 and NULL-key preserved rows are unmatched.
    let rows = text_rows(
        &engine,
        "SELECT COUNT(*), COUNT(q.w), SUM(q.w) FROM sp p LEFT JOIN sq q ON p.k = q.k",
    );
    assert_eq!(
        rows,
        vec![vec![Some("4".into()), Some("2".into()), Some("200".into())]]
    );

    // Empty probe side (inner and left) and empty build side.
    let rows = text_rows(
        &engine,
        "SELECT COUNT(*), SUM(q.w) FROM se p JOIN sq q ON p.k = q.k",
    );
    assert_eq!(rows, vec![vec![Some("0".into()), None]]);
    let rows = text_rows(
        &engine,
        "SELECT COUNT(*), SUM(q.w) FROM sq q JOIN se p ON p.k = q.k",
    );
    assert_eq!(rows, vec![vec![Some("0".into()), None]]);
    let rows = text_rows(
        &engine,
        "SELECT COUNT(*), COUNT(e.x), SUM(e.x) FROM sp p LEFT JOIN se e ON p.k = e.k",
    );
    assert_eq!(rows, vec![vec![Some("4".into()), Some("0".into()), None]]);
    let rows = text_rows(
        &engine,
        "SELECT COUNT(*) FROM se p LEFT JOIN sq q ON p.k = q.k",
    );
    assert_eq!(rows, vec![vec![Some("0".into())]]);

    // Fallback materialised path (derived probe+build) still counts
    // materialised join rows, proving the counter distinguishes paths.
    let (_, stats) = engine
        .execute_with_stats(
            "SELECT COUNT(*) FROM (SELECT k FROM sp) a JOIN (SELECT k FROM sq) b ON a.k = b.k",
        )
        .unwrap();
    assert!(
        stats.materialised_join_rows > 0,
        "materialised fallback should record joined rows, got {}",
        stats.materialised_join_rows
    );
}

fn approx_eq_f64(got: f64, want: f64) -> bool {
    (got - want).abs() <= 1e-9 * want.abs().max(1.0)
}

/// The fused `sum(col * col)` float kernel (both operands float
/// slices) must match the unfused expression path `sum((a + 0.0) * b)`
/// bit-for-bit within fp tolerance, including NULL operands/products,
/// masked and grouped forms, and the streaming-join gathered shape.
#[test]
fn fused_float_mul_sum_matches_unfused() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE fm (ts TIMESTAMP, g LONG, a DOUBLE, b DOUBLE)")
        .unwrap();
    engine
        .execute(
            "INSERT INTO fm VALUES \
             ('2026-12-11 10:00:00', 1, 2.0, 3.0), \
             ('2026-12-11 10:00:00', 1, NULL, 3.0), \
             ('2026-12-11 10:00:00', 1, 4.0, NULL), \
             ('2026-12-11 10:00:00', 2, -1.5, 2.0), \
             ('2026-12-11 10:00:00', 2, 0.0, 5.0), \
             ('2026-12-11 10:00:00', 2, 100.0, 0.5), \
             ('2026-12-11 10:00:00', 3, NULL, NULL)",
        )
        .unwrap();
    let parse = |s: &Option<String>| -> f64 { s.as_deref().unwrap().parse().unwrap() };

    // Ungrouped SUM/AVG: non-NULL products are 6, -3, 0, 50.
    let fused = text_rows(&engine, "SELECT SUM(a * b), AVG(a * b) FROM fm");
    let plain = text_rows(
        &engine,
        "SELECT SUM((a + 0.0) * b), AVG((a + 0.0) * b) FROM fm",
    );
    assert_eq!(fused.len(), 1);
    assert!(
        approx_eq_f64(parse(&fused[0][0]), 53.0),
        "fused sum {fused:?}"
    );
    assert!(
        approx_eq_f64(parse(&fused[0][1]), 13.25),
        "fused avg {fused:?}"
    );
    assert!(approx_eq_f64(parse(&fused[0][0]), parse(&plain[0][0])));
    assert!(approx_eq_f64(parse(&fused[0][1]), parse(&plain[0][1])));

    // Masked sum (g >= 2): -3 + 0 + 50.
    let fused = text_rows(&engine, "SELECT SUM(a * b) FROM fm WHERE g >= 2");
    assert!(approx_eq_f64(parse(&fused[0][0]), 47.0), "masked {fused:?}");

    // Grouped: group 3 is all-NULL products -> NULL sum/avg.
    let fused = text_rows(
        &engine,
        "SELECT g, SUM(a * b), AVG(a * b) FROM fm GROUP BY g",
    );
    let plain = text_rows(
        &engine,
        "SELECT g, SUM((a + 0.0) * b), AVG((a + 0.0) * b) FROM fm GROUP BY g",
    );
    let mut fused = fused;
    let mut plain = plain;
    fused.sort();
    plain.sort();
    assert_eq!(fused.len(), plain.len());
    for (f, p) in fused.iter().zip(plain.iter()) {
        assert_eq!(f[0], p[0]);
        for col in 1..=2 {
            match (&f[col], &p[col]) {
                (Some(fs), Some(ps)) => assert!(
                    approx_eq_f64(fs.parse().unwrap(), ps.parse().unwrap()),
                    "group {:?} col {col}: {f:?} vs {p:?}",
                    f[0]
                ),
                (None, None) => {}
                _ => panic!("null mismatch: {f:?} vs {p:?}"),
            }
        }
    }
    let g3 = fused.iter().find(|r| r[0].as_deref() == Some("3")).unwrap();
    assert_eq!(g3[1], None, "all-NULL group sum must be NULL: {g3:?}");
    assert_eq!(g3[2], None, "all-NULL group avg must be NULL: {g3:?}");

    // Streaming-join gathered shape: px (probe, prefix copy) multiplied
    // by mult (build gather), both float slices.
    engine
        .execute("CREATE TABLE jx (ts TIMESTAMP, k LONG, px DOUBLE)")
        .unwrap();
    engine
        .execute("CREATE TABLE jy (ts TIMESTAMP, k LONG, mult DOUBLE)")
        .unwrap();
    engine
        .execute(
            "INSERT INTO jx VALUES \
             ('2026-12-11 10:00:00', 1, 2.0), \
             ('2026-12-11 10:00:00', 1, 4.0), \
             ('2026-12-11 10:00:00', 2, NULL), \
             ('2026-12-11 10:00:00', 3, 5.0)",
        )
        .unwrap();
    engine
        .execute(
            "INSERT INTO jy VALUES \
             ('2026-12-11 10:00:00', 1, 10.0), \
             ('2026-12-11 10:00:00', 2, 7.0)",
        )
        .unwrap();
    let fused = text_rows(
        &engine,
        "SELECT SUM(x.px * y.mult), AVG(x.px * y.mult) FROM jx x JOIN jy y ON x.k = y.k",
    );
    let plain = text_rows(
        &engine,
        "SELECT SUM((x.px + 0.0) * y.mult), AVG((x.px + 0.0) * y.mult) \
         FROM jx x JOIN jy y ON x.k = y.k",
    );
    // Matched products: 2*10 + 4*10 = 60 over 2 rows (NULL px row joins
    // on k=2 but its product is NULL; k=3 has no build match).
    assert!(
        approx_eq_f64(parse(&fused[0][0]), 60.0),
        "join fused {fused:?}"
    );
    assert!(
        approx_eq_f64(parse(&fused[0][1]), 30.0),
        "join fused avg {fused:?}"
    );
    assert!(approx_eq_f64(parse(&fused[0][0]), parse(&plain[0][0])));
    assert!(approx_eq_f64(parse(&fused[0][1]), parse(&plain[0][1])));
}

/// Two-pass reference sample variance/stddev. The first pass shifts by
/// the first sample so the reference mean itself is accurate at a
/// 1e9 offset (a plain `sum/n` reference would carry ~1e-9 relative
/// error of its own, comparable to the Welford result).
fn two_pass(xs: &[f64]) -> (f64, f64) {
    let n = xs.len() as f64;
    let shift = xs.first().copied().unwrap_or(0.0);
    let mean = xs.iter().map(|x| x - shift).sum::<f64>() / n;
    let m2: f64 = xs
        .iter()
        .map(|x| {
            let d = (x - shift) - mean;
            d * d
        })
        .sum();
    let var_samp = m2 / (n - 1.0);
    (var_samp, var_samp.sqrt())
}

fn approx_eq(got: f64, want: f64, rel: f64) -> bool {
    (got - want).abs() <= rel * want.abs().max(1.0)
}

#[test]
fn stddev_large_offset_matches_two_pass() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE mo (ts TIMESTAMP, g LONG, x DOUBLE)")
        .unwrap();

    let mut rng = XorShift::new(0x9e37_79b9_7f4a_7c15);
    // 300k rows over 10 monthly partitions (also several chunk tasks),
    // values clustered at 1e9 with O(1) noise: a naive
    // sum/sum-of-squares accumulator loses ~all precision here, while
    // Welford/Chan merging must stay accurate.
    let n = 300_000usize;
    let mut xs: Vec<f64> = Vec::with_capacity(n);
    let mut by_group: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    let mut rows_sql: Vec<String> = Vec::with_capacity(n);
    for i in 0..n {
        let g = (i % 7) as i64;
        let x = 1.0e9 + (rng.unit_f64() * 2.0 - 1.0);
        xs.push(x);
        by_group.entry(g).or_default().push(x);
        let month = 1 + (i % 10);
        let day = 1 + (i % 28);
        rows_sql.push(format!("('2026-{month:02}-{day:02} 10:00:00', {g}, {x})"));
    }
    insert_batches(&engine, "mo", &rows_sql, 1_000);

    let rows = text_rows(&engine, "SELECT STDDEV_SAMP(x), VAR_SAMP(x) FROM mo");
    assert_eq!(rows.len(), 1);
    let got_std: f64 = rows[0][0].as_deref().unwrap().parse().unwrap();
    let got_var: f64 = rows[0][1].as_deref().unwrap().parse().unwrap();
    let (want_var, want_std) = two_pass(&xs);
    // Tolerance is 1e-7 (not the older 1e-9): the transition now
    // follows PostgreSQL's own sum-based Welford (round-3 F2/F3
    // fit), whose per-step mean recomputation from the running sum
    // loses ~1e-9 relative here — matching PG bit-for-bit on small
    // inputs is worth more than beating its large-offset error.
    // A naive sum/sum-of-squares would be off by orders of
    // magnitude, which this still catches.
    assert!(
        approx_eq(got_var, want_var, 1e-7),
        "var_samp: got {got_var}, two-pass {want_var}"
    );
    assert!(
        approx_eq(got_std, want_std, 1e-7),
        "stddev_samp: got {got_std}, two-pass {want_std}"
    );

    // Per-group accuracy through GROUP BY merging.
    let rows = text_rows(
        &engine,
        "SELECT g, STDDEV_SAMP(x) FROM mo GROUP BY g ORDER BY g",
    );
    assert_eq!(rows.len(), 7);
    for row in &rows {
        let g: i64 = row[0].as_deref().unwrap().parse().unwrap();
        let got: f64 = row[1].as_deref().unwrap().parse().unwrap();
        let (_, want) = two_pass(&by_group[&g]);
        assert!(
            approx_eq(got, want, 1e-7),
            "group {g}: got {got}, two-pass {want}"
        );
    }
}
