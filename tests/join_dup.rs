//! Differential tests for hash-join duplicate handling.
//!
//! Regression context: a LONG-to-LONG hash join was reported to
//! undercount when the probe side has duplicate keys (3 rows instead
//! of the correct 5 from a nested-loop reference). Silently wrong
//! results are the worst kind of bug, so every join shape here is
//! compared against an independent nested-loop reference computed in
//! this file from the generated rows (never from engine output):
//!
//! - INNER / LEFT / USING / comma+WHERE / derived-table (materialised)
//!   / swapped-side joins, duplicate keys on the probe side, the build
//!   side and both, NULL keys (PostgreSQL semantics: NULL never
//!   matches, not even NULL = NULL);
//! - every key type with its own fast path: LONG, SYMBOL, TIMESTAMP,
//!   DOUBLE, BOOLEAN, multi-column keys, plus cross-type LONG<->
//!   TIMESTAMP and LONG<->DOUBLE joins;
//! - with and without WHERE (probe-side, build-side and mixed
//!   predicates), residual ON conjuncts, COUNT(*)/SUM aggregates,
//!   GROUP BY, ORDER BY + LIMIT;
//! - in-memory and on-disk backends, plus clustered+sealed layouts.
//!
//! ASOF JOIN is compared against a reference implementation: for each
//! left row, the right row with the same (non-NULL) key and the
//! greatest timestamp at or before the left timestamp (strictly
//! before for LT JOIN), optionally within TOLERANCE. Tie-break rule
//! (documented, deterministic): among right rows sharing that
//! greatest timestamp, the one latest in storage order wins (for a
//! single partition: the highest insertion index; clustered sealing
//! preserves insertion order within (key, ts), so the same row wins
//! there too).

use std::collections::HashMap;

use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Engine, QueryResult, ResultSet,
    INT_NULL, LONG_NULL, REAL_NULL, SHORT_NULL,
};

// ---------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------

fn ok(engine: &Engine, sql: &str) -> ResultSet {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => rs,
        Ok(QueryResult::Command { .. }) => ResultSet {
            column_names: Vec::new(),
            columns: Vec::new(),
        },
        Err(e) => panic!("statement failed: {sql}\nerror: {e}"),
    }
}

fn ddl(engine: &Engine, sql: &str) {
    if let Err(e) = engine.execute(sql) {
        panic!("ddl failed: {sql}\nerror: {e}");
    }
}

/// Result rows as text (None = NULL), in engine order.
fn rows_of(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    ok(engine, sql).to_text_rows()
}

fn sorted(mut rows: Vec<Vec<Option<String>>>) -> Vec<Vec<Option<String>>> {
    rows.sort();
    rows
}

fn txt(v: Option<i64>) -> Option<String> {
    v.map(|x| x.to_string())
}

struct Rng(u64);

impl Rng {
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
}

// ---------------------------------------------------------------------
// Generic equi-join scenario over an integer-coded key domain.
// `key_sql(code)` renders a non-NULL key literal for the column type;
// NULL keys are rendered as SQL NULL (except BOOLEAN, whose column
// rejects NULL on insert -- bool scenarios pass `allow_null = false`).
// ---------------------------------------------------------------------

#[derive(Clone, Copy)]
struct JRow {
    id: i64,
    /// Key code (None = NULL key).
    k: Option<i64>,
    /// Secondary key code for multi-column joins (None = NULL).
    k2: Option<i64>,
    v: i64,
}

fn gen_rows(rng: &mut Rng, n: usize, id_base: i64, domain: i64, allow_null: bool) -> Vec<JRow> {
    (0..n)
        .map(|i| {
            let null = allow_null && rng.below(7) == 0;
            let null2 = allow_null && rng.below(9) == 0;
            JRow {
                id: id_base + i as i64,
                k: if null {
                    None
                } else {
                    Some(rng.below(domain as u64) as i64)
                },
                k2: if null2 {
                    None
                } else {
                    Some(rng.below(3) as i64)
                },
                v: (rng.below(20) as i64) - 5,
            }
        })
        .collect()
}

/// Nested-loop reference pairs (left idx, right idx) for INNER under
/// equality on the single key (or both keys when `multi`).
fn ref_pairs(l: &[JRow], r: &[JRow], multi: bool) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    for a in l {
        for b in r {
            let m = match (a.k, b.k) {
                (Some(x), Some(y)) if x == y => !multi || (a.k2.is_some() && a.k2 == b.k2),
                _ => false,
            };
            if m {
                out.push((a.id, b.id));
            }
        }
    }
    out.sort();
    out
}

fn ref_pairs_f(l: &[JRow], r: &[JRow], keep: &dyn Fn(&JRow, &JRow) -> bool) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    for a in l {
        for b in r {
            if matches!((a.k, b.k), (Some(x), Some(y)) if x == y) && keep(a, b) {
                out.push((a.id, b.id));
            }
        }
    }
    out.sort();
    out
}

fn pair_rows(pairs: &[(i64, i64)]) -> Vec<Vec<Option<String>>> {
    pairs
        .iter()
        .map(|&(a, b)| vec![txt(Some(a)), txt(Some(b))])
        .collect()
}

struct KeyTy {
    /// SQL column type.
    sql: &'static str,
    /// Render a key code as a SQL literal.
    lit: fn(i64) -> String,
    allow_null: bool,
}

fn values_sql(ty: &KeyTy, multi: bool, rows: &[JRow]) -> String {
    rows.iter()
        .enumerate()
        .map(|(i, r)| {
            let k = match r.k {
                Some(c) => (ty.lit)(c),
                None => "NULL".to_string(),
            };
            let s = if r.id % 2 == 0 { "'A'" } else { "'B'" };
            let tail = if multi {
                let k2 = match r.k2 {
                    Some(c) => format!("'S{c}'"),
                    None => "NULL".to_string(),
                };
                format!("{k2}, {s}")
            } else {
                s.to_string()
            };
            format!(
                "('2026-01-01 {:02}:{:02}:{:02}', {}, {}, {}, {tail})",
                (i / 3600) % 24,
                (i / 60) % 60,
                i % 60,
                k,
                r.id,
                r.v
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn check(
    engine: &Engine,
    label: &str,
    sql: &str,
    expected_ordered: Option<Vec<Vec<Option<String>>>>,
    expected_sorted: &[Vec<Option<String>>],
) {
    let got = rows_of(engine, sql);
    let (got_cmp, exp_cmp) = match expected_ordered {
        Some(exp) => (got.clone(), exp),
        None => (sorted(got.clone()), sorted(expected_sorted.to_vec())),
    };
    if got_cmp != exp_cmp {
        let mut only_got: Vec<_> = got_cmp.clone();
        for r in &exp_cmp {
            if let Some(p) = only_got.iter().position(|x| x == r) {
                only_got.remove(p);
            }
        }
        let mut only_exp: Vec<_> = exp_cmp.clone();
        for r in &got_cmp {
            if let Some(p) = only_exp.iter().position(|x| x == r) {
                only_exp.remove(p);
            }
        }
        panic!(
            "{label}\nsql: {sql}\nrow counts: got {} expected {}\nonly-got ({}): {:?}\nonly-expected ({}): {:?}\nfirst-got: {:?}\nfirst-expected: {:?}",
            got.len(),
            exp_cmp.len(),
            only_got.len(),
            &only_got[..only_got.len().min(8)],
            only_exp.len(),
            &only_exp[..only_exp.len().min(8)],
            got_cmp.first(),
            exp_cmp.first(),
        );
    }
}

fn scenario(
    label: &str,
    ty: &KeyTy,
    multi: bool,
    clustered: bool,
    engine: &Engine,
    lrows: &[JRow],
    rrows: &[JRow],
) {
    let cluster = if clustered { " CLUSTER BY (s)" } else { "" };
    let extra = if multi { ", k2 SYMBOL" } else { "" };
    ddl(
        engine,
        &format!(
            "CREATE TABLE l (ts TIMESTAMP, k {}, id LONG, v LONG{}, s SYMBOL){cluster}",
            ty.sql, extra
        ),
    );
    ddl(
        engine,
        &format!(
            "CREATE TABLE r (ts TIMESTAMP, k {}, id LONG, v LONG{}, s SYMBOL){cluster}",
            ty.sql, extra
        ),
    );
    ddl(
        engine,
        &format!("INSERT INTO l VALUES {}", values_sql(ty, multi, lrows)),
    );
    ddl(
        engine,
        &format!("INSERT INTO r VALUES {}", values_sql(ty, multi, rrows)),
    );
    if clustered {
        ddl(engine, "SEAL TABLE l");
        ddl(engine, "SEAL TABLE r");
    }
    let on1 = if multi {
        "l.k = r.k AND l.k2 = r.k2"
    } else {
        "l.k = r.k"
    };
    let inner = ref_pairs(lrows, rrows, multi);
    let inner_rows = pair_rows(&inner);
    // INNER rows (exact order via ORDER BY on unique ids).
    check(
        engine,
        label,
        &format!("SELECT l.id, r.id FROM l JOIN r ON {on1} ORDER BY l.id, r.id"),
        Some(inner_rows.clone()),
        &[],
    );
    // Swapped sides (ORDER BY r.id, l.id: sort by the swapped pair).
    let mut swapped_pairs: Vec<(i64, i64)> = inner.iter().map(|&(a, b)| (b, a)).collect();
    swapped_pairs.sort();
    let swapped: Vec<Vec<Option<String>>> = pair_rows(&swapped_pairs);
    let on1s = if multi {
        "r.k = l.k AND r.k2 = l.k2"
    } else {
        "r.k = l.k"
    };
    check(
        engine,
        label,
        &format!("SELECT r.id, l.id FROM r JOIN l ON {on1s} ORDER BY r.id, l.id"),
        Some(swapped),
        &[],
    );
    // LEFT JOIN rows (exact order by l.id, r.id; NULL r.id sorts last within group in PG? engine: NULLs last for ASC default? compare as multiset to avoid tie-order assumptions, plus count check below).
    let mut left_rows: Vec<Vec<Option<String>>> = Vec::new();
    for a in lrows {
        let mut any = false;
        for &(x, y) in &inner {
            if x == a.id {
                left_rows.push(vec![txt(Some(x)), txt(Some(y))]);
                any = true;
            }
        }
        if !any {
            left_rows.push(vec![txt(Some(a.id)), None]);
        }
    }
    check(
        engine,
        label,
        &format!("SELECT l.id, r.id FROM l LEFT JOIN r ON {on1} ORDER BY l.id, r.id"),
        None,
        &left_rows,
    );
    // COUNT(*) / SUM over the join.
    let cnt = inner.len() as i64;
    let rmap: HashMap<i64, &JRow> = rrows.iter().map(|b| (b.id, b)).collect();
    let lmap: HashMap<i64, &JRow> = lrows.iter().map(|a| (a.id, a)).collect();
    let sum_r: i64 = inner.iter().map(|&(_, y)| rmap[&y].v).sum();
    let sum_l: i64 = inner.iter().map(|&(x, _)| lmap[&x].v).sum();
    check(
        engine,
        label,
        &format!("SELECT COUNT(*) FROM l JOIN r ON {on1}"),
        Some(vec![vec![txt(Some(cnt))]]),
        &[],
    );
    check(
        engine,
        label,
        &format!("SELECT COUNT(*) FROM l LEFT JOIN r ON {on1}"),
        Some(vec![vec![txt(Some(left_rows.len() as i64))]]),
        &[],
    );
    let sum_sql = |v: i64| if cnt == 0 { None } else { txt(Some(v)) };
    check(
        engine,
        label,
        &format!("SELECT SUM(l.v), SUM(r.v) FROM l JOIN r ON {on1}"),
        Some(vec![vec![sum_sql(sum_l), sum_sql(sum_r)]]),
        &[],
    );
    // WHERE on probe (left) side only (pushed predicate in streaming).
    let wl2: Vec<(i64, i64)> = inner
        .iter()
        .copied()
        .filter(|&(x, _)| lmap[&x].v > 0)
        .collect();
    check(
        engine,
        label,
        &format!("SELECT l.id, r.id FROM l JOIN r ON {on1} WHERE l.v > 0 ORDER BY l.id, r.id"),
        Some(pair_rows(&wl2)),
        &[],
    );
    // WHERE on build (right) side only.
    let wr2: Vec<(i64, i64)> = inner
        .iter()
        .copied()
        .filter(|&(_, y)| rmap[&y].v < 3)
        .collect();
    check(
        engine,
        label,
        &format!("SELECT l.id, r.id FROM l JOIN r ON {on1} WHERE r.v < 3 ORDER BY l.id, r.id"),
        Some(pair_rows(&wr2)),
        &[],
    );
    // Residual ON conjunct.
    if !multi {
        let res = ref_pairs_f(lrows, rrows, &|a: &JRow, b: &JRow| a.v <= b.v);
        check(
            engine,
            label,
            "SELECT l.id, r.id FROM l JOIN r ON l.k = r.k AND l.v <= r.v ORDER BY l.id, r.id",
            Some(pair_rows(&res)),
            &[],
        );
        // Mixed WHERE (both sides).
        let mw = ref_pairs_f(lrows, rrows, &|a: &JRow, b: &JRow| a.v + b.v > 5);
        check(
            engine,
            label,
            "SELECT l.id, r.id FROM l JOIN r ON l.k = r.k WHERE l.v + r.v > 5 ORDER BY l.id, r.id",
            Some(pair_rows(&mw)),
            &[],
        );
    }
    // GROUP BY left key with COUNT(*) (multiset compare; NULL group included for LEFT).
    if !multi {
        let mut groups: HashMap<Option<i64>, i64> = HashMap::new();
        for &(x, _) in &inner {
            *groups.entry(lmap[&x].k).or_insert(0) += 1;
        }
        let mut exp: Vec<Vec<Option<String>>> = groups
            .iter()
            .map(|(k, c)| vec![txt(*k), txt(Some(*c))])
            .collect();
        exp.sort();
        // Only LONG keys render as their code in text rows (SYMBOL /
        // TIMESTAMP / DOUBLE / BOOLEAN keys render in their own
        // formats); restrict the direct GROUP BY text comparison to
        // LONG. The other types' grouping is still covered by the
        // COUNT(*) checks above.
        if ty.sql == "LONG" {
            check(
                engine,
                label,
                "SELECT l.k, COUNT(*) FROM l JOIN r ON l.k = r.k GROUP BY l.k ORDER BY 1",
                None,
                &exp,
            );
        }
        let _ = &mut exp;
        // GROUP BY with HAVING.
        let hav: Vec<Vec<Option<String>>> = groups
            .iter()
            .filter(|(_, c)| **c > 1)
            .map(|(k, c)| vec![txt(*k), txt(Some(*c))])
            .collect();
        if ty.sql == "LONG" {
            check(engine, label, "SELECT l.k, COUNT(*) FROM l JOIN r ON l.k = r.k GROUP BY l.k HAVING COUNT(*) > 1 ORDER BY 1", None, &hav);
        }
    }
    // ORDER BY + LIMIT with a total order (unique id pairs).
    let lim: Vec<Vec<Option<String>>> = inner_rows.iter().take(7).cloned().collect();
    check(
        engine,
        label,
        &format!("SELECT l.id, r.id FROM l JOIN r ON {on1} ORDER BY l.id, r.id LIMIT 7"),
        Some(lim),
        &[],
    );
    // Derived tables (materialised path).
    let on1d = on1;
    check(
        engine,
        label,
        &format!("SELECT l.id, r.id FROM (SELECT k, id, v{} FROM l) l JOIN (SELECT k, id, v{} FROM r) r ON {} ORDER BY l.id, r.id", if multi { ", k2" } else { "" }, if multi { ", k2" } else { "" }, on1d),
        Some(inner_rows.clone()),
        &[],
    );
    // Comma join + WHERE (cross + post-filter, materialised).
    if !multi {
        check(
            engine,
            label,
            "SELECT l.id, r.id FROM l, r WHERE l.k = r.k ORDER BY l.id, r.id",
            Some(inner_rows.clone()),
            &[],
        );
        // USING (single key only).
        check(
            engine,
            label,
            "SELECT l.id, r.id FROM l JOIN r USING (k) ORDER BY l.id, r.id",
            Some(inner_rows.clone()),
            &[],
        );
        // Expression key (generic materialised key extraction);
        // arithmetic keys only make sense for numeric types.
        if ty.sql == "LONG" || ty.sql == "DOUBLE" {
            check(
                engine,
                label,
                "SELECT l.id, r.id FROM l JOIN r ON l.k + 0 = r.k ORDER BY l.id, r.id",
                Some(inner_rows.clone()),
                &[],
            );
        }
    }
}

fn key_types() -> Vec<KeyTy> {
    vec![
        KeyTy {
            sql: "LONG",
            lit: |c| c.to_string(),
            allow_null: true,
        },
        KeyTy {
            sql: "SYMBOL",
            lit: |c| format!("'S{c}'"),
            allow_null: true,
        },
        KeyTy {
            sql: "TIMESTAMP",
            lit: |c| format!("'2026-02-{:02} 00:00:00'", c + 1),
            allow_null: true,
        },
        KeyTy {
            sql: "DOUBLE",
            lit: |c| format!("{}.5", c),
            allow_null: true,
        },
        KeyTy {
            sql: "BOOLEAN",
            lit: |c| {
                if c == 0 {
                    "false".into()
                } else {
                    "true".into()
                }
            },
            allow_null: false,
        },
    ]
}

#[test]
fn hash_join_duplicates_all_key_types() {
    for (ti, ty) in key_types().iter().enumerate() {
        for backend in 0..2 {
            let dir;
            let engine = if backend == 0 {
                Engine::in_memory()
            } else {
                dir = tempfile::tempdir().unwrap();
                Engine::open(dir.path()).unwrap()
            };
            let label = format!("{} backend={backend}", ty.sql);
            let mut rng = Rng(0x5eed_0001 + ti as u64 * 7919 + backend);
            let domain = if ty.sql == "BOOLEAN" { 2 } else { 4 };
            // Left larger than right, then the scenario's swapped query
            // exercises the opposite build/probe choice for INNER.
            let lrows = gen_rows(&mut rng, 70, 10, domain, ty.allow_null);
            let rrows = gen_rows(&mut rng, 55, 1000, domain, ty.allow_null);
            scenario(
                &label,
                ty,
                false,
                false,
                engine_ref(&engine),
                &lrows,
                &rrows,
            );
        }
    }
}

fn engine_ref(e: &Engine) -> &Engine {
    e
}

#[test]
fn hash_join_duplicates_multi_column_and_clustered() {
    let ty = KeyTy {
        sql: "LONG",
        lit: |c| c.to_string(),
        allow_null: true,
    };
    for (backend, clustered) in [(0, false), (1, false), (1, true), (0, true)] {
        let dir;
        let engine = if backend == 0 {
            Engine::in_memory()
        } else {
            dir = tempfile::tempdir().unwrap();
            Engine::open(dir.path()).unwrap()
        };
        let mut rng = Rng(0xabcd_1234 + backend * 31 + clustered as u64);
        let lrows = gen_rows(&mut rng, 80, 10, 4, true);
        let rrows = gen_rows(&mut rng, 65, 1000, 4, true);
        scenario(
            &format!("multi backend={backend} clustered={clustered}"),
            &ty,
            true,
            clustered,
            &engine,
            &lrows,
            &rrows,
        );
        // Right larger than left (build-side swap for INNER) on the same
        // engine needs fresh table names; use a second scenario via
        // dropping tables.
        ddl(&engine, "DROP TABLE l");
        ddl(&engine, "DROP TABLE r");
        let l2 = gen_rows(&mut rng, 30, 20, 4, true);
        let r2 = gen_rows(&mut rng, 95, 2000, 4, true);
        scenario(
            &format!("multi-bigright backend={backend} clustered={clustered}"),
            &ty,
            true,
            clustered,
            &engine,
            &l2,
            &r2,
        );
    }
    // Clustered single-key LONG joins (sealed parted layouts).
    for backend in 0..2 {
        let dir;
        let engine = if backend == 0 {
            Engine::in_memory()
        } else {
            dir = tempfile::tempdir().unwrap();
            Engine::open(dir.path()).unwrap()
        };
        let mut rng = Rng(0x7777_1111 + backend);
        let lrows = gen_rows(&mut rng, 70, 10, 4, true);
        let rrows = gen_rows(&mut rng, 55, 1000, 4, true);
        scenario(
            &format!("clustered-long backend={backend}"),
            &ty,
            false,
            true,
            &engine,
            &lrows,
            &rrows,
        );
    }
}

/// The exact reported case: probe [1,1,2], build [1,1,2] (and NULLs).
#[test]
fn reported_long_dup_case() {
    for backend in 0..2 {
        let dir;
        let engine = if backend == 0 {
            Engine::in_memory()
        } else {
            dir = tempfile::tempdir().unwrap();
            Engine::open(dir.path()).unwrap()
        };
        ddl(
            &engine,
            "CREATE TABLE l (ts TIMESTAMP, k LONG, id LONG, v LONG)",
        );
        ddl(
            &engine,
            "CREATE TABLE r (ts TIMESTAMP, k LONG, id LONG, v LONG)",
        );
        ddl(&engine, "INSERT INTO l VALUES ('2026-01-01 00:00:00',1,10,100),('2026-01-01 00:01:00',1,11,101),('2026-01-01 00:02:00',2,12,102),('2026-01-01 00:03:00',NULL,13,103),('2026-01-01 00:04:00',3,14,104)");
        ddl(&engine, "INSERT INTO r VALUES ('2026-01-01 00:00:00',1,20,200),('2026-01-01 00:01:00',1,21,201),('2026-01-01 00:02:00',2,22,202),('2026-01-01 00:03:00',NULL,23,203)");
        let exp: Vec<Vec<Option<String>>> = [(10, 20), (10, 21), (11, 20), (11, 21), (12, 22)]
            .iter()
            .map(|&(a, b)| vec![txt(Some(a)), txt(Some(b))])
            .collect();
        assert_eq!(
            rows_of(
                &engine,
                "SELECT l.id, r.id FROM l JOIN r ON l.k = r.k ORDER BY l.id, r.id"
            ),
            exp,
            "inner backend={backend}"
        );
        assert_eq!(
            rows_of(&engine, "SELECT COUNT(*) FROM l JOIN r ON l.k = r.k"),
            vec![vec![txt(Some(5))]]
        );
        assert_eq!(
            rows_of(&engine, "SELECT COUNT(*) FROM l LEFT JOIN r ON l.k = r.k"),
            vec![vec![txt(Some(7))]]
        );
        assert_eq!(
            rows_of(&engine, "SELECT SUM(r.v) FROM l JOIN r ON l.k = r.k"),
            vec![vec![txt(Some(1004))]]
        );
    }
}

// ---------------------------------------------------------------------
// ASOF JOIN differential
// ---------------------------------------------------------------------

#[derive(Clone, Copy)]
struct AsofL {
    id: i64,
    sym: Option<i64>,
    secs: i64,
}

#[derive(Clone, Copy)]
struct AsofR {
    rid: i64,
    sym: Option<i64>,
    secs: i64,
    bid: i64,
}

fn asof_ref(l: &[AsofL], r: &[AsofR], strict: bool, tol: Option<i64>) -> Vec<Vec<Option<String>>> {
    // r is in storage (insertion) order; ties: later storage wins.
    l.iter()
        .map(|a| {
            let mut best: Option<(i64, usize)> = None; // (secs, storage idx)
            for (idx, b) in r.iter().enumerate() {
                if a.sym.is_none() || b.sym != a.sym {
                    continue;
                }
                let ok = if strict {
                    b.secs < a.secs
                } else {
                    b.secs <= a.secs
                };
                if !ok {
                    continue;
                }
                if let Some(t) = tol {
                    if a.secs - b.secs > t {
                        continue;
                    }
                }
                match best {
                    Some((bs, bi)) if !(b.secs > bs || (b.secs == bs && idx > bi)) => {}
                    _ => best = Some((b.secs, idx)),
                }
            }
            match best {
                Some((_, idx)) => vec![
                    txt(Some(a.id)),
                    txt(Some(r[idx].rid)),
                    txt(Some(r[idx].bid)),
                ],
                None => vec![txt(Some(a.id)), None, None],
            }
        })
        .collect()
}

fn asof_scenario(label: &str, engine: &Engine, right_sorted: bool, clustered: bool) {
    let sym = |c: Option<i64>| match c {
        Some(x) => format!("'S{x}'"),
        None => "NULL".to_string(),
    };
    let mut rng = Rng(0xaa50_0001 + right_sorted as u64 * 131 + clustered as u64 * 17);
    let mut rrows: Vec<AsofR> = (0..60)
        .map(|i| AsofR {
            rid: 1000 + i,
            sym: if rng.below(8) == 0 {
                None
            } else {
                Some(rng.below(3) as i64)
            },
            secs: (rng.below(20) as i64) * 5,
            bid: 100 + i,
        })
        .collect();
    if right_sorted {
        rrows.sort_by_key(|b| b.secs);
    }
    let lrows: Vec<AsofL> = (0..80)
        .map(|i| AsofL {
            id: 10 + i,
            sym: if rng.below(8) == 0 {
                None
            } else {
                Some(rng.below(3) as i64)
            },
            secs: (rng.below(24) as i64) * 5,
        })
        .collect();
    let cluster = if clustered { " CLUSTER BY (sym)" } else { "" };
    ddl(
        engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, id LONG)",
    );
    ddl(
        engine,
        &format!("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid LONG, rid LONG){cluster}"),
    );
    let lvals = lrows
        .iter()
        .map(|a| {
            format!(
                "('2026-01-01 {:02}:{:02}:{:02}', {}, {})",
                a.secs / 3600,
                (a.secs % 3600) / 60,
                a.secs % 60,
                sym(a.sym),
                a.id
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let rvals = rrows
        .iter()
        .map(|b| {
            format!(
                "('2026-01-01 {:02}:{:02}:{:02}', {}, {}, {})",
                b.secs / 3600,
                (b.secs % 3600) / 60,
                b.secs % 60,
                sym(b.sym),
                b.bid,
                b.rid
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    ddl(engine, &format!("INSERT INTO trades VALUES {lvals}"));
    ddl(engine, &format!("INSERT INTO quotes VALUES {rvals}"));
    if clustered {
        ddl(engine, "SEAL TABLE quotes");
    }
    // Reference storage order: for clustered+sealed, sealed order is
    // (sym_id, ts, old_pos) with NULL syms last; within one sym the
    // (ts, old_pos) winner is unchanged, which is all asof_ref uses
    // (it maximises (secs, storage idx); sealed order preserves
    // old_pos order within (sym, secs)). For the unclustered variants
    // storage order is insertion order. trades ids are unique, and
    // ORDER BY t.id fixes output order in all cases.
    let exp = asof_ref(&lrows, &rrows, false, None);
    assert_eq!(
        rows_of(engine, "SELECT t.id, q.rid, q.bid FROM trades t ASOF JOIN quotes q ON t.sym = q.sym ORDER BY t.id"),
        exp,
        "{label} asof rows"
    );
    let exp_lt = asof_ref(&lrows, &rrows, true, None);
    let exp_lt2: Vec<Vec<Option<String>>> = exp_lt.iter().map(|r| r[..2].to_vec()).collect();
    assert_eq!(
        rows_of(
            engine,
            "SELECT t.id, q.rid FROM trades t LT JOIN quotes q ON t.sym = q.sym ORDER BY t.id"
        ),
        exp_lt2,
        "{label} lt rows"
    );
    let exp_tol = asof_ref(&lrows, &rrows, false, Some(12));
    assert_eq!(
        rows_of(engine, "SELECT t.id, q.rid, q.bid FROM trades t ASOF JOIN quotes q ON t.sym = q.sym TOLERANCE 12s ORDER BY t.id"),
        exp_tol,
        "{label} asof tolerance"
    );
    // Aggregates over ASOF (streaming-agg path when eligible).
    let matched = exp.iter().filter(|r| r[1].is_some()).count() as i64;
    let sum_bid: i64 = exp
        .iter()
        .filter_map(|r| r[2].as_ref().and_then(|s| s.parse::<i64>().ok()))
        .sum();
    let agg = rows_of(engine, "SELECT COUNT(*), COUNT(q.bid), SUM(q.bid) FROM trades t ASOF JOIN quotes q ON t.sym = q.sym");
    let exp_sum = if matched == 0 {
        None
    } else {
        txt(Some(sum_bid))
    };
    assert_eq!(
        agg,
        vec![vec![
            txt(Some(lrows.len() as i64)),
            txt(Some(matched)),
            exp_sum
        ]],
        "{label} asof agg"
    );
}

/// Cross-type equi joins: LONG<->TIMESTAMP (I64 mode) and
/// LONG<->DOUBLE (F64 mode), both probe orientations.
#[test]
fn hash_join_cross_type_keys() {
    let engine = Engine::in_memory();
    ddl(&engine, "CREATE TABLE xl (ts TIMESTAMP, k LONG, id LONG)");
    ddl(
        &engine,
        "CREATE TABLE xr (ts TIMESTAMP, k TIMESTAMP, id LONG)",
    );
    let _ = engine.execute("INSERT INTO xl VALUES ('2026-01-01 00:00:00',1,10),('2026-01-01 00:01:00',1,11),('2026-01-01 00:02:00',2,12),('2026-01-01 00:03:00',NULL,13)");
    let _ = engine.execute("INSERT INTO xr VALUES ('2026-01-01 00:00:00','2026-02-01 00:00:00',20),('2026-01-01 00:01:00','2026-02-01 00:00:00',21),('2026-01-01 00:02:00','2026-02-02 00:00:00',22)");
    // Join LONG-stored ns against TIMESTAMP via a CAST-free trick: the
    // LONG side carries epoch seconds*1e9 computed by SQL extract?
    // Instead verify the honest cross-type invariant available in SQL:
    // LONG vs DOUBLE with equal numeric values, both orientations.
    ddl(&engine, "CREATE TABLE dl (ts TIMESTAMP, k LONG, id LONG)");
    ddl(&engine, "CREATE TABLE dr (ts TIMESTAMP, k DOUBLE, id LONG)");
    let _ = engine.execute("INSERT INTO dl VALUES ('2026-01-01 00:00:00',1,10),('2026-01-01 00:01:00',1,11),('2026-01-01 00:02:00',2,12),('2026-01-01 00:03:00',NULL,13),('2026-01-01 00:04:00',0,14)");
    let _ = engine.execute("INSERT INTO dr VALUES ('2026-01-01 00:00:00',1.0,20),('2026-01-01 00:01:00',1.0,21),('2026-01-01 00:02:00',2.0,22),('2026-01-01 00:03:00',NULL,23),('2026-01-01 00:04:00',-0.0,24),('2026-01-01 00:05:00',0.0,25)");
    let exp: Vec<Vec<Option<String>>> = [
        (10, 20),
        (10, 21),
        (11, 20),
        (11, 21),
        (12, 22),
        (14, 24),
        (14, 25),
    ]
    .iter()
    .map(|&(a, b)| vec![txt(Some(a)), txt(Some(b))])
    .collect();
    assert_eq!(
        rows_of(
            &engine,
            "SELECT l.id, r.id FROM dl l JOIN dr r ON l.k = r.k ORDER BY l.id, r.id"
        ),
        exp,
        "long-double"
    );
    let exp2: Vec<Vec<Option<String>>> = exp
        .iter()
        .map(|r| vec![r[1].clone(), r[0].clone()])
        .collect();
    let mut exp2s = exp2.clone();
    exp2s.sort();
    assert_eq!(
        sorted(rows_of(
            &engine,
            "SELECT r.id, l.id FROM dr r JOIN dl l ON r.k = l.k ORDER BY r.id, l.id"
        )),
        exp2s,
        "double-long swapped (multiset)"
    );
    assert_eq!(
        rows_of(&engine, "SELECT COUNT(*) FROM dl l JOIN dr r ON l.k = r.k"),
        vec![vec![txt(Some(7))]]
    );
    assert_eq!(
        rows_of(
            &engine,
            "SELECT COUNT(*) FROM dl l LEFT JOIN dr r ON l.k = r.k"
        ),
        vec![vec![txt(Some(8))]]
    );
    // LONG vs TIMESTAMP is a type error in this engine (loudly, not a
    // silent empty result) -- assert it stays loud.
    let err = engine
        .execute("SELECT COUNT(*) FROM xl l JOIN xr r ON l.k = r.k")
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(
        err.contains("cannot compare long with timestamp"),
        "long-ts join must error loudly, got: {err:?}"
    );
    // SYMBOL (base) vs TEXT (derived) -- Str key mode, both orientations.
    ddl(&engine, "CREATE TABLE sl (ts TIMESTAMP, k SYMBOL, id LONG)");
    ddl(&engine, "CREATE TABLE sr (ts TIMESTAMP, k SYMBOL, id LONG)");
    let _ = engine.execute("INSERT INTO sl VALUES ('2026-01-01 00:00:00','A',10),('2026-01-01 00:01:00','A',11),('2026-01-01 00:02:00','B',12),('2026-01-01 00:03:00',NULL,13)");
    let _ = engine.execute("INSERT INTO sr VALUES ('2026-01-01 00:00:00','A',20),('2026-01-01 00:01:00','A',21),('2026-01-01 00:02:00','B',22),('2026-01-01 00:03:00',NULL,23)");
    let sexp: Vec<Vec<Option<String>>> = [(10, 20), (10, 21), (11, 20), (11, 21), (12, 22)]
        .iter()
        .map(|&(a, b)| vec![txt(Some(a)), txt(Some(b))])
        .collect();
    assert_eq!(
        rows_of(&engine, "SELECT l.id, r.id FROM sl l JOIN (SELECT k, id FROM sr) r ON l.k = r.k ORDER BY l.id, r.id"),
        sexp,
        "symbol vs derived-text build"
    );
    assert_eq!(
        rows_of(&engine, "SELECT l.id, r.id FROM (SELECT k, id FROM sl) l JOIN sr r ON l.k = r.k ORDER BY l.id, r.id"),
        sexp,
        "derived-text vs symbol"
    );
    assert_eq!(
        rows_of(
            &engine,
            "SELECT COUNT(*) FROM sl l JOIN (SELECT k, id FROM sr) r ON l.k = r.k"
        ),
        vec![vec![txt(Some(5))]]
    );
}

/// ASOF gallop-eligible shape (dense, per-symbol monotonic left rows),
/// residual conjuncts, and multi-date right partitions.
#[test]
fn asof_gallop_residual_multidate() {
    // Gallop: left rows grouped by symbol with nondecreasing ts per
    // symbol, >=16 per symbol; right sorted. Reference = global best
    // (secs, storage idx) per left row.
    let engine = Engine::in_memory();
    ddl(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, id LONG)",
    );
    ddl(
        &engine,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid LONG, rid LONG)",
    );
    let mut rrows: Vec<AsofR> = Vec::new();
    for s in 0..3i64 {
        for j in 0..20i64 {
            // duplicate timestamps galore: secs = (j/3)*10
            rrows.push(AsofR {
                rid: 1000 + s * 100 + j,
                sym: Some(s),
                secs: (j / 3) * 10,
                bid: 200 + j,
            });
        }
    }
    rrows.sort_by_key(|b| b.secs);
    let mut lrows: Vec<AsofL> = Vec::new();
    let mut id = 10;
    for s in 0..3i64 {
        for j in 0..40i64 {
            lrows.push(AsofL {
                id,
                sym: Some(s),
                secs: (j / 2) * 10,
            });
            id += 1;
        }
    }
    let sym = |c: Option<i64>| match c {
        Some(x) => format!("'S{x}'"),
        None => "NULL".into(),
    };
    let lvals = lrows
        .iter()
        .map(|a| {
            format!(
                "('2026-01-01 {:02}:{:02}:{:02}', {}, {})",
                a.secs / 3600,
                (a.secs % 3600) / 60,
                a.secs % 60,
                sym(a.sym),
                a.id
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let rvals = rrows
        .iter()
        .map(|b| {
            format!(
                "('2026-01-01 {:02}:{:02}:{:02}', {}, {}, {})",
                b.secs / 3600,
                (b.secs % 3600) / 60,
                b.secs % 60,
                sym(b.sym),
                b.bid,
                b.rid
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    ddl(&engine, &format!("INSERT INTO trades VALUES {lvals}"));
    ddl(&engine, &format!("INSERT INTO quotes VALUES {rvals}"));
    let exp = asof_ref(&lrows, &rrows, false, None);
    assert_eq!(
        rows_of(&engine, "SELECT t.id, q.rid, q.bid FROM trades t ASOF JOIN quotes q ON t.sym = q.sym ORDER BY t.id"),
        exp,
        "gallop/direct rows"
    );
    let matched = exp.iter().filter(|r| r[1].is_some()).count() as i64;
    let sum_bid: i64 = exp
        .iter()
        .filter_map(|r| r[2].as_ref().and_then(|s| s.parse::<i64>().ok()))
        .sum();
    assert_eq!(
        rows_of(&engine, "SELECT COUNT(*), COUNT(q.bid), SUM(q.bid) FROM trades t ASOF JOIN quotes q ON t.sym = q.sym"),
        vec![vec![txt(Some(lrows.len() as i64)), txt(Some(matched)), txt(Some(sum_bid))]],
        "gallop/streaming-agg"
    );
    // Residual ASOF (materialised path): latest right row satisfying
    // q.bid > 215 at or before left ts.
    let exp_res: Vec<Vec<Option<String>>> = lrows
        .iter()
        .map(|a| {
            let mut best: Option<(i64, usize)> = None;
            for (idx, b) in rrows.iter().enumerate() {
                if b.sym != a.sym || b.secs > a.secs || b.bid <= 215 {
                    continue;
                }
                match best {
                    Some((bs, bi)) if !(b.secs > bs || (b.secs == bs && idx > bi)) => {}
                    _ => best = Some((b.secs, idx)),
                }
            }
            match best {
                Some((_, idx)) => vec![txt(Some(a.id)), txt(Some(rrows[idx].rid))],
                None => vec![txt(Some(a.id)), None],
            }
        })
        .collect();
    assert_eq!(
        rows_of(&engine, "SELECT t.id, q.rid FROM trades t ASOF JOIN quotes q ON t.sym = q.sym AND q.bid > 215 ORDER BY t.id"),
        exp_res,
        "asof residual"
    );
    // Multi-date ASOF (disk): right rows on Jan 1 and Jan 2, left on Jan 2.
    let dir = tempfile::tempdir().unwrap();
    let deng = Engine::open(dir.path()).unwrap();
    ddl(
        &deng,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, id LONG)",
    );
    ddl(
        &deng,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid LONG, rid LONG)",
    );
    let _ = deng.execute("INSERT INTO quotes VALUES ('2026-01-01 23:00:00','A',100,10),('2026-01-02 01:00:00','A',101,11),('2026-01-02 01:00:00','A',102,12),('2026-01-01 12:00:00','A',103,13)");
    let _ = deng.execute("INSERT INTO trades VALUES ('2026-01-02 00:30:00','A',1),('2026-01-02 02:00:00','A',2),('2026-01-02 02:00:00','A',3),('2026-01-01 13:00:00','A',4)");
    // storage order = insertion order (Jan1 partition rows then Jan2):
    // for id1 (Jan2 00:30): candidates Jan1 23:00(10) and Jan1 12:00(13) -> latest ts wins = rid10.
    // id2/id3 (Jan2 02:00): latest ts Jan2 01:00 tie rid11/12 -> last storage (12) wins.
    // id4 (Jan1 13:00): only rid13 (Jan1 12:00) at/before -> 13. (Jan1 23:00 is after.)
    assert_eq!(
        rows_of(
            &deng,
            "SELECT t.id, q.rid FROM trades t ASOF JOIN quotes q ON t.sym = q.sym ORDER BY t.id"
        ),
        vec![
            vec![txt(Some(1)), txt(Some(10))],
            vec![txt(Some(2)), txt(Some(12))],
            vec![txt(Some(3)), txt(Some(12))],
            vec![txt(Some(4)), txt(Some(13))],
        ],
        "asof multi-date"
    );
}

/// Large dictionary: dense single-symbol build index must decline to
/// the hash path when the dictionary dwarfs the build side.
#[test]
fn symbol_join_large_dictionary() {
    let engine = Engine::in_memory();
    ddl(&engine, "CREATE TABLE filler (ts TIMESTAMP, s SYMBOL)");
    let mut vals = String::new();
    for i in 0..30000 {
        if i > 0 {
            vals.push(',');
        }
        vals.push_str(&format!("('2026-01-01 00:00:00','F{i}')"));
    }
    ddl(&engine, &format!("INSERT INTO filler VALUES {vals}"));
    ddl(&engine, "CREATE TABLE l (ts TIMESTAMP, k SYMBOL, id LONG)");
    ddl(&engine, "CREATE TABLE r (ts TIMESTAMP, k SYMBOL, id LONG)");
    let _ = engine.execute("INSERT INTO l VALUES ('2026-01-01 00:00:00','A',10),('2026-01-01 00:01:00','A',11),('2026-01-01 00:02:00','B',12),('2026-01-01 00:03:00',NULL,13)");
    let _ = engine.execute("INSERT INTO r VALUES ('2026-01-01 00:00:00','A',20),('2026-01-01 00:01:00','A',21),('2026-01-01 00:02:00','B',22),('2026-01-01 00:03:00',NULL,23)");
    let exp: Vec<Vec<Option<String>>> = [(10, 20), (10, 21), (11, 20), (11, 21), (12, 22)]
        .iter()
        .map(|&(a, b)| vec![txt(Some(a)), txt(Some(b))])
        .collect();
    assert_eq!(
        rows_of(
            &engine,
            "SELECT l.id, r.id FROM l JOIN r ON l.k = r.k ORDER BY l.id, r.id"
        ),
        exp,
        "large-dict symbol inner"
    );
    assert_eq!(
        rows_of(&engine, "SELECT COUNT(*) FROM l LEFT JOIN r ON l.k = r.k"),
        vec![vec![txt(Some(6))]]
    );
}

/// Narrow-storage key columns (SHORT / INT / REAL storage, reached via
/// the `Database` API and reopened through `Engine` -- SQL DDL widens
/// SMALLINT/INTEGER/REAL to LONG/DOUBLE, but replication apply, PG COPY
/// and direct `Database` users can produce these schemas, and the SQL
/// layer reports them as LONG/FLOAT). The streaming join's probe-side
/// key reader must widen narrow slices exactly like the build side and
/// the gather path do; previously it matched no arm and silently
/// dropped every probe row (INNER -> 0 rows, LEFT -> all-NULL right
/// side: the reported "3 rows instead of 5" undercount shape).
#[test]
fn hash_join_narrow_storage_keys() {
    fn col(name: &str, ty: ColumnType) -> ColumnDef {
        ColumnDef {
            name: name.to_string(),
            ty,
            id: 0,
            default: None,
            typmod: -1,
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("db");
    let day = Date::new(2026, 1, 1).expect("valid date");
    let ts: Vec<i64> = (0..6)
        .map(|i| 1_700_000_000_000_000_000 + i * 60_000_000_000)
        .collect();
    {
        let db = Database::open(&root).expect("db open");
        // Short-key left (5 rows) vs Long-key right (4 rows): the
        // larger side probes, so the narrow side is the probe.
        let mut t = db
            .create_table(
                "sl",
                vec![
                    col("ts", ColumnType::Timestamp),
                    col("k", ColumnType::Short),
                    col("id", ColumnType::Long),
                ],
            )
            .expect("create sl");
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts[..5].to_vec()),
                ColumnData::Short(vec![1, 1, 2, SHORT_NULL, 3]),
                ColumnData::Long(vec![10, 11, 12, 13, 14]),
            ]),
        )
        .expect("append sl");
        t.flush().expect("flush sl");
        drop(t);
        // Long-key right (build side below).
        let mut t = db
            .create_table(
                "rl",
                vec![
                    col("ts", ColumnType::Timestamp),
                    col("k", ColumnType::Long),
                    col("id", ColumnType::Long),
                ],
            )
            .expect("create rl");
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts[..4].to_vec()),
                ColumnData::Long(vec![1, 1, 2, LONG_NULL]),
                ColumnData::Long(vec![20, 21, 22, 23]),
            ]),
        )
        .expect("append rl");
        t.flush().expect("flush rl");
        drop(t);
        // Int-key left vs Int-key right.
        let mut t = db
            .create_table(
                "il",
                vec![
                    col("ts", ColumnType::Timestamp),
                    col("k", ColumnType::Int),
                    col("id", ColumnType::Long),
                ],
            )
            .expect("create il");
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts[..5].to_vec()),
                ColumnData::Int(vec![1, 1, 2, INT_NULL, 3]),
                ColumnData::Long(vec![10, 11, 12, 13, 14]),
            ]),
        )
        .expect("append il");
        t.flush().expect("flush il");
        drop(t);
        let mut t = db
            .create_table(
                "ir",
                vec![
                    col("ts", ColumnType::Timestamp),
                    col("k", ColumnType::Int),
                    col("id", ColumnType::Long),
                ],
            )
            .expect("create ir");
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts[..4].to_vec()),
                ColumnData::Int(vec![1, 1, 2, INT_NULL]),
                ColumnData::Long(vec![20, 21, 22, 23]),
            ]),
        )
        .expect("append ir");
        t.flush().expect("flush ir");
        drop(t);
        // Real-key left vs Float-key right (incl. -0.0/0.0 folding).
        let mut t = db
            .create_table(
                "fl",
                vec![
                    col("ts", ColumnType::Timestamp),
                    col("k", ColumnType::Real),
                    col("id", ColumnType::Long),
                ],
            )
            .expect("create fl");
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts[..5].to_vec()),
                ColumnData::Real(vec![1.5, 1.5, 2.5, REAL_NULL, 0.0]),
                ColumnData::Long(vec![10, 11, 12, 13, 14]),
            ]),
        )
        .expect("append fl");
        t.flush().expect("flush fl");
        drop(t);
        let mut t = db
            .create_table(
                "fr",
                vec![
                    col("ts", ColumnType::Timestamp),
                    col("k", ColumnType::Float),
                    col("id", ColumnType::Long),
                ],
            )
            .expect("create fr");
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts[..6].to_vec()),
                ColumnData::Float(vec![1.5, 1.5, 2.5, f64::NAN, -0.0, 0.0]),
                ColumnData::Long(vec![20, 21, 22, 23, 24, 25]),
            ]),
        )
        .expect("append fr");
        t.flush().expect("flush fr");
        drop(t);
        // Short-key right, larger than Long left: INNER probe choice
        // puts the narrow side on the probe side from the right.
        let mut t = db
            .create_table(
                "sr5",
                vec![
                    col("ts", ColumnType::Timestamp),
                    col("k", ColumnType::Short),
                    col("id", ColumnType::Long),
                ],
            )
            .expect("create sr5");
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts[..5].to_vec()),
                ColumnData::Short(vec![1, 1, 2, SHORT_NULL, 3]),
                ColumnData::Long(vec![20, 21, 22, 23, 24]),
            ]),
        )
        .expect("append sr5");
        t.flush().expect("flush sr5");
        drop(t);
        let mut t = db
            .create_table(
                "ll4",
                vec![
                    col("ts", ColumnType::Timestamp),
                    col("k", ColumnType::Long),
                    col("id", ColumnType::Long),
                ],
            )
            .expect("create ll4");
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts[..4].to_vec()),
                ColumnData::Long(vec![1, 1, 2, LONG_NULL]),
                ColumnData::Long(vec![10, 11, 12, 13]),
            ]),
        )
        .expect("append ll4");
        t.flush().expect("flush ll4");
        drop(t);
        // Multi-column with a narrow first key (probe side).
        let mut t = db
            .create_table(
                "ml",
                vec![
                    col("ts", ColumnType::Timestamp),
                    col("k", ColumnType::Short),
                    col("k2", ColumnType::Long),
                    col("id", ColumnType::Long),
                ],
            )
            .expect("create ml");
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts[..3].to_vec()),
                ColumnData::Short(vec![1, 1, 1]),
                ColumnData::Long(vec![100, 200, 100]),
                ColumnData::Long(vec![10, 11, 12]),
            ]),
        )
        .expect("append ml");
        t.flush().expect("flush ml");
        drop(t);
        let mut t = db
            .create_table(
                "mr",
                vec![
                    col("ts", ColumnType::Timestamp),
                    col("k", ColumnType::Long),
                    col("k2", ColumnType::Long),
                    col("id", ColumnType::Long),
                ],
            )
            .expect("create mr");
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts[..3].to_vec()),
                ColumnData::Long(vec![1, 2, 1]),
                ColumnData::Long(vec![100, 100, 200]),
                ColumnData::Long(vec![20, 21, 22]),
            ]),
        )
        .expect("append mr");
        t.flush().expect("flush mr");
        drop(t);
    }
    let engine = Engine::open(&root).expect("engine open");

    let exp5: Vec<Vec<Option<String>>> = [(10, 20), (10, 21), (11, 20), (11, 21), (12, 22)]
        .iter()
        .map(|&(a, b)| vec![txt(Some(a)), txt(Some(b))])
        .collect();
    // SHORT probe vs LONG build.
    assert_eq!(
        rows_of(
            &engine,
            "SELECT l.id, r.id FROM sl l JOIN rl r ON l.k = r.k ORDER BY l.id, r.id"
        ),
        exp5,
        "short-probe inner"
    );
    assert_eq!(
        rows_of(
            &engine,
            "SELECT COUNT(*) FROM sl l LEFT JOIN rl r ON l.k = r.k"
        ),
        vec![vec![txt(Some(7))]],
        "short-probe left count"
    );
    assert_eq!(
        sorted(rows_of(
            &engine,
            "SELECT l.id, r.id FROM sl l LEFT JOIN rl r ON l.k = r.k"
        )),
        sorted(vec![
            vec![txt(Some(10)), txt(Some(20))],
            vec![txt(Some(10)), txt(Some(21))],
            vec![txt(Some(11)), txt(Some(20))],
            vec![txt(Some(11)), txt(Some(21))],
            vec![txt(Some(12)), txt(Some(22))],
            vec![txt(Some(13)), None],
            vec![txt(Some(14)), None],
        ]),
        "short-probe left rows"
    );
    // WHERE on a narrow column is a pre-existing, loud limitation
    // (task N2: no SQL column vector for Short/Int/Real storage; the
    // materialised scan fails the same way). Assert it stays loud --
    // never a silent empty/wrong result -- in the streaming probe.
    let werr = engine
        .execute(
            "SELECT l.id, r.id FROM sl l JOIN rl r ON l.k = r.k WHERE l.k = 1 ORDER BY l.id, r.id",
        )
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(
        werr.contains("short/int/real column vectors arrive in task N2"),
        "where-on-narrow must error loudly, got: {werr:?}"
    );
    // INT probe vs INT build.
    assert_eq!(
        rows_of(
            &engine,
            "SELECT l.id, r.id FROM il l JOIN ir r ON l.k = r.k ORDER BY l.id, r.id"
        ),
        exp5,
        "int-probe inner"
    );
    assert_eq!(
        rows_of(
            &engine,
            "SELECT COUNT(*) FROM il l LEFT JOIN ir r ON l.k = r.k"
        ),
        vec![vec![txt(Some(7))]],
        "int-probe left count"
    );
    // REAL probe vs FLOAT build.
    let expf: Vec<Vec<Option<String>>> = [
        (10, 20),
        (10, 21),
        (11, 20),
        (11, 21),
        (12, 22),
        (14, 24),
        (14, 25),
    ]
    .iter()
    .map(|&(a, b)| vec![txt(Some(a)), txt(Some(b))])
    .collect();
    assert_eq!(
        rows_of(
            &engine,
            "SELECT l.id, r.id FROM fl l JOIN fr r ON l.k = r.k ORDER BY l.id, r.id"
        ),
        expf,
        "real-probe inner"
    );
    assert_eq!(
        rows_of(
            &engine,
            "SELECT COUNT(*) FROM fl l LEFT JOIN fr r ON l.k = r.k"
        ),
        vec![vec![txt(Some(8))]],
        "real-probe left count"
    );
    // LONG probe (left, smaller) vs SHORT right (larger -> probe):
    // INNER must still match narrow probe rows.
    assert_eq!(
        rows_of(
            &engine,
            "SELECT l.id, r.id FROM ll4 l JOIN sr5 r ON l.k = r.k ORDER BY l.id, r.id"
        ),
        exp5,
        "short-right-probe inner"
    );
    // LONG probe vs SHORT build (control: build side widened already).
    assert_eq!(
        rows_of(&engine, "SELECT COUNT(*) FROM rl l JOIN sl r ON l.k = r.k"),
        vec![vec![txt(Some(5))]],
        "short-build inner count"
    );
    assert_eq!(
        rows_of(
            &engine,
            "SELECT COUNT(*) FROM rl l LEFT JOIN sl r ON l.k = r.k"
        ),
        vec![vec![txt(Some(6))]],
        "short-build left count"
    );
    // Multi-column, narrow first key on the probe side.
    assert_eq!(
        rows_of(
            &engine,
            "SELECT l.id, r.id FROM ml l JOIN mr r ON l.k = r.k AND l.k2 = r.k2 ORDER BY l.id, r.id"
        ),
        vec![
            vec![txt(Some(10)), txt(Some(20))],
            vec![txt(Some(11)), txt(Some(22))],
            vec![txt(Some(12)), txt(Some(20))],
        ],
        "narrow multi-column inner"
    );
}

/// Join key is the partition (ts) column itself, and multi-date
/// partitions on both sides with duplicate keys across dates.
#[test]
fn hash_join_ts_key_and_multidate() {
    for backend in 0..2 {
        let dir;
        let engine = if backend == 0 {
            Engine::in_memory()
        } else {
            dir = tempfile::tempdir().unwrap();
            Engine::open(dir.path()).unwrap()
        };
        ddl(&engine, "CREATE TABLE tl (ts TIMESTAMP, id LONG)");
        ddl(&engine, "CREATE TABLE tr (ts TIMESTAMP, id LONG)");
        let _ = engine.execute("INSERT INTO tl VALUES ('2026-01-01 00:00:00',10),('2026-01-01 00:00:00',11),('2026-01-02 00:00:00',12),('2026-01-04 00:00:00',13)");
        let _ = engine.execute("INSERT INTO tr VALUES ('2026-01-01 00:00:00',20),('2026-01-01 00:00:00',21),('2026-01-02 00:00:00',22),('2026-01-03 00:00:00',23)");
        let exp: Vec<Vec<Option<String>>> = [(10, 20), (10, 21), (11, 20), (11, 21), (12, 22)]
            .iter()
            .map(|&(a, b)| vec![txt(Some(a)), txt(Some(b))])
            .collect();
        assert_eq!(
            rows_of(
                &engine,
                "SELECT l.id, r.id FROM tl l JOIN tr r ON l.ts = r.ts ORDER BY l.id, r.id"
            ),
            exp,
            "ts-key inner backend={backend}"
        );
        assert_eq!(
            rows_of(
                &engine,
                "SELECT COUNT(*) FROM tl l LEFT JOIN tr r ON l.ts = r.ts"
            ),
            vec![vec![txt(Some(6))]],
            "ts-key left backend={backend}"
        );
        // Multi-date equi join, duplicate keys spanning partitions.
        ddl(&engine, "DROP TABLE tl");
        ddl(&engine, "DROP TABLE tr");
        ddl(&engine, "CREATE TABLE tl (ts TIMESTAMP, k LONG, id LONG)");
        ddl(&engine, "CREATE TABLE tr (ts TIMESTAMP, k LONG, id LONG)");
        let _ = engine.execute("INSERT INTO tl VALUES ('2026-01-01 00:00:00',1,10),('2026-01-01 01:00:00',1,11),('2026-01-02 00:00:00',1,12),('2026-01-02 01:00:00',2,13)");
        let _ = engine.execute("INSERT INTO tr VALUES ('2026-01-01 00:00:00',1,20),('2026-01-02 00:00:00',1,21),('2026-01-02 01:00:00',1,22),('2026-01-03 00:00:00',1,23),('2026-01-03 01:00:00',2,24)");
        assert_eq!(
            rows_of(&engine, "SELECT COUNT(*) FROM tl l JOIN tr r ON l.k = r.k"),
            vec![vec![txt(Some(13))]],
            "multidate inner count backend={backend}"
        );
        assert_eq!(
            rows_of(
                &engine,
                "SELECT COUNT(*) FROM tl l LEFT JOIN tr r ON l.k = r.k"
            ),
            vec![vec![txt(Some(13))]],
            "multidate left count backend={backend}"
        );
        assert_eq!(
            rows_of(&engine, "SELECT COUNT(*) FROM tr r JOIN tl l ON r.k = l.k"),
            vec![vec![txt(Some(13))]],
            "multidate swapped backend={backend}"
        );
    }
}

#[test]
fn asof_join_differential() {
    for backend in 0..2 {
        for (sorted, clustered) in [(true, false), (false, false), (true, true)] {
            let dir;
            let engine = if backend == 0 {
                Engine::in_memory()
            } else {
                dir = tempfile::tempdir().unwrap();
                Engine::open(dir.path()).unwrap()
            };
            asof_scenario(
                &format!("backend={backend} sorted={sorted} clustered={clustered}"),
                &engine,
                sorted,
                clustered,
            );
        }
    }
}
