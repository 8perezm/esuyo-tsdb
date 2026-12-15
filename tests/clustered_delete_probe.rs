//! Clustered DELETE/UPDATE differential tests: fixed-seed randomized
//! scenarios checked against a plain in-test model (independent of
//! the engine's own selection logic), plus the deterministic
//! cross-handle bg-seal regression from the reported wrong-count bug.

use esuyo_tsdb::{Engine, QueryResult};

fn ok(e: &Engine, sql: &str) -> QueryResult {
    e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn ok2(e: &Engine, sql: &str) -> Result<QueryResult, String> {
    e.execute(sql).map_err(|err| err.to_string())
}

fn text_rows(e: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(e, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("{sql}: expected rows got {other:?}"),
    }
}

fn col0(e: &Engine, sql: &str) -> Vec<String> {
    text_rows(e, sql)
        .into_iter()
        .map(|r| r[0].clone().unwrap_or_else(|| "NULL".into()))
        .collect()
}

#[derive(Clone, Debug)]
struct Row {
    ts: String,
    sym: String,
    v: i64,
    k: i64,
}

fn ts_str(day: u32, minute: u32) -> String {
    format!("2026-01-{day:02} 00:{minute:02}:00")
}

fn gen_rows(n_syms: usize, per_day: u32) -> Vec<Row> {
    let syms: Vec<&str> = ["AAA", "BBB", "CCC", "DDD"][..n_syms].to_vec();
    let mut rows = Vec::new();
    let mut v = 0i64;
    for day in 1..=4u32 {
        for i in 0..per_day {
            rows.push(Row {
                ts: ts_str(day, i),
                sym: syms[(i as usize) % syms.len()].to_string(),
                v,
                k: v % 7,
            });
            v += 1;
        }
    }
    rows
}

fn insert_sql(rows: &[Row]) -> String {
    let vals: Vec<String> = rows
        .iter()
        .map(|r| format!("('{}', '{}', {}, {})", r.ts, r.sym, r.v, r.k))
        .collect();
    format!("INSERT INTO t VALUES {}", vals.join(", "))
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
    fn below(&mut self, n: usize) -> usize {
        (self.next() % (n.max(1) as u64)) as usize
    }
}

fn order_rows(rows: &[Row], order: usize, seed: u64) -> Vec<Row> {
    let mut r: Vec<Row> = rows.to_vec();
    match order {
        0 => {}           // asc global (gen order)
        1 => r.reverse(), // desc global
        2 => {
            // day asc, within day desc
            let mut out = Vec::new();
            for day in 1..=4u32 {
                let mut day_rows: Vec<Row> = r
                    .iter()
                    .filter(|x| x.ts.starts_with(&format!("2026-01-{day:02}")))
                    .cloned()
                    .collect();
                day_rows.reverse();
                out.extend(day_rows);
            }
            r = out;
        }
        3 => {
            // day desc, within day asc
            let mut out = Vec::new();
            for day in (1..=4u32).rev() {
                out.extend(
                    r.iter()
                        .filter(|x| x.ts.starts_with(&format!("2026-01-{day:02}")))
                        .cloned(),
                );
            }
            r = out;
        }
        _ => {
            // shuffle seeded
            let mut rng = Rng(seed ^ 0x9E3779B97F4A7C15);
            for i in (1..r.len()).rev() {
                let j = rng.below(i + 1);
                r.swap(i, j);
            }
        }
    }
    r
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Op {
    Delete,
    UpdateK,
    UpdateSym,
}

struct Pred {
    name: &'static str,
    sql: String,
    f: Box<dyn Fn(&Row) -> bool>,
}

fn preds(rows: &[Row]) -> Vec<Pred> {
    let some_ts = rows[rows.len() / 2].ts.clone();
    let some_ts2 = rows[rows.len() / 4].ts.clone();
    let lo = rows[5].ts.clone();
    let hi = rows[rows.len() - 6].ts.clone();
    vec![
        Pred {
            name: "ts_eq",
            sql: format!("WHERE ts = '{some_ts}'"),
            f: {
                let t = some_ts.clone();
                Box::new(move |r: &Row| r.ts == t)
            },
        },
        Pred {
            name: "ts_eq2",
            sql: format!("WHERE ts = '{some_ts2}'"),
            f: {
                let t = some_ts2.clone();
                Box::new(move |r: &Row| r.ts == t)
            },
        },
        Pred {
            name: "ts_range",
            sql: format!("WHERE ts >= '{lo}' AND ts < '{hi}'"),
            f: {
                let (lo2, hi2) = (lo.clone(), hi.clone());
                Box::new(move |r: &Row| r.ts >= lo2 && r.ts < hi2)
            },
        },
        Pred {
            name: "ts_ge",
            sql: "WHERE ts >= '2026-01-03 00:00:00'".into(),
            f: Box::new(|r: &Row| r.ts.as_str() >= "2026-01-03 00:00:00"),
        },
        Pred {
            name: "ts_lt",
            sql: "WHERE ts < '2026-01-02 00:00:00'".into(),
            f: Box::new(|r: &Row| r.ts.as_str() < "2026-01-02 00:00:00"),
        },
        Pred {
            name: "ts_between",
            sql: "WHERE ts BETWEEN '2026-01-02 00:02:00' AND '2026-01-03 00:04:00'".into(),
            f: Box::new(|r: &Row| {
                r.ts.as_str() >= "2026-01-02 00:02:00" && r.ts.as_str() <= "2026-01-03 00:04:00"
            }),
        },
        Pred {
            name: "sym_eq",
            sql: "WHERE sym = 'BBB'".into(),
            f: Box::new(|r: &Row| r.sym == "BBB"),
        },
        Pred {
            name: "sym_in",
            sql: "WHERE sym IN ('AAA', 'CCC')".into(),
            f: Box::new(|r: &Row| r.sym == "AAA" || r.sym == "CCC"),
        },
        Pred {
            name: "v_eq",
            sql: "WHERE v = 17".into(),
            f: Box::new(|r: &Row| r.v == 17),
        },
        Pred {
            name: "k_eq",
            sql: "WHERE k = 3".into(),
            f: Box::new(|r: &Row| r.k == 3),
        },
        Pred {
            name: "sym_ts",
            sql: "WHERE sym = 'CCC' AND ts = '2026-01-04 00:10:00'".into(),
            f: Box::new(|r: &Row| r.sym == "CCC" && r.ts == "2026-01-04 00:10:00"),
        },
        Pred {
            name: "sym_v",
            sql: "WHERE sym = 'DDD' AND v >= 20".into(),
            f: Box::new(|r: &Row| r.sym == "DDD" && r.v >= 20),
        },
        Pred {
            name: "ts_in",
            sql: "WHERE ts IN ('2026-01-01 00:01:00', '2026-01-04 00:11:00')".into(),
            f: Box::new(|r: &Row| r.ts == "2026-01-01 00:01:00" || r.ts == "2026-01-04 00:11:00"),
        },
        Pred {
            name: "none",
            sql: "WHERE v = 99999".into(),
            f: Box::new(|_| false),
        },
    ]
}

fn model_ids(model: &[Row]) -> Vec<String> {
    let mut ids: Vec<i64> = model.iter().map(|r| r.v).collect();
    ids.sort();
    ids.iter().map(|v| v.to_string()).collect()
}

fn run_scenario(cfg: usize, seed: u64, failures: &mut Vec<String>) {
    let mut rng = Rng(seed
        .wrapping_mul(0xD1B54A32D192ED03)
        .wrapping_add(cfg as u64 + 1));
    let clustered = rng.below(4) != 0; // 75%
    let mut seal_mode = rng.below(6);
    if !clustered {
        seal_mode = 0;
    }
    let order = rng.below(5);
    let insert_mode = rng.below(3);
    let n_syms = [1usize, 2, 4, 4][rng.below(4)];
    let per_day = [12u32, 12, 30][rng.below(3)];
    let warm = rng.below(3) == 0; // warm SELECT between insert phases
    let reopen_after = rng.below(3) == 0;

    let base = gen_rows(n_syms, per_day);
    let all_preds = preds(&base);
    let pred = &all_preds[rng.below(all_preds.len())];
    let op = [Op::Delete, Op::Delete, Op::UpdateK, Op::UpdateSym][rng.below(4)];

    let label = format!(
        "cfg={cfg} seed={seed} clustered={clustered} seal={seal_mode} order={order} ins={insert_mode} nsym={n_syms} per_day={per_day} warm={warm} reopen={reopen_after} pred={} op={op:?}",
        pred.name
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let mut engine = Some(Engine::open(dir.path()).expect("open"));
    {
        let e = engine.as_ref().unwrap();
        let cl = if clustered { " CLUSTER BY (sym)" } else { "" };
        ok(
            e,
            &format!("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG, k LONG){cl}"),
        );
    }
    let ordered = order_rows(&base, order, seed);
    let do_insert = |e: &Engine, rows: &[Row]| {
        match insert_mode {
            0 => {
                if !rows.is_empty() {
                    // chunk to keep statements sane
                    for ch in rows.chunks(64) {
                        ok(e, &insert_sql(ch));
                    }
                }
            }
            1 => {
                for r in rows {
                    ok(e, &insert_sql(std::slice::from_ref(r)));
                }
            }
            _ => {
                // per-day batches (in the ordered sequence's day grouping)
                let mut i = 0;
                while i < rows.len() {
                    let day = &rows[i].ts[..10];
                    let mut j = i;
                    while j < rows.len() && &rows[j].ts[..10] == day {
                        j += 1;
                    }
                    ok(e, &insert_sql(&rows[i..j]));
                    i = j;
                }
            }
        }
    };

    let mut model: Vec<Row> = base.clone();
    if warm {
        // Phase A: rows with minute >= per_day/2 in ascending order; warm SELECT; Phase B: rest.
        let half = per_day / 2;
        let mut phase_a: Vec<Row> = base
            .iter()
            .filter(|r| {
                let m: u32 = r.ts[14..16].parse().unwrap();
                m >= half
            })
            .cloned()
            .collect();
        phase_a.sort_by(|a, b| a.ts.cmp(&b.ts));
        let mut phase_b: Vec<Row> = base
            .iter()
            .filter(|r| {
                let m: u32 = r.ts[14..16].parse().unwrap();
                m < half
            })
            .cloned()
            .collect();
        phase_b.sort_by(|a, b| a.ts.cmp(&b.ts));
        let e = engine.as_ref().unwrap();
        do_insert(e, &phase_a);
        // warm caches with assorted selects incl. ts_eq on a sealed-or-not partition
        let _ = col0(e, &format!("SELECT v FROM t {} ORDER BY v", pred.sql));
        let _ = col0(
            e,
            "SELECT v FROM t WHERE ts >= '2026-01-01 00:00:00' ORDER BY v",
        );
        if seal_mode == 1 || seal_mode == 4 {
            ok(e, "SEAL TABLE t");
        }
        do_insert(e, &phase_b);
    } else {
        let e = engine.as_ref().unwrap();
        do_insert(e, &ordered);
        if seal_mode == 1 {
            ok(e, "SEAL TABLE t");
        }
    }
    if seal_mode == 2 {
        // late rows already included; nothing extra. (auto-seal variant is via order)
    }
    if seal_mode == 3 {
        // seal then insert extra late rows (new v ids)
        let e = engine.as_ref().unwrap();
        ok(e, "SEAL TABLE t");
        let extra: Vec<Row> = (0..8i64)
            .map(|i| Row {
                ts: ts_str(2, 45 + i as u32),
                sym: "BBB".into(),
                v: 1000 + i,
                k: i % 7,
            })
            .collect();
        for r in &extra {
            model.push(r.clone());
        }
        do_insert(e, &extra);
    } else if seal_mode == 4 {
        // (warm path already sealed mid-way) seal again to merge tail
        let e = engine.as_ref().unwrap();
        ok(e, "SEAL TABLE t");
        if !warm {
            // seal_mode 4 without warm: seal, late rows, reseal below via mode 5 logic
            let extra: Vec<Row> = (0..8i64)
                .map(|i| Row {
                    ts: ts_str(3, 50 + i as u32),
                    sym: "CCC".into(),
                    v: 2000 + i,
                    k: i % 7,
                })
                .collect();
            for r in &extra {
                model.push(r.clone());
            }
            do_insert(e, &extra);
            ok(e, "SEAL TABLE t");
        }
    } else if seal_mode == 5 {
        // vacuum-ish: seal, delete a sentinel via full scan pred, then proceed.
        // (model handled by the pre-op below using v=99999? skip: just seal+late+reseal)
        let e = engine.as_ref().unwrap();
        ok(e, "SEAL TABLE t");
        let extra: Vec<Row> = (0..8i64)
            .map(|i| Row {
                ts: format!("2026-01-01 01:{:02}:00", i),
                sym: "AAA".into(),
                v: 3000 + i,
                k: i % 7,
            })
            .collect();
        for r in &extra {
            model.push(r.clone());
        }
        do_insert(e, &extra);
        ok(e, "SEAL TABLE t");
    }

    if reopen_after {
        drop(engine.take());
        engine = Some(Engine::open(dir.path()).expect("reopen"));
    }
    let e = engine.as_ref().unwrap();

    // Pre-op SELECT differential (same predicate).
    let pre_sql = format!("SELECT v FROM t {} ORDER BY v", pred.sql);
    let pre_got = col0(e, &pre_sql);
    let mut pre_exp: Vec<String> = model
        .iter()
        .filter(|r| (pred.f)(r))
        .map(|r| r.v.to_string())
        .collect::<Vec<_>>();
    pre_exp.sort_by_key(|a| a.parse::<i64>().unwrap());
    // note: ORDER BY v numeric; our ids as strings sorted numeric above
    if pre_got != pre_exp {
        failures.push(format!(
            "SELECT-PRE {label}\n  pred={}\n  got={pre_got:?}\n  exp={pre_exp:?}",
            pred.sql
        ));
    }

    // Apply op to model.
    let expected_affected = model.iter().filter(|r| (pred.f)(r)).count() as u64;
    match op {
        Op::Delete => {
            model.retain(|r| !(pred.f)(r));
        }
        Op::UpdateK => {
            for r in model.iter_mut() {
                if (pred.f)(r) {
                    r.k += 100;
                }
            }
        }
        Op::UpdateSym => {
            for r in model.iter_mut() {
                if (pred.f)(r) {
                    r.sym = "ZZZ".into();
                }
            }
        }
    }
    let stmt = match op {
        Op::Delete => format!("DELETE FROM t {}", pred.sql),
        Op::UpdateK => format!("UPDATE t SET k = k + 100 {}", pred.sql),
        Op::UpdateSym => format!("UPDATE t SET sym = 'ZZZ' {}", pred.sql),
    };
    let mut stmt_result = ok2(e, &stmt);
    for _ in 0..8 {
        match &stmt_result {
            Ok(_) => break,
            Err(msg) if msg.contains("changed layout") => {
                std::thread::sleep(std::time::Duration::from_millis(20));
                stmt_result = ok2(e, &stmt);
            }
            Err(_) => break,
        }
    }
    match stmt_result {
        Err(msg) => {
            failures.push(format!("ERROR {label}\n  stmt={stmt} err={msg}"));
            drop(engine.take());
            return;
        }
        Ok(QueryResult::Command { rows_affected, .. }) => {
            if rows_affected != expected_affected {
                failures.push(format!("AFFECTED {label}\n  stmt={stmt}\n  got={rows_affected} exp={expected_affected}"));
            }
        }
        Ok(other) => failures.push(format!("RESULT {label}\n  stmt={stmt} got={other:?}")),
    }

    // Post-op full state differential: (v, sym, k) ordered by v.
    let got_rows = text_rows(e, "SELECT v, sym, k FROM t ORDER BY v");
    let mut exp_sorted: Vec<Row> = model.clone();
    exp_sorted.sort_by_key(|r| r.v);
    let exp_rows: Vec<Vec<Option<String>>> = exp_sorted
        .iter()
        .map(|r| {
            vec![
                Some(r.v.to_string()),
                Some(r.sym.clone()),
                Some(r.k.to_string()),
            ]
        })
        .collect();
    if got_rows != exp_rows {
        let got_ids: Vec<String> = got_rows
            .iter()
            .map(|r| r[0].clone().unwrap_or_default())
            .collect();
        failures.push(format!(
            "POST {label}\n  stmt={stmt}\n  got_ids={got_ids:?}\n  exp_ids={:?}\n  got={got_rows:?}\n  exp={exp_rows:?}",
            model_ids(&model)
        ));
    }
    drop(engine.take());
}

#[test]
fn clustered_mutation_differential_subset() {
    // Fast active subset of the matrix below: fixed seeds vs. the
    // in-test model, covering clustered/unclustered, seal modes,
    // insert orders, reopen, DELETE/UPDATE and ts/sym/other-column
    // predicates (incl. the previously failing cfg=19/24 UPDATEs).
    let mut failures: Vec<String> = Vec::new();
    for cfg in [0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 19, 24] {
        run_scenario(cfg, 42, &mut failures);
    }
    assert!(
        failures.is_empty(),
        "{} failures:\n{}",
        failures.len(),
        failures.join("\n---\n")
    );
}

#[test]
#[ignore = "slow differential matrix (240 scenarios); run explicitly"]
fn clustered_mutation_differential_matrix() {
    let mut failures: Vec<String> = Vec::new();
    let n = 240usize;
    for cfg in 0..n {
        run_scenario(cfg, 42, &mut failures);
        if failures.len() > 12 {
            break;
        }
    }
    if !failures.is_empty() {
        panic!("{} failures:\n{}", failures.len(), failures.join("\n---\n"));
    }
}

#[test]
fn clustered_mutation_cross_handle_seal_regression() {
    // cfg=10 shape: clustered, descending inserts, engine dropped and
    // reopened while bg-seal jobs from the old engine are still
    // queued, then UPDATE ... WHERE sym IN (...). Before the fix the
    // queued seal published under the old (dead) handle, the live
    // handle's snapshot cache kept the pre-flip template, and every
    // attempt failed with a persistent changed-layout error.
    let mut failures = Vec::new();
    run_scenario(10, 42, &mut failures);
    assert!(failures.is_empty(), "failures={failures:?}");
}

#[test]
fn clustered_delete_ts_eq_reverse_order() {
    // The reported shape as literally as possible: disk, CLUSTER BY (sym),
    // reverse time order across several days, DELETE WHERE ts = one value.
    let mut failures = Vec::new();
    // many explicit variants via the matrix machinery with fixed seeds is in
    // the focused deterministic check below:
    let dir = tempfile::tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open");
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG, k LONG, px DOUBLE) CLUSTER BY (sym)",
    );
    let base = gen_rows(2, 12);
    let ordered = order_rows(&base, 1, 7); // reverse global
    for ch in ordered.chunks(16) {
        let vals: Vec<String> = ch
            .iter()
            .map(|r| format!("('{}','{}',{},{},{}.0)", r.ts, r.sym, r.v * 10, r.k, r.v))
            .collect();
        ok(&e, &format!("INSERT INTO t VALUES {}", vals.join(",")));
    }
    let target = "2026-01-02 00:05:00";
    let before = col0(&e, "SELECT count(*) FROM t");
    let _ = before;
    ok(&e, &format!("DELETE FROM t WHERE ts = '{target}'"));
    let after = col0(&e, "SELECT count(*) FROM t");
    let exp = base.iter().filter(|r| r.ts != target).count().to_string();
    if after != vec![exp.clone()] {
        failures.push(format!(
            "reported shape sealed=no: count got={after:?} exp={exp} total={}",
            base.len()
        ));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn clustered_delete_after_vacuum_and_reopen() {
    // Edge shape around the vacuum publish path: clustered table,
    // reverse-order inserts, DELETE, VACUUM one partition, reopen,
    // then DELETE ts = one value. Survivors must match the model
    // exactly (no wrongly deleted / resurrected rows).
    let dir = tempfile::tempdir().expect("tempdir");
    let base = gen_rows(2, 12);
    let target1 = "2026-01-02 00:05:00";
    let target2 = "2026-01-03 00:07:00";
    {
        let e = Engine::open(dir.path()).expect("open");
        ok(
            &e,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG, k LONG) CLUSTER BY (sym)",
        );
        let ordered = order_rows(&base, 1, 7);
        for ch in ordered.chunks(16) {
            ok(&e, &insert_sql(ch));
        }
        ok(&e, &format!("DELETE FROM t WHERE ts = '{target1}'"));
        ok(&e, "VACUUM TABLE t FOR DATE '2026-01-02'");
    }
    let e = Engine::open(dir.path()).expect("reopen");
    // Warm the snapshot cache, then mutate.
    let _ = col0(&e, "SELECT v FROM t ORDER BY v");
    let affected = match ok(&e, &format!("DELETE FROM t WHERE ts = '{target2}'")) {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("expected DELETE command, got {other:?}"),
    };
    assert_eq!(affected, 1, "second DELETE must hit exactly one row");
    let mut exp: Vec<String> = base
        .iter()
        .filter(|r| r.ts != target1 && r.ts != target2)
        .map(|r| r.v.to_string())
        .collect();
    exp.sort_by_key(|v| v.parse::<i64>().unwrap());
    let got = col0(&e, "SELECT v FROM t ORDER BY v");
    assert_eq!(got, exp, "survivors after vacuum + reopen + DELETE");
}
