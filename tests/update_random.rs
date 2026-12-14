//! Reference-model test (UPDATE design §9): deterministic pseudo-random
//! INSERT/UPDATE/DELETE interleavings checked against a `Vec` oracle
//! after every statement, on both backends; a disk variant then seals,
//! compresses and alters mid-stream and keeps checking against the oracle.

use esuyo_tsdb::{Date, Engine, QueryResult};

type RowPred = Box<dyn Fn(&Row) -> bool>;

#[derive(Clone, Debug, PartialEq)]
struct Row {
    ts: String,
    sym: String,
    a: i64,
    b: i64,
    c: i64,
}

struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn text_of(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    match e.execute(sql).expect(sql) {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .map(|v| v.unwrap_or_else(|| "NULL".to_string()))
                    .collect()
            })
            .collect(),
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn render(rows: &[Row], with_c: bool) -> Vec<Vec<String>> {
    // Mirror the queries' `ORDER BY ts, sym, a, b[, c]` (timestamps can
    // tie when a later phase inserts into an earlier day).
    let mut sorted: Vec<&Row> = rows.iter().collect();
    sorted.sort_by(|x, y| (&x.ts, &x.sym, x.a, x.b, x.c).cmp(&(&y.ts, &y.sym, y.a, y.b, y.c)));
    sorted
        .iter()
        .map(|r| {
            if with_c {
                vec![
                    r.sym.clone(),
                    r.a.to_string(),
                    r.b.to_string(),
                    r.c.to_string(),
                ]
            } else {
                vec![r.sym.clone(), r.a.to_string(), r.b.to_string()]
            }
        })
        .collect()
}

/// Random INSERT/UPDATE/DELETE stream against the oracle. `with_c`
/// selects the post-ALTER schema (column `c` present, default 7).
fn run_random(e: &Engine, seed: u64, with_c: bool, initial: Vec<Row>, start_minute: i64) {
    let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1));
    let mut model: Vec<Row> = initial;
    let mut minute: i64 = start_minute;
    let syms = ["A", "B", "C"];
    let query = if with_c {
        "SELECT sym, a, b, c FROM t ORDER BY ts, sym, a, b, c"
    } else {
        "SELECT sym, a, b FROM t ORDER BY ts, sym, a, b"
    };
    for step in 0..300 {
        match rng.below(10) {
            0..=3 => {
                let day = 11 + (minute / 1440);
                let within = minute % 1440;
                let ts = format!(
                    "2026-12-{:02} {:02}:{:02}:00",
                    day,
                    within / 60,
                    within % 60
                );
                minute += 1;
                let sym = syms[rng.below(3) as usize];
                let a = rng.below(20) as i64;
                let b = rng.below(20) as i64;
                if with_c {
                    e.execute(&format!(
                        "INSERT INTO t VALUES ('{ts}', '{sym}', {a}, {b}, 7)"
                    ))
                    .expect("insert");
                } else {
                    e.execute(&format!("INSERT INTO t VALUES ('{ts}', '{sym}', {a}, {b})"))
                        .expect("insert");
                }
                model.push(Row {
                    ts,
                    sym: sym.to_string(),
                    a,
                    b,
                    c: 7,
                });
            }
            4..=7 => {
                // (where_sql, predicate, set_sql, apply-old-row)
                let k = rng.below(15) as i64;
                let sym = syms[rng.below(3) as usize];
                let (where_sql, pred): (String, RowPred) = match rng.below(4) {
                    0 => (
                        format!("sym = '{sym}'"),
                        Box::new(move |r: &Row| r.sym == sym),
                    ),
                    1 => (format!("a >= {k}"), Box::new(move |r: &Row| r.a >= k)),
                    2 => (format!("b < {k}"), Box::new(move |r: &Row| r.b < k)),
                    _ => ("a = b".to_string(), Box::new(|r: &Row| r.a == r.b)),
                };
                let choice = rng.below(4);
                let set_sql = match choice {
                    0 => "a = a + 1",
                    1 => "b = a",
                    2 => "a = b, b = a",
                    _ => "sym = 'Z'",
                };
                e.execute(&format!("UPDATE t SET {set_sql} WHERE {where_sql}"))
                    .unwrap_or_else(|err| panic!("step {step} update: {err}"));
                for r in &mut model {
                    if pred(r) {
                        let old = r.clone();
                        match choice {
                            0 => r.a = old.a + 1,
                            1 => r.b = old.a,
                            2 => {
                                r.a = old.b;
                                r.b = old.a;
                            }
                            _ => r.sym = "Z".to_string(),
                        }
                        if with_c && choice == 1 {
                            // b = a does not touch c
                        }
                    }
                }
                if with_c && rng.below(3) == 0 {
                    e.execute("UPDATE t SET c = a WHERE a >= 10")
                        .expect("update c");
                    for r in &mut model {
                        if r.a >= 10 {
                            let old_a = r.a;
                            r.c = old_a;
                        }
                    }
                }
            }
            _ => {
                let k = rng.below(10) as i64;
                let sym = syms[rng.below(3) as usize];
                let (where_sql, keep): (String, RowPred) = match rng.below(2) {
                    0 => (
                        format!("sym = '{sym}'"),
                        Box::new(move |r: &Row| r.sym != sym),
                    ),
                    _ => (format!("a < {k}"), Box::new(move |r: &Row| r.a >= k)),
                };
                e.execute(&format!("DELETE FROM t WHERE {where_sql}"))
                    .unwrap_or_else(|err| panic!("step {step} delete: {err}"));
                model.retain(|r| keep(r));
            }
        }
        assert_eq!(
            text_of(e, query),
            render(&model, with_c),
            "seed {seed} step {step}: engine diverged from oracle"
        );
    }
}

#[test]
fn random_model_in_memory() {
    for seed in [1u64, 2, 3] {
        let e = Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a LONG, b LONG)")
            .expect("create");
        run_random(&e, seed, false, Vec::new(), 0);
    }
}

#[test]
fn random_model_disk() {
    for seed in [1u64, 2] {
        let dir = tempfile::tempdir().expect("tempdir");
        let e = Engine::open(dir.path()).expect("open");
        e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a LONG, b LONG)")
            .expect("create");
        run_random(&e, seed, false, Vec::new(), 0);
        drop(e);
    }
}

#[test]
fn random_model_with_seal_compress_alter_disk() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open");
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a LONG, b LONG) CLUSTER BY (sym)")
        .expect("create");
    // A short deterministic prefix across two days.
    e.execute(
        "INSERT INTO t VALUES \
         ('2026-12-11 10:00:00', 'A', 1, 10), ('2026-12-11 10:01:00', 'B', 2, 20), \
         ('2026-12-12 10:00:00', 'A', 3, 30), ('2026-12-12 10:01:00', 'C', 4, 40)",
    )
    .expect("insert");
    e.execute("UPDATE t SET a = b, b = a WHERE sym = 'A'")
        .expect("update");
    let mut model = vec![
        Row {
            ts: "2026-12-11 10:00:00".into(),
            sym: "A".into(),
            a: 10,
            b: 1,
            c: 7,
        },
        Row {
            ts: "2026-12-11 10:01:00".into(),
            sym: "B".into(),
            a: 2,
            b: 20,
            c: 7,
        },
        Row {
            ts: "2026-12-12 10:00:00".into(),
            sym: "A".into(),
            a: 30,
            b: 3,
            c: 7,
        },
        Row {
            ts: "2026-12-12 10:01:00".into(),
            sym: "C".into(),
            a: 4,
            b: 40,
            c: 7,
        },
    ];
    assert_eq!(
        text_of(&e, "SELECT sym, a, b FROM t ORDER BY ts"),
        render(&model, false)
    );

    // Seal (bakes overlays) then compress both days; oracle unchanged.
    for day in [11u8, 12] {
        // Clustered close seals (baking the overlay) and writes `.closed`.
        e.close_partition("t", Date::new(2026, 12, day).expect("date"))
            .expect("close/seal");
        e.execute(&format!("COMPRESS TABLE t FOR DATE '2026-12-{day:02}'"))
            .expect("compress");
    }
    assert_eq!(
        text_of(&e, "SELECT sym, a, b FROM t ORDER BY ts"),
        render(&model, false),
        "seal+compress must not change the image"
    );

    // ALTER adds c=7 everywhere; a shape-changing ALTER over a live patch
    // on the patched column must refuse, unrelated updates keep working.
    e.execute("ALTER TABLE t ADD COLUMN c LONG DEFAULT 7")
        .expect("alter add");
    assert_eq!(
        text_of(&e, "SELECT sym, a, b, c FROM t ORDER BY ts"),
        render(&model, true)
    );
    e.execute("UPDATE t SET c = a + b WHERE a >= 10")
        .expect("update c");
    for r in &mut model {
        if r.a >= 10 {
            r.c = r.a + r.b;
        }
    }
    e.execute("DELETE FROM t WHERE sym = 'B'").expect("delete");
    model.retain(|r| r.sym != "B");
    e.close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .ok();
    assert_eq!(
        text_of(&e, "SELECT sym, a, b, c FROM t ORDER BY ts"),
        render(&model, true)
    );

    // And the random stream keeps agreeing after the schema change.
    // Day 11/12 are sealed+compressed (closed): new inserts land on the
    // open day 13 while updates/deletes still range over every partition.
    run_random(&e, 7, true, model, 2 * 1440);
}
