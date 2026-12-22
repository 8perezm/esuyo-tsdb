//! SPLICE JOIN (issue #255): the full as-of join.
//!
//! Semantics under test: every row of both sides, each paired with
//! the latest preceding row of the other side (equal keys,
//! greatest designated timestamp `<=` its own; last in storage
//! order wins timestamp ties), NULL-extended when there is none
//! (before the first counterpart, NULL key/time, absent key). A
//! pair produced from both directions is emitted once.

use esuyo_tsdb::{Engine, QueryResult};

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn pair_rows(engine: &Engine, sql: &str) -> Vec<(Option<String>, Option<String>)> {
    let mut v: Vec<(Option<String>, Option<String>)> = rows(engine, sql)
        .into_iter()
        .map(|r| (r[0].clone(), r[1].clone()))
        .collect();
    v.sort();
    v
}

fn engine_with(trades: &[&str], quotes: &[&str]) -> Engine {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create trades");
    e.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create quotes");
    if !trades.is_empty() {
        e.execute(&format!(
            "INSERT INTO trades (ts,sym,px,qty) VALUES {}",
            trades.join(",")
        ))
        .expect("insert trades");
    }
    if !quotes.is_empty() {
        e.execute(&format!(
            "INSERT INTO quotes (ts,sym,px,qty) VALUES {}",
            quotes.join(",")
        ))
        .expect("insert quotes");
    }
    e
}

#[test]
fn splice_clean_interleave_keyed() {
    let e = engine_with(
        &[
            "('2026-12-11 10:00:00','A',1.0,1)",
            "('2026-12-11 10:20:00','A',3.0,3)",
            "('2026-12-11 10:40:00','A',5.0,5)",
        ],
        &[
            "('2026-12-11 10:10:00','A',2.0,2)",
            "('2026-12-11 10:30:00','A',4.0,4)",
            "('2026-12-11 10:50:00','A',6.0,6)",
        ],
    );
    let got = pair_rows(
        &e,
        "SELECT t.qty, q.qty FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym)",
    );
    // Left-anchored: (1,NULL),(3,2),(5,4). Right-anchored:
    // (1,2),(3,4),(5,6). No pair is mutual, so 6 rows.
    let n = |v: Option<i64>| v.map(|x| x.to_string());
    let mut want = vec![
        (n(Some(1)), n(None)),
        (n(Some(3)), n(Some(2))),
        (n(Some(5)), n(Some(4))),
        (n(Some(1)), n(Some(2))),
        (n(Some(3)), n(Some(4))),
        (n(Some(5)), n(Some(6))),
    ];
    want.sort();
    assert_eq!(got, want);
    // ASOF on the same data is unchanged: left rows only.
    let asof = pair_rows(
        &e,
        "SELECT t.qty, q.qty FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)",
    );
    assert_eq!(
        asof,
        vec![
            (n(Some(1)), n(None)),
            (n(Some(3)), n(Some(2))),
            (n(Some(5)), n(Some(4))),
        ]
    );
}

#[test]
fn splice_equal_timestamps_and_duplicates() {
    let e = engine_with(
        &[
            "('2026-12-11 09:30:00','AAPL',100.0,10)",
            "('2026-12-11 09:31:00','AAPL',101.0,20)",
            "('2026-12-11 09:32:00','AAPL',102.0,30)",
            "('2026-12-11 09:33:00','AAPL',NULL,15)",
            "('2026-12-11 10:05:00','AAPL',110.0,40)",
            "('2026-12-11 09:30:00','MSFT',200.0,5)",
            "('2026-12-11 09:45:00','MSFT',210.0,6)",
        ],
        &[
            "('2026-12-11 09:29:00','AAPL',99.0,101)",
            "('2026-12-11 09:31:00','AAPL',101.5,102)",
            "('2026-12-11 09:31:00','AAPL',101.6,103)",
            "('2026-12-11 10:00:00','AAPL',109.0,104)",
            "('2026-12-11 09:30:00','MSFT',199.0,105)",
            "('2026-12-11 09:50:00','MSFT',215.0,106)",
        ],
    );
    let got = pair_rows(
        &e,
        "SELECT t.qty, q.qty FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym)",
    );
    let n = |v: Option<i64>| v.map(|x| x.to_string());
    let mut want = vec![
        // Left-anchored (latest quote <= trade; duplicate quote
        // 103 wins at 09:31, equal-ts quote 105 for MSFT 09:30).
        (n(Some(10)), n(Some(101))),
        (n(Some(20)), n(Some(103))),
        (n(Some(30)), n(Some(103))),
        (n(Some(15)), n(Some(103))),
        (n(Some(40)), n(Some(104))),
        (n(Some(5)), n(Some(105))),
        (n(Some(6)), n(Some(105))),
        // Right-anchored rows not already emitted above: quote
        // 101 precedes every AAPL trade; 102 is the shadowed
        // duplicate; 104 pairs with the 09:33 trade; 106 with the
        // MSFT 09:45 trade. (20,103) and (5,105) are mutual and
        // emitted once.
        (n(None), n(Some(101))),
        (n(Some(20)), n(Some(102))),
        (n(Some(15)), n(Some(104))),
        (n(Some(6)), n(Some(106))),
    ];
    want.sort();
    assert_eq!(got, want);
}

#[test]
fn splice_empty_sides_and_absent_key() {
    // Empty right: every left row, NULL counterpart.
    let e = engine_with(&["('2026-12-11 10:00:00','A',1.0,1)"], &[]);
    let got = rows(
        &e,
        "SELECT t.qty, q.qty FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym)",
    );
    assert_eq!(got, vec![vec![Some("1".to_string()), None]]);
    // Empty left: every right row, NULL counterpart.
    let e = engine_with(&[], &["('2026-12-11 10:00:00','A',1.0,1)"]);
    let got = rows(
        &e,
        "SELECT t.qty, q.qty FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym)",
    );
    assert_eq!(got, vec![vec![None, Some("1".to_string())]]);
    // Both empty.
    let e = engine_with(&[], &[]);
    let got = rows(
        &e,
        "SELECT t.qty FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym)",
    );
    assert!(got.is_empty(), "{got:?}");
    // A key present on only one side still emits its rows.
    let e = engine_with(
        &["('2026-12-11 10:00:00','ONLYT',1.0,7)"],
        &["('2026-12-11 10:00:00','ONLYQ',2.0,8)"],
    );
    let got = pair_rows(
        &e,
        "SELECT t.qty, q.qty FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym)",
    );
    assert_eq!(
        got,
        vec![(None, Some("8".to_string())), (Some("7".to_string()), None),]
    );
}

#[test]
fn splice_unkeyed_bare_key_and_tolerance() {
    // Unkeyed (no ON): designated timestamps pair the streams.
    let e = engine_with(
        &[
            "('2026-12-11 10:00:00','A',1.0,1)",
            "('2026-12-11 10:20:00','B',3.0,3)",
        ],
        &[
            "('2026-12-11 10:10:00','C',2.0,2)",
            "('2026-12-11 10:30:00','D',4.0,4)",
        ],
    );
    let got = pair_rows(&e, "SELECT t.qty, q.qty FROM trades t SPLICE JOIN quotes q");
    let n = |v: Option<i64>| v.map(|x| x.to_string());
    let mut want = vec![
        (n(Some(1)), n(None)),
        (n(Some(3)), n(Some(2))),
        (n(Some(1)), n(Some(2))),
        (n(Some(3)), n(Some(4))),
    ];
    want.sort();
    assert_eq!(got, want);

    // Bare-column ON (sym) reads as t.sym = q.sym.
    let e = engine_with(
        &["('2026-12-11 10:20:00','A',3.0,3)"],
        &["('2026-12-11 10:10:00','A',2.0,2)"],
    );
    let bare = pair_rows(
        &e,
        "SELECT t.qty, q.qty FROM trades t SPLICE JOIN quotes q ON (sym)",
    );
    let qualified = pair_rows(
        &e,
        "SELECT t.qty, q.qty FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym)",
    );
    assert_eq!(bare, qualified);
    assert_eq!(bare.len(), 2);

    // TOLERANCE: a counterpart older than the tolerance pairs as
    // NULL, but its own anchored row is still emitted.
    let e = engine_with(
        &["('2026-12-11 10:00:00','A',1.0,1)"],
        &[
            "('2026-12-11 09:00:00','A',9.0,9)",
            "('2026-12-11 09:58:00','A',8.0,8)",
        ],
    );
    let got = pair_rows(
        &e,
        "SELECT t.qty, q.qty FROM trades t \
         SPLICE JOIN quotes q ON (t.sym = q.sym) TOLERANCE 5m",
    );
    // (1,8): left row pairs with quote 8 (2m old, within
    // tolerance). (None,8): quote 8 precedes every trade, so its
    // own anchored row has no left counterpart. (None,9): the
    // 09:00 quote likewise; the 60m gap to the trade exceeds the
    // tolerance in the other direction too.
    let mut want = vec![
        (n(Some(1)), n(Some(8))),
        (n(None), n(Some(9))),
        (n(None), n(Some(8))),
    ];
    want.sort();
    assert_eq!(got, want);
}

#[test]
fn splice_filters_projections_and_aggregates() {
    let e = engine_with(
        &[
            "('2026-12-11 10:00:00','A',1.0,1)",
            "('2026-12-11 10:20:00','A',3.0,3)",
        ],
        &[
            "('2026-12-11 10:10:00','A',2.0,2)",
            "('2026-12-11 10:30:00','A',4.0,4)",
        ],
    );
    // Aggregate over the spliced relation (4 rows; q present in 3).
    let got = rows(
        &e,
        "SELECT count(*) AS n, count(q.px) AS matched, count(t.px) AS trades \
         FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym)",
    );
    assert_eq!(
        got,
        vec![vec![
            Some("4".to_string()),
            Some("3".to_string()),
            Some("4".to_string())
        ]]
    );
    // WHERE over output columns filters after the splice.
    let got = rows(
        &e,
        "SELECT count(*) FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym) \
         WHERE q.px IS NOT NULL",
    );
    assert_eq!(got, vec![vec![Some("3".to_string())]]);
    let got = rows(
        &e,
        "SELECT coalesce(t.px, q.px) AS px FROM trades t \
         SPLICE JOIN quotes q ON (t.sym = q.sym) ORDER BY px",
    );
    // coalesce(t.px, q.px) per spliced row: (1,NULL)->1,
    // (3,2)->3, (1,2)->1, (3,4)->3.
    assert_eq!(
        got,
        vec![
            vec![Some("1".to_string())],
            vec![Some("1".to_string())],
            vec![Some("3".to_string())],
            vec![Some("3".to_string())],
        ]
    );
    // GROUP BY over the splice output.
    let got = rows(
        &e,
        "SELECT coalesce(t.sym, q.sym) AS s, count(*) AS n FROM trades t \
         SPLICE JOIN quotes q ON (t.sym = q.sym) GROUP BY s ORDER BY s",
    );
    assert_eq!(
        got,
        vec![vec![Some("A".to_string()), Some("4".to_string())]]
    );
}

#[test]
fn splice_unsupported_forms_are_refused() {
    let e = engine_with(
        &["('2026-12-11 10:00:00','A',1.0,1)"],
        &["('2026-12-11 10:00:00','A',2.0,2)"],
    );
    // USING is not a splice form.
    let err = e
        .execute("SELECT * FROM trades t SPLICE JOIN quotes q USING (sym)")
        .expect_err("SPLICE ... USING must be refused");
    assert!(
        err.to_string().contains("SPLICE JOIN"),
        "unexpected error: {err}"
    );
    // Residual (non-key, non-time) ON conditions are refused.
    let err = e
        .execute(
            "SELECT * FROM trades t SPLICE JOIN quotes q \
             ON (t.sym = q.sym AND t.qty > 100)",
        )
        .expect_err("SPLICE with residual ON must be refused");
    assert!(
        err.to_string().contains("SPLICE JOIN"),
        "unexpected error: {err}"
    );
    // A following time comparison is refused (preceding only).
    assert!(e
        .execute(
            "SELECT * FROM trades t SPLICE JOIN quotes q \
             ON (t.sym = q.sym AND q.ts >= t.ts)"
        )
        .is_err());
    // SPLICE outside a SELECT FROM is refused, not a panic.
    assert!(e.execute("SPLICE JOIN quotes q").is_err());
}

// ---------------------------------------------------------------------------
// Oracle: nested-loop reference at N=10k (5k rows per side).
// ---------------------------------------------------------------------------

struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

fn fmt_ts(offset_secs: i64) -> String {
    // Base 2026-01-05 00:00:00; offsets stay within Jan 5..12.
    let day = 5 + offset_secs / 86400;
    let rem = offset_secs % 86400;
    format!(
        "2026-01-{:02} {:02}:{:02}:{:02}",
        day,
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

#[test]
fn splice_oracle_random_10k() {
    const N: usize = 5000;
    let e = Engine::in_memory();
    e.execute("CREATE TABLE lt (ts TIMESTAMP, sym SYMBOL, px LONG)")
        .expect("create lt");
    e.execute("CREATE TABLE rq (ts TIMESTAMP, sym SYMBOL, px LONG)")
        .expect("create rq");
    let syms = ["A", "B", "C", "D"];
    let mut rng = Lcg(0x05ee_d255);
    // Per side: strictly increasing offsets (no same-side ties),
    // interleaved symbols, px = unique row code.
    let mut left: Vec<(i64, usize)> = Vec::with_capacity(N); // (ts offset, sym idx)
    let mut right: Vec<(i64, usize)> = Vec::with_capacity(N);
    for i in 0..N {
        left.push((
            (i as i64) * 120 + (rng.next() % 60) as i64,
            (rng.next() % 4) as usize,
        ));
    }
    for i in 0..N {
        right.push((
            (i as i64) * 120 + 30 + (rng.next() % 60) as i64,
            (rng.next() % 4) as usize,
        ));
    }
    let load = |e: &Engine, table: &str, data: &[(i64, usize)], code0: i64| {
        for (start, chunk) in data.chunks(500).enumerate() {
            let vals: Vec<String> = chunk
                .iter()
                .enumerate()
                .map(|(k, (off, s))| {
                    format!(
                        "('{}','{}',{})",
                        fmt_ts(*off),
                        syms[*s],
                        code0 + (start * 500 + k) as i64 + 1
                    )
                })
                .collect();
            e.execute(&format!(
                "INSERT INTO {table} (ts,sym,px) VALUES {}",
                vals.join(",")
            ))
            .unwrap_or_else(|err| panic!("insert {table}: {err}"));
        }
    };
    load(&e, "lt", &left, 0);
    load(&e, "rq", &right, 100_000);

    // Nested-loop oracle: for each row, latest preceding row of
    // the other side with equal sym (greatest ts <= own; offsets
    // are unique per side so no tie-break ambiguity).
    let latest =
        |mine_ts: i64, mine_sym: usize, other: &[(i64, usize)], other_code0: i64| -> Option<i64> {
            let mut best: Option<(i64, i64)> = None; // (ts, code)
            for (k, (ots, osym)) in other.iter().enumerate() {
                if *osym == mine_sym && *ots <= mine_ts {
                    let code = other_code0 + k as i64 + 1;
                    if best.is_none_or(|(bts, _)| *ots >= bts) {
                        best = Some((*ots, code));
                    }
                }
            }
            best.map(|(_, c)| c)
        };
    let mut want: Vec<(Option<i64>, Option<i64>)> = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for (i, (ts, s)) in left.iter().enumerate() {
        let pair = (Some(i as i64 + 1), latest(*ts, *s, &right, 100_000));
        if seen.insert(pair) {
            want.push(pair);
        }
    }
    for (j, (ts, s)) in right.iter().enumerate() {
        let pair = (latest(*ts, *s, &left, 0), Some(100_001 + j as i64));
        if seen.insert(pair) {
            want.push(pair);
        }
    }
    want.sort();

    let got_rows = rows(
        &e,
        "SELECT t.px, q.px FROM lt t SPLICE JOIN rq q ON (t.sym = q.sym)",
    );
    let parse = |c: &Option<String>| c.as_ref().map(|s| s.parse::<i64>().expect("px int"));
    let mut got: Vec<(Option<i64>, Option<i64>)> = got_rows
        .iter()
        .map(|r| (parse(&r[0]), parse(&r[1])))
        .collect();
    got.sort();
    assert_eq!(got.len(), want.len(), "row counts differ");
    assert_eq!(got, want);
}

// ---------------------------------------------------------------------------
// Wire test (pgwire over a real server socket).
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
mod wire {
    use super::*;
    use esuyo_tsdb::pg::{AuthMode, PgConfig};
    use std::sync::Arc;
    use tokio_postgres::{Config, NoTls};

    #[tokio::test(flavor = "multi_thread")]
    async fn splice_join_over_pgwire() {
        let engine = Arc::new(engine_with(
            &[
                "('2026-12-11 10:00:00','A',1.0,1)",
                "('2026-12-11 10:20:00','A',3.0,3)",
            ],
            &[
                "('2026-12-11 10:10:00','A',2.0,2)",
                "('2026-12-11 10:30:00','A',4.0,4)",
            ],
        ));
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            ..Default::default()
        };
        let server = esuyo_tsdb::pg::start(engine, cfg).await.expect("start");
        let addr = server.local_addr();
        let mut ccfg = Config::new();
        ccfg.host("127.0.0.1")
            .port(addr.port())
            .user("esuyo")
            .dbname("esuyo");
        let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let msgs = client
            .simple_query("SELECT count(*) FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym)")
            .await
            .expect("splice over pgwire");
        let mut found = false;
        for m in msgs {
            if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
                assert_eq!(r.get(0), Some("4"));
                found = true;
            }
        }
        assert!(found, "no row returned over pgwire");
    }
}
