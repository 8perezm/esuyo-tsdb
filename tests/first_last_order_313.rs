//! Issue #313: `first()`/`last()` in SAMPLE BY and GROUP BY follow
//! timestamp order (ties by storage order), not scan order, on
//! every kernel shape. Expected values are computed by the small
//! independent reference below from the same rows inserted into
//! the engine; the reference never calls the engine.

use esuyo_tsdb::{Engine, QueryResult};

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

fn oks(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    text_rows(engine, sql)
}

fn f(row: &[Option<String>], col: usize) -> f64 {
    row[col]
        .as_deref()
        .unwrap_or_else(|| panic!("expected numeric cell at col {col} in {row:?}"))
        .parse::<f64>()
        .expect("numeric cell")
}

fn assert_open_close(
    rows: &[Vec<Option<String>>],
    col_o: usize,
    col_c: usize,
    expect: &[(f64, f64)],
    ctx: &str,
) {
    assert_eq!(rows.len(), expect.len(), "{ctx}: row count {rows:?}");
    for (i, (o, c)) in expect.iter().enumerate() {
        assert_eq!(f(&rows[i], col_o), *o, "{ctx} row {i} open");
        assert_eq!(f(&rows[i], col_c), *c, "{ctx} row {i} close");
    }
}

/// The hunt #310 out-of-order probe inserted verbatim:
/// storage order 10:05, 10:00, 10:10, 10:07 -> by-timestamp
/// open/close are 100/110, storage first/last were 105/107.
fn probe_engine() -> Engine {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE ot (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO ot VALUES \
         ('2026-03-06 10:05:00','A',105.0,1), \
         ('2026-03-06 10:00:00','A',100.0,1), \
         ('2026-03-06 10:10:00','A',110.0,1), \
         ('2026-03-06 10:07:00','A',107.0,1)",
    );
    engine
}

#[test]
fn hunt_probe_all_kernel_shapes_agree() {
    let engine = probe_engine();
    // Plain SAMPLE BY.
    let rows = oks(&engine, "SELECT ts, sym, first(px) AS o, last(px) AS c, max(px) AS h, min(px) AS l FROM ot SAMPLE BY 15m ORDER BY ts");
    assert_open_close(&rows, 2, 3, &[(100.0, 110.0)], "plain sample by");
    assert_eq!(f(&rows[0], 4), 110.0);
    assert_eq!(f(&rows[0], 5), 100.0);
    // Tautological WHERE (forces a different kernel historically).
    let rows = oks(&engine, "SELECT ts, sym, first(px) AS o, last(px) AS c FROM ot WHERE sym = 'A' SAMPLE BY 15m ORDER BY ts");
    assert_open_close(&rows, 2, 3, &[(100.0, 110.0)], "tautological where");
    let rows = oks(&engine, "SELECT ts, sym, first(px) AS o, last(px) AS c FROM ot WHERE px > 0 SAMPLE BY 15m ORDER BY ts");
    assert_open_close(&rows, 2, 3, &[(100.0, 110.0)], "px > 0 where");
    // Extra aggregate alongside.
    let rows = oks(&engine, "SELECT ts, sym, first(px) AS o, last(px) AS c, count(*), sum(qty) FROM ot SAMPLE BY 15m ORDER BY ts");
    assert_open_close(&rows, 2, 3, &[(100.0, 110.0)], "extra aggregate");
    // GROUP BY.
    let rows = oks(
        &engine,
        "SELECT sym, first(px) AS o, last(px) AS c FROM ot GROUP BY sym ORDER BY sym",
    );
    assert_open_close(&rows, 1, 2, &[(100.0, 110.0)], "group by sym");
    // first(ts)/last(ts) equal min/max by construction.
    let rows = oks(&engine, "SELECT sym, first(ts) AS fts, last(ts) AS lts, min(ts) AS mn, max(ts) AS mx FROM ot GROUP BY sym");
    assert_eq!(rows[0][1], rows[0][3], "first(ts) == min(ts): {rows:?}");
    assert_eq!(rows[0][2], rows[0][4], "last(ts) == max(ts): {rows:?}");
    assert!(
        rows[0][1].as_deref().unwrap().contains("10:00:00"),
        "{rows:?}"
    );
    assert!(
        rows[0][2].as_deref().unwrap().contains("10:10:00"),
        "{rows:?}"
    );
    // Ungrouped aggregate over the whole table.
    let rows = oks(&engine, "SELECT first(px) AS o, last(px) AS c FROM ot");
    assert_open_close(&rows, 0, 1, &[(100.0, 110.0)], "ungrouped");
    // Derived source (no designated timestamp): storage order.
    let rows = oks(&engine, "SELECT sym, first(px) AS o, last(px) AS c FROM (SELECT * FROM ot) s GROUP BY sym ORDER BY sym");
    assert_open_close(
        &rows,
        1,
        2,
        &[(105.0, 107.0)],
        "derived source keeps storage order",
    );
}

#[test]
fn duplicate_timestamp_ties_and_null_extremal_rows() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE tt (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    // Earliest ts duplicated: earliest-stored (100) wins first().
    // Latest ts duplicated: latest-stored (111) wins last().
    // The 09:59 NULL-px row is the global earliest row and the
    // 10:20 NULL-px row the global latest, so under issue #293
    // (extremal row wins even when NULL) GROUP BY first/last over
    // the whole table are NULL; within the 10:00 bucket the
    // extremal rows are 10:00 (100) and 10:20 (NULL).
    ok(
        &engine,
        "INSERT INTO tt VALUES \
         ('2026-03-06 09:59:00','A',NULL), \
         ('2026-03-06 10:00:00','A',100.0), \
         ('2026-03-06 10:00:00','A',101.0), \
         ('2026-03-06 10:05:00','A',105.0), \
         ('2026-03-06 10:10:00','A',110.0), \
         ('2026-03-06 10:10:00','A',111.0), \
         ('2026-03-06 10:20:00','A',NULL)",
    );
    let rows = oks(
        &engine,
        "SELECT sym, first(px) AS o, last(px) AS c FROM tt GROUP BY sym",
    );
    assert_eq!(rows[0][1], None, "global earliest row is NULL: {rows:?}");
    assert_eq!(rows[0][2], None, "global latest row is NULL: {rows:?}");
    let rows = oks(
        &engine,
        "SELECT ts, sym, first(px) AS o, last(px) AS c FROM tt SAMPLE BY 30m ORDER BY ts",
    );
    // 09:59 NULL row forms the 09:30 bucket with NULL first/last.
    assert_eq!(rows.len(), 2, "ties sample rows: {rows:?}");
    assert_eq!(rows[0][2], None, "09:30 bucket all-null first: {rows:?}");
    assert_eq!(rows[0][3], None, "09:30 bucket all-null last: {rows:?}");
    assert_eq!(f(&rows[1], 2), 100.0, "10:00 bucket open: {rows:?}");
    assert_eq!(
        rows[1][3], None,
        "10:00 bucket close is the 10:20 NULL row: {rows:?}"
    );

    // All-NULL group stays NULL.
    ok(
        &engine,
        "CREATE TABLE nn (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    ok(
        &engine,
        "INSERT INTO nn VALUES ('2026-03-06 10:00:00','A',NULL), ('2026-03-06 10:01:00','A',NULL)",
    );
    let rows = oks(
        &engine,
        "SELECT sym, first(px) AS o, last(px) AS c FROM nn GROUP BY sym",
    );
    assert_eq!(rows[0][1], None, "all-null first: {rows:?}");
    assert_eq!(rows[0][2], None, "all-null last: {rows:?}");
}

#[test]
fn keyed_sample_by_fill_and_calendar_align() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE ft (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO ft VALUES \
         ('2026-03-06 10:05:00','A',105.0,1), \
         ('2026-03-06 10:00:00','A',100.0,1), \
         ('2026-03-06 10:40:00','A',140.0,1), \
         ('2026-03-06 10:35:00','A',135.0,1), \
         ('2026-03-06 10:00:00','B',200.0,1), \
         ('2026-03-06 09:55:00','B',195.0,1)",
    );
    // 15m buckets: B@09:45 (195), A@10:00 (100/105), B@10:00 (200),
    // A@10:15 filled, A@10:30 (135/140).
    let rows = oks(&engine, "SELECT ts, sym, first(px) AS o, last(px) AS c FROM ft SAMPLE BY 15m FILL(NULL) ORDER BY ts, sym");
    assert_eq!(rows.len(), 5, "fill rows: {rows:?}");
    assert_open_close(&rows[0..1], 2, 3, &[(195.0, 195.0)], "fill B first bucket");
    assert_open_close(&rows[1..2], 2, 3, &[(100.0, 105.0)], "fill A first bucket");
    assert_open_close(&rows[2..3], 2, 3, &[(200.0, 200.0)], "fill B second bucket");
    assert_eq!(rows[3][1].as_deref(), Some("A"));
    assert_eq!(rows[3][2], None, "filled bucket first is NULL: {rows:?}");
    assert_open_close(&rows[4..5], 2, 3, &[(135.0, 140.0)], "fill A last bucket");

    // ALIGN TO CALENDAR TIME ZONE: 1h buckets in UTC zone. B splits
    // across the 09:00 (09:55 row) and 10:00 (10:00 row) buckets.
    let rows = oks(&engine, "SELECT ts, sym, first(px) AS o, last(px) AS c FROM ft SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'UTC' ORDER BY ts, sym");
    assert_open_close(
        &rows,
        2,
        3,
        &[(195.0, 195.0), (100.0, 140.0), (200.0, 200.0)],
        "align calendar UTC",
    );
}

// ---------------------------------------------------------------------------
// Seeded instances vs an independent in-test oracle (N = 32).
// ---------------------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[derive(Clone)]
struct TRow {
    seq: usize, // storage position (insertion index)
    sym: &'static str,
    ts_sec: i64, // seconds within the day, from 09:30
    px: Option<f64>,
}

fn expected_open_close(rows: &[TRow], sym: &str, lo: i64, hi: i64) -> (Option<f64>, Option<f64>) {
    // Issue #293: the extremal row wins even when its px is NULL,
    // so NULL rows are candidates like any other row.
    let mut cand: Vec<&TRow> = rows
        .iter()
        .filter(|r| r.sym == sym && r.ts_sec >= lo && r.ts_sec < hi)
        .collect();
    cand.sort_by_key(|r| (r.ts_sec, r.seq));
    (
        cand.first().and_then(|r| r.px),
        cand.last().and_then(|r| r.px),
    )
}

#[test]
fn seeded_ohlc_instances_match_oracle() {
    let engine = Engine::in_memory();
    let syms = ["AAA", "BBB"];
    let mut checked = 0usize;
    for seed in 0..32u64 {
        let mut rng = Rng(0x51AB_3130_0000 + seed);
        let n = 40 + (rng.below(30) as usize);
        let mut rows: Vec<TRow> = (0..n)
            .map(|seq| TRow {
                seq,
                sym: syms[rng.below(2) as usize],
                ts_sec: (rng.below(90) as i64) * 37, // 0..~55min, duplicates likely
                px: if rng.below(6) == 0 {
                    None
                } else {
                    Some(50.0 + rng.below(10_000) as f64 / 100.0)
                },
            })
            .collect();
        // Deterministic shuffle: Fisher-Yates on a clone for storage order.
        let mut storage = rows.clone();
        for i in (1..storage.len()).rev() {
            let j = rng.below(i as u64 + 1) as usize;
            storage.swap(i, j);
        }
        for (idx, r) in storage.iter_mut().enumerate() {
            r.seq = idx;
        }
        rows = storage.clone();

        ok(&engine, "DROP TABLE IF EXISTS s313");
        ok(
            &engine,
            "CREATE TABLE s313 (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        let base = 9 * 3600 + 30 * 60;
        for chunk in storage.chunks(16) {
            let values: Vec<String> = chunk
                .iter()
                .map(|r| {
                    let t = base + r.ts_sec;
                    let px = r.px.map_or_else(|| "NULL".to_string(), |v| v.to_string());
                    format!(
                        "('2026-03-06 {:02}:{:02}:{:02}','{}',{})",
                        t / 3600,
                        (t / 60) % 60,
                        t % 60,
                        r.sym,
                        px
                    )
                })
                .collect();
            ok(
                &engine,
                &format!("INSERT INTO s313 VALUES {}", values.join(",")),
            );
        }

        // SAMPLE BY 15m oracle compare.
        let srows = oks(&engine, "SELECT ts, sym, first(px) AS o, last(px) AS c FROM s313 SAMPLE BY 15m ORDER BY ts, sym");
        let mut expect: Vec<(String, &'static str, Option<f64>, Option<f64>)> = Vec::new();
        for sym in syms {
            for b in 0..4i64 {
                let lo = b * 900;
                let (o, c) = expected_open_close(&rows, sym, lo, lo + 900);
                // A bucket with rows but only NULL px still emits a
                // row (NULL first/last); include it.
                let has_rows = rows
                    .iter()
                    .any(|r| r.sym == sym && r.ts_sec >= lo && r.ts_sec < lo + 900);
                if has_rows {
                    let t = base + lo;
                    expect.push((
                        format!(
                            "2026-03-06 {:02}:{:02}:{:02}",
                            t / 3600,
                            (t / 60) % 60,
                            t % 60
                        ),
                        sym,
                        o,
                        c,
                    ));
                }
            }
        }
        // Compare keyed by (bucket, sym) from the engine rows.
        assert_eq!(
            srows.len(),
            expect.len(),
            "seed {seed} sample row count: {srows:?}"
        );
        for er in &expect {
            let hit = srows.iter().find(|r| {
                r[0].as_deref().is_some_and(|t| t.starts_with(&er.0))
                    && r[1].as_deref() == Some(er.1)
            });
            let hit =
                hit.unwrap_or_else(|| panic!("seed {seed}: missing bucket {} {}", er.0, er.1));
            let got_o: Option<f64> = hit[2].as_deref().map(|s| s.parse().expect("open numeric"));
            let got_c: Option<f64> = hit[3].as_deref().map(|s| s.parse().expect("close numeric"));
            assert_eq!(got_o, er.2, "seed {seed} {} {} open: {hit:?}", er.0, er.1);
            assert_eq!(got_c, er.3, "seed {seed} {} {} close: {hit:?}", er.0, er.1);
            checked += 1;
        }

        // GROUP BY sym oracle compare (whole-day buckets).
        let grows = oks(
            &engine,
            "SELECT sym, first(px) AS o, last(px) AS c FROM s313 GROUP BY sym ORDER BY sym",
        );
        assert_eq!(grows.len(), 2, "seed {seed} group rows");
        for (gi, sym) in syms.iter().enumerate() {
            let (o, c) = expected_open_close(&rows, sym, 0, i64::MAX / 2);
            assert_eq!(grows[gi][0].as_deref(), Some(*sym));
            let got_o: Option<f64> = grows[gi][1]
                .as_deref()
                .map(|s| s.parse().expect("open numeric"));
            let got_c: Option<f64> = grows[gi][2]
                .as_deref()
                .map(|s| s.parse().expect("close numeric"));
            assert_eq!(got_o, o, "seed {seed} {sym} group open: {:?}", grows[gi]);
            assert_eq!(got_c, c, "seed {seed} {sym} group close: {:?}", grows[gi]);
            checked += 1;
        }
    }
    assert!(checked >= 32, "oracle compared only {checked} buckets");
}

// ---------------------------------------------------------------------------
// Disk shapes: sorted vs shuffled equivalence, seal/compress, restart,
// many partitions (parallel chunks), explicit-tx staged rows.
// ---------------------------------------------------------------------------

fn disk_probe(dir: &std::path::Path, shuffled: bool) -> Engine {
    let engine = Engine::open(dir).expect("open disk engine");
    ok(
        &engine,
        "CREATE TABLE ot (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    let vals = [
        "('2026-03-06 10:05:00','A',105.0,1)",
        "('2026-03-06 10:00:00','A',100.0,1)",
        "('2026-03-06 10:10:00','A',110.0,1)",
        "('2026-03-06 10:07:00','A',107.0,1)",
    ];
    let order: Vec<&str> = if shuffled {
        vals.to_vec()
    } else {
        vec![vals[1], vals[0], vals[3], vals[2]]
    };
    ok(
        &engine,
        &format!("INSERT INTO ot VALUES {}", order.join(",")),
    );
    engine
}

#[test]
fn disk_sorted_and_shuffled_agree_and_survive_seal_compress_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let q = "SELECT ts, sym, first(px) AS o, last(px) AS c FROM ot SAMPLE BY 15m ORDER BY ts";
    let g = "SELECT sym, first(px) AS o, last(px) AS c FROM ot GROUP BY sym ORDER BY sym";
    {
        let engine = disk_probe(dir.path(), true);
        assert_open_close(&oks(&engine, q), 2, 3, &[(100.0, 110.0)], "disk shuffled");
        assert_open_close(
            &oks(&engine, g),
            1,
            2,
            &[(100.0, 110.0)],
            "disk shuffled group",
        );
        ok(&engine, "SEAL TABLE ot FOR DATE '2026-03-06'");
        assert_open_close(&oks(&engine, q), 2, 3, &[(100.0, 110.0)], "disk sealed");
        // COMPRESS refuses the newest open partition; a newer day
        // makes 2026-03-06 eligible.
        ok(
            &engine,
            "INSERT INTO ot VALUES ('2026-03-07 10:00:00','A',200.0,1)",
        );
        ok(&engine, "COMPRESS TABLE ot FOR DATE '2026-03-06'");
        let q1 = "SELECT ts, sym, first(px) AS o, last(px) AS c FROM ot WHERE ts < '2026-03-07' SAMPLE BY 15m ORDER BY ts";
        assert_open_close(
            &oks(&engine, q1),
            2,
            3,
            &[(100.0, 110.0)],
            "disk compressed",
        );
    }
    {
        // Restart: reopen the same data dir.
        let engine = Engine::open(dir.path()).expect("reopen");
        let q1 = "SELECT ts, sym, first(px) AS o, last(px) AS c FROM ot WHERE ts < '2026-03-07' SAMPLE BY 15m ORDER BY ts";
        assert_open_close(&oks(&engine, q1), 2, 3, &[(100.0, 110.0)], "after restart");
        let grows = oks(&engine, "SELECT sym, first(px) AS o, last(px) AS c FROM ot WHERE ts < '2026-03-07' GROUP BY sym ORDER BY sym");
        assert_open_close(&grows, 1, 2, &[(100.0, 110.0)], "after restart group");
    }
    let dir2 = tempfile::tempdir().expect("tempdir");
    let engine = disk_probe(dir2.path(), false);
    assert_open_close(
        &oks(&engine, q),
        2,
        3,
        &[(100.0, 110.0)],
        "disk sorted insert",
    );
}

#[test]
fn parallel_chunks_over_many_partitions() {
    // 80k rows (> one 64Ki chunk) across 4 day partitions, each day
    // shuffled; px encodes the timestamp second (1000 + sec) so the
    // expected open/close are known exactly on every kernel.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    ok(
        &engine,
        "CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    let mut rng = Rng(0xB16000);
    for day in 1..=4u32 {
        let mut secs: Vec<u32> = (0..20_000u32).collect();
        for i in (1..secs.len()).rev() {
            let j = rng.below(i as u64 + 1) as usize;
            secs.swap(i, j);
        }
        for chunk in secs.chunks(2000) {
            let values: Vec<String> = chunk
                .iter()
                .map(|&sec| {
                    format!(
                        "('2026-03-{:02} {:02}:{:02}:{:02}','A',{}.0)",
                        day,
                        10 + sec / 3600,
                        (sec / 60) % 60,
                        sec % 60,
                        1000 + sec
                    )
                })
                .collect();
            ok(
                &engine,
                &format!("INSERT INTO big VALUES {}", values.join(",")),
            );
        }
    }
    // GROUP BY over all 4 partitions (parallel chunk partials merge):
    // earliest is day1 sec0 (px 1000), latest day4 sec19999 (px 20999).
    let rows = oks(
        &engine,
        "SELECT sym, first(px) AS o, last(px) AS c FROM big GROUP BY sym",
    );
    assert_open_close(&rows, 1, 2, &[(1000.0, 20999.0)], "parallel group by");
    // Keyless SAMPLE BY 6h on day 1 only: 10:00..15:33 spans the
    // 06:00 and 12:00 epoch buckets.
    let rows = oks(
        &engine,
        "SELECT ts, sym, first(px) AS o, last(px) AS c FROM big WHERE ts < '2026-03-02' SAMPLE BY 6h ORDER BY ts",
    );
    assert_open_close(
        &rows,
        2,
        3,
        &[(1000.0, 8199.0), (8200.0, 20999.0)],
        "parallel sample by day1",
    );
}

/// Explicit-tx staging is a per-session (pgwire) feature: staged
/// rows must interleave with live rows by timestamp, not by the
/// overlay's append position.
#[cfg(feature = "server")]
mod explicit_tx_pg {
    use std::sync::Arc;

    use esuyo_tsdb::pg::{AuthMode, PgConfig, ServerHandle};
    use esuyo_tsdb::Engine;
    use tokio_postgres::{Client, Config, NoTls};

    async fn start(setup: &[&str]) -> (Client, ServerHandle) {
        let engine = Arc::new(Engine::in_memory());
        for sql in setup {
            engine
                .execute(sql)
                .unwrap_or_else(|e| panic!("setup {sql:?}: {e}"));
        }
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
            .dbname("esuyo")
            .application_name("first_last_order_313");
        let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        (client, server)
    }

    async fn rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
        let msgs = client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("query failed: {e:?}\nSQL:\n{sql}"));
        msgs.into_iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => {
                    Some((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect())
                }
                _ => None,
            })
            .collect()
    }

    async fn cmd(client: &Client, sql: &str) {
        let _ = rows(client, sql).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn explicit_tx_staged_rows_order_by_timestamp() {
        let (client, _server) = start(&[
            "CREATE TABLE ot (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
            "INSERT INTO ot VALUES ('2026-03-06 10:05:00','A',105.0,1), ('2026-03-06 10:00:00','A',100.0,1), ('2026-03-06 10:10:00','A',110.0,1)",
        ])
        .await;
        cmd(&client, "BEGIN").await;
        cmd(
            &client,
            "INSERT INTO ot VALUES ('2026-03-06 09:59:00','A',99.0,1), ('2026-03-06 10:11:00','A',111.0,1)",
        )
        .await;
        let r = rows(
            &client,
            "SELECT sym, first(px) AS o, last(px) AS c FROM ot GROUP BY sym",
        )
        .await;
        assert_eq!(r[0][1].as_deref(), Some("99"), "staged group open: {r:?}");
        assert_eq!(r[0][2].as_deref(), Some("111"), "staged group close: {r:?}");
        let r = rows(
            &client,
            "SELECT ts, sym, first(px) AS o, last(px) AS c FROM ot SAMPLE BY 15m ORDER BY ts",
        )
        .await;
        // 09:59 lands in the 09:45 bucket; the rest in 10:00.
        assert_eq!(r.len(), 2, "staged sample rows: {r:?}");
        assert_eq!(r[0][2].as_deref(), Some("99"), "staged sample open: {r:?}");
        assert_eq!(
            r[1][2].as_deref(),
            Some("100"),
            "staged sample second open: {r:?}"
        );
        assert_eq!(
            r[1][3].as_deref(),
            Some("111"),
            "staged sample close: {r:?}"
        );
        cmd(&client, "COMMIT").await;
        let r = rows(
            &client,
            "SELECT sym, first(px) AS o, last(px) AS c FROM ot GROUP BY sym",
        )
        .await;
        assert_eq!(r[0][1].as_deref(), Some("99"), "after commit open: {r:?}");
        assert_eq!(r[0][2].as_deref(), Some("111"), "after commit close: {r:?}");
    }
}
