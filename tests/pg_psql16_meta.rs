//! psql 16.16 meta-command SQL against the in-process server.
//!
//! The `q_*.sql` fixtures are the exact queries captured with
//! `psql -E` (see `meta_commands_with_E.txt` in the same directory)
//! for the meta-commands in `meta.sql`, run against a database holding
//! the `trades`/`quotes` tables from `session.sql`. Every fixture
//! query is sent verbatim through the simple-query protocol and must
//! succeed with the structured rows psql would format.
#![cfg(feature = "server")]

use std::sync::Arc;

use esuyo_tsdb::pg::{AuthMode, PgConfig};
use esuyo_tsdb::Engine;
use tokio_postgres::{Client, Config, NoTls};

const QUERIES: [(&str, &str); 15] = [
    ("\\l", include_str!("fixtures/psql16/q_01_l.sql")),
    ("\\dn", include_str!("fixtures/psql16/q_02_dn.sql")),
    ("\\dt", include_str!("fixtures/psql16/q_03_dt.sql")),
    ("\\dt+", include_str!("fixtures/psql16/q_04_dtplus.sql")),
    ("\\d", include_str!("fixtures/psql16/q_05_d.sql")),
    (
        "\\d trades",
        include_str!("fixtures/psql16/q_06_d_trades.sql"),
    ),
    (
        "\\d+ quotes",
        include_str!("fixtures/psql16/q_07_dplus_quotes.sql"),
    ),
    ("\\dT", include_str!("fixtures/psql16/q_08_dT.sql")),
    ("\\du", include_str!("fixtures/psql16/q_09_du.sql")),
    ("\\di", include_str!("fixtures/psql16/q_10_di.sql")),
    ("\\dv", include_str!("fixtures/psql16/q_11_dv.sql")),
    ("\\df", include_str!("fixtures/psql16/q_12_df.sql")),
    ("\\dx", include_str!("fixtures/psql16/q_13_dx.sql")),
    (
        "\\d nosuch",
        include_str!("fixtures/psql16/q_14_d_nosuch.sql"),
    ),
    (
        "\\sf nosuch",
        include_str!("fixtures/psql16/q_15_sf_nosuch.sql"),
    ),
];

struct Run {
    columns: Vec<String>,
    rows: Vec<Vec<Option<String>>>,
}

async fn connect() -> (Client, esuyo_tsdb::pg::ServerHandle) {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create trades");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00','AAPL',190.5,100),\
             ('2026-12-11 10:00:20','MSFT',410.25,50),\
             ('2026-12-11 10:01:05','AAPL',190.75,200),\
             ('2026-12-11 10:02:30','AAPL',191.0,NULL)",
        )
        .expect("insert trades");
    engine
        .execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)")
        .expect("create quotes");
    engine
        .execute(
            "INSERT INTO quotes VALUES \
             ('2026-12-11 09:59:59','AAPL',190.4),\
             ('2026-12-11 10:01:00','AAPL',190.7),\
             ('2026-12-11 10:00:00','MSFT',410.0)",
        )
        .expect("insert quotes");

    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg)
        .await
        .expect("start server");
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
    (client, server)
}

async fn run_simple(client: &Client, sql: &str) -> Run {
    let messages = client.simple_query(sql).await.unwrap_or_else(|e| {
        let db = e.as_db_error();
        panic!("query failed: {e} db={db:?}\nSQL:\n{sql}")
    });
    let mut columns: Vec<String> = Vec::new();
    let mut rows: Vec<Vec<Option<String>>> = Vec::new();
    for msg in messages {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
            if columns.is_empty() {
                columns = row.columns().iter().map(|c| c.name().to_string()).collect();
            }
            rows.push(
                (0..row.len())
                    .map(|i| row.get(i).map(|s| s.to_string()))
                    .collect(),
            );
        }
    }
    // A zero-row result still reports columns via a first Row in
    // pgwire responses; if the server returned none, re-derive names
    // from a LIMIT 0 probe is overkill — empty columns with no rows is
    // acceptable only for the zero-row cases asserted below.
    Run { columns, rows }
}

fn col_names(run: &Run) -> Vec<&str> {
    run.columns.iter().map(String::as_str).collect()
}

fn row_strings(run: &Run) -> Vec<Vec<Option<&str>>> {
    run.rows
        .iter()
        .map(|r| r.iter().map(|c| c.as_deref()).collect())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn psql16_meta_command_queries() {
    let (client, server) = connect().await;
    let mut results: Vec<Run> = Vec::new();
    // The last fixture (\sf nosuch cast) is an expected-error query,
    // asserted separately below; run the other 14 here.
    for (idx, (label, sql)) in QUERIES.iter().enumerate() {
        if idx == 14 {
            let _ = label;
            continue;
        }
        let run = run_simple(&client, sql).await;
        results.push(run);
        let _ = label;
    }

    // \l — database list (all psql 16 columns present).
    let r = &results[0];
    assert_eq!(
        col_names(r),
        vec![
            "Name",
            "Owner",
            "Encoding",
            "Locale Provider",
            "Collate",
            "Ctype",
            "ICU Locale",
            "ICU Rules",
            "Access privileges"
        ]
    );
    let rows = row_strings(r);
    assert_eq!(rows.len(), 1, "\\l rows: {rows:?}");
    assert_eq!(rows[0][0], Some("esuyo"));
    assert_eq!(rows[0][1], Some("esuyo"));
    assert_eq!(rows[0][2], Some("UTF8"));
    assert_eq!(rows[0][3], Some("libc"));

    // \dn — schemas: only public (plus hidden pg_catalog/info).
    let r = &results[1];
    assert_eq!(col_names(r), vec!["Name", "Owner"]);
    let rows = row_strings(r);
    assert_eq!(rows, vec![vec![Some("public"), Some("esuyo")]]);

    // \dt / \dt+ / \d — only real user tables, never virtual catalogs.
    for idx in [2usize, 3, 4] {
        let r = &results[idx];
        let rows = row_strings(r);
        let mut names: Vec<&str> = rows.iter().map(|row| row[1].unwrap_or("")).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            vec!["quotes", "trades"],
            "relation listing #{idx} leaked rows: {rows:?}"
        );
        assert!(
            rows.iter().all(|row| row[0] == Some("public")),
            "listing #{idx} must be public-only: {rows:?}"
        );
    }
    // \dt+ extras.
    let r = &results[3];
    let rows = row_strings(r);
    for row in &rows {
        assert_eq!(row[4], Some("permanent"), "\\dt+ persistence: {row:?}");
        assert_eq!(row[5], Some("heap"), "\\dt+ access method: {row:?}");
    }

    // \d trades / \d+ quotes — relation lookup stage.
    for (idx, expect_name, expect_header) in [
        (5usize, "trades", "Table \"public.trades\""),
        (6usize, "quotes", "Table \"public.quotes\""),
    ] {
        let r = &results[idx];
        assert_eq!(col_names(r), vec!["oid", "nspname", "relname"]);
        let rows = row_strings(r);
        assert_eq!(rows.len(), 1, "lookup #{idx}: {rows:?}");
        assert_eq!(rows[0][2], Some(expect_name));
        assert_eq!(rows[0][1], Some("public"));
        let header = format!(
            "Table \"{}.{}\"",
            rows[0][1].unwrap_or(""),
            rows[0][2].unwrap_or("")
        );
        assert_eq!(header, expect_header);
        let oid: i64 = rows[0][0].unwrap_or("0").parse().expect("oid");
        assert!(oid >= 16384, "user table oid: {oid}");
    }

    // \dT — data types: no user types, no error. (Zero-row simple
    // results carry no column metadata client-side; assert the
    // RowDescription via a prepare/Describe pass on the same SQL.)
    let r = &results[7];
    assert!(r.rows.is_empty(), "\\dT rows: {:?}", row_strings(r));
    let stmt = client.prepare(QUERIES[7].1).await.expect("describe \\dT");
    let names: Vec<&str> = stmt.columns().iter().map(|c| c.name()).collect();
    assert_eq!(names, vec!["Schema", "Name", "Description"]);

    // \du — roles with every column psql asks for.
    let r = &results[8];
    assert_eq!(
        col_names(r),
        vec![
            "rolname",
            "rolsuper",
            "rolinherit",
            "rolcreaterole",
            "rolcreatedb",
            "rolcanlogin",
            "rolconnlimit",
            "rolvaliduntil",
            "rolreplication",
            "rolbypassrls"
        ]
    );
    let rows = row_strings(r);
    assert_eq!(rows.len(), 1, "\\du rows: {rows:?}");
    assert_eq!(rows[0][0], Some("esuyo"));
    assert_eq!(rows[0][1], Some("t")); // rolsuper
    assert_eq!(rows[0][9], Some("f")); // rolbypassrls

    // \di / \dv / \df / \dx — empty listings, no errors. Zero-row
    // simple-query results carry no client-side column metadata, so
    // assert RowDescription via prepare/Describe on the same SQL.
    let zero_row_cols: [(usize, Vec<&str>); 4] = [
        (9, vec!["Schema", "Name", "Type", "Owner", "Table"]),
        (10, vec!["Schema", "Name", "Type", "Owner"]),
        (
            11,
            vec![
                "Schema",
                "Name",
                "Result data type",
                "Argument data types",
                "Type",
            ],
        ),
        (12, vec!["Name", "Version", "Schema", "Description"]),
    ];
    for (idx, expect) in zero_row_cols {
        assert!(
            results[idx].rows.is_empty(),
            "empty listing #{idx} rows: {:?}",
            row_strings(&results[idx])
        );
        let stmt = client
            .prepare(QUERIES[idx].1)
            .await
            .unwrap_or_else(|e| panic!("describe #{idx}: {e}"));
        let names: Vec<&str> = stmt.columns().iter().map(|c| c.name()).collect();
        assert_eq!(names, expect, "zero-row columns #{idx}");
    }

    // \d nosuch — lookup succeeds with zero rows (psql then prints
    // 'Did not find any relation named "nosuch".').
    let r = &results[13];
    assert!(r.rows.is_empty(), "\\d nosuch rows: {:?}", row_strings(r));
    let stmt = client
        .prepare(QUERIES[13].1)
        .await
        .expect("describe \\d nosuch");
    let names: Vec<&str> = stmt.columns().iter().map(|c| c.name()).collect();
    assert_eq!(names, vec!["oid", "nspname", "relname"]);

    // \sf nosuch — the regproc cast itself errors like PG's regproc
    // input function: function "nosuch" does not exist (no
    // unsupported-type error, no wrapped u32 sentinel).
    let err = client
        .simple_query(QUERIES[14].1)
        .await
        .expect_err("\\sf cast must error");
    let msg = err
        .as_db_error()
        .map_or_else(|| err.to_string(), |d| d.message().to_string());
    assert!(
        msg.contains("function \"nosuch\" does not exist"),
        "\\sf error message: {msg}"
    );
    let err = client
        .simple_query("SELECT pg_get_functiondef(-1::pg_catalog.oid)")
        .await;
    assert!(err.is_err(), "pg_get_functiondef(-1) must error, got ok");
    let err = client
        .simple_query("SELECT pg_get_functiondef(4294967295)")
        .await;
    assert!(
        err.is_err(),
        "pg_get_functiondef(4294967295) must error, got ok"
    );

    server.shutdown().await;
}

/// The follow-up detail query psql runs for `\d trades` after the
/// lookup stage (describe.c columns query shape): correlated
/// `pg_get_expr` default subquery, `format_type`, `col_description`.
#[tokio::test(flavor = "multi_thread")]
async fn psql16_describe_table_columns() {
    let (client, server) = connect().await;
    let sql = "SELECT a.attname,\n\
        pg_catalog.format_type(a.atttypid, a.atttypmod) AS type,\n\
        (SELECT pg_catalog.pg_get_expr(ad.adbin, ad.adrelid) \
           FROM pg_catalog.pg_attrdef ad \
          WHERE ad.adrelid = a.attrelid AND ad.adnum = a.attnum) AS default,\n\
        a.attnotnull,\n\
        a.attgenerated,\n\
        a.attidentity,\n\
        a.attstorage,\n\
        pg_catalog.col_description(a.attrelid, a.attnum) AS comment\n\
        FROM pg_catalog.pg_attribute a\n\
        WHERE a.attrelid = 'trades'::regclass AND a.attnum > 0 \
          AND NOT a.attisdropped\n\
        ORDER BY a.attnum";
    let run = run_simple(&client, sql).await;
    let rows = row_strings(&run);
    assert_eq!(
        col_names(&run),
        vec![
            "attname",
            "type",
            "default",
            "attnotnull",
            "attgenerated",
            "attidentity",
            "attstorage",
            "comment"
        ]
    );
    let got: Vec<(&str, &str)> = rows
        .iter()
        .map(|r| (r[0].unwrap_or(""), r[1].unwrap_or("")))
        .collect();
    assert_eq!(
        got,
        vec![
            ("ts", "timestamp without time zone"),
            ("sym", "character varying"),
            ("px", "double precision"),
            ("qty", "bigint"),
        ],
        "\\d trades columns: {rows:?}"
    );

    // \d+ extras: description/size functions take qualified oids.
    let run = run_simple(
        &client,
        "SELECT pg_catalog.obj_description('trades'::regclass, 'pg_class'), \
         pg_catalog.pg_size_pretty(pg_catalog.pg_table_size('trades'::regclass))",
    )
    .await;
    assert_eq!(run.rows.len(), 1);

    // Missing relation detail lookups used by other meta-commands
    // must error informatively, never panic.
    let err = client
        .simple_query("SELECT * FROM pg_catalog.pg_stat_no_such_relation")
        .await;
    assert!(err.is_err(), "unknown catalog table must error");

    server.shutdown().await;
}

/// Best-effort broader describe shapes (from psql 16 describe.c
/// knowledge, NOT captured fixtures): each must either return rows
/// via the empty catalog stubs or fail informatively — never panic,
/// and the connection must stay usable. Verified-against-real-psql
/// coverage is only the fixture test above; see <https://esuyo.com/tsdb/docs/reference/postgresql-compatibility/>.
#[tokio::test(flavor = "multi_thread")]
async fn psql16_broader_describe_shapes() {
    let (client, server) = connect().await;
    // (label, SQL shaped like the psql 16 query, expect_ok)
    let shapes: [(&str, &str, bool); 14] = [
        (
            "\\do operators",
            "SELECT n.nspname AS \"Schema\", o.oprname AS \"Name\", \
             pg_catalog.format_type(o.oprleft, -1) AS \"Left arg type\", \
             pg_catalog.format_type(o.oprright, -1) AS \"Right arg type\", \
             pg_catalog.format_type(o.oprresult, -1) AS \"Result type\" \
             FROM pg_catalog.pg_operator o \
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = o.oprnamespace \
             WHERE pg_catalog.pg_operator_is_visible(o.oid) \
               AND n.nspname <> 'pg_catalog' AND n.nspname <> 'information_schema' \
             ORDER BY 1, 2",
            true,
        ),
        (
            "\\dc casts",
            "SELECT pg_catalog.format_type(c.castsource, -1) AS \"Source\", \
             pg_catalog.format_type(c.casttarget, -1) AS \"Target\", \
             c.castcontext, c.castmethod FROM pg_catalog.pg_cast c ORDER BY 1, 2",
            true,
        ),
        (
            "\\dL languages",
            "SELECT l.lanname AS \"Name\", pg_catalog.pg_get_userbyid(l.lanowner) AS \"Owner\", \
             l.lanpltrusted AS \"Trusted\" FROM pg_catalog.pg_language l ORDER BY 1",
            true,
        ),
        (
            "\\dC collations",
            "SELECT n.nspname AS \"Schema\", c.collname AS \"Name\", \
             pg_catalog.pg_get_userbyid(c.collowner) AS \"Owner\" \
             FROM pg_catalog.pg_collation c \
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.collnamespace \
             WHERE n.nspname <> 'pg_catalog' ORDER BY 1, 2",
            true,
        ),
        (
            "\\da aggregates",
            "SELECT n.nspname AS \"Schema\", p.proname AS \"Name\" \
             FROM pg_catalog.pg_proc p \
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             WHERE p.prokind = 'a' ORDER BY 1, 2",
            true,
        ),
        (
            "\\dD domains",
            "SELECT n.nspname AS \"Schema\", t.typname AS \"Name\" \
             FROM pg_catalog.pg_type t \
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
             WHERE t.typtype = 'd' AND n.nspname <> 'pg_catalog' ORDER BY 1, 2",
            true,
        ),
        (
            "\\dAf text-search configs",
            "SELECT n.nspname AS \"Schema\", c.cfgname AS \"Name\" \
             FROM pg_catalog.pg_ts_config c \
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.cfgnamespace ORDER BY 1, 2",
            true,
        ),
        (
            "\\des foreign servers",
            "SELECT s.srvname AS \"Server\" FROM pg_catalog.pg_foreign_server s ORDER BY 1",
            true,
        ),
        (
            "\\dy event triggers",
            "SELECT e.evtname AS \"Event Trigger\" FROM pg_catalog.pg_event_trigger e ORDER BY 1",
            true,
        ),
        (
            "\\dRp publications",
            "SELECT p.pubname AS \"Name\" FROM pg_catalog.pg_publication p ORDER BY 1",
            true,
        ),
        (
            "\\db tablespaces",
            "SELECT spcname AS \"Name\" FROM pg_catalog.pg_tablespace ORDER BY 1",
            true,
        ),
        (
            "\\ds sequences",
            "SELECT n.nspname AS \"Schema\", c.relname AS \"Name\" \
             FROM pg_catalog.pg_class c \
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind = 'S' ORDER BY 1, 2",
            true,
        ),
        (
            "\\det foreign tables",
            "SELECT n.nspname AS \"Schema\", c.relname AS \"Name\" \
             FROM pg_catalog.pg_class c \
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind = 'f' ORDER BY 1, 2",
            true,
        ),
        (
            "\\dp privileges (relacl)",
            "SELECT c.relname AS \"Name\", c.relacl AS \"Access privileges\" \
             FROM pg_catalog.pg_class c ORDER BY 1",
            true,
        ),
    ];
    for (label, sql, expect_ok) in shapes {
        let res = client.simple_query(sql).await;
        if expect_ok {
            assert!(res.is_ok(), "{label} failed: {res:?}\nSQL:\n{sql}");
        }
    }
    // Connection still usable after the whole net.
    let ok = client
        .simple_query("SELECT count(*) FROM trades")
        .await
        .expect("connection usable after broader net");
    assert_eq!(
        ok.iter()
            .filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
            .count(),
        1
    );

    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// Whole-transcript replay (follow-up #2): every hidden query block from
// the reviewer transcripts, in order, with live oid substitution.
// ---------------------------------------------------------------------------

fn messages_to_run(msgs: Vec<tokio_postgres::SimpleQueryMessage>) -> Run {
    let mut columns: Vec<String> = Vec::new();
    let mut rows: Vec<Vec<Option<String>>> = Vec::new();
    for msg in msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
            if columns.is_empty() {
                columns = row.columns().iter().map(|c| c.name().to_string()).collect();
            }
            rows.push(
                (0..row.len())
                    .map(|i| row.get(i).map(|s| s.to_string()))
                    .collect(),
            );
        }
    }
    Run { columns, rows }
}

fn parse_transcript(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for chunk in text.split("********* QUERY **********").skip(1) {
        let end = chunk
            .find("\n**************************")
            .unwrap_or(chunk.len());
        let q = chunk[..end].trim().to_string();
        if !q.is_empty() {
            out.push(q);
        }
    }
    out
}

fn quoted_numbers(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let start = i + 1;
            let mut j = start;
            while j < bytes.len() && bytes[j] != b'\'' {
                j += 1;
            }
            let tok = &sql[start..j];
            if !tok.is_empty() && tok.bytes().all(|b| b.is_ascii_digit()) {
                out.push(tok.to_string());
            }
            i = j + 1;
        } else {
            i += 1;
        }
    }
    out
}

async fn replay_transcript(client: &Client, label: &str, text: &str) {
    let queries = parse_transcript(text);
    assert!(!queries.is_empty(), "{label}: no queries parsed");
    let mut fixture_to_live: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    for (i, q) in queries.iter().enumerate() {
        let mut sql = q.clone();
        for (fixture_oid, live_oid) in &fixture_to_live {
            sql = sql.replace(&format!("'{fixture_oid}'"), &format!("'{live_oid}'"));
        }
        let expected_err = sql.contains("pg_get_functiondef(4294967295)")
            || sql
                .trim_start()
                .starts_with("SELECT 'nosuch'::pg_catalog.regproc");
        let res = client.simple_query(&sql).await;
        if expected_err {
            assert!(
                res.is_err(),
                "{label} #{i} expected an informative error, got ok\n{sql}"
            );
            continue;
        }
        let msgs = res.unwrap_or_else(|e| {
            let msg = e
                .as_db_error()
                .map_or_else(|| e.to_string(), |d| d.message().to_string());
            panic!("{label} #{i} failed: {msg} (code {:?})\n{sql}", e.code())
        });
        let run = messages_to_run(msgs);
        // Every oid the server hands out must fit unsigned 32 bits.
        if run.columns.first().map(String::as_str) == Some("oid") {
            for row in &run.rows {
                if let Some(Some(v)) = row.first() {
                    if let Ok(oid) = v.parse::<i64>() {
                        assert!(
                            (0..4_294_967_295).contains(&oid),
                            "{label} #{i}: oid out of u32 range: {oid}\n{sql}"
                        );
                    }
                }
            }
        }
        // Stage-1 relation lookup: learn fixture-oid -> live-oid from
        // the quoted numeric literal in the *next* query (stage 2).
        if run.columns.len() == 3
            && run.columns[0] == "oid"
            && run.columns[1] == "nspname"
            && run.columns[2] == "relname"
            && run.rows.len() == 1
        {
            let live = run.rows[0][0].clone().unwrap_or_default();
            assert!(!live.is_empty(), "{label} #{i}: empty live oid");
            if let Some(next) = queries.get(i + 1) {
                for tok in quoted_numbers(next) {
                    if let std::collections::hash_map::Entry::Vacant(e) = fixture_to_live.entry(tok)
                    {
                        e.insert(live.clone());
                        break;
                    }
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn psql16_transcript_replay_all_stages() {
    let (client, server) = connect().await;
    replay_transcript(
        &client,
        "stage2",
        include_str!("fixtures/psql16/meta_commands_stage2_with_E.txt"),
    )
    .await;
    replay_transcript(
        &client,
        "meta2",
        include_str!("fixtures/psql16/meta2_commands_with_E.txt"),
    )
    .await;
    // Follow-up #3: the `\d`/`\d+` transcript (columns, policies,
    // extended-statistics stages). All 20 blocks must now succeed.
    replay_transcript(
        &client,
        "stage3",
        include_str!("fixtures/psql16/describe_stage3_with_E.txt"),
    )
    .await;
    server.shutdown().await;
}

/// Generic comparison coercion + the further `\d <table>` stages
/// (columns by quoted oid, indexes, constraints, triggers, rules,
/// policies, publications, statistics) with live-oid substitution.
#[tokio::test(flavor = "multi_thread")]
async fn psql16_describe_further_stages_and_coercion() {
    let (client, server) = connect().await;

    // Stage 1: resolve trades/quotes to live oids.
    let stage1 = |sql: &'static str| {
        let client = &client;
        async move {
            let run = run_simple(client, sql).await;
            let rows = row_strings(&run);
            assert_eq!(rows.len(), 1, "stage1 rows: {rows:?}");
            rows[0][0].unwrap_or("").to_string()
        }
    };
    let trades_oid = stage1(QUERIES[5].1).await;
    let quotes_oid = stage1(QUERIES[6].1).await;
    for oid in [&trades_oid, &quotes_oid] {
        let v: i64 = oid.parse().expect("live oid parses");
        assert!((0..4_294_967_295).contains(&v), "live oid u32: {v}");
    }

    // Columns stage with psql's quoted-oid form (attrelid = '<oid>').
    let cols_sql = format!(
        "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) AS type, \
         (SELECT pg_catalog.pg_get_expr(ad.adbin, ad.adrelid) \
            FROM pg_catalog.pg_attrdef ad \
           WHERE ad.adrelid = a.attrelid AND ad.adnum = a.attnum) AS default, \
         a.attnotnull, a.attgenerated, a.attidentity, a.attstorage, a.attcompression, \
         pg_catalog.col_description(a.attrelid, a.attnum) AS comment \
         FROM pg_catalog.pg_attribute a \
         WHERE a.attrelid = '{trades_oid}' AND a.attnum > 0 AND NOT a.attisdropped \
         ORDER BY a.attnum"
    );
    let run = run_simple(&client, &cols_sql).await;
    let rows = row_strings(&run);
    let got: Vec<(&str, &str)> = rows
        .iter()
        .map(|r| (r[0].unwrap_or(""), r[1].unwrap_or("")))
        .collect();
    assert_eq!(
        got,
        vec![
            ("ts", "timestamp without time zone"),
            ("sym", "character varying"),
            ("px", "double precision"),
            ("qty", "bigint"),
        ],
        "column-details rows: {rows:?}"
    );

    // Further describe stages, all keyed by the quoted live oid.
    let further: Vec<String> = vec![
        format!(
            "SELECT i.relname AS \"Name\", pg_catalog.pg_get_indexdef(i.oid) AS \"Definition\" \
             FROM pg_catalog.pg_class i JOIN pg_catalog.pg_index ix ON ix.indexrelid = i.oid \
             WHERE ix.indrelid = '{trades_oid}' ORDER BY 1"
        ),
        format!(
            "SELECT conname, pg_catalog.pg_get_constraintdef(oid, true) \
             FROM pg_catalog.pg_constraint WHERE conrelid = '{trades_oid}' ORDER BY 1"
        ),
        format!(
            "SELECT tgname, pg_catalog.pg_get_triggerdef(oid, true) \
             FROM pg_catalog.pg_trigger WHERE tgrelid = '{trades_oid}' AND NOT tgisinternal ORDER BY 1"
        ),
        format!(
            "SELECT rulename, pg_catalog.pg_get_ruledef(oid) \
             FROM pg_catalog.pg_rewrite WHERE ev_class = '{trades_oid}' AND rulename <> '_RETURN' ORDER BY 1"
        ),
        format!(
            "SELECT polname, pg_catalog.pg_get_expr(polqual, polrelid), \
             pg_catalog.pg_get_expr(polwithcheck, polrelid) \
             FROM pg_catalog.pg_policy WHERE polrelid = '{trades_oid}' ORDER BY 1"
        ),
        format!(
            "SELECT p.pubname FROM pg_catalog.pg_publication p \
             JOIN pg_catalog.pg_publication_rel pr ON pr.prpubid = p.oid \
             WHERE pr.prrelid = '{trades_oid}' ORDER BY 1"
        ),
        format!(
            "SELECT stxname, pg_catalog.pg_get_statisticsobjdef(oid) \
             FROM pg_catalog.pg_statistic_ext WHERE stxrelid = '{trades_oid}' ORDER BY 1"
        ),
        // oid IN (quoted-literal list) coercion.
        format!(
            "SELECT count(*) FROM pg_catalog.pg_class \
             WHERE oid IN ('{trades_oid}', '{quotes_oid}', '999999999')"
        ),
    ];
    for sql in &further {
        let run = run_simple(&client, sql).await;
        assert!(
            !run.rows.is_empty() || !sql.contains("count(*)"),
            "rows for {sql}"
        );
    }

    // Long column vs numeric-looking text literal coerces (PG rules).
    let run = run_simple(&client, "SELECT count(*) FROM trades WHERE qty = '100'").await;
    assert_eq!(row_strings(&run), vec![vec![Some("1")]]);
    let run = run_simple(&client, "SELECT count(*) FROM trades WHERE px > '190.6'").await;
    assert_eq!(row_strings(&run), vec![vec![Some("3")]]);

    // Non-numeric literal still errors like PG (22P02-style message).
    let err = client
        .simple_query("SELECT * FROM trades WHERE qty = 'abc'")
        .await
        .expect_err("qty = 'abc' must error");
    let msg = err
        .as_db_error()
        .map_or_else(|| err.to_string(), |d| d.message().to_string());
    assert!(
        msg.contains("invalid input syntax for type bigint"),
        "qty='abc' message: {msg}"
    );

    // Column-vs-column typed mismatch stays strict.
    let err = client
        .simple_query("SELECT * FROM trades WHERE qty = sym")
        .await
        .expect_err("qty = sym (column vs column) must error");
    assert!(err.as_db_error().is_some() || !err.to_string().is_empty());

    server.shutdown().await;
}

/// Follow-up #3: the exact `\d trades` column shapes from
/// `describe_stage3_with_E.txt` (with live-oid substitution), asserted
/// down to the values psql prints: names/types, blank Default and
/// Collation, nullable, and for `\d+` the storage/stats-target/
/// description extras.
#[tokio::test(flavor = "multi_thread")]
async fn psql16_describe_columns_exact_shape() {
    let (client, server) = connect().await;
    let stage1 = run_simple(&client, QUERIES[5].1).await;
    let trades_oid = row_strings(&stage1)[0][0].unwrap_or("").to_string();
    assert!(!trades_oid.is_empty());

    // \d form (transcript blocks 3, verbatim modulo the oid literal).
    let cols_d = format!(
        "SELECT a.attname,\n\
           pg_catalog.format_type(a.atttypid, a.atttypmod),\n\
           (SELECT pg_catalog.pg_get_expr(d.adbin, d.adrelid, true)\n\
            FROM pg_catalog.pg_attrdef d\n\
            WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum AND a.atthasdef),\n\
           a.attnotnull,\n\
           (SELECT c.collname FROM pg_catalog.pg_collation c, pg_catalog.pg_type t\n\
            WHERE c.oid = a.attcollation AND t.oid = a.atttypid AND a.attcollation <> t.typcollation) AS attcollation,\n\
           a.attidentity,\n\
           a.attgenerated\n\
         FROM pg_catalog.pg_attribute a\n\
         WHERE a.attrelid = '{trades_oid}' AND a.attnum > 0 AND NOT a.attisdropped\n\
         ORDER BY a.attnum"
    );
    let run = run_simple(&client, &cols_d).await;
    let rows = row_strings(&run);
    let summary: Vec<Vec<Option<&str>>> = rows
        .iter()
        .map(|r| vec![r[0], r[1], r[2], r[3], r[4], r[5], r[6]])
        .collect();
    assert_eq!(
        summary,
        vec![
            vec![
                Some("ts"),
                Some("timestamp without time zone"),
                None,
                Some("f"),
                None,
                Some(""),
                Some(""),
            ],
            vec![
                Some("sym"),
                Some("character varying"),
                None,
                Some("f"),
                None,
                Some(""),
                Some(""),
            ],
            vec![
                Some("px"),
                Some("double precision"),
                None,
                Some("f"),
                None,
                Some(""),
                Some(""),
            ],
            vec![
                Some("qty"),
                Some("bigint"),
                None,
                Some("f"),
                None,
                Some(""),
                Some("")
            ],
        ],
        "\\d trades column rows: {rows:?}"
    );

    // \d+ form adds attstorage / attcompression / attstattarget /
    // col_description. Storage: plain for fixed-width, extended for
    // the varchar column (psql prints "extended" for 'x'; 'e' would
    // be "external" — see describe.c).
    let cols_dplus = format!(
        "SELECT a.attname,\n\
           pg_catalog.format_type(a.atttypid, a.atttypmod),\n\
           (SELECT pg_catalog.pg_get_expr(d.adbin, d.adrelid, true)\n\
            FROM pg_catalog.pg_attrdef d\n\
            WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum AND a.atthasdef),\n\
           a.attnotnull,\n\
           (SELECT c.collname FROM pg_catalog.pg_collation c, pg_catalog.pg_type t\n\
            WHERE c.oid = a.attcollation AND t.oid = a.atttypid AND a.attcollation <> t.typcollation) AS attcollation,\n\
           a.attidentity,\n\
           a.attgenerated,\n\
           a.attstorage,\n\
           a.attcompression AS attcompression,\n\
           CASE WHEN a.attstattarget=-1 THEN NULL ELSE a.attstattarget END AS attstattarget,\n\
           pg_catalog.col_description(a.attrelid, a.attnum)\n\
         FROM pg_catalog.pg_attribute a\n\
         WHERE a.attrelid = '{trades_oid}' AND a.attnum > 0 AND NOT a.attisdropped\n\
         ORDER BY a.attnum"
    );
    let run = run_simple(&client, &cols_dplus).await;
    let rows = row_strings(&run);
    let storage: Vec<Option<&str>> = rows.iter().map(|r| r[7]).collect();
    assert_eq!(
        storage,
        vec![Some("p"), Some("x"), Some("p"), Some("p")],
        "\\d+ storage chars: {rows:?}"
    );
    assert!(
        rows.iter()
            .all(|r| r[8] == Some("") && r[9].is_none() && r[10].is_none()),
        "\\d+ compression/stats-target/description must be blank: {rows:?}"
    );

    server.shutdown().await;
}

/// Follow-up #3: later `describeOneTableDetails` stages psql reaches
/// only after the extended-statistics stage (which ended the stage-3
/// transcript). Shapes reconstructed from PG16 describe.c; all must
/// plan and return empty results for an ordinary heap table, and the
/// helper-function stages must return their NULL stubs.
#[tokio::test(flavor = "multi_thread")]
async fn psql16_describe_later_stages() {
    let (client, server) = connect().await;
    let stage1 = run_simple(&client, QUERIES[5].1).await;
    let oid = row_strings(&stage1)[0][0].unwrap_or("").to_string();
    assert!(!oid.is_empty());

    // Zero-row stages with the EXACT queries describe.c sends for an
    // ordinary heap table (relkind 'r'; hasindex/checks/hastriggers/
    // hasrules/rowsecurity all false, reltablespace 0). Gated-off
    // stages (indexes, checks, FK, referenced-by, rules, triggers)
    // are included anyway as no-error/informative shapes. The exact
    // trigger query's `pg_partition_ancestors(t.tgrelid) WITH
    // ORDINALITY` scalar subquery is gated off by `hastriggers`, so a
    // simplified trigger shape (same columns, NULL parent) is used
    // and the exact form is documented as not reconstructed. The
    // >=120000 FK/referenced-by forms using `pg_partition_ancestors`
    // in FROM/IN position are likewise gated off for heap tables;
    // the pre-120000 else-branch shapes are exercised instead. The
    // sequence "Owned by" pg_depend query is gated by relkind 'S'
    // (sequences) and is not reconstructed here.
    let zero_row: Vec<String> = vec![
        // Indexes (describe.c ~2380; gated by hasindex in real psql).
        format!(
            r#"SELECT c2.relname, i.indisprimary, i.indisunique, i.indisclustered, i.indisvalid, pg_catalog.pg_get_indexdef(i.indexrelid, 0, true), pg_catalog.pg_get_constraintdef(con.oid, true), contype, condeferrable, condeferred, i.indisreplident, c2.reltablespace FROM pg_catalog.pg_class c, pg_catalog.pg_class c2, pg_catalog.pg_index i LEFT JOIN pg_catalog.pg_constraint con ON (conrelid = i.indrelid AND conindid = i.indexrelid AND contype IN ('p','u','x')) WHERE c.oid = '{oid}' AND c.oid = i.indrelid AND i.indexrelid = c2.oid ORDER BY i.indisprimary DESC, c2.relname"#
        ),
        // Check constraints (describe.c ~2473; gated by checks).
        format!(
            r#"SELECT r.conname, pg_catalog.pg_get_constraintdef(r.oid, true) FROM pg_catalog.pg_constraint r WHERE r.conrelid = '{oid}' AND r.contype = 'c' ORDER BY 1"#
        ),
        // Foreign keys, pre-120000 else-branch (gated by hastriggers).
        format!(
            r#"SELECT true as sametable, conname, pg_catalog.pg_get_constraintdef(r.oid, true) as condef, conrelid::pg_catalog.regclass AS ontable FROM pg_catalog.pg_constraint r WHERE r.conrelid = '{oid}' AND r.contype = 'f' AND conparentid = 0 ORDER BY conname"#
        ),
        // Referenced-by, pre-120000 else-branch (oid unquoted there).
        format!(
            r#"SELECT conname, conrelid::pg_catalog.regclass AS ontable, pg_catalog.pg_get_constraintdef(oid, true) AS condef FROM pg_catalog.pg_constraint WHERE confrelid = {oid} AND contype = 'f' ORDER BY conname"#
        ),
        // Row-level policies (always sent, sversion >= 90500).
        format!(
            r#"SELECT pol.polname, pol.polpermissive, CASE WHEN pol.polroles = '{{0}}' THEN NULL ELSE pg_catalog.array_to_string(array(select rolname from pg_catalog.pg_roles where oid = any (pol.polroles) order by 1),',') END, pg_catalog.pg_get_expr(pol.polqual, pol.polrelid), pg_catalog.pg_get_expr(pol.polwithcheck, pol.polrelid), CASE pol.polcmd WHEN 'r' THEN 'SELECT' WHEN 'a' THEN 'INSERT' WHEN 'w' THEN 'UPDATE' WHEN 'd' THEN 'DELETE' END AS cmd FROM pg_catalog.pg_policy pol WHERE pol.polrelid = '{oid}' ORDER BY 1"#
        ),
        // Extended statistics, >= 140000 form (always sent).
        format!(
            r#"SELECT oid, stxrelid::pg_catalog.regclass, stxnamespace::pg_catalog.regnamespace::pg_catalog.text AS nsp, stxname, pg_catalog.pg_get_statisticsobjdef_columns(oid) AS columns, 'd' = any(stxkind) AS ndist_enabled, 'f' = any(stxkind) AS deps_enabled, 'm' = any(stxkind) AS mcv_enabled, stxstattarget FROM pg_catalog.pg_statistic_ext WHERE stxrelid = '{oid}' ORDER BY nsp, stxname"#
        ),
        // Rules (describe.c ~2894; gated by hasrules).
        format!(
            r#"SELECT r.rulename, trim(trailing ';' from pg_catalog.pg_get_ruledef(r.oid, true)), ev_enabled FROM pg_catalog.pg_rewrite r WHERE r.ev_class = '{oid}' ORDER BY 1"#
        ),
        // Publications UNION, >= 150000 form (always sent).
        format!(
            r#"SELECT pubname, NULL, NULL FROM pg_catalog.pg_publication p JOIN pg_catalog.pg_publication_namespace pn ON p.oid = pn.pnpubid JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.pnnspid WHERE pc.oid ='{oid}' and pg_catalog.pg_relation_is_publishable('{oid}') UNION SELECT pubname, pg_get_expr(pr.prqual, c.oid), (CASE WHEN pr.prattrs IS NOT NULL THEN (SELECT string_agg(attname, ', ') FROM pg_catalog.generate_series(0, pg_catalog.array_upper(pr.prattrs::pg_catalog.int2[], 1)) s, pg_catalog.pg_attribute WHERE attrelid = pr.prrelid AND attnum = prattrs[s]) ELSE NULL END) FROM pg_catalog.pg_publication p JOIN pg_catalog.pg_publication_rel pr ON p.oid = pr.prpubid JOIN pg_catalog.pg_class c ON c.oid = pr.prrelid WHERE pr.prrelid = '{oid}' UNION SELECT pubname, NULL, NULL FROM pg_catalog.pg_publication p WHERE p.puballtables AND pg_catalog.pg_relation_is_publishable('{oid}') ORDER BY 1"#
        ),
        // Triggers, simplified (exact form gated by hastriggers; the
        // pg_partition_ancestors WITH ORDINALITY parent subquery is
        // not reconstructed).
        format!(
            r#"SELECT t.tgname, pg_catalog.pg_get_triggerdef(t.oid, true), t.tgenabled, t.tgisinternal, NULL AS parent FROM pg_catalog.pg_trigger t WHERE t.tgrelid = '{oid}' AND (NOT t.tgisinternal OR (t.tgisinternal AND t.tgenabled = 'D')) ORDER BY 1"#
        ),
        // Inheritance: parents (Inherits:) — always sent.
        format!(
            r#"SELECT c.oid::pg_catalog.regclass FROM pg_catalog.pg_class c, pg_catalog.pg_inherits i WHERE c.oid = i.inhparent AND i.inhrelid = '{oid}' AND c.relkind != 'p' AND c.relkind != 'I' ORDER BY inhseqno"#
        ),
        // Child tables, >= 140000 form — always sent.
        format!(
            r#"SELECT c.oid::pg_catalog.regclass, c.relkind, inhdetachpending, pg_catalog.pg_get_expr(c.relpartbound, c.oid) FROM pg_catalog.pg_class c, pg_catalog.pg_inherits i WHERE c.oid = i.inhrelid AND i.inhparent = '{oid}' ORDER BY pg_catalog.pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT', c.oid::pg_catalog.regclass::pg_catalog.text"#
        ),
    ];
    for sql in &zero_row {
        let run = run_simple(&client, sql).await;
        assert!(
            run.rows.is_empty(),
            "expected 0 rows for:\n{sql}\ngot {run:?}",
            run = row_strings(&run)
        );
    }

    // System-catalog describe (\dS / \d+ pg_class died at the same
    // statistics stage in real psql): the virtual pg_class relation
    // must survive the columns + statistics stages too.
    let run = run_simple(
        &client,
        "SELECT oid FROM pg_catalog.pg_class WHERE relname = 'pg_class'",
    )
    .await;
    let pgclass_oid = row_strings(&run)[0][0].unwrap_or("").to_string();
    assert!(
        !pgclass_oid.is_empty(),
        "pg_class oid: {run:?}",
        run = row_strings(&run)
    );
    let run = run_simple(
        &client,
        &format!(
            "SELECT a.attname FROM pg_catalog.pg_attribute a \
             WHERE a.attrelid = '{pgclass_oid}' AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum"
        ),
    )
    .await;
    let names: Vec<&str> = row_strings(&run)
        .iter()
        .map(|r| r[0].unwrap_or(""))
        .collect();
    assert!(
        names.contains(&"relname") && names.len() > 10,
        "pg_class column stage names: {names:?}"
    );
    let run = run_simple(
        &client,
        &format!(
            "SELECT oid, pg_catalog.pg_get_statisticsobjdef_columns(oid) AS columns, \
             'd' = any(stxkind) AS ndist_enabled, stxstattarget \
             FROM pg_catalog.pg_statistic_ext WHERE stxrelid = '{pgclass_oid}'"
        ),
    )
    .await;
    assert!(
        run.rows.is_empty(),
        "pg_class statistics stage must be empty"
    );

    // Helper-function stages evaluated for this relation: all NULL.
    let null_helpers: Vec<String> = vec![
        format!("SELECT pg_catalog.pg_get_partkeydef('{oid}')"),
        format!("SELECT pg_catalog.pg_get_partition_constraintdef('{oid}')"),
        format!("SELECT pg_catalog.pg_get_partition_constraintdef('{oid}', '{oid}')"),
        format!("SELECT pg_catalog.pg_get_serial_sequence('{oid}', 'qty')"),
        format!("SELECT pg_catalog.pg_get_statisticsobjdef_columns('{oid}')"),
    ];
    for sql in &null_helpers {
        let run = run_simple(&client, sql).await;
        assert_eq!(
            row_strings(&run),
            vec![vec![None]],
            "expected one NULL row for {sql}"
        );
    }

    server.shutdown().await;
}

/// Follow-up #3 self-check: every `pg_catalog.*` helper psql 16's
/// describe.c (and the earlier meta-command stages) call must be
/// callable with plausible arguments — no `unsupported function`
/// error. `pg_get_functiondef` is probed with a NULL argument (its
/// unknown-oid error is intentional and pinned elsewhere).
#[tokio::test(flavor = "multi_thread")]
async fn psql16_describe_function_coverage() {
    let (client, server) = connect().await;

    let probes: &[(&str, &str)] = &[
        (
            "pg_get_expr(2 args)",
            "SELECT pg_catalog.pg_get_expr(NULL, NULL)",
        ),
        (
            "pg_get_expr(3 args)",
            "SELECT pg_catalog.pg_get_expr(NULL, NULL, true)",
        ),
        ("pg_get_indexdef", "SELECT pg_catalog.pg_get_indexdef(NULL)"),
        (
            "pg_get_indexdef pretty",
            "SELECT pg_catalog.pg_get_indexdef(NULL, true)",
        ),
        (
            "pg_get_constraintdef",
            "SELECT pg_catalog.pg_get_constraintdef(NULL)",
        ),
        (
            "pg_get_constraintdef pretty",
            "SELECT pg_catalog.pg_get_constraintdef(NULL, true)",
        ),
        (
            "pg_get_triggerdef",
            "SELECT pg_catalog.pg_get_triggerdef(NULL)",
        ),
        (
            "pg_get_triggerdef pretty",
            "SELECT pg_catalog.pg_get_triggerdef(NULL, true)",
        ),
        (
            "pg_get_statisticsobjdef_columns",
            "SELECT pg_catalog.pg_get_statisticsobjdef_columns(NULL)",
        ),
        (
            "pg_get_statisticsobjdef",
            "SELECT pg_catalog.pg_get_statisticsobjdef(NULL)",
        ),
        ("pg_get_viewdef", "SELECT pg_catalog.pg_get_viewdef(NULL)"),
        ("pg_get_ruledef", "SELECT pg_catalog.pg_get_ruledef(NULL)"),
        (
            "pg_get_ruledef pretty",
            "SELECT pg_catalog.pg_get_ruledef(NULL, true)",
        ),
        (
            "pg_get_partkeydef",
            "SELECT pg_catalog.pg_get_partkeydef(NULL)",
        ),
        (
            "pg_get_partition_constraintdef(1)",
            "SELECT pg_catalog.pg_get_partition_constraintdef(NULL)",
        ),
        (
            "pg_get_partition_constraintdef(2)",
            "SELECT pg_catalog.pg_get_partition_constraintdef(NULL, NULL)",
        ),
        (
            "pg_table_is_visible",
            "SELECT pg_catalog.pg_table_is_visible(NULL)",
        ),
        (
            "pg_type_is_visible",
            "SELECT pg_catalog.pg_type_is_visible(NULL)",
        ),
        ("pg_get_userbyid", "SELECT pg_catalog.pg_get_userbyid(NULL)"),
        (
            "pg_encoding_to_char",
            "SELECT pg_catalog.pg_encoding_to_char(6)",
        ),
        (
            "array_to_string",
            "SELECT pg_catalog.array_to_string(NULL, ',')",
        ),
        ("unnest scalar", "SELECT pg_catalog.unnest('{a,b}')"),
        ("format_type", "SELECT pg_catalog.format_type(1043, -1)"),
        (
            "pg_relation_size",
            "SELECT pg_catalog.pg_relation_size(NULL)",
        ),
        (
            "pg_relation_size fork",
            "SELECT pg_catalog.pg_relation_size(NULL, 'main')",
        ),
        (
            "pg_total_relation_size",
            "SELECT pg_catalog.pg_total_relation_size(NULL)",
        ),
        ("pg_size_pretty", "SELECT pg_catalog.pg_size_pretty(8192)"),
        (
            "has_table_privilege",
            "SELECT pg_catalog.has_table_privilege(NULL, NULL, 'SELECT')",
        ),
        (
            "obj_description",
            "SELECT pg_catalog.obj_description(NULL, NULL)",
        ),
        (
            "col_description",
            "SELECT pg_catalog.col_description(NULL, NULL)",
        ),
        (
            "shobj_description",
            "SELECT pg_catalog.shobj_description(NULL, NULL)",
        ),
        (
            "pg_get_serial_sequence",
            "SELECT pg_catalog.pg_get_serial_sequence('trades', 'qty')",
        ),
        (
            "current_setting",
            "SELECT pg_catalog.current_setting('server_version')",
        ),
        (
            "pg_get_functiondef(NULL)",
            "SELECT pg_catalog.pg_get_functiondef(NULL)",
        ),
        (
            "pg_get_function_result",
            "SELECT pg_catalog.pg_get_function_result(NULL)",
        ),
        (
            "pg_get_function_arguments",
            "SELECT pg_catalog.pg_get_function_arguments(NULL)",
        ),
        (
            "pg_get_function_identity_arguments",
            "SELECT pg_catalog.pg_get_function_identity_arguments(NULL)",
        ),
        (
            "pg_get_publicationdef",
            "SELECT pg_catalog.pg_get_publicationdef(NULL)",
        ),
        (
            "pg_tablespace_location",
            "SELECT pg_catalog.pg_tablespace_location(1663)",
        ),
        (
            "getdatabaseencoding",
            "SELECT pg_catalog.getdatabaseencoding()",
        ),
        (
            "pg_char_to_encoding",
            "SELECT pg_catalog.pg_char_to_encoding('UTF8')",
        ),
        (
            "pg_database_size",
            "SELECT pg_catalog.pg_database_size(NULL)",
        ),
        ("version", "SELECT pg_catalog.version()"),
        ("current_database", "SELECT pg_catalog.current_database()"),
        ("current_schema", "SELECT pg_catalog.current_schema()"),
        ("pg_backend_pid", "SELECT pg_catalog.pg_backend_pid()"),
        ("quote_ident", "SELECT pg_catalog.quote_ident('trades')"),
        ("quote_literal", "SELECT pg_catalog.quote_literal('x')"),
    ];
    for (label, sql) in probes {
        let res = client.simple_query(sql).await;
        assert!(res.is_ok(), "{label} probe failed: {res:?}\n{sql}");
    }

    // Value spot-checks where a stub return is contractually fixed.
    let run = run_simple(&client, "SELECT pg_catalog.pg_encoding_to_char(6)").await;
    assert_eq!(row_strings(&run), vec![vec![Some("UTF8")]]);
    let run = run_simple(&client, "SELECT pg_catalog.format_type(20, -1)").await;
    assert_eq!(row_strings(&run), vec![vec![Some("bigint")]]);
    let run = run_simple(&client, "SELECT pg_catalog.pg_char_to_encoding('UTF8')").await;
    assert_eq!(row_strings(&run), vec![vec![Some("6")]]);
    // Whole-array text unnest expands every element (PostgreSQL
    // semantics; previously a stub returning only the first).
    let run = run_simple(&client, "SELECT pg_catalog.unnest('{a,b}')").await;
    assert_eq!(row_strings(&run), vec![vec![Some("a")], vec![Some("b")]]);
    // `= ANY(column)` (psql's extended-statistics stage shape): the
    // column holds array-literal text; membership is elementwise.
    let run = run_simple(
        &client,
        "SELECT 'trades' = any(relname) FROM pg_catalog.pg_class WHERE relname = 'trades'",
    )
    .await;
    assert_eq!(row_strings(&run), vec![vec![Some("t")]]);
    let run = run_simple(
        &client,
        "SELECT 'd' = any(relname) FROM pg_catalog.pg_class WHERE relname = 'trades'",
    )
    .await;
    assert_eq!(row_strings(&run), vec![vec![Some("f")]]);

    // array_agg is a real aggregate here (generic path): probe with a
    // FROM clause, and over an empty catalog stub (NULL like PG).
    let run = run_simple(&client, "SELECT pg_catalog.array_agg(qty) FROM trades").await;
    let rows = row_strings(&run);
    assert_eq!(rows.len(), 1, "array_agg rows: {rows:?}");
    let v = rows[0][0].unwrap_or("");
    assert!(
        v.starts_with('{') && v.contains("100"),
        "array_agg value: {v}"
    );
    let run = run_simple(
        &client,
        "SELECT pg_catalog.array_agg(oid) FROM pg_catalog.pg_statistic_ext",
    )
    .await;
    assert_eq!(
        row_strings(&run),
        vec![vec![None]],
        "array_agg over empty input must be NULL"
    );

    server.shutdown().await;
}
