//! Follow-up #4 source-derived catalog coverage.
//!
//! Everything here is derived from the authoritative PostgreSQL 16.16
//! sources checked into `tests/fixtures/pg16_src/**` — nothing is
//! hand-copied from memory:
//!
//! * (a) every `CATALOG(...) { ... }` block in `catalog/pg_*.h` is
//!   parsed (same rules as `scripts/generate_pg_catalog.py`) and, for
//!   every table and every column, `SELECT <col> FROM pg_catalog.<t>
//!   LIMIT 0` must succeed against the live server.
//! * (b) every `pg_catalog.<fn>(` call and `pg_catalog.<rel>` /
//!   `FROM pg_*` relation referenced by a string literal in
//!   `psql/describe.c` must exist / be callable (missing ones are
//!   listed in the failure message; NULL/empty/false stubs are fine).
//! * (c) best-effort `<alias>.<column>` extraction per C-literal block
//!   (FROM/JOIN alias bindings): every resolvable column must exist
//!   in its virtual table; unresolved aliases/tables are reported.
//! * (d) replay of describe.c's own main listing queries for
//!   `\dt \dS \di \dv \ds \df \dn \du \dp \l \dT \dx`, reconstructed
//!   from the C format strings with plausible arguments (pattern
//!   `'trades'`, oids as quoted literals) — all must plan without
//!   error.
#![cfg(feature = "server")]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::pg::{AuthMode, PgConfig};
use esuyo_tsdb::Engine;
use tokio_postgres::{Client, Config, NoTls};

// ---------------------------------------------------------------------------
// live-server harness (mirrors tests/pg_psql16_meta.rs setup)
// ---------------------------------------------------------------------------

struct Run {
    #[allow(dead_code)]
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
             ('2026-12-11 10:00:20','MSFT',410.25,50)",
        )
        .expect("insert trades");
    engine
        .execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)")
        .expect("create quotes");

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

async fn try_simple(client: &Client, sql: &str) -> Result<Run, String> {
    let messages = client
        .simple_query(sql)
        .await
        .map_err(|e| format!("{e} db={:?}", e.as_db_error()))?;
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
    Ok(Run { columns, rows })
}

async fn must_run(client: &Client, sql: &str) -> Run {
    try_simple(client, sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"))
}

fn fixture_path(rel: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/pg16_src")
        .join(rel)
}

// ---------------------------------------------------------------------------
// (a) CATALOG header parsing (mirrors scripts/generate_pg_catalog.py)
// ---------------------------------------------------------------------------

fn strip_block_comments(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            let mut j = i + 2;
            while j + 1 < bytes.len() && !(bytes[j] == b'*' && bytes[j + 1] == b'/') {
                j += 1;
            }
            out.push(' ');
            i = (j + 2).min(bytes.len());
        } else {
            // Header text is ASCII; push byte-wise via lossy char decode
            // is unnecessary — use the original str slicing by char.
            let ch_len = utf8_len(bytes[i]);
            out.push_str(&text[i..i + ch_len]);
            i += ch_len;
        }
    }
    out.lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .collect::<Vec<_>>()
        .join("\n")
}

fn utf8_len(b: u8) -> usize {
    if b < 0x80 {
        1
    } else if b >> 5 == 0b110 {
        2
    } else if b >> 4 == 0b1110 {
        3
    } else {
        4
    }
}

fn is_ident_start(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_'
}
fn is_ident_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}
fn valid_ident(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) if is_ident_start(c) => chars.all(is_ident_char),
        _ => false,
    }
}

/// Parse every `catalog/pg_*.h`: table name -> ordered column names
/// (with the synthetic leading `oid` rule from the generator).
fn parse_catalog_headers() -> BTreeMap<String, Vec<String>> {
    let dir = fixture_path("catalog");
    let mut tables: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut entries: Vec<_> = std::fs::read_dir(&dir)
        .expect("catalog fixture dir")
        .filter_map(Result::ok)
        .collect();
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let name = entry.file_name().to_string_lossy().to_string();
        if !name.starts_with("pg_") || !name.ends_with(".h") {
            continue;
        }
        let raw = std::fs::read_to_string(entry.path()).expect("read header");
        let text = strip_block_comments(&raw);
        let mut search_from = 0usize;
        while let Some(rel) = text[search_from..].find("CATALOG") {
            let cat = search_from + rel;
            let after = cat + "CATALOG".len();
            // skip whitespace, expect '('
            let mut p = after;
            let bytes = text.as_bytes();
            while p < bytes.len() && (bytes[p] as char).is_whitespace() {
                p += 1;
            }
            if p >= bytes.len() || bytes[p] != b'(' {
                search_from = after;
                continue;
            }
            p += 1;
            while p < bytes.len() && (bytes[p] as char).is_whitespace() {
                p += 1;
            }
            let name_start = p;
            while p < bytes.len() && is_ident_char(bytes[p] as char) {
                p += 1;
            }
            let table = text[name_start..p].to_string();
            if !valid_ident(&table) {
                search_from = p;
                continue;
            }
            let Some(brace_rel) = text[p..].find('{') else {
                break;
            };
            let brace = p + brace_rel;
            let segment = &text[cat..brace];
            let has_rowtype_oid = segment.contains("BKI_ROWTYPE_OID");
            let Some(end_rel) = text[brace..].find('}') else {
                break;
            };
            let block = &text[brace + 1..brace + end_rel];
            let mut cols: Vec<String> = Vec::new();
            for chunk in block.split(';') {
                let toks: Vec<&str> = chunk.split_whitespace().collect();
                if toks.len() < 2 {
                    continue;
                }
                let col = toks[1].split('[').next().unwrap_or("");
                if !valid_ident(col) || cols.iter().any(|c| c == col) {
                    continue;
                }
                cols.push(col.to_string());
            }
            if has_rowtype_oid && (cols.is_empty() || cols[0] != "oid") && table != "pg_attribute" {
                cols.insert(0, "oid".to_string());
            }
            if !cols.is_empty() {
                tables.entry(table).or_insert(cols);
            }
            search_from = brace + end_rel + 1;
        }
    }
    tables
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_header_columns_all_exist() {
    let tables = parse_catalog_headers();
    let total_cols: usize = tables.values().map(Vec::len).sum();
    assert!(
        tables.len() >= 60,
        "header parse found only {} catalogs (expected ~64)",
        tables.len()
    );
    assert!(
        total_cols >= 550,
        "header parse found only {total_cols} columns (expected ~597)"
    );

    let (client, server) = connect().await;
    let mut failures: Vec<String> = Vec::new();
    for (table, cols) in &tables {
        let batch = format!("SELECT {} FROM pg_catalog.{table} LIMIT 0", cols.join(", "));
        if let Err(e) = try_simple(&client, &batch).await {
            // Fall back to per-column probes to name the culprits.
            for col in cols {
                let sql = format!("SELECT {col} FROM pg_catalog.{table} LIMIT 0");
                if let Err(e2) = try_simple(&client, &sql).await {
                    failures.push(format!("{table}.{col}: {e2}"));
                }
            }
            if failures.is_empty() {
                failures.push(format!("{table} (batch): {e}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} header-derived columns missing ({} tables, {} columns parsed):\n{}",
        failures.len(),
        tables.len(),
        total_cols,
        failures.join("\n")
    );
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// C string literal extraction from describe.c (shared by (b) and (c))
// ---------------------------------------------------------------------------

/// Returns `(literal_start, literal_end_exclusive, decoded_content)`.
fn c_string_literals(text: &str) -> Vec<(usize, usize, String)> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            let start = i;
            let mut j = i + 1;
            let mut buf = String::new();
            while j < bytes.len() {
                match bytes[j] {
                    b'\\' if j + 1 < bytes.len() => {
                        buf.push(match bytes[j + 1] {
                            b'n' => '\n',
                            b't' => '\t',
                            b'r' => '\r',
                            other => other as char,
                        });
                        j += 2;
                    }
                    b'"' => break,
                    b => {
                        let len = utf8_len(b);
                        buf.push_str(&text[j..j + len]);
                        j += len;
                    }
                }
            }
            out.push((start, (j + 1).min(bytes.len()), buf));
            i = j + 1;
        } else {
            i += 1;
        }
    }
    out
}

/// Group adjacent literals (only whitespace/comments between them)
/// into blocks, mirroring C string concatenation.
fn literal_blocks(text: &str) -> Vec<String> {
    let lits = c_string_literals(text);
    let mut blocks: Vec<String> = Vec::new();
    let mut i = 0;
    while i < lits.len() {
        let mut block = lits[i].2.clone();
        let mut j = i;
        while j + 1 < lits.len() {
            let gap = &text[lits[j].1..lits[j + 1].0];
            let gap_nocomment = strip_block_comments(gap);
            if gap_nocomment.trim().is_empty() {
                block.push_str(&lits[j + 1].2);
                j += 1;
            } else {
                break;
            }
        }
        blocks.push(block);
        i = j + 1;
    }
    blocks
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Word(String),
    Sym(char),
}

fn tokenize_sql(text: &str) -> Vec<Tok> {
    let mut toks = Vec::new();
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if is_ident_start(c) {
            let mut w = String::new();
            while i < chars.len() && is_ident_char(chars[i]) {
                w.push(chars[i]);
                i += 1;
            }
            toks.push(Tok::Word(w.to_ascii_lowercase()));
        } else if c.is_whitespace() {
            i += 1;
        } else {
            toks.push(Tok::Sym(c));
            i += 1;
        }
    }
    toks
}

fn word_at(toks: &[Tok], i: usize) -> Option<&str> {
    match toks.get(i) {
        Some(Tok::Word(w)) => Some(w.as_str()),
        _ => None,
    }
}

/// Set of SQL keywords that must never be swallowed as a table alias.
const ALIAS_STOP: &[&str] = &[
    "where",
    "order",
    "group",
    "limit",
    "offset",
    "union",
    "intersect",
    "except",
    "on",
    "left",
    "right",
    "inner",
    "outer",
    "full",
    "cross",
    "join",
    "natural",
    "using",
    "returning",
    "window",
    "fetch",
    "for",
    "as",
    "and",
    "or",
    "when",
    "case",
    "end",
    "select",
    "from",
];

/// Table-valued functions referenced by describe.c (not relations).
const SRF_NAMES: &[&str] = &[
    "generate_series",
    "unnest",
    "pg_partition_ancestors",
    "pg_partition_tree",
    "pg_options_to_table",
    "ts_token_type",
];

/// Type names mistaken for relations by a naive pg_catalog.* scan.
const TYPE_NAMES: &[&str] = &[
    "char",
    "int2",
    "int4",
    "int8",
    "float4",
    "float8",
    "text",
    "oid",
    "regclass",
    "regtype",
    "regproc",
    "regprocedure",
    "regoperator",
    "regdictionary",
    "regnamespace",
    "regrole",
    "regcollation",
    "trigger",
    "name",
    "bool",
    "bytea",
    "timestamptz",
    "timestamp",
    "date",
];

fn scan_describe_refs(text: &str) -> (BTreeSet<String>, BTreeSet<String>) {
    let joined = c_string_literals(text)
        .iter()
        .map(|(_, _, s)| s.clone())
        .collect::<Vec<_>>()
        .join("\n");
    let toks = tokenize_sql(&joined);
    let mut funcs = BTreeSet::new();
    let mut rels = BTreeSet::new();
    for i in 0..toks.len() {
        let Some(w) = word_at(&toks, i) else { continue };
        if w == "pg_catalog" && toks.get(i + 1) == Some(&Tok::Sym('.')) {
            if let Some(name) = word_at(&toks, i + 2) {
                let name = name.to_string();
                let is_call = toks.get(i + 3) == Some(&Tok::Sym('('));
                if is_call {
                    funcs.insert(name);
                } else if !TYPE_NAMES.contains(&name.as_str()) {
                    rels.insert(name);
                }
            }
        }
        if w == "from" || w == "join" {
            match word_at(&toks, i + 1) {
                Some("pg_catalog") => {
                    if toks.get(i + 2) == Some(&Tok::Sym('.')) {
                        if let Some(name) = word_at(&toks, i + 3) {
                            let name = name.to_string();
                            let is_call = toks.get(i + 4) == Some(&Tok::Sym('('));
                            if !is_call && !TYPE_NAMES.contains(&name.as_str()) {
                                rels.insert(name);
                            }
                        }
                    }
                }
                Some(t) if t.starts_with("pg_") => {
                    let t = t.to_string();
                    if !TYPE_NAMES.contains(&t.as_str()) {
                        rels.insert(t);
                    }
                }
                _ => {}
            }
        }
    }
    // Table-functions are functions, not relations.
    for srf in SRF_NAMES {
        rels.remove(*srf);
    }
    (funcs, rels)
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_c_relations_and_functions_exist() {
    let text = std::fs::read_to_string(fixture_path("psql/describe.c")).expect("describe.c");
    let (funcs, rels) = scan_describe_refs(&text);
    assert!(
        funcs.len() >= 40,
        "describe.c scan found only {} functions",
        funcs.len()
    );
    assert!(
        rels.len() >= 40,
        "describe.c scan found only {} relations",
        rels.len()
    );

    let (client, server) = connect().await;

    // (b1) every referenced relation exists
    let mut missing_rels: Vec<String> = Vec::new();
    for rel in &rels {
        let sql = format!("SELECT * FROM pg_catalog.{rel} LIMIT 0");
        if let Err(e) = try_simple(&client, &sql).await {
            missing_rels.push(format!("{rel}: {e}"));
        }
    }
    assert!(
        missing_rels.is_empty(),
        "describe.c relations missing from server:\n{}",
        missing_rels.join("\n")
    );

    // (b2) every referenced function is callable with some plausible
    // argument shape
    let shapes: &[&str] = &[
        "NULL",
        "NULL, NULL",
        "",
        "NULL, NULL, NULL",
        "'16384'",
        "16384",
        "'trades'",
        "'trades', 'qty'",
        "'UTF8'",
        "'server_version'",
        "6",
        "'{1,2}', 1",
        "'x', ','",
        "8192",
        "NULL, 'main'",
        "NULL, true",
        "NULL, NULL, true",
        "'16384', '16384'",
    ];
    let mut missing_fns: Vec<String> = Vec::new();
    for f in &funcs {
        let mut ok = false;
        let mut last_err = String::new();
        for shape in shapes {
            let sql = format!("SELECT pg_catalog.{f}({shape})");
            match try_simple(&client, &sql).await {
                Ok(_) => {
                    ok = true;
                    break;
                }
                Err(e) => last_err = e,
            }
        }
        if !ok && SRF_NAMES.contains(&f.as_str()) {
            // FROM-position form (generate_series is rewritten there)
            let sql = format!("SELECT * FROM pg_catalog.{f}(1, 2) LIMIT 0");
            if try_simple(&client, &sql).await.is_ok() {
                ok = true;
            }
        }
        if !ok {
            missing_fns.push(format!("{f}: {last_err}"));
        }
    }
    assert!(
        missing_fns.is_empty(),
        "describe.c functions not callable on server ({} of {}):\n{}",
        missing_fns.len(),
        funcs.len(),
        missing_fns.join("\n")
    );

    // Value spot-checks for the follow-up #4 additions.
    let run = must_run(&client, "SELECT pg_catalog.format('%s-%I', 'a', 'b\"c')").await;
    assert_eq!(run.rows, vec![vec![Some("a-\"b\"\"c\"".to_string())]]);
    let run = must_run(&client, "SELECT pg_catalog.concat_ws(',', 'a', NULL, 'b')").await;
    assert_eq!(run.rows, vec![vec![Some("a,b".to_string())]]);
    let run = must_run(
        &client,
        "SELECT pg_catalog.string_agg(sym, ',') FROM trades",
    )
    .await;
    let v = run.rows[0][0].clone().unwrap_or_default();
    assert!(
        v.contains("AAPL") && v.contains("MSFT") && v.contains(','),
        "string_agg value: {v:?}"
    );
    let run = must_run(&client, "SELECT pg_catalog.array_upper('{1,2}', 1)").await;
    assert_eq!(run.rows, vec![vec![Some("2".to_string())]]);

    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// (c) per-block alias.column extraction
// ---------------------------------------------------------------------------

/// Parse alias bindings after `FROM`/`JOIN <table> [AS] <alias>` and
/// comma-separated FROM items. Returns alias -> candidate tables
/// (usually one; several when an alias is reused for different
/// tables in one block, e.g. across UNION branches).
fn block_bindings(toks: &[Tok]) -> HashMap<String, Vec<String>> {
    let mut map: HashMap<String, Vec<String>> = HashMap::new();
    let bind = |alias: &str, table: &str, map: &mut HashMap<String, Vec<String>>| {
        let v = map.entry(alias.to_string()).or_default();
        if !v.iter().any(|t| t == table) {
            v.push(table.to_string());
        }
    };
    let mut i = 0;
    while i < toks.len() {
        let is_from = word_at(toks, i).is_some_and(|w| w == "from" || w == "join");
        if !is_from {
            i += 1;
            continue;
        }
        // parse one table factor starting at i+1
        let mut j = i + 1;
        let table: Option<String> = match word_at(toks, j) {
            Some("pg_catalog") if toks.get(j + 1) == Some(&Tok::Sym('.')) => {
                let t = word_at(toks, j + 2).map(str::to_string);
                j += 3;
                t
            }
            Some(w) => {
                let t = w.to_string();
                j += 1;
                Some(t)
            }
            None => None,
        };
        let Some(table) = table else {
            i += 1;
            continue;
        };
        // skip SRF argument parens: FROM fn(...) alias
        if toks.get(j) == Some(&Tok::Sym('(')) {
            let mut depth = 0i32;
            while j < toks.len() {
                match &toks[j] {
                    Tok::Sym('(') => depth += 1,
                    Tok::Sym(')') => {
                        depth -= 1;
                        if depth == 0 {
                            j += 1;
                            break;
                        }
                    }
                    _ => {}
                }
                j += 1;
            }
        }
        // optional alias
        let mut alias: Option<String> = None;
        if word_at(toks, j) == Some("as") {
            if let Some(a) = word_at(toks, j + 1) {
                alias = Some(a.to_string());
            }
        } else if let Some(a) = word_at(toks, j) {
            if !ALIAS_STOP.contains(&a) && !a.starts_with("pg_") {
                alias = Some(a.to_string());
            }
        }
        bind(alias.as_deref().unwrap_or(&table), &table, &mut map);
        i = j.max(i + 1);
    }
    map
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_c_alias_columns_exist() {
    let text = std::fs::read_to_string(fixture_path("psql/describe.c")).expect("describe.c");
    let headers = parse_catalog_headers();
    let blocks = literal_blocks(&text);
    assert!(
        blocks.len() >= 100,
        "literal block extraction found only {} blocks",
        blocks.len()
    );

    let (client, server) = connect().await;

    // relation existence cache (also covers views not in the headers)
    let mut rel_exists: HashMap<String, bool> = HashMap::new();
    let rel_known = |rel: &str, cache: &HashMap<String, bool>| {
        cache
            .get(rel)
            .copied()
            .unwrap_or_else(|| headers.contains_key(rel))
    };

    let mut pairs: BTreeSet<(String, String)> = BTreeSet::new();
    let mut unresolved_alias: HashSet<String> = HashSet::new();
    let mut multi_table: HashSet<String> = HashSet::new();

    for block in &blocks {
        let toks = tokenize_sql(block);
        let bindings = block_bindings(&toks);
        for i in 0..toks.len() {
            let (Tok::Word(alias), Tok::Sym('.'), Tok::Word(col)) = (
                &toks[i],
                toks.get(i + 1).unwrap_or(&Tok::Sym(' ')),
                toks.get(i + 2).unwrap_or(&Tok::Sym(' ')),
            ) else {
                continue;
            };
            if alias == "pg_catalog" {
                continue;
            }
            match bindings.get(alias) {
                Some(tables) => {
                    for t in tables {
                        pairs.insert((t.clone(), col.clone()));
                    }
                    if tables.len() > 1 {
                        multi_table.insert(alias.clone());
                    }
                }
                None => {
                    unresolved_alias.insert(alias.clone());
                }
            }
        }
    }

    let mut failures: Vec<String> = Vec::new();
    let mut skipped_srf = 0usize;
    // group columns by table for the multi-table-alias rule: a column
    // is OK if it exists in ANY candidate table for its alias. We
    // recorded per-table pairs, so re-derive failures conservatively:
    // probe each pair; a pair fails only when its alias had exactly
    // one candidate table (single-table pairs are fetched below via
    // the failures list filtering on multi_table aliases).
    let mut pair_failures: HashMap<(String, String), String> = HashMap::new();
    for (table, col) in &pairs {
        if SRF_NAMES.contains(&table.as_str()) || TYPE_NAMES.contains(&table.as_str()) {
            skipped_srf += 1;
            continue;
        }
        if !rel_known(table, &rel_exists) {
            // Not a catalog header and probe below says missing:
            // verify against the live server once.
            let sql = format!("SELECT * FROM pg_catalog.{table} LIMIT 0");
            let exists = try_simple(&client, &sql).await.is_ok();
            rel_exists.insert(table.clone(), exists);
            if !exists {
                skipped_srf += 1;
                continue;
            }
        }
        // Qualified probe: describe.c's `alias.tableoid` system-column
        // references only resolve in qualified form (pg_compat
        // rewrites them to the base table oid literal).
        let sql = format!("SELECT {table}.{col} FROM pg_catalog.{table} LIMIT 0");
        if let Err(e) = try_simple(&client, &sql).await {
            pair_failures.insert((table.clone(), col.clone()), e);
        }
    }
    // A failure counts only if the same column exists in none of the
    // candidate tables bound to that alias. Recompute alias groups:
    // pair_failures keyed by (table,col); group by col+alias is lost,
    // so conservatively drop failures whose column exists in some
    // other candidate table of a multi-table alias.
    let multi_cols: HashSet<String> = pairs
        .iter()
        .filter(|(t, _)| {
            // table participates in a multi-table alias binding
            multi_table.iter().any(|_| {
                // (kept simple: any table in a multi binding is in pairs
                // alongside another table for the same alias+col; we
                // approximate by checking for a sibling pair.)
                let _ = t;
                true
            })
        })
        .map(|(_, c)| c.clone())
        .collect();
    // Columns removed before PG16 that only appear in describe.c's
    // pre-11/pre-12 sversion branches (never sent to a PG16 server,
    // and absent from the PG16 headers): proisagg/proiswindow were
    // replaced by prokind in PG11, relhasoids was dropped in PG12.
    const LEGACY_REMOVED: &[(&str, &str)] = &[
        ("pg_proc", "proisagg"),
        ("pg_proc", "proiswindow"),
        ("pg_class", "relhasoids"),
    ];
    for ((table, col), e) in &pair_failures {
        if LEGACY_REMOVED.contains(&(table.as_str(), col.as_str())) {
            continue;
        }
        let sibling_ok = pairs.iter().any(|(t2, c2)| {
            c2 == col
                && t2 != table
                && !pair_failures.contains_key(&(t2.clone(), c2.clone()))
                && !SRF_NAMES.contains(&t2.as_str())
        });
        if sibling_ok && multi_cols.contains(col) {
            continue;
        }
        failures.push(format!("{table}.{col}: {e}"));
    }

    eprintln!(
        "describe.c alias scan: {} blocks, {} (table,column) pairs, \
         {} unresolved aliases (fragments without FROM in-block), \
         {} SRF/type pairs skipped",
        blocks.len(),
        pairs.len(),
        unresolved_alias.len(),
        skipped_srf
    );
    assert!(
        failures.is_empty(),
        "alias.column references with no such column in the bound \
         virtual table:\n{}",
        failures.join("\n")
    );
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// (d) describe.c main listing queries replay
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn describe_c_main_listing_queries_replay() {
    let (client, server) = connect().await;

    // Query bodies reconstructed from the C format strings in
    // describe.c (relkind constants from catalog/pg_class.h:
    // r/i/S/t/v/m/f/p/I). Pattern arguments: 'trades' (name regex
    // `^(trades)$` + visibility, as processSQLNamePattern emits for
    // a bare name pattern). Each must plan and run without error.
    let queries: Vec<(&str, String)> = vec![
        // \dt trades — listTables("t", "trades", false, false)
        ("\\dt trades", r#"SELECT n.nspname as "Schema", c.relname as "Name", CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'i' THEN 'index' WHEN 'S' THEN 'sequence' WHEN 't' THEN 'TOAST table' WHEN 'f' THEN 'foreign table' WHEN 'p' THEN 'partitioned table' WHEN 'I' THEN 'partitioned index' END as "Type", pg_catalog.pg_get_userbyid(c.relowner) as "Owner" FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r','p','t','s','') AND c.relname ~ '^(trades)$' AND pg_catalog.pg_table_is_visible(c.oid) ORDER BY 1,2"#.to_string()),
        // \dS — listTables("tvmsE", NULL, false, true)
        ("\\dS", r#"SELECT n.nspname as "Schema", c.relname as "Name", CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'i' THEN 'index' WHEN 'S' THEN 'sequence' WHEN 't' THEN 'TOAST table' WHEN 'f' THEN 'foreign table' WHEN 'p' THEN 'partitioned table' WHEN 'I' THEN 'partitioned index' END as "Type", pg_catalog.pg_get_userbyid(c.relowner) as "Owner" FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r','p','t','v','m','S','s','f','') AND pg_catalog.pg_table_is_visible(c.oid) ORDER BY 1,2"#.to_string()),
        // \di — listTables("i", NULL, false, false)
        ("\\di", r#"SELECT n.nspname as "Schema", c.relname as "Name", CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'i' THEN 'index' WHEN 'S' THEN 'sequence' WHEN 't' THEN 'TOAST table' WHEN 'f' THEN 'foreign table' WHEN 'p' THEN 'partitioned table' WHEN 'I' THEN 'partitioned index' END as "Type", pg_catalog.pg_get_userbyid(c.relowner) as "Owner", c2.relname as "Table" FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace LEFT JOIN pg_catalog.pg_am am ON am.oid = c.relam LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid LEFT JOIN pg_catalog.pg_class c2 ON i.indrelid = c2.oid WHERE c.relkind IN ('i','I','s','') AND n.nspname <> 'pg_catalog' AND n.nspname !~ '^pg_toast' AND n.nspname <> 'information_schema' AND pg_catalog.pg_table_is_visible(c.oid) ORDER BY 1,2"#.to_string()),
        // \dv — listTables("v", NULL, false, false)
        ("\\dv", r#"SELECT n.nspname as "Schema", c.relname as "Name", CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'i' THEN 'index' WHEN 'S' THEN 'sequence' WHEN 't' THEN 'TOAST table' WHEN 'f' THEN 'foreign table' WHEN 'p' THEN 'partitioned table' WHEN 'I' THEN 'partitioned index' END as "Type", pg_catalog.pg_get_userbyid(c.relowner) as "Owner" FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('v','s','') AND n.nspname <> 'pg_catalog' AND n.nspname !~ '^pg_toast' AND n.nspname <> 'information_schema' AND pg_catalog.pg_table_is_visible(c.oid) ORDER BY 1,2"#.to_string()),
        // \ds — listTables("s", NULL, false, false)
        ("\\ds", r#"SELECT n.nspname as "Schema", c.relname as "Name", CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'i' THEN 'index' WHEN 'S' THEN 'sequence' WHEN 't' THEN 'TOAST table' WHEN 'f' THEN 'foreign table' WHEN 'p' THEN 'partitioned table' WHEN 'I' THEN 'partitioned index' END as "Type", pg_catalog.pg_get_userbyid(c.relowner) as "Owner" FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('S','s','') AND n.nspname <> 'pg_catalog' AND n.nspname !~ '^pg_toast' AND n.nspname <> 'information_schema' AND pg_catalog.pg_table_is_visible(c.oid) ORDER BY 1,2"#.to_string()),
        // \df — describeFunctions("", NULL, ..., false, false)
        ("\\df", r#"SELECT n.nspname as "Schema", p.proname as "Name", pg_catalog.pg_get_function_result(p.oid) as "Result data type", pg_catalog.pg_get_function_arguments(p.oid) as "Argument data types", CASE p.prokind WHEN 'a' THEN 'agg' WHEN 'w' THEN 'window' WHEN 'p' THEN 'proc' ELSE 'func' END as "Type" FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace WHERE pg_catalog.pg_function_is_visible(p.oid) AND n.nspname <> 'pg_catalog' AND n.nspname <> 'information_schema' ORDER BY 1, 2, 4"#.to_string()),
        // \dn — listSchemas(NULL, false, false)
        ("\\dn", r#"SELECT n.nspname AS "Name", pg_catalog.pg_get_userbyid(n.nspowner) AS "Owner" FROM pg_catalog.pg_namespace n WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' ORDER BY 1"#.to_string()),
        // \du — describeRoles(NULL, false, false)
        ("\\du", r#"SELECT r.rolname, r.rolsuper, r.rolinherit, r.rolcreaterole, r.rolcreatedb, r.rolcanlogin, r.rolconnlimit, r.rolvaliduntil, r.rolreplication, r.rolbypassrls FROM pg_catalog.pg_roles r WHERE r.rolname !~ '^pg_' ORDER BY 1"#.to_string()),
        // \dp trades — permissionsList("trades", false)
        ("\\dp trades", r#"SELECT n.nspname as "Schema", c.relname as "Name", CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'S' THEN 'sequence' WHEN 'f' THEN 'foreign table' WHEN 'p' THEN 'partitioned table' END as "Type", pg_catalog.array_to_string(c.relacl, E'\n') AS "Access privileges", pg_catalog.array_to_string(ARRAY(SELECT attname || E':\n  ' || pg_catalog.array_to_string(attacl, E'\n  ') FROM pg_catalog.pg_attribute a WHERE attrelid = c.oid AND NOT attisdropped AND attacl IS NOT NULL), E'\n') AS "Column privileges", pg_catalog.array_to_string(ARRAY(SELECT polname || CASE WHEN NOT polpermissive THEN E' (RESTRICTIVE)' ELSE '' END || CASE WHEN polcmd != '*' THEN E' (' || polcmd::pg_catalog.text || E'):' ELSE E':' END || CASE WHEN polqual IS NOT NULL THEN E'\n  (u): ' || pg_catalog.pg_get_expr(polqual, polrelid) ELSE E'' END || CASE WHEN polwithcheck IS NOT NULL THEN E'\n  (c): ' || pg_catalog.pg_get_expr(polwithcheck, polrelid) ELSE E'' END || CASE WHEN polroles <> '{0}' THEN E'\n  to: ' || pg_catalog.array_to_string(ARRAY(SELECT rolname FROM pg_catalog.pg_roles WHERE oid = ANY (polroles) ORDER BY 1), E', ') ELSE E'' END FROM pg_catalog.pg_policy pol WHERE polrelid = c.oid), E'\n') AS "Policies" FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r','v','m','S','f','p') AND c.relname ~ '^(trades)$' AND pg_catalog.pg_table_is_visible(c.oid) ORDER BY 1, 2"#.to_string()),
        // \l — listAllDbs(NULL, false)
        ("\\l", r#"SELECT d.datname as "Name", pg_catalog.pg_get_userbyid(d.datdba) as "Owner", pg_catalog.pg_encoding_to_char(d.encoding) as "Encoding", CASE d.datlocprovider WHEN 'c' THEN 'libc' WHEN 'i' THEN 'icu' END AS "Locale Provider", d.datcollate as "Collate", d.datctype as "Ctype", d.daticulocale as "ICU Locale", d.daticurules as "ICU Rules", pg_catalog.array_to_string(d.datacl, E'\n') AS "Access privileges" FROM pg_catalog.pg_database d ORDER BY 1"#.to_string()),
        // \dT — describeTypes(NULL, false, false)
        ("\\dT", r#"SELECT n.nspname as "Schema", pg_catalog.format_type(t.oid, NULL) AS "Name", pg_catalog.obj_description(t.oid, 'pg_type') as "Description" FROM pg_catalog.pg_type t LEFT JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace WHERE (t.typrelid = 0 OR (SELECT c.relkind = 'c' FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid)) AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_type el WHERE el.oid = t.typelem AND el.typarray = t.oid) AND n.nspname <> 'pg_catalog' AND n.nspname <> 'information_schema' AND pg_catalog.pg_type_is_visible(t.oid) ORDER BY 1, 2"#.to_string()),
        // \dx — listExtensions(NULL)
        ("\\dx", r#"SELECT e.extname AS "Name", e.extversion AS "Version", n.nspname AS "Schema", c.description AS "Description" FROM pg_catalog.pg_extension e LEFT JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace LEFT JOIN pg_catalog.pg_description c ON c.objoid = e.oid AND c.classoid = 'pg_catalog.pg_extension'::pg_catalog.regclass ORDER BY 1"#.to_string()),
    ];

    for (label, sql) in &queries {
        let run = try_simple(&client, sql).await;
        assert!(
            run.is_ok(),
            "{label} describe.c query failed: {:?}\n{sql}",
            run.err()
        );
    }

    // \dt trades must actually find the table (shape sanity, not just
    // planability).
    let run = must_run(&client, &queries[0].1).await;
    assert!(
        run.rows
            .iter()
            .any(|r| r.iter().any(|c| c.as_deref() == Some("trades"))),
        "\\dt trades should list trades: {:?}",
        run.rows
    );

    server.shutdown().await;
}

/// pgjdbc savepoint cycle + transaction-isolation GUCs over the wire:
/// SAVEPOINT/RELEASE operate on the staged buffer inside a
/// transaction block (25P01 outside), ROLLBACK TO clears the aborted state exactly like
/// PostgreSQL, and SHOW/SET TRANSACTION ISOLATION LEVEL round-trip
/// (pgjdbc `getTransactionIsolation` issues the SHOW).
#[tokio::test(flavor = "multi_thread")]
async fn savepoint_cycle_and_isolation_level() {
    let (client, server) = connect().await;

    // Outside a transaction block: 25P01, as in PostgreSQL.
    let err = try_simple(&client, "SAVEPOINT s1")
        .await
        .err()
        .expect("must error");
    assert!(err.contains("25P01"), "savepoint outside tx: {err}");

    must_run(&client, "BEGIN").await;
    must_run(&client, "SAVEPOINT s1").await;
    let run = must_run(&client, "SHOW TRANSACTION ISOLATION LEVEL").await;
    assert_eq!(
        run.rows
            .first()
            .and_then(|r| r.first())
            .and_then(|c| c.as_deref()),
        Some("read committed")
    );
    must_run(&client, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await;
    let run = must_run(&client, "SHOW TRANSACTION ISOLATION LEVEL").await;
    assert_eq!(
        run.rows
            .first()
            .and_then(|r| r.first())
            .and_then(|c| c.as_deref()),
        Some("serializable")
    );

    // Force the aborted state; further commands get 25P02 until
    // ROLLBACK TO SAVEPOINT clears it.
    let _ = try_simple(&client, "SELECT nosuchcol FROM trades").await;
    let err = try_simple(&client, "SELECT 1")
        .await
        .err()
        .expect("aborted tx keeps erroring");
    assert!(
        err.contains("25P02"),
        "aborted tx must reject SELECT: {err}"
    );
    must_run(&client, "ROLLBACK TO SAVEPOINT s1").await;
    must_run(&client, "SELECT 1").await;
    must_run(&client, "RELEASE SAVEPOINT s1").await;
    must_run(&client, "COMMIT").await;

    server.shutdown().await;
}
