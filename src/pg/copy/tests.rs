use super::*;
use crate::sql::exec::{resolve_target_indexes, PartitionedColumns};
use crate::Engine;

#[test]
fn parse_server_side_file_forms() {
    let s = parse_copy_spec("COPY t FROM '/srv/copy/a.csv' WITH (FORMAT csv, HEADER match)")
        .expect("from file");
    assert_eq!(s.direction, CopyDirection::In);
    assert_eq!(s.file_path.as_deref(), Some("/srv/copy/a.csv"));
    assert_eq!(s.format, CopyFormat::Csv);
    assert!(s.header_match);

    let s =
        parse_copy_spec("COPY t (ts, sym) TO 'rel/out.csv' WITH (FORMAT binary, OVERWRITE = true)")
            .expect("to file");
    assert_eq!(s.direction, CopyDirection::Out);
    assert_eq!(s.file_path.as_deref(), Some("rel/out.csv"));
    assert_eq!(s.format, CopyFormat::Binary);
    assert!(s.overwrite);
    assert_eq!(s.columns.as_deref().map(|c| c.len()), Some(2));

    let s = parse_copy_spec("COPY (SELECT * FROM t) TO '/srv/copy/q.csv'").expect("query to file");
    assert!(s.query.is_some());
    assert_eq!(s.file_path.as_deref(), Some("/srv/copy/q.csv"));

    // OVERWRITE is refused where it has no meaning.
    for bad in [
        "COPY t FROM STDIN WITH (OVERWRITE)",
        "COPY t TO STDOUT WITH (OVERWRITE)",
        "COPY t FROM '/srv/copy/a.csv' WITH (OVERWRITE)",
        "COPY (SELECT * FROM t) FROM '/srv/copy/a.csv'",
        "COPY t TO '/srv/copy/a.csv' WITH (SUBSCRIBE)",
    ] {
        assert!(parse_copy_spec(bad).is_err(), "accepted {bad}");
    }
    // STDIN/STDOUT still parse with the new fields defaulted.
    let s = parse_copy_spec("COPY t FROM STDIN").expect("stdin");
    assert!(s.file_path.is_none() && !s.overwrite);
}

#[test]
fn parse_real_client_copy_option_spellings() {
    // PostgreSQL 9.0+ accepts a parenthesised option list with or
    // without WITH, for both COPY TO and COPY FROM. asyncpg emits a
    // quoted value (`FORMAT 'csv'`); psycopg and psql emit the bare
    // `FORMAT csv` / legacy `WITH CSV HEADER` spellings.
    for sql in [
        "COPY (SELECT 1 AS a) TO STDOUT (FORMAT csv, HEADER true)",
        "COPY (SELECT 1 AS a) TO STDOUT WITH (FORMAT csv, HEADER true)",
        "COPY (SELECT 1 AS a) TO STDOUT WITH CSV HEADER",
        "COPY (SELECT 1 AS a) TO STDOUT (FORMAT 'csv', HEADER true)",
    ] {
        let s = parse_copy_spec(sql).unwrap_or_else(|e| panic!("{sql}: {}", e.message));
        assert_eq!(s.direction, CopyDirection::Out, "{sql}");
        assert!(s.query.is_some(), "{sql}");
        assert_eq!(s.format, CopyFormat::Csv, "{sql}");
        assert!(s.header, "{sql}");
    }
    for sql in [
        "COPY t FROM STDIN (FORMAT csv)",
        "COPY t FROM STDIN WITH (FORMAT csv)",
        "COPY t FROM STDIN WITH CSV HEADER",
        "COPY t FROM STDIN (FORMAT 'csv', HEADER true)",
    ] {
        let s = parse_copy_spec(sql).unwrap_or_else(|e| panic!("{sql}: {}", e.message));
        assert_eq!(s.direction, CopyDirection::In, "{sql}");
        assert_eq!(s.format, CopyFormat::Csv, "{sql}");
    }
    // Quoted text and binary values are accepted too.
    assert_eq!(
        parse_copy_spec("COPY (SELECT 1) TO STDOUT (FORMAT 'text')")
            .expect("text")
            .format,
        CopyFormat::Text
    );
    assert_eq!(
        parse_copy_spec("COPY t FROM STDIN (FORMAT 'binary')")
            .expect("binary")
            .format,
        CopyFormat::Binary
    );
    // A genuinely unknown format is rejected the way PG 18.7 does
    // (22023, `COPY format "bogus" not recognized`).
    let err = parse_copy_spec("COPY t FROM STDIN (FORMAT 'bogus')").unwrap_err();
    assert_eq!(err.code, "22023", "{err:?}");
    assert!(err.message.contains("\"bogus\""), "{err:?}");
    assert!(err.message.contains("not recognized"), "{err:?}");
    // A bare format option may not be followed by a WITH group
    // (PG 18.7: syntax error at WITH, 42601).
    let err = parse_copy_spec("COPY t FROM STDIN BINARY WITH (HEADER true)").unwrap_err();
    assert_eq!(err.code, "42601", "{err:?}");
    assert!(err.message.contains("\"WITH\""), "{err:?}");

    // Legacy bare BINARY spelling (#604): pgx's CopyFrom sends
    // `COPY t FROM STDIN BINARY`; PostgreSQL accepts both that and
    // the WITH form. A bare TEXT is not a PostgreSQL option at all
    // (42601 at the word, probed on PG 18.7).
    for sql in [
        "COPY t FROM STDIN BINARY",
        "COPY t FROM STDIN WITH BINARY",
        "COPY t TO STDOUT BINARY",
        "COPY (SELECT 1 AS a) TO STDOUT BINARY",
    ] {
        let s = parse_copy_spec(sql).unwrap_or_else(|e| panic!("{sql}: {}", e.message));
        assert_eq!(s.format, CopyFormat::Binary, "{sql}");
    }
    let err = parse_copy_spec("COPY t FROM STDIN TEXT").unwrap_err();
    assert_eq!(err.code, "42601", "{err:?}");
    assert!(err.message.contains("\"TEXT\""), "{err:?}");
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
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
    fn chance(&mut self, pct: u64) -> bool {
        self.next() % 100 < pct
    }
}

fn make_state(engine: Arc<Engine>, sql: &str, chunk_rows: usize) -> CopyInState {
    let spec = parse_copy_spec(sql).unwrap_or_else(|e| panic!("spec {sql:?}: {}", e.message));
    let handle = engine.lookup_table(&spec.table).expect("table");
    let schema = handle.schema().to_vec();
    let target_indexes = resolve_target_indexes(&schema, spec.columns.as_deref()).expect("cols");
    let target_defs: Vec<ColumnDef> = target_indexes.iter().map(|&i| schema[i].clone()).collect();
    let designated = handle.designated_ts_index();
    let mut builder =
        PartitionedColumns::new_with_sequences(schema, &target_indexes, designated, None);
    let dict = engine.symbol_snapshot();
    builder
        .attach_enforcement(&engine, &handle, &dict, crate::sql::exec::wall_now_ns())
        .expect("attach enforcement");
    CopyInState::new(
        engine,
        spec,
        handle,
        target_defs,
        builder,
        chunk_rows,
        Arc::new(crate::CancelToken::new()),
        None,
        None,
        None,
    )
    .expect("copy state")
}

fn row_count(engine: &Engine, table: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count")
    {
        crate::QueryResult::Rows(rs) => {
            let rows = rs.to_text_rows();
            rows[0][0].as_deref().unwrap_or("0").parse().unwrap_or(0)
        }
        other => panic!("count: {other:?}"),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        crate::QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("select: {other:?}"),
    }
}

fn fuzz_engine() -> Arc<Engine> {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE fuzz_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create fuzz_t");
    engine
}

#[test]
fn incomplete_copy_rows_are_bounded() {
    // Regression: an authenticated COPY client could grow the
    // text pending line / CSV field without bound by never ending
    // the row, or make the binary parser wait for an absurd
    // declared header extension. Each incomplete accumulation has
    // a hard bound and errors instead of growing forever.
    let engine = fuzz_engine();
    let mib = vec![b'a'; 1024 * 1024];

    let mut text = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
    for _ in 0..17 {
        text.feed(&engine, &mib);
        if text.error.is_some() {
            break;
        }
    }
    let err = text.error.as_ref().expect("oversized text line must error");
    assert_eq!(err.code, "22P02", "{err:?}");
    assert!(err.message.contains("exceeds"), "{err:?}");

    let mut csv = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    csv.feed(&engine, b"\"");
    for _ in 0..17 {
        csv.feed(&engine, &mib);
        if csv.error.is_some() {
            break;
        }
    }
    let err = csv.error.as_ref().expect("oversized csv field must error");
    assert_eq!(err.code, "22P02", "{err:?}");
    assert!(err.message.contains("exceeds"), "{err:?}");

    let mut binary = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    let mut header = BINARY_HEADER.to_vec();
    header.extend_from_slice(&0i32.to_be_bytes());
    header.extend_from_slice(&i32::MAX.to_be_bytes());
    binary.feed(&engine, &header);
    let err = binary
        .error
        .as_ref()
        .expect("absurd binary header extension must error immediately");
    assert_eq!(err.code, "22P02", "{err:?}");
    assert!(err.message.contains("exceeds"), "{err:?}");
}

fn structured_payload(rng: &mut Rng, format: CopyFormat, rows: usize) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::new();
    if format == CopyFormat::Binary {
        out.extend_from_slice(BINARY_HEADER);
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());
    }
    for i in 0..rows {
        let ts = format!("2026-12-11 10:{:02}:{:02}", (i / 60) % 60, i % 60);
        let sym = ["AAPL", "MSFT", "GOOG"][i % 3];
        match format {
            CopyFormat::Text => {
                out.extend_from_slice(format!("{ts}\t{sym}\t{}.25\t{}\n", 100 + i, i).as_bytes());
            }
            CopyFormat::Csv => {
                if rng.chance(30) {
                    out.extend_from_slice(
                        format!("{ts},\"{sym}\",\"{}.25\",{}\r\n", 100 + i, i).as_bytes(),
                    );
                } else {
                    out.extend_from_slice(format!("{ts},{sym},{}.25,{}\n", 100 + i, i).as_bytes());
                }
            }
            CopyFormat::Binary => {
                let us: i64 = 850_298_400_000_000 + i as i64 * 1_000_000;
                out.extend_from_slice(&4i16.to_be_bytes());
                out.extend_from_slice(&8i32.to_be_bytes());
                out.extend_from_slice(&us.to_be_bytes());
                out.extend_from_slice(&(sym.len() as i32).to_be_bytes());
                out.extend_from_slice(sym.as_bytes());
                out.extend_from_slice(&8i32.to_be_bytes());
                out.extend_from_slice(&(100.0 + i as f64).to_be_bytes());
                out.extend_from_slice(&8i32.to_be_bytes());
                out.extend_from_slice(&(i as i64).to_be_bytes());
            }
        }
    }
    if format == CopyFormat::Binary {
        out.extend_from_slice(&(-1i16).to_be_bytes());
    }
    out
}

fn mutate(rng: &mut Rng, data: &mut Vec<u8>) {
    const ALPHABET: &[u8] = b"0123456789-:,\"\t\n\r\\N.xZ \xff\x00\xfe";
    let n = rng.below(6);
    for _ in 0..n {
        if data.is_empty() {
            data.push(ALPHABET[rng.below(ALPHABET.len())]);
            continue;
        }
        match rng.below(4) {
            0 => {
                let i = rng.below(data.len());
                data[i] = ALPHABET[rng.below(ALPHABET.len())];
            }
            1 => data.truncate(rng.below(data.len() + 1)),
            2 => {
                let i = rng.below(data.len());
                data.insert(i, ALPHABET[rng.below(ALPHABET.len())]);
            }
            _ => {
                let i = rng.below(data.len());
                data.remove(i);
            }
        }
    }
}

#[test]
fn fuzz_parsers_no_panic_and_counts_match() {
    let engine = fuzz_engine();
    let mut rng = Rng(0x8537_7B7B_1234_5678);
    let mut committed_total: i64 = 0;
    let specs = [
        ("COPY fuzz_t FROM STDIN", CopyFormat::Text),
        ("COPY fuzz_t FROM STDIN WITH (FORMAT csv)", CopyFormat::Csv),
        (
            "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
            CopyFormat::Binary,
        ),
        (
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv, HEADER true)",
            CopyFormat::Csv,
        ),
    ];
    let per_format = 6_000usize;
    for (spec_sql, format) in specs {
        for _ in 0..per_format {
            let mode = rng.below(3);
            let rows = rng.below(6);
            let mut payload = if mode == 0 {
                const ALPHABET: &[u8] = b"0123456789-:,\"\t\n\r\\N.xZ \xff\x00";
                (0..rng.below(160))
                    .map(|_| ALPHABET[rng.below(ALPHABET.len())])
                    .collect::<Vec<u8>>()
            } else {
                structured_payload(&mut rng, format, rows)
            };
            if mode == 2 {
                mutate(&mut rng, &mut payload);
            }
            let mut state = make_state(engine.clone(), spec_sql, 2);
            // Random chunk boundaries.
            let mut chunks: Vec<&[u8]> = Vec::new();
            let mut pos = 0usize;
            while pos < payload.len() {
                let take = (rng.below(17) + 1).min(payload.len() - pos);
                chunks.push(&payload[pos..pos + take]);
                pos += take;
            }
            if chunks.is_empty() {
                state.feed(&engine, &[]);
            }
            for c in chunks {
                state.feed(&engine, c);
            }
            let committed = state.finish(&engine);
            committed_total += committed as i64;
            assert_eq!(
                row_count(&engine, "fuzz_t"),
                committed_total,
                "row accounting drift after {spec_sql} payload={payload:?}"
            );
            if mode == 1 && state.error.is_none() {
                // Clean structured payloads under specs without a
                // HEADER expectation must land exactly.
                if !spec_sql.contains("HEADER") {
                    assert_eq!(committed, rows as u64, "clean {format:?} payload");
                }
            }
        }
    }
}

#[test]
fn fuzz_spec_parser_no_panic() {
    let mut rng = Rng(0xC0FF_EE12_3456_789A);
    const BASE: &str =
        "COPY fuzz_t (ts, sym) FROM STDIN WITH (FORMAT csv, HEADER true, DELIMITER ',', NULL '')";
    const ALPHABET: &[u8] = b"COPYFROMSTDINtogglecsvhex(),'=;\"\t\n\\WFALSEtrue0123456789-";
    for _ in 0..8_000 {
        let mut s = if rng.chance(50) {
            BASE.as_bytes().to_vec()
        } else {
            (0..rng.below(80))
                .map(|_| ALPHABET[rng.below(ALPHABET.len())])
                .collect::<Vec<u8>>()
        };
        if rng.chance(50) {
            mutate(&mut rng, &mut s);
        }
        let text = String::from_utf8_lossy(&s);
        let _ = parse_copy_spec(&text);
    }
    // Plus the seed mutations of BASE counted above >= 8000 cases.
}

#[test]
fn text_escapes_nulls_and_terminator() {
    let engine = fuzz_engine();
    let mut state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
    // \x41 = 'A', \101 octal = 'A'; PostgreSQL has no \u escape
    // in COPY text — `\u` is a literal `u` (probed on PG 18.7),
    // so \u0041 decodes to "u0041". \N is a null px.
    state.feed(
        &engine,
        b"2026-12-11 10:00:00\t\\x41\\101\\u0041\t\\N\t7\n2026-12-11 10:00:01\tMSFT\t2.5\t8\n\\.\n",
    );
    assert_eq!(state.finish(&engine), 2);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym, px, qty FROM fuzz_t ORDER BY ts");
    assert_eq!(
        rows,
        vec![
            vec![Some("AAu0041".into()), None, Some("7".into())],
            vec![Some("MSFT".into()), Some("2.5".into()), Some("8".into())],
        ]
    );
    // Phase 7d (Bug #15) + atomic COPY: a row after the `\.` EOF
    // marker is a protocol error (22P04) and the whole COPY is
    // discarded — zero of its rows land.
    let mut bad = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
    bad.feed(
        &engine,
        b"2026-12-11 10:00:02\tGOOG\t3.5\t9\n\\.\n2026-12-11 10:00:03\tIBM\t4.5\t10\n",
    );
    assert_eq!(bad.finish(&engine), 0);
    let err = bad.error.as_ref().expect("after-EOF error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert!(err.message.contains("after EOF"), "{err:?}");
    assert_eq!(row_count(&engine, "fuzz_t"), 2);
}

#[test]
fn text_decoder_escape_classes_match_postgres() {
    // Every escape class PostgreSQL 18.7 accepts in COPY text
    // (probed on the oracle), plus #217's regression input: a
    // backslash followed by a literal TAB (the old encoder's
    // output) must decode to a TAB inside the field, not split
    // the field there.
    let engine = fuzz_engine();
    let mut state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
    state.feed(
        &engine,
        b"2026-12-11 10:00:00\t\\b\\f\\n\\r\\t\\v\\\\\t1.5\t1\n\
              2026-12-11 10:00:01\t\\x41\\x4\\101\\07\t2.5\t2\n\
              2026-12-11 10:00:02\t\\xZZ\t3.5\t3\n\
              2026-12-11 10:00:03\t\\q\\8\\9\\'\\\"\t4.5\t4\n\
              2026-12-11 10:00:04\ta\\\tb\t5.5\t5\n\
              2026-12-11 10:00:05\t\\\\N\t6.5\t6\n\
              2026-12-11 10:00:06\ta\\\\\t7.5\t7\n\\.\n",
    );
    assert_eq!(state.finish(&engine), 7);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY qty");
    let syms: Vec<Option<String>> = rows.into_iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        syms,
        vec![
            Some("\u{8}\u{c}\n\r\t\u{b}\\".to_string()),
            Some("A\u{4}A\u{7}".to_string()),
            Some("xZZ".to_string()),
            Some("q89'\"".to_string()),
            Some("a\tb".to_string()),
            Some("\\N".to_string()),
            Some("a\\".to_string()),
        ]
    );
}

#[test]
fn text_decoder_escaped_custom_delimiter() {
    // With DELIMITER '|', `\|` is field content (never a split),
    // including at the very end of a field.
    let engine = fuzz_engine();
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT text, DELIMITER '|')",
        100,
    );
    state.feed(
        &engine,
        b"2026-12-11 10:10:00|a\\|b|1.5|1\n\
              2026-12-11 10:10:01|end\\||2.5|2\n\
              2026-12-11 10:10:02|a\\tb\\|c|3.5|3\n\\.\n",
    );
    assert_eq!(state.finish(&engine), 3);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY qty");
    let syms: Vec<Option<String>> = rows.into_iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        syms,
        vec![
            Some("a|b".to_string()),
            Some("end|".to_string()),
            Some("a\tb|c".to_string()),
        ]
    );
}

#[test]
fn text_continuation_line_and_embedded_dot_marker() {
    // PostgreSQL: a backslash before the LF escapes it, joining
    // the next physical line into one logical line whose field
    // contains the LF. Split across feed chunks to exercise the
    // buffered path too.
    let engine = fuzz_engine();
    let mut state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
    state.feed(&engine, b"2026-12-11 10:20:00\ta\\\n");
    state.feed(&engine, b"b\t1.5\t1\n\\.\n");
    assert_eq!(state.finish(&engine), 1);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym FROM fuzz_t");
    assert_eq!(rows, vec![vec![Some("a\nb".to_string())]]);

    // An embedded `\.` is a protocol error (22P04), as in
    // PostgreSQL, and the whole COPY is discarded. `\\.` (an
    // escaped backslash before a dot) is ordinary content.
    let mut bad = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
    bad.feed(&engine, b"2026-12-11 10:20:01\ta\\.b\t1.5\t2\n\\.\n");
    assert_eq!(bad.finish(&engine), 0);
    let err = bad.error.as_ref().expect("embedded-marker error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert!(
        err.message.contains("end-of-copy marker is not alone"),
        "{err:?}"
    );
    assert_eq!(row_count(&engine, "fuzz_t"), 1);

    let mut ok = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
    ok.feed(&engine, b"2026-12-11 10:20:02\t\\\\.\t1.5\t3\n\\.\n");
    assert_eq!(ok.finish(&engine), 1);
    assert!(ok.error.is_none(), "{:?}", ok.error);
    let rows = text_rows(&engine, "SELECT sym FROM fuzz_t WHERE qty = 3");
    assert_eq!(rows, vec![vec![Some("\\.".to_string())]]);
}

#[test]
fn csv_backslash_dot_is_data() {
    // PG 18.7 CSV has no server-side `\.` EOF marker (round-2 review,
    // blockers B1-B3): a lone `\.` line is ordinary CSV data -- stored
    // for TEXT, a type error for INT -- in raw CopyData, in `\copy`
    // file loads and when it is the last line. (psql strips `\.` itself
    // for COPY FROM STDIN scripts, so those keep working unchanged.)
    let engine = fuzz_engine();
    engine
        .execute("CREATE TABLE dot_t (s TEXT)")
        .expect("create dot_t");
    engine
        .execute("CREATE TABLE doti_t (a INT)")
        .expect("create doti_t");

    // Lone `\.` between rows (and as the last line, split across
    // chunks) is stored as the two-character value.
    let mut state = make_state(
        engine.clone(),
        "COPY dot_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    state.feed(&engine, b"a\n\\");
    state.feed(&engine, b".\nb\n\\.\n");
    assert_eq!(state.finish(&engine), 4);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT s FROM dot_t");
    let vals: Vec<Option<String>> = rows.into_iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        vals,
        vec![
            Some("a".to_string()),
            Some("\\.".to_string()),
            Some("b".to_string()),
            Some("\\.".to_string()),
        ]
    );

    // CRLF form is data too.
    let mut state = make_state(
        engine.clone(),
        "COPY dot_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    state.feed(&engine, b"x\r\n\\.\r\n");
    assert_eq!(state.finish(&engine), 2);
    assert!(state.error.is_none(), "{:?}", state.error);

    // INT column: `\.` is a value error (22P02) and the whole COPY
    // is discarded -- rows after it do not rescue it (atomicity).
    let mut state = make_state(
        engine.clone(),
        "COPY doti_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    state.feed(&engine, b"1\n\\.\n2\n");
    assert_eq!(state.finish(&engine), 0);
    let err = state.error.as_ref().expect("dot-as-int error");
    assert_eq!(err.code, "22P02", "{err:?}");
    assert_eq!(row_count(&engine, "doti_t"), 0);

    // Quoted `"\."`, a `\.` field inside a wider row, and `\\.`
    // are ordinary CSV data as well.
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    state.feed(
        &engine,
        b"2026-12-11 10:01:00,\"\\.\",1.5,4\n2026-12-11 10:01:01,\\.,1.5,5\n2026-12-11 10:01:02,\\\\.,1.5,6\n",
    );
    assert_eq!(state.finish(&engine), 3);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY qty");
    let syms: Vec<Option<String>> = rows.into_iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        syms,
        vec![
            Some("\\.".to_string()),
            Some("\\.".to_string()),
            Some("\\\\.".to_string()),
        ]
    );

    // HEADER match: a lone `\.` first line is a (wrong) header
    // line, not EOF -- PG 18.7 compares it as a field name. After a
    // good header, `\.` is a stored row.
    let engine2 = fuzz_engine();
    engine2
        .execute("CREATE TABLE dot_t (s TEXT)")
        .expect("create dot_t 2");
    let mut state = make_state(
        engine2.clone(),
        "COPY dot_t FROM STDIN WITH (FORMAT csv, HEADER match)",
        100,
    );
    state.feed(&engine2, b"\\.\n");
    assert_eq!(state.finish(&engine2), 0);
    let err = state.error.as_ref().expect("header mismatch error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert!(err.message.contains("header line"), "{err:?}");

    let mut state = make_state(
        engine2.clone(),
        "COPY dot_t FROM STDIN WITH (FORMAT csv, HEADER match)",
        100,
    );
    state.feed(&engine2, b"s\n\\.\n");
    assert_eq!(state.finish(&engine2), 1);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine2, "SELECT s FROM dot_t");
    assert_eq!(rows, vec![vec![Some("\\.".to_string())]]);
}

#[test]
fn text_encoder_matches_postgres_escape_table() {
    // PG 18.7: \b \f \n \r \t \v \\ and \<delim> are escaped;
    // every other ASCII control (and DEL) is emitted raw.
    let value = "\u{8}\t\n\u{b}\u{c}\r\\\u{1}\u{7f}|";
    let mut s = String::new();
    escape_text_value(&mut s, value, '\t');
    assert_eq!(s, "\\b\\t\\n\\v\\f\\r\\\\\u{1}\u{7f}|");
    let mut b = Vec::new();
    escape_text_bytes(&mut b, value, '\t');
    assert_eq!(b, s.as_bytes());
    let mut s = String::new();
    escape_text_value(&mut s, value, '|');
    assert_eq!(s, "\\b\\t\\n\\v\\f\\r\\\\\u{1}\u{7f}\\|");
    let mut b = Vec::new();
    escape_text_bytes(&mut b, value, '|');
    assert_eq!(b, s.as_bytes());
    for c in (1u8..32).chain([127]) {
        if matches!(c, 8..=13) {
            continue;
        }
        let ch = char::from(c);
        let mut s = String::new();
        escape_text_value(&mut s, &ch.to_string(), '\t');
        assert_eq!(s, ch.to_string(), "control {c} must be raw");
    }
}

#[test]
fn csv_quoting_header_and_crlf_split_chunks() {
    let engine = fuzz_engine();
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv, HEADER true)",
        100,
    );
    // Header, then a quoted symbol containing a doubled quote and a
    // comma, CRLF line endings, split inside the quoted field.
    let payload: &[u8] = b"ts,sym,px,qty\r\n2026-12-11 10:00:00,\"A\"\"B,C\",1.5,3\r\n2026-12-11 10:00:01,MSFT,,4\r\n";
    let cut = payload.iter().position(|b| *b == b'"').unwrap() + 2;
    state.feed(&engine, &payload[..cut]);
    state.feed(&engine, &payload[cut..]);
    assert_eq!(state.finish(&engine), 2);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym, px, qty FROM fuzz_t ORDER BY ts");
    assert_eq!(rows[0][0], Some("A\"B,C".into()));
    assert_eq!(rows[0][2], Some("3".into()));
    // Unquoted empty px is NULL (CSV default null string is empty).
    assert_eq!(rows[1][1], None);
}

/// Durability-audit incidental finding ("CSV COPY rejects
/// timestamp fields containing a space"): raw CSV rows with an
/// unquoted space-containing timestamp load fine — the audit
/// probe had sent psycopg `write_row` bytes, which are always
/// TEXT-format (tab-delimited), under `FORMAT csv`. PostgreSQL
/// rejects those bytes by converting the single field to the
/// first column's type (invalid timestamp), attaching the
/// offending line as CONTEXT; ours now does the same (conversion
/// of supplied fields precedes the count check), so the error
/// shows the tab-delimited line instead of a bare, misleading
/// "missing data for column".
#[test]
fn csv_space_timestamp_loads_and_count_error_carries_line_context() {
    let engine = fuzz_engine();
    // Raw CSV, unquoted space-containing timestamps, no column list.
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    state.feed(
        &engine,
        b"2026-12-12 10:00:00,C,1.5,7\n2026-12-12 10:00:01,D,2.5,8\n",
    );
    assert_eq!(state.finish(&engine), 2);
    assert!(state.error.is_none(), "{:?}", state.error);
    assert_eq!(row_count(&engine, "fuzz_t"), 2);
    // Raw CSV with an explicit column list in a different order.
    let mut listed = make_state(
        engine.clone(),
        "COPY fuzz_t (qty, px, sym, ts) FROM STDIN WITH (FORMAT csv)",
        100,
    );
    listed.feed(&engine, b"9,3.5,E,2026-12-12 10:00:02\n");
    assert_eq!(listed.finish(&engine), 1);
    assert!(listed.error.is_none(), "{:?}", listed.error);
    assert_eq!(row_count(&engine, "fuzz_t"), 3);

    // The audit probe shape: TEXT-format (tab-delimited) bytes
    // under FORMAT csv parse as one field. PostgreSQL converts
    // that field to the first column's type and fails there
    // (22007 invalid timestamp), not with a count error; the
    // error must carry the offending line as CONTEXT.
    let mut bad = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    bad.feed(&engine, b"2026-12-12 10:00:03\tC\t1.5\t7\n");
    assert_eq!(bad.finish(&engine), 0);
    let err = bad.error.as_ref().expect("conversion error");
    assert_eq!(err.code, "22007", "{err:?}");
    assert!(err.message.contains("column \"ts\""), "{err:?}");
    assert!(err.message.contains("timestamp"), "{err:?}");
    let context = err.where_context.as_deref().unwrap_or("");
    assert!(
        context.contains("COPY fuzz_t, line 1, column ts: "),
        "context: {context:?}"
    );
    assert!(
        context.contains("2026-12-12 10:00:03\tC\t1.5\t7"),
        "context must show the tab-delimited line: {context:?}"
    );
    // The failed COPY landed nothing.
    assert_eq!(row_count(&engine, "fuzz_t"), 3);
}

/// #603: COPY text and COPY csv into a plain `TIMESTAMP` column
/// store the wall clock as written -- the zone offset in the
/// field is ignored (PostgreSQL), exactly like the SQL literal
/// and cast paths, so the same text stores the same value.
#[test]
fn copy_text_and_csv_timestamp_offset_ignored() {
    let engine = fuzz_engine();
    let mut text_state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
    text_state.feed(
        &engine,
        b"2024-01-15 12:00:00+05:30\tA\t1.5\t7\n2024-01-15 12:00:00\tB\t2.5\t8\n",
    );
    assert_eq!(text_state.finish(&engine), 2);
    assert!(text_state.error.is_none(), "{:?}", text_state.error);
    let mut csv_state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    csv_state.feed(
        &engine,
        b"2024-01-15 00:30:00+05:30,C,3.5,9\n2024-01-15 12:00:00-05,D,4.5,10\n",
    );
    assert_eq!(csv_state.finish(&engine), 2);
    assert!(csv_state.error.is_none(), "{:?}", csv_state.error);
    let rows = text_rows(&engine, "SELECT ts FROM fuzz_t ORDER BY qty");
    let got: Vec<Option<&str>> = rows.iter().map(|r| r[0].as_deref()).collect();
    assert_eq!(
        got,
        vec![
            Some("2024-01-15 12:00:00"),
            Some("2024-01-15 12:00:00"),
            Some("2024-01-15 00:30:00"),
            Some("2024-01-15 12:00:00"),
        ]
    );
}

/// PostgreSQL CSV quote handling (oracle-probed): a quote char
/// anywhere in a field toggles quoted mode. Mid-field quotes are
/// removed (`a"b"c` -> `abc`, `a""b` -> `ab`), a quoted field's
/// doubled quote is a literal (`"a""b"` -> `a"b` under the
/// default escape), text after a closing quote appends and a
/// later quote reopens (`"ab"cd"ef"` -> `abcdef`), and a lone
/// mid-field quote leaves the field unterminated (22P04).
#[test]
fn csv_quote_toggles_mid_field_like_postgres() {
    let engine = fuzz_engine();
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    state.feed(
            &engine,
            b"2026-12-11 10:00:00,a\"b\"c,1.5,3\n2026-12-11 10:00:01,a\"\"b,1.5,3\n2026-12-11 10:00:02,\"a\"\"b\",1.5,3\n2026-12-11 10:00:03,\"ab\"cd\"ef\",1.5,3\n",
        );
    assert_eq!(state.finish(&engine), 4);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY ts");
    let syms: Vec<Option<String>> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        syms,
        vec![
            Some("abc".to_string()),
            Some("ab".to_string()),
            Some("a\"b".to_string()),
            Some("abcdef".to_string()),
        ]
    );

    // Lone mid-field quote: unterminated (22P04), nothing lands.
    let mut bad = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    bad.feed(&engine, b"2026-12-11 10:00:04,a\"b,1.5,3\n");
    assert_eq!(bad.finish(&engine), 0);
    let err = bad.error.as_ref().expect("unterminated must error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert!(
        err.message.contains("unterminated CSV quoted field"),
        "{err:?}"
    );
    assert_eq!(row_count(&engine, "fuzz_t"), 4);
}

/// With a distinct ESCAPE char, PostgreSQL only treats escape as
/// special before the quote or itself: `""` inside quotes closes
/// and reopens (`"a""b"` -> `ab`), `\"` -> `"`, `\q` stays `\q`.
#[test]
fn csv_escape_distinct_char_matches_postgres() {
    let engine = fuzz_engine();
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv, ESCAPE '\\')",
        100,
    );
    state.feed(
            &engine,
            b"2026-12-11 10:00:00,\"a\"\"b\",1.5,3\n2026-12-11 10:00:01,\"a\\\"b\",1.5,3\n2026-12-11 10:00:02,\"a\\qb\",1.5,3\n",
        );
    assert_eq!(state.finish(&engine), 3);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY ts");
    let syms: Vec<Option<String>> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        syms,
        vec![
            Some("ab".to_string()),
            Some("a\"b".to_string()),
            Some("a\\qb".to_string()),
        ]
    );
}

/// CSV COPY TO encoder, byte-exact against PostgreSQL 18.7
/// (oracle-probed): with ESCAPE != QUOTE, both the quote char and
/// the escape char are prefixed with ESCAPE inside a quoted field
/// (`a'b,c` -> `'a\'b,c'`, `a\b,c` -> `'a\\b,c'`); with the default
/// ESCAPE == QUOTE this is quote doubling. An empty value is
/// quoted only when the NULL string is empty (with `NULL '<N>'`
/// it dumps as a bare empty field), and a value equal to the
/// NULL string is quoted. Spaces never trigger quoting, and a
/// lone escape char never triggers quoting either.
#[test]
fn csv_encoder_escape_rules_match_postgres() {
    let cases: &[(&str, Option<&str>, &str)] = &[
        // QUOTE ''', ESCAPE '\', NULL '<N>'
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
            Some("a'b,c"),
            "'a\\'b,c'\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
            Some("a\\b,c"),
            "'a\\\\b,c'\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
            Some("a\\'b"),
            "'a\\\\\\'b'\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
            Some(""),
            "\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
            Some("<N>"),
            "'<N>'\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
            None,
            "<N>\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
            Some("a\\qb"),
            "a\\qb\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
            Some("a\nb"),
            "'a\nb'\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
            Some("  pad  "),
            "  pad  \n",
        ),
        // ESCAPE '!' with QUOTE '''': the bang escapes both.
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '!')",
            Some("a!'b"),
            "'a!!!'b'\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '!')",
            Some("a'b"),
            "'a!'b'\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '!')",
            Some("a!b"),
            "a!b\n",
        ),
        // QUOTE '%', ESCAPE '\'.
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '%', ESCAPE '\\')",
            Some("a%b"),
            "%a\\%b%\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '%', ESCAPE '\\')",
            Some("a\\b,c"),
            "%a\\\\b,c%\n",
        ),
        // Defaults: ESCAPE == QUOTE == '"', NULL ''.
        (
            "COPY t TO STDOUT WITH (FORMAT csv)",
            Some("a\"b"),
            "\"a\"\"b\"\n",
        ),
        ("COPY t TO STDOUT WITH (FORMAT csv)", Some(""), "\"\"\n"),
        ("COPY t TO STDOUT WITH (FORMAT csv)", Some("\\\\"), "\\\\\n"),
        ("COPY t TO STDOUT WITH (FORMAT csv)", None, "\n"),
        // QUOTE '''' only: escape defaults to \'', so it doubles.
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''')",
            Some("a'b"),
            "'a''b'\n",
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''')",
            Some("a\\'b"),
            "'a\\''b'\n",
        ),
    ];
    for (sql, value, expected) in cases {
        let spec = parse_copy_spec(sql).unwrap_or_else(|e| panic!("{sql}: {}", e.message));
        let row = [match value {
            Some(v) => Value::Text((*v).to_string()),
            None => Value::Null,
        }];
        let mut out = String::new();
        encode_csv_row(&spec, &[], &row, &mut out);
        assert_eq!(out, *expected, "sql={sql} value={value:?}");
    }
    // CSV delimiter equal to the quote char is rejected (22023).
    for sql in [
        "COPY t TO STDOUT WITH (FORMAT csv, DELIMITER '\"')",
        "COPY t TO STDOUT WITH (FORMAT csv, QUOTE ',', ESCAPE '\\')",
        "COPY t FROM STDIN WITH (FORMAT csv, DELIMITER ';', QUOTE ';')",
    ] {
        let err = parse_copy_spec(sql).expect_err("quote == delimiter must be rejected");
        assert_eq!(err.code, "22023", "{sql}: {err:?}");
    }
}

/// The encoder's distinct-escape output above must read back
/// through our own decoder to the original values (the decoder
/// was already PG-correct; this pins both directions together),
/// including an escape char immediately before the quote char.
#[test]
fn csv_escape_encoder_output_round_trips_through_decoder() {
    let engine = fuzz_engine();
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
        100,
    );
    state.feed(
            &engine,
            b"2026-12-11 10:00:00,'a\\\\\\'b',1.5,3\n2026-12-11 10:00:01,'a\\\\b,c',1.5,3\n2026-12-11 10:00:02,,1.5,3\n2026-12-11 10:00:03,'<N>',1.5,3\n2026-12-11 10:00:04,<N>,1.5,3\n",
        );
    assert_eq!(state.finish(&engine), 5);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY ts");
    let syms: Vec<Option<String>> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        syms,
        vec![
            Some("a\\'b".to_string()),
            Some("a\\b,c".to_string()),
            Some(String::new()),
            Some("<N>".to_string()),
            None,
        ]
    );
}

/// PostgreSQL encodes the COPY header line with the row format:
/// under CSV a column named `a,b` dumps as `"a,b"` and a name
/// containing the quote char is escaped, never text-escaped.
#[test]
fn csv_header_line_uses_csv_encoding() {
    let mk = |name: &str| ColumnDef {
        name: name.to_string(),
        ty: ColumnType::Symbol,
        id: 0,
        default: None,
        typmod: -1,
    };
    let defs = vec![mk("a,b"), mk("c'd"), mk("plain")];
    let spec =
        parse_copy_spec("COPY t TO STDOUT WITH (FORMAT csv, HEADER true, QUOTE '''', ESCAPE '\\')")
            .expect("spec");
    assert_eq!(encode_header_line(&spec, &defs), "'a,b','c\\'d',plain\n");
    let spec = parse_copy_spec("COPY t TO STDOUT WITH (FORMAT csv, HEADER true)").expect("spec");
    assert_eq!(encode_header_line(&spec, &defs), "\"a,b\",c'd,plain\n");
    let spec = parse_copy_spec("COPY t TO STDOUT WITH (FORMAT text, HEADER true)").expect("spec");
    assert_eq!(encode_header_line(&spec, &defs), "a,b\tc'd\tplain\n");
}

/// Structural COPY errors are 22P04 in PostgreSQL (missing data,
/// extra data), and supplied fields are converted before the
/// count check: a short row whose supplied prefix converts
/// cleanly reports the missing column.
#[test]
fn csv_count_errors_are_22p04_after_prefix_conversion() {
    let engine = fuzz_engine();
    let mut short = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    short.feed(&engine, b"2026-12-11 10:00:00,AAPL\n");
    assert_eq!(short.finish(&engine), 0);
    let err = short.error.as_ref().expect("short row must error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert!(
        err.message.contains("missing data for column \"px\""),
        "{err:?}"
    );

    let mut long = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    long.feed(&engine, b"2026-12-11 10:00:00,AAPL,1.5,3,EXTRA\n");
    assert_eq!(long.finish(&engine), 0);
    let err = long.error.as_ref().expect("long row must error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert!(
        err.message
            .contains("extra data after last expected column"),
        "{err:?}"
    );
    assert_eq!(row_count(&engine, "fuzz_t"), 0);
}

/// PostgreSQL CSV requires one consistent row-terminator style
/// per COPY (oracle-probed): LF then CRLF is "unquoted carriage
/// return found in data", CRLF then LF is "unquoted newline
/// found in data" (both 22P04), including a CRLF split across
/// chunks. A consistent style (LF, CRLF or CR) loads fine.
#[test]
fn csv_mixed_eol_styles_are_rejected_like_postgres() {
    let engine = fuzz_engine();
    let mut mixed = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    mixed.feed(
        &engine,
        b"2026-12-11 10:00:00,A,1.5,3\n2026-12-11 10:00:01,B,1.5,3\r\n",
    );
    assert_eq!(mixed.finish(&engine), 0);
    let err = mixed.error.as_ref().expect("mixed EOL must error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert!(
        err.message
            .contains("unquoted carriage return found in data"),
        "{err:?}"
    );
    assert_eq!(row_count(&engine, "fuzz_t"), 0);

    // CRLF split across chunks, then a bare LF: unquoted newline.
    let mut split = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    split.feed(&engine, b"2026-12-11 10:00:02,C,1.5,3\r");
    split.feed(&engine, b"\n2026-12-11 10:00:03,D,1.5,3\n");
    assert_eq!(split.finish(&engine), 0);
    let err = split.error.as_ref().expect("mixed EOL must error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert!(
        err.message.contains("unquoted newline found in data"),
        "{err:?}"
    );
    assert_eq!(row_count(&engine, "fuzz_t"), 0);

    // Consistent CRLF loads.
    let mut ok = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    ok.feed(
        &engine,
        b"2026-12-11 10:00:04,E,1.5,3\r\n2026-12-11 10:00:05,F,1.5,3\r\n",
    );
    assert_eq!(ok.finish(&engine), 2);
    assert!(ok.error.is_none(), "{:?}", ok.error);
}

/// F2 (durability audit): a standalone COPY whose DEFERRED live
/// fsync fails has already published its rows and fsynced the
/// journal COMMIT + segments, so the outcome is decided
/// COMMITTED (a crash redoes the merge from the journal). The
/// copy must report success (committed-and-acked) with writes
/// banned until restart — previously it returned a client error
/// while the rows survived in-process and after restart.
#[test]
fn standalone_copy_deferred_sync_failure_reports_committed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(crate::Engine::open(dir.path()).expect("disk engine"));
    engine
        .execute("CREATE TABLE c_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    // Seed one row so the COPY merges into an existing partition
    // (Segment placement, deferred live sync) on this thread.
    engine
        .execute("INSERT INTO c_t VALUES ('2026-12-11 09:00:00', 'IBM', 0.5, 1)")
        .expect("seed");
    // Chunk size 1: rows land in segment files during feed
    // (before the fault is armed); finish() then only commits.
    let mut state = make_state(engine.clone(), "COPY c_t FROM STDIN", 1);
    state.feed(
        &engine,
        b"2026-12-11 10:00:00\tAAPL\t1.5\t3\n2026-12-11 10:00:01\tMSFT\t2.5\t4\n",
    );
    assert!(state.error.is_none(), "{:?}", state.error);
    crate::partition::set_deferred_sync_fault(true);
    let committed = state.finish(&engine);
    crate::partition::set_deferred_sync_fault(false);
    assert!(
        state.error.is_none(),
        "deferred-sync failure must not error the client: {:?}",
        state.error
    );
    assert_eq!(committed, 2, "COPY must ack as committed");
    assert_eq!(row_count(&engine, "c_t"), 3, "rows visible exactly once");
    // Writes are banned until a restart reconciles the journal.
    let after = engine.execute("INSERT INTO c_t VALUES ('2026-12-11 11:00:00', 'GE', 9.5, 1)");
    assert!(
        after.is_err(),
        "writes must be banned after deferred-sync failure"
    );
    // The journal COMMIT is retained on disk for recovery redo
    // (not discarded): exactly one copy-<txid> journal remains.
    let txdir = dir.path().join(".tx");
    let journals: Vec<String> = std::fs::read_dir(&txdir)
        .expect(".tx dir")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("copy-"))
        .collect();
    assert_eq!(journals.len(), 1, "journal must be retained: {journals:?}");
    // Restart: recovery redoes/reconciles from the journal; the
    // acked rows are present exactly once and writes work again.
    drop(state);
    drop(engine);
    let reopened = Arc::new(crate::Engine::open(dir.path()).expect("reopen"));
    assert_eq!(row_count(&reopened, "c_t"), 3, "rows durable exactly once");
    reopened
        .execute("INSERT INTO c_t VALUES ('2026-12-11 11:00:00', 'GE', 9.5, 1)")
        .expect("writes allowed again after restart");
    assert_eq!(row_count(&reopened, "c_t"), 4);
}

/// The other half of the deferred-sync finding: after a
/// successful commit sync the journal discard's result must not
/// be ignored. `CopyJournal::discard` dir-syncs strictly and
/// propagates a failure (the exec success path then bans writes
/// while keeping the committed outcome, since a resurrected
/// journal redoes the same merge idempotently).
#[test]
fn copy_journal_discard_propagates_dir_sync_failure() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut journal =
        crate::sql::tx::CopyJournal::create(dir.path(), 424242, "c_t", 1).expect("journal create");
    journal.commit("c_t", 1, &[]).expect("journal commit");
    crate::partition::set_sync_dir_fault(true);
    let discarded = journal.discard();
    crate::partition::set_sync_dir_fault(false);
    assert!(
        discarded.is_err(),
        "discard must propagate the dir-sync failure, not ignore it"
    );
}

#[test]
fn csv_defaults_apply_per_option_not_only_when_all_are_absent() {
    // PostgreSQL's CSV defaults are applied to each option the client
    // did not give. Setting NULL alone must NOT leave the text-format
    // TAB delimiter, and setting DELIMITER alone must NOT leave the
    // text-format `\N` null string (the CSV NULL-only delimiter default; see <https://tsdb.esuyo.com/docs/write/copy/>).
    let spec = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT csv, NULL 'x')").unwrap();
    assert_eq!(spec.delimiter, ",");
    assert_eq!(spec.null_str, "x");
    assert_eq!(spec.quote, b'"');
    assert_eq!(spec.escape, Some(b'"'));

    let spec = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT csv, DELIMITER '|')").unwrap();
    assert_eq!(spec.delimiter, "|");
    assert_eq!(spec.null_str, "");
    assert_eq!(spec.escape, Some(b'"'));

    // Options given before FORMAT csv get the same treatment.
    let spec = parse_copy_spec("COPY t FROM STDIN WITH (NULL 'x', FORMAT csv)").unwrap();
    assert_eq!(spec.delimiter, ",");
    assert_eq!(spec.null_str, "x");

    // An explicit empty ESCAPE is rejected, as in PostgreSQL
    // (0A000); escaping cannot be disabled that way.
    let err = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT csv, ESCAPE '')")
        .expect_err("empty ESCAPE must be rejected");
    assert_eq!(err.code, "0A000");
    assert!(err.message.contains("single one-byte"), "{}", err.message);

    // Explicit values, including the text defaults, are never
    // overwritten by CSV defaults.
    let spec = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT csv, NULL '')").unwrap();
    assert_eq!(spec.null_str, "");
    let spec = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT text, NULL 'x')").unwrap();
    assert_eq!(spec.delimiter, "\t");
    assert_eq!(spec.null_str, "x");

    // End to end: a comma-separated row with the custom NULL spelling
    // lands two fields (the old code saw one TAB-delimited field).
    let engine = fuzz_engine();
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv, NULL 'x')",
        100,
    );
    state.feed(
        &engine,
        b"2026-12-11 10:00:00,MSFT,x,3\n2026-12-11 10:00:01,AAPL,1.5,4\n",
    );
    assert_eq!(state.finish(&engine), 2);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym, px FROM fuzz_t ORDER BY ts");
    assert_eq!(rows[0], vec![Some("MSFT".into()), None]);
    assert_eq!(rows[1], vec![Some("AAPL".into()), Some("1.5".into())]);
}

#[test]
fn bad_copy_rows_report_line_and_column() {
    let engine = fuzz_engine();
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
        100,
    );
    state.feed(
        &engine,
        b"2026-12-11 10:00:00,AAPL,1.5,3\n2026-12-11 10:00:01,MSFT,not-a-number,4\n",
    );
    assert_eq!(state.finish(&engine), 0);
    let err = state.error.as_ref().expect("bad double must error");
    assert!(err.message.contains("line 2"), "{err:?}");
    assert!(err.message.contains("column \"px\""), "{err:?}");
    assert_eq!(err.column.as_deref(), Some("px"));

    // A missing field names the first absent column and its line;
    // HEADER lines are counted as physical lines too.
    let engine = fuzz_engine();
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT csv, HEADER true)",
        100,
    );
    state.feed(
        &engine,
        b"ts,sym,px,qty\n2026-12-11 10:00:00,AAPL,1.5,3\n2026-12-11 10:00:01,MSFT,2.5\n",
    );
    assert_eq!(state.finish(&engine), 0);
    let err = state.error.as_ref().expect("short row must error");
    assert!(err.message.contains("line 3"), "{err:?}");
    assert!(err.message.contains("column \"qty\""), "{err:?}");
}

#[test]
fn binary_widths_and_truncation() {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE bin_t (ts TIMESTAMP, flag BOOLEAN, qty LONG, px DOUBLE)")
        .expect("create");
    let mut state = make_state(
        engine.clone(),
        "COPY bin_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    let us: i64 = 850_298_400_000_000;
    let mut p: Vec<u8> = Vec::new();
    p.extend_from_slice(BINARY_HEADER);
    p.extend_from_slice(&0i32.to_be_bytes());
    p.extend_from_slice(&0i32.to_be_bytes());
    // qty as i16, px as f32
    p.extend_from_slice(&4i16.to_be_bytes());
    p.extend_from_slice(&8i32.to_be_bytes());
    p.extend_from_slice(&us.to_be_bytes());
    p.extend_from_slice(&1i32.to_be_bytes());
    p.push(1);
    p.extend_from_slice(&2i32.to_be_bytes());
    p.extend_from_slice(&(-7i16).to_be_bytes());
    p.extend_from_slice(&4i32.to_be_bytes());
    p.extend_from_slice(&(1.5f32).to_be_bytes());
    // qty as i32, px NULL
    p.extend_from_slice(&4i16.to_be_bytes());
    p.extend_from_slice(&8i32.to_be_bytes());
    p.extend_from_slice(&(us + 1_000_000).to_be_bytes());
    p.extend_from_slice(&1i32.to_be_bytes());
    p.push(0);
    p.extend_from_slice(&4i32.to_be_bytes());
    p.extend_from_slice(&123_456i32.to_be_bytes());
    p.extend_from_slice(&(-1i32).to_be_bytes());
    p.extend_from_slice(&(-1i16).to_be_bytes());
    state.feed(&engine, &p);
    assert_eq!(state.finish(&engine), 2);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT flag, qty, px FROM bin_t ORDER BY ts");
    assert_eq!(
        rows[0],
        vec![Some("t".into()), Some("-7".into()), Some("1.5".into())]
    );
    assert_eq!(rows[1][0], Some("f".into()));
    assert_eq!(rows[1][1], Some("123456".into()));
    assert_eq!(rows[1][2], None);

    // Truncated second row: atomic COPY discards the whole load,
    // including the complete first row.
    let mut bad = make_state(
        engine.clone(),
        "COPY bin_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    bad.feed(&engine, &p[..p.len() - 5]);
    assert_eq!(bad.finish(&engine), 0);
    assert!(bad.error.is_some());
    assert_eq!(row_count(&engine, "bin_t"), 2);
}

/// One binary row (ts, sym, px, qty) for the EOF-marker tests.
fn binary_row(us: i64, sym: &str, px: f64, qty: i64) -> Vec<u8> {
    let mut p = Vec::new();
    p.extend_from_slice(&4i16.to_be_bytes());
    p.extend_from_slice(&8i32.to_be_bytes());
    p.extend_from_slice(&us.to_be_bytes());
    p.extend_from_slice(&(sym.len() as i32).to_be_bytes());
    p.extend_from_slice(sym.as_bytes());
    p.extend_from_slice(&8i32.to_be_bytes());
    p.extend_from_slice(&px.to_be_bytes());
    p.extend_from_slice(&8i32.to_be_bytes());
    p.extend_from_slice(&qty.to_be_bytes());
    p
}

fn binary_stream(rows: &[(i64, &str, f64, i64)], trailer: bool) -> Vec<u8> {
    let mut p = Vec::new();
    p.extend_from_slice(BINARY_HEADER);
    p.extend_from_slice(&0i32.to_be_bytes());
    p.extend_from_slice(&0i32.to_be_bytes());
    for r in rows {
        p.extend_from_slice(&binary_row(r.0, r.1, r.2, r.3));
    }
    if trailer {
        p.extend_from_slice(&(-1i16).to_be_bytes());
    }
    p
}

#[test]
fn binary_old_spelling_loads() {
    // #604: `COPY ... FROM STDIN BINARY` (and the WITH form) select
    // the binary format, as pgx's CopyFrom sends; the payload then
    // loads exactly like the `(FORMAT binary)` spelling.
    let engine = fuzz_engine();
    let us = 850_298_400_000_000i64;
    for (i, sql) in [
        "COPY fuzz_t FROM STDIN BINARY",
        "COPY fuzz_t FROM STDIN WITH BINARY",
    ]
    .iter()
    .enumerate()
    {
        let mut state = make_state(engine.clone(), sql, 100);
        let payload = binary_stream(&[(us + (i as i64 + 1) * 1_000_000, "AAPL", 1.5, 3)], true);
        state.feed(&engine, &payload);
        assert_eq!(state.finish(&engine), 1, "{sql}");
        assert!(state.error.is_none(), "{sql}: {:?}", state.error);
    }
    assert_eq!(row_count(&engine, "fuzz_t"), 2);
}

#[test]
fn binary_data_after_trailer_is_protocol_error() {
    let engine = fuzz_engine();
    let us = 850_298_400_000_000i64;
    // Same-chunk: trailer followed by a second stream.
    let mut payload = binary_stream(&[(us, "AAPL", 1.5, 3)], true);
    payload.extend_from_slice(&binary_stream(&[(us + 1_000_000, "MSFT", 2.5, 4)], true));
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    state.feed(&engine, &payload);
    assert_eq!(state.finish(&engine), 0, "atomic COPY: nothing lands");
    let err = state.error.as_ref().expect("after-trailer error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert!(err.message.contains("after EOF"), "{err:?}");
    assert_eq!(row_count(&engine, "fuzz_t"), 0);

    // Next-CopyData shape (the Bug #15 repro: header+rows+trailer
    // per chunk write, repeated).
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    state.feed(&engine, &binary_stream(&[(us, "AAPL", 1.5, 3)], true));
    assert!(state.error.is_none(), "{:?}", state.error);
    state.feed(
        &engine,
        &binary_stream(&[(us + 1_000_000, "MSFT", 2.5, 4)], true),
    );
    let err = state.error.as_ref().expect("after-trailer error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert_eq!(state.finish(&engine), 0);
    assert_eq!(row_count(&engine, "fuzz_t"), 0);

    // Repeated header mid-stream (no trailer between).
    let mut payload = binary_stream(&[(us, "AAPL", 1.5, 3)], false);
    payload.extend_from_slice(BINARY_HEADER);
    payload.extend_from_slice(&0i32.to_be_bytes());
    payload.extend_from_slice(&0i32.to_be_bytes());
    payload.extend_from_slice(&binary_row(us + 1_000_000, "MSFT", 2.5, 4));
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    state.feed(&engine, &payload);
    let err = state.error.as_ref().expect("repeated-header error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert!(err.message.contains("header"), "{err:?}");
    assert_eq!(state.finish(&engine), 0);
}

#[test]
fn binary_missing_trailer_at_copy_done_is_accepted() {
    let engine = fuzz_engine();
    let us = 850_298_400_000_000i64;
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    state.feed(&engine, &binary_stream(&[(us, "AAPL", 1.5, 3)], false));
    assert_eq!(state.finish(&engine), 1);
    assert!(state.error.is_none(), "{:?}", state.error);
}

#[test]
fn binary_pg_file_trailer_is_accepted() {
    // PostgreSQL writes a 4-byte -1 file trailer after the 2-byte
    // row terminator (real drivers send both, sometimes split
    // across CopyData messages); accept it, still reject junk.
    let engine = fuzz_engine();
    let us = 850_298_400_000_000i64;
    let mut payload = binary_stream(&[(us, "AAPL", 1.5, 3)], true);
    payload.extend_from_slice(&(-1i32).to_be_bytes());
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    state.feed(&engine, &payload);
    assert_eq!(state.finish(&engine), 1);
    assert!(state.error.is_none(), "{:?}", state.error);

    // Split trailer across chunks: 2 bytes, then 2 bytes.
    let mut state = make_state(
        engine.clone(),
        "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    let mut first = binary_stream(&[(us, "AAPL", 1.5, 3)], true);
    first.extend_from_slice(&[0xFF, 0xFF]);
    state.feed(&engine, &first);
    assert!(state.error.is_none(), "{:?}", state.error);
    state.feed(&engine, &[0xFF, 0xFF]);
    assert!(state.error.is_none(), "{:?}", state.error);
    assert_eq!(state.finish(&engine), 1);
}

#[test]
fn text_data_after_eof_in_next_chunk_is_protocol_error() {
    let engine = fuzz_engine();
    let mut state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
    state.feed(&engine, b"2026-12-11 10:00:00\tAAPL\t1.5\t3\n\\.\n");
    assert!(state.error.is_none(), "{:?}", state.error);
    state.feed(&engine, b"2026-12-11 10:00:01\tMSFT\t2.5\t4\n");
    let err = state.error.as_ref().expect("after-EOF error");
    assert_eq!(err.code, "22P04", "{err:?}");
    assert_eq!(state.finish(&engine), 0);
    assert_eq!(row_count(&engine, "fuzz_t"), 0);
}

#[test]
fn copy_out_roundtrip_through_parser() {
    let engine = fuzz_engine();
    engine
        .execute(
            "INSERT INTO fuzz_t VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 1.5, 3), \
                 ('2026-12-11 10:00:01', 'M,B', 2.5, 4)",
        )
        .expect("seed");
    // Snapshot the source rows once: each roundtrip appends to
    // fuzz_t, so re-selecting per format would encode duplicates.
    let rows = match engine
        .execute("SELECT ts, sym, px, qty FROM fuzz_t ORDER BY ts")
        .expect("select")
    {
        crate::QueryResult::Rows(rs) => rs.rows(),
        other => panic!("{other:?}"),
    };
    for fmt_sql in [
        "COPY fuzz_t TO STDOUT",
        "COPY fuzz_t TO STDOUT WITH (FORMAT csv, HEADER true)",
        "COPY fuzz_t TO STDOUT WITH (FORMAT binary)",
    ] {
        let spec = parse_copy_spec(fmt_sql).expect("out spec");
        let handle = engine.lookup_table(&spec.table).expect("handle");
        let schema = handle.schema().to_vec();
        let defs = schema.clone();
        let rows = &rows;
        let chunks = encode_copy_out(&spec, &defs, rows, None).expect("encode copy out");
        let payload: Vec<u8> = chunks.concat();
        // Feed back through a parser instance (fresh table name in
        // the spec is irrelevant for parsing).
        let in_sql = fmt_sql.replace("TO STDOUT", "FROM STDIN");
        let mut state = make_state(engine.clone(), &in_sql, 100);
        state.feed(&engine, &payload);
        let committed = state.finish(&engine);
        assert_eq!(committed, 2, "{fmt_sql}");
        assert!(state.error.is_none(), "{fmt_sql}: {:?}", state.error);
    }
    assert_eq!(row_count(&engine, "fuzz_t"), 2 + 6);
}

#[test]
fn numeric_copy_binary_and_text_roundtrip() {
    // Task N3 (§12.4/§12.5): PG binary numeric (OID 1700) COPY IN
    // decodes via Decimal::from_pg_binary, text COPY IN parses,
    // COPY OUT binary encodes via to_pg_binary, and malformed
    // binary numerics are data errors (22P02), never panics.
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE num_t (ts TIMESTAMP, amount NUMERIC(10,2), big NUMERIC(38,4))")
        .expect("create num_t");
    // Binary COPY timestamps are i64 µs since 2000-01-01 UTC:
    // 2026-12-11 10:00:00 UTC.
    let base: i64 = 850_298_400_000_000;
    let dec = |s: &str| Decimal::parse(s).expect("decimal");
    let bin_rows: [(i64, Option<Decimal>, Option<Decimal>); 3] = [
        (
            base,
            Some(dec("1.01")),
            Some(dec("123456789012345678901234567890.1234")),
        ),
        (base + 60_000_000, Some(dec("-2.50")), None),
        (base + 120_000_000, None, Some(dec("1.5"))),
    ];
    let mut payload = BINARY_HEADER.to_vec();
    payload.extend_from_slice(&0i32.to_be_bytes());
    payload.extend_from_slice(&0i32.to_be_bytes());
    for (ts, amount, big) in &bin_rows {
        payload.extend_from_slice(&3i16.to_be_bytes());
        payload.extend_from_slice(&8i32.to_be_bytes());
        payload.extend_from_slice(&ts.to_be_bytes());
        for field in [amount, big] {
            match field {
                None => payload.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(d) => {
                    let bin = d.to_pg_binary();
                    payload.extend_from_slice(&(bin.len() as i32).to_be_bytes());
                    payload.extend_from_slice(&bin);
                }
            }
        }
    }
    payload.extend_from_slice(&(-1i16).to_be_bytes());
    let mut state = make_state(
        engine.clone(),
        "COPY num_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    state.feed(&engine, &payload);
    assert!(state.error.is_none(), "binary COPY IN: {:?}", state.error);
    let n = state.finish(&engine);
    assert_eq!(n, 3, "binary COPY IN rows (err={:?})", state.error);
    assert_eq!(
        text_rows(&engine, "SELECT amount, big FROM num_t ORDER BY ts"),
        vec![
            vec![
                Some("1.01".to_string()),
                Some("123456789012345678901234567890.1234".to_string())
            ],
            vec![Some("-2.50".to_string()), None],
            vec![None, Some("1.5000".to_string())],
        ],
        "binary COPY IN stored values (typmod scales applied)"
    );
    // Text COPY IN parses decimal text at storage conversion.
    let mut text_state = make_state(engine.clone(), "COPY num_t FROM STDIN", 100);
    text_state.feed(
        &engine,
        b"2026-12-11 10:03:00\t3.33\t0.0001\n2026-12-11 10:04:00\t\\N\t\\N\n",
    );
    assert_eq!(text_state.finish(&engine), 2, "text COPY IN rows");
    assert!(
        text_state.error.is_none(),
        "text COPY IN: {:?}",
        text_state.error
    );
    // Binary COPY OUT round-trips through from_pg_binary.
    let spec = parse_copy_spec("COPY num_t TO STDOUT WITH (FORMAT binary)").expect("out spec");
    let defs = engine
        .lookup_table("num_t")
        .expect("handle")
        .schema()
        .to_vec();
    let rs = match engine
        .execute("SELECT ts, amount, big FROM num_t ORDER BY ts")
        .expect("select")
    {
        crate::QueryResult::Rows(rs) => rs,
        other => panic!("{other:?}"),
    };
    let chunks = encode_copy_out(&spec, &defs, &rs.rows(), None).expect("encode copy out");
    let bytes = chunks.concat();
    let mut pos = BINARY_HEADER.len() + 8; // header + 2 extension words
    let mut decoded: Vec<(Option<Decimal>, Option<Decimal>)> = Vec::new();
    // Encoder chunks carry no -1 trailer (pgwire appends it at
    // the transport layer), so stop at end of buffer.
    while pos + 2 <= bytes.len() {
        let nfields = i16::from_be_bytes([bytes[pos], bytes[pos + 1]]);
        pos += 2;
        if nfields == -1 {
            break;
        }
        assert_eq!(nfields, 3);
        let mut fields = Vec::new();
        for fi in 0..3 {
            let len =
                i32::from_be_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]]);
            pos += 4;
            if len < 0 {
                fields.push(None);
            } else {
                let raw = &bytes[pos..pos + len as usize];
                pos += len as usize;
                if fi == 0 {
                    fields.push(None); // ts µs field, not decoded here
                } else {
                    fields.push(Some(Decimal::from_pg_binary(raw).expect("decode numeric")));
                }
            }
        }
        decoded.push((fields[1].clone(), fields[2].clone()));
    }
    assert_eq!(
        decoded,
        vec![
            (
                Some(dec("1.01")),
                Some(dec("123456789012345678901234567890.1234"))
            ),
            (Some(dec("-2.50")), None),
            (None, Some(dec("1.5"))),
            (Some(dec("3.33")), Some(dec("0.0001"))),
            (None, None),
        ],
        "binary COPY OUT values"
    );
    // Disk engine: binary COPY IN lands through the tx disk path
    // (segment files + typed writes) and survives a reopen.
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let disk = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
        disk.execute("CREATE TABLE num_t (ts TIMESTAMP, amount NUMERIC(10,2), big NUMERIC(38,4))")
            .expect("create disk num_t");
        let mut one = BINARY_HEADER.to_vec();
        one.extend_from_slice(&0i32.to_be_bytes());
        one.extend_from_slice(&0i32.to_be_bytes());
        one.extend_from_slice(&3i16.to_be_bytes());
        one.extend_from_slice(&8i32.to_be_bytes());
        one.extend_from_slice(&base.to_be_bytes());
        for d in [dec("7.77"), dec("8.8888")] {
            let bin = d.to_pg_binary();
            one.extend_from_slice(&(bin.len() as i32).to_be_bytes());
            one.extend_from_slice(&bin);
        }
        one.extend_from_slice(&(-1i16).to_be_bytes());
        let mut st = make_state(
            disk.clone(),
            "COPY num_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        st.feed(&disk, &one);
        assert!(st.error.is_none(), "disk binary COPY IN: {:?}", st.error);
        let n = st.finish(&disk);
        assert_eq!(n, 1, "disk binary COPY IN rows (err={:?})", st.error);
        assert_eq!(
            text_rows(&disk, "SELECT amount, big FROM num_t"),
            vec![vec![Some("7.77".to_string()), Some("8.8888".to_string())]],
            "disk COPY IN stored values"
        );
    }
    let disk = Engine::open(dir.path()).expect("reopen disk engine");
    assert_eq!(
        text_rows(&disk, "SELECT amount, big FROM num_t"),
        vec![vec![Some("7.77".to_string()), Some("8.8888".to_string())]],
        "disk COPY IN values survive reopen"
    );
    // Malformed binary numeric (truncated base-1000 digits) is a
    // 22P02 data error at COPY IN, not a panic or silent NULL.
    let mut bad = BINARY_HEADER.to_vec();
    bad.extend_from_slice(&0i32.to_be_bytes());
    bad.extend_from_slice(&0i32.to_be_bytes());
    bad.extend_from_slice(&2i16.to_be_bytes());
    bad.extend_from_slice(&8i32.to_be_bytes());
    bad.extend_from_slice(&base.to_be_bytes());
    bad.extend_from_slice(&2i32.to_be_bytes());
    bad.extend_from_slice(&[0x7f, 0xff]); // ndigits=32767, truncated
    bad.extend_from_slice(&(-1i32).to_be_bytes());
    bad.extend_from_slice(&(-1i16).to_be_bytes());
    let mut bad_state = make_state(
        engine.clone(),
        "COPY num_t FROM STDIN WITH (FORMAT binary)",
        100,
    );
    bad_state.feed(&engine, &bad);
    let err = bad_state
        .error
        .as_ref()
        .expect("malformed binary numeric must error");
    assert_eq!(err.code, "22P02", "{err:?}");
}

#[test]
fn copy_out_rs_matches_rows_encoder_all_formats() {
    // The ResultSet encoder must be byte-identical to the rows
    // encoder (which materialises symbol text) for text, csv and
    // binary, including NULL symbols/values and empty results.
    let engine = fuzz_engine();
    engine
        .execute(
            "INSERT INTO fuzz_t VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 1.5, 3), \
                 ('2026-12-11 10:00:01', NULL, NULL, NULL), \
                 ('2026-12-11 10:00:02', 'M,B', 2.5, 4)",
        )
        .expect("seed");
    let handle = engine.lookup_table("fuzz_t").expect("handle");
    let defs = handle.schema().to_vec();
    for fmt_sql in [
        "COPY fuzz_t TO STDOUT",
        "COPY fuzz_t TO STDOUT WITH (FORMAT csv, HEADER true)",
        "COPY fuzz_t TO STDOUT WITH (FORMAT binary)",
        "COPY fuzz_t TO STDOUT WITH (FORMAT csv)",
    ] {
        let spec = parse_copy_spec(fmt_sql).expect("out spec");
        for select_sql in [
            "SELECT ts, sym, px, qty FROM fuzz_t ORDER BY ts",
            "SELECT ts, sym, px, qty FROM fuzz_t WHERE px > 1000",
        ] {
            let rs = match engine.execute(select_sql).expect("select") {
                crate::QueryResult::Rows(rs) => rs,
                other => panic!("{other:?}"),
            };
            let old = encode_copy_out(&spec, &defs, &rs.rows(), None).expect("encode rows");
            let new = encode_copy_out_rs(&spec, &defs, &rs, None).expect("encode rs");
            assert_eq!(old, new, "fmt={fmt_sql} select={select_sql}");
        }
    }
}

#[test]
fn copy_out_rs_bulk_matches_reference_all_formats() {
    // >= 8192 rows take the parallel columnar encoder. Its bytes must
    // equal the reference rows encoder exactly (text, csv, binary),
    // including floats that need shortest-round-trip formatting,
    // nanosecond timestamps, NULLs, and delimiters needing escapes.
    let engine = fuzz_engine();
    let mut vals = Vec::new();
    for i in 0..10_000usize {
        let sym = match i % 7 {
            0 => "NULL".to_string(),
            1 => "'A,B'".to_string(), // CSV delimiter / quote
            2 => "'back\\\\slash'".to_string(),
            _ => "'S'".to_string(),
        };
        let px = match i % 5 {
            0 => "NULL".to_string(),
            1 => "0.1".to_string(),
            2 => "1234567.891011".to_string(),
            3 => "-0.0".to_string(),
            _ => format!("{}.{}", i / 100, i % 100),
        };
        let qty = if i % 9 == 0 {
            "NULL".to_string()
        } else {
            (i as i64 - 5000).to_string()
        };
        vals.push(format!(
            "('2026-01-{:02} {:02}:{:02}:{:02}.{:06}', {}, {}, {})",
            1 + (i % 28),
            (i / 3600) % 24,
            (i / 60) % 60,
            i % 60,
            i * 137 % 1_000_000,
            sym,
            px,
            qty
        ));
    }
    // Batch the INSERT to keep the test quick.
    for chunk in vals.chunks(500) {
        engine
            .execute(&format!("INSERT INTO fuzz_t VALUES {}", chunk.join(", ")))
            .expect("seed");
    }
    let handle = engine.lookup_table("fuzz_t").expect("handle");
    let defs = handle.schema().to_vec();
    for fmt_sql in [
        "COPY fuzz_t TO STDOUT",
        "COPY fuzz_t TO STDOUT WITH (FORMAT csv, HEADER true)",
        "COPY fuzz_t TO STDOUT WITH (FORMAT binary)",
        "COPY fuzz_t TO STDOUT WITH (FORMAT csv)",
    ] {
        let spec = parse_copy_spec(fmt_sql).expect("out spec");
        let rs = match engine
            .execute("SELECT ts, sym, px, qty FROM fuzz_t ORDER BY ts")
            .expect("select")
        {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("{other:?}"),
        };
        assert!(rs.row_count() >= 8192, "bulk threshold not reached");
        let old = encode_copy_out(&spec, &defs, &rs.rows(), None).expect("encode rows");
        let new = encode_copy_out_rs(&spec, &defs, &rs, None).expect("encode rs bulk");
        assert_eq!(old.len(), new.len(), "{fmt_sql}: chunk count");
        assert_eq!(old, new, "{fmt_sql}: bulk bytes differ");
    }
}

#[test]
fn copy_out_date_value_binary_uses_pg_day_count() {
    // A DATE-typed projection carries no storage column type, so COPY
    // sees a TIMESTAMP ColumnDef but a Value::Date. Binary must be the
    // PostgreSQL date's signed 4-byte days since 2000-01-01 (2024-01-01
    // is day 8766, independently computed), not an 8-byte zero.
    let ns = crate::sql::value::parse_date_ns("2024-01-01").expect("date");
    let def = ColumnDef::new("d".to_string(), ColumnType::Timestamp).expect("column def");
    let mut buf = Vec::new();
    encode_field_binary(&mut buf, &def, &Value::Date(ns));
    assert_eq!(buf.len(), 8);
    assert_eq!(&buf[0..4], &4i32.to_be_bytes());
    assert_eq!(&buf[4..8], &8_766i32.to_be_bytes());
    // NULL keeps the -1 length sentinel.
    let mut null_buf = Vec::new();
    encode_field_binary(&mut null_buf, &def, &Value::Null);
    assert_eq!(null_buf, (-1i32).to_be_bytes());
    // Text COPY renders the calendar day, never a timestamp.
    assert_eq!(Value::Date(ns).to_text().as_deref(), Some("2024-01-01"));
}

#[test]
fn copy_out_timestamp_precision_does_not_truncate_when_opted_in() {
    let engine = fuzz_engine();
    engine
        .execute("INSERT INTO fuzz_t VALUES ('2026-12-11 10:00:00.123456789', 'AAPL', 1.5, 3)")
        .expect("seed");
    let handle = engine.lookup_table("fuzz_t").expect("handle");
    let defs = handle.schema().to_vec();
    let rs = match engine
        .execute("SELECT ts, sym, px, qty FROM fuzz_t")
        .expect("select")
    {
        crate::QueryResult::Rows(rs) => rs,
        other => panic!("{other:?}"),
    };
    let spec = parse_copy_spec("COPY fuzz_t TO STDOUT WITH (FORMAT csv)").unwrap();
    let default = encode_copy_out_rs(&spec, &defs, &rs, None).expect("default encode");
    let full = encode_copy_out_rs_precision(
        &spec,
        &defs,
        &rs,
        None,
        9,
        crate::sql::tz::IntervalStyle::Postgres,
    )
    .expect("full encode");
    let default_line = String::from_utf8(default[0].clone()).unwrap();
    let full_line = String::from_utf8(full[0].clone()).unwrap();
    assert!(
        default_line.starts_with("2026-12-11 10:00:00.123456,"),
        "{default_line}"
    );
    assert!(
        full_line.starts_with("2026-12-11 10:00:00.123456789,"),
        "{full_line}"
    );

    // Binary COPY OUT is protocol-fixed at microseconds and must be
    // byte-identical regardless of the text precision setting.
    let spec = parse_copy_spec("COPY fuzz_t TO STDOUT WITH (FORMAT binary)").unwrap();
    let default = encode_copy_out_rs(&spec, &defs, &rs, None).expect("default encode");
    let full = encode_copy_out_rs_precision(
        &spec,
        &defs,
        &rs,
        None,
        9,
        crate::sql::tz::IntervalStyle::Postgres,
    )
    .expect("full encode");
    assert_eq!(default, full);
}

#[test]
fn copy_out_excludes_tombstoned_rows() {
    // COPY TO runs the engine SELECT (pg/mod.rs copy_out_response),
    // so rows hidden by a hand-built `.deleted` pointer must not
    // appear in the COPY payload either (§10.2 / task 4).
    use crate::partition::{
        current_layout_desc, live_generation_name, write_deleted_bitmap, DeletedBitmap,
        DeletedPointer,
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let scan: Vec<i64>;
    {
        let engine = Engine::open(&root).expect("open disk engine");
        engine
            .execute("CREATE TABLE cp_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO cp_t VALUES \
                     ('2026-12-11 10:00:00', 'AAA', 111.0, 1), \
                     ('2026-12-11 10:00:01', 'AAA', 222.0, 2), \
                     ('2026-12-11 10:00:02', 'AAA', 333.0, 3), \
                     ('2026-12-11 10:00:03', 'AAA', 444.0, 4)",
            )
            .expect("seed");
        scan = text_rows(&engine, "SELECT px FROM cp_t ORDER BY ts")
            .iter()
            .map(|r| r[0].as_deref().unwrap().parse::<f64>().unwrap() as i64)
            .collect();
    }
    let deleted: Vec<usize> = scan
        .iter()
        .enumerate()
        .filter(|(_, v)| **v == 222)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(deleted.len(), 1);
    let part_root = root.join("2026.12.11").join("cp_t");
    let mut bm = DeletedBitmap::new(4);
    bm.set(deleted[0]);
    write_deleted_bitmap(&part_root, 805, bm.as_bytes()).expect("write bitmap");
    DeletedPointer::from_bitmap(
        805,
        live_generation_name(&part_root),
        current_layout_desc(&part_root).expect("layout"),
        &bm,
    )
    .write_atomic(&part_root)
    .expect("write pointer");

    let engine = Engine::open(&root).expect("reopen with tombstones");
    let spec = parse_copy_spec("COPY cp_t TO STDOUT").expect("out spec");
    let defs = engine
        .lookup_table("cp_t")
        .expect("handle")
        .schema()
        .to_vec();
    let rs = match engine
        .execute("SELECT ts, sym, px, qty FROM cp_t ORDER BY ts")
        .expect("select")
    {
        crate::QueryResult::Rows(rs) => rs,
        other => panic!("{other:?}"),
    };
    assert_eq!(rs.row_count(), 3, "tombstoned row must not materialise");
    let chunks = encode_copy_out_rs(&spec, &defs, &rs, None).expect("encode copy out");
    let payload = String::from_utf8(chunks.concat()).expect("utf8 payload");
    assert!(payload.contains("111"), "live row kept:\n{payload}");
    assert!(payload.contains("333"), "live row kept:\n{payload}");
    assert!(payload.contains("444"), "live row kept:\n{payload}");
    assert!(
        !payload.contains("222"),
        "tombstoned row leaked:\n{payload}"
    );
}

#[test]
fn copy_in_after_delete_survives_and_abort_keeps_tombstones() {
    // DELETE (task 5 executor) then COPY IN: copied rows land
    // at/after the physical end — beyond every DELETE snapshot
    // — so a copied row matching the deleted predicate is a
    // survivor, never tombstoned (§11/§12 COPY row). An aborted
    // COPY truncates only its own tail (start_row >= the
    // committed end) and must not resurrect deleted rows.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
    engine
        .execute("CREATE TABLE cp_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cp_t VALUES \
                 ('2026-12-11 10:00:00', 'AAA', 1.0, 10), \
                 ('2026-12-11 10:00:01', 'AAA', 2.0, 20), \
                 ('2026-12-11 10:00:02', 'AAA', 3.0, 30)",
        )
        .expect("seed");
    match engine.execute("DELETE FROM cp_t WHERE px = 2.0") {
        Ok(crate::QueryResult::Command { rows_affected, .. }) => {
            assert_eq!(rows_affected, 1)
        }
        other => panic!("delete: {other:?}"),
    }
    let scan = |e: &Engine| {
        text_rows(e, "SELECT px FROM cp_t ORDER BY ts")
            .iter()
            .map(|r| r[0].as_deref().unwrap().parse::<f64>().unwrap() as i64)
            .collect::<Vec<i64>>()
    };
    assert_eq!(scan(&engine), vec![1, 3]);

    // Committed COPY: the px=2 row is a NEW row (post-snapshot
    // position) and must survive the earlier tombstone.
    let mut state = make_state(engine.clone(), "COPY cp_t FROM STDIN", 2);
    state.feed(
        &engine,
        b"2026-12-11 10:00:03\tBBB\t2\t40\n2026-12-11 10:00:04\tBBB\t4\t50\n\\.\n",
    );
    assert_eq!(state.finish(&engine), 2);
    assert!(state.error.is_none(), "{:?}", state.error);
    assert_eq!(scan(&engine), vec![1, 3, 2, 4]);

    // Aborted COPY (row after the EOF marker): whole COPY is
    // discarded, deleted rows stay deleted.
    let mut bad = make_state(engine.clone(), "COPY cp_t FROM STDIN", 2);
    bad.feed(
        &engine,
        b"2026-12-11 10:00:05\tBBB\t2\t60\n\\.\n2026-12-11 10:00:06\tBBB\t9\t70\n",
    );
    assert_eq!(bad.finish(&engine), 0);
    assert!(bad.error.is_some(), "after-EOF COPY must error");
    assert_eq!(scan(&engine), vec![1, 3, 2, 4]);

    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        scan(&engine),
        vec![1, 3, 2, 4],
        "committed COPY survivors and tombstones survive restart"
    );
}

// --- streaming COPY TO STDOUT ------------------------------------------

/// Plan a simple SELECT exactly as the PG COPY OUT path does.
fn select_plan(
    engine: &Arc<Engine>,
    sql: &str,
) -> (
    crate::sql::plan::SelectPlan,
    Arc<crate::sql::catalog::SymSnapshot>,
    i64,
) {
    let (stmt, extras) = engine.parse_one(sql).expect("parse");
    let cursor = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
        extras,
    )));
    let plan = crate::sql::plan::plan_statement(engine, &stmt, cursor.clone()).expect("plan");
    crate::sql::ts_syntax::lock_cursor(&cursor)
        .finish()
        .expect("cursor finish");
    match plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
            crate::sql::plan::QueryPlan::Select(sel) => (
                sel.as_ref().clone(),
                engine.symbol_snapshot(),
                crate::sql::value::now_ns(),
            ),
            other => panic!("not a single select: {other:?}"),
        },
        other => panic!("not a select: {other:?}"),
    }
}

#[test]
fn copy_out_stream_byte_identical_all_column_types() {
    // Every column type (incl. NUMERIC and SERIAL), NULLs, two
    // partitions (one SEALed) and a tombstoned row. The streamed
    // bytes must equal the materialised encoder for every format,
    // header option and chunk size.
    // DELETE/SEAL are disk-table features; use a disk engine so the
    // snapshot path (and not the in-memory fallback) is exercised.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute(
            "CREATE TABLE all_t (ts TIMESTAMP, b BOOLEAN, s SMALLINT, i INTEGER, \
                 l LONG, r REAL, f DOUBLE, sym SYMBOL, txt TEXT, n NUMERIC(12,3), id SERIAL) \
                 CLUSTER BY (sym)",
        )
        .expect("create all_t");
    engine
        .execute(
            "INSERT INTO all_t (ts,b,s,i,l,r,f,sym,txt,n) VALUES \
                 ('2026-12-11 10:00:00', TRUE, -1, 2, 3, 1.25, -2.5, 'A', 'x,y', 1.230), \
                 ('2026-12-11 10:00:01', FALSE, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), \
                 ('2026-12-11 10:00:02', FALSE, 4, 5, 6, -0.0, 9.5, 'M,B', 'q\"z', -7.50)",
        )
        .expect("seed day 1");
    engine
            .execute(
                "INSERT INTO all_t (ts,b,s,i,l,r,f,sym,txt,n) VALUES \
                 ('2026-12-12 10:00:00', TRUE, 0, 1, 0, 0.0, 0.0, 'Z', '', 0.0), \
                 ('2026-12-12 10:00:01', FALSE, -9, -8, -7, -6.5, -5.25, 'A', 'tab\\there', 123.456)",
            )
            .expect("seed day 2");
    // A deleted row in an unsealed partition and a sealed partition
    // with a deleted row: both must be omitted identically.
    engine
        .execute("DELETE FROM all_t WHERE i = 5")
        .expect("delete day 1");
    engine
        .execute("SEAL TABLE all_t FOR DATE '2026-12-12'")
        .expect("seal day 2");
    engine
        .execute("DELETE FROM all_t WHERE i = -8")
        .expect("delete sealed");

    let handle = engine.lookup_table("all_t").expect("handle");
    let defs = handle.schema().to_vec();
    for select_sql in [
        "SELECT ts, b, s, i, l, r, f, sym, txt, n, id FROM all_t",
        "SELECT ts, sym, n, id FROM all_t WHERE i > 0 AND sym <> 'Z'",
    ] {
        let expected_rs = match engine.execute(select_sql).expect("select") {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("{other:?}"),
        };
        let (sel, dict, now_ns) = select_plan(&engine, select_sql);
        // Match the COPY OUT column list to the SELECT projection.
        let out_defs: Vec<ColumnDef> =
            if defs.len() == sel.projection.len() && select_sql.contains("ts, b, s") {
                defs.clone()
            } else {
                // Projection subset: types from the plan.
                sel.output_names()
                    .into_iter()
                    .zip(sel.output_types())
                    .map(|(name, ty)| {
                        ColumnDef::new(
                            name,
                            match ty {
                                crate::SqlType::Bool => ColumnType::Bool,
                                crate::SqlType::Short => ColumnType::Short,
                                crate::SqlType::Int => ColumnType::Int,
                                crate::SqlType::Long => ColumnType::Long,
                                crate::SqlType::Real => ColumnType::Real,
                                crate::SqlType::Float => ColumnType::Float,
                                crate::SqlType::Symbol
                                | crate::SqlType::Text
                                | crate::SqlType::Null => ColumnType::Symbol,
                                crate::SqlType::Timestamp
                                | crate::SqlType::Date
                                | crate::SqlType::Time
                                | crate::SqlType::TimestampTz => ColumnType::Timestamp,
                                crate::SqlType::Interval => ColumnType::Symbol,
                                crate::SqlType::Numeric(_) => ColumnType::Numeric,
                                crate::SqlType::Uuid => ColumnType::Uuid,
                                crate::SqlType::Json
                                | crate::SqlType::Jsonb
                                | crate::SqlType::TypedText(_, _)
                                | crate::SqlType::Array(_) => ColumnType::Symbol,
                            },
                        )
                        .expect("def")
                    })
                    .collect()
            };

        for fmt_sql in [
            "COPY all_t TO STDOUT",
            "COPY all_t TO STDOUT WITH (FORMAT csv, HEADER true)",
            "COPY all_t TO STDOUT WITH (FORMAT csv)",
            "COPY all_t TO STDOUT WITH (FORMAT binary)",
        ] {
            let spec = parse_copy_spec(fmt_sql).expect("spec");
            let expected = encode_copy_out_rs(&spec, &out_defs, &expected_rs, None)
                .expect("materialised encode")
                .concat();
            for chunk_rows in [1usize, 3, 7, 1000] {
                let mut scanner = crate::sql::exec::CopyOutScanner::new(
                    engine.clone(),
                    sel.clone(),
                    dict.clone(),
                    now_ns,
                    None,
                    chunk_rows,
                )
                .expect("scanner");
                let mut prefix = copy_out_initial_prefix(&spec, &out_defs);
                let mut actual: Vec<u8> = Vec::new();
                let mut chunks = 0usize;
                while let Some(rs) = scanner.next_chunk().expect("chunk") {
                    assert!(rs.row_count() <= chunk_rows, "bounded chunk");
                    for c in encode_copy_out_stream_chunk(&spec, &out_defs, &rs, &mut prefix, None)
                        .expect("stream encode")
                    {
                        actual.extend_from_slice(&c);
                    }
                    chunks += 1;
                }
                if !prefix.is_empty() {
                    actual.extend_from_slice(&prefix);
                }
                assert_eq!(
                    actual, expected,
                    "{fmt_sql} / {select_sql} / chunk_rows={chunk_rows} ({chunks} chunks)"
                );
            }
        }
    }
}

#[test]
fn copy_out_stream_snapshot_survives_concurrent_writes_and_ddl() {
    // Once the scanner has acquired its partition snapshots, a
    // concurrent INSERT/DELETE/SEAL/ALTER must neither change the
    // streamed bytes nor break the scan.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE snap_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO snap_t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), \
                 ('2026-12-11 10:00:01', 'B', 2.0)",
        )
        .expect("seed");

    let select_sql = "SELECT ts, sym, px FROM snap_t";
    let expected_rs = match engine.execute(select_sql).expect("select") {
        crate::QueryResult::Rows(rs) => rs,
        other => panic!("{other:?}"),
    };
    let spec = parse_copy_spec("COPY snap_t TO STDOUT").expect("spec");
    let defs = engine
        .lookup_table("snap_t")
        .expect("handle")
        .schema()
        .to_vec();
    let expected = encode_copy_out_rs(&spec, &defs, &expected_rs, None)
        .expect("encode")
        .concat();
    let (sel, dict, now_ns) = select_plan(&engine, select_sql);
    let mut scanner =
        crate::sql::exec::CopyOutScanner::new(engine.clone(), sel, dict, now_ns, None, 1)
            .expect("scanner");

    // All of these publish after the snapshot was pinned.
    engine
        .execute("INSERT INTO snap_t VALUES ('2026-12-11 10:00:02', 'C', 3.0)")
        .expect("concurrent insert");
    engine
        .execute("DELETE FROM snap_t WHERE px = 1.0")
        .expect("concurrent delete");
    engine
        .execute("SEAL TABLE snap_t FOR DATE '2026-12-11'")
        .expect("concurrent seal");
    engine
        .execute("ALTER TABLE snap_t ADD COLUMN extra LONG DEFAULT 0")
        .expect("concurrent alter");
    engine
        .execute("INSERT INTO snap_t VALUES ('2026-12-11 10:00:03', 'D', 4.0, 9)")
        .expect("insert into new schema");

    let mut prefix = copy_out_initial_prefix(&spec, &defs);
    let mut actual = Vec::new();
    while let Some(rs) = scanner.next_chunk().expect("chunk after DDL") {
        for c in encode_copy_out_stream_chunk(&spec, &defs, &rs, &mut prefix, None)
            .expect("encode after DDL")
        {
            actual.extend_from_slice(&c);
        }
    }
    if !prefix.is_empty() {
        actual.extend_from_slice(&prefix);
    }
    assert_eq!(actual, expected, "snapshot must be stable across DDL");
}

#[test]
fn copy_out_stream_survives_ddl_before_later_partitions_are_read() {
    // Columns of a partition not yet reached are not mapped yet;
    // removing its files must not break the running COPY.
    for ddl in [
        "ALTER TABLE t DROP COLUMN px",
        "ALTER TABLE t ALTER COLUMN qty TYPE DOUBLE",
        "SEAL TABLE t",
        "DROP TABLE t",
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
        engine
            .execute(
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) \
                     CLUSTER BY (sym)",
            )
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-09 10:00:00', 'A', 1.0, 1), \
                     ('2026-12-10 10:00:00', 'B', 2.0, 2), \
                     ('2026-12-11 10:00:00', 'C', 3.0, 3)",
            )
            .expect("seed");
        let (sel, dict, now_ns) = select_plan(&engine, "SELECT ts, sym, px, qty FROM t");
        let mut scanner =
            crate::sql::exec::CopyOutScanner::new(engine.clone(), sel, dict, now_ns, None, 1)
                .expect("scanner");
        let mut rows = scanner
            .next_chunk()
            .expect("first")
            .expect("row")
            .row_count();
        engine.execute(ddl).expect(ddl);
        loop {
            match scanner.next_chunk() {
                Ok(Some(rs)) => rows += rs.row_count(),
                Ok(None) => break,
                Err(e) => panic!("after {ddl}: {e}"),
            }
        }
        assert_eq!(rows, 3, "after {ddl}");
    }
}

#[test]
fn subscribe_spec_parses_and_rejects_bad_options() {
    let spec = parse_copy_spec(
        "COPY (SELECT * FROM trades WHERE sym IN ('A','C')) TO STDOUT \
             WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ 4210, FROM_ORDINAL 3)",
    )
    .expect("subscribe spec");
    assert_eq!(spec.format, CopyFormat::Binary);
    assert_eq!(spec.direction, CopyDirection::Out);
    assert_eq!(
        spec.subscribe,
        Some(SubscribeSpec {
            from_seq: Some(4210),
            from_ordinal: 3,
        })
    );

    // Shorthand: all columns, no cursor.
    let spec = parse_copy_spec("COPY trades TO STDOUT WITH (SUBSCRIBE)").expect("shorthand");
    assert_eq!(
        spec.subscribe,
        Some(SubscribeSpec {
            from_seq: None,
            from_ordinal: 0,
        })
    );

    // FROM_SEQ without SUBSCRIBE, negative/non-numeric cursor, and
    // SUBSCRIBE on FROM STDIN are all rejected.
    assert!(parse_copy_spec("COPY t TO STDOUT WITH (FROM_SEQ 5)").is_err());
    assert!(parse_copy_spec("COPY t TO STDOUT WITH (SUBSCRIBE, FROM_SEQ -1)").is_err());
    assert!(parse_copy_spec("COPY t TO STDOUT WITH (SUBSCRIBE, FROM_ORDINAL abc)").is_err());
    let err = parse_copy_spec("COPY t FROM STDIN WITH (SUBSCRIBE)").unwrap_err();
    assert_eq!(err.code, "0A000");
}

#[test]
fn copy_out_query_spec_parses_nested_parens_and_quotes() {
    let spec = parse_copy_spec(
        "COPY (SELECT ts, sym FROM t WHERE x IN (1,2) AND s = ')') \
             TO STDOUT WITH (FORMAT csv)",
    )
    .expect("query spec");
    assert_eq!(
        spec.query.as_deref(),
        Some("SELECT ts, sym FROM t WHERE x IN (1,2) AND s = ')'")
    );
    assert!(spec.table.is_empty());
    assert_eq!(spec.direction, CopyDirection::Out);
    assert_eq!(spec.format, CopyFormat::Csv);
    assert!(parse_copy_spec("COPY (SELECT 1) FROM STDIN").is_err());
}

#[test]
fn copy_out_stream_rejects_full_result_queries_and_honours_cancel() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE q_t (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO q_t VALUES ('2026-12-11 10:00:00', 1.0)")
        .expect("seed");
    let (ordered, _, _) = select_plan(&engine, "SELECT px FROM q_t ORDER BY px");
    assert!(!crate::sql::exec::CopyOutScanner::supports(&ordered));
    let (simple, dict, now) = select_plan(&engine, "SELECT px FROM q_t WHERE px > 0");
    assert!(crate::sql::exec::CopyOutScanner::supports(&simple));

    let token = Arc::new(crate::CancelToken::new());
    token.cancel();
    let mut scanner =
        crate::sql::exec::CopyOutScanner::new(engine.clone(), simple, dict, now, Some(token), 1)
            .expect("scanner");
    assert!(scanner.next_chunk().is_err(), "cancelled COPY must stop");

    // Empty result still produces no chunks.
    let (empty, dict, now) = select_plan(&engine, "SELECT px FROM q_t WHERE px > 100");
    let mut scanner =
        crate::sql::exec::CopyOutScanner::new(engine.clone(), empty, dict, now, None, 1)
            .expect("scanner");
    assert!(scanner.next_chunk().expect("empty").is_none());

    // An already-expired statement timeout stops before any byte.
    let (simple, dict, now) = select_plan(&engine, "SELECT px FROM q_t");
    let expired = Arc::new(crate::CancelToken::with_timeout(std::time::Duration::ZERO));
    let mut scanner =
        crate::sql::exec::CopyOutScanner::new(engine.clone(), simple, dict, now, Some(expired), 1)
            .expect("scanner");
    assert!(scanner.next_chunk().is_err(), "statement timeout must stop");
}

// --- #253 / #246: PG 18.7 COPY option + escape parity (oracle-probed) ---

#[test]
fn delimiter_lf_cr_rejected_22023_in_text_and_csv() {
    // PG 18.7: DELIMITER LF/CR is 22023 in both text and csv, both
    // directions; QUOTE/ESCAPE LF/CR stay accepted in csv.
    for sql in [
        "COPY t TO STDOUT WITH (FORMAT csv, DELIMITER E'\\n')",
        "COPY t TO STDOUT WITH (FORMAT csv, DELIMITER E'\\r')",
        "COPY t FROM STDIN WITH (FORMAT csv, DELIMITER E'\\n')",
        "COPY t TO STDOUT WITH (FORMAT text, DELIMITER E'\\n')",
        "COPY t FROM STDIN WITH (FORMAT text, DELIMITER E'\\r')",
        "COPY t TO STDOUT WITH (FORMAT csv, DELIMITER E'\\n', QUOTE E'\\n')",
        "COPY t TO STDOUT WITH (DELIMITER E'\\n', FORMAT csv)",
    ] {
        let err = parse_copy_spec(sql).unwrap_err();
        assert_eq!(err.code, "22023", "{sql}: {err:?}");
        assert!(
            err.message.contains("cannot be newline or carriage return"),
            "{sql}: {}",
            err.message
        );
    }
    assert!(parse_copy_spec("COPY t TO STDOUT WITH (FORMAT csv, QUOTE E'\\n')").is_ok());
    assert!(parse_copy_spec("COPY t TO STDOUT WITH (FORMAT csv, ESCAPE E'\\n')").is_ok());
    assert!(parse_copy_spec("COPY t TO STDOUT WITH (FORMAT csv, QUOTE E'\\r')").is_ok());
}

#[test]
fn text_delimiter_banned_chars_null_spec_and_binary_42601() {
    // PG 18.7 text format (both directions): DELIMITER refuses
    // '.', '\\', '0'-'9', 'a'-'z' with 22023 `COPY delimiter cannot
    // be "X"`. Uppercase letters (except via the NULL rule), '|',
    // ',' and TAB stay accepted. CSV accepts digits/letters.
    let banned: Vec<char> = std::iter::once('.')
        .chain(std::iter::once('\\'))
        .chain('0'..='9')
        .chain('a'..='z')
        .collect();
    for c in &banned {
        for sql in [
            format!("COPY t TO STDOUT WITH (FORMAT text, DELIMITER '{c}')"),
            format!("COPY t FROM STDIN WITH (FORMAT text, DELIMITER '{c}')"),
            format!("COPY t TO STDOUT WITH (DELIMITER '{c}', FORMAT text)"),
        ] {
            let err = parse_copy_spec(&sql).unwrap_err();
            assert_eq!(err.code, "22023", "{sql}: {err:?}");
            assert_eq!(
                err.message,
                format!("COPY delimiter cannot be \"{c}\""),
                "{sql}"
            );
        }
        // The same character is a legal CSV delimiter.
        assert!(
            parse_copy_spec(&format!(
                "COPY t TO STDOUT WITH (FORMAT csv, DELIMITER '{c}')"
            ))
            .is_ok(),
            "{c:?}"
        );
    }
    for ok in ['A', 'F', 'Z', '|', ',', ';', '\t'] {
        let sql = format!("COPY t TO STDOUT WITH (FORMAT text, DELIMITER '{ok}')");
        assert!(parse_copy_spec(&sql).is_ok(), "{sql}");
    }
    // 'N' is refused only through the NULL-specification rule: the
    // default text NULL '\N' contains it, a custom NULL frees it.
    let err = parse_copy_spec("COPY t TO STDOUT WITH (FORMAT text, DELIMITER 'N')").unwrap_err();
    assert_eq!(err.code, "22023");
    assert!(
        err.message.contains("must not appear in the NULL"),
        "{}",
        err.message
    );
    assert!(
        parse_copy_spec("COPY t TO STDOUT WITH (FORMAT text, NULL 'x', DELIMITER 'N')").is_ok()
    );
    // The NULL-spec rule applies in csv too, and after the
    // text banned-set check ('a' reports cannot-be, not NULL-spec).
    for sql in [
        "COPY t TO STDOUT WITH (FORMAT csv, NULL 'x', DELIMITER 'x')",
        "COPY t TO STDOUT WITH (FORMAT text, NULL '|', DELIMITER '|')",
    ] {
        let err = parse_copy_spec(sql).unwrap_err();
        assert_eq!(err.code, "22023", "{sql}: {err:?}");
        assert!(
            err.message.contains("must not appear in the NULL"),
            "{sql}: {}",
            err.message
        );
    }
    let err = parse_copy_spec("COPY t TO STDOUT WITH (FORMAT text, NULL 'a', DELIMITER 'a')")
        .unwrap_err();
    assert_eq!(err.message, "COPY delimiter cannot be \"a\"");
    // Any explicit DELIMITER in binary mode is 42601, pre-empting
    // the newline check; no DELIMITER is fine.
    let err = parse_copy_spec("COPY t TO STDOUT WITH (FORMAT binary, DELIMITER '|')").unwrap_err();
    assert_eq!(err.code, "42601", "{err:?}");
    assert!(err.message.contains("BINARY"), "{}", err.message);
    let err =
        parse_copy_spec("COPY t TO STDOUT WITH (FORMAT binary, DELIMITER E'\\n')").unwrap_err();
    assert_eq!(err.code, "42601", "{err:?}");
    assert!(parse_copy_spec("COPY t TO STDOUT WITH (FORMAT binary)").is_ok());
    // A NUL delimiter is 22021 in PG.
    let err =
        parse_copy_spec("COPY t TO STDOUT WITH (FORMAT csv, DELIMITER E'\\x00')").unwrap_err();
    assert_eq!(err.code, "22021", "{err:?}");
}

#[test]
fn text_escapes_above_7f_are_bytes_validated_as_utf8() {
    // PG 18.7 text COPY decodes \xHH / \NNN escapes to BYTES and
    // validates the whole field as UTF8: \xC3\xA9 is 'é', while
    // \xff, \777 (= byte 0xFF), \x80 and \xc3\x28 are 22021.
    let engine = fuzz_engine();
    let mut state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
    state.feed(
        &engine,
        b"2026-12-11 10:00:00\t\\xC3\\xA9\\303\\251\\xe2\\x82\\xac\\x7f\t1.5\t1\n\\.\n",
    );
    assert_eq!(state.finish(&engine), 1);
    assert!(state.error.is_none(), "{:?}", state.error);
    let rows = text_rows(&engine, "SELECT sym FROM fuzz_t");
    assert_eq!(rows, vec![vec![Some("éé€\u{7f}".to_string())]]);

    for bad in [
        &b"\\xff"[..],
        b"\\777",
        b"\\x80",
        b"\\xc3\\x28",
        b"\\x41\\xff",
        b"\\200",
    ] {
        let mut state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
        let mut payload = b"2026-12-11 10:00:01\t".to_vec();
        payload.extend_from_slice(bad);
        payload.extend_from_slice(b"\t1.5\t2\n\\.\n");
        state.feed(&engine, &payload);
        assert_eq!(state.finish(&engine), 0, "payload {payload:?}");
        let err = state.error.as_ref().expect("22021 error");
        assert_eq!(err.code, "22021", "{payload:?}: {err:?}");
        assert_eq!(row_count(&engine, "fuzz_t"), 1);
    }
}

#[test]
fn force_quote_csv_to_only_and_encoding_matches_postgres() {
    // Parse/validation parity (PG 18.7): bare word 22023 (before
    // format/dir checks), text/binary 0A000 requires-CSV, FROM csv
    // 0A000 cannot-be-used-with-FROM, duplicate 42701, empty 42601.
    let err = parse_copy_spec("COPY t TO STDOUT WITH (FORMAT csv, FORCE_QUOTE a)").unwrap_err();
    assert_eq!(err.code, "22023", "{err:?}");
    assert!(
        err.message.contains("must be a list of column names"),
        "{}",
        err.message
    );
    let err = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT text, FORCE_QUOTE a)").unwrap_err();
    assert_eq!(err.code, "22023", "{err:?}");
    let err = parse_copy_spec("COPY t TO STDOUT WITH (FORMAT text, FORCE_QUOTE (a))").unwrap_err();
    assert_eq!(err.code, "0A000", "{err:?}");
    assert!(err.message.contains("requires CSV"), "{}", err.message);
    let err =
        parse_copy_spec("COPY t TO STDOUT WITH (FORMAT binary, FORCE_QUOTE (a))").unwrap_err();
    assert_eq!(err.code, "0A000", "{err:?}");
    let err = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT csv, FORCE_QUOTE (a))").unwrap_err();
    assert_eq!(err.code, "0A000", "{err:?}");
    assert!(
        err.message.contains("cannot be used with COPY FROM"),
        "{}",
        err.message
    );
    let err =
        parse_copy_spec("COPY t TO STDOUT WITH (FORMAT csv, FORCE_QUOTE (a, a))").unwrap_err();
    assert_eq!(err.code, "42701", "{err:?}");
    assert!(parse_copy_spec("COPY t TO STDOUT WITH (FORMAT csv, FORCE_QUOTE ())").is_err());

    // Encoding: forced columns always quoted (empty string `""`),
    // NULL stays the raw empty null string, header never forced.
    let engine = fuzz_engine();
    engine
        .execute("INSERT INTO fuzz_t VALUES ('2026-12-11 10:00:00', 'plain', 1.5, 3)")
        .expect("seed1");
    engine
        .execute("INSERT INTO fuzz_t VALUES ('2026-12-11 10:00:01', NULL, 2.5, 4)")
        .expect("seed2");
    engine
        .execute("INSERT INTO fuzz_t VALUES ('2026-12-11 10:00:02', '', 3.5, 5)")
        .expect("seed3");
    let handle = engine.lookup_table("fuzz_t").expect("handle");
    let defs = handle.schema().to_vec();
    let rs = match engine
        .execute("SELECT ts, sym, px, qty FROM fuzz_t ORDER BY ts")
        .expect("select")
    {
        crate::QueryResult::Rows(rs) => rs,
        other => panic!("{other:?}"),
    };
    let encode = |sql: &str| {
        let spec = parse_copy_spec(sql).unwrap_or_else(|e| panic!("{sql}: {}", e.message));
        let chunks = encode_copy_out_rs_precision(
            &spec,
            &defs,
            &rs,
            None,
            6,
            crate::sql::tz::IntervalStyle::Postgres,
        )
        .expect("encode");
        chunks.concat()
    };
    let out = encode("COPY fuzz_t TO STDOUT WITH (FORMAT csv, FORCE_QUOTE (sym))");
    assert_eq!(
        String::from_utf8(out).expect("utf8"),
        "2026-12-11 10:00:00,\"plain\",1.5,3\n2026-12-11 10:00:01,,2.5,4\n2026-12-11 10:00:02,\"\",3.5,5\n"
    );
    let out = encode("COPY fuzz_t TO STDOUT WITH (FORMAT csv, FORCE_QUOTE *)");
    assert_eq!(
        String::from_utf8(out).expect("utf8"),
        "\"2026-12-11 10:00:00\",\"plain\",\"1.5\",\"3\"\n\"2026-12-11 10:00:01\",,\"2.5\",\"4\"\n\"2026-12-11 10:00:02\",\"\",\"3.5\",\"5\"\n"
    );
    let out = encode("COPY fuzz_t TO STDOUT WITH (FORMAT csv, HEADER true, FORCE_QUOTE (sym))");
    assert!(
        String::from_utf8_lossy(&out).starts_with("ts,sym,px,qty\n2026-12-11 10:00:00,\"plain\""),
        "{}",
        String::from_utf8_lossy(&out)
    );
    // String-literal and case-folded names work, as in PG.
    let out = encode("COPY fuzz_t TO STDOUT WITH (FORMAT csv, FORCE_QUOTE ('sym'))");
    assert!(
        String::from_utf8_lossy(&out).contains(",\"plain\","),
        "{}",
        String::from_utf8_lossy(&out)
    );
    let out = encode("COPY fuzz_t TO STDOUT WITH (FORMAT csv, FORCE_QUOTE (SYM))");
    assert!(
        String::from_utf8_lossy(&out).contains(",\"plain\","),
        "{}",
        String::from_utf8_lossy(&out)
    );
    // Unknown forced column is rejected at encode time (42703 class).
    let spec = parse_copy_spec("COPY fuzz_t TO STDOUT WITH (FORMAT csv, FORCE_QUOTE (nosuch))")
        .expect("spec");
    assert!(
        encode_copy_out_rs_precision(
            &spec,
            &defs,
            &rs,
            None,
            6,
            crate::sql::tz::IntervalStyle::Postgres,
        )
        .is_err(),
        "unknown FORCE_QUOTE column must be rejected"
    );
}
