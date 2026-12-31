//! Issue #226: declared TEXT/VARCHAR columns are stored per
//! partition as offsets+blob (never in the global `sym` dictionary),
//! while declared SYMBOL columns stay interned. Covers the edge
//! values (empty vs NULL, multi-byte UTF-8, 64 KB, multi-line) and
//! the query surface (=, <>, IN, LIKE, ORDER BY, GROUP BY, JOIN on
//! TEXT, length, substring, UPDATE, reopen).

use esuyo_tsdb::{Engine, EngineOptions, QueryResult};

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
        other => panic!("query {sql:?} returned {other:?}"),
    }
}

fn one(engine: &Engine, sql: &str) -> Option<String> {
    let rows = text_rows(engine, sql);
    assert_eq!(rows.len(), 1, "query {sql:?} -> {rows:?}");
    rows[0][0].clone()
}

/// Pick one of `matches` deterministically (#679): directory
/// order is not portable — on a real disk the first entry is
/// often the empty `1970.01.01` schema-stamp partition, while
/// in shared memory the data partition happened to come first
/// and these tests passed. Prefer a real partition over the
/// schema stamp, a non-empty file over a zero-length one, and
/// the greatest path (newest partition/generation) among the
/// rest. When only stamp/empty matches exist they are returned
/// unchanged, so existence checks behave exactly as before.
fn pick_file(matches: Vec<std::path::PathBuf>) -> Option<std::path::PathBuf> {
    if matches.is_empty() {
        return None;
    }
    let mut sorted = matches;
    sorted.sort();
    let stamp = std::ffi::OsStr::new("1970.01.01");
    let non_stamp: Vec<std::path::PathBuf> = sorted
        .iter()
        .filter(|p| !p.components().any(|c| c.as_os_str() == stamp))
        .cloned()
        .collect();
    let mut pool = if non_stamp.is_empty() {
        sorted
    } else {
        non_stamp
    };
    let non_empty: Vec<std::path::PathBuf> = pool
        .iter()
        .filter(|p| std::fs::metadata(p).is_ok_and(|m| m.len() > 0))
        .cloned()
        .collect();
    if !non_empty.is_empty() {
        pool = non_empty;
    }
    pool.into_iter().last()
}

fn find_file(root: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
    pick_file(find_files(root, name))
}

#[test]
fn text_columns_skip_the_dictionary_and_round_trip_edge_values() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE notes (ts TIMESTAMP, txt TEXT, vc VARCHAR(200), sym SYMBOL, n LONG)")
        .expect("create");

    let big = "ab".repeat(32 * 1024); // exactly 64 KiB
    let rows_sql = [
        // (n, txt literal, vc literal, sym literal)
        (
            "1",
            "'distinct-text-value-xyz'",
            "'varchar-distinct-1'",
            "'SYMBOLUNIQUE1'",
        ),
        ("2", "''", "'varchar-distinct-2'", "'SYMBOLUNIQUE2'"),
        ("3", "NULL", "NULL", "'SYMBOLUNIQUE3'"),
        ("4", "'日本語テキスト🎉'", "'café'", "'SYMBOLUNIQUE4'"),
        ("5", "'line1\nline2\r\nline3'", "'plain'", "'dup-sym'"),
        ("6", "'line1\nline2\r\nline3'", "'plain'", "'dup-sym'"),
    ];
    for (n, txt, vc, sym) in rows_sql {
        engine
            .execute(&format!(
                "INSERT INTO notes VALUES ('2026-12-11 10:00:0{n}', {txt}, {vc}, {sym}, {n})"
            ))
            .expect("insert row");
    }
    engine
        .execute(&format!(
            "INSERT INTO notes VALUES ('2026-12-11 10:00:07', '{big}', 'bigvc', 'bigsym', 7)"
        ))
        .expect("insert 64KiB value");

    // Edge round trips: empty is not NULL, NULL is NULL, UTF-8 and
    // the 64 KiB value come back byte-identical.
    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 2"),
        Some(String::new())
    );
    assert_eq!(one(&engine, "SELECT txt FROM notes WHERE n = 3"), None);
    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 4").as_deref(),
        Some("日本語テキスト🎉")
    );
    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 7").as_deref(),
        Some(big.as_str())
    );
    assert_eq!(
        one(&engine, "SELECT vc FROM notes WHERE n = 4").as_deref(),
        Some("café")
    );
    assert_eq!(
        one(&engine, "SELECT length(txt) FROM notes WHERE n = 1").as_deref(),
        Some("23")
    );
    assert_eq!(
        one(&engine, "SELECT substr(txt, 10, 4) FROM notes WHERE n = 1").as_deref(),
        Some("text")
    );

    // Equality / inequality / IN / LIKE on TEXT.
    let eq = text_rows(
        &engine,
        "SELECT n FROM notes WHERE txt = 'distinct-text-value-xyz'",
    );
    assert_eq!(eq, vec![vec![Some("1".to_string())]]);
    let ne = text_rows(
        &engine,
        "SELECT COUNT(*) FROM notes WHERE txt <> 'distinct-text-value-xyz' AND txt IS NOT NULL",
    );
    assert_eq!(
        one(
            &engine,
            "SELECT COUNT(*) FROM notes WHERE txt <> 'distinct-text-value-xyz' AND txt IS NOT NULL"
        )
        .as_deref(),
        Some("5")
    );
    let _ = ne;
    let inrows = text_rows(
        &engine,
        "SELECT n FROM notes WHERE txt IN ('', 'café-pas', '日本語テキスト🎉') ORDER BY n",
    );
    assert_eq!(
        inrows,
        vec![vec![Some("2".to_string())], vec![Some("4".to_string())]]
    );
    let likerows = text_rows(
        &engine,
        "SELECT n FROM notes WHERE txt LIKE 'distinct-%' ORDER BY n",
    );
    assert_eq!(likerows, vec![vec![Some("1".to_string())]]);

    // ORDER BY and GROUP BY on TEXT (string order, NULL last per
    // engine default — assert the head of the order only).
    let ordered = text_rows(&engine, "SELECT txt FROM notes ORDER BY txt LIMIT 2");
    assert_eq!(
        ordered[0][0],
        Some(String::new()),
        "empty string sorts first: {ordered:?}"
    );
    let grouped = text_rows(
        &engine,
        "SELECT txt, COUNT(*) FROM notes WHERE n IN (5, 6) GROUP BY txt",
    );
    assert_eq!(
        grouped,
        vec![vec![
            Some("line1\nline2\r\nline3".to_string()),
            Some("2".to_string())
        ]]
    );

    // JOIN on TEXT equality.
    engine
        .execute("CREATE TABLE keys (k TEXT, label LONG)")
        .expect("create keys");
    engine
        .execute("INSERT INTO keys VALUES ('distinct-text-value-xyz', 100), ('no-match', 200)")
        .expect("insert keys");
    let joined = text_rows(
        &engine,
        "SELECT label FROM notes JOIN keys ON notes.txt = keys.k WHERE notes.n = 1",
    );
    assert_eq!(joined, vec![vec![Some("100".to_string())]]);

    // UPDATE a TEXT value (overlay patch path), including to NULL
    // and back to a string.
    engine
        .execute("UPDATE notes SET txt = 'updated\nvalue' WHERE n = 1")
        .expect("update text");
    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 1").as_deref(),
        Some("updated\nvalue")
    );
    engine
        .execute("UPDATE notes SET txt = NULL WHERE n = 1")
        .expect("update to null");
    assert_eq!(one(&engine, "SELECT txt FROM notes WHERE n = 1"), None);
    engine
        .execute("UPDATE notes SET txt = 'distinct-text-value-xyz' WHERE n = 1")
        .expect("update back");
    drop(engine);

    // On disk: the blob file exists for txt/vc, and the global
    // dictionary holds the SYMBOL values but none of the TEXT ones.
    let sym_bytes = std::fs::read(root.join("sym")).expect("sym file");
    let sym_text = String::from_utf8_lossy(&sym_bytes);
    assert!(
        sym_text.contains("SYMBOLUNIQUE1"),
        "symbol values stay interned"
    );
    assert!(
        !sym_text.contains("distinct-text-value-xyz"),
        "TEXT values must not enter the dictionary"
    );
    assert!(
        !sym_text.contains("varchar-distinct-1"),
        "VARCHAR values must not enter the dictionary"
    );
    assert!(
        find_file(&root, "txt~var").is_some(),
        "txt blob file exists beside its offsets"
    );
    assert!(
        find_file(&root, "vc~var").is_some(),
        "vc blob file exists beside its offsets"
    );

    // Reopen: values survive, including the 64 KiB one and NULLs.
    let engine = Engine::open(&root).expect("reopen engine");
    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 7").as_deref(),
        Some(big.as_str())
    );
    assert_eq!(one(&engine, "SELECT txt FROM notes WHERE n = 3"), None);
    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 2"),
        Some(String::new())
    );
    assert_eq!(
        one(&engine, "SELECT sym FROM notes WHERE n = 1").as_deref(),
        Some("SYMBOLUNIQUE1")
    );
}

#[test]
fn corrupt_text_record_is_an_error_not_a_null() {
    // Negative control for the decode path: a blob whose record tag
    // byte is wrong must surface as corruption on the mmap
    // validation path, never silently decode as NULL/garbage.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'hello', 1)")
            .expect("insert");
    }
    let blob = find_file(&root, "txt~var").expect("blob file");
    let mut bytes = std::fs::read(&blob).expect("read blob");
    assert!(!bytes.is_empty());
    bytes[0] = 0x7f; // bad tag byte
    std::fs::write(&blob, &bytes).expect("corrupt blob");

    let engine = Engine::open(&root).expect("reopen engine");
    let err = engine
        .execute("SELECT txt FROM t WHERE n = 1")
        .expect_err("corrupt text record must error");
    assert!(
        format!("{err:?}").contains("Corrupt") || format!("{err}").contains("torn or malformed"),
        "expected corruption error, got {err:?}"
    );
}

#[test]
fn alter_on_a_table_with_text_columns_keeps_values() {
    // ADD COLUMN rewrites: the untouched TEXT column links its
    // offsets+blob pair; the new column fills correctly.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'keep-me', 1), ('2026-12-11 10:00:01', NULL, 2)")
        .expect("insert");
    engine
        .execute("ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'filled'")
        .expect("add text column with default");
    assert_eq!(
        one(&engine, "SELECT txt FROM t WHERE n = 1").as_deref(),
        Some("keep-me")
    );
    assert_eq!(one(&engine, "SELECT txt FROM t WHERE n = 2"), None);
    let extras = text_rows(&engine, "SELECT extra FROM t ORDER BY n");
    assert_eq!(
        extras,
        vec![
            vec![Some("filled".to_string())],
            vec![Some("filled".to_string())]
        ]
    );
    drop(engine);
    let engine = Engine::open(&root).expect("reopen engine");
    assert_eq!(
        one(&engine, "SELECT txt FROM t WHERE n = 1").as_deref(),
        Some("keep-me")
    );
}

#[test]
fn low_cardinality_text_uses_local_dictionary_refs() {
    // Round 2 (#226): repeats of a few values inside one partition
    // must be stored as dictionary-reference records (9-byte spans
    // pointing at the first-occurrence literal), not literal copies.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
        .expect("create");

    let mut literal_bytes: u64 = 0;
    let mut tuples = String::new();
    let mut expected: std::collections::HashMap<String, i64> = Default::default();
    for i in 0..7000i64 {
        let v: Option<String> = if i % 1000 == 500 {
            None
        } else if i % 1000 == 250 {
            Some(String::new())
        } else {
            Some(format!("val-{}", i % 7))
        };
        if let Some(s) = &v {
            literal_bytes += s.len() as u64 + 1;
            *expected.entry(s.clone()).or_default() += 1;
        }
        let lit = match &v {
            Some(s) => format!("'{s}'"),
            None => "NULL".to_string(),
        };
        if i > 0 {
            tuples.push(',');
        }
        tuples.push_str(&format!("('2026-12-11 10:00:00', {lit}, {i})"));
    }
    engine
        .execute(&format!("INSERT INTO t VALUES {tuples}"))
        .expect("bulk insert");

    // Blob proof: at least one 9-byte 0x02 reference span exists.
    // (Refs are 9 bytes vs 6-byte literals here, so the blob grows
    // slightly for very short values — the win is the id-hash exec
    // paths, not bytes; `literal_bytes` is kept for the record.)
    let blob_path = find_file(&root, "txt~var").expect("blob file");
    let blob = std::fs::read(&blob_path).expect("read blob");
    let _ = literal_bytes;
    let offsets_path = blob_path.with_file_name("txt");
    let raw = std::fs::read(&offsets_path).expect("read offsets");
    let offsets: Vec<u64> = raw
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect();
    let refs = offsets
        .windows(2)
        .filter(|w| w[1] - w[0] == 9 && blob.get(w[0] as usize) == Some(&0x02u8))
        .count();
    assert!(refs > 1000, "expected >1000 ref records, got {refs}");

    // Queries resolve references transparently, including after reopen.
    for (v, count) in &expected {
        let got = one(
            &engine,
            &format!("SELECT COUNT(*) FROM t WHERE txt = '{v}'"),
        );
        assert_eq!(
            got.as_deref(),
            Some(count.to_string().as_str()),
            "value {v:?}"
        );
    }
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt IS NULL").as_deref(),
        Some("7")
    );
    drop(engine);
    let engine = Engine::open(&root).expect("reopen engine");
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt LIKE 'val-%'").as_deref(),
        Some("6986")
    );
    let grouped = text_rows(
        &engine,
        "SELECT txt, COUNT(*) FROM t WHERE txt IS NOT NULL GROUP BY txt ORDER BY txt",
    );
    assert_eq!(grouped.len(), 8, "7 values + empty: {grouped:?}");
    // UPDATE over a reference-encoded row (overlay patch path).
    let val0_before = one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'")
        .expect("count val-0")
        .parse::<i64>()
        .expect("numeric count");
    engine
        .execute("UPDATE t SET txt = 'patched' WHERE n = 0")
        .expect("update ref row");
    assert_eq!(
        one(&engine, "SELECT txt FROM t WHERE n = 0").as_deref(),
        Some("patched")
    );
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'").as_deref(),
        Some((val0_before - 1).to_string().as_str())
    );
}

#[test]
fn text_switches_to_literals_past_the_threshold() {
    // Round 2 (#226): a partition column that grows past
    // TEXT_DICT_THRESHOLD distinct values switches to literal records;
    // values before and after the switch (and repeats of each) must
    // all read back identically.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
        .expect("create");
    let distinct = esuyo_tsdb::TEXT_DICT_THRESHOLD + 2000;
    for chunk_start in (0..distinct).step_by(5000) {
        let chunk_end = (chunk_start + 5000).min(distinct);
        let mut tuples = String::new();
        for i in chunk_start..chunk_end {
            if i > chunk_start {
                tuples.push(',');
            }
            tuples.push_str(&format!("('2026-12-11 10:00:00', 'switch-{i}', {i})"));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {tuples}"))
            .expect("insert chunk");
    }
    // Repeats from both sides of the switch, plus NULL and empty.
    let last_val = format!("switch-{}", distinct - 1);
    engine
        .execute(&format!("INSERT INTO t VALUES ('2026-12-11 10:00:01', 'switch-0', 900001), ('2026-12-11 10:00:01', '{last_val}', 900002), ('2026-12-11 10:00:01', NULL, 900003), ('2026-12-11 10:00:01', '', 900004)"))
        .expect("tail inserts");
    assert_eq!(
        one(&engine, "SELECT COUNT(DISTINCT txt) FROM t").as_deref(),
        Some((distinct + 1).to_string().as_str())
    );
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'switch-0'").as_deref(),
        Some("2")
    );
    assert_eq!(
        one(
            &engine,
            &format!("SELECT COUNT(*) FROM t WHERE txt = '{last_val}'")
        )
        .as_deref(),
        Some("2")
    );
    let last = format!("switch-{}", distinct - 1);
    assert_eq!(
        one(
            &engine,
            &format!("SELECT txt FROM t WHERE n = {}", distinct - 1)
        )
        .as_deref(),
        Some(last.as_str())
    );
    drop(engine);
    let engine = Engine::open(&root).expect("reopen engine");
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t").as_deref(),
        Some((distinct + 4).to_string().as_str())
    );
    assert_eq!(
        one(
            &engine,
            "SELECT COUNT(*) FROM t WHERE txt IN ('switch-3', 'nope', '')"
        )
        .as_deref(),
        Some("2")
    );
}

#[test]
fn corrupt_text_ref_record_is_an_error_not_a_null() {
    // Negative control for round-2 references: a ref whose target
    // points outside the blob must surface as corruption.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
            .expect("create");
        let mut tuples = String::new();
        for i in 0..50i64 {
            if i > 0 {
                tuples.push(',');
            }
            tuples.push_str(&format!("('2026-12-11 10:00:00', 'refval-{}', {i})", i % 5));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {tuples}"))
            .expect("insert");
    }
    let blob_path = find_file(&root, "txt~var").expect("blob file");
    let offsets_path = blob_path.with_file_name("txt");
    let raw = std::fs::read(&offsets_path).expect("read offsets");
    let offsets: Vec<u64> = raw
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect();
    let mut blob = std::fs::read(&blob_path).expect("read blob");
    let ref_at = offsets
        .windows(2)
        .find(|w| w[1] - w[0] == 9 && blob.get(w[0] as usize) == Some(&0x02u8))
        .map(|w| w[0] as usize)
        .expect("a reference record exists");
    blob[ref_at + 1..ref_at + 5].copy_from_slice(&0x00FF_FFF0u32.to_le_bytes());
    std::fs::write(&blob_path, &blob).expect("corrupt ref target");

    let engine = Engine::open(&root).expect("reopen engine");
    let err = engine
        .execute("SELECT txt FROM t")
        .expect_err("corrupt ref must error");
    assert!(
        format!("{err:?}").contains("Corrupt") || format!("{err}").contains("torn or malformed"),
        "expected corruption error, got {err:?}"
    );
}

fn find_files(root: &std::path::Path, name: &str) -> Vec<std::path::PathBuf> {
    fn walk(dir: &std::path::Path, name: &str, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).ok().into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, name, out);
            } else if path.file_name().is_some_and(|n| n == name) {
                out.push(path);
            }
        }
    }
    let mut out = Vec::new();
    walk(root, name, &mut out);
    out.sort();
    out
}

/// Retarget the last dictionary-reference record of one txt blob
/// (`mode`: interior | outside | nonliteral | truncated), returning
/// the patched `(target, len)`, or `None` when this copy holds no
/// reference record (a stale generation copy); at least one copy
/// under the root must patch.
fn patch_last_ref(blob_path: &std::path::Path, mode: &str) -> Option<(u32, u32)> {
    let offsets_path = blob_path.with_file_name("txt");
    let raw = std::fs::read(&offsets_path).expect("read offsets");
    let offsets: Vec<u64> = raw
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect();
    let mut blob = std::fs::read(blob_path).expect("read blob");
    let mut interior: Option<u32> = None;
    let mut last_ref: Option<usize> = None;
    for w in offsets.windows(2) {
        let (lo, hi) = (w[0] as usize, w[1] as usize);
        match blob.get(lo) {
            Some(&0x01u8) => {
                if let Some(pos) = blob[lo + 1..hi].iter().position(|&b| b == 0x01) {
                    if interior.is_none() {
                        interior = Some((lo + 1 + pos) as u32);
                    }
                }
            }
            Some(&0x02u8) => last_ref = Some(lo),
            _ => {}
        }
    }
    let Some(last_ref) = last_ref else {
        eprintln!(
            "patch_last_ref: no ref record in {} (offsets={}, blob={} bytes)",
            blob_path.display(),
            offsets.len(),
            blob.len()
        );
        return None;
    };
    let patch: Option<(u32, u32)> = match mode {
        "interior" => interior.map(|t| (t, 1)),
        "outside" => Some((0x00FF_FFF0, 3)),
        "nonliteral" => Some((last_ref as u32, 3)),
        "truncated" => Some((0, 1)),
        other => panic!("unknown patch mode {other}"),
    };
    let Some((target, len)) = patch else {
        eprintln!(
            "patch_last_ref: no interior literal in {}",
            blob_path.display()
        );
        return None;
    };
    blob[last_ref + 1..last_ref + 5].copy_from_slice(&target.to_le_bytes());
    blob[last_ref + 5..last_ref + 9].copy_from_slice(&len.to_le_bytes());
    std::fs::write(blob_path, &blob).expect("patch blob");
    Some((target, len))
}

#[test]
fn interior_literal_ref_is_corrupt_unprotected_and_detected() {
    // Issue #280 (permanent form of the #226 review fault): a
    // dictionary reference patched onto an interior 0x01 byte of
    // the literal "a\x01b-val-0" must be refused as corruption —
    // on an unprotected column file (no `.checksums`) exactly as
    // on a checksummed one — and `verify-data` must report it.
    // Controls: the clean tree passes both, and out-of-blob /
    // non-literal targets stay refused. N = 5 scenarios here
    // (clean + 4 attacks); the checksummed control is in the
    // server-binary harness.
    let ctrl = "a\u{1}b-val-0";
    let build = |root: &std::path::Path| {
        let engine = Engine::open(root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, sym SYMBOL, n LONG) CLUSTER BY (sym)")
            .expect("create");
        let mut tuples = String::new();
        for i in 0..300i64 {
            if i > 0 {
                tuples.push(',');
            }
            tuples.push_str(&format!(
                "('2026-12-11 10:00:00', 'val-{}', 'S{}', {i})",
                i % 5,
                i % 3
            ));
        }
        tuples.push_str(&format!(
            ",('2026-12-11 10:00:00', '{ctrl}', 'S0', 300),\
             ('2026-12-11 10:00:00', 'val-4', 'S1', 301)"
        ));
        engine
            .execute(&format!("INSERT INTO t VALUES {tuples}"))
            .expect("insert");
        drop(engine);
    };
    let mut cases = 0usize;

    // Clean control: queries exact, verify-data clean.
    {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        build(&root);
        for cs in find_files(&root, ".checksums") {
            std::fs::remove_file(&cs).expect("remove sidecar");
        }
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        assert!(
            reports.iter().all(|(_, r)| r.is_clean()),
            "clean tree must verify clean: {reports:?}"
        );
        let engine = Engine::open(&root).expect("reopen clean");
        assert_eq!(
            one(&engine, "SELECT txt FROM t WHERE n = 301").as_deref(),
            Some("val-4")
        );
        assert_eq!(
            one(
                &engine,
                &format!("SELECT COUNT(*) FROM t WHERE txt = '{ctrl}'")
            )
            .as_deref(),
            Some("1")
        );
        drop(engine);
    }

    // Attack scenarios on unprotected files (any sidecar removed
    // so only the pair-level audit can catch them). The
    // checksummed-file control lives in the server-binary harness
    // (`format_fault.py`): a clean server stop checkpoints and
    // writes `.checksums` over the live reference-encoded files,
    // which an in-process engine drop does not.
    for mode in ["interior", "outside", "nonliteral", "truncated"] {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        build(&root);
        for cs in find_files(&root, ".checksums") {
            std::fs::remove_file(&cs).expect("remove sidecar");
        }
        let blobs = find_files(&root, "txt~var");
        assert!(!blobs.is_empty(), "txt blob exists");
        let patched = blobs.iter().filter_map(|b| patch_last_ref(b, mode)).count();
        assert!(
            patched >= 1,
            "{mode}: at least one blob copy must hold a ref record ({} copies)",
            blobs.len()
        );
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        assert!(
            reports.iter().any(|(_, r)| !r.is_clean()),
            "{mode}: verify-data must report corrupt: {reports:?}"
        );
        assert!(
            reports
                .iter()
                .any(|(_, r)| r.length_issues.iter().any(|i| i.contains("exact literal"))),
            "{mode}: verify-data must name the exact-literal violation: {reports:?}"
        );
        let engine = Engine::open(&root).expect("reopen patched");
        let err = engine
            .execute("SELECT txt FROM t WHERE n = 301")
            .expect_err("patched ref must error, never silently decode");
        assert!(
            format!("{err:?}").contains("Corrupt")
                || format!("{err}").contains("torn or malformed")
                || format!("{err}").contains("checksum"),
            "{mode}: expected corruption error, got {err:?}"
        );
        drop(engine);
    }
    eprintln!("interior_literal_ref scenarios examined: N={cases}");
    assert_eq!(cases, 5);
}

#[test]
fn dense_cache_refreshes_on_append_growth() {
    // Round 3 (#226) fault test: queries after appends must reflect
    // the new rows exactly — a stale dense cache built from the
    // first query would under-count the appended block (or serve
    // pre-growth ids for old rows whose encodings the writers
    // rewrote).
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
        .expect("create");
    let block = |engine: &Engine, start: i64, distinct_base: i64, count: i64| {
        let mut tuples = String::new();
        for i in start..start + count {
            if i > start {
                tuples.push(',');
            }
            let v = format!("val-{}", distinct_base + (i % 7));
            tuples.push_str(&format!("('2026-12-11 10:00:00', '{v}', {i})"));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {tuples}"))
            .expect("insert block");
    };
    block(&engine, 0, 0, 7000);
    // Force the dense build on the first block.
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'").as_deref(),
        Some("1000")
    );
    block(&engine, 7000, 7, 7000);
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t").as_deref(),
        Some("14000")
    );
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'").as_deref(),
        Some("1000"),
        "old distinct still exact after growth"
    );
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-7'").as_deref(),
        Some("1000"),
        "new distinct visible after growth"
    );
    assert_eq!(
        one(
            &engine,
            "SELECT COUNT(*) FROM t WHERE txt IN ('val-0', 'val-13')"
        )
        .as_deref(),
        Some("2000")
    );
    let grouped = text_rows(
        &engine,
        "SELECT txt, COUNT(*) FROM t GROUP BY txt ORDER BY txt",
    );
    assert_eq!(grouped.len(), 14, "7 old + 7 new distinct: {grouped:?}");
    drop(engine);
    let engine = Engine::open(&root).expect("reopen engine");
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt LIKE 'val-1%'").as_deref(),
        Some("5000"),
        "val-1 + val-10..13 after reopen"
    );
}

#[test]
fn recovery_trim_never_serves_stale_dense() {
    // Round 3 (#226) fault test: simulate a torn append by cutting
    // the live offsets+blob back to a whole-row prefix before
    // reopen. Recovery trims the other columns to the same row
    // count; queries must then see exactly the surviving prefix —
    // never the pre-trim counts a stale dense cache would serve.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
            .expect("create");
        let mut tuples = String::new();
        for i in 0..7000i64 {
            if i > 0 {
                tuples.push(',');
            }
            tuples.push_str(&format!("('2026-12-11 10:00:00', 'val-{}', {i})", i % 7));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {tuples}"))
            .expect("insert");
        // Build the dense cache in this engine instance.
        assert_eq!(
            one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'").as_deref(),
            Some("1000")
        );
    }
    let blob_path = find_file(&root, "txt~var").expect("blob file");
    let offsets_path = blob_path.with_file_name("txt");
    let raw = std::fs::read(&offsets_path).expect("read offsets");
    let offsets: Vec<u64> = raw
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect();
    assert_eq!(offsets.len(), 7001);
    let keep_rows = 6000usize;
    let keep_blob = offsets[keep_rows];
    // Cut offsets to keep_rows+1 entries and blob to the same prefix.
    std::fs::write(
        &offsets_path,
        offsets[..=keep_rows]
            .iter()
            .flat_map(|o| o.to_le_bytes())
            .collect::<Vec<u8>>(),
    )
    .expect("truncate offsets");
    let blob_file = std::fs::OpenOptions::new()
        .write(true)
        .open(&blob_path)
        .expect("open blob");
    blob_file.set_len(keep_blob).expect("truncate blob");
    drop(blob_file);

    let engine = Engine::open(&root).expect("reopen after trim");
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t").as_deref(),
        Some("6000"),
        "trimmed rows are gone, not served from a stale cache"
    );
    // First 6000 rows (i = 0..5999, value i%7): residues 0..5 occur
    // 858 times, residue 6 occurs 857 times.
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'").as_deref(),
        Some("858")
    );
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-6'").as_deref(),
        Some("857")
    );
    let grouped = text_rows(
        &engine,
        "SELECT txt, COUNT(*) FROM t GROUP BY txt ORDER BY txt",
    );
    assert_eq!(grouped.len(), 7, "all 7 distinct survive the trim");
    assert_eq!(grouped[0][1].as_deref(), Some("858"));
}

#[test]
fn update_overlay_never_serves_base_dense() {
    // Round 3 (#226) fault test: after an UPDATE overlay is
    // published, filtered/grouped queries must reflect the patched
    // values — the base pair's dense ids describe pre-patch rows
    // and must not be served over the overlay image.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
        .expect("create");
    let mut tuples = String::new();
    for i in 0..7000i64 {
        if i > 0 {
            tuples.push(',');
        }
        tuples.push_str(&format!("('2026-12-11 10:00:00', 'val-{}', {i})", i % 7));
    }
    engine
        .execute(&format!("INSERT INTO t VALUES {tuples}"))
        .expect("insert");
    // Dense build on the base pair.
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'").as_deref(),
        Some("1000")
    );
    engine
        .execute("UPDATE t SET txt = 'patched' WHERE n = 0")
        .expect("patch one row");
    engine
        .execute("UPDATE t SET txt = NULL WHERE n = 1")
        .expect("patch one row to null");
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'").as_deref(),
        Some("999"),
        "patched row leaves the old group"
    );
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'patched'").as_deref(),
        Some("1")
    );
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt IS NULL").as_deref(),
        Some("1")
    );
    let grouped = text_rows(
        &engine,
        "SELECT txt, COUNT(*) FROM t WHERE txt = 'patched' GROUP BY txt",
    );
    assert_eq!(
        grouped,
        vec![vec![Some("patched".to_string()), Some("1".to_string())]]
    );
    drop(engine);
    let engine = Engine::open(&root).expect("reopen engine");
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'patched'").as_deref(),
        Some("1"),
        "overlay survives reopen with the same answers"
    );
}

/// Insert `count` rows starting at `n = start` on one date, values
/// `val-{i % distinct}` (distinct < 7000 keeps the local dictionary
/// encoding), returning the expected per-value counts.
fn seed_dense_block(
    engine: &Engine,
    date: &str,
    start: i64,
    count: i64,
    distinct: i64,
) -> std::collections::HashMap<String, i64> {
    let mut expected: std::collections::HashMap<String, i64> = Default::default();
    let mut tuples = String::new();
    for i in start..start + count {
        if i > start {
            tuples.push(',');
        }
        let v = format!("val-{}", i % distinct);
        *expected.entry(v.clone()).or_default() += 1;
        tuples.push_str(&format!("('{date} 10:00:00', '{v}', {i})"));
    }
    engine
        .execute(&format!("INSERT INTO t VALUES {tuples}"))
        .expect("seed block");
    expected
}

#[test]
fn vacuum_generation_switch_never_serves_stale_dense() {
    // Round 4 (#226) fault test: VACUUM publishes a new generation
    // (tombstoned rows physically removed, rows shift position).
    // The dense cache of the pre-vacuum generation must never be
    // served over the new files: eq counts, per-row values at
    // shifted positions, and GROUP BY must all be exact after.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
        .expect("create");
    let _ = seed_dense_block(&engine, "2026-12-11", 0, 7000, 7);
    // Force the dense build on the pre-vacuum generation.
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'").as_deref(),
        Some("1000")
    );
    engine
        .execute("DELETE FROM t WHERE n < 1000")
        .expect("delete prefix");
    let mut expected: std::collections::HashMap<String, i64> = Default::default();
    for i in 1000..7000i64 {
        *expected.entry(format!("val-{}", i % 7)).or_default() += 1;
    }
    engine
        .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
        .expect("vacuum");
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t").as_deref(),
        Some("6000"),
        "post-vacuum row count"
    );
    for (v, count) in &expected {
        assert_eq!(
            one(
                &engine,
                &format!("SELECT COUNT(*) FROM t WHERE txt = '{v}'")
            )
            .as_deref(),
            Some(count.to_string().as_str()),
            "post-vacuum eq count for {v}"
        );
    }
    // Row positions shifted by 1000 after the vacuum rewrite: a
    // stale dense id at the old position would mislabel this row.
    assert_eq!(
        one(&engine, "SELECT txt FROM t WHERE n = 6999").as_deref(),
        Some(format!("val-{}", 6999 % 7).as_str())
    );
    assert_eq!(
        one(&engine, "SELECT txt FROM t WHERE n = 1000").as_deref(),
        Some(format!("val-{}", 1000 % 7).as_str())
    );
    let grouped = text_rows(
        &engine,
        "SELECT txt, COUNT(*) FROM t GROUP BY txt ORDER BY txt",
    );
    assert_eq!(grouped.len(), 7, "post-vacuum groups: {grouped:?}");
    for row in &grouped {
        let v = row[0].as_deref().expect("key");
        assert_eq!(row[1].as_deref(), Some(expected[v].to_string().as_str()));
    }
    drop(engine);
    let engine = Engine::open(&root).expect("reopen engine");
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-3'").as_deref(),
        Some(expected["val-3"].to_string().as_str()),
        "vacuum generation answers survive reopen"
    );
}

#[test]
fn compress_publish_never_serves_stale_dense() {
    // Round 4 (#226) fault test: COMPRESS publishes a compressed
    // generation and switches the partition to it. Queries after
    // the switch must reflect the switch exactly — the raw pair's
    // dense ids describe the pre-compress files, never the `.cz`
    // image.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
        .expect("create");
    let expected = seed_dense_block(&engine, "2026-12-11", 0, 7000, 7);
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'").as_deref(),
        Some("1000"),
        "dense built on the raw generation"
    );
    // COMPRESS refuses the newest open partition: seed a newer
    // partition so 2026-12-11 is compressable. Its row (n=900001)
    // is excluded from every assertion below by `n < 100000`.
    engine
        .execute("INSERT INTO t VALUES ('2026-12-12 10:00:00', 'val-0', 900001)")
        .expect("seed newer partition");
    engine
        .execute("COMPRESS TABLE t FOR DATE '2026-12-11'")
        .expect("compress");
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE n < 100000").as_deref(),
        Some("7000"),
        "post-compress row count"
    );
    for (v, count) in &expected {
        assert_eq!(
            one(
                &engine,
                &format!("SELECT COUNT(*) FROM t WHERE txt = '{v}' AND n < 100000")
            )
            .as_deref(),
            Some(count.to_string().as_str()),
            "post-compress eq count for {v}"
        );
    }
    assert_eq!(
        one(&engine, "SELECT txt FROM t WHERE n = 6999").as_deref(),
        Some(format!("val-{}", 6999 % 7).as_str())
    );
    let grouped = text_rows(
        &engine,
        "SELECT txt, COUNT(*) FROM t WHERE n < 100000 GROUP BY txt ORDER BY txt",
    );
    assert_eq!(grouped.len(), 7, "post-compress groups: {grouped:?}");
    for row in &grouped {
        let v = row[0].as_deref().expect("key");
        assert_eq!(row[1].as_deref(), Some(expected[v].to_string().as_str()));
    }
    drop(engine);
    let engine = Engine::open(&root).expect("reopen engine");
    assert_eq!(
        one(
            &engine,
            "SELECT COUNT(*) FROM t WHERE txt IN ('val-1', 'val-5') AND n < 100000"
        )
        .as_deref(),
        Some((expected["val-1"] + expected["val-5"]).to_string().as_str()),
        "compressed generation answers survive reopen"
    );
}

#[test]
fn tier_move_never_serves_stale_dense() {
    // Round 4 (#226) fault test: a tier MOVE relocates the
    // partition directory; the handle must re-resolve under the
    // new tier (new storage_dir) and never serve dense ids built
    // under the old path. Move there and back, exact answers
    // throughout.
    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("hot");
    let warm = dir.path().join("warm");
    let engine = Engine::open_with_options(
        &hot,
        EngineOptions {
            tiers: vec![("warm".to_string(), warm.clone())],
            ..Default::default()
        },
    )
    .expect("open tiered engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
        .expect("create");
    let expected = seed_dense_block(&engine, "2026-12-11", 0, 7000, 7);
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE txt = 'val-0'").as_deref(),
        Some("1000"),
        "dense built under the hot tier"
    );
    let check_all =
        |engine: &Engine, expected: &std::collections::HashMap<String, i64>, where_: &str| {
            assert_eq!(
                one(engine, "SELECT COUNT(*) FROM t").as_deref(),
                Some("7000"),
                "{where_} row count"
            );
            for (v, count) in expected {
                assert_eq!(
                    one(engine, &format!("SELECT COUNT(*) FROM t WHERE txt = '{v}'")).as_deref(),
                    Some(count.to_string().as_str()),
                    "{where_} eq count for {v}"
                );
            }
            assert_eq!(
                one(engine, "SELECT txt FROM t WHERE n = 4242").as_deref(),
                Some(format!("val-{}", 4242 % 7).as_str()),
                "{where_} row value"
            );
            let grouped = text_rows(
                engine,
                "SELECT txt, COUNT(*) FROM t GROUP BY txt ORDER BY txt",
            );
            assert_eq!(grouped.len(), 7, "{where_} groups: {grouped:?}");
        };
    engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER warm")
        .expect("move to warm");
    check_all(&engine, &expected, "in warm tier");
    engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER hot")
        .expect("move back to hot");
    check_all(&engine, &expected, "back in hot tier");
}

#[test]
fn order_by_and_group_by_merge_across_partitions_by_string() {
    // Round 4 (#226): two partitions (two dates) holding the same
    // distinct strings must merge by string — ORDER BY over the
    // union is exactly the string-sorted order (NULL last), and
    // GROUP BY folds both partitions' groups into one per string.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
        .expect("create");
    // (txt, n) rows across both partitions; n is globally unique
    // so the expected order is fully determined.
    let mut all: Vec<(Option<String>, i64)> = Vec::new();
    for (date, base) in [("2026-12-11", 0i64), ("2026-12-12", 100_000i64)] {
        let mut tuples = String::new();
        for i in 0..3000i64 {
            let n = base + i;
            let v: Option<String> = if i % 997 == 0 {
                None
            } else if i % 991 == 0 {
                Some(String::new())
            } else {
                Some(format!("val-{:03}", i % 50))
            };
            if i > 0 {
                tuples.push(',');
            }
            let lit = v.as_ref().map_or("NULL".to_string(), |s| format!("'{s}'"));
            tuples.push_str(&format!("('{date} 10:00:00', {lit}, {n})"));
            all.push((v, n));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {tuples}"))
            .expect("seed partition");
    }
    // GROUP BY: one group per distinct string across partitions.
    let mut counts: std::collections::HashMap<Option<String>, i64> = Default::default();
    for (v, _) in &all {
        *counts.entry(v.clone()).or_default() += 1;
    }
    let grouped = text_rows(
        &engine,
        "SELECT txt, COUNT(*) FROM t GROUP BY txt ORDER BY txt",
    );
    assert_eq!(
        grouped.len(),
        counts.len(),
        "one group per distinct across partitions: {grouped:?}"
    );
    for row in &grouped {
        let key = row[0].clone();
        assert_eq!(
            row[1].as_deref(),
            Some(counts[&key].to_string().as_str()),
            "group count for {key:?}"
        );
    }
    // ORDER BY txt, n: full expected order (NULL last, then txt, n).
    let mut expected = all.clone();
    expected.sort_by(|a, b| match (&a.0, &b.0) {
        (None, None) => a.1.cmp(&b.1),
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (Some(_), None) => std::cmp::Ordering::Less,
        (Some(x), Some(y)) => x.cmp(y).then(a.1.cmp(&b.1)),
    });
    let got = text_rows(&engine, "SELECT txt, n FROM t ORDER BY txt, n");
    assert_eq!(got.len(), expected.len(), "order by row count");
    for (row, (txt, n)) in got.iter().zip(&expected) {
        assert_eq!(&row[0], txt, "order by txt at n={n}");
        assert_eq!(
            row[1].as_deref(),
            Some(n.to_string().as_str()),
            "order by n"
        );
    }
    // DESC + LIMIT (top-k path): engine default puts NULLs first
    // in DESC; n ascending within equal txt.
    let desc = text_rows(&engine, "SELECT txt, n FROM t ORDER BY txt DESC, n LIMIT 3");
    let mut tail: Vec<_> = all.iter().collect();
    tail.sort_by(|a, b| match (&a.0, &b.0) {
        (None, None) => a.1.cmp(&b.1),
        (None, Some(_)) => std::cmp::Ordering::Less,
        (Some(_), None) => std::cmp::Ordering::Greater,
        (Some(x), Some(y)) => y.cmp(x).then(a.1.cmp(&b.1)),
    });
    let tail: Vec<_> = tail.into_iter().take(3).collect();
    assert_eq!(desc.len(), 3);
    for (row, (txt, n)) in desc.iter().zip(&tail) {
        assert_eq!(&row[0], txt);
        assert_eq!(row[1].as_deref(), Some(n.to_string().as_str()));
    }
}

#[test]
fn planted_text_sidecars_without_checksums_never_serve_wrong_rows_290() {
    // Issue #290: cold TEXT sidecars (`.tid`/`.tdict`/`.tgi`) must
    // never return wrong rows when stale or damaged. On this tree
    // the live reader derives TEXT ids from the offsets+blob pair
    // and ignores those files, so answers stay exact; the offline
    // audit must still flag an uncertified or incomplete sidecar
    // triple (a stray sidecar must not silently travel through
    // verify-data/backup into a build that trusts it). `.checksums`
    // is removed in both attack cases, matching the issue's
    // reproduced setup. N = 3 scenarios (foreign triple, lone
    // damaged `.tid`, clean control).
    fn build(root: &std::path::Path) {
        let engine = Engine::open(root).expect("open engine");
        engine
            .execute(
                "CREATE TABLE tt (ts TIMESTAMP, col TEXT, sym SYMBOL, n LONG) CLUSTER BY (sym)",
            )
            .expect("create");
        let mut tuples = String::new();
        for i in 0..600i64 {
            if i > 0 {
                tuples.push(',');
            }
            let v = if i % 20 == 0 {
                "swapped".to_string()
            } else {
                format!("v{:02}", i % 20)
            };
            tuples.push_str(&format!(
                "('2026-12-11 10:00:{:02}', '{v}', 'S{}', {i})",
                i % 60,
                i % 3
            ));
        }
        engine
            .execute(&format!("INSERT INTO tt VALUES {tuples}"))
            .expect("insert");
        engine
            .execute("SEAL TABLE tt FOR DATE '2026-12-11'")
            .expect("seal");
        drop(engine);
    }

    fn storage_dirs(root: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut dirs: Vec<std::path::PathBuf> = find_files(root, "col~var")
            .iter()
            .filter_map(|p| p.parent().map(|d| d.to_path_buf()))
            .collect();
        dirs.sort();
        dirs.dedup();
        assert!(!dirs.is_empty(), "sealed col blob exists under {root:?}");
        dirs
    }

    fn strip_checksums(root: &std::path::Path) {
        for cs in find_files(root, ".checksums") {
            std::fs::remove_file(&cs).expect("remove .checksums");
        }
    }

    fn assert_exact(root: &std::path::Path, where_: &str) {
        let engine = Engine::open(root).expect("reopen engine");
        assert_eq!(
            one(&engine, "SELECT COUNT(*) FROM tt WHERE col = 'swapped'").as_deref(),
            Some("30"),
            "{where_}: swapped count"
        );
        assert_eq!(
            one(&engine, "SELECT COUNT(*) FROM tt WHERE col = 'v01'").as_deref(),
            Some("30"),
            "{where_}: v01 count"
        );
        assert_eq!(
            one(&engine, "SELECT COUNT(DISTINCT col) FROM tt").as_deref(),
            Some("20"),
            "{where_}: distinct count"
        );
        let grouped = text_rows(
            &engine,
            "SELECT col, COUNT(*) FROM tt GROUP BY col ORDER BY col",
        );
        assert_eq!(grouped.len(), 20, "{where_}: group count {grouped:?}");
        assert!(
            grouped
                .iter()
                .any(|r| r[0].as_deref() == Some("swapped") && r[1].as_deref() == Some("30")),
            "{where_}: swapped group present {grouped:?}"
        );
        drop(engine);
    }

    let mut cases = 0usize;

    // Foreign-generation triple: same row count, different mapping
    // (every id points at entry 7), no `.checksums`, no `text_dict`
    // record in `.attrs`.
    {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        build(&root);
        strip_checksums(&root);
        let mut tid = Vec::with_capacity(600 * 4);
        for _ in 0..600 {
            tid.extend_from_slice(&7u32.to_le_bytes());
        }
        for d in storage_dirs(&root) {
            std::fs::write(d.join("col.tid"), &tid).expect("plant foreign .tid");
            std::fs::write(d.join("col.tdict"), b"foreign-0\nforeign-1\nforeign-7\n")
                .expect("plant foreign .tdict");
            std::fs::write(d.join("col.tgi"), vec![0xABu8; 64]).expect("plant foreign .tgi");
        }
        assert_exact(&root, "foreign triple");
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        let flagged = reports.iter().any(|(_, r)| {
            r.meta_issues
                .iter()
                .any(|m| m.contains(".tid") && m.contains("sidecar"))
        });
        assert!(
            flagged,
            "foreign triple: verify-data must flag uncertified TEXT sidecars: {reports:?}"
        );
    }

    // Lone damaged `.tid` (incomplete triple, byte-flipped content).
    {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        build(&root);
        strip_checksums(&root);
        for d in storage_dirs(&root) {
            std::fs::write(d.join("col.tid"), vec![0xFFu8; 2400]).expect("plant damaged .tid");
        }
        assert_exact(&root, "lone damaged .tid");
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        let flagged = reports.iter().any(|(_, r)| {
            r.meta_issues
                .iter()
                .any(|m| m.contains(".tid") && m.contains("sidecar"))
        });
        assert!(
            flagged,
            "lone .tid: verify-data must flag incomplete/uncertified TEXT sidecar: {reports:?}"
        );
    }

    // Clean control: no sidecars at all (and no `.checksums`) must
    // verify clean and answer exactly — never used to flag a
    // healthy tree.
    {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        build(&root);
        strip_checksums(&root);
        assert_exact(&root, "clean control");
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        assert!(
            reports.iter().all(|(_, r)| r.is_clean()),
            "clean control must verify clean: {reports:?}"
        );
    }
    eprintln!("text sidecar scenarios examined: N={cases}");
    assert_eq!(cases, 3);
}

#[test]
fn sealed_text_dict_attrs_verify_and_backup_289() {
    // Issue #289: a sealed low-cardinality TEXT partition whose
    // `.attrs` carries a `text_dict <cols>` line (the record the
    // sealed-TEXT writer publishes) must pass verify-data and be
    // backup-able; a `text_dict` line naming a non-TEXT column, or
    // one whose `#end` CRC trailer is stale, must still be refused
    // by both. N = 3 scenarios (valid, wrong-type, bad-CRC).
    fn build(root: &std::path::Path) {
        let engine = Engine::open(root).expect("open engine");
        engine
            .execute(
                "CREATE TABLE tt (ts TIMESTAMP, col TEXT, vc VARCHAR(100), sym SYMBOL, n LONG) \
                 CLUSTER BY (sym)",
            )
            .expect("create");
        let mut tuples = String::new();
        for i in 0..40i64 {
            if i > 0 {
                tuples.push(',');
            }
            tuples.push_str(&format!(
                "('2026-12-11 10:00:{:02}', 'v{}', 'w{}', 'S{}', {i})",
                i % 60,
                i % 4,
                i % 3,
                i % 2
            ));
        }
        engine
            .execute(&format!("INSERT INTO tt VALUES {tuples}"))
            .expect("insert");
        engine
            .execute("SEAL TABLE tt FOR DATE '2026-12-11'")
            .expect("seal");
        drop(engine);
    }

    fn inject_text_dict(root: &std::path::Path, token: &str, recompute_crc: bool) {
        let files = find_files(root, ".attrs");
        assert!(
            !files.is_empty(),
            "sealed partition has .attrs under {root:?}"
        );
        for path in &files {
            let text = std::fs::read_to_string(path).expect("read .attrs");
            let (body, trailer) = match text.rfind("\n#end ") {
                Some(idx) => (&text[..idx + 1], text[idx + 6..].trim().to_string()),
                None => (text.as_str(), String::new()),
            };
            let mut out = format!("{body}text_dict {token}\n");
            if recompute_crc {
                let crc = esuyo_tsdb::ops::crc32c(out.as_bytes());
                out.push_str(&format!("#end {crc:08x}\n"));
            } else {
                out.push_str(&format!("#end {trailer}\n"));
            }
            std::fs::write(path, out).expect("write .attrs with text_dict");
        }
    }

    fn unlock(root: &std::path::Path) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            match esuyo_tsdb::Database::lock_data_dir(root) {
                Ok(guard) => {
                    drop(guard);
                    break;
                }
                Err(_) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "data dir stayed locked"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            }
        }
    }

    let mut cases = 0usize;

    // Valid record: verify clean, backup + restore succeed and
    // the restored copy answers exactly.
    {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        build(&root);
        inject_text_dict(&root, "col,vc", true);
        unlock(&root);
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        assert!(
            reports.iter().all(|(_, r)| r.is_clean()),
            "valid text_dict .attrs must verify clean: {reports:?}"
        );
        let backup = dir.path().join("backup");
        esuyo_tsdb::ops::backup_data_dir(&root, &backup)
            .expect("backup must accept a valid text_dict .attrs");
        let restored = dir.path().join("restored");
        esuyo_tsdb::ops::restore_backup(&backup, &restored).expect("restore");
        let engine = Engine::open(&restored).expect("open restored");
        assert_eq!(
            one(&engine, "SELECT COUNT(*) FROM tt WHERE col = 'v1'").as_deref(),
            Some("10"),
            "restored answers exact"
        );
        assert_eq!(
            one(&engine, "SELECT COUNT(*) FROM tt WHERE vc = 'w2'").as_deref(),
            Some("13"),
            "restored vc answers exact"
        );
        drop(engine);
    }

    // Damaged semantics: the record names a LONG column. Verify
    // must flag it and backup must refuse.
    {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        build(&root);
        inject_text_dict(&root, "col,n", true);
        unlock(&root);
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        let flagged = reports.iter().any(|(_, r)| {
            r.meta_issues
                .iter()
                .any(|m| m.contains("text_dict") && m.contains("not a text column"))
        });
        assert!(
            flagged,
            "text_dict naming a LONG column must flag in verify-data: {reports:?}"
        );
        let dest = dir.path().join("backup");
        let err = esuyo_tsdb::ops::backup_data_dir(&root, &dest)
            .expect_err("backup must refuse a text_dict naming a non-TEXT column");
        assert!(
            format!("{err}").contains("text_dict") || format!("{err:?}").contains("text_dict"),
            "backup refusal must name text_dict: {err:?}"
        );
    }

    // Damaged bytes: valid-looking record, stale `#end` trailer.
    {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        build(&root);
        inject_text_dict(&root, "col,vc", false);
        unlock(&root);
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        let flagged = reports.iter().any(|(_, r)| {
            r.meta_issues
                .iter()
                .any(|m| m.contains(".attrs") && m.contains("CRC"))
        });
        assert!(
            flagged,
            "CRC-stale text_dict .attrs must flag in verify-data: {reports:?}"
        );
        let dest = dir.path().join("backup");
        assert!(
            esuyo_tsdb::ops::backup_data_dir(&root, &dest).is_err(),
            "backup must refuse a CRC-stale text_dict .attrs"
        );
    }
    eprintln!("text_dict verify/backup scenarios examined: N={cases}");
    assert_eq!(cases, 3);
}

#[test]
fn dotted_column_names_are_not_text_sidecars_565() {
    // Issue #565 (review of #290): legal quoted dotted column names
    // (`"col.tid"` etc. next to `col TEXT`) are real column files,
    // not derived TEXT sidecars, and must verify clean. N = 2 cases
    // (all three dotted names checksumless; one dotted name sealed
    // with `.checksums`).
    let mut cases = 0usize;

    {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open engine");
        engine
            .execute(
                "CREATE TABLE t (ts TIMESTAMP, col TEXT, \"col.tid\" LONG, \"col.tdict\" LONG, \"col.tgi\" LONG)",
            )
            .expect("create dotted");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'legal', 1, 2, 3)")
            .expect("insert dotted");
        drop(engine);
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        assert!(
            reports.iter().all(|(_, r)| r.is_clean()),
            "dotted columns (checksumless) must verify clean: {reports:?}"
        );
        let engine = Engine::open(&root).expect("reopen engine");
        assert_eq!(
            one(&engine, "SELECT \"col.tid\" FROM t").as_deref(),
            Some("1"),
            "dotted column answers exact"
        );
        drop(engine);
    }

    {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open engine");
        engine
            .execute(
                "CREATE TABLE t (ts TIMESTAMP, col TEXT, \"col.tid\" LONG, sym SYMBOL) CLUSTER BY (sym)",
            )
            .expect("create dotted single");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'legal', 1, 'S1')")
            .expect("insert dotted single");
        engine
            .execute("SEAL TABLE t FOR DATE '2026-12-11'")
            .expect("seal dotted single");
        drop(engine);
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        assert!(
            reports.iter().all(|(_, r)| r.is_clean()),
            "dotted column (sealed) must verify clean: {reports:?}"
        );
    }
    eprintln!("dotted column collision scenarios examined: N={cases}");
    assert_eq!(cases, 2);
}

#[test]
fn dotted_gidx_column_survives_reopen_and_grouped_queries_565() {
    // Issue #565, writer side: a real column named "sym.gidx" next
    // to `sym SYMBOL` must survive recovery (which discards stale
    // `<col>.gidx` files) and grouped-index use (which persists
    // `<col>.gidx`) with its values intact.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open engine");
        engine
            .execute(
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, \"sym.gidx\" LONG) CLUSTER BY (sym)",
            )
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 10), \
                 ('2026-12-11 10:00:01', 'MSFT', 20), \
                 ('2026-12-11 10:00:02', 'AAPL', 30), \
                 ('2026-12-11 10:00:03', 'AAPL', 40)",
            )
            .expect("insert");
        engine
            .execute("SEAL TABLE t FOR DATE '2026-12-11'")
            .expect("seal");
        drop(engine);
    }
    let engine = Engine::open(&root).expect("reopen engine");
    let rows = text_rows(&engine, "SELECT \"sym.gidx\" FROM t ORDER BY ts");
    assert_eq!(
        rows,
        vec![
            vec![Some("10".to_string())],
            vec![Some("20".to_string())],
            vec![Some("30".to_string())],
            vec![Some("40".to_string())],
        ],
        "dotted .gidx column values must survive reopen: {rows:?}"
    );
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t WHERE sym = 'AAPL'").as_deref(),
        Some("3"),
        "grouped SYMBOL query exact"
    );
    drop(engine);
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "dotted .gidx column tree must verify clean: {reports:?}"
    );
}

#[test]
fn dotted_columns_survive_rewrite_paths_566() {
    // Issue #566/#565 source fix: column file names are escaped
    // stems, so dotted columns colliding with derived names
    // (`.tid`, `.gidx`, `.parted`) keep their data through recovery
    // (reopen), ALTER ADD/DROP/RENAME, VACUUM, COMPRESS, tiering
    // MOVE, and backup/restore — and verify clean throughout.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let warm = dir.path().join("warm");
    let open = |warm: &std::path::Path| {
        Engine::open_with_options(
            &root,
            EngineOptions {
                tiers: vec![("warm".to_string(), warm.to_path_buf())],
                ..Default::default()
            },
        )
        .expect("open engine")
    };
    let check = |engine: &Engine, where_: &str| {
        let rows = text_rows(
            engine,
            "SELECT col, \"col.tid\", \"sym.gidx2\", \"col.tdict\" FROM t ORDER BY \"col.tid\"",
        );
        assert_eq!(
            rows,
            vec![
                vec![
                    Some("a0".into()),
                    Some("100".into()),
                    Some("1000".into()),
                    Some("7".into())
                ],
                vec![
                    Some("patched".into()),
                    Some("102".into()),
                    Some("1002".into()),
                    Some("7".into())
                ],
                vec![
                    Some("b0".into()),
                    Some("200".into()),
                    Some("2000".into()),
                    Some("7".into())
                ],
                vec![
                    Some("b1".into()),
                    Some("201".into()),
                    Some("2001".into()),
                    Some("7".into())
                ],
                vec![
                    Some("b2".into()),
                    Some("202".into()),
                    Some("2002".into()),
                    Some("99".into())
                ],
            ],
            "{where_}: dotted column answers exact"
        );
    };
    let verify_clean = |where_: &str| {
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
        assert!(
            reports.iter().all(|(_, r)| r.is_clean()),
            "{where_}: must verify clean: {reports:?}"
        );
    };

    let engine = open(&warm);
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, col TEXT, sym SYMBOL, \
             \"col.tid\" LONG, \"sym.gidx\" LONG, \"sym.parted\" LONG) \
             CLUSTER BY (sym)",
        )
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-12-10 10:00:00', 'a0', 'S0', 100, 1000, 10000), \
             ('2026-12-10 10:00:01', 'a1', 'S1', 101, 1001, 10001), \
             ('2026-12-10 10:00:02', 'a2', 'S0', 102, 1002, 10002), \
             ('2026-12-11 10:00:00', 'b0', 'S1', 200, 2000, 20000), \
             ('2026-12-11 10:00:01', 'b1', 'S0', 201, 2001, 20001)",
        )
        .expect("insert");
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-10'")
        .expect("seal 10");
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal 11");
    // ALTER ADD a colliding dotted column, then write to it.
    engine
        .execute("ALTER TABLE t ADD COLUMN \"col.tdict\" LONG DEFAULT 7")
        .expect("alter add dotted");
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:02', 'b2', 'S1', 202, 2002, 20002, 99)",
        )
        .expect("insert after add");
    // ALTER RENAME a dotted column.
    engine
        .execute("ALTER TABLE t RENAME COLUMN \"sym.gidx\" TO \"sym.gidx2\"")
        .expect("alter rename dotted");
    // UPDATE overlay + DELETE, then VACUUM (compaction rewrite).
    engine
        .execute("UPDATE t SET col = 'patched' WHERE \"col.tid\" = 102")
        .expect("update");
    engine
        .execute("DELETE FROM t WHERE \"col.tid\" = 101")
        .expect("delete");
    engine
        .execute("VACUUM TABLE t FOR DATE '2026-12-10'")
        .expect("vacuum");
    // COMPRESS + tier MOVE warm and back (older sealed date).
    engine
        .execute("COMPRESS TABLE t FOR DATE '2026-12-10'")
        .expect("compress");
    engine
        .execute("MOVE PARTITION '2026-12-10' TO TIER warm")
        .expect("tier warm");
    check(&engine, "in warm tier");
    engine
        .execute("MOVE PARTITION '2026-12-10' TO TIER hot")
        .expect("tier hot");
    // ALTER DROP a dotted column.
    engine
        .execute("ALTER TABLE t DROP COLUMN \"sym.parted\"")
        .expect("alter drop dotted");
    check(&engine, "after rewrites");
    drop(engine);
    verify_clean("after rewrites");

    // Recovery: reopen must keep every dotted value.
    let engine = open(&warm);
    check(&engine, "after reopen (recovery)");
    drop(engine);
    verify_clean("after reopen");

    // Backup/restore round-trip (offline backup of the stopped dir).
    let engine = open(&warm);
    check(&engine, "before backup");
    drop(engine);
    {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            match esuyo_tsdb::Database::lock_data_dir(&root) {
                Ok(guard) => {
                    drop(guard);
                    break;
                }
                Err(_) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "data dir stayed locked"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            }
        }
    }
    let backup = dir.path().join("backup");
    esuyo_tsdb::ops::backup_data_dir(&root, &backup).expect("offline backup");
    let restored = dir.path().join("restored");
    esuyo_tsdb::ops::restore_backup(&backup, &restored).expect("restore");
    let engine = Engine::open(&restored).expect("open restored");
    let rows = text_rows(
        &engine,
        "SELECT col, \"col.tid\", \"sym.gidx2\", \"col.tdict\" FROM t ORDER BY \"col.tid\"",
    );
    assert_eq!(rows.len(), 5, "restored row count: {rows:?}");
    assert_eq!(
        rows[4],
        vec![
            Some("b2".to_string()),
            Some("202".to_string()),
            Some("2002".to_string()),
            Some("99".to_string())
        ],
        "restored dotted answers exact"
    );
    drop(engine);
    let reports = esuyo_tsdb::verify_data_dir(&restored).expect("verify restored");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "restored tree must verify clean: {reports:?}"
    );
}

#[test]
fn snapshot_with_dotted_columns_succeeds_572() {
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    use esuyo_tsdb::repl::state::{ReplConfig, Role};
    use esuyo_tsdb::ReplState;
    use std::sync::Arc;

    fn repl_engine(
        root: &std::path::Path,
        role: Role,
        node: &str,
    ) -> (Arc<Engine>, Arc<ReplState>) {
        std::fs::create_dir_all(root).expect("root dir");
        let cfg = ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
        let _ = state.set_role(role);
        let engine = Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("open repl engine");
        (Arc::new(engine), state)
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("leader");
    let (leader, lstate) = repl_engine(&root, Role::Leader, "l572");
    leader
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, \"col.tid\" LONG)")
        .expect("create dotted");
    leader
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 11), \
             ('2026-12-11 10:00:01', 'S1', 22)",
        )
        .expect("insert dotted");
    let snap = dir.path().join("snap-t");
    let manifest =
        create_snapshot(&leader, &lstate, &snap).expect("snapshot of dotted table must succeed");
    let froot = dir.path().join("follower");
    let (follower, fstate) = repl_engine(&froot, Role::Replica, "f572");
    install_snapshot(&follower, &fstate, &snap, &manifest, false).expect("dotted install");
    let rows = text_rows(&follower, "SELECT \"col.tid\" FROM t ORDER BY \"col.tid\"");
    assert_eq!(
        rows,
        vec![vec![Some("11".to_string())], vec![Some("22".to_string())]],
        "dotted snapshot install must reproduce exact rows"
    );
}

#[test]
fn repair_sealed_generation_restamps_checksums_570() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, \"sym.gidx\" LONG DEFAULT 9) \
             CLUSTER BY (sym)",
        )
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 42), \
             ('2026-12-11 10:00:01', 'S1', 43)",
        )
        .expect("insert");
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal");
    let file = find_file(&root, "sym%2Egidx").expect("encoded column file");
    std::fs::remove_file(&file).expect("delete encoded column file");
    engine
        .execute("ALTER TABLE t REPAIR PARTITIONS")
        .expect("repair");
    let repaired = find_file(&root, "sym%2Egidx").expect("repair recreated file");
    assert_eq!(
        std::fs::metadata(&repaired).unwrap().len(),
        16,
        "repair filled 2 default LONGs"
    );
    let rows = text_rows(&engine, "SELECT \"sym.gidx\" FROM t ORDER BY ts");
    assert_eq!(
        rows,
        vec![vec![Some("9".to_string())], vec![Some("9".to_string())]],
        "repaired values are the column defaults"
    );
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "sealed REPAIR must leave .checksums certifying the filled file: {reports:?}"
    );
}

#[test]
fn escaped_name_too_long_is_a_clear_sql_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    // 250 chars with 50 dots: escaped stem is 350 bytes > NAME_MAX 255.
    let mut dotted = String::new();
    for i in 0..50 {
        dotted.push_str(&format!("{}a.", i % 10));
    }
    dotted.push_str(&"x".repeat(100));
    assert_eq!(dotted.len(), 250);
    let create_err = engine
        .execute(&format!(
            "CREATE TABLE over_t (ts TIMESTAMP, \"{dotted}\" LONG)"
        ))
        .unwrap_err()
        .to_string();
    assert!(
        create_err.contains("too long") && !create_err.contains("os error"),
        "CREATE with over-limit escaped name must fail with a clear name-length error, got: {create_err}"
    );
    engine
        .execute("CREATE TABLE control (ts TIMESTAMP, v LONG)")
        .expect("create control");
    let alter_err = engine
        .execute(&format!(
            "ALTER TABLE control ADD COLUMN \"{dotted}\" LONG DEFAULT 3"
        ))
        .unwrap_err()
        .to_string();
    assert!(
        alter_err.contains("too long") && !alter_err.contains("os error"),
        "ALTER ADD with over-limit escaped name must fail clearly, got: {alter_err}"
    );
    // #581: a 250-char undotted name no longer slips through — the
    // escaped stem must leave room for derived suffixes
    // (NAME_MAX 255 - longest derived overhead 47 = 208), so 250 is
    // rejected up front with the same clear length error.
    let over = "a".repeat(250);
    let over_err = engine
        .execute(&format!(
            "CREATE TABLE over_t2 (ts TIMESTAMP, \"{over}\" LONG)"
        ))
        .unwrap_err()
        .to_string();
    assert!(
        over_err.contains("too long") && !over_err.contains("os error"),
        "250-byte undotted name must fail with a clear name-length error, got: {over_err}"
    );
    // A name exactly at the 208-byte bound fits and keeps working.
    let plain = "a".repeat(208);
    engine
        .execute(&format!(
            "CREATE TABLE plain_t (ts TIMESTAMP, \"{plain}\" LONG)"
        ))
        .expect("208-byte undotted name still works");
    assert!(
        find_file(&root, &plain).is_some(),
        "plain column file exists"
    );
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "tree must verify clean after rejected DDL: {reports:?}"
    );
}

/// #581: a column whose escaped stem is exactly at the bound
/// (255 - longest derived overhead = 208 bytes) must survive every
/// operation that derives file names from it — insert (segment +
/// `~var` blob files), ALTER ADD/RENAME COLUMN, SEAL (sidecars),
/// COMPRESS (`.cz` staging) — and an over-bound rename or index
/// name must be refused atomically with a clear length error, not
/// an OS error part-way through.
#[test]
fn boundary_named_text_column_survives_derived_operations_581() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    let col = "a".repeat(208);
    engine
        .execute(&format!(
            "CREATE TABLE bound_t (ts TIMESTAMP, sym SYMBOL, \"{col}\" TEXT, v LONG) \
             CLUSTER BY (sym)"
        ))
        .expect("create at-bound text column");
    engine
        .execute(
            "INSERT INTO bound_t VALUES ('2026-12-10 10:00:00', 'S0', 'hello', 7), \
             ('2026-12-10 10:00:01', 'S1', 'world', 8), \
             ('2026-12-11 10:00:00', 'S0', 'again', 9)",
        )
        .expect("insert exercises segment + blob naming");
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT \"{col}\", v FROM bound_t ORDER BY ts")
        ),
        vec![
            vec![Some("hello".to_string()), Some("7".to_string())],
            vec![Some("world".to_string()), Some("8".to_string())],
            vec![Some("again".to_string()), Some("9".to_string())],
        ]
    );
    engine
        .execute("ALTER TABLE bound_t ADD COLUMN extra LONG DEFAULT 5")
        .expect("alter add");
    engine
        .execute("CREATE INDEX ix_bound ON bound_t (v)")
        .expect("create index");
    engine
        .execute("SEAL TABLE bound_t FOR DATE '2026-12-10'")
        .expect("seal exercises sidecar naming");
    // COMPRESS refuses the newest still-open partition by design;
    // compress the sealed older date instead.
    engine
        .execute("COMPRESS TABLE bound_t FOR DATE '2026-12-10'")
        .expect("compress exercises .cz staging naming");
    let renamed = "b".repeat(208);
    engine
        .execute(&format!(
            "ALTER TABLE bound_t RENAME COLUMN extra TO \"{renamed}\""
        ))
        .expect("rename column to at-bound name");
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT \"{col}\", \"{renamed}\" FROM bound_t ORDER BY ts")
        ),
        vec![
            vec![Some("hello".to_string()), Some("5".to_string())],
            vec![Some("world".to_string()), Some("5".to_string())],
            vec![Some("again".to_string()), Some("5".to_string())],
        ],
        "values survive seal + compress + rename"
    );
    // Over-bound rename: refused atomically, old name still works.
    let over = "c".repeat(209);
    let rename_err = engine
        .execute(&format!(
            "ALTER TABLE bound_t RENAME COLUMN \"{col}\" TO \"{over}\""
        ))
        .unwrap_err()
        .to_string();
    assert!(
        rename_err.contains("too long") && !rename_err.contains("os error"),
        "over-bound rename must fail with a clear name-length error, got: {rename_err}"
    );
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT \"{col}\" FROM bound_t ORDER BY ts")
        ),
        vec![
            vec![Some("hello".to_string())],
            vec![Some("world".to_string())],
            vec![Some("again".to_string())]
        ],
        "refused rename left the column untouched"
    );
    // Over-bound index name: refused at CREATE INDEX.
    let index_err = engine
        .execute(&format!("CREATE INDEX \"{over}\" ON bound_t (v)"))
        .unwrap_err()
        .to_string();
    assert!(
        index_err.contains("too long") && !index_err.contains("os error"),
        "over-bound index name must fail clearly, got: {index_err}"
    );
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "tree must verify clean after seal/compress/rename: {reports:?}"
    );
    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT \"{col}\" FROM bound_t ORDER BY ts")
        ),
        vec![
            vec![Some("hello".to_string())],
            vec![Some("world".to_string())],
            vec![Some("again".to_string())]
        ],
        "at-bound column survives reopen"
    );
}

#[test]
fn alter_linked_dotted_columns_checksums_exact_574() {
    // Guard for #574: ALTER with hardlinked (linked) dotted columns must
    // stamp .checksums with encoded names certifying exact bytes.
    // (The reuse-map keying itself is perf-only; its typed conversion is
    // covered by the stamp unit test in integrity.rs.)
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, \"col.tid\" LONG, v REAL) \
             CLUSTER BY (sym)",
        )
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 11, 1.5), \
             ('2026-12-11 10:00:01', 'S1', 22, 2.5)",
        )
        .expect("insert");
    engine
        .execute("ALTER TABLE t ADD COLUMN extra LONG DEFAULT 5")
        .expect("alter add");
    let rows = text_rows(
        &engine,
        "SELECT \"col.tid\", v, extra FROM t ORDER BY \"col.tid\"",
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Some("11".to_string()),
                Some("1.5".to_string()),
                Some("5".to_string())
            ],
            vec![
                Some("22".to_string()),
                Some("2.5".to_string()),
                Some("5".to_string())
            ]
        ]
    );
    let checksums = find_file(&root, ".checksums").expect("checksums sidecar");
    let text = std::fs::read_to_string(&checksums).expect("read checksums");
    assert!(
        text.contains("col%2Etid "),
        ".checksums entries must be encoded file names: {text}"
    );
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "tree must verify clean after ALTER: {reports:?}"
    );
}

fn repl_engine_r6(
    root: &std::path::Path,
    role: esuyo_tsdb::repl::state::Role,
    node: &str,
) -> (
    std::sync::Arc<Engine>,
    std::sync::Arc<esuyo_tsdb::ReplState>,
) {
    use esuyo_tsdb::repl::state::ReplConfig;
    std::fs::create_dir_all(root).expect("root dir");
    let cfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = esuyo_tsdb::ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(std::sync::Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open repl engine");
    (std::sync::Arc::new(engine), state)
}

fn exec_ok_r6(engine: &Engine, sql: &str) {
    match engine.execute(sql) {
        Ok(QueryResult::Command { .. }) | Ok(QueryResult::Rows(_)) => {}
        other => panic!("statement {sql:?} failed: {other:?}"),
    }
}

fn find_all_files(root: &std::path::Path, name: &str) -> Vec<std::path::PathBuf> {
    fn walk(dir: &std::path::Path, name: &str, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).ok().into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, name, out);
            } else if path.file_name().is_some_and(|n| n == name) {
                out.push(path);
            }
        }
    }
    let mut out = Vec::new();
    walk(root, name, &mut out);
    out.sort();
    out
}

/// #576: strict manifest verification must not double-escape the
/// already-encoded VarBlob manifest name. Dotted NUMERIC (VarBlob)
/// and dotted LONG (Fixed) strict manifests must both verify clean
/// after reopen; undotted controls behave identically.
#[test]
fn strict_manifest_dotted_columns_clean_576() {
    use esuyo_tsdb::repl::state::Role;
    for (label, col_type) in [("NUMERIC", "NUMERIC"), ("LONG", "LONG")] {
        for dotted in [true, false] {
            let col = if dotted { "n.d" } else { "nd" };
            let node = format!("r6-576-{label}-{dotted}");
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("db");
            let (engine, _state) = repl_engine_r6(&root, Role::Leader, &node);
            exec_ok_r6(
                &engine,
                &format!(
                    "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, \"{col}\" {col_type}) CLUSTER BY (sym)"
                ),
            );
            if col_type == "NUMERIC" {
                exec_ok_r6(
                    &engine,
                    "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 12.34), \
                     ('2026-12-11 10:00:01', 'S1', 56.78)",
                );
            } else {
                exec_ok_r6(
                    &engine,
                    "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 1234), \
                     ('2026-12-11 10:00:01', 'S1', 5678)",
                );
            }
            exec_ok_r6(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
            drop(engine);
            drop(_state);
            let (engine2, _state2) = repl_engine_r6(&root, Role::Leader, &node);
            // Startup WAL replay certifies a strict .manifest; poll
            // briefly for it to land on the sealed generation.
            let mut manifest_found = false;
            for _ in 0..50 {
                if find_all_files(&root, ".manifest")
                    .iter()
                    .any(|p| std::fs::read_to_string(p).is_ok_and(|t| t.contains("gen-000001")))
                {
                    manifest_found = true;
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            assert!(
                manifest_found,
                "{label} dotted={dotted}: strict manifest must exist"
            );
            let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
            assert!(
                reports.iter().all(|r| r.1.is_clean()),
                "{label} dotted={dotted}: strict manifest must verify clean: {reports:?}"
            );
            drop(engine2);
        }
    }
}

/// #575 twin: REPAIR on a sealed generation must refuse (naming the
/// file) when a surviving column's bytes no longer match the sealed
/// `.checksums`, instead of re-certifying the damage. Dotted and
/// undotted twins must refuse identically.
#[test]
fn repair_refuses_damaged_sealed_twin_575() {
    for (gidx_col, gidx_file) in [("sym.gidx", "sym%2Egidx"), ("sgidx", "sgidx")] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        exec_ok_r6(
            &engine,
            &format!(
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, \"{gidx_col}\" LONG DEFAULT 9, \
                 v LONG DEFAULT 7) CLUSTER BY (sym)"
            ),
        );
        exec_ok_r6(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 42, 100), \
             ('2026-12-11 10:00:01', 'S1', 43, 200)",
        );
        exec_ok_r6(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
        let gidx = find_file(&root, gidx_file).expect("sealed column file");
        let mut bytes = std::fs::read(&gidx).expect("read");
        bytes[0] ^= 0x5A;
        std::fs::write(&gidx, &bytes).expect("flip byte");
        let damaged = esuyo_tsdb::verify_data_dir(&root).expect("verify damaged");
        assert!(
            damaged.iter().any(|(_, r)| !r.is_clean()),
            "{gidx_col}: verify must flag the flipped sealed byte (negative control)"
        );
        let v = find_file(&root, "v").expect("v file");
        std::fs::remove_file(&v).expect("delete v");
        let err = engine
            .execute("ALTER TABLE t REPAIR PARTITIONS")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(gidx_file),
            "{gidx_col}: REPAIR must refuse naming the damaged file, got: {err}"
        );
        let after = esuyo_tsdb::verify_data_dir(&root).expect("verify after refused repair");
        assert!(
            after.iter().any(|(_, r)| !r.is_clean()),
            "{gidx_col}: damage must stay flagged after refused REPAIR"
        );
    }
}

/// Advisor finding A twin: with only a `.checksums` sidecar recorded
/// (no applying manifest), a flipped sealed byte must make certify
/// refuse — for dotted names exactly as for undotted. (Pre-fix the
/// sidecar lookup by logical name misses for dotted Fixed columns,
/// so the damaged bytes get re-certified.)
#[test]
fn certify_refuses_flipped_dotted_sidecar_only_a() {
    use esuyo_tsdb::repl::state::Role;
    for (col, file) in [("a.b", "a%2Eb"), ("ab", "ab")] {
        let node = format!("r6-a-{col}");
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state) = repl_engine_r6(&root, Role::Leader, &node);
        exec_ok_r6(
            &engine,
            &format!("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, \"{col}\" LONG) CLUSTER BY (sym)"),
        );
        exec_ok_r6(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 42), \
             ('2026-12-11 10:00:01', 'S1', 43)",
        );
        exec_ok_r6(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
        drop(engine);
        drop(state);
        // Damage one sealed byte; remove any strict manifest so the
        // .checksums sidecar is the only recorded certification.
        let fpath = find_file(&root, file).expect("sealed column file");
        let mut bytes = std::fs::read(&fpath).expect("read");
        bytes[0] ^= 0x5A;
        std::fs::write(&fpath, &bytes).expect("flip byte");
        for m in find_all_files(&root, ".manifest") {
            std::fs::remove_file(&m).expect("remove manifest");
        }
        let damaged = esuyo_tsdb::verify_data_dir(&root).expect("verify damaged");
        assert!(
            damaged.iter().any(|(_, r)| !r.is_clean()),
            "{col}: verify must flag the flip before reopen (negative control)"
        );
        // Reopen: startup replay checkpoint certifies. It must refuse
        // over the flipped byte and leave the sidecar untouched.
        let sidecar_before =
            std::fs::read(find_file(&root, ".checksums").expect("sidecar")).expect("read sidecar");
        let (engine2, _state2) = repl_engine_r6(&root, Role::Leader, &node);
        std::thread::sleep(std::time::Duration::from_millis(300));
        let after = esuyo_tsdb::verify_data_dir(&root).expect("verify after reopen");
        assert!(
            after.iter().any(|(_, r)| !r.is_clean()),
            "{col}: flipped sealed byte must stay flagged after certify (no re-certification)"
        );
        let sidecar_after =
            std::fs::read(find_file(&root, ".checksums").expect("sidecar")).expect("read sidecar");
        assert_eq!(
            sidecar_before, sidecar_after,
            "{col}: refused certify must leave .checksums untouched"
        );
        drop(engine2);
    }
}

fn copy_tree(src: &std::path::Path, dst: &std::path::Path) {
    std::fs::create_dir_all(dst).expect("dst dir");
    for entry in std::fs::read_dir(src).expect("read src").flatten() {
        let p = entry.path();
        let d = dst.join(entry.file_name());
        if p.is_dir() {
            copy_tree(&p, &d);
        } else {
            std::fs::copy(&p, &d).expect("copy file");
        }
    }
}

/// Twin fault injection (#575/#576 class): for every sealed column
/// file (and the sidecar), flip / truncate / delete it in a copy of
/// the tree, then run REPAIR + verify. Dotted and undotted twins
/// must reach the identical outcome classification, and a flipped
/// byte must never end up clean with changed values.
#[test]
fn fault_twin_dotted_undotted_577() {
    // (logical col name, [file names in wal order]) per twin.
    let twins: Vec<(&str, &str, &str)> = vec![
        // (numeric col, numeric offsets file, numeric blob file)
        ("n.d", "n%2Ed", "n%2Ed~var"),
        ("nd", "nd", "nd~var"),
    ];
    #[derive(Debug, PartialEq, Eq, Clone, Copy)]
    enum Fault {
        Flip,
        Truncate,
        Delete,
    }
    // One base tree per twin, built once and copied per fault.
    let mut bases: Vec<(tempfile::TempDir, std::path::PathBuf, Vec<String>)> = Vec::new();
    for (num_col, _off, _blob) in &twins {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open base");
        exec_ok_r6(
            &engine,
            &format!(
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG DEFAULT 7, \"{num_col}\" NUMERIC) \
                 CLUSTER BY (sym)"
            ),
        );
        exec_ok_r6(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 42, 12.34), \
             ('2026-12-11 10:00:01', 'S1', 43, 56.78)",
        );
        exec_ok_r6(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
        drop(engine);
        bases.push((dir, root.clone(), Vec::new()));
    }
    // Files under test per twin: map by role, not by literal name.
    let roles_for = |num_off: &str, num_blob: &str| -> Vec<(&'static str, String)> {
        vec![
            ("ts", "ts".to_string()),
            ("sym", "sym".to_string()),
            ("v", "v".to_string()),
            ("numoff", num_off.to_string()),
            ("numblob", num_blob.to_string()),
            ("sidecar", ".checksums".to_string()),
        ]
    };
    let run_case = |base_root: &std::path::Path,
                    file_name: &str,
                    fault: Fault,
                    secondary_delete: Option<&str>|
     -> (bool, bool, Option<Vec<Vec<Option<String>>>>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        copy_tree(base_root, &root);
        // Open BEFORE faulting (the rv3 shape): recovery-at-open
        // skips damaged partitions, which would mask the repair leg.
        let engine = match Engine::open(&root) {
            Ok(e) => e,
            Err(_) => return (false, false, None),
        };
        // Faults land in the sealed generation directory (the one
        // holding .checksums) — a bare name search can hit unrelated
        // empty files elsewhere in the tree.
        let storage = find_file(&root, ".checksums")
            .expect("sealed generation sidecar")
            .parent()
            .expect("storage dir")
            .to_path_buf();
        let target = Some(storage.join(file_name));
        assert!(
            target.as_ref().unwrap().exists(),
            "fault target {file_name} must exist in sealed generation"
        );
        match fault {
            Fault::Delete => {
                if let Some(p) = &target {
                    std::fs::remove_file(p).expect("delete fault file");
                }
            }
            Fault::Flip => {
                if let Some(p) = &target {
                    let mut b = std::fs::read(p).expect("read fault file");
                    if !b.is_empty() {
                        b[0] ^= 0xFF;
                        std::fs::write(p, &b).expect("flip fault file");
                    }
                }
            }
            Fault::Truncate => {
                if let Some(p) = &target {
                    let len = std::fs::metadata(p).expect("meta").len();
                    if len > 1 {
                        std::fs::OpenOptions::new()
                            .write(true)
                            .open(p)
                            .expect("open truncate")
                            .set_len(len / 2)
                            .expect("truncate");
                    }
                }
            }
        }
        // Flip/truncate alone never reaches the repair restamp (no
        // missing file to fill); deleting a second column forces the
        // fill+restamp path, the rv3/#575 shape.
        if let Some(sec) = secondary_delete {
            let p = storage.join(sec);
            if p.exists() {
                let _ = std::fs::remove_file(p);
            }
        }
        let repair_ok = engine.execute("ALTER TABLE t REPAIR PARTITIONS").is_ok();
        let clean = esuyo_tsdb::verify_data_dir(&root)
            .map(|rs| rs.iter().all(|(_, r)| r.is_clean()))
            .unwrap_or(false);
        let rows = match engine.execute("SELECT v FROM t ORDER BY ts") {
            Ok(QueryResult::Rows(rs)) => Some(rs.to_text_rows()),
            _ => None,
        };
        (repair_ok, clean, rows)
    };
    let orig_values: Vec<Vec<Option<String>>> =
        vec![vec![Some("42".to_string())], vec![Some("43".to_string())]];
    for (role_idx, role) in ["ts", "sym", "v", "numoff", "numblob", "sidecar"]
        .iter()
        .enumerate()
    {
        for fault in [Fault::Flip, Fault::Truncate, Fault::Delete] {
            let f0 = roles_for(twins[0].1, twins[0].2)[role_idx].1.clone();
            let f1 = roles_for(twins[1].1, twins[1].2)[role_idx].1.clone();
            // Secondary delete forces the fill+restamp branch on
            // flip/truncate faults (see run_case).
            let sec0 = if *role == "v" { twins[0].1 } else { "v" };
            let sec1 = if *role == "v" { twins[1].1 } else { "v" };
            let sec0 = if fault == Fault::Delete {
                None
            } else {
                Some(sec0)
            };
            let sec1 = if fault == Fault::Delete {
                None
            } else {
                Some(sec1)
            };
            let (rok0, clean0, rows0) = run_case(&bases[0].1, &f0, fault, sec0);
            let (rok1, clean1, _rows1) = run_case(&bases[1].1, &f1, fault, sec1);
            assert_eq!(
                (rok0, clean0),
                (rok1, clean1),
                "twin mismatch role={role} fault={fault:?}: dotted=({rok0},{clean0}) undotted=({rok1},{clean1})"
            );
            if fault == Fault::Flip && clean0 {
                assert_eq!(
                    rows0.as_deref(),
                    Some(orig_values.as_slice()),
                    "role={role}: flipped bytes must never verify clean with changed values"
                );
            }
        }
    }
}

/// Sealed replicated generation with a strict `.manifest` (produced by
/// startup WAL replay certification, as in production). Returns the
/// live engine plus the manifest path and its bytes.
fn sealed_setup_583(
    root: &std::path::Path,
    col: &str,
    node: &str,
) -> (
    std::sync::Arc<Engine>,
    std::sync::Arc<esuyo_tsdb::ReplState>,
    std::path::PathBuf,
    Vec<u8>,
) {
    use esuyo_tsdb::repl::state::Role;
    let (engine, state) = repl_engine_r6(root, Role::Leader, node);
    exec_ok_r6(
        &engine,
        &format!(
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, \"{col}\" LONG DEFAULT 9, \
             v LONG DEFAULT 7) CLUSTER BY (sym)"
        ),
    );
    exec_ok_r6(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 42, 100), \
         ('2026-12-11 10:00:01', 'S1', 43, 200)",
    );
    exec_ok_r6(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
    drop(engine);
    drop(state);
    let (engine, state) = repl_engine_r6(root, Role::Leader, node);
    let mut manifest = None;
    for _ in 0..50 {
        if let Some(p) = find_file(root, ".manifest") {
            if std::fs::read_to_string(&p)
                .map(|t| t.contains("gen-000001"))
                .unwrap_or(false)
            {
                manifest = Some(p);
                break;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let manifest = manifest.expect("strict manifest on gen-000001 must be produced");
    let old_manifest = std::fs::read(&manifest).expect("read manifest");
    let reports = esuyo_tsdb::verify_data_dir(root).expect("verify setup");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "sealed setup must start clean: {reports:?}"
    );
    (engine, state, manifest, old_manifest)
}

fn rows_583(engine: &Engine, col: &str) -> Vec<Vec<Option<String>>> {
    text_rows(engine, &format!("SELECT \"{col}\", v FROM t ORDER BY ts"))
}

fn expected_rows_583() -> Vec<Vec<Option<String>>> {
    vec![
        vec![Some("42".to_string()), Some("7".to_string())],
        vec![Some("43".to_string()), Some("7".to_string())],
    ]
}

/// #583: every crash point of REPAIR's publish sequence (fill tmps →
/// `.checksums` splice → fill renames → manifest retirement → schema
/// rewrite) must be recoverable by a REPAIR retry, without weakening
/// the #575 refusal of damaged sealed bytes. Intermediate states are
/// reconstructed exactly (bytes snapshotted from a completed REPAIR,
/// restored subset-wise after dropping the engine); the engine is
/// reopened after every external mutation.
#[test]
fn repair_crash_states_recover_583() {
    use esuyo_tsdb::repl::state::Role;

    // ---- Crash after renames, before manifest retirement (#583 core),
    //      dotted + undotted twins; the retry must heal by retiring the
    //      stale manifest, then reopen clean with exact rows.
    for (col, _stem, node) in [
        ("sym.gidx", "sym%2Egidx", "r7b-dotted"),
        ("sym_gidx", "sym_gidx", "r7b-undotted"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state, manifest, old_manifest) = sealed_setup_583(&root, col, node);
        let gen_dir = find_file(&root, ".checksums")
            .expect("checksums")
            .parent()
            .expect("gen dir")
            .to_path_buf();
        let v_path = gen_dir.join("v");
        std::fs::remove_file(&v_path).expect("delete v");
        drop(engine);
        drop(state);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, node);
        exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
        let spliced = std::fs::read(find_file(&root, ".checksums").expect("spliced sidecar"))
            .expect("read spliced");
        let repaired_v = std::fs::read(&v_path).expect("read repaired v");
        drop(engine);
        drop(state);
        // Consume the WAL replay of the repair record (the next open
        // replays it and checkpoint-certifies a fresh manifest);
        // only opens after that see the reconstructed stale manifest.
        let (engine, state) = repl_engine_r6(&root, Role::Leader, node);
        drop(engine);
        drop(state);
        // Reconstruct crash-B: fills + spliced sidecar in place, stale
        // strict manifest restored.
        std::fs::write(&v_path, &repaired_v).expect("restore filled v");
        std::fs::write(find_file(&root, ".checksums").expect("checksums"), &spliced)
            .expect("restore spliced checksums");
        std::fs::write(&manifest, &old_manifest).expect("restore stale manifest");
        // #586: no intent marker is written any more — the retry
        // heal is licensed by the filled file's exact expected
        // fill content, not by a marker file.
        let (engine, state) = repl_engine_r6(&root, Role::Leader, node);
        let mid = esuyo_tsdb::verify_data_dir(&root).expect("verify wedged");
        assert!(
            mid.iter().any(|(_, r)| !r.is_clean()),
            "{col}: NEGATIVE CONTROL stale manifest must be flagged: {mid:?}"
        );
        exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
        assert!(
            !manifest.exists(),
            "{col}: retry must retire the stale strict manifest (#583)"
        );
        drop(engine);
        drop(state);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, node);
        let after = esuyo_tsdb::verify_data_dir(&root).expect("verify healed");
        assert!(
            after.iter().all(|(_, r)| r.is_clean()),
            "{col}: healed tree must verify clean: {after:?}"
        );
        assert_eq!(rows_583(&engine, col), expected_rows_583(), "{col} rows");
        drop(engine);
        drop(state);
    }

    // ---- Crash after the splice, before the renames: boot must not
    //      truncate healthy columns, and the retry completes the fills.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state, manifest, old_manifest) = sealed_setup_583(&root, "sym.gidx", "r7a");
        let gen_dir = find_file(&root, ".checksums")
            .expect("checksums")
            .parent()
            .expect("gen dir")
            .to_path_buf();
        let v_path = gen_dir.join("v");
        let gidx_path = gen_dir.join("sym%2Egidx");
        std::fs::remove_file(&v_path).expect("delete v");
        drop(engine);
        drop(state);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7a");
        exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
        let spliced = std::fs::read(find_file(&root, ".checksums").expect("spliced sidecar"))
            .expect("read spliced");
        drop(engine);
        drop(state);
        std::fs::remove_file(&v_path).expect("unfill v (crash A)");
        std::fs::write(find_file(&root, ".checksums").expect("checksums"), &spliced)
            .expect("restore spliced checksums");
        std::fs::write(&manifest, &old_manifest).expect("restore manifest");
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7a");
        assert_eq!(
            std::fs::metadata(&gidx_path).expect("gidx meta").len(),
            16,
            "boot over crash-A state must not truncate healthy columns"
        );
        exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
        let after = esuyo_tsdb::verify_data_dir(&root).expect("verify crash A healed");
        assert!(
            after.iter().all(|(_, r)| r.is_clean()),
            "crash-A retry must heal clean: {after:?}"
        );
        drop(engine);
        drop(state);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7a");
        assert_eq!(rows_583(&engine, "sym.gidx"), expected_rows_583());
        drop(engine);
        drop(state);
    }

    // ---- Partial renames (multi-fill crash): first fill in place,
    //      second still missing, manifest live, sidecar spliced.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state, manifest, old_manifest) = sealed_setup_583(&root, "sym.gidx", "r7p");
        let gen_dir = find_file(&root, ".checksums")
            .expect("checksums")
            .parent()
            .expect("gen dir")
            .to_path_buf();
        let v_path = gen_dir.join("v");
        let gidx_path = gen_dir.join("sym%2Egidx");
        std::fs::remove_file(&v_path).expect("delete v");
        std::fs::remove_file(&gidx_path).expect("delete gidx");
        drop(engine);
        drop(state);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7p");
        exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
        let spliced = std::fs::read(find_file(&root, ".checksums").expect("spliced sidecar"))
            .expect("read spliced");
        let filled_gidx = std::fs::read(&gidx_path).expect("read filled gidx");
        drop(engine);
        drop(state);
        std::fs::write(&gidx_path, &filled_gidx).expect("restore first fill only");
        std::fs::remove_file(&v_path).expect("second fill still missing");
        std::fs::write(find_file(&root, ".checksums").expect("checksums"), &spliced)
            .expect("restore spliced checksums");
        std::fs::write(&manifest, &old_manifest).expect("restore manifest");
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7p");
        exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
        let after = esuyo_tsdb::verify_data_dir(&root).expect("verify partial healed");
        assert!(
            after.iter().all(|(_, r)| r.is_clean()),
            "partial-rename retry must heal clean: {after:?}"
        );
        drop(engine);
        drop(state);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7p");
        // gidx was itself REPAIR-filled (default 9), so it serves the
        // default; v filled on the retry (default 7).
        assert_eq!(
            rows_583(&engine, "sym.gidx"),
            vec![
                vec![Some("9".to_string()), Some("7".to_string())],
                vec![Some("9".to_string()), Some("7".to_string())],
            ]
        );
        drop(engine);
        drop(state);
    }

    // ---- Heal must refuse damaged data (#575 preserved in the heal
    //      path): crash-B state + a flipped sealed byte. REPAIR
    //      refuses naming the file, manifest stays; restoring the
    //      byte lets the heal proceed.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state, manifest, old_manifest) = sealed_setup_583(&root, "sym.gidx", "r7h");
        let gen_dir = find_file(&root, ".checksums")
            .expect("checksums")
            .parent()
            .expect("gen dir")
            .to_path_buf();
        let v_path = gen_dir.join("v");
        let gidx_path = gen_dir.join("sym%2Egidx");
        let gidx_orig = std::fs::read(&gidx_path).expect("read gidx");
        std::fs::remove_file(&v_path).expect("delete v");
        drop(engine);
        drop(state);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7h");
        exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
        let spliced = std::fs::read(find_file(&root, ".checksums").expect("spliced sidecar"))
            .expect("read spliced");
        let repaired_v = std::fs::read(&v_path).expect("read repaired v");
        drop(engine);
        drop(state);
        // Consume the WAL replay of the repair record (see crash-B).
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7h");
        drop(engine);
        drop(state);
        std::fs::write(&v_path, &repaired_v).expect("restore filled v");
        std::fs::write(find_file(&root, ".checksums").expect("checksums"), &spliced)
            .expect("restore spliced checksums");
        std::fs::write(&manifest, &old_manifest).expect("restore stale manifest");
        let mut bad = gidx_orig.clone();
        bad[0] ^= 0x5A;
        std::fs::write(&gidx_path, &bad).expect("flip sealed byte");
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7h");
        let err = engine
            .execute("ALTER TABLE t REPAIR PARTITIONS")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("sym%2Egidx"),
            "heal must refuse naming the damaged file: {err}"
        );
        assert!(
            manifest.exists(),
            "refused heal must leave the strict manifest in place"
        );
        drop(engine);
        drop(state);
        std::fs::write(&gidx_path, &gidx_orig).expect("restore byte");
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7h");
        exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
        // Recovery after restore may come from the heal retiring the
        // stale manifest or from replay re-certifying a fresh one;
        // either way the tree ends clean with exact rows (the
        // marker-licensed retirement itself is asserted in the
        // crash-B twin and the no-marker test).
        let after = esuyo_tsdb::verify_data_dir(&root).expect("verify heal-refusal");
        assert!(
            after.iter().all(|(_, r)| r.is_clean()),
            "restored tree must heal clean: {after:?}"
        );
        drop(engine);
        drop(state);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7h");
        assert_eq!(rows_583(&engine, "sym.gidx"), expected_rows_583());
        drop(engine);
        drop(state);
    }

    // ---- Staging leftovers (crash during tmp staging): garbage fill
    //      tmps and a torn sidecar staging file must not block retry.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state, _manifest, _old) = sealed_setup_583(&root, "sym.gidx", "r7t");
        let gen_dir = find_file(&root, ".checksums")
            .expect("checksums")
            .parent()
            .expect("gen dir")
            .to_path_buf();
        let v_path = gen_dir.join("v");
        let gen_dir = v_path.parent().expect("gen dir").to_path_buf();
        std::fs::remove_file(&v_path).expect("delete v");
        std::fs::write(gen_dir.join(".repair-v.tmp"), b"garbage-partial")
            .expect("plant torn fill tmp");
        std::fs::write(gen_dir.join(".checksums-stale.tmp"), b"torn-staging")
            .expect("plant torn sidecar staging");
        drop(engine);
        drop(state);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7t");
        exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
        let after = esuyo_tsdb::verify_data_dir(&root).expect("verify tmp-leftover");
        assert!(
            after.iter().all(|(_, r)| r.is_clean()),
            "retry over staging leftovers must heal clean: {after:?}"
        );
        drop(engine);
        drop(state);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7t");
        assert_eq!(rows_583(&engine, "sym.gidx"), expected_rows_583());
        drop(engine);
        drop(state);
    }

    // ---- No-op guard: REPAIR on an intact strict-manifest tree must
    //      leave the (agreeing) manifest in place.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state, manifest, _old) = sealed_setup_583(&root, "sym.gidx", "r7n");
        exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
        assert!(
            manifest.exists(),
            "no-op REPAIR must not retire an agreeing strict manifest"
        );
        let after = esuyo_tsdb::verify_data_dir(&root).expect("verify no-op");
        assert!(after.iter().all(|(_, r)| r.is_clean()), "no-op stays clean");
        drop(engine);
        drop(state);
    }
}

/// #583/#586: a crashed REPAIR's crash-B state (fills + spliced
/// sidecar in place, stale strict manifest restored) heals on
/// retry with NO intent marker at all — the licence is the filled
/// file's content being exactly the default fill the interrupted
/// REPAIR wrote. (Divergence that is not an exact expected fill
/// still refuses: see `repair_intent_marker_586`.)
#[test]
fn repair_crash_b_heals_without_intent_marker_586() {
    use esuyo_tsdb::repl::state::Role;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let (engine, state, manifest, old_manifest) = sealed_setup_583(&root, "sym.gidx", "r7m");
    let gen_dir = find_file(&root, ".checksums")
        .expect("checksums")
        .parent()
        .expect("gen dir")
        .to_path_buf();
    let v_path = gen_dir.join("v");
    std::fs::remove_file(&v_path).expect("delete v");
    drop(engine);
    drop(state);
    let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7m");
    exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
    let spliced =
        std::fs::read(find_file(&root, ".checksums").expect("spliced sidecar")).expect("read");
    let repaired_v = std::fs::read(&v_path).expect("read repaired v");
    drop(engine);
    drop(state);
    // Consume the WAL replay of the repair record (see the crash-B
    // twin in `repair_crash_states_recover_583`).
    let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7m");
    drop(engine);
    drop(state);
    // Crash-B state with NO marker anywhere: the first retry heals
    // on content alone (the filled v is exactly the default fill).
    // Heal on the SAME engine — reopening would replay the repair
    // record and checkpoint-certify a fresh agreeing manifest over
    // the stale one, masking the heal this case isolates.
    std::fs::write(&v_path, &repaired_v).expect("restore filled v");
    std::fs::write(find_file(&root, ".checksums").expect("checksums"), &spliced)
        .expect("restore spliced checksums");
    std::fs::write(&manifest, &old_manifest).expect("restore stale manifest");
    assert!(
        find_file(&root, ".repair-intent").is_none(),
        "precondition: no intent marker in the reconstructed state"
    );
    let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7m");
    exec_ok_r6(&engine, "ALTER TABLE t REPAIR PARTITIONS");
    assert!(
        !manifest.exists(),
        "content-licensed heal must retire the stale manifest without any marker"
    );
    let after = esuyo_tsdb::verify_data_dir(&root).expect("verify marker heal");
    assert!(
        after.iter().all(|(_, r)| r.is_clean()),
        "healed tree must verify clean: {after:?}"
    );
    // Reopen: the live handle still carries the partition skipped at
    // open (before the heal); a fresh open reads the healed tree.
    drop(engine);
    drop(state);
    let (engine, state) = repl_engine_r6(&root, Role::Leader, "r7m");
    assert_eq!(rows_583(&engine, "sym.gidx"), expected_rows_583());
    drop(engine);
    drop(state);
}

/// #586: an unscoped `.repair-intent` marker (planted, or carried
/// by a backup/snapshot from elsewhere) must NOT license retiring a
/// strict manifest over tampered bytes whose `.checksums` entry was
/// recomputed to agree. N = 3 cases: tamper+marker (must refuse),
/// tamper without marker (control, must refuse the same way), and
/// carriage (backup, restore and snapshot install must not carry
/// the marker).
#[test]
fn repair_intent_marker_586() {
    use esuyo_tsdb::repl::state::Role;

    fn tamper_586(root: &std::path::Path) -> std::path::PathBuf {
        let checksums = find_file(root, ".checksums").expect("checksums sidecar");
        let gen_dir = checksums.parent().expect("gen dir").to_path_buf();
        let gidx_path = gen_dir.join("sym%2Egidx");
        let mut bytes = std::fs::read(&gidx_path).expect("read gidx");
        assert_eq!(
            i64::from_le_bytes(bytes[..8].try_into().expect("8 bytes")),
            42,
            "precondition: first gidx value is 42"
        );
        bytes[..8].copy_from_slice(&112i64.to_le_bytes());
        std::fs::write(&gidx_path, &bytes).expect("write tampered gidx");
        let crc = esuyo_tsdb::ops::crc32c(&bytes);
        let text = std::fs::read_to_string(&checksums).expect("read sidecar");
        let mut body_lines: Vec<String> = Vec::new();
        let mut replaced = false;
        for line in text.lines() {
            if line.starts_with("#end ") {
                continue;
            }
            if line.split_whitespace().next() == Some("sym%2Egidx") {
                body_lines.push(format!("sym%2Egidx {} {crc:08x}", bytes.len()));
                replaced = true;
            } else {
                body_lines.push(line.to_string());
            }
        }
        assert!(replaced, "sidecar must carry a sym%2Egidx entry: {text:?}");
        let mut body = body_lines.join("\n");
        body.push('\n');
        let trailer = esuyo_tsdb::ops::crc32c(body.as_bytes());
        body.push_str(&format!("#end {trailer:08x}\n"));
        std::fs::write(&checksums, body).expect("rewrite sidecar over tampered bytes");
        gen_dir
    }

    let mut cases = 0usize;

    // Tamper + planted marker: REPAIR must refuse naming the file
    // and keep the strict manifest (the #586 bug retired it and
    // served the tampered 112 as clean).
    cases += 1;
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state, manifest, _old) = sealed_setup_583(&root, "sym.gidx", "r586m");
        drop(engine);
        drop(state);
        let gen_dir = tamper_586(&root);
        std::fs::write(
            gen_dir.join(".repair-intent"),
            b"repair-intent v1 fills=1\n",
        )
        .expect("plant marker");
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r586m");
        let err = engine
            .execute("ALTER TABLE t REPAIR PARTITIONS")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("sym%2Egidx"),
            "REPAIR over tampered bytes must refuse naming the file: {err}"
        );
        assert!(
            manifest.exists(),
            "planted marker must not retire the strict manifest over tampered bytes"
        );
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify tampered");
        assert!(
            reports.iter().any(|(_, r)| !r.is_clean()),
            "tampered tree must not verify clean: {reports:?}"
        );
        drop(engine);
        drop(state);
    }

    // Control: the same tamper without any marker refuses the same
    // way (parity the marker case must reach).
    cases += 1;
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state, manifest, _old) = sealed_setup_583(&root, "sym.gidx", "r586c");
        drop(engine);
        drop(state);
        let _gen_dir = tamper_586(&root);
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r586c");
        let err = engine
            .execute("ALTER TABLE t REPAIR PARTITIONS")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("sym%2Egidx"),
            "control: REPAIR must refuse naming the file: {err}"
        );
        assert!(manifest.exists(), "control: manifest must stay");
        drop(engine);
        drop(state);
    }

    // Carriage: a marker on a healthy tree is carried by neither a
    // backup (nor its restore) nor a snapshot (nor its install).
    cases += 1;
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, state, _manifest, _old) = sealed_setup_583(&root, "sym.gidx", "r586b");
        drop(engine);
        drop(state);
        let gen_dir = find_file(&root, ".checksums")
            .expect("checksums")
            .parent()
            .expect("gen dir")
            .to_path_buf();
        std::fs::write(
            gen_dir.join(".repair-intent"),
            b"repair-intent v1 fills=1\n",
        )
        .expect("plant marker on healthy tree");
        let backup_dir = dir.path().join("backup");
        esuyo_tsdb::ops::backup_data_dir(&root, &backup_dir).expect("backup healthy tree");
        assert!(
            find_file(&backup_dir, ".repair-intent").is_none(),
            "backup must not carry .repair-intent"
        );
        let restored = dir.path().join("restored");
        esuyo_tsdb::ops::restore_backup(&backup_dir, &restored).expect("restore backup");
        assert!(
            find_file(&restored, ".repair-intent").is_none(),
            "restore must not carry .repair-intent"
        );
        let (engine, state) = repl_engine_r6(&root, Role::Leader, "r586b");
        let snap_dir = dir.path().join("snap");
        let smanifest = esuyo_tsdb::repl::snapshot::create_snapshot(&engine, &state, &snap_dir)
            .expect("create snapshot");
        assert!(
            find_file(&snap_dir, ".repair-intent").is_none(),
            "snapshot must not carry .repair-intent"
        );
        let follower_root = dir.path().join("follower");
        let (follower, fstate) = repl_engine_r6(&follower_root, Role::Replica, "r586bf");
        esuyo_tsdb::repl::snapshot::install_snapshot(
            &follower, &fstate, &snap_dir, &smanifest, false,
        )
        .expect("install snapshot");
        assert!(
            find_file(&follower_root, ".repair-intent").is_none(),
            "snapshot install must not carry .repair-intent"
        );
        assert_eq!(
            rows_583(&follower, "sym.gidx"),
            vec![
                vec![Some("42".to_string()), Some("100".to_string())],
                vec![Some("43".to_string()), Some("200".to_string())],
            ],
            "installed snapshot must serve the healthy rows"
        );
        drop(follower);
        drop(fstate);
        drop(engine);
        drop(state);
    }

    eprintln!("repair-intent #586 cases examined: N={cases}");
    assert_eq!(cases, 3);
}

/// #583 (advisor SUSPECTED, confirmed): filling a lost variable
/// pair must write coeff bytes into the blob and `rows + 1`
/// cumulative offsets — the old fill repeated coeff bytes as
/// pseudo-offsets, one row short, serving garbage.
#[test]
fn repair_fills_var_blob_pair_583() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, \"n.d\" NUMERIC DEFAULT 1.5, \
             v LONG DEFAULT 7) CLUSTER BY (sym)",
        )
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 12.34, 100), \
             ('2026-12-11 10:00:01', 'S1', 56.78, 200)",
        )
        .expect("insert");
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal");
    let offsets_path = find_file(&root, "n%2Ed").expect("var offsets file");
    let blob_path = find_file(&root, "n%2Ed~var").expect("var blob file");
    assert_eq!(
        std::fs::metadata(&blob_path).expect("blob meta").len(),
        32,
        "precondition: two coeff values in the blob (bare NUMERIC is F16)"
    );
    std::fs::remove_file(&offsets_path).expect("delete offsets");
    std::fs::remove_file(&blob_path).expect("delete blob");
    drop(engine);
    let engine = Engine::open(&root).expect("reopen after external delete");
    engine
        .execute("ALTER TABLE t REPAIR PARTITIONS")
        .expect("repair var pair");
    drop(engine);
    let engine = Engine::open(&root).expect("reopen after var repair");
    let rows = text_rows(&engine, "SELECT \"n.d\", v FROM t ORDER BY ts");
    assert_eq!(
        rows,
        vec![
            vec![Some("1.5".to_string()), Some("100".to_string())],
            vec![Some("1.5".to_string()), Some("200".to_string())],
        ],
        "filled var pair must serve the default; untouched v keeps its values"
    );
    assert_eq!(
        std::fs::metadata(&offsets_path)
            .expect("offsets meta")
            .len(),
        24,
        "offsets must hold rows+1 entries"
    );
    assert_eq!(
        std::fs::metadata(&blob_path).expect("blob meta").len(),
        32,
        "blob must hold one coeff per row"
    );
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify var fill");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "var fill must verify clean: {reports:?}"
    );
}
