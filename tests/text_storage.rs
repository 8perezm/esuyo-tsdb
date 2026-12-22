//! Issue #226: declared TEXT/VARCHAR columns are stored per
//! partition as offsets+blob (never in the global `sym` dictionary),
//! while declared SYMBOL columns stay interned. Covers the edge
//! values (empty vs NULL, multi-byte UTF-8, 64 KB, multi-line) and
//! the query surface (=, <>, IN, LIKE, ORDER BY, GROUP BY, JOIN on
//! TEXT, length, substring, UPDATE, reopen).

use esuyo_tsdb::{Engine, QueryResult};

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

fn find_file(root: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
    fn walk(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(found) = walk(&path, name) {
                    return Some(found);
                }
            } else if path.file_name().is_some_and(|n| n == name) {
                return Some(path);
            }
        }
        None
    }
    walk(root, name)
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
