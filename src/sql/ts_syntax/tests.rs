use super::*;

#[test]
fn keywords_in_strings_and_comments_ignored() {
    let sql = "SELECT 'SAMPLE BY 1m ASOF JOIN' /* LATEST ON x */ FROM t -- SAMPLE BY 1h\n";
    let p = preparse(sql).expect("preparse");
    assert!(p.extras.samples.is_empty());
    assert!(p.extras.latests.is_empty());
    assert!(p.extras.asofs.is_empty());
    assert_eq!(p.sql, sql);
}

#[test]
fn quoted_identifiers_ignored() {
    let p = preparse("SELECT \"sample by\" FROM t").expect("preparse");
    assert!(p.extras.samples.is_empty());
}

#[test]
fn sample_by_extracted_and_removed() {
    let p = preparse(
        "SELECT sym, avg(px) FROM trades SAMPLE BY 1m FILL(NULL) ALIGN TO FIRST OBSERVATION",
    )
    .expect("preparse");
    assert_eq!(p.extras.samples.len(), 1);
    let s = p.extras.samples.values().next().expect("one sample");
    assert_eq!(s.interval_ns, 60 * 1_000_000_000);
    assert_eq!(s.fill, FillSpec::Null);
    assert!(s.align_first);
    assert!(!p.sql.to_ascii_uppercase().contains("SAMPLE BY"));
}

#[test]
fn latest_on_extracted() {
    let p = preparse("SELECT * FROM trades LATEST ON ts PARTITION BY sym, qty WHERE px > 1")
        .expect("preparse");
    assert_eq!(p.extras.latests.len(), 1);
    let l = p.extras.latests.values().next().expect("one latest");
    assert_eq!(l.ts_col, "ts");
    assert_eq!(l.partition_cols, ["sym", "qty"]);
    assert!(p.sql.contains("WHERE px > 1"));
}

#[test]
fn asof_rewritten_to_match_condition() {
    let p = preparse(
        "SELECT * FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 10s WHERE t.px > 1",
    )
    .expect("preparse");
    assert_eq!(p.extras.asofs.len(), 1);
    let a = p.extras.asofs.values().next().expect("one asof");
    assert_eq!(a.tolerance_ns, Some(10 * 1_000_000_000));
    assert!(!a.strict);
    assert!(
        p.sql.contains("MATCH_CONDITION (t.sym = q.sym)"),
        "{}",
        p.sql
    );
    assert!(!p.sql.contains("TOLERANCE"));
}

#[test]
fn lt_join_rewritten_strict() {
    let p = preparse("SELECT * FROM t LT JOIN q ON (t.sym = q.sym)").expect("preparse");
    assert!(p.extras.asofs.values().next().expect("one asof").strict);
    assert!(p.sql.contains("ASOF JOIN q MATCH_CONDITION"));
}

#[test]
fn splice_join_rewritten_to_asof_match_condition() {
    let p =
        preparse("SELECT * FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym) WHERE t.px > 1")
            .expect("preparse splice");
    let a = p.extras.asofs.values().next().expect("one splice spec");
    assert!(a.splice, "spec must mark SPLICE JOIN");
    assert!(!a.strict);
    assert!(
        p.sql.contains("MATCH_CONDITION (t.sym = q.sym)"),
        "{}",
        p.sql
    );
    assert!(!p.sql.to_ascii_uppercase().contains("SPLICE"), "{}", p.sql);
    // Unkeyed form and bare-expression ON both rewrite.
    let p = preparse("SELECT * FROM t SPLICE JOIN q").expect("preparse unkeyed");
    assert!(p.extras.asofs.values().next().expect("spec").splice);
    assert!(p.sql.contains("MATCH_CONDITION (TRUE)"), "{}", p.sql);
    // String literals mentioning SPLICE JOIN are untouched.
    let p = preparse("SELECT 'SPLICE JOIN q ON (x)' FROM t").expect("preparse literal");
    assert!(p.extras.asofs.is_empty());
    assert!(p.sql.contains("'SPLICE JOIN q ON (x)'"), "{}", p.sql);
    // Outside a FROM the clause is refused clearly.
    assert!(preparse("SPLICE JOIN q").is_err());
}

#[test]
fn window_join_rewritten_to_asof_match_condition() {
    let p = preparse(
        "SELECT t.ts, COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
             RANGE BETWEEN 30s PRECEDING AND 1m FOLLOWING WJ WHERE t.px > 1",
    )
    .expect("preparse");
    assert_eq!(p.extras.window_joins.len(), 1);
    let w = p
        .extras
        .window_joins
        .values()
        .next()
        .expect("one window join");
    assert_eq!(w.lo_offset_ns, Some(-30 * 1_000_000_000));
    assert_eq!(w.hi_offset_ns, Some(60 * 1_000_000_000));
    assert!(w.prevailing);
    assert_eq!(w.left_time_text, None);
    assert!(
        p.sql
            .contains("ASOF JOIN quotes q MATCH_CONDITION (t.sym = q.sym)"),
        "{}",
        p.sql
    );
    assert!(!p.sql.contains("WINDOW"), "{}", p.sql);
    assert!(!p.sql.contains("RANGE BETWEEN"), "{}", p.sql);
    assert!(!p.sql.contains(" WJ"), "{}", p.sql);
}

#[test]
fn window_join_wj1_and_unbounded_bounds() {
    let p = preparse(
        "SELECT * FROM t WINDOW JOIN q RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW WJ1",
    )
    .expect("preparse");
    let w = p
        .extras
        .window_joins
        .values()
        .next()
        .expect("one window join");
    assert_eq!(w.lo_offset_ns, None);
    assert_eq!(w.hi_offset_ns, Some(0));
    assert!(!w.prevailing);
    assert!(p.sql.contains("MATCH_CONDITION (TRUE)"), "{}", p.sql);
}

#[test]
fn window_join_time_texts_split() {
    let p = preparse(
        "SELECT * FROM t WINDOW JOIN q ON (t.sym = q.sym) \
             TIME (t.ts + INTERVAL '1' SECOND, q.ts) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING",
    )
    .expect("preparse");
    let w = p
        .extras
        .window_joins
        .values()
        .next()
        .expect("one window join");
    assert_eq!(
        w.left_time_text.as_deref(),
        Some("t.ts + INTERVAL '1' SECOND")
    );
    assert_eq!(w.right_time_text.as_deref(), Some("q.ts"));
    assert!(w.prevailing, "WJ is the default mode");
}

#[test]
fn window_join_malformed_range_rejected() {
    // lo > hi
    assert!(
        preparse("SELECT * FROM t WINDOW JOIN q RANGE BETWEEN 1m FOLLOWING AND 30s PRECEDING")
            .is_err()
    );
    // missing RANGE entirely
    assert!(preparse("SELECT * FROM t WINDOW JOIN q ON (t.sym = q.sym)").is_err());
    // bad bound shape
    assert!(preparse("SELECT * FROM t WINDOW JOIN q RANGE BETWEEN 30s AND 1m FOLLOWING").is_err());
    // duplicate mode words
    assert!(preparse(
        "SELECT * FROM t WINDOW JOIN q RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING WJ WJ1"
    )
    .is_err());
}

#[test]
fn window_join_keywords_in_strings_ignored() {
    let p =
        preparse("SELECT 'WINDOW JOIN q RANGE BETWEEN' FROM t WHERE x = 'WJ1'").expect("preparse");
    assert!(
        p.extras.window_joins.is_empty(),
        "{:?}",
        p.extras.window_joins
    );
}

#[test]
fn scope_keyed_asofs_inner_before_outer() {
    // The projection subquery's ASOF textually precedes the outer
    // FROM ASOF; scope keying must keep them apart: outer scope 0
    // tolerance 3s, inner scope 1 tolerance 7s.
    let p = preparse(
            "SELECT (SELECT y.px FROM trades x ASOF JOIN quotes y ON (x.sym = y.sym) TOLERANCE 7s LIMIT 1) \
             FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 3s",
        )
        .expect("preparse");
    assert_eq!(p.extras.asofs.len(), 2);
    assert_eq!(
        p.extras.asofs.get(&(0, 0)).map(|a| a.tolerance_ns),
        Some(Some(3 * 1_000_000_000))
    );
    assert_eq!(
        p.extras.asofs.get(&(1, 0)).map(|a| a.tolerance_ns),
        Some(Some(7 * 1_000_000_000))
    );
}

#[test]
fn interval_in_bare_form_marked_not_rewritten() {
    // The pre-parser only marks the bare form; the planner decides
    // from the LHS type (issues #275/#276). No range text appears.
    let p = preparse("SELECT * FROM trades WHERE ts IN '2026-12-11'").expect("preparse");
    assert!(
        p.sql.contains("ts IN (__interval_in_257 '2026-12-11')"),
        "{}",
        p.sql
    );
    assert!(!p.sql.contains(">="), "{}", p.sql);
    // NOT IN keeps its negation outside the marked operand.
    let p = preparse("SELECT * FROM trades WHERE ts NOT IN '2026-12-11'").expect("preparse");
    assert!(
        p.sql.contains("ts NOT IN (__interval_in_257 '2026-12-11')"),
        "{}",
        p.sql
    );
    // A trailing cast belongs to the operand: unmarked wrap.
    let p = preparse("SELECT * FROM trades WHERE ts IN '2026-12-11'::timestamp").expect("preparse");
    assert!(
        p.sql.contains("ts IN ('2026-12-11'::timestamp)"),
        "{}",
        p.sql
    );
    assert!(!p.sql.contains(INTERVAL_IN_MARKER), "{}", p.sql);
    // A trailing concatenation chain is wrapped with the marker
    // folded on its first literal (planner folds pure literals).
    let p = preparse("SELECT * FROM trades WHERE ts IN '2026-12-11' || ''").expect("preparse");
    assert!(
        p.sql
            .contains("ts IN (__interval_in_257 '2026-12-11' || '')"),
        "{}",
        p.sql
    );
    // Composes after other conjuncts without swallowing them,
    // and before a following comparison.
    let p =
        preparse("SELECT * FROM trades WHERE sym = 'AAPL' AND ts IN '2026-12-11;1d' ORDER BY ts")
            .expect("preparse");
    assert!(
        p.sql
            .contains("sym = 'AAPL' AND ts IN (__interval_in_257 '2026-12-11;1d')"),
        "{}",
        p.sql
    );
    assert!(p.sql.contains("ORDER BY ts"), "{}", p.sql);
    let p = preparse("SELECT * FROM trades WHERE ts IN '2026-12-11' = false").expect("preparse");
    assert!(
        p.sql
            .contains("ts IN (__interval_in_257 '2026-12-11') = false"),
        "{}",
        p.sql
    );
    // The interval range itself is a planner-time parse.
    let (lo, hi) = parse_interval_literal("2026-12").expect("month range");
    assert_eq!(hi - lo, 31 * NS_PER_DAY);
    let (lo, hi) = parse_interval_literal("2026-12-11").expect("day range");
    assert_eq!(hi - lo, NS_PER_DAY);
}

#[test]
fn interval_in_refusals_and_untouched_lists() {
    // Invalid calendar dates / duration shapes are refused by the
    // planner-time interval parse (only reached for a timestamp
    // LHS; a text LHS compares by equality instead).
    for lit in [
        "2026-13-01",
        "2026-02-30",
        "2023-02-29",
        "2026-12-32",
        "junk",
        "",
        "2026-12-11;500ms",
        "2026-12-11;1us",
        "2026-12-11;1min",
        "2026-12-11;1D",
        "2026-12-11;1 day",
        "2026-12-11;1d;3",
        "2026-12-11;1mo",
    ] {
        assert!(
            parse_interval_literal(lit).is_err(),
            "{lit} must be refused"
        );
    }
    // Standard IN lists keep their meaning untouched.
    let p = preparse("SELECT * FROM trades WHERE sym IN ('AAPL', 'MSFT')").expect("preparse");
    assert!(p.sql.contains("sym IN ('AAPL', 'MSFT')"), "{}", p.sql);
    let p = preparse("SELECT * FROM trades WHERE ts IN ('2026-12-11', '2026-12-12')")
        .expect("preparse");
    assert!(
        p.sql.contains("IN ('2026-12-11', '2026-12-12')"),
        "{}",
        p.sql
    );
    // POSITION('<substr>' IN '<string>') keeps its IN separator,
    // plain and with a parenthesised LHS (issues #275).
    let p = preparse("SELECT POSITION('ll' IN 'hello')").expect("preparse");
    assert!(p.sql.contains("POSITION('ll' IN 'hello')"), "{}", p.sql);
    let p = preparse("SELECT POSITION(('ll') IN 'hello')").expect("preparse");
    assert!(p.sql.contains("POSITION(('ll') IN 'hello')"), "{}", p.sql);
    assert!(!p.sql.contains(INTERVAL_IN_MARKER), "{}", p.sql);
    // IN-literal text inside a string literal is not rewritten,
    // and dollar-quoted bodies are opaque string tokens.
    let p = preparse("SELECT * FROM trades WHERE note = 'ts IN ''2026-12-11'''").expect("preparse");
    assert!(p.sql.contains("note = 'ts IN ''2026-12-11'''"), "{}", p.sql);
    let sql = "SELECT $$ WHERE ts IN '2026-12-11' $$ AS s";
    let p = preparse(sql).expect("preparse");
    assert_eq!(p.sql, sql);
    let sql = "SELECT $tag$ts IN '2026-12-11'$tag$ AS s";
    let p = preparse(sql).expect("preparse");
    assert_eq!(p.sql, sql);
}

#[test]
fn interval_in_compound_fixed_overflow_is_too_large() {
    // #528: a compound duration whose fixed part overflows i128 must be
    // a clean "too large" range error, never a panic (debug builds) or a
    // wrapped range (release builds). One max-value week part is
    // ~5.6e33 ns, so ~31k repetitions overflow i128::MAX.
    let big = "9223372036854775807w".repeat(40_000);
    let lit = format!("2026-12-11;{big}");
    match parse_interval_literal(&lit) {
        Err(Error::Overflow(msg)) => assert!(msg.contains("too large"), "{msg}"),
        other => panic!("expected a too-large range error, got {other:?}"),
    }
    // The same bound applies to a negative compound (sign applies to the
    // whole duration, so the magnitude is what overflows).
    let lit = format!("2026-12-11;-{big}");
    match parse_interval_literal(&lit) {
        Err(Error::Overflow(msg)) => assert!(msg.contains("too large"), "{msg}"),
        other => panic!("expected a too-large range error, got {other:?}"),
    }
    // A single huge-but-i128-fitting part keeps the existing
    // clamp-the-range-end-to-the-i64-timestamp-range semantics.
    let (lo, hi) = parse_interval_literal("2026-12-11;1000000000000w").expect("clamped range");
    assert_eq!(hi, i64::MAX);
    assert!(lo < hi);
    // Huge calendar parts saturate the range end instead of wrapping
    // the year arithmetic in `add_calendar_ns`.
    let (_, hi) = parse_interval_literal("2026-12-11;9223372036854775807y").expect("clamped range");
    assert_eq!(hi, i64::MAX);
    let (_, hi) =
        parse_interval_literal("2026-12-11;-9223372036854775807y").expect("clamped range");
    assert_eq!(hi, i64::MIN);
    let (_, hi) = parse_interval_literal("2026-12-11;9223372036854775807M").expect("clamped range");
    assert_eq!(hi, i64::MAX);
}

#[test]
fn asof_bare_column_on_captured() {
    let p = preparse("SELECT * FROM trades t ASOF JOIN quotes q ON (sym)").expect("preparse");
    assert_eq!(
        p.extras.asofs.get(&(0, 0)).map(|a| a.bare_cols.clone()),
        Some(vec!["sym".to_string()])
    );
    assert!(p.sql.contains("MATCH_CONDITION (TRUE)"), "{}", p.sql);
    // Two-column and paren-less bare forms, LT included.
    let p = preparse("SELECT * FROM trades t ASOF JOIN quotes q ON (sym, s2)").expect("preparse");
    assert_eq!(
        p.extras.asofs.get(&(0, 0)).map(|a| a.bare_cols.clone()),
        Some(vec!["sym".to_string(), "s2".to_string()])
    );
    let p = preparse("SELECT * FROM trades t LT JOIN quotes q ON sym").expect("preparse");
    let spec = p.extras.asofs.get(&(0, 0)).expect("spec");
    assert_eq!(spec.bare_cols, vec!["sym".to_string()]);
    assert!(spec.strict);
    // Qualified form stays a plain condition (no bare list).
    let p =
        preparse("SELECT * FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)").expect("preparse");
    assert!(p
        .extras
        .asofs
        .get(&(0, 0))
        .expect("spec")
        .bare_cols
        .is_empty());
    assert!(
        p.sql.contains("MATCH_CONDITION (t.sym = q.sym)"),
        "{}",
        p.sql
    );
    // A boolean-constant ON is not a bare column.
    let p = preparse("SELECT * FROM trades t ASOF JOIN quotes q ON (TRUE)").expect("preparse");
    assert!(p
        .extras
        .asofs
        .get(&(0, 0))
        .expect("spec")
        .bare_cols
        .is_empty());
}

#[test]
fn truncations_never_panic() {
    let samples = [
            "SELECT sym, avg(px) FROM trades SAMPLE BY 1m FILL(NULL) ALIGN TO FIRST OBSERVATION",
            "SELECT * FROM trades LATEST ON ts PARTITION BY sym",
            "SELECT * FROM t ASOF JOIN q ON (t.sym = q.sym AND t.qty > 1) TOLERANCE 500ms WHERE x = 'a''b'",
            "SELECT * FROM (SELECT * FROM t SAMPLE BY 1h) s ASOF JOIN q ON (s.sym = q.sym)",
            "SELECT * FROM trades WHERE ts IN '2026-12-11;1M' AND ts NOT IN '2026-12-25;2d'",
            "SELECT * FROM trades t ASOF JOIN quotes q ON (sym, s2) TOLERANCE 1h",
        ];
    for sql in samples {
        for cut in 0..sql.len() {
            let truncated = &sql[..cut];
            let _ = preparse(truncated);
        }
        // Deleting each byte in turn must also be panic-free.
        for cut in 0..sql.len() {
            let mut mutated = sql.to_string();
            mutated.remove(cut);
            let _ = preparse(&mutated);
        }
    }
}

#[test]
fn misplaced_sample_by_rejected() {
    assert!(preparse("SAMPLE BY 1m").is_err());
    assert!(preparse("SELECT * FROM t WHERE (x SAMPLE BY 1m)").is_err());
}

#[test]
fn custom_alter_forms_extracted() {
    let p = preparse("ALTER TABLE trades COPY COLUMN px TO px2").expect("preparse");
    assert_eq!(
        p.extras.alter,
        Some(AlterSpec {
            table: "trades".to_string(),
            action: AlterSpecAction::CopyColumn {
                src: "px".to_string(),
                dst: "px2".to_string(),
            },
        })
    );
    assert_eq!(p.sql, "SELECT 1");

    let p =
        preparse("ALTER TABLE ONLY public.trades REORDER COLUMNS (sym, ts, px)").expect("preparse");
    assert_eq!(
        p.extras.alter,
        Some(AlterSpec {
            table: "trades".to_string(),
            action: AlterSpecAction::ReorderColumns {
                cols: vec!["sym".to_string(), "ts".to_string(), "px".to_string()],
            },
        })
    );

    let p = preparse("alter table t repair partitions").expect("preparse");
    assert_eq!(
        p.extras.alter.map(|a| a.action),
        Some(AlterSpecAction::RepairPartitions)
    );

    let p = preparse("ALTER TABLE t SET SORTED ts").expect("preparse");
    assert_eq!(
        p.extras.alter.map(|a| a.action),
        Some(AlterSpecAction::SetSorted {
            column: "ts".to_string(),
            on: true,
        })
    );

    let p = preparse("ALTER TABLE t DROP CLUSTERED sym;").expect("preparse");
    assert_eq!(
        p.extras.alter.map(|a| a.action),
        Some(AlterSpecAction::SetClustered {
            column: "sym".to_string(),
            on: false,
        })
    );
    assert_eq!(p.sql, "SELECT 1;");
}

#[test]
fn standard_alter_not_claimed() {
    // Standard forms fall through to sqlparser + the planner.
    for sql in [
        "ALTER TABLE t ADD COLUMN c LONG",
        "ALTER TABLE t DROP COLUMN c",
        "ALTER TABLE t ALTER COLUMN c SET DEFAULT 1",
        "ALTER TABLE t ALTER COLUMN c TYPE DOUBLE",
        "ALTER TABLE t RENAME TO t2",
        "ALTER TABLE t RENAME COLUMN a TO b",
    ] {
        let p = preparse(sql).expect("preparse");
        assert_eq!(p.extras.alter, None, "claimed unexpectedly: {sql}");
        assert_eq!(p.sql, sql);
    }
}

#[test]
fn malformed_custom_alter_is_parse_error() {
    // Once a custom head matches, a malformed tail is a parse
    // error here, not a confusing sqlparser error later.
    for sql in [
        "ALTER TABLE t COPY COLUMN a",
        "ALTER TABLE t COPY COLUMN a b",
        "ALTER TABLE t REORDER COLUMNS (a, b",
        "ALTER TABLE t SET SORTED",
        "ALTER TABLE t REPAIR PARTITIONS NOW",
    ] {
        assert!(
            matches!(preparse(sql).map(|_| ()), Err(Error::Parse(_))),
            "expected Parse error for {sql:?}"
        );
    }
}

#[test]
fn alter_using_stripped_and_queued() {
    // GenericDialect cannot parse ALTER ... TYPE ... USING ...,
    // so the pre-parser strips the clause and queues its text.
    let p =
        preparse("ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 2, DROP COLUMN x")
            .expect("preparse");
    assert_eq!(p.extras.alter_usings, vec!["n * 2".to_string()]);
    assert!(!p.sql.to_ascii_uppercase().contains("USING"));
    assert!(p.sql.contains("DROP COLUMN x"), "sql: {}", p.sql);
    // No stripping outside ALTER TABLE ... TYPE segments.
    let p = preparse("SELECT * FROM a JOIN b USING (id)").expect("preparse");
    assert!(p.extras.alter_usings.is_empty());
    assert!(p.sql.contains("USING (id)"), "sql: {}", p.sql);
}
