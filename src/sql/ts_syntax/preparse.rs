use super::*;

pub fn preparse(sql: &str) -> Result<Preparsed> {
    // Statement-form `PIVOT t ON col IN (...) USING agg(col) GROUP BY ...`
    // is not a grammar sqlparser 0.64 can express. Rewrite it to the
    // equivalent SELECT with conditional aggregates (see sql/pivot.rs)
    // before the normal lex/parse pass, exactly like the other custom
    // statement forms handled here.
    if let Some(rewritten) = super::super::pivot::rewrite_pivot_statement(sql)? {
        return Ok(Preparsed {
            sql: rewritten,
            extras: TsExtras::default(),
        });
    }
    // CREATE MATERIALIZED VIEW: strip the trailing WITH [NO]
    // DATA (and a trailing AUTO_REFRESH option list) sqlparser
    // cannot parse, and capture the defining query's original
    // text (SAMPLE BY survives only here).
    let owned_sql: String;
    let mut mv_spec: Option<MatViewCreateSpec> = None;
    let sql: &str = match extract_create_matview(sql) {
        Some((rewritten, spec)) => {
            owned_sql = rewritten;
            mv_spec = Some(spec);
            &owned_sql
        }
        None => {
            owned_sql = sql.to_string();
            &owned_sql
        }
    };
    let toks = lex(sql);
    let mut extras = TsExtras {
        matview_create: mv_spec,
        ..Default::default()
    };
    let mut edits: Vec<Edit> = Vec::new();
    rewrite_between_symmetric(sql, &toks, &mut edits)?;
    rewrite_order_by_using(sql, &toks, &mut edits)?;
    parenthesize_bare_in(sql, &toks, &mut edits);
    extract_insert_alias(sql, &toks, &mut extras, &mut edits);
    move_trailing_truncate_if_exists(sql, &toks, &mut edits);
    let mut depth: i32 = 0;
    // (scope id, paren depth at the SELECT token); ids assigned in
    // textual SELECT-token order.
    let mut scopes: Vec<(usize, i32)> = Vec::new();
    let mut next_scope: usize = 0;
    let mut asof_ordinals: HashMap<usize, usize> = HashMap::new();
    // ALTER ... TYPE ... USING tracking (design §4.4): whether the
    // current statement is an ALTER TABLE and whether the current
    // comma-separated operation segment has seen a TYPE keyword.
    let mut in_alter_table = false;
    let mut alter_op_has_type = false;
    let mut i = 0usize;
    while i < toks.len() {
        let tok = toks[i];
        if in_alter_table && depth == 0 && tok.kind == TokKind::Sym(b',') {
            alter_op_has_type = false;
        }
        match tok.kind {
            TokKind::Sym(b'(') => {
                depth += 1;
                i += 1;
                continue;
            }
            TokKind::Sym(b')') => {
                depth = (depth - 1).max(0);
                while scopes.last().is_some_and(|&(_, d)| d > depth) {
                    scopes.pop();
                }
                i += 1;
                continue;
            }
            TokKind::Sym(b';') => {
                scopes.clear();
                in_alter_table = false;
                alter_op_has_type = false;
                i += 1;
                continue;
            }
            TokKind::Word => {
                let upper = tok_text(sql, &tok).to_ascii_uppercase();
                if upper == "SELECT" {
                    scopes.push((next_scope, depth));
                    next_scope += 1;
                    i += 1;
                    continue;
                }
                // ---- ALTER TABLE ... [SET DATA] TYPE <t> USING <expr> ----
                // sqlparser 0.64 only parses USING under dialects
                // that opt in; GenericDialect does not, so strip the
                // clause from the text here and queue the expression
                // text for the planner (consumed in operation order).
                // The expression runs to the next depth-0 ',' / ';' /
                // EOF.
                if depth == 0 && upper == "ALTER" && is_word(sql, toks.get(i + 1), "TABLE") {
                    in_alter_table = true;
                    alter_op_has_type = false;
                } else if in_alter_table && depth == 0 && upper == "TYPE" {
                    alter_op_has_type = true;
                } else if in_alter_table && depth == 0 && alter_op_has_type && upper == "USING" {
                    let mut j = i + 1;
                    let mut rel_depth: i32 = 0;
                    while j < toks.len() {
                        match toks[j].kind {
                            TokKind::Sym(b'(') => rel_depth += 1,
                            TokKind::Sym(b')') => {
                                if rel_depth == 0 {
                                    break;
                                }
                                rel_depth -= 1;
                            }
                            TokKind::Sym(b',') | TokKind::Sym(b';') if rel_depth == 0 => break,
                            _ => {}
                        }
                        j += 1;
                    }
                    if j == i + 1 {
                        return Err(Error::Parse(
                            "ALTER ... TYPE ... USING expects an expression".to_string(),
                        ));
                    }
                    let start = toks[i + 1].start;
                    let end = toks[j - 1].end;
                    extras.alter_usings.push(sql[start..end].to_string());
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: " ".to_string(),
                    });
                    i = j;
                    continue;
                }
                // Scope id of the innermost SELECT at this depth.
                let cur_scope: Option<usize> = scopes
                    .last()
                    .filter(|(_, d)| *d == depth)
                    .map(|(id, _)| *id);
                // ---- CLUSTER BY (<col>) in CREATE TABLE (Phase 7a) ----
                if upper == "CLUSTER" && is_word(sql, toks.get(i + 1), "BY") && depth == 0 {
                    // Expect: CLUSTER BY ( <ident> )
                    let open = i + 2;
                    if !is_sym(toks.get(open), b'(') {
                        return Err(Error::Parse(
                            "CLUSTER BY must be followed by (<column>)".to_string(),
                        ));
                    }
                    let col_tok = toks.get(open + 1).copied().ok_or_else(|| {
                        Error::Parse("unterminated CLUSTER BY clause".to_string())
                    })?;
                    let col = ident_name(sql, &col_tok).ok_or_else(|| {
                        Error::Parse("CLUSTER BY expects a single column name".to_string())
                    })?;
                    let after = open + 2;
                    if is_sym(toks.get(after), b',') {
                        return Err(Error::Unsupported(
                            "CLUSTER BY supports a single symbol column".to_string(),
                        ));
                    }
                    if !is_sym(toks.get(after), b')') {
                        return Err(Error::Parse("CLUSTER BY expects (<column>)".to_string()));
                    }
                    if extras.cluster_by.replace(col).is_some() {
                        return Err(Error::Unsupported(
                            "multiple CLUSTER BY clauses in one CREATE TABLE".to_string(),
                        ));
                    }
                    edits.push(Edit {
                        start: tok.start,
                        end: toks[after].end,
                        replacement: " ".to_string(),
                    });
                    i = after + 1;
                    continue;
                }
                // ---- Custom ALTER TABLE forms (design §4.2, B3) ----
                // Whole-statement extraction like SEAL below: only
                // claimed when the head matches a custom form;
                // standard ALTER TABLE falls through to sqlparser.
                if upper == "ALTER" && depth == 0 && extras.alter.is_none() && extras.seal.is_none()
                {
                    if let Some((spec, next)) = extract_custom_alter(sql, &toks, i)? {
                        let end = toks
                            .get(next.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        extras.alter = Some(spec);
                        edits.push(Edit {
                            start: tok.start,
                            end,
                            replacement: "SELECT 1".to_string(),
                        });
                        i = next;
                        continue;
                    }
                }
                // ---- SEAL TABLE <t> [FOR DATE '<date>'] (Phase 7a) ----
                if upper == "SEAL"
                    && depth == 0
                    && is_word(sql, toks.get(i + 1), "TABLE")
                    && extras.seal.is_none()
                {
                    let mut j = i + 2;
                    // Table name: ident [. ident]* — take the last part.
                    let take_name = |j: usize| -> Result<(String, usize)> {
                        let name_tok = toks.get(j).copied().ok_or_else(|| {
                            Error::Parse("SEAL TABLE expects a table name".to_string())
                        })?;
                        let part = ident_name(sql, &name_tok).ok_or_else(|| {
                            Error::Parse("SEAL TABLE expects a table name".to_string())
                        })?;
                        Ok((part, j + 1))
                    };
                    let (mut table, next) = take_name(j)?;
                    j = next;
                    while is_sym(toks.get(j), b'.') {
                        let (part, next) = take_name(j + 1)?;
                        table = part;
                        j = next;
                    }
                    let mut date = None;
                    if is_word(sql, toks.get(j), "FOR") {
                        if !is_word(sql, toks.get(j + 1), "DATE") {
                            return Err(Error::Parse(
                                "SEAL TABLE ... FOR must be followed by DATE".to_string(),
                            ));
                        }
                        let date_tok = toks.get(j + 2).copied().ok_or_else(|| {
                            Error::Parse("FOR DATE expects a date string literal".to_string())
                        })?;
                        if date_tok.kind != TokKind::Str {
                            return Err(Error::Parse(
                                "FOR DATE expects a date string literal like '2026-01-01'"
                                    .to_string(),
                            ));
                        }
                        let raw = unquote_string_token(tok_text(sql, &date_tok));
                        let dotted = raw.replace('-', ".");
                        let parsed = crate::types::Date::parse(&dotted).map_err(|_| {
                            Error::Parse(format!(
                                "invalid FOR DATE {raw:?} (expected 'YYYY-MM-DD')"
                            ))
                        })?;
                        date = Some(parsed);
                        j += 3;
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    extras.seal = Some(SealSpec { table, date });
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: "SELECT 1".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- COMPRESS TABLE <t> [FOR DATE '<date>'] (COMPRESSION §6) ----
                if upper == "COMPRESS"
                    && depth == 0
                    && is_word(sql, toks.get(i + 1), "TABLE")
                    && extras.compress.is_none()
                {
                    let mut j = i + 2;
                    let take_name = |j: usize| -> Result<(String, usize)> {
                        let name_tok = toks.get(j).copied().ok_or_else(|| {
                            Error::Parse("COMPRESS TABLE expects a table name".to_string())
                        })?;
                        let part = ident_name(sql, &name_tok).ok_or_else(|| {
                            Error::Parse("COMPRESS TABLE expects a table name".to_string())
                        })?;
                        Ok((part, j + 1))
                    };
                    let (mut table, next) = take_name(j)?;
                    j = next;
                    while is_sym(toks.get(j), b'.') {
                        let (part, next) = take_name(j + 1)?;
                        table = part;
                        j = next;
                    }
                    let mut date = None;
                    if is_word(sql, toks.get(j), "FOR") {
                        if !is_word(sql, toks.get(j + 1), "DATE") {
                            return Err(Error::Parse(
                                "COMPRESS TABLE ... FOR must be followed by DATE".to_string(),
                            ));
                        }
                        let date_tok = toks.get(j + 2).copied().ok_or_else(|| {
                            Error::Parse("FOR DATE expects a date string literal".to_string())
                        })?;
                        if date_tok.kind != TokKind::Str {
                            return Err(Error::Parse(
                                "FOR DATE expects a date string literal like '2026-01-01'"
                                    .to_string(),
                            ));
                        }
                        let raw = unquote_string_token(tok_text(sql, &date_tok));
                        let dotted = raw.replace('-', ".");
                        let parsed = crate::types::Date::parse(&dotted).map_err(|_| {
                            Error::Parse(format!(
                                "invalid FOR DATE {raw:?} (expected 'YYYY-MM-DD')"
                            ))
                        })?;
                        date = Some(parsed);
                        j += 3;
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    extras.compress = Some(CompressSpec { table, date });
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: "SELECT 1".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- BACKUP TO '<dir>' … (online backup; statement-start only) ----
                if upper == "BACKUP" && depth == 0 && i == 0 && extras.backup.is_none() {
                    // BACKUP TO '<dest>' [INCREMENTAL FROM '<parent>'] [RATE LIMIT <n>]
                    if !is_word(sql, toks.get(i + 1), "TO") {
                        return Err(Error::Parse("BACKUP expects TO '<directory>'".to_string()));
                    }
                    let dest_tok = toks.get(i + 2).copied().ok_or_else(|| {
                        Error::Parse("BACKUP TO expects a destination directory string".to_string())
                    })?;
                    if dest_tok.kind != TokKind::Str {
                        return Err(Error::Parse(
                            "BACKUP TO expects a destination directory string literal".to_string(),
                        ));
                    }
                    let dest = unquote_string_token(tok_text(sql, &dest_tok));
                    if dest.trim().is_empty() {
                        return Err(Error::Parse(
                            "BACKUP TO destination must not be empty".to_string(),
                        ));
                    }
                    let mut j = i + 3;
                    let mut incremental_from: Option<String> = None;
                    let mut rate_limit_mb_s: u64 = 0;
                    let mut allow_corrupt = false;
                    loop {
                        if is_word(sql, toks.get(j), "INCREMENTAL") {
                            if !is_word(sql, toks.get(j + 1), "FROM") {
                                return Err(Error::Parse(
                                    "BACKUP ... INCREMENTAL must be followed by FROM '<parent>'"
                                        .to_string(),
                                ));
                            }
                            let ptok = toks.get(j + 2).copied().ok_or_else(|| {
                                Error::Parse(
                                    "INCREMENTAL FROM expects a backup directory string"
                                        .to_string(),
                                )
                            })?;
                            if ptok.kind != TokKind::Str {
                                return Err(Error::Parse(
                                    "INCREMENTAL FROM expects a backup directory string literal"
                                        .to_string(),
                                ));
                            }
                            incremental_from = Some(unquote_string_token(tok_text(sql, &ptok)));
                            j += 3;
                            continue;
                        }
                        if is_word(sql, toks.get(j), "RATE")
                            && is_word(sql, toks.get(j + 1), "LIMIT")
                        {
                            let ntok = toks.get(j + 2).copied().ok_or_else(|| {
                                Error::Parse("RATE LIMIT expects a number (MiB/s)".to_string())
                            })?;
                            if ntok.kind != TokKind::Number && ntok.kind != TokKind::Interval {
                                return Err(Error::Parse(
                                    "RATE LIMIT expects a number (MiB/s)".to_string(),
                                ));
                            }
                            let raw = tok_text(sql, &ntok);
                            let digits: String =
                                raw.chars().take_while(|c| c.is_ascii_digit()).collect();
                            rate_limit_mb_s = digits.parse::<u64>().map_err(|_| {
                                Error::Parse(format!("invalid RATE LIMIT {raw:?} (expected MiB/s)"))
                            })?;
                            j += 3;
                            // Tolerate an explicit `MB/S` unit.
                            if is_word(sql, toks.get(j), "MB") {
                                j += 1;
                                if is_sym(toks.get(j), b'/') {
                                    j += 1;
                                }
                                if is_word(sql, toks.get(j), "S") {
                                    j += 1;
                                }
                            }
                            continue;
                        }
                        if is_word(sql, toks.get(j), "ALLOW") {
                            // LOW-3: `ALLOW` alone used to
                            // fall out of the clause loop and be
                            // re-parsed as a query alias
                            // (`SELECT 1 ALLOW`), silently accepting
                            // the junk word. It is a syntax error.
                            if !is_word(sql, toks.get(j + 1), "CORRUPT") {
                                return Err(Error::Parse(
                                    "BACKUP ... ALLOW must be followed by CORRUPT".to_string(),
                                ));
                            }
                            allow_corrupt = true;
                            j += 2;
                            continue;
                        }
                        break;
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(tok.end);
                    extras.backup = Some(BackupSpec {
                        dest,
                        incremental_from,
                        rate_limit_mb_s,
                        allow_corrupt,
                    });
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: "SELECT 1".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- VACUUM … (DELETE design §9; statement-start only) ----
                if upper == "VACUUM" && depth == 0 && i == 0 && extras.vacuum.is_none() {
                    let mut j = i + 1;
                    let mut full = false;
                    // Optional parenthesised options:
                    // (ANALYZE|VERBOSE|FULL [, ...]) — scan the
                    // group for FULL (PostgreSQL 16+ option form).
                    if is_sym(toks.get(j), b'(') {
                        let group_end = skip_balanced(&toks, j);
                        // `skip_balanced` returns `toks.len()` when the
                        // group is unbalanced — which is also the
                        // legitimate end of a group closing on the last
                        // token. Distinguish by the closing token: an
                        // unterminated group (e.g. `VACUUM (`) must
                        // error here, not slice `toks[j+1..end-1]` with
                        // start > end (L2-6 fuzz panic).
                        if group_end > toks.len()
                            || group_end <= j + 1
                            || !is_sym(toks.get(group_end - 1), b')')
                        {
                            return Err(Error::Parse("unterminated VACUUM options".to_string()));
                        }
                        if toks[j + 1..group_end.saturating_sub(1)]
                            .iter()
                            .any(|t| is_word(sql, Some(t), "FULL"))
                        {
                            full = true;
                        }
                        j = group_end;
                    }
                    // Bare option words: VACUUM [FULL] [ANALYZE|VERBOSE]
                    // in any order (legacy PostgreSQL shapes).
                    loop {
                        if is_word(sql, toks.get(j), "FULL") {
                            full = true;
                            j += 1;
                        } else if is_word(sql, toks.get(j), "ANALYZE")
                            || is_word(sql, toks.get(j), "VERBOSE")
                        {
                            j += 1;
                        } else {
                            break;
                        }
                    }
                    if is_word(sql, toks.get(j), "TABLE") {
                        j += 1;
                    }
                    let mut tables: Vec<String> = Vec::new();
                    loop {
                        if j >= toks.len() || is_sym(toks.get(j), b';') {
                            break;
                        }
                        if is_word(sql, toks.get(j), "FOR") {
                            break;
                        }
                        let name_tok = toks.get(j).copied().ok_or_else(|| {
                            Error::Parse("VACUUM expects a table name".to_string())
                        })?;
                        let mut part = ident_name(sql, &name_tok).ok_or_else(|| {
                            Error::Parse("VACUUM expects a table name".to_string())
                        })?;
                        j += 1;
                        while is_sym(toks.get(j), b'.') {
                            let nt = toks.get(j + 1).copied().ok_or_else(|| {
                                Error::Parse("VACUUM expects a table name".to_string())
                            })?;
                            part = ident_name(sql, &nt).ok_or_else(|| {
                                Error::Parse("VACUUM expects a table name".to_string())
                            })?;
                            j += 2;
                        }
                        tables.push(part);
                        if is_sym(toks.get(j), b',') {
                            j += 1;
                            if j >= toks.len() || is_sym(toks.get(j), b';') {
                                return Err(Error::Parse(
                                    "VACUUM table list ends with a comma".to_string(),
                                ));
                            }
                            continue;
                        }
                        break;
                    }
                    let mut date = None;
                    if is_word(sql, toks.get(j), "FOR") {
                        if !is_word(sql, toks.get(j + 1), "DATE") {
                            return Err(Error::Parse(
                                "VACUUM ... FOR must be followed by DATE".to_string(),
                            ));
                        }
                        let date_tok = toks.get(j + 2).copied().ok_or_else(|| {
                            Error::Parse("FOR DATE expects a date string literal".to_string())
                        })?;
                        if date_tok.kind != TokKind::Str {
                            return Err(Error::Parse(
                                "FOR DATE expects a date string literal like '2026-01-01'"
                                    .to_string(),
                            ));
                        }
                        let raw = unquote_string_token(tok_text(sql, &date_tok));
                        let dotted = raw.replace('-', ".");
                        let parsed = crate::types::Date::parse(&dotted).map_err(|_| {
                            Error::Parse(format!(
                                "invalid FOR DATE {raw:?} (expected 'YYYY-MM-DD')"
                            ))
                        })?;
                        date = Some(parsed);
                        j += 3;
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(tok.end);
                    extras.vacuum = Some(VacuumSpec { tables, date, full });
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: "SELECT 1".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- SAMPLE BY ----
                if upper == "SAMPLE" && is_word(sql, toks.get(i + 1), "BY") {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "SAMPLE BY is only allowed directly inside a SELECT".to_string(),
                        ));
                    };
                    let (interval_ns, calendar, mut j) = parse_sample_interval(sql, &toks, i + 2)?;
                    if calendar.is_none() && interval_ns <= 0 {
                        return Err(Error::Parse(
                            "SAMPLE BY interval must be positive".to_string(),
                        ));
                    }
                    if let Some(c) = calendar {
                        let n = match c {
                            SampleCalendar::Months(n)
                            | SampleCalendar::Years(n)
                            | SampleCalendar::Weeks(n) => n,
                        };
                        if n <= 0 {
                            return Err(Error::Parse(
                                "SAMPLE BY interval must be positive".to_string(),
                            ));
                        }
                    }
                    let mut fill = FillSpec::None;
                    let mut align_first = false;
                    let mut zone: Option<String> = None;
                    let mut offset_ns: i64 = 0;
                    let mut align_calendar_seen = false;
                    let mut offset_seen = false;
                    let mut from_wall_ns: Option<i64> = None;
                    let mut to_wall_ns: Option<i64> = None;
                    let mut seen_suffix = false;
                    // Optional FROM '…' TO '…' (only directly after
                    // the interval), then FILL(...) / ALIGN TO ... /
                    // TIME ZONE '…' / WITH OFFSET '…' clauses.
                    loop {
                        if is_word(sql, toks.get(j), "FROM") {
                            if seen_suffix || from_wall_ns.is_some() {
                                return Err(Error::Parse(
                                    "SAMPLE BY FROM ... TO ... must directly follow the SAMPLE BY interval"
                                        .to_string(),
                                ));
                            }
                            let (from_ns, after_from) =
                                parse_sample_timestamp(sql, &toks, j + 1, "FROM")?;
                            if !is_word(sql, toks.get(after_from), "TO") {
                                return Err(Error::Parse(
                                    "SAMPLE BY FROM requires a TO timestamp".to_string(),
                                ));
                            }
                            let (to_ns, after_to) =
                                parse_sample_timestamp(sql, &toks, after_from + 1, "TO")?;
                            if to_ns < from_ns {
                                return Err(Error::Parse(
                                    "TO timestamp must not be earlier than FROM timestamp"
                                        .to_string(),
                                ));
                            }
                            from_wall_ns = Some(from_ns);
                            to_wall_ns = Some(to_ns);
                            seen_suffix = true;
                            j = after_to;
                            continue;
                        }
                        if is_word(sql, toks.get(j), "FILL") && is_sym(toks.get(j + 1), b'(') {
                            let group_end = skip_balanced(&toks, j + 1);
                            let inner_from = j + 2;
                            let inner_to = group_end.saturating_sub(1);
                            if inner_from > inner_to || group_end > toks.len() {
                                return Err(Error::Parse(
                                    "unterminated FILL(...) clause".to_string(),
                                ));
                            }
                            fill = parse_fill(sql, &toks, inner_from, inner_to)?;
                            seen_suffix = true;
                            j = group_end;
                            continue;
                        }
                        if is_word(sql, toks.get(j), "ALIGN") && is_word(sql, toks.get(j + 1), "TO")
                        {
                            if is_word(sql, toks.get(j + 2), "CALENDAR") {
                                align_first = false;
                                align_calendar_seen = true;
                                seen_suffix = true;
                                j += 3;
                                continue;
                            }
                            if is_word(sql, toks.get(j + 2), "FIRST")
                                && is_word(sql, toks.get(j + 3), "OBSERVATION")
                            {
                                align_first = true;
                                align_calendar_seen = false;
                                seen_suffix = true;
                                j += 4;
                                continue;
                            }
                            return Err(Error::Unsupported(
                                "ALIGN TO must be CALENDAR or FIRST OBSERVATION".to_string(),
                            ));
                        }
                        if is_word(sql, toks.get(j), "TIME")
                            && is_word(sql, toks.get(j + 1), "ZONE")
                        {
                            if offset_seen {
                                return Err(Error::Parse(
                                    "SAMPLE BY TIME ZONE must precede WITH OFFSET".to_string(),
                                ));
                            }
                            let zt = toks.get(j + 2).copied().ok_or_else(|| {
                                Error::Parse("TIME ZONE requires a zone name".to_string())
                            })?;
                            let name = match zt.kind {
                                TokKind::Str => {
                                    let text = tok_text(sql, &zt);
                                    text.strip_prefix('\'')
                                        .and_then(|s| s.strip_suffix('\''))
                                        .unwrap_or(text)
                                        .replace("''", "'")
                                }
                                TokKind::Word => tok_text(sql, &zt).to_string(),
                                _ => {
                                    return Err(Error::Parse(
                                        "TIME ZONE requires a quoted zone name".to_string(),
                                    ))
                                }
                            };
                            crate::sql::tz::parse_zone(&name)?;
                            zone = Some(name);
                            seen_suffix = true;
                            j += 3;
                            continue;
                        }
                        if is_word(sql, toks.get(j), "WITH")
                            && is_word(sql, toks.get(j + 1), "OFFSET")
                        {
                            if !align_calendar_seen || align_first || offset_seen {
                                return Err(Error::Parse(
                                    "SAMPLE BY WITH OFFSET requires a preceding ALIGN TO CALENDAR"
                                        .to_string(),
                                ));
                            }
                            let ot = toks.get(j + 2).copied().ok_or_else(|| {
                                Error::Parse(
                                    "WITH OFFSET requires an offset string like '02:00'"
                                        .to_string(),
                                )
                            })?;
                            if ot.kind != TokKind::Str {
                                return Err(Error::Parse(
                                    "WITH OFFSET requires a quoted offset string like '02:00'"
                                        .to_string(),
                                ));
                            }
                            let text = unquote_string_token(tok_text(sql, &ot));
                            offset_ns = parse_offset_ns(&text)?;
                            offset_seen = true;
                            seen_suffix = true;
                            j += 3;
                            continue;
                        }
                        break;
                    }
                    if align_first && from_wall_ns.is_some() {
                        return Err(Error::Unsupported(
                            "ALIGN TO FIRST OBSERVATION is incompatible with FROM-TO".to_string(),
                        ));
                    }
                    // Align-first weeks are plain fixed-width buckets
                    // spaced from the first observation (the ISO
                    // Monday calendar grid applies only to calendar
                    // alignment), so fold them into the fixed path.
                    let (interval_ns, calendar) = if align_first {
                        match calendar {
                            Some(SampleCalendar::Weeks(n)) => {
                                let ns = n
                                    .checked_mul(7)
                                    .and_then(|d| d.checked_mul(crate::sql::value::NS_PER_DAY))
                                    .ok_or_else(|| {
                                        Error::Parse("SAMPLE BY interval is too large".to_string())
                                    })?;
                                (ns, None)
                            }
                            other => (interval_ns, other),
                        }
                    } else {
                        (interval_ns, calendar)
                    };
                    let _ = &mut j;
                    if extras
                        .samples
                        .insert(
                            scope_id,
                            SampleSpec {
                                interval_ns,
                                calendar,
                                fill,
                                align_first,
                                zone,
                                offset_ns,
                                from_wall_ns,
                                to_wall_ns,
                            },
                        )
                        .is_some()
                    {
                        return Err(Error::Unsupported(
                            "multiple SAMPLE BY clauses in one SELECT".to_string(),
                        ));
                    }
                    let start = tok.start;
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    edits.push(Edit {
                        start,
                        end,
                        replacement: " ".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- LATEST ON ----
                if upper == "LATEST" && is_word(sql, toks.get(i + 1), "ON") {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "LATEST ON is only allowed directly inside a SELECT".to_string(),
                        ));
                    };
                    let col_tok = toks.get(i + 2).copied().ok_or_else(|| {
                        Error::Parse("LATEST ON requires a timestamp column".to_string())
                    })?;
                    let ts_col = ident_name(sql, &col_tok).ok_or_else(|| {
                        Error::Parse("LATEST ON requires a timestamp column name".to_string())
                    })?;
                    let mut j = i + 3;
                    let mut partition_cols = Vec::new();
                    if is_word(sql, toks.get(j), "PARTITION") && is_word(sql, toks.get(j + 1), "BY")
                    {
                        j += 2;
                        loop {
                            let ct = toks.get(j).copied().ok_or_else(|| {
                                Error::Parse(
                                    "PARTITION BY requires at least one column".to_string(),
                                )
                            })?;
                            let name = ident_name(sql, &ct).ok_or_else(|| {
                                Error::Parse("PARTITION BY requires column names".to_string())
                            })?;
                            partition_cols.push(name);
                            j += 1;
                            if is_sym(toks.get(j), b',') {
                                j += 1;
                                continue;
                            }
                            break;
                        }
                    }
                    if extras
                        .latests
                        .insert(
                            scope_id,
                            LatestSpec {
                                ts_col,
                                partition_cols,
                            },
                        )
                        .is_some()
                    {
                        return Err(Error::Unsupported(
                            "multiple LATEST ON clauses in one SELECT".to_string(),
                        ));
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: " ".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- WINDOW JOIN ----
                if upper == "WINDOW" && is_word(sql, toks.get(i + 1), "JOIN") {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "WINDOW JOIN is only allowed in a FROM clause inside a SELECT"
                                .to_string(),
                        ));
                    };
                    let scan = scan_window_join(sql, &toks, i + 1)?;
                    let ord_entry = asof_ordinals.entry(scope_id).or_insert(0);
                    let ord = *ord_entry;
                    *ord_entry = ord + 1;
                    extras.window_joins.insert((scope_id, ord), scan.spec);
                    edits.push(Edit {
                        start: tok.start,
                        end: tok.end,
                        replacement: "ASOF".to_string(),
                    });
                    if !scan.native {
                        edits.push(Edit {
                            start: scan.insert_at,
                            end: scan.insert_at,
                            replacement: format!(" MATCH_CONDITION ({})", scan.cond),
                        });
                    }
                    if let Some((on_from, on_to)) = scan.on_span {
                        let start = toks.get(on_from).map(|t| t.start).unwrap_or(sql.len());
                        let end = toks
                            .get(on_to.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        edits.push(Edit {
                            start,
                            end,
                            replacement: " ".to_string(),
                        });
                    }
                    for (ds, de) in scan.delete_spans {
                        let start = toks.get(ds).map(|t| t.start).unwrap_or(sql.len());
                        let end = toks
                            .get(de.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        edits.push(Edit {
                            start,
                            end,
                            replacement: " ".to_string(),
                        });
                    }
                    i += 1;
                    continue;
                }
                // ---- ASOF JOIN / LT JOIN / SPLICE JOIN ----
                let is_asof = upper == "ASOF" && is_word(sql, toks.get(i + 1), "JOIN");
                let is_lt = upper == "LT" && is_word(sql, toks.get(i + 1), "JOIN");
                let is_splice = upper == "SPLICE" && is_word(sql, toks.get(i + 1), "JOIN");
                if is_asof || is_lt || is_splice {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "ASOF JOIN / LT JOIN / SPLICE JOIN is only allowed in a FROM \
                             clause inside a SELECT"
                                .to_string(),
                        ));
                    };
                    let scan = scan_asof(sql, &toks, i + 1)?;
                    let ord_entry = asof_ordinals.entry(scope_id).or_insert(0);
                    let ord = *ord_entry;
                    *ord_entry = ord + 1;
                    extras.asofs.insert(
                        (scope_id, ord),
                        AsofSpec {
                            tolerance_ns: scan.tolerance_ns,
                            strict: is_lt,
                            bare_cols: scan.bare_cols.clone(),
                            splice: is_splice,
                        },
                    );
                    if is_lt || is_splice {
                        edits.push(Edit {
                            start: tok.start,
                            end: tok.end,
                            replacement: "ASOF".to_string(),
                        });
                    }
                    if !scan.native {
                        edits.push(Edit {
                            start: scan.insert_at,
                            end: scan.insert_at,
                            replacement: format!(" MATCH_CONDITION ({})", scan.cond),
                        });
                    }
                    if let Some((on_from, on_to)) = scan.on_span {
                        let start = toks.get(on_from).map(|t| t.start).unwrap_or(sql.len());
                        let end = toks
                            .get(on_to.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        edits.push(Edit {
                            start,
                            end,
                            replacement: " ".to_string(),
                        });
                    }
                    if let Some((tol_from, tol_to)) = scan.tol_span {
                        let start = toks.get(tol_from).map(|t| t.start).unwrap_or(sql.len());
                        let end = toks
                            .get(tol_to.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        edits.push(Edit {
                            start,
                            end,
                            replacement: " ".to_string(),
                        });
                    }
                    i += 1;
                    continue;
                }
            }
            _ => {}
        }
        i += 1;
    }

    // Apply edits in order, skipping any that fall inside an already
    // applied span (e.g. a SAMPLE BY removal inside a deleted ON).
    edits.sort_by_key(|e| (e.start, e.end));
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    for edit in &edits {
        if edit.start < cursor {
            continue;
        }
        if edit.start > sql.len() || edit.end > sql.len() || edit.end < edit.start {
            continue;
        }
        out.push_str(sql.get(cursor..edit.start).unwrap_or(""));
        out.push_str(&edit.replacement);
        cursor = edit.end;
    }
    out.push_str(sql.get(cursor..).unwrap_or(""));
    Ok(Preparsed { sql: out, extras })
}
