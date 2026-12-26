use super::*;

/// End token index (exclusive) of a `::type[::type ...]` cast chain
/// starting at token `i` (the first `:`). Consumes dotted type names,
/// an optional `(...)` typmod/precision group, `[]` array markers and
/// multi-word type continuations (`WITHOUT TIME ZONE`, ...).
fn cast_chain_end(sql: &str, toks: &[Tok], mut i: usize) -> usize {
    while is_sym(toks.get(i), b':') && is_sym(toks.get(i + 1), b':') {
        i += 2;
        if matches!(
            toks.get(i).map(|t| t.kind),
            Some(TokKind::Word) | Some(TokKind::QIdent)
        ) {
            i += 1;
            while is_sym(toks.get(i), b'.')
                && matches!(
                    toks.get(i + 1).map(|t| t.kind),
                    Some(TokKind::Word) | Some(TokKind::QIdent)
                )
            {
                i += 2;
            }
        } else {
            break;
        }
        if is_sym(toks.get(i), b'(') {
            i = skip_balanced(toks, i);
        }
        while is_sym(toks.get(i), b'[') {
            i += 1;
            while i < toks.len() && !is_sym(toks.get(i), b']') {
                i += 1;
            }
            if is_sym(toks.get(i), b']') {
                i += 1;
            }
        }
        loop {
            match toks.get(i) {
                Some(t) if t.kind == TokKind::Word => {
                    let upper = tok_text(sql, t).to_ascii_uppercase();
                    if matches!(
                        upper.as_str(),
                        "WITHOUT" | "WITH" | "TIME" | "ZONE" | "PRECISION"
                    ) {
                        i += 1;
                        continue;
                    }
                    break;
                }
                _ => break,
            }
        }
    }
    i
}

/// End token index (exclusive) of one primary operand starting at
/// token `i`: a literal, a (possibly qualified / called) name, a
/// parenthesised group or a signed primary, plus any trailing cast
/// chain. Used only to find the end of a `||` concatenation operand.
fn primary_end(sql: &str, toks: &[Tok], mut i: usize) -> usize {
    if is_sym(toks.get(i), b'-') || is_sym(toks.get(i), b'+') {
        i += 1;
    }
    match toks.get(i).map(|t| t.kind) {
        Some(TokKind::Sym(b'(')) => {
            i = skip_balanced(toks, i);
        }
        Some(TokKind::Str) | Some(TokKind::Number) | Some(TokKind::Interval) => {
            i += 1;
        }
        Some(TokKind::Word) | Some(TokKind::QIdent) => {
            i += 1;
            while is_sym(toks.get(i), b'.')
                && matches!(
                    toks.get(i + 1).map(|t| t.kind),
                    Some(TokKind::Word) | Some(TokKind::QIdent)
                )
            {
                i += 2;
            }
            if is_sym(toks.get(i), b'(') {
                i = skip_balanced(toks, i);
            }
        }
        _ => return i,
    }
    while is_sym(toks.get(i), b':') && is_sym(toks.get(i + 1), b':') {
        i = cast_chain_end(sql, toks, i);
    }
    i
}

/// Parenthesise the bare interval-IN form `<expr> [NOT] IN '<string>'`
/// (issue #257) for sqlparser, WITHOUT deciding its meaning here
/// (issues #275/#276: the old textual range rewrite claimed every
/// IN-string regardless of column type or trailing operators).
///
/// * A bare trailing string (`IN '<string>'` followed by a syntactic
///   boundary) is wrapped as `IN (__interval_in_257 '<string>')`:
///   a distinct marker node the planner recognises and lowers only
///   when the left-hand side resolves to TIMESTAMP/TIMESTAMPTZ;
///   every other type compares by equality, as reference engine B.
/// * A trailing cast (`IN '<string>'::timestamp`), `||` operand or
///   `COLLATE` belongs to the operand, so the whole operand is
///   wrapped unmarked (`IN ('<string>'::timestamp)`): ordinary IN
///   semantics, the cast/concatenation applied to the value first.
///   A pure string-literal `||` chain keeps the marker on its first
///   literal so the planner can fold it back to the bare string.
/// * `IN` as the `POSITION(substr IN string)` separator is left
///   untouched: string/comment/dollar-quoted bodies never reach
///   this scan as Word tokens, and the enclosing-paren stack skips
///   an `IN` whose innermost function call is `POSITION`.
/// * Parenthesised lists/subqueries are untouched (the token after
///   `IN` is not a bare string token).
pub(super) fn parenthesize_bare_in(sql: &str, toks: &[Tok], edits: &mut Vec<Edit>) {
    // Function name for each open paren (uppercased, unquoted), so a
    // POSITION(...) separator IN can be recognised at its own level.
    let mut paren_stack: Vec<Option<String>> = Vec::new();
    let mut i = 0usize;
    while i < toks.len() {
        let t = toks[i];
        match t.kind {
            TokKind::Sym(b'(') => {
                let name = if i > 0 {
                    match toks[i - 1].kind {
                        TokKind::Word => Some(tok_text(sql, &toks[i - 1]).to_ascii_uppercase()),
                        TokKind::QIdent => {
                            ident_name(sql, &toks[i - 1]).map(|n| n.to_ascii_uppercase())
                        }
                        _ => None,
                    }
                } else {
                    None
                };
                paren_stack.push(name);
                i += 1;
                continue;
            }
            TokKind::Sym(b')') => {
                paren_stack.pop();
                i += 1;
                continue;
            }
            TokKind::Sym(b';') => {
                paren_stack.clear();
                i += 1;
                continue;
            }
            _ => {}
        }
        if is_word(sql, Some(&t), "IN") && toks.get(i + 1).map(|x| x.kind) == Some(TokKind::Str) {
            if matches!(paren_stack.last(), Some(Some(name)) if name == "POSITION") {
                i += 1;
                continue;
            }
            let str_idx = i + 1;
            let str_tok = toks[str_idx];
            let next = toks.get(str_idx + 1).copied();
            // Trailing cast: the operand is `'<string>'::type...`, an
            // ordinary (unmarked) IN list element.
            if is_sym(next.as_ref(), b':') && is_sym(toks.get(str_idx + 2), b':') {
                let end = cast_chain_end(sql, toks, str_idx + 1);
                edits.push(Edit {
                    start: str_tok.start,
                    end: str_tok.start,
                    replacement: "(".to_string(),
                });
                edits.push(Edit {
                    start: toks[end - 1].end,
                    end: toks[end - 1].end,
                    replacement: ")".to_string(),
                });
                i = end;
                continue;
            }
            // Trailing concatenation: wrap the whole `||` chain; the
            // marker stays on the first literal for planner folding.
            if is_sym(next.as_ref(), b'|') && is_sym(toks.get(str_idx + 2), b'|') {
                let mut end = str_idx + 1;
                while is_sym(toks.get(end), b'|') && is_sym(toks.get(end + 1), b'|') {
                    let p_end = primary_end(sql, toks, end + 2);
                    if p_end == end + 2 {
                        break;
                    }
                    end = p_end;
                }
                if end > str_idx + 1 {
                    let op_end = toks[end - 1].end;
                    let operand = sql.get(str_tok.start..op_end).unwrap_or("");
                    edits.push(Edit {
                        start: str_tok.start,
                        end: op_end,
                        replacement: format!("({INTERVAL_IN_MARKER} {operand})"),
                    });
                    i = end;
                    continue;
                }
            }
            // Trailing COLLATE belongs to the operand (ordinary IN).
            if is_word(sql, next.as_ref(), "COLLATE") {
                let mut end = str_idx + 2;
                if matches!(
                    toks.get(end).map(|x| x.kind),
                    Some(TokKind::Word) | Some(TokKind::QIdent)
                ) {
                    end += 1;
                }
                edits.push(Edit {
                    start: str_tok.start,
                    end: str_tok.start,
                    replacement: "(".to_string(),
                });
                edits.push(Edit {
                    start: toks[end - 1].end,
                    end: toks[end - 1].end,
                    replacement: ")".to_string(),
                });
                i = end;
                continue;
            }
            // Bare form at a syntactic boundary: mark it distinctly
            // for the planner; no range decision is made here.
            edits.push(Edit {
                start: str_tok.start,
                end: str_tok.end,
                replacement: format!("({INTERVAL_IN_MARKER} {})", tok_text(sql, &str_tok)),
            });
            i = str_idx + 1;
            continue;
        }
        i += 1;
    }
}

/// Apply [`parenthesize_bare_in`] to an SQL fragment (used for
/// condition texts copied verbatim into MATCH_CONDITION rewrites,
/// whose source span is deleted by another edit).
pub(super) fn bare_in_wrapped(text: &str) -> String {
    if !text.contains('\'') {
        return text.to_string();
    }
    let toks = lex(text);
    let mut edits: Vec<Edit> = Vec::new();
    parenthesize_bare_in(text, &toks, &mut edits);
    if edits.is_empty() {
        return text.to_string();
    }
    edits.sort_by_key(|e| (e.start, e.end));
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    for e in &edits {
        if e.start < cursor {
            continue;
        }
        out.push_str(text.get(cursor..e.start).unwrap_or(""));
        out.push_str(&e.replacement);
        cursor = e.end;
    }
    out.push_str(text.get(cursor..).unwrap_or(""));
    out
}

pub(super) fn rewrite_between_symmetric(
    sql: &str,
    toks: &[Tok],
    edits: &mut Vec<Edit>,
) -> Result<()> {
    let mut depth = 0i32;
    let mut i = 0usize;
    while i < toks.len() {
        match toks[i].kind {
            TokKind::Sym(b'(') => {
                depth += 1;
                i += 1;
                continue;
            }
            TokKind::Sym(b')') => {
                depth -= 1;
                i += 1;
                continue;
            }
            TokKind::Sym(b';') => {
                depth = 0;
                i += 1;
                continue;
            }
            _ => {}
        }
        if toks[i].kind == TokKind::Word
            && tok_text(sql, &toks[i]).eq_ignore_ascii_case("BETWEEN")
            && is_word(sql, toks.get(i + 1), "SYMMETRIC")
        {
            let at_depth = depth;
            // Find the AND that closes this BETWEEN at the same depth.
            let mut j = i + 2;
            let mut and_pos = None;
            while j < toks.len() {
                match toks[j].kind {
                    TokKind::Sym(b'(') => depth += 1,
                    TokKind::Sym(b')') => {
                        depth -= 1;
                        if depth < at_depth {
                            break;
                        }
                    }
                    TokKind::Sym(b';') if depth == at_depth => break,
                    TokKind::Word if depth == at_depth && is_word(sql, Some(&toks[j]), "AND") => {
                        and_pos = Some(j);
                        break;
                    }
                    _ => {}
                }
                j += 1;
            }
            let Some(and_idx) = and_pos else {
                return Err(Error::Unsupported(
                    "BETWEEN SYMMETRIC requires a matching AND".to_string(),
                ));
            };
            // An AND immediately after SYMMETRIC means there is no lower
            // bound. Refuse it cleanly rather than slicing SYMMETRIC as one.
            if and_idx <= i + 2 {
                return Err(Error::Unsupported(
                    "BETWEEN SYMMETRIC requires a lower bound".to_string(),
                ));
            }
            // End of the high bound: the last token before the next
            // boundary at the same depth. Track an Option so a missing
            // upper bound is a clean error, never `toks[toks.len()]`.
            let mut high_last: Option<usize> = None;
            let mut k = and_idx + 1;
            let mut hdepth = at_depth;
            while k < toks.len() {
                let boundary = match toks[k].kind {
                    TokKind::Sym(b'(') => {
                        hdepth += 1;
                        false
                    }
                    TokKind::Sym(b')') if hdepth > at_depth => {
                        hdepth -= 1;
                        false
                    }
                    TokKind::Sym(b')') | TokKind::Sym(b',') | TokKind::Sym(b';')
                        if hdepth == at_depth =>
                    {
                        true
                    }
                    // Any clause keyword, conjunction, or expression
                    // terminator ends the bound. Without this list the
                    // rewrite swallows AS/FROM/ORDER/... into the bound
                    // and produces unparseable SQL.
                    TokKind::Word
                        if hdepth == at_depth
                            && matches!(
                                tok_text(sql, &toks[k]).to_ascii_uppercase().as_str(),
                                "AND"
                                    | "OR"
                                    | "NOT"
                                    | "WHERE"
                                    | "HAVING"
                                    | "ON"
                                    | "WHEN"
                                    | "THEN"
                                    | "ELSE"
                                    | "END"
                                    | "AS"
                                    | "FROM"
                                    | "GROUP"
                                    | "ORDER"
                                    | "BY"
                                    | "LIMIT"
                                    | "OFFSET"
                                    | "FETCH"
                                    | "FOR"
                                    | "UNION"
                                    | "EXCEPT"
                                    | "INTERSECT"
                                    | "WINDOW"
                                    | "QUALIFY"
                                    | "INTO"
                                    | "RETURNING"
                                    | "JOIN"
                                    | "INNER"
                                    | "LEFT"
                                    | "RIGHT"
                                    | "FULL"
                                    | "OUTER"
                                    | "CROSS"
                                    | "USING"
                                    | "IS"
                                    | "IN"
                                    | "LIKE"
                                    | "BETWEEN"
                                    | "SIMILAR"
                                    | "ESCAPE"
                                    | "COLLATE"
                                    | "CASE"
                                    | "DISTINCT"
                                    | "ALL"
                                    | "SAMPLE"
                                    | "LATEST"
                                    | "ASOF"
                                    | "WITH"
                            ) =>
                    {
                        true
                    }
                    _ => false,
                };
                if boundary {
                    break;
                }
                high_last = Some(k);
                k += 1;
            }
            let Some(high_last) = high_last else {
                return Err(Error::Unsupported(
                    "BETWEEN SYMMETRIC requires an upper bound".to_string(),
                ));
            };
            // Start of the left-hand expression: identifiers, dots or
            // a single parenthesised group immediately before BETWEEN.
            let mut lhs_start = i.saturating_sub(1);
            while lhs_start > 0 {
                let t = toks[lhs_start - 1];
                match t.kind {
                    TokKind::Number | TokKind::Str | TokKind::QIdent => {}
                    TokKind::Word => {
                        // Stop at a clause/operator keyword: only a
                        // simple column or literal is a safe rewrite.
                        let w = tok_text(sql, &t).to_ascii_uppercase();
                        if matches!(
                            w.as_str(),
                            "SELECT"
                                | "WHERE"
                                | "AND"
                                | "OR"
                                | "ON"
                                | "HAVING"
                                | "WHEN"
                                | "THEN"
                                | "ELSE"
                                | "CASE"
                                | "BY"
                                | "FROM"
                                | "AS"
                                | "NOT"
                                | "IS"
                                | "IN"
                                | "LIKE"
                                | "BETWEEN"
                                | "LIMIT"
                                | "OFFSET"
                        ) {
                            break;
                        }
                    }
                    TokKind::Sym(b'.') | TokKind::Sym(b':') => {}
                    _ => break,
                }
                lhs_start -= 1;
            }
            if lhs_start >= i {
                return Err(Error::Unsupported(
                    "BETWEEN SYMMETRIC needs a simple left-hand expression (column or literal)"
                        .to_string(),
                ));
            }
            let lhs = sql[toks[lhs_start].start..toks[i - 1].end].trim();
            let low = sql[toks[i + 2].start..toks[and_idx - 1].end].trim();
            let high = sql[toks[and_idx + 1].start..toks[high_last].end].trim();
            if low.is_empty() || high.is_empty() {
                return Err(Error::Unsupported(
                    "BETWEEN SYMMETRIC has an empty bound".to_string(),
                ));
            }
            // PostgreSQL's CASE form (not OR): a NULL bound makes the
            // `a <= b` condition NULL, which takes the ELSE branch and
            // yields false where the OR form would yield NULL.
            edits.push(Edit {
                start: toks[lhs_start].start,
                end: toks[high_last].end,
                replacement: format!(
                    "(CASE WHEN {low} <= {high} THEN {lhs} BETWEEN {low} AND {high} \
                     ELSE {lhs} BETWEEN {high} AND {low} END)"
                ),
            });
            i = high_last + 1;
            continue;
        }
        i += 1;
    }
    Ok(())
}

/// Rewrite PostgreSQL `ORDER BY <expr> USING <|>|<=|>=` into the
/// equivalent `ASC`/`DESC`, which sqlparser's GenericDialect accepts.
/// Other ordering operators are refused with a clear message.
pub(super) fn rewrite_order_by_using(sql: &str, toks: &[Tok], edits: &mut Vec<Edit>) -> Result<()> {
    let mut depth = 0i32;
    let mut in_order = false;
    let mut i = 0usize;
    while i < toks.len() {
        match toks[i].kind {
            TokKind::Sym(b'(') => {
                depth += 1;
                i += 1;
                continue;
            }
            TokKind::Sym(b')') => {
                depth -= 1;
                if depth <= 0 {
                    in_order = false;
                }
                i += 1;
                continue;
            }
            TokKind::Sym(b';') => {
                in_order = false;
                i += 1;
                continue;
            }
            _ => {}
        }
        if depth == 0 && toks[i].kind == TokKind::Word {
            let w = tok_text(sql, &toks[i]).to_ascii_uppercase();
            if w == "ORDER" && is_word(sql, toks.get(i + 1), "BY") {
                in_order = true;
                i += 2;
                continue;
            }
            if matches!(
                w.as_str(),
                "LIMIT"
                    | "OFFSET"
                    | "FETCH"
                    | "FOR"
                    | "WHERE"
                    | "GROUP"
                    | "HAVING"
                    | "UNION"
                    | "EXCEPT"
                    | "INTERSECT"
            ) {
                in_order = false;
            }
            if w == "USING" && in_order {
                let next = toks.get(i + 1).map(|t| t.kind);
                let (replacement, span) = match next {
                    Some(TokKind::Sym(b'<')) => {
                        if toks.get(i + 2).map(|t| t.kind) == Some(TokKind::Sym(b'=')) {
                            ("ASC", 2)
                        } else {
                            ("ASC", 1)
                        }
                    }
                    Some(TokKind::Sym(b'>')) => {
                        if toks.get(i + 2).map(|t| t.kind) == Some(TokKind::Sym(b'=')) {
                            ("DESC", 2)
                        } else {
                            ("DESC", 1)
                        }
                    }
                    _ => {
                        return Err(Error::Unsupported(
                            "ORDER BY ... USING supports only <, >, <= and >= (use ASC/DESC)"
                                .to_string(),
                        ))
                    }
                };
                let end_tok = toks[i + span];
                edits.push(Edit {
                    start: toks[i].start,
                    end: end_tok.end,
                    replacement: replacement.to_string(),
                });
                i += span + 1;
                continue;
            }
        }
        i += 1;
    }
    Ok(())
}

/// Extract a `CREATE MATERIALIZED VIEW` spec: scan the statement
/// head (`CREATE [OR REPLACE] MATERIALIZED VIEW [IF NOT EXISTS]
/// <name> [WITH (<options>)] AS <query> [trailing clauses]`),
/// pull `AUTO_REFRESH` out of any `WITH (…)` option list (before
/// `AS` or trailing), strip a trailing `WITH [NO] DATA` / trailing
/// `WITH (AUTO_REFRESH…)` from the text handed onward (sqlparser
/// has no trailing-clause grammar for CREATE VIEW), and capture
/// the defining query's original text. Returns
/// `(rewritten_sql, spec)`; `None` when the statement is not a
/// materialized-view creation.
pub(super) fn extract_create_matview(sql: &str) -> Option<(String, MatViewCreateSpec)> {
    let toks = lex(sql);
    let mut i = 0usize;
    let word = |i: usize, w: &str| is_word(sql, toks.get(i), w);
    if !word(i, "CREATE") {
        return None;
    }
    i += 1;
    if word(i, "OR") && word(i + 1, "REPLACE") {
        i += 2;
    }
    if !(word(i, "MATERIALIZED") && word(i + 1, "VIEW")) {
        return None;
    }
    i += 2;
    if word(i, "IF") && word(i + 1, "NOT") && word(i + 2, "EXISTS") {
        i += 3;
    }
    // View name: ident (. ident)*
    ident_name(sql, toks.get(i)?)?;
    i += 1;
    while is_sym(toks.get(i), b'.') {
        ident_name(sql, toks.get(i + 1)?)?;
        i += 2;
    }
    let mut auto_refresh_secs: Option<u64> = None;
    // Optional storage options WITH (<k> = <v>, …) before AS:
    // sqlparser parses these into the AST, but the spec captures
    // AUTO_REFRESH uniformly (including the trailing position
    // sqlparser cannot reach).
    if word(i, "WITH") && is_sym(toks.get(i + 1), b'(') {
        let mut depth = 0i32;
        let mut j = i + 1;
        let mut close = None;
        while j < toks.len() {
            match toks[j].kind {
                TokKind::Sym(b'(') => depth += 1,
                TokKind::Sym(b')') => {
                    depth -= 1;
                    if depth == 0 {
                        close = Some(j);
                        break;
                    }
                }
                _ => {}
            }
            j += 1;
        }
        let close = close?;
        auto_refresh_secs = scan_auto_refresh(sql, &toks, i + 2, close);
        i = close + 1;
    }
    // AS <query>
    if !word(i, "AS") {
        return None;
    }
    let query_start = toks[i].end;
    // Trailing clauses: ignore a final ';', then
    //   WITH (…AUTO_REFRESH…)  |  WITH NO DATA  |  WITH DATA
    let mut end_tok = toks.len();
    if end_tok > 0 && toks[end_tok - 1].kind == TokKind::Sym(b';') {
        end_tok -= 1;
    }
    let mut with_data = true;
    let mut strip_from: Option<usize> = None; // token index
    let at = |idx: usize, w: &str| -> bool { idx < end_tok && is_word(sql, toks.get(idx), w) };
    if end_tok >= 3 && at(end_tok - 3, "WITH") && at(end_tok - 2, "NO") && at(end_tok - 1, "DATA") {
        with_data = false;
        strip_from = Some(end_tok - 3);
    } else if end_tok >= 2 && at(end_tok - 2, "WITH") && at(end_tok - 1, "DATA") {
        strip_from = Some(end_tok - 2);
    } else if end_tok >= 1 && toks[end_tok - 1].kind == TokKind::Sym(b')') {
        // Trailing WITH (…) — find its matching '(' and the WITH.
        let mut depth = 0i32;
        let mut j = end_tok;
        let mut open = None;
        while j > 0 {
            j -= 1;
            match toks[j].kind {
                TokKind::Sym(b')') => depth += 1,
                TokKind::Sym(b'(') => {
                    depth -= 1;
                    if depth == 0 {
                        open = Some(j);
                        break;
                    }
                }
                _ => {}
            }
        }
        if let Some(open) = open {
            if open > 0 && is_word(sql, toks.get(open - 1), "WITH") {
                if let Some(secs) = scan_auto_refresh(sql, &toks, open + 1, end_tok - 1) {
                    auto_refresh_secs = Some(secs);
                    strip_from = Some(open - 1);
                }
            }
        }
    }
    let query_end_byte = match strip_from {
        Some(tok_idx) => toks[tok_idx].start,
        None => toks
            .get(end_tok.wrapping_sub(1))
            .map_or(sql.len(), |t| t.end),
    };
    if query_end_byte < query_start {
        return None;
    }
    let raw_query = sql[query_start..query_end_byte].trim();
    if raw_query.is_empty() {
        return None;
    }
    let rewritten = match strip_from {
        Some(tok_idx) => format!(
            "{}{}",
            sql[..toks[tok_idx].start].trim_end(),
            if end_tok < toks.len() { ";" } else { "" }
        ),
        None => sql.to_string(),
    };
    Some((
        rewritten,
        MatViewCreateSpec {
            query_sql: raw_query.to_string(),
            with_data,
            auto_refresh_secs,
        },
    ))
}

/// Scan tokens `[from, to)` for `AUTO_REFRESH = <value>` and parse
/// the value (string literal, number, or interval-ish word).
fn scan_auto_refresh(sql: &str, toks: &[Tok], from: usize, to: usize) -> Option<u64> {
    let mut i = from;
    while i < to {
        if is_word(sql, toks.get(i), "AUTO_REFRESH") {
            let mut j = i + 1;
            if is_sym(toks.get(j), b'=') {
                j += 1;
            }
            let tok = toks.get(j)?;
            let text = tok_text(sql, tok).trim();
            let text = if tok.kind == TokKind::Str {
                unquote_string_token(text)
            } else {
                text.to_string()
            };
            return super::super::matview::parse_auto_refresh_secs(&text);
        }
        i += 1;
    }
    None
}
