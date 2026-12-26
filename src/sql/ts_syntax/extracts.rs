use super::*;

/// Index just past the balanced `(...)` group starting at token `i`
/// (which must be `(`), or `toks.len()` when unbalanced.
pub(super) fn skip_balanced(toks: &[Tok], mut i: usize) -> usize {
    let mut depth = 0i32;
    while i < toks.len() {
        match toks[i].kind {
            TokKind::Sym(b'(') => depth += 1,
            TokKind::Sym(b')') => {
                depth -= 1;
                i += 1;
                if depth <= 0 {
                    return i;
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    i
}

/// Keywords that end a table factor / join relation.
fn is_relation_stop_word(word_upper: &str) -> bool {
    matches!(
        word_upper,
        "ON" | "MATCH_CONDITION"
            | "TOLERANCE"
            | "WHERE"
            | "GROUP"
            | "ORDER"
            | "LIMIT"
            | "HAVING"
            | "WINDOW"
            | "UNION"
            | "EXCEPT"
            | "INTERSECT"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "NATURAL"
            | "ASOF"
            | "SPLICE"
            | "RANGE"
            | "TIME"
            | "WJ"
            | "WJ1"
            | "PREVAILING"
            | "LT"
            | "SEMI"
            | "ANTI"
            | "LATERAL"
    )
}

pub(super) struct Edit {
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) replacement: String,
}

/// Find the end (token index, exclusive) of the relation factor
/// starting at token `i` (just after `JOIN`).
pub(super) fn relation_end(input: &str, toks: &[Tok], i: usize) -> usize {
    let mut j = i;
    match toks.get(j) {
        Some(t) if t.kind == TokKind::Sym(b'(') => {
            j = skip_balanced(toks, j);
        }
        Some(t) if t.kind == TokKind::Word || t.kind == TokKind::QIdent => {
            j += 1;
            while is_sym(toks.get(j), b'.')
                && matches!(
                    toks.get(j + 1).map(|t| t.kind),
                    Some(TokKind::Word) | Some(TokKind::QIdent)
                )
            {
                j += 2;
            }
        }
        _ => return j,
    }
    // Optional alias: [AS] name [(cols)].
    if is_word(input, toks.get(j), "AS") {
        j += 1;
        if matches!(
            toks.get(j).map(|t| t.kind),
            Some(TokKind::Word) | Some(TokKind::QIdent)
        ) {
            j += 1;
        }
    } else if let Some(t) = toks.get(j) {
        if t.kind == TokKind::QIdent {
            j += 1;
        } else if t.kind == TokKind::Word {
            let upper = tok_text(input, t).to_ascii_uppercase();
            if !is_relation_stop_word(&upper) {
                j += 1;
            }
        }
    }
    if is_sym(toks.get(j), b'(')
        && !matches!(toks.get(j - 1).map(|t| t.kind), Some(TokKind::Word) if is_relation_stop_word(&tok_text(input, &toks[j-1]).to_ascii_uppercase()))
    {
        // Column-alias list `alias(a, b)` — only when directly after an
        // alias we just consumed (a following `(` here after a bare
        // table name would be a table function; sqlparser will reject
        // that shape anyway, and consuming it is harmless).
        j = skip_balanced(toks, j);
    }
    j
}

pub(super) fn unquote_string_token(text: &str) -> String {
    let inner = text
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .unwrap_or(text);
    inner.replace("''", "'")
}

fn parse_number_literal(text: &str) -> std::result::Result<Value, Error> {
    if text.contains('.') || text.contains('e') || text.contains('E') {
        text.parse::<f64>()
            .map(Value::Float)
            .map_err(|_| Error::Parse(format!("invalid numeric literal {text:?}")))
    } else {
        match text.parse::<i64>() {
            Ok(v) => Ok(Value::Long(v)),
            Err(_) => text
                .parse::<f64>()
                .map(Value::Float)
                .map_err(|_| Error::Parse(format!("invalid numeric literal {text:?}"))),
        }
    }
}

/// Parse the inside of `FILL(...)` (token range) into a [`FillSpec`].
pub(super) fn parse_fill(
    input: &str,
    toks: &[Tok],
    from: usize,
    to: usize,
) -> std::result::Result<FillSpec, Error> {
    let inner: Vec<&Tok> = toks
        .get(from..to)
        .map(|s| s.iter().collect())
        .unwrap_or_default();
    let err = || {
        Error::Unsupported(
            "FILL argument must be one of NONE, NULL, PREV, LINEAR, or a single constant literal"
                .to_string(),
        )
    };
    if inner.is_empty() {
        return Err(err());
    }
    if inner.len() == 1 {
        let t = inner[0];
        return Ok(match t.kind {
            TokKind::Word => {
                let w = tok_text(input, t).to_ascii_uppercase();
                match w.as_str() {
                    "NONE" => FillSpec::None,
                    "NULL" => FillSpec::Null,
                    "PREV" => FillSpec::Prev,
                    "LINEAR" => FillSpec::Linear,
                    "TRUE" => FillSpec::Const(Value::Bool(true)),
                    "FALSE" => FillSpec::Const(Value::Bool(false)),
                    _ => return Err(err()),
                }
            }
            TokKind::Number => FillSpec::Const(parse_number_literal(tok_text(input, t))?),
            TokKind::Str => FillSpec::Const(Value::Text(unquote_string_token(tok_text(input, t)))),
            _ => return Err(err()),
        });
    }
    if inner.len() == 2 {
        let (a, b) = (inner[0], inner[1]);
        if a.kind == TokKind::Sym(b'-') && b.kind == TokKind::Number {
            let text = tok_text(input, b);
            return match parse_number_literal(text)? {
                Value::Long(v) => Ok(FillSpec::Const(Value::Long(-v))),
                Value::Float(f) => Ok(FillSpec::Const(Value::Float(-f))),
                _ => Err(err()),
            };
        }
    }
    Err(err())
}

/// Pre-parse one SQL statement, extracting time-series clauses.
/// Returns the rewritten SQL (clauses removed / ASOF joins rewritten
/// to sqlparser's MATCH_CONDITION form) plus the extracted clauses.
/// Try to read a whole-statement custom `ALTER TABLE` extension
/// form (design §4.2) starting at token `start` (the `ALTER` word).
/// `Ok(None)` means the head is not one of the custom forms — the
/// statement falls through to sqlparser + `plan_statement`. Once a
/// custom head matches, the form is claimed strictly: malformed
/// tails are parse errors here rather than confusing sqlparser
/// errors later. On success returns the spec plus the token index
/// just past the statement (at its `;` or end of input).
pub(super) fn extract_custom_alter(
    sql: &str,
    toks: &[Tok],
    start: usize,
) -> Result<Option<(AlterSpec, usize)>> {
    if !is_word(sql, toks.get(start + 1), "TABLE") {
        return Ok(None);
    }
    let mut j = start + 2;
    if is_word(sql, toks.get(j), "ONLY") {
        j += 1;
    }
    let ident_at = |idx: usize| -> Option<(String, usize)> {
        toks.get(idx)
            .and_then(|t| ident_name(sql, t))
            .map(|n| (n, idx + 1))
    };
    let Some((mut table, next)) = ident_at(j) else {
        return Ok(None);
    };
    j = next;
    while is_sym(toks.get(j), b'.') {
        let Some((part, next)) = ident_at(j + 1) else {
            return Ok(None);
        };
        table = part;
        j = next;
    }
    let expect_ident = |idx: usize, what: &str| -> Result<(String, usize)> {
        ident_at(idx).ok_or_else(|| Error::Parse(format!("ALTER TABLE ... expects {what}")))
    };
    let expect_end = |idx: usize| -> Result<usize> {
        match toks.get(idx) {
            None => Ok(idx),
            Some(t) if t.kind == TokKind::Sym(b';') => Ok(idx),
            Some(t) => Err(Error::Parse(format!(
                "unexpected token {:?} after ALTER TABLE statement",
                tok_text(sql, t)
            ))),
        }
    };
    let (action, end) = if is_word(sql, toks.get(j), "COPY")
        && is_word(sql, toks.get(j + 1), "COLUMN")
    {
        let (src, n1) = expect_ident(j + 2, "COPY COLUMN source column name")?;
        if !is_word(sql, toks.get(n1), "TO") {
            return Err(Error::Parse(
                "COPY COLUMN expects TO <dst column>".to_string(),
            ));
        }
        let (dst, n2) = expect_ident(n1 + 1, "COPY COLUMN destination column name")?;
        (AlterSpecAction::CopyColumn { src, dst }, expect_end(n2)?)
    } else if is_word(sql, toks.get(j), "REORDER") && is_word(sql, toks.get(j + 1), "COLUMNS") {
        if !is_sym(toks.get(j + 2), b'(') {
            return Err(Error::Parse(
                "REORDER COLUMNS expects (<column>, ...)".to_string(),
            ));
        }
        let mut cols = Vec::new();
        let mut k = j + 3;
        if is_sym(toks.get(k), b')') {
            k += 1;
        } else {
            loop {
                let (name, n) = expect_ident(k, "column name in REORDER COLUMNS")?;
                cols.push(name);
                k = n;
                if is_sym(toks.get(k), b',') {
                    k += 1;
                    continue;
                }
                if is_sym(toks.get(k), b')') {
                    k += 1;
                    break;
                }
                return Err(Error::Parse(
                    "REORDER COLUMNS expects ',' or ')'".to_string(),
                ));
            }
        }
        (AlterSpecAction::ReorderColumns { cols }, expect_end(k)?)
    } else if is_word(sql, toks.get(j), "REPAIR") && is_word(sql, toks.get(j + 1), "PARTITIONS") {
        (AlterSpecAction::RepairPartitions, expect_end(j + 2)?)
    } else if (is_word(sql, toks.get(j), "SET") || is_word(sql, toks.get(j), "DROP"))
        && (is_word(sql, toks.get(j + 1), "SORTED")
            || is_word(sql, toks.get(j + 1), "GROUPED")
            || is_word(sql, toks.get(j + 1), "CLUSTERED"))
    {
        let on = is_word(sql, toks.get(j), "SET");
        let (column, n) = expect_ident(j + 2, "column name after SET/DROP ...")?;
        let action = if is_word(sql, toks.get(j + 1), "SORTED") {
            AlterSpecAction::SetSorted { column, on }
        } else if is_word(sql, toks.get(j + 1), "GROUPED") {
            AlterSpecAction::SetGrouped { column, on }
        } else {
            AlterSpecAction::SetClustered { column, on }
        };
        (action, expect_end(n)?)
    } else {
        return Ok(None);
    };
    Ok(Some((AlterSpec { table, action }, end)))
}

/// Strip an `INSERT INTO t [[AS] alias]` target alias from the
/// statement head: sqlparser's `GenericDialect` does not parse
/// insert table aliases (`supports_insert_table_alias` is false),
/// so the alias tokens are removed by edit here and the normalized
/// alias is recorded in `extras` for INSERT planning. Handles the
/// explicit `AS alias` form and the bare form — a bare identifier
/// is only treated as an alias when it is not a clause keyword and
/// is followed by a column list or a VALUES/SELECT/DEFAULT/WITH
/// source, which keeps ordinary statements untouched.
pub(super) fn extract_insert_alias(
    sql: &str,
    toks: &[Tok],
    extras: &mut TsExtras,
    edits: &mut Vec<Edit>,
) {
    let mut i = 0usize;
    if !is_word(sql, toks.get(i), "INSERT") {
        return;
    }
    i += 1;
    // MySQL-style priority clauses the planner rejects later; skip
    // them so the table position is still found.
    while i < toks.len()
        && (is_word(sql, toks.get(i), "LOW_PRIORITY")
            || is_word(sql, toks.get(i), "DELAYED")
            || is_word(sql, toks.get(i), "HIGH_PRIORITY")
            || is_word(sql, toks.get(i), "IGNORE"))
    {
        i += 1;
    }
    if is_word(sql, toks.get(i), "INTO") {
        i += 1;
    }
    // Target table name: ident ('.' ident)*.
    match toks.get(i) {
        Some(t) if t.kind == TokKind::Word || t.kind == TokKind::QIdent => i += 1,
        _ => return,
    }
    while is_sym(toks.get(i), b'.')
        && matches!(
            toks.get(i + 1).map(|t| t.kind),
            Some(TokKind::Word) | Some(TokKind::QIdent)
        )
    {
        i += 2;
    }
    // Explicit form: AS alias.
    if is_word(sql, toks.get(i), "AS") {
        if let Some(a) = toks.get(i + 1) {
            if a.kind == TokKind::Word || a.kind == TokKind::QIdent {
                if let Some(name) = ident_name(sql, a) {
                    extras.insert_alias = Some(name);
                    edits.push(Edit {
                        start: toks[i].start,
                        end: a.end,
                        replacement: " ".to_string(),
                    });
                }
            }
        }
        return;
    }
    // Bare form: alias not followed by '(' or a source keyword is
    // not an alias (it would be the source/clause start itself).
    let Some(t) = toks.get(i).copied() else {
        return;
    };
    if t.kind != TokKind::Word && t.kind != TokKind::QIdent {
        return;
    }
    if t.kind == TokKind::Word {
        let upper = tok_text(sql, &t).to_ascii_uppercase();
        if matches!(
            upper.as_str(),
            "VALUES"
                | "SELECT"
                | "DEFAULT"
                | "WITH"
                | "TABLE"
                | "SET"
                | "BY"
                | "OVERRIDING"
                | "PARTITION"
                | "FORMAT"
                | "SETTINGS"
                | "ON"
                | "RETURNING"
        ) {
            return;
        }
    }
    let next_ok = match toks.get(i + 1) {
        Some(n) if n.kind == TokKind::Sym(b'(') => true,
        Some(n) => {
            is_word(sql, Some(n), "VALUES")
                || is_word(sql, Some(n), "SELECT")
                || is_word(sql, Some(n), "DEFAULT")
                || is_word(sql, Some(n), "WITH")
        }
        None => false,
    };
    if next_ok {
        if let Some(name) = ident_name(sql, &t) {
            extras.insert_alias = Some(name);
            edits.push(Edit {
                start: t.start,
                end: t.end,
                replacement: " ".to_string(),
            });
        }
    }
}

/// Move a trailing `IF EXISTS` in a TRUNCATE statement to the
/// leading position sqlparser accepts (`TRUNCATE [TABLE] [IF
/// EXISTS] names …`). The user guide documents the trailing
/// placement (`… t1[, t2 …] [RESTART IDENTITY] [IF EXISTS]`), so
/// both placements are accepted: a depth-0 `IF EXISTS` pair after
/// the table list (before/after identity/cascade options or at
/// statement end) is removed and re-inserted after `TABLE` (or
/// after `TRUNCATE` when no TABLE keyword). When the leading form
/// is already present the trailing pair is simply dropped.
pub(super) fn move_trailing_truncate_if_exists(sql: &str, toks: &[Tok], edits: &mut Vec<Edit>) {
    if !is_word(sql, toks.first(), "TRUNCATE") {
        return;
    }
    let mut idx = 1usize;
    let mut anchor_end = toks[0].end;
    if is_word(sql, toks.get(idx), "TABLE") {
        anchor_end = toks[idx].end;
        idx += 1;
    }
    let mut leading_if_exists = false;
    if is_word(sql, toks.get(idx), "IF") && is_word(sql, toks.get(idx + 1), "EXISTS") {
        leading_if_exists = true;
        idx += 2;
    }
    let mut depth: i32 = 0;
    let mut j = idx;
    while j < toks.len() {
        match toks[j].kind {
            TokKind::Sym(b'(') => depth += 1,
            TokKind::Sym(b')') => depth = (depth - 1).max(0),
            TokKind::Sym(b';') if depth == 0 => break,
            TokKind::Word
                if depth == 0
                    && is_word(sql, toks.get(j), "IF")
                    && is_word(sql, toks.get(j + 1), "EXISTS") =>
            {
                edits.push(Edit {
                    start: toks[j].start,
                    end: toks[j + 1].end,
                    replacement: " ".to_string(),
                });
                if !leading_if_exists {
                    edits.push(Edit {
                        start: anchor_end,
                        end: anchor_end,
                        replacement: " IF EXISTS".to_string(),
                    });
                }
                return;
            }
            _ => {}
        }
        j += 1;
    }
}
