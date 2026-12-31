use super::*;

pub(super) fn strip_leading_comments(mut sql: &str) -> &str {
    loop {
        let trimmed = sql.trim_start();
        if let Some(rest) = trimmed.strip_prefix("--") {
            sql = match rest.find('\n') {
                Some(pos) => &rest[(pos + 1).min(rest.len())..],
                None => "",
            };
        } else if trimmed.starts_with("/*") {
            let bytes = trimmed.as_bytes();
            let mut depth = 0usize;
            let mut i = 0usize;
            let mut end = trimmed.len();
            while i + 1 < bytes.len() {
                if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        end = i;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            sql = &trimmed[end.min(trimmed.len())..];
        } else {
            return trimmed;
        }
    }
}

pub(super) fn first_word(s: &str) -> (String, &str) {
    let mut end = 0usize;
    for (i, ch) in s.char_indices() {
        if ch.is_ascii_alphabetic() || ch == '_' {
            end = i + ch.len_utf8();
        } else {
            break;
        }
    }
    (s[..end].to_ascii_uppercase(), &s[end..])
}

/// Whether `sql` is a `COMMIT`/`ROLLBACK` statement with the
/// `AND CHAIN` suffix (comments are whitespace between tokens;
/// `AND NO CHAIN` is not chaining). The END form is matched by
/// `stmt_end_and_chain` (#623).
pub(super) fn stmt_and_chain(sql: &str) -> bool {
    // Fast path (this runs per statement in the aborted
    // pre-clear): only COMMIT/ROLLBACK-headed sql can chain.
    match first_word(strip_leading_comments(sql)).0.as_str() {
        "COMMIT" | "ROLLBACK" => {}
        _ => return false,
    }
    // Collect the folded word tokens (comments skipped between
    // them) and match the exact shapes `COMMIT|ROLLBACK
    // [WORK|TRANSACTION] AND CHAIN`.
    let mut tokens: Vec<String> = Vec::new();
    let mut cur = crate::sql::session_guc::skip_ws_and_comments(sql);
    loop {
        let (w, after) = first_word(cur);
        if w.is_empty() {
            break;
        }
        tokens.push(w);
        cur = crate::sql::session_guc::skip_ws_and_comments(after);
    }
    let words: Vec<&str> = tokens.iter().map(String::as_str).collect();
    matches!(
        words.as_slice(),
        ["COMMIT" | "ROLLBACK", "AND", "CHAIN"]
            | [
                "COMMIT" | "ROLLBACK",
                "WORK" | "TRANSACTION",
                "AND",
                "CHAIN"
            ]
    )
}

/// Word/number/punctuation tokens of `sql` with their original
/// spelling (comments and whitespace skipped, `;` ends the
/// statement), for the END-statement grammar check of #623.
fn sql_word_tokens(sql: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut cur = crate::sql::session_guc::skip_ws_and_comments(sql);
    loop {
        if cur.is_empty() || cur.starts_with(';') {
            break;
        }
        let bytes = cur.as_bytes();
        let end = if bytes[0].is_ascii_alphabetic() || bytes[0] == b'_' {
            let mut e = 1;
            while e < bytes.len()
                && (bytes[e].is_ascii_alphanumeric() || bytes[e] == b'_' || bytes[e] == b'$')
            {
                e += 1;
            }
            e
        } else if bytes[0].is_ascii_digit() {
            let mut e = 1;
            while e < bytes.len()
                && (bytes[e].is_ascii_alphanumeric() || bytes[e] == b'.' || bytes[e] == b'_')
            {
                e += 1;
            }
            e
        } else {
            cur.chars().next().map_or(1, char::len_utf8)
        };
        tokens.push(cur[..end].to_string());
        cur = crate::sql::session_guc::skip_ws_and_comments(&cur[end..]);
    }
    tokens
}

/// #623: one tokenization of an END-headed statement giving
/// both whether it chains (`AND CHAIN`, as in COMMIT) and the
/// PostgreSQL 42601 message when it does not match
/// `END [WORK|TRANSACTION] [AND CHAIN|AND NO CHAIN]` (measured
/// on PG 18.7: END shares COMMIT's grammar, chained forms
/// included; any other trailing token is a syntax error at that
/// token, a dangling AND[/NO] at end of input). `(false, None)`
/// for non-END statements and valid plain END forms.
pub(super) fn end_stmt_chain_and_error(sql: &str) -> (bool, Option<String>) {
    // Fast path (Parse and the aborted pre-clear call this for
    // every statement): only an END-headed statement can chain
    // or fail the grammar.
    if first_word(strip_leading_comments(sql)).0 != "END" {
        return (false, None);
    }
    let toks = sql_word_tokens(sql);
    let up: Vec<String> = toks.iter().map(|t| t.to_ascii_uppercase()).collect();
    if up.first().map(String::as_str) != Some("END") {
        return (false, None);
    }
    let at_or_near = |i: usize| format!("syntax error at or near \"{}\"", toks[i]);
    let mut i = 1usize;
    if i < up.len() && matches!(up[i].as_str(), "WORK" | "TRANSACTION") {
        i += 1;
    }
    let mut chained = false;
    if i < up.len() && up[i] == "AND" {
        i += 1;
        if i >= up.len() {
            return (false, Some("syntax error at end of input".to_string()));
        }
        if up[i] == "CHAIN" {
            chained = true;
            i += 1;
        } else if up[i] == "NO" {
            i += 1;
            if i >= up.len() {
                return (false, Some("syntax error at end of input".to_string()));
            }
            if up[i] == "CHAIN" {
                i += 1;
            } else {
                return (false, Some(at_or_near(i)));
            }
        } else {
            return (false, Some(at_or_near(i)));
        }
    }
    if i < up.len() {
        return (false, Some(at_or_near(i)));
    }
    (chained, None)
}

/// #623: the PostgreSQL 42601 message for a malformed END
/// statement, or `None` (see `end_stmt_chain_and_error`).
pub(super) fn end_stmt_syntax_error(sql: &str) -> Option<String> {
    end_stmt_chain_and_error(sql).1
}

/// #623: whether `sql` is `END [WORK|TRANSACTION] AND CHAIN`.
/// PostgreSQL 18.7 gives END the same `[AND CHAIN | AND NO
/// CHAIN]` suffix as COMMIT (so the chained END commits and
/// chains, 25P01 outside a block) — measured against the oracle.
pub(super) fn stmt_end_and_chain(sql: &str) -> bool {
    // The first-word fast path inside keeps this cheap on every
    // non-END statement (it runs in the aborted pre-clear).
    end_stmt_chain_and_error(sql).0
}

pub(super) fn next_token(s: &str) -> (String, &str) {
    let trimmed = s.trim_start();
    let mut end = 0usize;
    for (i, ch) in trimmed.char_indices() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '.' {
            end = i + ch.len_utf8();
        } else {
            break;
        }
    }
    (trimmed[..end].to_string(), &trimmed[end..])
}

/// Parse a `LISTEN`/`NOTIFY` channel identifier at the head of
/// `rest`: a double-quoted identifier (case preserved, `""`
/// unescaped) or an unquoted one (folded to lowercase, as
/// PostgreSQL folds identifiers). Returns the channel and the
/// unconsumed remainder.
fn parse_channel_token(rest: &str) -> Option<(String, &str)> {
    let t = rest.trim_start();
    if let Some(quoted) = t.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = quoted.char_indices();
        while let Some((i, c)) = chars.next() {
            if c == '"' {
                if quoted[i + 1..].starts_with('"') {
                    out.push('"');
                    // skip the escaped quote on the next iteration
                    let _ = chars.next();
                } else {
                    return Some((out, &quoted[(i + 1).min(quoted.len())..]));
                }
            } else {
                out.push(c);
            }
        }
        None
    } else {
        let mut end = 0usize;
        for (i, ch) in t.char_indices() {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '$' {
                end = i + ch.len_utf8();
            } else {
                break;
            }
        }
        if end == 0 {
            return None;
        }
        Some((t[..end].to_ascii_lowercase(), &t[end..]))
    }
}

fn parse_channel_ident(rest: &str) -> Option<String> {
    let (ch, after) = parse_channel_token(rest)?;
    let tail = after.trim().trim_end_matches(';').trim();
    if tail.is_empty() && !ch.is_empty() {
        Some(ch)
    } else {
        None
    }
}

/// Parse a string literal at the head of `rest`: `'...'`
/// (`''` escape), `E'...'` (backslash escapes) or a
/// dollar-quoted `$tag$...$tag$` literal.
fn parse_string_literal(rest: &str) -> Option<(String, &str)> {
    let t = rest.trim_start();
    if let Some(dollar) = t.strip_prefix('$') {
        let close = dollar.find('$')?;
        let tag = &dollar[..close];
        if tag.len() > 63 || !tag.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return None;
        }
        let marker = format!("${tag}$");
        let body_start = t.len() - dollar.len() + close + 1;
        let body = &t[body_start..];
        let end = body.find(&marker)?;
        return Some((body[..end].to_string(), &body[end + marker.len()..]));
    }
    let (bytes, escape) = if let Some(e) = t.strip_prefix("E'").or_else(|| t.strip_prefix("e'")) {
        (e.as_bytes(), true)
    } else {
        let q = t.strip_prefix('\'')?;
        (q.as_bytes(), false)
    };
    let mut out = String::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if escape && b == b'\\' && i + 1 < bytes.len() {
            let n = bytes[i + 1] as char;
            match n {
                'n' => out.push('\n'),
                't' => out.push('\t'),
                'r' => out.push('\r'),
                'b' => out.push('\u{0008}'),
                'f' => out.push('\u{000C}'),
                other => out.push(other),
            }
            i += 2;
        } else if b == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                out.push('\'');
                i += 2;
            } else {
                let s = std::str::from_utf8(bytes).ok()?;
                return Some((out, &s[(i + 1).min(s.len())..]));
            }
        } else {
            // Copy one UTF-8 scalar (input is &str, so decode by char).
            let s = &t[t.len() - bytes.len()..];
            let ch_len = s[i..].chars().next().map_or(1, char::len_utf8);
            out.push_str(&s[i..i + ch_len]);
            i += ch_len;
        }
    }
    None
}

/// Parse `NOTIFY <channel> [, '<payload>']`.
fn parse_notify(rest: &str) -> Option<(String, String)> {
    let (channel, after) = parse_channel_token(rest)?;
    if channel.is_empty() {
        return None;
    }
    let t = after.trim_start();
    if let Some(payload_part) = t.strip_prefix(',') {
        let (payload, tail) = parse_string_literal(payload_part)?;
        let tail = tail.trim().trim_end_matches(';').trim();
        if tail.is_empty() {
            Some((channel, payload))
        } else {
            None
        }
    } else {
        let tail = t.trim_end_matches(';').trim();
        if tail.is_empty() {
            Some((channel, String::new()))
        } else {
            None
        }
    }
}

fn parse_set(rest: &str) -> Vec<(String, String)> {
    let mut s = rest;
    for _ in 0..2 {
        // Comments between tokens are whitespace (#582), also
        // before the LOCAL/SESSION keywords.
        let skipped = crate::sql::session_guc::skip_ws_and_comments(s);
        let (word, after) = first_word(skipped);
        if word == "LOCAL" || word == "SESSION" {
            s = after;
        } else {
            break;
        }
    }
    // Quoted names tokenize by their contents (#559), then fold.
    let (name, after_name) = crate::sql::session_guc::guc_name_token(s);
    if name.is_empty() {
        return Vec::new();
    }
    let mut value_part = crate::sql::session_guc::skip_ws_and_comments(after_name);
    if let Some(stripped) = value_part.strip_prefix('=') {
        value_part = stripped;
    } else {
        let (word, after) = first_word(value_part);
        if word == "TO" {
            value_part = after;
        }
    }
    let value_part = crate::sql::session_guc::skip_ws_and_comments(value_part);
    vec![(name.to_ascii_lowercase(), unquote_value(value_part))]
}

/// Parse `DECLARE <name> [WITH HOLD] CURSOR [WITH HOLD] FOR <select>`.
fn parse_declare(rest: &str) -> Option<(String, String, bool)> {
    let t = rest.trim();
    let upper = t.to_ascii_uppercase();
    let hold = upper.contains("WITH HOLD");
    let for_pos = upper.find(" FOR ")?;
    let head = t[..for_pos].trim();
    let query = t[for_pos + 5..].trim().trim_end_matches(';').trim();
    if query.is_empty() {
        return None;
    }
    let head_up = head.to_ascii_uppercase();
    let cursor_pos = head_up.find("CURSOR")?;
    let mut name_part = head[..cursor_pos].trim();
    // `DECLARE <name> WITH HOLD CURSOR ...` puts WITH HOLD between the name
    // and CURSOR; strip it so the cursor is registered under its real name.
    if let Some(pos) = name_part.to_ascii_uppercase().find("WITH HOLD") {
        name_part = name_part[..pos].trim();
    }
    let name = if let Some(r) = name_part.strip_prefix('"') {
        r.trim_end_matches('"').to_string()
    } else {
        name_part.to_string()
    };
    if name.is_empty() {
        return None;
    }
    Some((name, query.to_string(), hold))
}

fn parse_fetch_move(rest: &str) -> (String, FetchAmount, FetchDir) {
    let mut t = rest.trim().trim_end_matches(';').trim();
    let mut dir = FetchDir::Forward;
    let mut amount = FetchAmount::Next;
    loop {
        let (w, after) = next_token(t);
        if w.is_empty() {
            break;
        }
        match w.to_ascii_uppercase().as_str() {
            "FORWARD" => dir = FetchDir::Forward,
            "NEXT" => amount = FetchAmount::Next,
            "ALL" => amount = FetchAmount::All,
            "PRIOR" | "LAST" | "FIRST" | "BACKWARD" | "RELATIVE" | "ABSOLUTE" => {
                dir = FetchDir::Scroll
            }
            "FROM" | "IN" => {
                t = after;
                break;
            }
            _ => {
                if w.chars().all(|c| c.is_ascii_digit()) {
                    amount = FetchAmount::Count(w.parse::<usize>().unwrap_or(1));
                } else {
                    break; // the cursor name
                }
            }
        }
        t = after.trim_start();
    }
    (cursor_name_token(t), amount, dir)
}

/// Parse `LOCK [TABLE] <t>[, <t>...] [IN <mode> MODE] [NOWAIT]` (the
/// text after the LOCK keyword) into normalised table names (schema
/// prefix stripped, lowercased, unquoted) and the uppercased lock
/// mode (PostgreSQL's default is ACCESS EXCLUSIVE).
fn parse_lock_table(rest: &str) -> (Vec<String>, String) {
    let mut s = rest.trim().trim_end_matches(';').trim();
    if s.len() > 5 && s[..5].eq_ignore_ascii_case("TABLE") {
        s = s[5..].trim_start();
    }
    let upper = s.to_ascii_uppercase();
    let (tables_part, mode_part) = match upper.find(" IN ") {
        Some(i) => (&s[..i], &s[i + 4..]),
        None => (s, ""),
    };
    let mut mode = mode_part
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_ascii_uppercase();
    if let Some(i) = mode.find("NOWAIT") {
        mode = mode[..i].trim().to_string();
    }
    if mode.ends_with(" MODE") {
        mode = mode[..mode.len() - 5].trim().to_string();
    }
    if mode.is_empty() {
        mode = "ACCESS EXCLUSIVE".to_string();
    }
    let mode: String = mode.split_whitespace().collect::<Vec<_>>().join(" ");
    let tables = tables_part
        .split(',')
        .map(|t| {
            let t = t.trim().trim_matches('"').trim_end_matches(';').trim();
            let t = t.rsplit('.').next().unwrap_or(t);
            t.trim_matches('"').to_ascii_lowercase()
        })
        .filter(|t| !t.is_empty())
        .collect();
    (tables, mode)
}

pub(super) fn classify(sql: &str) -> SessionCmd {
    let s = strip_leading_comments(sql);
    let (word, rest) = first_word(s);
    match word.as_str() {
        "SET" => {
            // Comments after the keyword are whitespace (#582):
            // every token check below sees through them.
            let rest = crate::sql::session_guc::skip_ws_and_comments(rest);
            // `SET ROLE`, `SET [SESSION|LOCAL] ROLE`,
            // `SET SESSION AUTHORIZATION`: engine-owned identity.
            {
                let (w1, a1) = first_word(rest.trim_start());
                let (w1, a1) = if w1 == "SESSION" || w1 == "LOCAL" {
                    first_word(a1.trim_start())
                } else {
                    (w1, a1)
                };
                if w1 == "ROLE" {
                    return SessionCmd::RoleSet(sql.to_string());
                }
                if w1 == "SESSION" {
                    let (w2, _) = first_word(a1.trim_start());
                    if w2 == "AUTHORIZATION" {
                        return SessionCmd::RoleSet(sql.to_string());
                    }
                }
                if w1 == "AUTHORIZATION" {
                    return SessionCmd::RoleSet(sql.to_string());
                }
            }
            // `SET TRANSACTION ISOLATION LEVEL <level>` and
            // `SET SESSION CHARACTERISTICS AS TRANSACTION
            // ISOLATION LEVEL <level>` (pgjdbc's
            // setTransactionIsolation): remember the level under
            // `transaction_isolation` so SHOW reports it back.
            let upper = rest.to_ascii_uppercase();
            // `SET [SESSION|LOCAL] TIME ZONE 'zone'` is the long form
            // of `SET timezone = 'zone'`.
            {
                let (w1, a1) = first_word(rest.trim_start());
                let set_local = w1 == "LOCAL";
                let (w1, a1) = if w1 == "SESSION" || w1 == "LOCAL" {
                    first_word(a1.trim_start())
                } else {
                    (w1, a1)
                };
                // H3: `SET TIER POLICY ...` is an engine-level tiering
                // statement, not a PostgreSQL GUC — forward it to the
                // engine (which handles it before the general parser).
                if w1 == "TIER" {
                    return SessionCmd::Other;
                }
                if w1 == "TIME" {
                    let (w2, a2) = first_word(a1.trim_start());
                    if w2 == "ZONE" {
                        let mut v = a2.trim_start();
                        if let Some(stripped) = v.strip_prefix('=') {
                            v = stripped.trim_start();
                        } else {
                            let (wt, at) = first_word(v);
                            if wt == "TO" {
                                v = at.trim_start();
                            }
                        }
                        let value = if v.eq_ignore_ascii_case("default") {
                            "UTC".to_string()
                        } else {
                            unquote_value(v)
                        };
                        let pairs = vec![("timezone".to_string(), value)];
                        return if set_local {
                            SessionCmd::SetLocal(pairs)
                        } else {
                            SessionCmd::Set(pairs)
                        };
                    }
                }
            }
            if let Some(pos) = upper.find("ISOLATION LEVEL") {
                let level = rest[pos + "ISOLATION LEVEL".len()..]
                    .trim()
                    .trim_end_matches(';')
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .to_ascii_lowercase();
                if !level.is_empty() {
                    return SessionCmd::Set(vec![("transaction_isolation".to_string(), level)]);
                }
            }
            let (w0, _) = first_word(rest.trim_start());
            if w0 == "LOCAL" {
                SessionCmd::SetLocal(parse_set(rest))
            } else {
                SessionCmd::Set(parse_set(rest))
            }
        }
        "RESET" => {
            let mut r = rest.trim_start();
            for _ in 0..2 {
                // Comments before LOCAL/SESSION/a name are
                // whitespace (#582).
                let skipped = crate::sql::session_guc::skip_ws_and_comments(r);
                let (w, after) = first_word(skipped);
                if w == "LOCAL" || w == "SESSION" {
                    r = after.trim_start();
                } else {
                    break;
                }
            }
            let (name, after_name) = crate::sql::session_guc::guc_name_token(r);
            if name.eq_ignore_ascii_case("TIME") {
                let (w2, _) = next_token(after_name);
                if w2.eq_ignore_ascii_case("ZONE") {
                    return SessionCmd::Reset(Some("timezone".to_string()));
                }
            }
            if name.eq_ignore_ascii_case("ALL") || name.is_empty() {
                SessionCmd::Reset(None)
            } else if name.eq_ignore_ascii_case("ROLE")
                || name.eq_ignore_ascii_case("AUTHORIZATION")
            {
                // RESET ROLE / RESET SESSION AUTHORIZATION: engine-owned.
                SessionCmd::RoleSet(sql.to_string())
            } else {
                SessionCmd::Reset(Some(name.to_ascii_lowercase()))
            }
        }
        "SHOW" => {
            let (name, _) = crate::sql::session_guc::guc_name_token(rest);
            // H3: `SHOW TIERS` is an engine-level tiering statement,
            // not an unknown GUC.
            if name.eq_ignore_ascii_case("TIERS") {
                return SessionCmd::Other;
            }
            // `SHOW TRANSACTION ISOLATION LEVEL` (pgjdbc's
            // getTransactionIsolation) is PG's long form of
            // `SHOW transaction_isolation`.
            if name.eq_ignore_ascii_case("TRANSACTION")
                && rest.to_ascii_uppercase().contains("ISOLATION")
            {
                return SessionCmd::Show("transaction_isolation".to_string());
            }
            // `SHOW TIME ZONE` is the long form of `SHOW timezone`.
            if name.eq_ignore_ascii_case("TIME") {
                let (_, after_name) = next_token(rest);
                let skipped = crate::sql::session_guc::skip_ws_and_comments(after_name);
                let (w2, _) = next_token(skipped);
                if w2.eq_ignore_ascii_case("ZONE") {
                    return SessionCmd::Show("timezone".to_string());
                }
            }
            if name.eq_ignore_ascii_case("ALL") || name.is_empty() {
                SessionCmd::ShowAll
            } else {
                SessionCmd::Show(name.to_ascii_lowercase())
            }
        }
        "BEGIN" => SessionCmd::Begin,
        "LOCK" => {
            let (tables, mode) = parse_lock_table(rest);
            SessionCmd::LockTable { tables, mode }
        }
        "START" => {
            let (w2, _) = first_word(rest.trim_start());
            if w2 == "TRANSACTION" {
                SessionCmd::Begin
            } else {
                SessionCmd::Other
            }
        }
        "COMMIT" | "END" => SessionCmd::Commit,
        "ROLLBACK" => {
            let (w2, after) = first_word(rest.trim_start());
            if w2 == "TO" {
                // `ROLLBACK TO [SAVEPOINT] <name>`
                let mut r = after.trim_start();
                let (w3, after3) = first_word(r);
                if w3 == "SAVEPOINT" {
                    r = after3.trim_start();
                }
                SessionCmd::RollbackToSavepoint(savepoint_name_token(r))
            } else {
                SessionCmd::Rollback
            }
        }
        "SAVEPOINT" => SessionCmd::Savepoint(savepoint_name_token(rest)),
        "RELEASE" => {
            // `RELEASE [SAVEPOINT] <name>`
            let mut r = rest.trim_start();
            let (w2, after) = first_word(r);
            if w2 == "SAVEPOINT" {
                r = after.trim_start();
            }
            SessionCmd::ReleaseSavepoint(savepoint_name_token(r))
        }
        "DISCARD" => {
            let (w2, _) = first_word(rest.trim_start());
            if w2 == "ALL" {
                SessionCmd::DiscardAll
            } else if matches!(w2.as_str(), "TEMP" | "PLANS" | "SEQUENCES") {
                SessionCmd::DiscardOther(match w2.as_str() {
                    "TEMP" => "TEMP",
                    "PLANS" => "PLANS",
                    _ => "SEQUENCES",
                })
            } else {
                SessionCmd::Unsupported("DISCARD".to_string())
            }
        }
        "DEALLOCATE" => {
            let mut r = rest.trim_start();
            let (w2, after) = first_word(r);
            if w2 == "PREPARE" {
                r = after;
            }
            let (name, _) = next_token(r);
            if name.eq_ignore_ascii_case("ALL") || name.is_empty() {
                SessionCmd::Deallocate(None)
            } else {
                SessionCmd::Deallocate(Some(name.trim_matches('"').to_string()))
            }
        }
        "LISTEN" => match parse_channel_ident(rest) {
            Some(ch) => SessionCmd::Listen(ch),
            None => SessionCmd::ListenBad("syntax error in LISTEN".to_string()),
        },
        "UNLISTEN" => {
            let t = rest.trim().trim_end_matches(';').trim();
            if t.is_empty() || t == "*" {
                SessionCmd::Unlisten(None)
            } else {
                match parse_channel_ident(rest) {
                    Some(ch) => SessionCmd::Unlisten(Some(ch)),
                    None => SessionCmd::ListenBad("syntax error in UNLISTEN".to_string()),
                }
            }
        }
        "NOTIFY" => match parse_notify(rest) {
            Some((channel, payload)) => SessionCmd::Notify { channel, payload },
            None => SessionCmd::ListenBad("syntax error in NOTIFY".to_string()),
        },
        "COPY" => match copy::parse_copy_spec(s) {
            Ok(spec) => match spec.direction {
                CopyDirection::In => SessionCmd::CopyIn(spec),
                CopyDirection::Out => SessionCmd::CopyOut(spec),
            },
            Err(e) => SessionCmd::CopyBad(e.code, e.message),
        },
        "DECLARE" => match parse_declare(rest) {
            Some((name, query, hold)) => SessionCmd::Declare { name, query, hold },
            None => SessionCmd::Unsupported("DECLARE".to_string()),
        },
        "FETCH" => {
            let (name, amount, dir) = parse_fetch_move(rest);
            SessionCmd::Fetch { name, amount, dir }
        }
        "MOVE" => {
            // Storage-tier statements (`MOVE PARTITION ... TO TIER ...`,
            // `MOVE PARTITIONS OLDER THAN ...`) are an esuyo extension
            // handled by the engine, not cursor moves: route them to
            // the normal path (a cursor literally named `partition`
            // consequently cannot be moved/fetched by that name).
            let (w2, _) = first_word(rest.trim_start());
            if w2.eq_ignore_ascii_case("PARTITION") || w2.eq_ignore_ascii_case("PARTITIONS") {
                SessionCmd::Other
            } else {
                let (name, amount, dir) = parse_fetch_move(rest);
                SessionCmd::Move { name, amount, dir }
            }
        }
        "CLOSE" => {
            let (name, _) = next_token(rest);
            SessionCmd::Close(name.trim_matches('"').to_string())
        }
        _ => SessionCmd::Other,
    }
}

/// Split a simple-query string on top-level semicolons, respecting
/// single/double quotes, line and (nested) block comments, and
/// dollar-quoted strings.
pub(super) fn split_top_level(sql: &str) -> Vec<String> {
    #[derive(PartialEq)]
    enum State {
        Normal,
        Single,
        Double,
        LineComment,
        BlockComment(usize),
        Dollar(Vec<u8>),
    }
    let bytes = sql.as_bytes();
    let mut state = State::Normal;
    let mut pieces = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match &state {
            State::Normal => {
                let b = bytes[i];
                if b == b'\'' {
                    state = State::Single;
                    i += 1;
                } else if b == b'"' {
                    state = State::Double;
                    i += 1;
                } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    state = State::LineComment;
                    i += 2;
                } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = State::BlockComment(1);
                    i += 2;
                } else if b == b'$' {
                    if let Some(tag_len) = dollar_tag_len(bytes, i) {
                        state = State::Dollar(bytes[i..i + tag_len].to_vec());
                        i += tag_len;
                    } else {
                        i += 1;
                    }
                } else if b == b';' {
                    let piece = sql[start..i].trim();
                    if sql_has_content(piece) {
                        pieces.push(piece.to_string());
                    }
                    i += 1;
                    start = i;
                } else {
                    i += 1;
                }
            }
            State::Single => {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        state = State::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            State::Double => {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        i += 2;
                    } else {
                        state = State::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            State::LineComment => {
                if bytes[i] == b'\n' {
                    state = State::Normal;
                }
                i += 1;
            }
            State::BlockComment(depth) => {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = State::BlockComment(depth + 1);
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    let next = depth.saturating_sub(1);
                    state = if next == 0 {
                        State::Normal
                    } else {
                        State::BlockComment(next)
                    };
                    i += 2;
                } else {
                    i += 1;
                }
            }
            State::Dollar(tag) => {
                if bytes[i..].starts_with(tag.as_slice()) {
                    i += tag.len();
                    state = State::Normal;
                } else {
                    i += 1;
                }
            }
        }
    }
    let piece = sql[start..].trim();
    if sql_has_content(piece) {
        pieces.push(piece.to_string());
    }
    pieces
}

/// True when `sql` has at least one byte outside whitespace and
/// comments. A comment-only tail (`SELECT 1; -- note`) is not a
/// statement: PostgreSQL executes just the first statement instead
/// of failing with "expected exactly one SQL statement".
fn sql_has_content(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => i += 1,
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                let mut depth = 1usize;
                while i < bytes.len() && depth > 0 {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
            }
            _ => return true,
        }
    }
    false
}

fn dollar_tag_len(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 1;
    if bytes.get(i) == Some(&b'$') {
        return Some(2);
    }
    if !matches!(bytes.get(i), Some(b) if b.is_ascii_alphabetic() || *b == b'_') {
        return None;
    }
    while let Some(b) = bytes.get(i) {
        if b.is_ascii_alphanumeric() || *b == b'_' {
            i += 1;
        } else {
            break;
        }
    }
    if bytes.get(i) == Some(&b'$') {
        Some(i + 1 - start)
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// Error mapping
// ---------------------------------------------------------------------------

pub(super) fn err_info(code: &str, message: String) -> ErrorInfo {
    ErrorInfo::new(SEVERITY_ERROR.to_string(), code.to_string(), message)
}

pub(super) fn map_engine_error(e: &EngineError) -> ErrorInfo {
    let code = match e {
        EngineError::Parse(_) => "42601",
        // PostgreSQL raises 54001 (statement_too_complex) with the
        // message "stack depth limit exceeded" for over-deep input.
        EngineError::StackDepthExceeded(_) => "54001",
        // PostgreSQL 18.7: an out-of-range interval field in a
        // literal is `22015` (datetime_field_overflow), #548.
        EngineError::Overflow(msg) if msg.starts_with("interval field value out of range") => {
            "22015"
        }
        EngineError::TableNotFound(_) => "42P01",
        EngineError::UnknownColumn(_) => "42703",
        EngineError::TableExists(_) => "42P07",
        EngineError::DivisionByZero => "22012",
        EngineError::Overflow(msg)
            if msg.contains("timestamp out of range")
                || msg.contains("date out of range")
                // PostgreSQL: an interval literal beyond the
                // representable range is `interval out of range`
                // (22008, datetime_field_overflow), #528.
                || (msg.starts_with("interval literal") && msg.ends_with("is too large"))
                // PostgreSQL 18.7: interval arithmetic overflow
                // (`interval_pl/mi`, unary minus, `make_interval`)
                // is likewise `22008`, #548.
                || msg == "interval overflowed"
                || msg.starts_with("make_interval ") =>
        {
            "22008"
        }
        EngineError::FloatDomain(msg) if msg.starts_with("cannot take logarithm") => "2201E",
        EngineError::FloatDomain(_) => "2201F",
        EngineError::Overflow(_) => "22003",
        // PostgreSQL reports an invalid `date_trunc` unit as
        // `invalid_parameter_value` (22023), not feature-not-supported.
        EngineError::Unsupported(msg) if msg.starts_with("date_trunc unit") => "22023",
        EngineError::Unsupported(_) => "0A000",
        EngineError::UndefinedFunction(_) => "42883",
        // PostgreSQL 18.7: an ambiguous untyped call such as
        // date_trunc(unknown, unknown) is 42725, #653.
        EngineError::AmbiguousFunction(_) => "42725",
        // A rejected temporal cast from pg_cast is `cannot_coerce`
        // (42846), not a generic datatype mismatch (42804).
        EngineError::TypeError(msg)
            if msg.starts_with("cannot cast type ")
                || (msg.starts_with("cannot cast ")
                    && (msg.contains(" to interval")
                        || msg.starts_with("cannot cast interval to"))) =>
        {
            "42846"
        }
        // PostgreSQL raises these impossible-frame-ordering errors as
        // `windowing_error` (42P20), not a generic datatype mismatch.
        EngineError::TypeError(msg)
            if msg.starts_with("frame starting from following row")
                || msg.starts_with("frame starting from current row")
                || msg.starts_with("frame ending at preceding row")
                || msg.starts_with("cannot copy window") =>
        {
            "42P20"
        }
        // Scalar subquery cardinality violation (PostgreSQL 21000).
        EngineError::TypeError(msg) if msg.contains("more than one row returned by a subquery") => {
            "21000"
        }
        // Tier layout statements refused inside an explicit
        // transaction (25001 active_sql_transaction).
        EngineError::TypeError(msg) if msg.starts_with("tier layout statement") => "25001",
        // ON CONFLICT DO UPDATE affecting one row twice (21000).
        EngineError::TypeError(msg)
            if msg == "ON CONFLICT DO UPDATE command cannot affect row a second time" =>
        {
            "21000"
        }
        EngineError::TypeError(msg)
            if msg.starts_with("invalid input syntax for type json")
                || (msg.starts_with("invalid ") && msg.contains(" literal:")) =>
        {
            // PostgreSQL reports malformed json/jsonb input, and malformed
            // literal/parameter input phrased by the engine as
            // "invalid long literal:...", as 22P02
            // (invalid_text_representation), not a generic type error
            // (review round 2: deferred INSERT decode must match PG).
            "22P02"
        }
        // PostgreSQL classifies malformed input literals by target
        // type: datetime-family types (date/timestamp/time/interval)
        // are 22007 (invalid_datetime_format); every other type is
        // 22P02 (invalid_text_representation). Verified against a
        // PostgreSQL 18 oracle. Out-of-range strings for integer
        // types never reach here (they are `Overflow` -> 22003).
        EngineError::TypeError(msg) if msg.starts_with("invalid input syntax for type ") => {
            let ty = msg
                .strip_prefix("invalid input syntax for type ")
                .unwrap_or_default();
            if ty.starts_with("date")
                || ty.starts_with("timestamp")
                || ty.starts_with("time")
                || ty.starts_with("interval")
            {
                "22007"
            } else {
                "22P02"
            }
        }
        // PostgreSQL: a well-formed datetime literal whose field
        // values are impossible (month 13, hour 25,...) is 22008
        // (datetime_field_overflow), as is a value outside the
        // representable timestamp range.
        EngineError::TypeError(msg)
            if msg.starts_with("date/time field value out of range")
                || msg.starts_with("timestamp out of range")
                || msg.starts_with("date out of range") =>
        {
            "22008"
        }
        EngineError::TypeError(msg) if msg.starts_with("invalid timestamp literal") => {
            // PostgreSQL reports malformed timestamp literals as
            // 22007 (invalid_datetime_format).
            "22007"
        }
        // PostgreSQL: `cannot cast type X to Y` is 42846
        // (cannot_coerce); float domain errors are 2201E/2201F.
        EngineError::TypeError(msg) if msg.starts_with("cannot cast") => "42846",
        EngineError::TypeError(msg) if msg.starts_with("cannot take logarithm") => "2201E",
        EngineError::TypeError(msg) if msg.starts_with("cannot take square root") => "2201F",
        EngineError::TypeError(msg) => {
            if msg.starts_with("timestamp out of range")
                || msg.contains("date field value out of range")
                || msg.contains("time field value out of range")
            {
                // PostgreSQL datetime_field_overflow / datetime_value_out_of_range.
                "22008"
            } else if msg.contains("overflow") {
                "22003"
            } else if msg.contains("division by zero") {
                "22012"
            } else if msg.contains("time zone") && msg.contains("not recognized") {
                // PostgreSQL: unknown time zone name (22023).
                "22023"
            } else if msg.contains("step size must not be zero") {
                // PostgreSQL: invalid_parameter_value for a
                // generate_series step of zero (F7).
                "22023"
            } else if msg.contains("ntile argument") || msg.contains("nth_value argument") {
                // PostgreSQL: invalid_parameter_value for a
                // non-positive ntile/nth_value argument.
                "22023"
            } else {
                "42804"
            }
        }
        EngineError::InvalidDate(_) => "22007",
        EngineError::InvalidName(_) | EngineError::InvalidColumnType(_) => "22023",
        EngineError::ReadOnlyReplica(_) => "25006",
        EngineError::NotLeader(_) => "25006",
        EngineError::Cancelled(_) => "57014",
        // #688: an unknown outcome is reported as 40003
        // (statement_completion_unknown), never 40001: drivers retry
        // 40001 (serialization_failure) automatically, and resending
        // a write that may have committed would duplicate its rows.
        // 40001 stays only for SchemaChanged, where nothing was
        // applied and a retry is safe.
        EngineError::OutcomeUnknown(_) => "40003",
        EngineError::SchemaChanged(_) => "40001",
        EngineError::LogGap(_) => "55000",
        EngineError::ResultTooLarge(_) => "53200",
        EngineError::InvalidSavepoint(_) => "3B001",
        EngineError::PayloadTooLong => "54000",
        EngineError::LockNotAvailable(_) => "55P03",
        EngineError::DeadlockDetected(_) => "40P01",
        EngineError::InExplicitTransaction(_) => "25001",
        EngineError::NoActiveTransaction(_) => "25P01",
        // Schema-change / atomic-COPY mappings (design §6).
        EngineError::DuplicateColumn(_) => "42701",
        EngineError::DependentColumn(_) => "2BP01",
        EngineError::DependentObjects(_) => "2BP01",
        EngineError::MatViewNotPopulated(_) => "55000",
        EngineError::WrongObjectType(_) => "42809",
        EngineError::ActiveTransaction(_) => "25001",
        EngineError::NotNull(_) => "23502",
        EngineError::UniqueViolation(_) => "23505",
        EngineError::CheckViolation(_) => "23514",
        EngineError::FkViolation(_) => "23503",
        EngineError::GeneratedColumn(_) => "428C9",
        EngineError::UndefinedObject(_) => "42704",
        EngineError::DuplicateObject(_) => "42710",
        EngineError::InvalidObjectDefinition(_) => "42P17",
        EngineError::GroupingError(_) => "42803",
        EngineError::InvalidRecursion(_) => "42P19",
        EngineError::InvalidTablesampleArgument(_) => "2202H",
        EngineError::InvalidColumnReference(_) => "42P10",
        EngineError::ConflictTargetMismatch(_) => "42P10",
        EngineError::PkIndexLimit(_) => "53400",
        EngineError::InvalidGrantOperation(_) => "0LP01",
        EngineError::InvalidParameterValue(_) => "22023",
        EngineError::ParameterCannotBeChanged(_) => "55P02",
        EngineError::PermissionDenied(_) => "42501",
        EngineError::UndefinedRole(_) => "42704",
        EngineError::SeqUndefined(_) | EngineError::LastvalUndefined => "55000",
        EngineError::PartitionClosed(_) => "55000",
        EngineError::SchemaMismatch(_) => "55000",
        EngineError::TierUnavailable(_) => "58030",
        // A NUL byte in a SYMBOL/VARCHAR/TEXT value is rejected by the
        // symbol dictionary (the PostgreSQL character-type rule): that
        // is bad input data, not an engine fault. Only the
        // dictionary-capacity case is internal.
        EngineError::InvalidSymbol(msg) if msg.contains("dictionary exceeds") => "XX000",
        EngineError::InvalidSymbol(_) => "22023",
        // PostgreSQL's errcode_for_file_access() maps both ENOSPC
        // (StorageFull) and EDQUOT (QuotaExceeded) to 53100 disk_full.
        EngineError::Io(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
            ) =>
        {
            "53100"
        }
        // F3 (durability audit): corrupt on-disk data files are
        // data_corrupted (XX001), a corrupt replication log is
        // XX002 — both distinct from the generic internal XX000 so
        // operators can tell media corruption from engine bugs.
        EngineError::CorruptColumnFile(_) => "XX001",
        EngineError::CorruptLog(_) => "XX002",
        // #600: a `CLUSTER BY` column that is not SYMBOL is a user
        // datatype mismatch (42804), not an internal error. The
        // expected-Symbol shape is exactly the CLUSTER BY validation
        // sites; other column type mismatches stay XX000.
        EngineError::ColumnTypeMismatch {
            expected: crate::types::ColumnType::Symbol,
            ..
        } => "42804",
        _ => "XX000",
    };
    err_info(code, e.to_string())
}

/// Parse a per-query result memory limit. A bare integer is bytes;
/// suffixes `kb`/`mb`/`gb` (case-insensitive, optional `b`, optional
/// spaces) scale to bytes. `None` = unparseable (caller falls back to
/// the server default). `0` disables the guard.
pub(super) fn parse_result_memory_limit_value(raw: &str) -> Option<u64> {
    crate::sql::mem_budget::parse_limit(raw)
}

/// One startup `name=value` pair from a PostgreSQL `options`
/// string, names folded to lower case exactly as PG folds GUC
/// names (values stay raw — quotes are ordinary characters to PG,
/// measured: `-c 'search_path=public'` names the parameter
/// `'search_path`, #512 F2).
fn split_startup_pair(pair: &str) -> (String, String) {
    let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
    (name.to_ascii_lowercase(), value.to_string())
}

/// Parse a libpq-style startup `options` string the way PostgreSQL
/// parses its server command line (#512, measured on PG 18.7):
/// tokens split on ASCII whitespace only (single quotes do NOT
/// group — `-c 'a=b'` is one token naming `'a`), each token must be
/// `-c name=value`, attached `-cname=value`, long `--name=value`,
/// or a bare `--` separator; anything else is refused with PG's
/// `42601` shapes (`invalid command-line argument for server
/// process: X` for a stray/missing token, `-c X requires a value`
/// / `--X requires a value` for a valueless name — including the
/// spaced `-c name = value` form, where the name token is bare).
/// Returns the pairs in order, or the (SQLSTATE, message) refusal.
pub(crate) fn parse_startup_options(s: &str) -> Result<Vec<(String, String)>, (String, String)> {
    let invalid = |tok: &str| {
        (
            "42601".to_string(),
            format!("invalid command-line argument for server process: {tok}"),
        )
    };
    let toks: Vec<&str> = s
        .split(|c: char| c.is_ascii_whitespace())
        .filter(|t| !t.is_empty())
        .collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        let t = toks[i];
        if t == "--" {
            i += 1;
            continue;
        }
        if t == "-c" {
            let Some(pair) = toks.get(i + 1) else {
                return Err(invalid("-c"));
            };
            if !pair.contains('=') {
                return Err(("42601".to_string(), format!("-c {pair} requires a value")));
            }
            out.push(split_startup_pair(pair));
            i += 2;
            continue;
        }
        if let Some(rest) = t.strip_prefix("-c") {
            // Attached form; `t == "-c"` was handled above, so the
            // rest is non-empty here.
            if !rest.contains('=') {
                return Err(("42601".to_string(), format!("-c {rest} requires a value")));
            }
            out.push(split_startup_pair(rest));
            i += 1;
            continue;
        }
        if let Some(rest) = t.strip_prefix("--") {
            if !rest.contains('=') {
                return Err(("42601".to_string(), format!("--{rest} requires a value")));
            }
            out.push(split_startup_pair(rest));
            i += 1;
            continue;
        }
        return Err(invalid(t));
    }
    Ok(out)
}

/// Parse a libpq-style startup `options` string (`-c name=value`
/// repeated) for session seeding. Post-validation shapes always
/// parse; a malformed string (refused at connect time before
/// seeding runs) yields no pairs.
pub(super) fn parse_options_param(s: &str) -> Vec<(String, String)> {
    // Seeding keeps the historical tolerance for double-quoted
    // values (`-c search_path="public"` seeds `public`); the
    // connect-time validator above judges the raw token exactly
    // as PostgreSQL does.
    parse_startup_options(s)
        .unwrap_or_default()
        .into_iter()
        .map(|(n, v)| (n, v.trim_matches('"').to_string()))
        .collect()
}

/// Whether `lower` (an already-folded parameter name) is a GUC
/// esuyo knows at startup: a PostgreSQL user/superuser-settable
/// name (the `PG_USER_SETTABLE_NAMES` catalogue the wire `SET`
/// path accepts), an integer-ms timeout GUC, one of the three
/// esuyo limit/precision GUCs, or an esuyo status GUC that SHOW
/// reports. PostgreSQL refuses any other non-dotted name at
/// connect time with `42704` (#512, measured on PG 18.7).
fn startup_name_known(lower: &str) -> bool {
    super::core::PG_USER_SETTABLE_NAMES.contains(&lower)
        || crate::sql::session_guc::is_timeout_guc(lower)
        || matches!(
            lower,
            "esuyo_query_memory_limit"
                | "esuyo_result_memory_limit"
                | "esuyo_timestamp_precision"
                | "esuyo_applied_seq"
                | "esuyo_commit_index"
                | "esuyo_last_write_seq"
                | "esuyo_raft_state"
                | "esuyo_role"
                | "esuyo_status"
                | "esuyo_term"
        )
}

/// Whether an already-folded dotted name is a well-formed custom
/// (placeholder) parameter name: PostgreSQL defines a custom GUC
/// for it instead of refusing the connection (#512 oracle:
/// `-c my518.x=1` connects).
fn startup_custom_name_valid(lower: &str) -> bool {
    !lower.starts_with('.')
        && !lower.ends_with('.')
        && lower
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
}

/// The connect-time refusal for one startup `name=value` pair, or
/// `None` when the pair may proceed — shared by the `-c` pairs
/// inside `options` (`direct = false`) and by direct startup
/// packet parameters (`direct = true`, which additionally allow
/// the protocol parameter names `user`/`database`/`options`/
/// `replication`). The checks, in order, mirror PostgreSQL 18.7
/// (#512, oracle-measured): start-only (postmaster/internal)
/// names cannot be changed (`55P02`, #550); a dotted custom
/// name defines a placeholder; any other unknown name is
/// `42704 unrecognized configuration parameter`; a known timeout
/// or esuyo limit GUC with a bad value is `22023` in the SET
/// error shapes. One preamble exception: the legacy PG16 range
/// message shape for timeouts (see `IdleTimeoutValueError`).
pub(crate) fn startup_pair_refusal(
    name: &str,
    value: &str,
    direct: bool,
) -> Option<(String, String)> {
    let lower = name.to_ascii_lowercase();
    if let Some(msg) = crate::sql::session_guc::immutable_setting_message(&lower) {
        return Some(("55P02".to_string(), msg));
    }
    if lower.contains('.') {
        if startup_custom_name_valid(&lower) {
            return None;
        }
        return Some((
            "42704".to_string(),
            format!("unrecognized configuration parameter \"{lower}\""),
        ));
    }
    if direct
        && matches!(
            lower.as_str(),
            "user" | "database" | "options" | "replication"
        )
    {
        return None;
    }
    if !startup_name_known(&lower) {
        return Some((
            "42704".to_string(),
            format!("unrecognized configuration parameter \"{lower}\""),
        ));
    }
    if crate::sql::session_guc::is_timeout_guc(&lower) {
        return crate::sql::session_guc::canonical_timeout_guc_value(&lower, value)
            .err()
            .map(|e| ("22023".to_string(), e.message(&lower, value)));
    }
    let bad_limit = match lower.as_str() {
        "esuyo_query_memory_limit" | "esuyo_result_memory_limit" => {
            crate::sql::mem_budget::parse_limit(value).is_none()
        }
        "esuyo_timestamp_precision" => !matches!(value.trim().trim_matches('\''), "6" | "9"),
        _ => false,
    };
    bad_limit.then(|| {
        (
            "22023".to_string(),
            format!("invalid value for parameter \"{lower}\": \"{value}\""),
        )
    })
}

/// Remove and count pending ParseComplete markers queued *after*
/// execute `seq` (Bug #22; see `SessionState::deferred_parse_complete_after`).
/// Same FIFO/front-pop discipline as `take_no_data_markers`.
pub(super) fn take_parse_complete_markers(
    session: &std::sync::Mutex<SessionState>,
    seq: usize,
) -> usize {
    let mut g = lock_session(session);
    let mut n = 0;
    while g.deferred_parse_complete_after.front() == Some(&seq) {
        g.deferred_parse_complete_after.pop_front();
        n += 1;
    }
    n
}

#[cfg(test)]
mod startup_options_tests {
    use super::{parse_startup_options, startup_pair_refusal};

    #[test]
    fn pg_options_token_rules() {
        // PG 18.7 oracle shapes (#512): valid forms parse in order.
        assert_eq!(
            parse_startup_options(
                "-c search_path=public -cstatement_timeout=5s --lock_timeout=1s --"
            )
            .unwrap(),
            vec![
                ("search_path".to_string(), "public".to_string()),
                ("statement_timeout".to_string(), "5s".to_string()),
                ("lock_timeout".to_string(), "1s".to_string()),
            ]
        );
        assert_eq!(parse_startup_options("").unwrap(), vec![]);
        // Structural refusals carry PG's 42601 messages.
        for (input, needle) in [
            ("-c", "invalid command-line argument for server process: -c"),
            (
                "foo",
                "invalid command-line argument for server process: foo",
            ),
            ("-x", "invalid command-line argument for server process: -x"),
            ("-", "invalid command-line argument for server process: -"),
            (
                "-c search_path=public extra",
                "invalid command-line argument for server process: extra",
            ),
            ("-c search_path", "-c search_path requires a value"),
            ("-c search_path = public", "-c search_path requires a value"),
            ("-csearch_path", "-c search_path requires a value"),
            ("--search_path", "--search_path requires a value"),
            ("-c -c", "-c -c requires a value"),
            (
                "-- foo",
                "invalid command-line argument for server process: foo",
            ),
        ] {
            let (code, msg) = parse_startup_options(input).unwrap_err();
            assert_eq!(code, "42601", "{input:?}");
            assert_eq!(msg, needle, "{input:?}");
        }
        // Quotes are ordinary characters: the quoted whole token
        // names `'search_path` (PG 42704 at the pair check).
        let pairs = parse_startup_options("-c 'search_path=public'").unwrap();
        assert_eq!(
            pairs,
            vec![("'search_path".to_string(), "public'".to_string())]
        );
    }

    #[test]
    fn pg_startup_pair_refusals() {
        // Read-only GUCs (direct packet or -c pair alike).
        assert_eq!(
            startup_pair_refusal("is_superuser", "on", true).unwrap().0,
            "55P02"
        );
        assert_eq!(
            startup_pair_refusal("IS_SUPERUSER", "off", false)
                .unwrap()
                .0,
            "55P02"
        );
        assert_eq!(
            startup_pair_refusal("server_version", "x", true).unwrap().0,
            "55P02"
        );
        // Unknown names refuse 42704; dotted customs pass.
        assert_eq!(
            startup_pair_refusal("nosuchguc518", "1", false).unwrap(),
            (
                "42704".to_string(),
                "unrecognized configuration parameter \"nosuchguc518\"".to_string()
            )
        );
        assert_eq!(
            startup_pair_refusal("'is_superuser", "on'", false).unwrap(),
            (
                "42704".to_string(),
                "unrecognized configuration parameter \"'is_superuser\"".to_string()
            )
        );
        assert!(startup_pair_refusal("my518.x", "1", false).is_none());
        assert!(startup_pair_refusal("esuyo.consistency", "leader", false).is_none());
        // Protocol names pass only as direct parameters.
        assert!(startup_pair_refusal("replication", "true", true).is_none());
        assert_eq!(
            startup_pair_refusal("replication", "true", false)
                .unwrap()
                .0,
            "42704"
        );
        // Known names with bad timeout/limit values refuse 22023;
        // the PG base-0 grammar accepts hex (checked above too).
        assert_eq!(
            startup_pair_refusal("statement_timeout", "5sec", false)
                .unwrap()
                .0,
            "22023"
        );
        assert!(startup_pair_refusal("statement_timeout", "0x10ms", false).is_none());
        assert_eq!(
            startup_pair_refusal("esuyo_result_memory_limit", "bogus", true)
                .unwrap()
                .0,
            "22023"
        );
        assert!(startup_pair_refusal("search_path", "public", false).is_none());
    }
}
