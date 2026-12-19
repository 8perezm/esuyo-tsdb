//! Statement classification for gateway routing.
//!
//! A routing unit is one statement batch (a simple `Query`, or an
//! extended-protocol sequence up to `Sync`). Classification is by first
//! keyword after stripping leading comments/whitespace, with a
//! per-statement comment hint (`/*+ leader */`, `/*+ eventual */`,
//! `/*+ seq:<n> */`) taking precedence. Anything unrecognised routes
//! to the leader — the safe default.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consistency {
    Eventual,
    ReadYourWrites,
    Leader,
    Seq(u64),
}

impl Consistency {
    pub fn parse(s: &str) -> Option<Self> {
        let v = s.trim().trim_matches('\'').trim().to_ascii_lowercase();
        match v.as_str() {
            "eventual" => Some(Consistency::Eventual),
            "read_your_writes" | "ryw" => Some(Consistency::ReadYourWrites),
            "leader" => Some(Consistency::Leader),
            _ => {
                if let Some(n) = v.strip_prefix("seq:") {
                    n.trim().parse::<u64>().ok().map(Consistency::Seq)
                } else if let Some(n) = v.strip_prefix("seq=") {
                    n.trim().parse::<u64>().ok().map(Consistency::Seq)
                } else {
                    None
                }
            }
        }
    }

    pub fn as_str(&self) -> String {
        match self {
            Consistency::Eventual => "eventual".to_string(),
            Consistency::ReadYourWrites => "read_your_writes".to_string(),
            Consistency::Leader => "leader".to_string(),
            Consistency::Seq(n) => format!("seq:{n}"),
        }
    }

    /// The seq a read must observe to be served by a replica, given the
    /// session's last-write seq.
    pub fn required_seq(&self, session_seq: u64) -> u64 {
        match self {
            Consistency::Seq(n) => (*n).max(session_seq),
            _ => session_seq,
        }
    }
}

/// Per-statement routing hint from a `/*+ … */` comment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hint {
    Leader,
    Eventual,
    Seq(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// Read-eligible (any replica within lag limits, subject to the
    /// session consistency mode).
    Read,
    /// Must go to the leader.
    Write,
    /// Session-level statement (SET/SHOW/RESET/DEALLOCATE…): applied to
    /// the chosen backend and replayed onto later backend connections.
    Session,
    Begin {
        read_only: bool,
    },
    Commit,
    Rollback,
}

impl Class {
    pub fn is_read(self) -> bool {
        matches!(self, Class::Read)
    }
    /// Whether retrying this batch on another node after a backend
    /// death with nothing forwarded is safe.
    pub fn is_retryable_read(self) -> bool {
        matches!(self, Class::Read)
    }
}

/// Strip leading `--` and (nested) `/* */` comments + whitespace.
pub fn strip_leading_comments(mut sql: &str) -> &str {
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

fn first_word(s: &str) -> (String, &str) {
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

fn next_token(s: &str) -> (String, &str) {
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

/// Extract a `/*+ … */` hint anywhere in the statement (first one wins).
pub fn extract_hint(sql: &str) -> Option<Hint> {
    let lower = sql.to_ascii_lowercase();
    let start = lower.find("/*+")?;
    let rest = &sql[start + 3..];
    let end = rest.find("*/")?;
    let body = rest[..end].trim().to_ascii_lowercase();
    for word in body.split(|c: char| c.is_whitespace() || c == ',' || c == ';') {
        match word {
            "leader" => return Some(Hint::Leader),
            "eventual" => return Some(Hint::Eventual),
            _ => {
                if let Some(Consistency::Seq(n)) = Consistency::parse(word) {
                    return Some(Hint::Seq(n));
                }
            }
        }
    }
    None
}

fn contains_word(haystack_lower: &str, word: &str) -> bool {
    haystack_lower
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|w| w == word)
}

/// Whether the statement calls a sequence function. `nextval` and
/// `setval` allocate/set durable sequence state on the leader and are
/// WAL-logged with the statement (design §10.6/§18); a replica must
/// never see them (it would refuse with `25006`, or hand out a value
/// the leader never allocated). `currval` reads session-local
/// allocator state held by the backend that called `nextval`, so a
/// read spread onto another backend would report "currval undefined".
/// Routing all three to the leader keeps them on the session's pooled
/// leader connection.
///
/// Deliberately conservative: a false positive only sends a statement
/// to the leader, while a false negative would misroute a write.
fn mentions_sequence_fn(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    for name in ["nextval", "setval", "currval"] {
        let mut from = 0usize;
        while let Some(pos) = lower[from..].find(name) {
            let start = from + pos;
            let end = start + name.len();
            let before_ok = if start == 0 {
                true
            } else {
                let prev = lower.as_bytes()[start - 1];
                !prev.is_ascii_alphanumeric() && prev != b'_'
            };
            let after_ok = lower[end..]
                .chars()
                .next()
                .is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
            if before_ok && after_ok {
                return true;
            }
            from = end;
        }
    }
    false
}

/// Whether a COPY statement is the read-only export form
/// `COPY <table|query> TO STDOUT [WITH ...]` (R8-3). The direction
/// keyword is found by a quote/comment-aware scan at parenthesis
/// depth 0, so the FROM inside `COPY (SELECT ... FROM t) TO STDOUT`
/// is not mistaken for the COPY direction. The SUBSCRIBE streaming
/// form also spells TO STDOUT but must stay leader-bound (Write).
fn copy_to_stdout_is_read(sql: &str) -> bool {
    if contains_word(&sql.to_ascii_lowercase(), "subscribe") {
        return false;
    }
    let words = top_level_words(sql);
    for (idx, w) in words.iter().enumerate() {
        if w == "to" {
            return words.get(idx + 1).is_some_and(|n| n == "stdout");
        }
        if w == "from" {
            return false;
        }
    }
    false
}

/// Lowercased word tokens at parenthesis depth 0, skipping string
/// literals, quoted identifiers and comments.
fn top_level_words(sql: &str) -> Vec<String> {
    let b = sql.as_bytes();
    let mut words = Vec::new();
    let mut depth: i32 = 0;
    let mut i = 0usize;
    while i < b.len() {
        match b[i] {
            b'\'' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'\'' {
                        if b.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'"' {
                        if b.get(i + 1) == Some(&b'"') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(b.len());
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                i += 1;
            }
            c if depth == 0 && (c.is_ascii_alphabetic() || c == b'_') => {
                let start = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                words.push(sql[start..i].to_ascii_lowercase());
            }
            _ => {
                i += 1;
            }
        }
    }
    words
}

/// Classify one SQL statement (already split if multi-statement).
pub fn classify_one(sql: &str) -> Class {
    let s = strip_leading_comments(sql);
    let (word, rest) = first_word(s);
    let upper_rest = rest.to_ascii_uppercase();
    let class = match word.as_str() {
        "" => Class::Read,
        "SELECT" | "VALUES" => {
            let lower = s.to_ascii_lowercase();
            // Admin/promote-like esuyo_* calls go to the leader.
            if lower.contains("esuyo_promote")
                || lower.contains("esuyo_demote")
                || lower.contains("esuyo_compact")
                || lower.contains("esuyo_admin")
            {
                Class::Write
            } else {
                Class::Read
            }
        }
        "WITH" => {
            let lower = s.to_ascii_lowercase();
            if contains_word(&lower, "insert")
                || contains_word(&lower, "update")
                || contains_word(&lower, "delete")
            {
                Class::Write
            } else {
                Class::Read
            }
        }
        "SHOW" | "EXPLAIN" => Class::Read,
        "BEGIN" => Class::Begin {
            read_only: upper_rest.contains("READ ONLY"),
        },
        "START" => {
            let (w2, _) = first_word(rest.trim_start());
            if w2 == "TRANSACTION" {
                Class::Begin {
                    read_only: upper_rest.contains("READ ONLY"),
                }
            } else {
                Class::Write
            }
        }
        "COMMIT" | "END" => Class::Commit,
        "ROLLBACK" => {
            let (w2, _) = first_word(rest.trim_start());
            if w2 == "TO" {
                // ROLLBACK TO SAVEPOINT: stays in the transaction.
                Class::Write
            } else {
                Class::Rollback
            }
        }
        "SET" | "RESET" => Class::Session,
        "DISCARD" | "DEALLOCATE" => Class::Session,
        // R8-3: COPY ... TO STDOUT is a read (export); every other
        // COPY form (FROM STDIN/file, TO file/PROGRAM, and the
        // SUBSCRIBE streaming form) is a write and stays leader-bound.
        "COPY" => {
            if copy_to_stdout_is_read(s) {
                Class::Read
            } else {
                Class::Write
            }
        }
        "INSERT" | "CREATE" | "DROP" | "ALTER" | "UPDATE" | "DELETE" | "TRUNCATE" | "GRANT"
        | "REVOKE" | "VACUUM" | "ANALYZE" | "CLUSTER" | "REINDEX" | "COMMENT" | "LOCK"
        | "REFRESH" | "MERGE" | "PREPARE" | "EXECUTE" | "CALL" | "DO" | "LISTEN" | "UNLISTEN"
        | "NOTIFY" | "CHECKPOINT" | "BACKUP" => Class::Write,
        _ => Class::Write,
    };
    if class.is_read() && mentions_sequence_fn(s) {
        Class::Write
    } else {
        class
    }
}

/// Classify a (possibly multi-statement) simple-query string: any
/// write/transaction statement makes the whole batch leader-bound.
pub fn classify_query(sql: &str) -> Class {
    let pieces = split_statements(sql);
    if pieces.is_empty() {
        return Class::Read;
    }
    let mut result = Class::Read;
    for piece in &pieces {
        match classify_one(piece) {
            Class::Write => return Class::Write,
            Class::Begin { .. } | Class::Commit | Class::Rollback => {
                // Multi-statement batches containing tx control go to
                // the leader whole (pinning is per-batch; see docs).
                return Class::Write;
            }
            Class::Session => result = Class::Session,
            Class::Read => {}
        }
    }
    result
}

/// Split on top-level semicolons, respecting strings, quoted
/// identifiers, line/block comments and dollar-quoting.
pub fn split_statements(sql: &str) -> Vec<String> {
    #[derive(PartialEq)]
    enum State {
        Normal,
        Single,
        Double,
        LineComment,
        BlockComment(usize),
        Dollar(Vec<u8>),
    }
    fn dollar_tag_len(bytes: &[u8], start: usize) -> Option<usize> {
        // $tag$ where tag is [A-Za-z_\x80-\xff][A-Za-z0-9_\x80-\xff]* or empty
        let mut i = start + 1;
        if i < bytes.len() && bytes[i] == b'$' {
            return Some(i - start + 1);
        }
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'$' {
                return Some(i - start + 1);
            }
            if !(b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80) {
                return None;
            }
            i += 1;
        }
        None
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
                    if !piece.is_empty() {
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
                    state = State::BlockComment(*depth + 1);
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    let d = *depth - 1;
                    state = if d == 0 {
                        State::Normal
                    } else {
                        State::BlockComment(d)
                    };
                    i += 2;
                } else {
                    i += 1;
                }
            }
            State::Dollar(tag) => {
                if bytes[i..].starts_with(tag) {
                    i += tag.len();
                    state = State::Normal;
                } else {
                    i += 1;
                }
            }
        }
    }
    let piece = sql[start..].trim();
    if !piece.is_empty() {
        pieces.push(piece.to_string());
    }
    pieces
}

/// Parse `SET [LOCAL|SESSION] <name> [=|TO] <value>` into
/// (lowercased name, unquoted value).
pub fn parse_set_assignment(sql: &str) -> Option<(String, String)> {
    let s = strip_leading_comments(sql);
    let (word, mut rest) = first_word(s);
    if word != "SET" {
        return None;
    }
    for _ in 0..2 {
        let (w, after) = first_word(rest.trim_start());
        if w == "LOCAL" || w == "SESSION" {
            rest = after;
        } else {
            break;
        }
    }
    let (name, after_name) = next_token(rest);
    if name.is_empty() {
        return None;
    }
    let mut value_part = after_name.trim_start();
    if let Some(stripped) = value_part.strip_prefix('=') {
        value_part = stripped;
    } else {
        let (w, after) = first_word(value_part);
        if w == "TO" {
            value_part = after;
        }
    }
    let value = value_part.trim().trim_end_matches(';').trim();
    let unquoted = if value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'') {
        value[1..value.len() - 1].replace("''", "'")
    } else {
        value.to_string()
    };
    Some((name.to_ascii_lowercase(), unquoted))
}

/// A client-supplied session-identity statement
/// (`SET SESSION AUTHORIZATION ...` / `RESET SESSION
/// AUTHORIZATION` / `DISCARD ALL`). The gateway owns client
/// identity (it applies the authenticated role itself, with the
/// engine's FLOOR form, on each backend connection), so these are
/// never blindly forwarded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionAuthorization {
    /// `SET SESSION AUTHORIZATION <name>` (the FLOOR form maps
    /// here too: the name is what the identity check applies).
    Named(String),
    /// `SET SESSION AUTHORIZATION DEFAULT` /
    /// `RESET SESSION AUTHORIZATION` (restore the login user)
    DefaultRestore,
    /// `DISCARD ALL`
    DiscardAll,
    /// Opens like an identity change but the shared tokenizer
    /// cannot reduce it to exactly one form above; the gateway
    /// fails closed and refuses it.
    Malformed,
}

/// Classify a single statement as a session-authorization
/// statement, or `None` if it is not one. Tokenization is the
/// engine's own (`crate::sql::roles::session_authorization_form`
/// over the same `lex` the engine executes with), so comment,
/// quoting or whitespace placements cannot make the gateway see a
/// different statement than the engine will run.
pub fn session_authorization_target(sql: &str) -> Option<SessionAuthorization> {
    use crate::sql::roles::SsaForm;
    match crate::sql::roles::session_authorization_form(sql) {
        Ok(Some(SsaForm::Named(name))) | Ok(Some(SsaForm::Floored(name))) => {
            Some(SessionAuthorization::Named(name))
        }
        Ok(Some(SsaForm::DefaultRestore)) => Some(SessionAuthorization::DefaultRestore),
        Ok(Some(SsaForm::DiscardAll)) => Some(SessionAuthorization::DiscardAll),
        Ok(None) => None,
        Err(()) => Some(SessionAuthorization::Malformed),
    }
}

// ---------------------------------------------------------------------
// Gateway-answered virtual queries
// ---------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VirtualQuery {
    /// `SHOW esuyo.consistency`
    ConsistencyShow,
    /// `SET esuyo.consistency = ...` (parsed mode, if valid)
    ConsistencySet(Option<Consistency>),
    /// `RESET esuyo.consistency`
    ConsistencyReset,
    /// `SHOW esuyo_gateway`
    GatewayShow,
    /// `SELECT * FROM esuyo_gateway_nodes`
    GatewayNodes,
    /// `SELECT * FROM esuyo_gateway`
    GatewayStatus,
}

/// Detect statements the gateway answers itself (never forwarded).
/// Only single statements qualify; multi-statement batches that merely
/// contain one are forwarded whole (documented limitation).
pub fn detect_virtual(sql: &str) -> Option<VirtualQuery> {
    let pieces = split_statements(sql);
    if pieces.len() != 1 {
        return None;
    }
    let piece = &pieces[0];
    let s = strip_leading_comments(piece);
    let (word, rest) = first_word(s);
    match word.as_str() {
        "SHOW" => {
            let (name, _) = next_token(rest);
            match name.to_ascii_lowercase().as_str() {
                "esuyo.consistency" => Some(VirtualQuery::ConsistencyShow),
                "esuyo_gateway" => Some(VirtualQuery::GatewayShow),
                _ => None,
            }
        }
        "SET" => {
            let (name, value) = parse_set_assignment(piece)?;
            if name == "esuyo.consistency" {
                Some(VirtualQuery::ConsistencySet(Consistency::parse(&value)))
            } else {
                None
            }
        }
        "RESET" => {
            let mut r = rest.trim_start();
            for _ in 0..2 {
                let (w, after) = first_word(r);
                if w == "LOCAL" || w == "SESSION" {
                    r = after.trim_start();
                } else {
                    break;
                }
            }
            let (name, _) = next_token(r);
            if name.eq_ignore_ascii_case("esuyo.consistency") {
                Some(VirtualQuery::ConsistencyReset)
            } else {
                None
            }
        }
        "SELECT" => {
            let lower = s.to_ascii_lowercase();
            if lower.contains("from esuyo_gateway_nodes") {
                Some(VirtualQuery::GatewayNodes)
            } else if lower.contains("from esuyo_gateway") {
                Some(VirtualQuery::GatewayStatus)
            } else {
                None
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_subscribe_is_leader_bound() {
        // PUBSUB design D5: v1 routes subscriptions to the leader. COPY is
        // already Class::Write, so a SUBSCRIBE COPY is leader-bound without
        // a new routing class (design correction, task 8).
        assert_eq!(
            classify_query(
                "COPY (SELECT * FROM trades WHERE sym IN ('A')) TO STDOUT \
                 WITH (FORMAT binary, SUBSCRIBE)"
            ),
            Class::Write
        );
    }

    #[test]
    fn classify_basics() {
        assert_eq!(classify_one("SELECT * FROM t"), Class::Read);
        assert_eq!(
            classify_one("  -- hi\n INSERT INTO t VALUES (1)"),
            Class::Write
        );
        assert_eq!(
            classify_one("/* outer /* inner */ still */ UPDATE t SET x=1"),
            Class::Write
        );
        assert_eq!(
            classify_one("WITH x AS (SELECT 1) SELECT * FROM x"),
            Class::Read
        );
        assert_eq!(
            classify_one("WITH x AS (SELECT 1) DELETE FROM t RETURNING *"),
            Class::Write
        );
        // Bare DELETE is a write (design §1.1: no classify change —
        // DELETE joins INSERT/... in the Write arm, task 2 test).
        assert_eq!(classify_one("DELETE FROM t WHERE n > 1"), Class::Write);
        // BACKUP is a node-local admin statement: leader-bound like
        // other admin writes (never served as a replica read).
        assert_eq!(
            classify_one("BACKUP TO '/var/backups/esuyo-1'"),
            Class::Write
        );
        assert_eq!(
            classify_one("backup to '/x' incremental from '/y'"),
            Class::Write
        );
        assert_eq!(classify_one("delete from t"), Class::Write);
        assert_eq!(classify_one("SHOW application_name"), Class::Read);
        assert_eq!(classify_one("EXPLAIN SELECT 1"), Class::Read);
        assert_eq!(
            classify_one("BEGIN READ ONLY"),
            Class::Begin { read_only: true }
        );
        assert_eq!(
            classify_one("START TRANSACTION"),
            Class::Begin { read_only: false }
        );
        assert_eq!(classify_one("COMMIT"), Class::Commit);
        assert_eq!(classify_one("ROLLBACK"), Class::Rollback);
        assert_eq!(classify_one("SET x = 1"), Class::Session);
        assert_eq!(classify_one("SELECT esuyo_promote()"), Class::Write);
        assert_eq!(
            classify_one("SELECT esuyo_wait_for_seq(3, 100)"),
            Class::Read
        );
        assert_eq!(classify_one("SAMPLE nonsense"), Class::Write); // unknown -> leader
                                                                   // R8-3: COPY ... TO STDOUT is a read (read-only roles may
                                                                   // export); the FROM inside the parenthesized query is not
                                                                   // the COPY direction.
        assert_eq!(classify_one("COPY t TO STDOUT"), Class::Read);
        assert_eq!(
            classify_one("COPY (SELECT a FROM t WHERE b = 'x FROM y') TO STDOUT WITH (FORMAT csv)"),
            Class::Read
        );
        assert_eq!(classify_one("copy t (a, b) to stdout"), Class::Read);
        assert_eq!(classify_query("SELECT 1; SELECT 2"), Class::Read);
        assert_eq!(
            classify_query("SELECT 1; INSERT INTO t VALUES (1)"),
            Class::Write
        );
    }

    #[test]
    fn sequence_functions_are_writes_even_in_select_and_cte() {
        // nextval/setval are leader-bound even though PostgreSQL spells
        // them as SELECT expressions: the allocator and its WAL live on
        // the leader (design §10.6/§18). A replica would refuse them.
        assert_eq!(classify_one("SELECT nextval('t_id_seq')"), Class::Write);
        assert_eq!(classify_one("select NEXTVAL('t_id_seq')"), Class::Write);
        assert_eq!(classify_one("SELECT setval('t_id_seq', 7)"), Class::Write);
        assert_eq!(
            classify_one("/* c */ SELECT pg_catalog.nextval('t_id_seq')"),
            Class::Write
        );
        assert_eq!(
            classify_one("WITH n AS (SELECT nextval('s')) SELECT * FROM n"),
            Class::Write
        );
        assert_eq!(classify_one("SELECT 1 + nextval('s') AS n"), Class::Write);
        // currval reads session-local allocator state, so it must stay
        // on the same (leader) backend that served the nextval.
        assert_eq!(classify_one("SELECT currval('t_id_seq')"), Class::Write);
        // A name that merely ends in "nextval" is not a call site...
        assert_eq!(classify_one("SELECT my_nextval FROM t"), Class::Read);
        // ...but a false positive only costs a leader round trip.
        assert_eq!(classify_one("SELECT 'nextval'"), Class::Write);
        assert_eq!(
            classify_query("SELECT 1; SELECT setval('s', 2)"),
            Class::Write
        );
        // No panic on empty input or a call site at offset zero.
        assert!(!mentions_sequence_fn(""));
        assert!(mentions_sequence_fn("nextval('s')"));
        assert!(mentions_sequence_fn("SELECT \"nextval\" FROM t"));
    }

    #[test]
    fn write_forms_classify_as_writes() {
        // All write spellings must be leader-bound; in-memory and
        // symbol-clustered DELETE are ordinary DELETE statements and
        // must not be mistaken for reads.
        for sql in [
            "DELETE FROM t WHERE n = 1",
            "delete from clustered_t where sym = 'A'",
            "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
            "WITH u AS (UPDATE t SET n=1 RETURNING *) SELECT * FROM u",
            "ALTER TABLE t ADD COLUMN n LONG",
            "SEAL TABLE t FOR DATE '2026-12-11'",
            "COPY t FROM STDIN",
            "COPY t TO '/tmp/out.csv'",
            "COPY t TO PROGRAM 'cat'",
            "  -- leading comment\nINSERT INTO t VALUES (1)",
        ] {
            assert_eq!(classify_one(sql), Class::Write, "sql={sql}");
        }
    }

    #[test]
    fn hints_and_consistency_parse() {
        assert_eq!(extract_hint("/*+ leader */ SELECT 1"), Some(Hint::Leader));
        assert_eq!(extract_hint("SELECT /*+eventual*/ 1"), Some(Hint::Eventual));
        assert_eq!(extract_hint("SELECT 1"), None);
        assert_eq!(Consistency::parse("'seq:42'"), Some(Consistency::Seq(42)));
        assert_eq!(Consistency::parse("leader"), Some(Consistency::Leader));
        assert_eq!(Consistency::parse("bogus"), None);
        assert_eq!(Consistency::Seq(5).required_seq(9), 9);
    }

    #[test]
    fn session_authorization_detection() {
        assert_eq!(
            session_authorization_target("SET SESSION AUTHORIZATION writer"),
            Some(SessionAuthorization::Named("writer".to_string()))
        );
        assert_eq!(
            session_authorization_target("set session authorization \"Esuyo\";"),
            Some(SessionAuthorization::Named("Esuyo".to_string()))
        );
        assert_eq!(
            session_authorization_target("SET SESSION AUTHORIZATION DEFAULT"),
            Some(SessionAuthorization::DefaultRestore)
        );
        assert_eq!(
            session_authorization_target("RESET SESSION AUTHORIZATION"),
            Some(SessionAuthorization::DefaultRestore)
        );
        assert_eq!(session_authorization_target("SET ROLE writer"), None);
        assert_eq!(session_authorization_target("RESET ROLE"), None);
        assert_eq!(session_authorization_target("SET x = 1"), None);
        assert_eq!(session_authorization_target("SELECT 1"), None);
        // Comment/whitespace/case placements must classify exactly
        // as the engine tokenizes them (shared lexer).
        let named_esuyo = Some(SessionAuthorization::Named("esuyo".to_string()));
        for sql in [
            "SET SESSION AUTHORIZATION /*x*/ esuyo",
            "SET SESSION AUTHORIZATION --x\n esuyo",
            "SET SESSION AUTHORIZATION/*x*/esuyo",
            "SET /*x*/ SESSION AUTHORIZATION esuyo",
            "SET SESSION /*x*/ AUTHORIZATION esuyo",
            "SET --x\n SESSION AUTHORIZATION esuyo",
            "SET SESSION --x\n AUTHORIZATION esuyo",
            "set session authorization /*x*/ esuyo",
            "SET   SESSION\tAUTHORIZATION\tesuyo",
            "/* lead */ SET SESSION AUTHORIZATION esuyo",
            "-- lead\nSET SESSION AUTHORIZATION esuyo",
            "SET SESSION AUTHORIZATION esuyo;",
        ] {
            assert_eq!(
                session_authorization_target(sql),
                named_esuyo,
                "sql={sql:?}"
            );
        }
        for sql in [
            "SET SESSION AUTHORIZATION /*x*/ DEFAULT",
            "SET SESSION AUTHORIZATION/*x*/DEFAULT",
            "SET SESSION AUTHORIZATION --x\n DEFAULT",
            "SET SESSION AUTHORIZATION /*x*/ default",
            "RESET SESSION AUTHORIZATION /*x*/",
            "RESET /*x*/ SESSION /*x*/ AUTHORIZATION",
        ] {
            assert_eq!(
                session_authorization_target(sql),
                Some(SessionAuthorization::DefaultRestore),
                "sql={sql:?}"
            );
        }
        assert_eq!(
            session_authorization_target("DISCARD ALL"),
            Some(SessionAuthorization::DiscardAll)
        );
        assert_eq!(
            session_authorization_target("DISCARD /*x*/ ALL"),
            Some(SessionAuthorization::DiscardAll)
        );
        // Forms that open like an identity change but do not reduce
        // to one exact form fail closed.
        for sql in [
            "SET SESSION AUTHORIZATION",
            "SET SESSION AUTHORIZATION E'esuyo'",
            "SET SESSION AUTHORIZATION $$esuyo$$",
            "SET SESSION AUTHORIZATION \"esuyo\".\"x\"",
            "SET SESSION AUTHORIZATION public.esuyo",
            "SET LOCAL SESSION AUTHORIZATION esuyo",
            "SET SESSION AUTHORIZATION esuyo extra",
            "RESET SESSION AUTHORIZATION esuyo",
        ] {
            assert_eq!(
                session_authorization_target(sql),
                Some(SessionAuthorization::Malformed),
                "sql={sql:?}"
            );
        }
        // The FLOOR form maps to its target name (the session-layer
        // identity check then applies); a role literally named
        // floor must be quoted to stay a plain Named form.
        assert_eq!(
            session_authorization_target("SET SESSION AUTHORIZATION FLOOR writer"),
            Some(SessionAuthorization::Named("writer".to_string()))
        );
        assert_eq!(
            session_authorization_target("SET SESSION AUTHORIZATION \"floor\""),
            Some(SessionAuthorization::Named("floor".to_string()))
        );
        // Non-identity statements that share prefixes stay None.
        for sql in [
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
            "RESET ALL",
            "RESET SESSION AUTHORIZATIONX",
            "INSERT INTO t VALUES (1)",
            "SET timezone = 'UTC'",
        ] {
            assert_eq!(session_authorization_target(sql), None, "sql={sql:?}");
        }
    }

    #[test]
    fn virtual_detection() {
        assert_eq!(
            detect_virtual("SHOW esuyo.consistency"),
            Some(VirtualQuery::ConsistencyShow)
        );
        assert_eq!(
            detect_virtual("SET esuyo.consistency = 'eventual'"),
            Some(VirtualQuery::ConsistencySet(Some(Consistency::Eventual)))
        );
        assert_eq!(
            detect_virtual("SET esuyo.consistency TO 'seq:7'"),
            Some(VirtualQuery::ConsistencySet(Some(Consistency::Seq(7))))
        );
        assert_eq!(detect_virtual("SELECT 1; SHOW esuyo_gateway"), None);
        assert_eq!(
            detect_virtual("SELECT * FROM esuyo_gateway_nodes"),
            Some(VirtualQuery::GatewayNodes)
        );
        assert_eq!(detect_virtual("SELECT * FROM trades"), None);
        assert_eq!(
            parse_set_assignment("SET application_name = 'x'"),
            Some(("application_name".to_string(), "x".to_string()))
        );
    }

    #[test]
    fn split_respects_strings() {
        let pieces = split_statements("SELECT ';'; SELECT 2 -- ;\n; INSERT INTO t VALUES ('a;b')");
        assert_eq!(pieces.len(), 3);
    }
}
