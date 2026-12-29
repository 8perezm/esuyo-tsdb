use super::*;

/// Today's UTC date (for policy age computation).
pub fn today_date() -> Date {
    let days = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| (d.as_secs() / 86_400) as i64)
        .unwrap_or(0);
    let (y, m, d) = crate::sql::value::civil_from_days(days);
    Date::new(y as u16, m as u8, d as u8).unwrap_or(Date::new(1970, 1, 1).expect("epoch"))
}

/// Today's date in the current session time zone (M14: policy cutoffs
/// follow `SET timezone` instead of always using UTC).
pub fn today_date_local() -> Date {
    let zone = crate::sql::tz::current_zone();
    let wall_ns = zone.utc_to_wall(crate::sql::value::now_ns());
    let days = wall_ns.div_euclid(86_400_000_000_000);
    let (y, m, d) = crate::sql::value::civil_from_days(days);
    Date::new(y as u16, m as u8, d as u8).unwrap_or(Date::new(1970, 1, 1).expect("epoch"))
}

/// Day number (days since 1970-01-01) of `date` for age arithmetic.
pub fn date_to_days(date: Date) -> i64 {
    crate::sql::value::days_from_civil(date.year() as i64, date.month() as i64, date.day() as i64)
}

/// `date - days` (calendar arithmetic via day numbers).
pub fn date_minus_days(date: Date, days: i64) -> Date {
    let target = date_to_days(date) - days;
    let (y, m, d) = crate::sql::value::civil_from_days(target);
    Date::new(y as u16, m as u8, d as u8).unwrap_or(Date::new(1970, 1, 1).expect("epoch"))
}

// ---------------------------------------------------------------------
// SQL surface parsing (executed by the engine-level interceptor).

/// A parsed tiering statement (see <https://esuyo.com/tsdb/docs/run/storage-tiers/> tiering section).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TierStatement {
    /// `MOVE PARTITION '<date>' TO TIER <name>`
    MovePartition { date: Date, tier: String },
    /// `MOVE PARTITIONS OLDER THAN INTERVAL '<n> days' TO TIER <name> [TABLE t]`
    MoveOlderThan {
        days: u64,
        tier: String,
        table: Option<String>,
    },
    /// `SET TIER POLICY <tier> AFTER '<n> days' [, ...]`
    SetPolicy(Vec<(String, u64)>),
    /// `SHOW TIERS`
    ShowTiers,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Tok {
    Word(String),
    Str(String),
    Comma,
}

fn tokenize_tier_sql(sql: &str) -> Option<Vec<Tok>> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b';' {
            // Only a trailing semicolon is accepted (one statement).
            if sql[i..].trim() == ";" {
                break;
            }
            return None;
        }
        if b == b',' {
            out.push(Tok::Comma);
            i += 1;
            continue;
        }
        if b == b'\'' {
            let mut s = String::new();
            i += 1;
            loop {
                if i >= bytes.len() {
                    return None;
                }
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        s.push('\'');
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                // Push the full UTF-8 char.
                let ch_len = utf8_len(bytes[i]);
                s.push_str(&sql[i..i + ch_len]);
                i += ch_len;
            }
            out.push(Tok::Str(s));
            continue;
        }
        if b == b'"' {
            // Quoted identifier: keep contents as a word.
            let start = i + 1;
            let mut j = start;
            while j < bytes.len() && bytes[j] != b'"' {
                j += 1;
            }
            if j >= bytes.len() {
                return None;
            }
            out.push(Tok::Word(sql[start..j].to_string()));
            i = j + 1;
            continue;
        }
        let start = i;
        while i < bytes.len()
            && !bytes[i].is_ascii_whitespace()
            && bytes[i] != b';'
            && bytes[i] != b','
            && bytes[i] != b'\''
            && bytes[i] != b'"'
        {
            i += 1;
        }
        out.push(Tok::Word(sql[start..i].to_string()));
    }
    Some(out)
}

fn utf8_len(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first >> 5 == 0b110 {
        2
    } else if first >> 4 == 0b1110 {
        3
    } else {
        4
    }
}

fn tok_is(tok: &Tok, kw: &str) -> bool {
    matches!(tok, Tok::Word(w) if w.eq_ignore_ascii_case(kw))
}

fn tok_word(tok: &Tok) -> Option<&str> {
    match tok {
        Tok::Word(w) => Some(w),
        _ => None,
    }
}

/// Parse an age spec: `'30 days'`, `'1 day'`, `30`, `30 days`,
/// `INTERVAL '30 days'`. Returns whole days.
///
/// A week age is a *duration* (`'2 weeks'` = 14 days before the
/// cutoff), not a calendar week bucket: tier moves and policies
/// compare partition ages against `now - age`, exactly like the
/// month (30d) and year (365d) approximations in this parser. The
/// ISO-Monday week grid therefore deliberately does not apply here
/// (issue #272 audit, 2026-12-22).
fn parse_age(toks: &[Tok], pos: &mut usize) -> Option<u64> {
    if *pos < toks.len() && tok_is(&toks[*pos], "interval") {
        *pos += 1;
    }
    let first = toks.get(*pos)?;
    let number: u64 = match first {
        Tok::Str(s) | Tok::Word(s) => {
            let s = s.trim();
            // "<n> day(s)" inside a quoted string, or a bare number.
            let mut parts = s.split_whitespace();
            let n: u64 = parts.next()?.parse().ok()?;
            match parts.next() {
                None => n,
                Some(unit) => {
                    let unit = unit.to_ascii_lowercase();
                    if unit.starts_with("day") {
                        n
                    } else if unit.starts_with("week") {
                        n.checked_mul(7)?
                    } else if unit.starts_with("month") {
                        n.checked_mul(30)?
                    } else if unit.starts_with("year") {
                        n.checked_mul(365)?
                    } else {
                        return None;
                    }
                }
            }
        }
        Tok::Comma => return None,
    };
    *pos += 1;
    // Bare-number form may carry a separate unit word.
    if let Tok::Str(_) = first {
        return Some(number);
    }
    if let Some(unit) = toks.get(*pos).and_then(tok_word) {
        let unit = unit.to_ascii_lowercase();
        if unit.starts_with("day") {
            *pos += 1;
            return Some(number);
        }
        if unit.starts_with("week") {
            *pos += 1;
            return number.checked_mul(7);
        }
        if unit.starts_with("month") {
            *pos += 1;
            return number.checked_mul(30);
        }
        if unit.starts_with("year") {
            *pos += 1;
            return number.checked_mul(365);
        }
    }
    Some(number)
}

/// R5 speed fix: cheap first-two-words gate for [`parse_tier_statement`].
///
/// This runs on EVERY statement before the fast-INSERT path, so it
/// must not lowercase or tokenize the whole SQL text: a 2000-row
/// batch INSERT is ~70KB and tokenizing it allocated a `String` per
/// token (~16k tokens × 500 statements), which was the measured
/// batch-INSERT regression versus main (batch +6%, single/COPY
/// unaffected because their SQL is short / bypassed this path).
///
/// The gate mirrors the tokenizer's word boundaries (whitespace,
/// `;`, `,`, `'`, `"` delimit words; a `"`-quoted identifier counts
/// as a word, exactly as `tokenize_tier_sql` produces it) and only
/// admits the three tier prefixes. Anything else returns `None`
/// here with the same result the full parse would produce, having
/// touched only the first two words.
fn tier_prefix_word(bytes: &[u8], mut i: usize) -> Option<(&[u8], usize)> {
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    if i >= bytes.len() {
        return None;
    }
    match bytes[i] {
        b'"' => {
            let start = i + 1;
            let mut j = start;
            while j < bytes.len() && bytes[j] != b'"' {
                j += 1;
            }
            if j >= bytes.len() {
                return None;
            }
            Some((&bytes[start..j], j + 1))
        }
        b'\'' | b';' | b',' => None,
        _ => {
            let start = i;
            while i < bytes.len()
                && !bytes[i].is_ascii_whitespace()
                && !matches!(bytes[i], b';' | b',' | b'\'' | b'"')
            {
                i += 1;
            }
            Some((&bytes[start..i], i))
        }
    }
}

fn tier_prefix_eq(word: &[u8], kw: &[u8]) -> bool {
    word.len() == kw.len()
        && word
            .iter()
            .zip(kw.iter())
            .all(|(a, b)| a.eq_ignore_ascii_case(b))
}

fn has_tier_prefix(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let Some((w1, p1)) = tier_prefix_word(bytes, 0) else {
        return false;
    };
    let Some((w2, _)) = tier_prefix_word(bytes, p1) else {
        return false;
    };
    (tier_prefix_eq(w1, b"move")
        && (tier_prefix_eq(w2, b"partition") || tier_prefix_eq(w2, b"partitions")))
        || (tier_prefix_eq(w1, b"show") && tier_prefix_eq(w2, b"tiers"))
        || (tier_prefix_eq(w1, b"set") && tier_prefix_eq(w2, b"tier"))
}

/// Parse a tiering statement, or `None` when `sql` is not one (the
/// engine then runs its normal path). Malformed tiering-shaped input
/// (starts with MOVE/SHOW TIERS/SET TIER) is `Some(Err(..))`.
pub fn parse_tier_statement(sql: &str) -> Option<Result<TierStatement>> {
    let trimmed = sql.trim();
    // R5: only tier-shaped prefixes pay the full lowercase +
    // tokenize below; every other statement (INSERT/SELECT/...)
    // exits after inspecting its first two words.
    if !has_tier_prefix(trimmed) {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    let tier_shaped = lower.starts_with("move partition")
        || lower.starts_with("show tiers")
        || lower.starts_with("set tier");
    let toks = match tokenize_tier_sql(trimmed) {
        Some(t) => t,
        None => {
            return if tier_shaped {
                Some(Err(Error::Parse("malformed tiering statement".to_string())))
            } else {
                None
            }
        }
    };
    if toks.is_empty() {
        return None;
    }
    let err = |m: &str| Some(Err(Error::Parse(m.to_string())));
    // SHOW TIERS
    if tok_is(&toks[0], "show") {
        if toks.len() == 2 && tok_is(&toks[1], "tiers") {
            return Some(Ok(TierStatement::ShowTiers));
        }
        return None; // other SHOW forms belong to the normal path
    }
    // MOVE PARTITION '<date>' TO TIER <name>
    if tok_is(&toks[0], "move") && toks.get(1).is_some_and(|t| tok_is(t, "partition")) {
        if toks.len() == 6
            && tok_is(&toks[3], "to")
            && tok_is(&toks[4], "tier")
            && matches!(&toks[5], Tok::Word(_))
        {
            let date_s = match &toks[2] {
                Tok::Str(s) | Tok::Word(s) => s.clone(),
                Tok::Comma => return err("MOVE PARTITION expects a quoted date"),
            };
            // Accept both the directory spelling (YYYY.MM.DD) and the
            // SQL date spelling (YYYY-MM-DD) users write everywhere else.
            let normalized = date_s.trim().replace('-', ".");
            let date = match Date::parse(&normalized) {
                Ok(d) => d,
                Err(e) => return Some(Err(e)),
            };
            let tier = tok_word(&toks[5]).expect("word").to_ascii_lowercase();
            return Some(Ok(TierStatement::MovePartition { date, tier }));
        }
        return err("expected MOVE PARTITION '<YYYY.MM.DD>' TO TIER <name>");
    }
    // MOVE PARTITIONS OLDER THAN <age> TO TIER <name> [TABLE <t>]
    if tok_is(&toks[0], "move") && toks.get(1).is_some_and(|t| tok_is(t, "partitions")) {
        if toks.len() < 4 || !tok_is(&toks[2], "older") || !tok_is(&toks[3], "than") {
            return err("expected MOVE PARTITIONS OLDER THAN <age> TO TIER <name>");
        }
        let mut pos = 4usize;
        let Some(days) = parse_age(&toks, &mut pos) else {
            return err("MOVE PARTITIONS OLDER THAN expects an age like INTERVAL '30 days'");
        };
        if !(toks.get(pos).is_some_and(|t| tok_is(t, "to"))
            && toks.get(pos + 1).is_some_and(|t| tok_is(t, "tier")))
        {
            return err("expected TO TIER <name> after the age");
        }
        let Some(tier) = toks.get(pos + 2).and_then(tok_word) else {
            return err("expected a tier name after TO TIER");
        };
        let tier = tier.to_ascii_lowercase();
        pos += 3;
        let mut table = None;
        if pos < toks.len() {
            if tok_is(&toks[pos], "table") {
                let Some(t) = toks.get(pos + 1).and_then(tok_word) else {
                    return err("expected a table name after TABLE");
                };
                table = Some(t.to_string());
                pos += 2;
            } else {
                return err(
                    "unexpected trailing tokens in MOVE PARTITIONS (expected [TABLE <name>])",
                );
            }
        }
        if pos != toks.len() {
            return err("unexpected trailing tokens in MOVE PARTITIONS");
        }
        return Some(Ok(TierStatement::MoveOlderThan { days, tier, table }));
    }
    // SET TIER POLICY <tier> AFTER <age> [, ...]
    if tok_is(&toks[0], "set")
        && toks.get(1).is_some_and(|t| tok_is(t, "tier"))
        && toks.get(2).is_some_and(|t| tok_is(t, "policy"))
    {
        let mut pos = 3usize;
        let mut policy: Vec<(String, u64)> = Vec::new();
        loop {
            let Some(tier) = toks.get(pos).and_then(tok_word) else {
                return err("SET TIER POLICY expects <tier> AFTER '<n> days'");
            };
            let tier = tier.to_ascii_lowercase();
            pos += 1;
            if !toks.get(pos).is_some_and(|t| tok_is(t, "after")) {
                return err("SET TIER POLICY expects AFTER '<n> days' after each tier");
            }
            pos += 1;
            let Some(days) = parse_age(&toks, &mut pos) else {
                return err("SET TIER POLICY expects an age like '30 days'");
            };
            policy.push((tier, days));
            if pos == toks.len() {
                break;
            }
            if toks[pos] == Tok::Comma {
                pos += 1;
                if pos == toks.len() {
                    return err("SET TIER POLICY trailing comma");
                }
                continue;
            }
            return err("SET TIER POLICY expects ',' between entries");
        }
        return Some(Ok(TierStatement::SetPolicy(policy)));
    }
    None
}
