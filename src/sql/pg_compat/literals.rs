use super::*;

/// Element type for the common PostgreSQL array OIDs (for folding a
/// whole-array parameter to a typed array cast; unknown element
/// types stay plain array text).
pub(super) fn array_elem_data_type(oid: u32) -> Option<sast::DataType> {
    Some(match oid {
        1000 => sast::DataType::Boolean,
        1005 => sast::DataType::SmallInt(None),
        1007 => sast::DataType::Int(None),
        1009 | 1015 | 1014 => sast::DataType::Text,
        // 1020: this engine's legacy int8[] alias (see decode_binary).
        1016 | 1020 => sast::DataType::Int8(None),
        1021 => sast::DataType::Float(sast::ExactNumberInfo::None),
        1022 => sast::DataType::Double(sast::ExactNumberInfo::None),
        1115 => sast::DataType::Timestamp(None, sast::TimezoneInfo::None),
        1185 => sast::DataType::Timestamp(None, sast::TimezoneInfo::WithTimeZone),
        1182 => sast::DataType::Date,
        1183 => sast::DataType::Time(None, sast::TimezoneInfo::None),
        1187 => sast::DataType::Interval {
            fields: None,
            precision: None,
        },
        1231 => sast::DataType::Numeric(sast::ExactNumberInfo::None),
        2951 => sast::DataType::Uuid,
        _ => return None,
    })
}

/// Format `ns` with up to nanosecond precision (µs base + extra digits).
pub(super) fn format_ts_full(ns: i64) -> String {
    let base = format_timestamp_ns(ns);
    let extra = ns.rem_euclid(1_000);
    if extra == 0 {
        base
    } else {
        format!("{base}{extra:03}")
    }
}

pub(super) fn literal_int(expr: &sast::Expr) -> Option<i64> {
    match expr {
        sast::Expr::Value(v) => match &v.value {
            sast::Value::Number(s, _) => s.parse::<i64>().ok(),
            _ => None,
        },
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            expr: inner,
        } => literal_int(inner).map(|n| -n),
        sast::Expr::Nested(inner) => literal_int(inner),
        _ => None,
    }
}

pub(super) fn fn_first_array_arg(func: &sast::Function) -> Option<usize> {
    if let sast::FunctionArguments::List(list) = &func.args {
        if let Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(sast::Expr::Array(
            arr,
        )))) = list.args.first()
        {
            return Some(arr.elem.len());
        }
    }
    None
}

/// Nanoseconds in one interval unit word (months/years are
/// calendar-dependent and return `None`).
fn interval_unit_ns(unit: &str) -> Option<i128> {
    const SEC: i128 = 1_000_000_000;
    Some(match unit {
        "us" | "µs" | "microsecond" | "microseconds" => 1_000,
        "ms" | "millisecond" | "milliseconds" => 1_000_000,
        "s" | "sec" | "secs" | "second" | "seconds" => SEC,
        "m" | "min" | "mins" | "minute" | "minutes" => 60 * SEC,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3_600 * SEC,
        "d" | "day" | "days" => 86_400 * SEC,
        "w" | "week" | "weeks" => 7 * 86_400 * SEC,
        _ => return None,
    })
}

/// Parse a PostgreSQL interval literal's text into nanoseconds.
/// Accepts the forms clients actually send (`'60 seconds'`, `'1 day'`,
/// `'10m'`, `'1h30m'`, `'01:30:00'`, fractional values, per-field signs).
/// Month/year units return `None` (left unsupported).
pub(crate) fn parse_interval_ns(text: &str) -> Option<i64> {
    let lowered = text.trim().to_ascii_lowercase();
    if lowered.is_empty() {
        return None;
    }
    // Clock form `[days ]HH:MM:SS[.fff]`: a leading sign applies to the
    // whole clock (PostgreSQL's clock input), as before.
    if lowered.contains(':') {
        let (sign, s) = if let Some(rest) = lowered.strip_prefix('-') {
            (-1i128, rest.trim())
        } else if let Some(rest) = lowered.strip_prefix('+') {
            (1i128, rest.trim())
        } else {
            (1i128, lowered.as_str())
        };
        if s.is_empty() {
            return None;
        }
        let mut total: i128 = 0;
        let mut parts = s.split_whitespace();
        let first = parts.next()?;
        let clock = if let Some(second) = parts.next() {
            if parts.next().is_some() {
                return None;
            }
            let days: i128 = first.parse().ok()?;
            // #528: checked, so a huge day count is refused instead of
            // overflowing i128 (panic in debug, wrap in release).
            total = total.checked_add(days.checked_mul(86_400 * 1_000_000_000i128)?)?;
            second
        } else {
            first
        };
        let mut it = clock.split(':');
        let h: i128 = it.next()?.parse().ok()?;
        let m: i128 = it.next()?.parse().ok()?;
        let sec: f64 = it.next()?.parse().ok()?;
        if it.next().is_some() || !(0..60).contains(&m) || !(0.0..60.0).contains(&sec) {
            return None;
        }
        total = total
            .checked_add(h.checked_mul(3_600 * 1_000_000_000i128)?)?
            .checked_add(m.checked_mul(60 * 1_000_000_000i128)?)?
            .checked_add((sec * 1e9) as i128)?;
        return i64::try_from(sign.checked_mul(total)?).ok();
    }
    // Number/unit sequence (`1h30m`, `1 day 2 hours`, bare number =
    // seconds). Each field carries its OWN sign; a leading sign belongs
    // to the first field only. PostgreSQL reads `-1 day 2 hours` as
    // -1 day + 2 hours, not -(1 day 2 hours): applying a single leading
    // sign to the whole total was wrong.
    let bytes = lowered.as_bytes();
    let mut total: f64 = 0.0;
    let mut saw_any = false;
    let mut i = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let sign = if bytes[i] == b'-' {
            i += 1;
            -1.0
        } else if bytes[i] == b'+' {
            i += 1;
            1.0
        } else {
            1.0
        };
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let num_start = i;
        let mut seen_dot = false;
        while i < bytes.len() && (bytes[i].is_ascii_digit() || (bytes[i] == b'.' && !seen_dot)) {
            seen_dot = seen_dot || bytes[i] == b'.';
            i += 1;
        }
        if num_start == i {
            return None;
        }
        let number: f64 = lowered[num_start..i].parse().ok()?;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        // Unit letters (and µ for microseconds, 2 bytes in UTF-8).
        let unit_start = i;
        while i < bytes.len() {
            let c = lowered[i..].chars().next()?;
            if c.is_ascii_alphabetic() || c == 'µ' {
                i += c.len_utf8();
            } else {
                break;
            }
        }
        let unit = &lowered[unit_start..i];
        let unit_ns = if unit.is_empty() {
            1_000_000_000i128 // bare number: seconds
        } else {
            interval_unit_ns(unit)?
        };
        total += sign * number * unit_ns as f64;
        saw_any = true;
    }
    // `>=`: i64::MAX as f64 is exactly 2^63, which the cast below
    // would saturate to i64::MAX instead of refusing (#528).
    if !saw_any || !total.is_finite() || total.abs() >= i64::MAX as f64 {
        return None;
    }
    Some(total.round() as i64)
}

/// If `expr` is an interval literal (`interval '…'`, `'…'::interval`,
/// optionally signed/nested), return its length in nanoseconds.
pub(crate) fn interval_literal_ns(expr: &sast::Expr) -> Option<i64> {
    match expr {
        sast::Expr::Nested(inner) => interval_literal_ns(inner),
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            expr: inner,
        } => interval_literal_ns(inner).and_then(|ns| ns.checked_neg()),
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Plus,
            expr: inner,
        } => interval_literal_ns(inner),
        sast::Expr::Interval(_) => {
            // Display form is `interval '<text>'`; recover the text
            // without depending on the node's field layout.
            let shown = expr.to_string();
            let first = shown.find('\'')?;
            let last = shown.rfind('\'')?;
            if last <= first {
                return None;
            }
            parse_interval_ns(&shown[first + 1..last].replace("''", "'"))
        }
        sast::Expr::TypedString(ts) => {
            let head = ts.data_type.to_string().to_ascii_uppercase();
            let head = head.rsplit('.').next().unwrap_or(&head).trim();
            if !head.starts_with("INTERVAL") {
                return None;
            }
            parse_interval_ns(&ts.value.clone().into_string()?)
        }
        sast::Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            let head = data_type.to_string().to_ascii_uppercase();
            let head = head.rsplit('.').next().unwrap_or(&head).trim();
            if !head.starts_with("INTERVAL") {
                return None;
            }
            let text = match inner.as_ref() {
                sast::Expr::Value(v) => v.value.clone().into_string()?,
                other => return interval_literal_ns(other),
            };
            parse_interval_ns(&text)
        }
        _ => None,
    }
}

/// Interval typmod field range parsed from a printed type head
/// (`INTERVAL`, `INTERVAL DAY`, `INTERVAL HOUR TO MINUTE`):
/// `(leading, last)` field indexes per
/// [`crate::sql::tz::interval_field_index`].
fn interval_typmod_from_head(head: &str) -> (Option<i64>, Option<i64>) {
    let mut toks = head.split_whitespace();
    let _ = toks.next(); // INTERVAL
    let first = toks.next();
    match first {
        None => (None, None),
        Some(tok) => {
            let lead = crate::sql::tz::interval_field_index(tok);
            let last = match toks.next() {
                Some(to) if to.eq_ignore_ascii_case("to") => {
                    toks.next().and_then(crate::sql::tz::interval_field_index)
                }
                _ => None,
            };
            (lead, last)
        }
    }
}

/// If `expr` is an interval literal (`interval '…'`, `'…'::interval`,
/// optionally signed/nested), return its three-field PostgreSQL
/// value. The `INTERVAL '1' DAY` leading-field form keeps its unit
/// (the quoted text alone would read as seconds), and an explicit
/// field-range typmod masks the value as PostgreSQL does.
pub(crate) fn interval_literal_full(expr: &sast::Expr) -> Option<crate::sql::tz::PgInterval> {
    match expr {
        sast::Expr::Nested(inner) => interval_literal_full(inner),
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            expr: inner,
        } => interval_literal_full(inner).and_then(|iv| iv.checked_negated()),
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Plus,
            expr: inner,
        } => interval_literal_full(inner),
        sast::Expr::Interval(iv) => {
            fn text_of(e: &sast::Expr) -> Option<String> {
                match e {
                    sast::Expr::Value(v) => match &**v {
                        sast::Value::SingleQuotedString(s) => Some(s.clone()),
                        sast::Value::Number(s, _) => Some(s.clone()),
                        _ => None,
                    },
                    sast::Expr::Nested(inner) => text_of(inner),
                    _ => None,
                }
            }
            let text = text_of(&iv.value)?;
            // The leading field supplies the unit ONLY for a bare
            // number (`INTERVAL '1' DAY`); a value that already
            // carries units (`INTERVAL '1 day' DAY`) parses as-is.
            // Appending the unit unconditionally produced "1 day day".
            let fs = text.trim();
            let bare_number = fs.parse::<f64>().is_ok();
            let full = match &iv.leading_field {
                Some(lead) if bare_number => {
                    format!("{text} {}", lead.to_string().to_ascii_lowercase())
                }
                _ => text,
            };
            let parsed = crate::sql::tz::parse_interval_full(&full)?;
            // Apply the explicit field-range typmod (leading/last).
            let lead_idx = iv
                .leading_field
                .as_ref()
                .and_then(|f| crate::sql::tz::interval_field_index(&f.to_string()));
            let last_idx = iv
                .last_field
                .as_ref()
                .and_then(|f| crate::sql::tz::interval_field_index(&f.to_string()));
            Some(crate::sql::tz::apply_interval_typmod(
                parsed, lead_idx, last_idx,
            ))
        }
        sast::Expr::TypedString(ts) => {
            let head = ts.data_type.to_string().to_ascii_uppercase();
            let head = head.rsplit('.').next().unwrap_or(&head).trim();
            if !head.starts_with("INTERVAL") {
                return None;
            }
            let text = ts.value.clone().into_string()?;
            let parsed = crate::sql::tz::parse_interval_full(&text)?;
            let (lead, last) = interval_typmod_from_head(head);
            Some(crate::sql::tz::apply_interval_typmod(parsed, lead, last))
        }
        sast::Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            let head = data_type.to_string().to_ascii_uppercase();
            let head = head.rsplit('.').next().unwrap_or(&head).trim();
            if !head.starts_with("INTERVAL") {
                return None;
            }
            let text = match inner.as_ref() {
                sast::Expr::Value(v) => v.value.clone().into_string()?,
                other => return interval_literal_full(other),
            };
            let parsed = crate::sql::tz::parse_interval_full(&text)?;
            let (lead, last) = interval_typmod_from_head(head);
            Some(crate::sql::tz::apply_interval_typmod(parsed, lead, last))
        }
        _ => None,
    }
}

/// `CAST(<ns> AS DOUBLE) / 1000000000.0` — an interval's length in
/// seconds as a float (the `extract(epoch …)` result shape).
fn interval_seconds_expr(ns: i64) -> sast::Expr {
    sast::Expr::BinaryOp {
        left: Box::new(sast::Expr::Cast {
            kind: sast::CastKind::DoubleColon,
            expr: Box::new(sast::Expr::Value(
                sast::Value::Number(ns.to_string(), false).into(),
            )),
            data_type: sast::DataType::Double(sast::ExactNumberInfo::None),
            format: None,
        }),
        op: sast::BinaryOperator::Divide,
        right: Box::new(sast::Expr::Value(
            sast::Value::Number("1000000000.0".to_string(), false).into(),
        )),
    }
}

pub(super) fn long_literal_expr(v: i64) -> sast::Expr {
    sast::Expr::Value(sast::Value::Number(v.to_string(), false).into())
}

/// Format a nanosecond count as seconds with exactly six fractional
/// digits (the PostgreSQL `extract` scale for epoch/second fields,
/// which are microsecond-quantized), rounding half away from zero.
fn format_seconds_scale6(ns: i128) -> String {
    let us_abs = (ns.unsigned_abs() + 500) / 1_000;
    let sign = if ns < 0 && us_abs > 0 { "-" } else { "" };
    format!("{sign}{}.{:06}", us_abs / 1_000_000, us_abs % 1_000_000)
}

fn numeric_literal_expr(text: String) -> sast::Expr {
    sast::Expr::Value(sast::Value::Number(text, false).into())
}

/// `extract(field FROM interval …)` / `date_part(field, interval …)`
/// rewritten over a known nanosecond length. Returns `None` for
/// fields this does not cover (left to fail as before). `extract`
/// yields numeric (epoch/second at scale 6); `date_part` yields
/// double precision, as in PostgreSQL.
pub(super) fn interval_extract_expr(field: &str, ns: i64, numeric: bool) -> Option<sast::Expr> {
    const SEC: i128 = 1_000_000_000;
    let total = i128::from(ns);
    let day = 86_400 * SEC;
    let whole = |v: i64| {
        if numeric {
            numeric_long_expr(v)
        } else {
            long_literal_expr(v)
        }
    };
    Some(match field.to_ascii_lowercase().trim() {
        "epoch" => {
            if numeric {
                numeric_literal_expr(format_seconds_scale6(total))
            } else {
                interval_seconds_expr(ns)
            }
        }
        "day" | "days" => whole((total / day) as i64),
        "hour" | "hours" => whole(((total % day) / (3_600 * SEC)) as i64),
        "minute" | "minutes" => whole(((total % (3_600 * SEC)) / (60 * SEC)) as i64),
        "second" | "seconds" => {
            if numeric {
                numeric_literal_expr(format_seconds_scale6(total % (60 * SEC)))
            } else {
                let rem = (total % (60 * SEC)) as f64 / SEC as f64;
                numeric_literal_expr(
                    format!("{rem:.9}")
                        .trim_end_matches('0')
                        .trim_end_matches('.')
                        .to_string(),
                )
            }
        }
        _ => return None,
    })
}

/// Literal string / numeric-oid argument of a size-function call
/// (unwrapping `'x'::regclass` casts). Numeric arguments come back
/// prefixed `\0oid:` so the caller can resolve synthetic oids.
fn size_arg_literal(expr: &sast::Expr) -> Option<String> {
    match expr {
        sast::Expr::Value(v) => match &v.value {
            sast::Value::SingleQuotedString(s) | sast::Value::DoubleQuotedString(s) => {
                Some(s.clone())
            }
            sast::Value::Number(n, _) => Some(format!("\0oid:{n}")),
            _ => None,
        },
        sast::Expr::Cast { expr, .. } => size_arg_literal(expr),
        _ => None,
    }
}

/// Total bytes of every file under a partition directory tree.
fn dir_tree_bytes(dir: &std::path::Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            match std::fs::metadata(&path) {
                Ok(m) if m.is_dir() => stack.push(path),
                Ok(m) => total += m.len(),
                Err(_) => {}
            }
        }
    }
    total
}

/// Bytes of `handle`'s on-disk partition data (0 for mem tables).
fn table_dir_bytes(handle: &super::super::catalog::TableHandle) -> u64 {
    if handle.is_in_memory() {
        return 0;
    }
    let mut total = 0u64;
    if let Ok(dates) = handle.list_dates() {
        for date in dates {
            if let Ok(snap) = handle.disk_snapshot(date) {
                total += dir_tree_bytes(snap.partition.path());
            }
        }
    }
    total
}

/// Measured byte count for a `pg_*_size('<name-or-oid>')` literal
/// call, or `None` to keep the scalar-stub fallback.
pub(super) fn pg_size_literal(
    engine: &crate::Engine,
    fname: &str,
    arg: &sast::Expr,
) -> Option<u64> {
    let raw = size_arg_literal(arg)?;
    // Resolve the argument to (index arc, table handle) — exactly
    // one of them where the name/oid is known.
    let (index_arc, table_handle) = if let Some(oid_s) = raw.strip_prefix("\0oid:") {
        let oid: i64 = oid_s.parse().ok()?;
        // Resolve through the same collision-free assignment the
        // catalog views publish (primary range and overflow alike);
        // the plain hash candidate alone no longer identifies an
        // index when two identities share one.
        let arcs = engine.all_indexes();
        let oid_map = secondary_oid_map(&arcs);
        let arc = arcs
            .into_iter()
            .find(|i| oid_map.get(&secondary_index_parts_of(i)) == Some(&oid))?;
        let handle = engine.lookup_table(&arc.def.table).ok()?;
        (Some(arc), Some(handle))
    } else {
        let name = raw.rsplit('.').next().unwrap_or(&raw);
        match engine
            .all_indexes()
            .into_iter()
            .find(|i| i.def.name.eq_ignore_ascii_case(name))
        {
            Some(arc) => {
                let handle = engine.lookup_table(&arc.def.table).ok()?;
                (Some(arc), Some(handle))
            }
            None => match engine.lookup_table(name) {
                Ok(handle) => (None, Some(handle)),
                Err(_) => return None,
            },
        }
    };
    let index_bytes =
        |arc: &Arc<super::super::indexes::SecondaryIndex>,
         h: &super::super::catalog::TableHandle| { arc.disk_bytes(h) };
    match fname {
        "pg_relation_size" => match (&index_arc, &table_handle) {
            (Some(arc), Some(h)) => Some(index_bytes(arc, h)),
            (None, Some(h)) => Some(table_dir_bytes(h)),
            _ => None,
        },
        "pg_table_size" => match (&index_arc, &table_handle) {
            (None, Some(h)) => Some(table_dir_bytes(h)),
            _ => None,
        },
        "pg_indexes_size" => {
            let h = table_handle?;
            let mut total = 0u64;
            for arc in engine.indexes_for_table(h.name()) {
                total += index_bytes(&arc, &h);
            }
            Some(total)
        }
        "pg_total_relation_size" => match (&index_arc, &table_handle) {
            (Some(arc), Some(h)) => Some(index_bytes(arc, h)),
            (None, Some(h)) => {
                let mut total = table_dir_bytes(h);
                for arc in engine.indexes_for_table(h.name()) {
                    total += index_bytes(&arc, h);
                }
                Some(total)
            }
            _ => None,
        },
        _ => None,
    }
}

/// String literal text of an expression (`'epoch'`), if it is one.
pub(super) fn literal_string(expr: &sast::Expr) -> Option<String> {
    match expr {
        sast::Expr::Nested(inner) => literal_string(inner),
        sast::Expr::Value(v) => v.value.clone().into_string(),
        _ => None,
    }
}

/// Elements of a literal array (`ARRAY[...]` or a `'{...}'` array-text
/// literal, optionally cast/nested), for literal subscripts.
pub(super) fn literal_array_elems(expr: &sast::Expr) -> Option<Vec<sast::Expr>> {
    match expr {
        sast::Expr::Nested(inner) => literal_array_elems(inner),
        sast::Expr::Cast { expr: inner, .. } => literal_array_elems(inner),
        sast::Expr::Array(arr) => Some(arr.elem.clone()),
        sast::Expr::Value(v) => {
            let text = v.value.clone().into_string()?;
            parse_pg_array_literal(&text, false)
        }
        _ => None,
    }
}

/// Fold `left <op> ANY/ALL(literal elems)` into an OR/AND chain of the
/// comparison (see the call sites for the 3VL identities; the planner
/// and executor already implement SQL AND/OR three-valued logic).
pub(super) fn fold_any_all_literal(
    left: sast::Expr,
    compare_op: sast::BinaryOperator,
    elems: Vec<sast::Expr>,
    all: bool,
) -> sast::Expr {
    let joiner = if all {
        sast::BinaryOperator::And
    } else {
        sast::BinaryOperator::Or
    };
    let mut iter = elems.into_iter();
    let Some(first) = iter.next() else {
        // Empty set identities: ANY -> FALSE, ALL -> TRUE.
        return sast::Expr::Value(sast::Value::Boolean(all).into());
    };
    let mut acc = sast::Expr::BinaryOp {
        left: Box::new(left.clone()),
        op: compare_op.clone(),
        right: Box::new(first),
    };
    for elem in iter {
        let cmp = sast::Expr::BinaryOp {
            left: Box::new(left.clone()),
            op: compare_op.clone(),
            right: Box::new(elem),
        };
        acc = sast::Expr::BinaryOp {
            left: Box::new(acc),
            op: joiner.clone(),
            right: Box::new(cmp),
        };
    }
    acc
}

pub(super) fn any_array_elems(right: &sast::Expr) -> Option<Vec<sast::Expr>> {
    match right {
        sast::Expr::Array(arr) => Some(arr.elem.clone()),
        sast::Expr::Tuple(elems) => Some(elems.clone()),
        sast::Expr::Value(v) => {
            let text = v.value.clone().into_string()?;
            parse_pg_array_literal(&text, false)
        }
        sast::Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            // `'{...}'::text[]`: every element is text — including
            // tokens that merely look like numbers/booleans (`TRUE`,
            // `FALSE` in pgjdbc's keyword list must not become
            // boolean literals compared against a text column).
            let ty = data_type.to_string().to_ascii_uppercase();
            if ty.contains("TEXT[]") || ty.contains("VARCHAR") || ty.contains("CHAR[]") {
                if let Some(text) = literal_string(inner) {
                    return parse_pg_array_literal(&text, true);
                }
            }
            any_array_elems(inner)
        }
        sast::Expr::Nested(inner) => any_array_elems(inner),
        _ => None,
    }
}

fn parse_pg_array_literal(text: &str, as_text: bool) -> Option<Vec<sast::Expr>> {
    let t = text.trim();
    let inner = t.strip_prefix('{')?.strip_suffix('}')?;
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    let mut out = Vec::new();
    for token in inner.split(',') {
        let raw = token.trim();
        // A double-quoted `"null"` is the *string* "null", not the SQL
        // NULL value: only an unquoted `null` token is NULL. pgjdbc's
        // getSQLKeywords() filters with `<> ALL ('{...\"null\"...}'::text[])`
        // and would have every row poisoned to NULL by a mistaken NULL
        // element (NOT IN with a NULL is never true), yielding no keywords.
        let quoted = raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"');
        let tok = if quoted { &raw[1..raw.len() - 1] } else { raw };
        if !quoted && tok.eq_ignore_ascii_case("null") {
            out.push(sast::Expr::Value(sast::Value::Null.into()));
        } else if as_text || quoted {
            let unescaped = tok.replace("\\\"", "\"").replace("\\\\", "\\");
            out.push(sast::Expr::Value(
                sast::Value::SingleQuotedString(unescaped).into(),
            ));
        } else if let Ok(i) = tok.parse::<i64>() {
            out.push(sast::Expr::Value(
                sast::Value::Number(i.to_string(), false).into(),
            ));
        } else if let Ok(f) = tok.parse::<f64>() {
            out.push(sast::Expr::Value(
                sast::Value::Number(f.to_string(), false).into(),
            ));
        } else if tok.eq_ignore_ascii_case("true") || tok.eq_ignore_ascii_case("false") {
            out.push(sast::Expr::Value(
                sast::Value::Boolean(tok.eq_ignore_ascii_case("true")).into(),
            ));
        } else {
            out.push(sast::Expr::Value(
                sast::Value::SingleQuotedString(tok.to_string()).into(),
            ));
        }
    }
    Some(out)
}
