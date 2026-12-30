use super::*;

/// Typmod sentinel marking a COPY-out `Symbol` column that actually
/// carries INTERVAL results (`copy_out_column_defs`): binary COPY
/// encodes those in PostgreSQL's 16-byte interval form
/// (`time_us` i64 BE, days i32 BE, months i32 BE); text formats keep
/// the PostgreSQL interval text.
pub(crate) const OUT_INTERVAL_TYPMOD: i32 = -1186;

// ---------------------------------------------------------------------------
// COPY TO encoding
// ---------------------------------------------------------------------------

pub(super) fn escape_text_value(out: &mut String, text: &str, delim: char) {
    // PostgreSQL 18.7 `CopyAttributeOutText` (probed on the oracle):
    // `\b \f \n \r \t \v \\` get letter escapes, the delimiter gets a
    // backslash prefix, and every other character — including the
    // remaining ASCII controls — is emitted raw. The letter escapes
    // take precedence over the delimiter rule, so a TAB value is
    // `\t` (backslash + `t`), never backslash + a literal TAB.
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{b}' => out.push_str("\\v"),
            c if c == delim => {
                out.push('\\');
                out.push(c);
            }
            c => out.push(c),
        }
    }
}

pub(super) fn encode_field_binary(out: &mut Vec<u8>, def: &ColumnDef, value: &Value) {
    // Null sentinels arrive as Value::Null from result rows.
    if matches!(value, Value::Null) {
        out.extend_from_slice(&(-1i32).to_be_bytes());
        return;
    }
    let start = out.len();
    out.extend_from_slice(&0i32.to_be_bytes());
    match def.ty {
        ColumnType::Bool => {
            let b = match value {
                Value::Bool(b) => *b,
                Value::Long(n) => *n != 0,
                _ => false,
            };
            out.push(u8::from(b));
        }
        ColumnType::Short => {
            let n = match value {
                Value::Long(n) => *n as i16,
                Value::Float(f) => (*f).round_ties_even() as i64 as i16,
                Value::Bool(b) => i64::from(*b) as i16,
                _ => 0,
            };
            out.extend_from_slice(&n.to_be_bytes());
        }
        ColumnType::Int => {
            let n = match value {
                Value::Long(n) => *n as i32,
                Value::Float(f) => (*f).round_ties_even() as i64 as i32,
                Value::Bool(b) => i64::from(*b) as i32,
                _ => 0,
            };
            out.extend_from_slice(&n.to_be_bytes());
        }
        ColumnType::Long => {
            let n = match value {
                Value::Long(n) => *n,
                Value::Float(f) => (*f).round_ties_even() as i64,
                Value::Bool(b) => i64::from(*b),
                _ => 0,
            };
            out.extend_from_slice(&n.to_be_bytes());
        }
        ColumnType::Real => {
            let f = match value {
                Value::Float(f) => *f as f32,
                Value::Long(n) => *n as f32,
                _ => 0.0,
            };
            out.extend_from_slice(&f.to_be_bytes());
        }
        ColumnType::Float => {
            let f = match value {
                Value::Float(f) => *f,
                Value::Long(n) => *n as f64,
                _ => 0.0,
            };
            out.extend_from_slice(&f.to_be_bytes());
        }
        ColumnType::Timestamp => {
            // A DATE-typed query result has no storage column type, so it
            // reaches COPY with a TIMESTAMP ColumnDef. PostgreSQL's binary
            // COPY field is the date's signed 4-byte day count; emit that
            // rather than a bogus 8-byte timestamp of zero.
            if let Value::Date(ns) = value {
                out.extend_from_slice(&crate::sql::value::date_to_pg_days(*ns).to_be_bytes());
            } else if def.is_date() {
                // A DATE storage column whose value arrives as a
                // plain timestamp still encodes as the 4-byte day
                // count, exactly like the Value::Date case above.
                let ns = match value {
                    Value::Timestamp(ns) | Value::TimestampTz(ns) => *ns,
                    _ => 0,
                };
                out.extend_from_slice(&crate::sql::value::date_to_pg_days(ns).to_be_bytes());
            } else if def.is_time() {
                // COPY binary TIME: microseconds since midnight.
                let us = match value {
                    Value::Time(ns) => ns.div_euclid(1_000),
                    Value::Timestamp(ns) => ns.div_euclid(1_000),
                    _ => 0,
                };
                out.extend_from_slice(&us.to_be_bytes());
            } else {
                const PG_EPOCH_US: i64 = 946_684_800_000_000;
                let us = match value {
                    Value::Timestamp(ns) | Value::TimestampTz(ns) => {
                        ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US)
                    }
                    _ => 0,
                };
                out.extend_from_slice(&us.to_be_bytes());
            }
        }
        ColumnType::Symbol => {
            if def.typmod == OUT_INTERVAL_TYPMOD {
                if let Value::Interval(iv) = value {
                    // PostgreSQL binary interval: time (µs) i64 BE,
                    // then days i32 BE, then months i32 BE.
                    out.extend_from_slice(&(iv.ns.div_euclid(1_000)).to_be_bytes());
                    out.extend_from_slice(&(iv.days as i32).to_be_bytes());
                    out.extend_from_slice(&(iv.months as i32).to_be_bytes());
                    let len = (out.len() - start - 4) as i32;
                    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
                    return;
                }
            }
            if let Some(text) = value.to_text() {
                out.extend_from_slice(text.as_bytes());
            }
        }
        ColumnType::Numeric => {
            let d = match value {
                Value::Numeric(d) => d.clone(),
                Value::Long(n) => Decimal::from_i64(*n),
                Value::Float(f) => Decimal::from_f64(*f),
                Value::Text(t) => Decimal::parse(t).unwrap_or_else(|_| Decimal::zero(0)),
                _ => Decimal::zero(0),
            };
            out.extend_from_slice(&d.to_pg_binary());
        }
        ColumnType::Uuid => {
            let u = match value {
                Value::Uuid(u) => *u,
                Value::Text(t) => crate::uuid::Uuid::parse(t).unwrap_or(crate::uuid::UUID_NULL),
                _ => crate::uuid::UUID_NULL,
            };
            if u.is_null() {
                // Never emit the all-zero sentinel as a real 16-byte
                // value in binary COPY — it means SQL NULL on this
                // engine, which the wire format encodes as -1.
                out[start..start + 4].copy_from_slice(&(-1i32).to_be_bytes());
                return;
            }
            out.extend_from_slice(u.as_bytes());
        }
    }
    let len = (out.len() - start - 4) as i32;
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
}

/// Borrowed cell text for COPY text/csv output: borrowed for
/// text/symbol columns, owned only where rendering requires it
/// (numbers, timestamps, bools). `None` is a NULL cell.
#[allow(dead_code)] // reference form used by the byte-equality tests
fn cell_text_rs<'a>(col: &'a crate::ResultColumn, i: usize) -> Option<std::borrow::Cow<'a, str>> {
    cell_text_rs_precision(col, i, 6, crate::sql::tz::current_interval_style())
}

/// `cell_text_rs` with an explicit TIMESTAMP precision. 9 digits is
/// opt-in (`SET esuyo_timestamp_precision = 9`) so tick data can be
/// exported without loss; the default 6 matches PostgreSQL drivers.
/// `interval_style` is carried by value (#267): the streaming COPY
/// producer thread does not hold the session context, so INTERVAL
/// cells must never read the TLS style via `Value::to_text`.
pub(super) fn cell_text_rs_precision<'a>(
    col: &'a crate::ResultColumn,
    i: usize,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) -> Option<std::borrow::Cow<'a, str>> {
    if let crate::ResultColumn::Interval(v) = col {
        return v.get(i).copied().flatten().map(|iv| {
            std::borrow::Cow::Owned(crate::sql::tz::format_interval_pg_with(iv, interval_style))
        });
    }
    // Real cells render from the `f32` (shortest round-trip), not the
    // widened f64 expansion the Value route would produce.
    if let crate::ResultColumn::Real(v) = col {
        return v
            .get(i)
            .copied()
            .flatten()
            .map(|x| std::borrow::Cow::Owned(crate::sql::value::format_real(x)));
    }
    if let crate::ResultColumn::Timestamp(v) = col {
        return v.get(i).copied().flatten().map(|ns| {
            std::borrow::Cow::Owned(crate::sql::value::format_timestamp_ns_precision(ns, digits))
        });
    }
    match col.as_text_at(i) {
        Some(Some(s)) => Some(std::borrow::Cow::Borrowed(s)),
        Some(None) => None,
        None => match column_value(col, i) {
            // Defensive: the dedicated Interval column arm above is the
            // only producer today, but a Value::Interval reaching this
            // fallback must still render in the carried style (#267).
            Value::Interval(iv) => Some(std::borrow::Cow::Owned(
                crate::sql::tz::format_interval_pg_with(iv, interval_style),
            )),
            v => v.to_text().map(std::borrow::Cow::Owned),
        },
    }
}

pub(super) fn encode_field_binary_rs(
    out: &mut Vec<u8>,
    def: &ColumnDef,
    col: &crate::ResultColumn,
    i: usize,
) {
    use crate::ResultColumn as RC;
    // Fast paths: column kind matches the target definition (the
    // COPY TO shape). Anything else keeps the exact Value route.
    match (def.ty, col) {
        (ColumnType::Bool, RC::Bool(v)) => {
            match v.get(i).copied().flatten() {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(b) => {
                    out.extend_from_slice(&1i32.to_be_bytes());
                    out.push(u8::from(b));
                }
            }
            return;
        }
        (ColumnType::Long, RC::Long(v)) => {
            match v.get(i).copied().flatten() {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(n) => {
                    out.extend_from_slice(&8i32.to_be_bytes());
                    out.extend_from_slice(&n.to_be_bytes());
                }
            }
            return;
        }
        (ColumnType::Float, RC::Float(v)) => {
            match v.get(i).copied().flatten() {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(f) => {
                    out.extend_from_slice(&8i32.to_be_bytes());
                    out.extend_from_slice(&f.to_be_bytes());
                }
            }
            return;
        }
        (ColumnType::Timestamp, RC::Timestamp(v)) => {
            const PG_EPOCH_US: i64 = 946_684_800_000_000;
            match v.get(i).copied().flatten() {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(ns) => {
                    if def.is_date() {
                        // Binary DATE: 4-byte day count.
                        out.extend_from_slice(&4i32.to_be_bytes());
                        out.extend_from_slice(
                            &crate::sql::value::date_to_pg_days(ns).to_be_bytes(),
                        );
                    } else if def.is_time() {
                        // Binary TIME: µs since midnight, no epoch shift.
                        out.extend_from_slice(&8i32.to_be_bytes());
                        out.extend_from_slice(&(ns.div_euclid(1_000)).to_be_bytes());
                    } else {
                        let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                        out.extend_from_slice(&8i32.to_be_bytes());
                        out.extend_from_slice(&us.to_be_bytes());
                    }
                }
            }
            return;
        }
        (ColumnType::Symbol, RC::Text(_) | RC::Symbol { .. })
            if def.typmod != OUT_INTERVAL_TYPMOD =>
        {
            match col.as_text_at(i) {
                Some(Some(s)) => {
                    out.extend_from_slice(&(s.len() as i32).to_be_bytes());
                    out.extend_from_slice(s.as_bytes());
                }
                _ => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
            return;
        }
        (ColumnType::Uuid, RC::Uuid(v)) => {
            match v.get(i).copied().flatten() {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(u) => {
                    out.extend_from_slice(&16i32.to_be_bytes());
                    out.extend_from_slice(u.as_bytes());
                }
            }
            return;
        }
        _ => {}
    }
    encode_field_binary(out, def, &column_value(col, i));
}

/// Write one CSV field exactly as PostgreSQL 18.7 does (oracle-probed):
/// quoting is needed for an empty value only when the NULL string is
/// empty, for a value equal to a non-empty NULL string, and for values
/// containing the delimiter, the quote character, LF or CR. Inside a
/// quoted field every quote character AND every escape character is
/// prefixed with the escape character — so with a distinct ESCAPE the
/// quote is escaped (`\'`), never doubled, an escape char before an
/// ordinary char is doubled (`\\`), and when ESCAPE == QUOTE (the
/// default) this degenerates to the familiar quote doubling.
/// `FORCE` is FORCE_QUOTE (#246) for this column: the field is
/// always quoted, even when the value needs no quoting. It is a
/// `const` generic so the default (no FORCE_QUOTE) instantiation
/// folds the test away entirely — the common CSV encode path must
/// do exactly the same work as before FORCE_QUOTE existed (the
/// round-1 runtime-`bool` version measurably slowed text-heavy
/// COPY TO on a bench host). NULLs never reach here (they emit the raw
/// NULL string), matching PostgreSQL.
#[inline]
pub(super) fn encode_csv_field<const FORCE: bool>(
    spec: &CopySpec,
    text: &str,
    delim: char,
    out: &mut String,
) {
    let quote = spec.quote as char;
    let escape = spec.escape.unwrap_or(spec.quote) as char;
    let needs_quote = FORCE
        || (text.is_empty() && spec.null_str.is_empty())
        || (!spec.null_str.is_empty() && text == spec.null_str)
        || text.contains(delim)
        || text.contains(quote)
        || text.contains('\n')
        || text.contains('\r');
    if !needs_quote {
        out.push_str(text);
        return;
    }
    out.push(quote);
    if escape == quote {
        for c in text.chars() {
            if c == quote {
                out.push(quote);
            }
            out.push(c);
        }
    } else {
        for c in text.chars() {
            if c == quote || c == escape {
                out.push(escape);
            }
            out.push(c);
        }
    }
    out.push(quote);
}

/// `fmt::Write` sink that appends straight into a byte buffer. Lets the
/// shortest-round-trip float and calendar timestamp formatters write into
/// the CopyData buffer without allocating a `String` per cell.
struct BytesWriter<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for BytesWriter<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

pub(super) fn push_char_bytes(out: &mut Vec<u8>, c: char) {
    let mut buf = [0u8; 4];
    out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
}

/// Byte-buffer twin of [`escape_text_value`] (same escaping rules).
pub(super) fn escape_text_bytes(out: &mut Vec<u8>, text: &str, delim: char) {
    for c in text.chars() {
        match c {
            '\\' => out.extend_from_slice(b"\\\\"),
            '\u{8}' => out.extend_from_slice(b"\\b"),
            '\u{c}' => out.extend_from_slice(b"\\f"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            '\u{b}' => out.extend_from_slice(b"\\v"),
            c if c == delim => {
                out.push(b'\\');
                push_char_bytes(out, c);
            }
            c => push_char_bytes(out, c),
        }
    }
}

fn write_null_or_i64(out: &mut Vec<u8>, spec: &CopySpec, v: Option<i64>) {
    use std::fmt::Write as _;
    match v {
        Some(n) => {
            let mut w = BytesWriter(out);
            let _ = write!(w, "{n}");
        }
        None => out.extend_from_slice(spec.null_str.as_bytes()),
    }
}

/// Write one text-format cell into `out`, byte-identical to
/// `cell_text_rs_precision` + `escape_text_value` but with no per-cell
/// `String` allocation for numbers and timestamps.
pub(super) fn write_text_cell_bytes(
    out: &mut Vec<u8>,
    spec: &CopySpec,
    col: &crate::ResultColumn,
    i: usize,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) {
    use crate::ResultColumn as RC;
    use std::fmt::Write as _;
    let delim = spec.delimiter.chars().next().unwrap_or('\t');
    let null = |out: &mut Vec<u8>| out.extend_from_slice(spec.null_str.as_bytes());
    match col {
        RC::Bool(v) => match v.get(i) {
            Some(Some(b)) => out.extend_from_slice(if *b { b"t" } else { b"f" }),
            _ => null(out),
        },
        RC::Short(v) => write_null_or_i64(out, spec, v.get(i).and_then(|o| o.map(i64::from))),
        RC::Int(v) => write_null_or_i64(out, spec, v.get(i).and_then(|o| o.map(i64::from))),
        RC::Long(v) => write_null_or_i64(out, spec, v.get(i).copied().flatten()),
        RC::Real(v) => match v.get(i).copied().flatten() {
            Some(x) => {
                let mut w = BytesWriter(out);
                let _ = crate::sql::value::write_real(x, &mut w);
            }
            None => null(out),
        },
        RC::Float(v) => match v.get(i).copied().flatten() {
            // `Value::to_text` maps a NaN float to NULL; keep that exact
            // behaviour (the reference `cell_text_rs_precision` routes
            // f64 through `to_text`), unlike `format_float` which spells
            // NaN out. `real` (f32) is special-cased there and does print
            // "NaN", so the Real arm above stays as-is.
            Some(x) if x.is_nan() => null(out),
            Some(x) => {
                let mut w = BytesWriter(out);
                let _ = crate::sql::value::write_float(x, &mut w);
            }
            None => null(out),
        },
        RC::Timestamp(v) => match v.get(i).copied().flatten() {
            Some(ns) => {
                let mut w = BytesWriter(out);
                let _ = crate::sql::value::write_timestamp_ns_precision(ns, digits, &mut w);
            }
            None => null(out),
        },
        RC::Date(v) => match v.get(i).copied().flatten() {
            Some(ns) => {
                let mut w = BytesWriter(out);
                let _ = write!(w, "{}", crate::sql::value::format_date_ns(ns));
            }
            None => null(out),
        },
        RC::Text(_) | RC::Symbol { .. } => match col.as_text_at(i) {
            Some(Some(s)) => escape_text_bytes(out, s, delim),
            _ => null(out),
        },
        // Rare kinds (NUMERIC/UUID) keep the original allocating route;
        // they are formatted identically and never appear in the hot
        // bulk-export shapes.
        _ => match cell_text_rs_precision(col, i, digits, interval_style) {
            Some(text) => {
                let text: &str = &text;
                escape_text_bytes(out, text, delim);
            }
            None => null(out),
        },
    }
}
