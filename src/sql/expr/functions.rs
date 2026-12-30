use super::*;

/// Apply a scalar function to scalar arguments (shared by vector loops
/// and grouped evaluation). `now_ns` is the query's `now()` timestamp.
pub fn apply_function_scalar(
    name: &str,
    args: &[ScalarRef<'_>],
    arg_tys: &[SqlType],
    ty: SqlType,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<Value> {
    match name {
        "now" => Ok(Value::Timestamp(now_ns)),
        // `ARRAY[...]` constructor (planned under this synthetic
        // name): elements are cast to the array's element type and
        // rendered as a PostgreSQL array literal.
        "__array_elem" => {
            // Runtime element access for catalog array/vector columns
            // 1-based index, NULL when out of range or the
            // index/array is NULL. Vector columns like int2vector/oidvector
            // are stored space-separated (`1 2`); true arrays use braces.
            let root_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            let idx_arg = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if root_arg.is_null() || idx_arg.is_null() {
                return Ok(Value::Null);
            }
            let idx = match scalar_as_i64(idx_arg) {
                Some(i) if i >= 1 => i,
                _ => return Ok(Value::Null),
            };
            let Some(text) = scalar_to_text_string(root_arg, dict) else {
                return Ok(Value::Null);
            };
            let trimmed = text.trim();
            let elems: Vec<Option<String>> = if trimmed.starts_with('{') {
                parse_pg_array_literal(trimmed)?
            } else {
                trimmed
                    .split_whitespace()
                    .map(|tok| Some(tok.to_string()))
                    .collect()
            };
            match elems.get((idx - 1) as usize) {
                Some(Some(s)) => match s.trim().parse::<i64>() {
                    Ok(v) => Ok(Value::Long(v)),
                    Err(_) => Ok(Value::Text(s.clone())),
                },
                _ => Ok(Value::Null),
            }
        }
        "__expandarray_record" => {
            // pgjdbc's bare `_pg_expandarray(key)` projection:
            // render the `(value, ordinality)` record from the two joined
            // catalog columns.
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            let n = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let xs = scalar_to_text_string(x, dict).unwrap_or_default();
            let ns = scalar_to_text_string(n, dict).unwrap_or_default();
            Ok(Value::Text(format!("({xs},{ns})")))
        }
        "__array_ctor" => {
            let elem_ty = match ty {
                SqlType::Array(oid) => SqlType::from_array_oid(oid)
                    .ok_or_else(|| Error::Unsupported(format!("array OID {oid} unsupported")))?,
                _ => SqlType::Text,
            };
            // Multi-dimensional constructor (`ARRAY[[1,2],[3,4]]`):
            // inner ARRAY elements are spliced as sublists instead of
            // being quoted as scalar element texts.
            if arg_tys.iter().any(|t| matches!(t, SqlType::Array(_))) {
                let mut children: Vec<super::super::array_value::Node> =
                    Vec::with_capacity(args.len());
                for (i, a) in args.iter().enumerate() {
                    let src = arg_tys.get(i).copied().unwrap_or(SqlType::Null);
                    if a.is_null() {
                        children.push(super::super::array_value::Node::Leaf(None));
                    } else if matches!(src, SqlType::Array(_)) {
                        let text = scalar_to_text_string(*a, dict).ok_or_else(|| {
                            Error::TypeError("invalid array literal: null".to_string())
                        })?;
                        children.push(super::super::array_value::require_nested(
                            &text,
                            "__array_ctor",
                        )?);
                    } else {
                        children.push(super::super::array_value::Node::Leaf(Some(
                            format_array_element_text(*a, src, elem_ty, dict)?,
                        )));
                    }
                }
                let mut slice_shape: Option<Vec<usize>> = None;
                for child in &children {
                    match child {
                        super::super::array_value::Node::List(_) => {
                            let shape = super::super::array_value::uniform_shape(child)
                                .ok_or_else(|| {
                                    Error::TypeError(
                                        "multidimensional arrays must have matching dimensions"
                                            .to_string(),
                                    )
                                })?;
                            match &slice_shape {
                                None => slice_shape = Some(shape),
                                Some(prev) if *prev == shape => {}
                                Some(_) => {
                                    return Err(Error::TypeError(
                                        "multidimensional arrays must have matching dimensions"
                                            .to_string(),
                                    ));
                                }
                            }
                        }
                        super::super::array_value::Node::Leaf(Some(_)) => {
                            if slice_shape.is_some() {
                                return Err(Error::TypeError(
                                    "multidimensional arrays must have matching dimensions"
                                        .to_string(),
                                ));
                            }
                        }
                        super::super::array_value::Node::Leaf(None) => {}
                    }
                }
                // A scalar element before any slice was collected
                // above is only an error if a slice appears later.
                if children
                    .iter()
                    .any(|c| matches!(c, super::super::array_value::Node::List(_)))
                    && children
                        .iter()
                        .any(|c| matches!(c, super::super::array_value::Node::Leaf(Some(_))))
                {
                    return Err(Error::TypeError(
                        "multidimensional arrays must have matching dimensions".to_string(),
                    ));
                }
                return Ok(Value::Text(super::super::array_value::format_nested(
                    &super::super::array_value::Node::List(children),
                )));
            }
            let mut rendered: Vec<Option<String>> = Vec::with_capacity(args.len());
            for (i, a) in args.iter().enumerate() {
                if a.is_null() {
                    rendered.push(None);
                } else {
                    let src = arg_tys.get(i).copied().unwrap_or(SqlType::Null);
                    rendered.push(Some(format_array_element_text(*a, src, elem_ty, dict)?));
                }
            }
            Ok(Value::Text(format_pg_array_literal(&rendered).ok_or_else(
                || Error::TypeError("cannot render array literal".into()),
            )?))
        }
        // PostgreSQL client-introspection helpers. They are additive
        // match arms: no existing function evaluation is changed.
        "chr" => match args.first().copied().unwrap_or(ScalarRef::Null) {
            ScalarRef::Null => Ok(Value::Null),
            s => {
                let n = scalar_as_i64(s).ok_or_else(|| {
                    Error::TypeError(format!("chr requires an integer, got {}", scalar_kind(s)))
                })?;
                if n == 0 {
                    return Err(Error::TypeError("chr(0) is not permitted".into()));
                }
                let code = u32::try_from(n)
                    .ok()
                    .and_then(char::from_u32)
                    .ok_or_else(|| Error::TypeError(format!("chr({n}) is out of range")))?;
                Ok(Value::Text(code.to_string()))
            }
        },
        "ascii" => match args.first().copied().unwrap_or(ScalarRef::Null) {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Text(t) => Ok(Value::Long(t.chars().next().map_or(0, |c| c as u64 as i64))),
            ScalarRef::Symbol(idx) => Ok(Value::Long(
                dict.get(idx)
                    .and_then(|t| t.chars().next())
                    .map_or(0, |c| c as u64 as i64),
            )),
            other => Err(Error::TypeError(format!(
                "ascii requires text, got {}",
                scalar_kind(other)
            ))),
        },
        "pg_typeof" => {
            // Report the PostgreSQL spelling of the argument's runtime
            // kind. Integer literals are i64 in this engine, hence
            // `bigint` (truthful for the value actually stored). DATE
            // values share their i64 storage with TIMESTAMP, so the
            // runtime kind cannot tell them apart: use the planned type
            // for that case (make_date and ::date must report `date`).
            if matches!(arg_tys.first().copied(), Some(SqlType::Date)) {
                return Ok(Value::Text("date".to_string()));
            }
            let name = match args.first().copied().unwrap_or(ScalarRef::Null) {
                ScalarRef::Null => "unknown",
                ScalarRef::Bool(_) => "boolean",
                ScalarRef::Long(_) => "bigint",
                ScalarRef::Float(_) => "double precision",
                ScalarRef::Timestamp(_) => "timestamp without time zone",
                ScalarRef::Interval(_) => "interval",
                ScalarRef::Text(_) | ScalarRef::Symbol(_) => "text",
                ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_) => {
                    "numeric"
                }
                ScalarRef::Uuid(_) => "uuid",
            };
            Ok(Value::Text(name.to_string()))
        }
        "pg_is_in_recovery" => Ok(Value::Bool(crate::sql::pg_funcs::in_recovery())),
        "txid_current" | "pg_current_xact_id" => {
            Ok(Value::Long(crate::sql::pg_funcs::next_xact_id()))
        }
        "pg_postmaster_start_time" => {
            Ok(Value::Timestamp(crate::sql::pg_funcs::postmaster_start_ns()))
        }
        "gen_random_uuid" | "gen_random_guid" => crate::uuid::Uuid::gen_random().map(Value::Uuid),
        "abs" => match args.first().copied().unwrap_or(ScalarRef::Null) {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Long(v) => {
                // PG abs() at the argument width: abs(int2/int4 min)
                // is out of range at that width (22003).
                match arg_tys.first().copied() {
                    Some(SqlType::Short) if v == i64::from(i16::MIN) => {
                        return Err(Error::Overflow("smallint out of range".into()))
                    }
                    Some(SqlType::Int) if v == i64::from(i32::MIN) => {
                        return Err(Error::Overflow("integer out of range".into()))
                    }
                    _ => {}
                }
                v.checked_abs()
                    .map(Value::Long)
                    .ok_or_else(|| overflow_err("abs of the minimum long overflowed"))
            }
            ScalarRef::Float(f) => Ok(float_value(f.abs())),
            // N5: decimal literals arrive as `ScalarRef::Decimal`; PG's
            // `abs(numeric)` returns numeric, so keep the exact value.
            s if scalar_is_decimal_family(s) => {
                Ok(Value::Numeric(scalar_decimal_required(s)?.abs()))
            }
            other => Err(Error::TypeError(format!(
                "abs requires a numeric argument, got {}",
                scalar_kind(other)
            ))),
        },
        "round" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let digits = match args.get(1).copied().unwrap_or(ScalarRef::Null) {
                ScalarRef::Null => {
                    if args.len() > 1 {
                        return Ok(Value::Null);
                    }
                    0i64
                }
                ScalarRef::Long(d) => d,
                _ => return Err(Error::TypeError("round digits must be a long".into())),
            };
            if matches!(ty, SqlType::Float | SqlType::Real) {
                let xf = scalar_as_f64(x)
                    .ok_or_else(|| Error::TypeError("round requires a numeric argument".into()))?;
                let d = digits.clamp(-30, 30) as i32;
                let factor = 10f64.powi(d);
                // PostgreSQL `round(float8)` uses `rint` (ties to
                // even), matching the float->int cast rule in
                // `float_to_i64_round`; the long path below keeps
                // ties-away-from-zero like PG `round(numeric,...)`.
                Ok(float_value((xf * factor).round_ties_even() / factor))
            } else if matches!(ty, SqlType::Numeric(_)) || scalar_is_decimal_family(x) {
                // PG `round(numeric[, s])` rounds half away from zero.
                let d = scalar_decimal_required(x)?;
                let scale = digits.clamp(-1000, 1000) as i32;
                Ok(Value::Numeric(d.round(scale)))
            } else {
                let xi = scalar_as_i64(x)
                    .ok_or_else(|| Error::TypeError("round requires a long argument".into()))?;
                if digits >= 0 {
                    Ok(Value::Long(xi))
                } else {
                    let xf = xi as f64;
                    let d = digits.clamp(-30, 0) as i32;
                    let factor = 10f64.powi(d);
                    Ok(Value::Long(float_to_i64_trunc(
                        (xf * factor).round() / factor,
                    )?))
                }
            }
        }
        "floor" | "ceil" | "ceiling" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            if matches!(ty, SqlType::Float | SqlType::Real) {
                let xf = scalar_as_f64(x).ok_or_else(|| {
                    Error::TypeError("floor/ceil require a numeric argument".into())
                })?;
                Ok(float_value(if name == "floor" {
                    xf.floor()
                } else {
                    xf.ceil()
                }))
            } else if matches!(ty, SqlType::Numeric(_)) || scalar_is_decimal_family(x) {
                // PG `floor(numeric)`/`ceil(numeric)` return numeric.
                // Truncating toward zero then adjust by one for the
                // non-integral negative case (toward -inf / +inf).
                let d = scalar_decimal_required(x)?;
                let t = d.trunc(0);
                let inexact = d != t;
                let one = Decimal::from_i64(1);
                let r = if name == "floor" {
                    if d.is_negative() && inexact {
                        t.sub(&one)?
                    } else {
                        t
                    }
                } else if !d.is_negative() && inexact {
                    t.add(&one)?
                } else {
                    t
                };
                Ok(Value::Numeric(r))
            } else {
                match scalar_as_i64(x) {
                    Some(v) => Ok(Value::Long(v)),
                    None => Err(Error::TypeError(
                        "floor/ceil require a numeric argument".into(),
                    )),
                }
            }
        }
        "sqrt" | "ln" | "exp" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let xf = scalar_as_f64(x)
                .ok_or_else(|| Error::TypeError("expected a numeric argument".into()))?;
            // PostgreSQL domain errors (2201F/2201E); NaN inputs
            // propagate NaN (comparisons are false), ±Inf follows
            // the C library (ln(-Inf) is negative -> error).
            match name {
                "sqrt" => {
                    if xf < 0.0 {
                        return Err(Error::FloatDomain(
                            "cannot take square root of a negative number".into(),
                        ));
                    }
                    Ok(float_value(xf.sqrt()))
                }
                "ln" => {
                    if xf < 0.0 {
                        return Err(Error::FloatDomain(
                            "cannot take logarithm of a negative number".into(),
                        ));
                    }
                    if xf == 0.0 {
                        return Err(Error::FloatDomain("cannot take logarithm of zero".into()));
                    }
                    Ok(float_value(xf.ln()))
                }
                _ => {
                    let out = xf.exp();
                    if out.is_infinite() && xf.is_finite() {
                        return Err(Error::Overflow("value out of range: overflow".into()));
                    }
                    if out == 0.0 && xf.is_finite() && xf < 0.0 {
                        return Err(Error::Overflow("value out of range: underflow".into()));
                    }
                    Ok(float_value(out))
                }
            }
        }
        "power" => {
            let a = args.first().copied().unwrap_or(ScalarRef::Null);
            let b = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if a.is_null() || b.is_null() {
                return Ok(Value::Null);
            }
            let xf = scalar_as_f64(a)
                .ok_or_else(|| Error::TypeError("power requires numeric arguments".into()))?;
            let yf = scalar_as_f64(b)
                .ok_or_else(|| Error::TypeError("power requires numeric arguments".into()))?;
            // PostgreSQL `dpow` domain checks (2201F), then range
            // checks on the result (22003 overflow/underflow).
            // `x^0 = 1` for every x (incl. NaN/±Inf) falls out of
            // the checks below: y == 0 is neither < 0 nor
            // non-integral.
            if xf == 0.0 && yf < 0.0 {
                return Err(Error::FloatDomain(
                    "zero raised to a negative power is undefined".into(),
                ));
            }
            if xf < 0.0 && yf.is_finite() && yf.fract() != 0.0 {
                return Err(Error::FloatDomain(
                    "a negative number raised to a non-integer power yields a complex result"
                        .into(),
                ));
            }
            let out = xf.powf(yf);
            if out.is_infinite() && xf.is_finite() && yf.is_finite() && xf != 0.0 {
                return Err(Error::Overflow("value out of range: overflow".into()));
            }
            if out == 0.0 && xf.is_finite() && yf.is_finite() && xf != 0.0 {
                return Err(Error::Overflow("value out of range: underflow".into()));
            }
            Ok(float_value(out))
        }
        "coalesce" | "ifnull" => {
            for arg in args {
                if !arg.is_null() {
                    return cast_scalar(*arg, ty, dict);
                }
            }
            Ok(Value::Null)
        }
        "nullif" => {
            let a = args.first().copied().unwrap_or(ScalarRef::Null);
            let b = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if a.is_null() {
                return Ok(Value::Null);
            }
            if !b.is_null() {
                if let Ok(Some(Ordering::Equal)) = compare_scalars(a, b, dict) {
                    return Ok(Value::Null);
                }
            }
            cast_scalar(a, ty, dict)
        }
        "lower" | "upper" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_text_cow(x, dict) {
                None => Ok(Value::Null),
                Some(text) => Ok(Value::Text(if name == "lower" {
                    text.to_lowercase()
                } else {
                    text.to_uppercase()
                })),
            }
        }
        "initcap" => {
            // PG (C locale): a "word" is a run of ASCII alphanumerics;
            // its first character is upper-cased and the rest
            // lower-cased. Every other character (including non-ASCII)
            // passes through unchanged and ends the word (M9).
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_text_cow(x, dict) {
                None => Ok(Value::Null),
                Some(text) => {
                    let mut out = String::with_capacity(text.len());
                    let mut in_word = false;
                    for c in text.chars() {
                        if c.is_ascii_alphanumeric() {
                            out.push(if in_word {
                                c.to_ascii_lowercase()
                            } else {
                                c.to_ascii_uppercase()
                            });
                            in_word = true;
                        } else {
                            out.push(c);
                            in_word = false;
                        }
                    }
                    Ok(Value::Text(out))
                }
            }
        }
        "length" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_text_cow(x, dict) {
                None => Ok(Value::Null),
                Some(text) => Ok(Value::Long(text.chars().count() as i64)),
            }
        }
        "concat" => {
            let mut out = String::new();
            for arg in args {
                if let Some(s) = scalar_to_text_string(*arg, dict) {
                    out.push_str(&s);
                }
            }
            Ok(Value::Text(out))
        }
        "concat_ws" => {
            // First arg is the separator (NULL -> NULL); NULL components
            // are skipped, as in PostgreSQL.
            let sep = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(sep, dict) {
                None => Ok(Value::Null),
                Some(d) => {
                    let parts: Vec<String> = args
                        .iter()
                        .skip(1)
                        .filter_map(|a| scalar_to_text_string(*a, dict))
                        .collect();
                    Ok(Value::Text(parts.join(&d)))
                }
            }
        }
        "format" => {
            // Numeric specifiers must fail like an ordinary cast rather
            // than silently emitting an empty string or zero.
            fn bad_format_number(v: ScalarRef<'_>, dict: &SymSnapshot, ty: &str) -> Error {
                let t = scalar_to_text_string(v, dict).unwrap_or_default();
                Error::TypeError(format!("invalid {ty} literal: {t:?}"))
            }
            let fmt = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(fmt, dict) {
                None => Ok(Value::Null),
                Some(f) => {
                    let mut out = String::new();
                    let mut argi = 1usize;
                    let mut chars = f.chars().peekable();
                    while let Some(c) = chars.next() {
                        if c != '%' {
                            out.push(c);
                            continue;
                        }
                        match chars.next() {
                            Some('%') => out.push('%'),
                            Some('.') => {
                                // Precision form `%.Nf` (and `%.Ns`).
                                let mut prec = String::new();
                                while let Some(d) = chars.peek() {
                                    if d.is_ascii_digit() {
                                        prec.push(*d);
                                        chars.next();
                                    } else {
                                        break;
                                    }
                                }
                                let kind = chars.next();
                                let a = args.get(argi).copied().unwrap_or(ScalarRef::Null);
                                argi += 1;
                                let p = prec.parse::<usize>().unwrap_or(6).min(100);
                                match (kind, a) {
                                    (Some('f'), ScalarRef::Null) => out.push_str("NULL"),
                                    (Some('f'), v) => {
                                        let f = scalar_as_f64(v)
                                            .ok_or_else(|| bad_format_number(v, dict, "double"))?;
                                        out.push_str(&format!("{f:.p$}"));
                                    }
                                    (Some('d'), ScalarRef::Null) => out.push_str("NULL"),
                                    (Some('d'), v) => {
                                        let n = scalar_as_i64(v)
                                            .ok_or_else(|| bad_format_number(v, dict, "long"))?;
                                        out.push_str(&n.to_string());
                                    }
                                    (Some('s' | 'I' | 'L'), v) => {
                                        let s = scalar_to_text_string(v, dict).unwrap_or_default();
                                        let s: String = s.chars().take(p).collect();
                                        out.push_str(&s);
                                    }
                                    (other, _) => {
                                        return Err(Error::Unsupported(format!(
                                            "format() specifier %.{prec}{other:?}"
                                        )))
                                    }
                                }
                            }
                            Some(kind @ ('s' | 'I' | 'L' | 'd' | 'f')) => {
                                let a = args.get(argi).copied().unwrap_or(ScalarRef::Null);
                                argi += 1;
                                if kind == 'd' || kind == 'f' {
                                    // PostgreSQL %d / %f format numeric
                                    // arguments; %f uses six decimals.
                                    if a.is_null() {
                                        out.push_str("NULL");
                                    } else if kind == 'd' {
                                        match scalar_as_i64(a) {
                                            Some(n) => out.push_str(&n.to_string()),
                                            None => match scalar_as_f64(a) {
                                                Some(f) => out.push_str(&(f as i64).to_string()),
                                                None => {
                                                    return Err(bad_format_number(a, dict, "long"))
                                                }
                                            },
                                        }
                                    } else {
                                        match scalar_as_f64(a) {
                                            Some(f) => out.push_str(&format!("{f:.6}")),
                                            None => {
                                                return Err(bad_format_number(a, dict, "double"))
                                            }
                                        }
                                    }
                                    continue;
                                }
                                let s = scalar_to_text_string(a, dict);
                                match kind {
                                    's' => out.push_str(&s.unwrap_or_default()),
                                    'I' => {
                                        // PostgreSQL: NULL cannot be
                                        // formatted as an identifier
                                        // (quote_ident(NULL) is NULL,
                                        // but format %I errors).
                                        if a.is_null() {
                                            return Err(Error::TypeError(
                                                "null values cannot be formatted as an SQL identifier"
                                                    .to_string(),
                                            ));
                                        }
                                        let s = s.unwrap_or_default();
                                        out.push_str(&pg_quote_ident(&s));
                                    }
                                    _ => match s {
                                        None => out.push_str("NULL"),
                                        Some(s) => {
                                            out.push_str(&format!("'{}'", s.replace('\'', "''")))
                                        }
                                    },
                                }
                            }
                            other => {
                                return Err(Error::Unsupported(format!(
                                "format() specifier %{other:?} (width/position forms unsupported)"
                            )))
                            }
                        }
                    }
                    Ok(Value::Text(out))
                }
            }
        }
        "date_trunc" => {
            let unit = args.first().copied().unwrap_or(ScalarRef::Null);
            let ts = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if unit.is_null() || ts.is_null() {
                return Ok(Value::Null);
            }
            let unit_text = scalar_to_text_string(unit, dict).unwrap_or_default();
            if let ScalarRef::Interval(iv) = ts {
                return Ok(Value::Interval(tz::date_trunc_interval(&unit_text, iv)?));
            }
            if ty == SqlType::TimestampTz {
                let zone = match args.get(2).copied() {
                    Some(z) if !z.is_null() => {
                        let name = scalar_to_text_string(z, dict).unwrap_or_default();
                        tz::parse_zone_explicit(&name)?
                    }
                    _ => tz::current_zone(),
                };
                // Instant per argument type (#638 class): untyped
                // text parses as timestamptz; a DATE converts at
                // session midnight; a plain timestamp in the
                // 3-argument form reads in the named zone; a typed
                // timestamptz already is the instant.
                let raw = scalar_to_timestamp(ts)?.unwrap_or(0);
                let ns = match ts {
                    ScalarRef::Text(t) => parse_timestamptz_ns(t, tz::current_zone())?,
                    _ => match arg_tys.get(1).copied() {
                        Some(SqlType::Date) => tz::current_zone().wall_to_utc(raw),
                        Some(SqlType::Timestamp) => zone.wall_to_utc(raw),
                        _ => raw,
                    },
                };
                Ok(Value::TimestampTz(tz::date_trunc_in_zone(
                    &unit_text, ns, &zone,
                )?))
            } else if args.len() > 2 && !args[2].is_null() {
                // Unreachable for typed arguments since the planner
                // resolution above (kept for safety): an unrecognized
                // zone is an error (22023), as in PostgreSQL, not
                // silently ignored.
                let name = scalar_to_text_string(args[2], dict).unwrap_or_default();
                tz::parse_zone_explicit(&name)?;
                let ns = scalar_to_timestamp(ts)?.unwrap_or(0);
                Ok(Value::Timestamp(date_trunc_ns(&unit_text, ns)?))
            } else {
                let ns = scalar_to_timestamp(ts)?.unwrap_or(0);
                Ok(Value::Timestamp(date_trunc_ns(&unit_text, ns)?))
            }
        }
        "age" => {
            let a = args.first().copied().unwrap_or(ScalarRef::Null);
            let b = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if a.is_null() || b.is_null() {
                return Ok(Value::Null);
            }
            if let (ScalarRef::Interval(ia), ScalarRef::Interval(ib)) = (a, b) {
                // age(interval, interval): symbolic component
                // difference, justified like PostgreSQL.
                let diff = PgInterval {
                    months: ia.months - ib.months,
                    days: ia.days - ib.days,
                    ns: ia.ns - ib.ns,
                };
                return Ok(Value::Interval(tz::justify_interval(diff)));
            }
            let a_ty = arg_tys.first().copied().unwrap_or(SqlType::Null);
            let b_ty = arg_tys.get(1).copied().unwrap_or(SqlType::Null);
            // PostgreSQL overload resolution (#628, #638): the
            // timestamptz overload wins unless a typed plain
            // `timestamp` argument is present (DATE/untyped/typed
            // timestamptz pairs resolve to timestamptz).
            let tstz_mode = a_ty == SqlType::TimestampTz
                || b_ty == SqlType::TimestampTz
                || (a_ty != SqlType::Timestamp && b_ty != SqlType::Timestamp);
            let zone = tz::current_zone();
            // Session-zone wall reading per argument type: typed
            // timestamptz and (in tstz mode) untyped text are
            // instants converted to the session wall; typed
            // timestamp/date values already ARE wall readings.
            let wall_arg = |s: ScalarRef<'_>, ty: SqlType| -> Result<i64> {
                match s {
                    ScalarRef::Text(t) if tstz_mode => {
                        Ok(zone.utc_to_wall(parse_timestamptz_ns(t, zone.clone())?))
                    }
                    _ => {
                        let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                        Ok(if tstz_mode && ty == SqlType::TimestampTz {
                            zone.utc_to_wall(ns)
                        } else {
                            ns
                        })
                    }
                }
            };
            Ok(Value::Interval(tz::age_interval(
                wall_arg(a, a_ty)?,
                wall_arg(b, b_ty)?,
            )))
        }
        "timezone" | "__at_time_zone" => {
            let zone_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            let ts = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if zone_arg.is_null() || ts.is_null() {
                return Ok(Value::Null);
            }
            // Borrowed text view + cached parse: this arm
            // runs per row; `parse_zone` itself caches by name.
            let zone_name = scalar_text_cow(zone_arg, dict).unwrap_or_default();
            let zone = tz::parse_zone_explicit(&zone_name)?;
            // A Text input reaching the plain-timestamp result was
            // resolved as timestamptz by the planner (untyped
            // literal): its offset converts to the instant (#627).
            // A DATE input likewise resolved as timestamptz: its
            // midnight wall reading converts from the session zone
            // (#638 class).
            let ns = match ts {
                ScalarRef::Text(t) if ty == SqlType::Timestamp => {
                    parse_timestamptz_ns(t, tz::current_zone())?
                }
                _ => {
                    let raw = scalar_to_timestamp(ts)?.unwrap_or(0);
                    if ty == SqlType::Timestamp && matches!(arg_tys.get(1), Some(SqlType::Date)) {
                        tz::current_zone().wall_to_utc(raw)
                    } else {
                        raw
                    }
                }
            };
            Ok(match ty {
                // plain timestamp -> timestamptz: read wall in zone.
                SqlType::TimestampTz => Value::TimestampTz(zone.wall_to_utc(ns)),
                // timestamptz -> plain timestamp: wall reading.
                SqlType::Timestamp => Value::Timestamp(zone.utc_to_wall(ns)),
                SqlType::Time => Value::Time(ns.rem_euclid(NS_PER_DAY)),
                _ => Value::Timestamp(zone.utc_to_wall(ns)),
            })
        }
        "justify_days" | "justify_hours" | "justify_minutes" | "justify_interval" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let iv = match x {
                ScalarRef::Interval(iv) => iv,
                ScalarRef::Long(ns) => PgInterval {
                    months: 0,
                    days: 0,
                    ns,
                },
                other => {
                    return Err(Error::TypeError(format!(
                        "{name} requires an interval argument, got {}",
                        scalar_kind(other)
                    )))
                }
            };
            Ok(Value::Interval(match name {
                "justify_days" => tz::justify_days(iv),
                "justify_hours" => tz::justify_hours(iv),
                "justify_minutes" => tz::justify_minutes(iv),
                _ => tz::justify_interval(iv),
            }))
        }
        "extract" => {
            let field = args.first().copied().unwrap_or(ScalarRef::Null);
            let ts = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if field.is_null() || ts.is_null() {
                return Ok(Value::Null);
            }
            let field_text = scalar_to_text_string(field, dict).unwrap_or_default();
            // Reject field×type combinations PostgreSQL rejects.
            super::super::value::validate_extract_unit(
                &field_text,
                arg_tys.get(1).copied().unwrap_or(SqlType::Null),
                false,
            )?;
            // EXTRACT returns `numeric` in PostgreSQL 14+ (the
            // planned type is Numeric; values must match it).
            if let ScalarRef::Interval(iv) = ts {
                if let Some(f) = tz::extract_interval_float(&field_text, iv) {
                    return Ok(extract_value_from_f64(&field_text, f));
                }
                return tz::extract_interval_int(&field_text, iv)
                    .map(|v| Value::Numeric(Decimal::from_i64(v)))
                    .ok_or_else(|| {
                        Error::Unsupported(format!(
                            "extract part {field_text:?} is not supported for interval"
                        ))
                    });
            }
            let ns = scalar_to_timestamp(ts)?.unwrap_or(0);
            // TIMESTAMPTZ fields (except `epoch`) read the session-zone
            // wall clock, as in PostgreSQL.
            let is_tstz = matches!(arg_tys.get(1).copied(), Some(SqlType::TimestampTz));
            let float_ns = if is_tstz && !field_text.trim().eq_ignore_ascii_case("epoch") {
                tz::current_zone().utc_to_wall(ns)
            } else {
                ns
            };
            if field_text.trim().eq_ignore_ascii_case("julian") {
                let date_only = matches!(arg_tys.get(1).copied(), Some(SqlType::Date));
                Ok(Value::Numeric(super::super::value::pg_julian_numeric(
                    float_ns, date_only,
                )))
            } else if let Some(f) = extract_float_field(&field_text, float_ns) {
                Ok(extract_value_from_f64(&field_text, f))
            } else if is_tstz {
                // Covers timezone* and the calendar int fields in
                // the session zone (also via const folding).
                Ok(Value::Numeric(Decimal::from_i64(tz::extract_from_instant(
                    &field_text,
                    ns,
                    &tz::current_zone(),
                )?)))
            } else if matches!(
                field_text.trim().to_ascii_lowercase().as_str(),
                "timezone"
                    | "timezone_hour"
                    | "timezone_hours"
                    | "timezone_minute"
                    | "timezone_minutes"
            ) {
                // `extract(timezone_hour FROM tstz)` reaching the
                // scalar path (date_part-style calls and const
                // folding): answer in the session zone, as `numeric`
                // (PostgreSQL 14+).
                Ok(Value::Numeric(Decimal::from_i64(tz::extract_from_instant(
                    &field_text,
                    ns,
                    &tz::current_zone(),
                )?)))
            } else {
                Ok(Value::Numeric(Decimal::from_i64(extract_int_field(
                    &field_text,
                    ns,
                )?)))
            }
        }
        "date_part" => {
            let field = args.first().copied().unwrap_or(ScalarRef::Null);
            let ts = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if field.is_null() || ts.is_null() {
                return Ok(Value::Null);
            }
            let field_text = scalar_to_text_string(field, dict).unwrap_or_default();
            super::super::value::validate_extract_unit(
                &field_text,
                arg_tys.get(1).copied().unwrap_or(SqlType::Null),
                true,
            )?;
            if let ScalarRef::Interval(iv) = ts {
                if let Some(f) = tz::extract_interval_float(&field_text, iv) {
                    return Ok(float_value(f));
                }
                let part = tz::extract_interval_int(&field_text, iv).ok_or_else(|| {
                    Error::Unsupported(format!(
                        "extract part {field_text:?} is not supported for interval"
                    ))
                })?;
                return Ok(if ty == SqlType::Float {
                    float_value(part as f64)
                } else {
                    Value::Long(part)
                });
            }
            let ns = scalar_to_timestamp(ts)?.unwrap_or(0);
            let is_tstz = matches!(arg_tys.get(1).copied(), Some(SqlType::TimestampTz));
            let float_ns = if is_tstz && !field_text.trim().eq_ignore_ascii_case("epoch") {
                tz::current_zone().utc_to_wall(ns)
            } else {
                ns
            };
            if let Some(f) = extract_float_field(&field_text, float_ns) {
                Ok(float_value(f))
            } else {
                let part = if is_tstz
                    || matches!(
                        field_text.trim().to_ascii_lowercase().as_str(),
                        "timezone"
                            | "timezone_hour"
                            | "timezone_hours"
                            | "timezone_minute"
                            | "timezone_minutes"
                    ) {
                    tz::extract_from_instant(&field_text, ns, &tz::current_zone())?
                } else {
                    extract_int_field(&field_text, ns)?
                };
                if ty == SqlType::Float {
                    Ok(float_value(part as f64))
                } else {
                    Ok(Value::Long(part))
                }
            }
        }
        "to_timestamp" => {
            if args.len() == 2 {
                // The (text, format) form lives with the other format
                // functions in scalar_extra; the numeric epoch form below
                // keeps its original behaviour.
                return Ok(
                    apply_extra("to_timestamp", args, arg_tys, ty, dict, now_ns)?
                        .unwrap_or(Value::Null),
                );
            }
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let secs = scalar_as_f64(x).ok_or_else(|| {
                Error::TypeError("to_timestamp requires a numeric argument".into())
            })?;
            if !secs.is_finite() {
                return Ok(Value::Null);
            }
            let ns_f = secs * 1_000_000_000.0;
            // i64::MAX as f64 is 2^63 and i64::MIN as f64 is -2^63
            // (the TIMESTAMP NULL sentinel), so both ends are exclusive.
            if ns_f >= i64::MAX as f64 || ns_f <= i64::MIN as f64 {
                return Err(Error::Overflow(format!(
                    "to_timestamp({secs}) is out of timestamp range"
                )));
            }
            Ok(Value::TimestampTz(ns_f as i64))
        }
        "regex_match" | "regex_match_ci" | "regex_not_match" | "regex_not_match_ci" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let pattern = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if text.is_null() || pattern.is_null() {
                // PG: NULL ~ pattern => NULL, but boolean contexts treat
                // that as false via three-valued logic.
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let pat_str = scalar_to_text_string(pattern, dict).unwrap_or_default();
            let ci = name.ends_with("_ci");
            let matched = regex_is_match(&pat_str, ci, &text_str)?;
            let neg = name.starts_with("regex_not");
            Ok(Value::Bool(matched != neg))
        }
        "format_type" => {
            let oid_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            if oid_arg.is_null() {
                return Ok(Value::Null);
            }
            let oid = scalar_as_i64(oid_arg).unwrap_or(0);
            let typmod = args.get(1).copied().and_then(scalar_as_i64).unwrap_or(-1);
            Ok(Value::Text(format_type_with_typmod(oid, typmod)))
        }
        "to_regtype" => {
            // PostgreSQL `to_regtype(name)` returns NULL for an unknown name
            // (unlike the `::regtype` cast, which errors). Client introspection
            // (psycopg/SQLAlchemy) calls this before issuing its type query.
            let name_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(name_arg, dict) {
                None => Ok(Value::Null),
                Some(s) => Ok(type_name_to_oid(&s).map(Value::Long).unwrap_or(Value::Null)),
            }
        }
        "pg_encoding_to_char" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let _v = scalar_as_i64(x).unwrap_or(0);
            Ok(Value::Text("UTF8".into()))
        }
        "pg_tablespace_location" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let oid = scalar_as_i64(x).unwrap_or(0);
            Ok(Value::Text(format!("base/{oid}")))
        }
        "getdatabaseencoding" => Ok(Value::Text("UTF8".into())),
        "pg_char_to_encoding" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let enc = scalar_to_text_string(x, dict).unwrap_or_default();
            // PG encoding ids: UTF8 = 6 (the only encoding we serve).
            Ok(Value::Long(if enc.eq_ignore_ascii_case("UTF8") {
                6
            } else {
                -1
            }))
        }
        "pg_database_size"
        | "pg_total_relation_size"
        | "pg_relation_size"
        | "pg_table_size"
        | "pg_indexes_size"
        | "pg_tablespace_size" => Ok(Value::Long(8192)),
        "pg_size_pretty" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let v = scalar_as_i64(x).unwrap_or(0);
            Ok(Value::Text(pg_size_pretty(v)))
        }
        "quote_ident" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(s) => Ok(Value::Text(pg_quote_ident(&s))),
            }
        }
        "quote_literal" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(s) => Ok(Value::Text(format!("'{}'", s.replace('\'', "''")))),
            }
        }
        "array_to_string" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            let delim = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if x.is_null() || delim.is_null() {
                return Ok(Value::Null);
            }
            let s = scalar_to_text_string(x, dict).unwrap_or_default();
            let d = scalar_to_text_string(delim, dict).unwrap_or_default();
            // Refuse malformed array literals rather than silently returning
            // NULL (which would look like a valid empty result).
            super::super::array_value::require_array(&s, "array_to_string")?;
            let null_s = args
                .get(2)
                .copied()
                .and_then(|n| scalar_to_text_string(n, dict));
            Ok(
                super::super::array_value::array_to_string(&s, &d, null_s.as_deref())
                    .map_or(Value::Null, Value::Text),
            )
        }
        "string_to_array" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let delim = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if text.is_null() || delim.is_null() {
                return Ok(Value::Null);
            }
            let s = scalar_to_text_string(text, dict).unwrap_or_default();
            let d = scalar_to_text_string(delim, dict).unwrap_or_default();
            let null_s = args
                .get(2)
                .copied()
                .and_then(|n| scalar_to_text_string(n, dict));
            Ok(Value::Text(super::super::array_value::format(
                &super::super::array_value::string_to_array(&s, &d, null_s.as_deref()),
            )))
        }
        "cardinality" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(s) => {
                    let node = super::super::array_value::require_nested(&s, "cardinality")?;
                    Ok(Value::Long(
                        super::super::array_value::leaf_count(&node) as i64
                    ))
                }
            }
        }
        "array_position" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            let needle = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if x.is_null() || needle.is_null() {
                return Ok(Value::Null);
            }
            let s = scalar_to_text_string(x, dict).unwrap_or_default();
            let n = scalar_to_text_string(needle, dict).unwrap_or_default();
            let start = args.get(2).copied().and_then(scalar_as_i64).unwrap_or(1);
            let elements = super::super::array_value::leaves(
                &super::super::array_value::require_nested(&s, "array_position")?,
            );
            Ok(elements
                .iter()
                .skip((start - 1).max(0) as usize)
                .position(|e| e.as_deref() == Some(n.as_str()))
                .map(|i| Value::Long(i as i64 + start.max(1)))
                .unwrap_or(Value::Null))
        }
        "array_cat" | "__array_cat_op" => {
            // PostgreSQL array concatenation: a NULL array operand is
            // the empty array (both NULL stays NULL); incompatible
            // shapes are error 2202E ("cannot concatenate incompatible
            // arrays").
            let a = array_node_arg(args.first().copied().unwrap_or(ScalarRef::Null), dict)?;
            let b = array_node_arg(args.get(1).copied().unwrap_or(ScalarRef::Null), dict)?;
            match (a, b) {
                (None, None) => Ok(Value::Null),
                (Some(n), None) | (None, Some(n)) => {
                    Ok(Value::Text(super::super::array_value::format_nested(&n)))
                }
                (Some(a), Some(b)) => {
                    let cat = super::super::array_value::cat(a, b).ok_or_else(|| {
                        Error::TypeError("cannot concatenate incompatible arrays".to_string())
                    })?;
                    Ok(Value::Text(super::super::array_value::format_nested(&cat)))
                }
            }
        }
        "array_append" | "array_prepend" | "__array_append_op" | "__array_prepend_op" => {
            // PostgreSQL: array_append(anyarray, anyelement) but
            // array_prepend(anyelement, anyarray) — the element comes
            // first. A NULL array operand is the empty array; the
            // (possibly NULL) element is appended/prepended. Only
            // zero/one-dimensional arrays accept an element.
            let prepend = name.contains("prepend");
            let (arr, arr_ty, elem, elem_ty_src) = if prepend {
                (
                    args.get(1).copied().unwrap_or(ScalarRef::Null),
                    arg_tys.get(1).copied().unwrap_or(SqlType::Null),
                    args.first().copied().unwrap_or(ScalarRef::Null),
                    arg_tys.first().copied().unwrap_or(SqlType::Null),
                )
            } else {
                (
                    args.first().copied().unwrap_or(ScalarRef::Null),
                    arg_tys.first().copied().unwrap_or(SqlType::Null),
                    args.get(1).copied().unwrap_or(ScalarRef::Null),
                    arg_tys.get(1).copied().unwrap_or(SqlType::Null),
                )
            };
            let _ = arr_ty;
            let mut node = match array_node_arg(arr, dict)? {
                Some(n) => n,
                None => super::super::array_value::Node::List(Vec::new()),
            };
            let shape = super::super::array_value::uniform_shape(&node).unwrap_or_default();
            if shape.len() > 1 {
                return Err(Error::TypeError(
                    "argument must be empty or one-dimensional array".to_string(),
                ));
            }
            let leaf = array_elem_leaf(elem, elem_ty_src, array_result_elem_ty(ty), dict)?;
            match &mut node {
                super::super::array_value::Node::List(items) => {
                    if prepend {
                        items.insert(0, super::super::array_value::Node::Leaf(leaf));
                    } else {
                        items.push(super::super::array_value::Node::Leaf(leaf));
                    }
                }
                super::super::array_value::Node::Leaf(_) => {
                    return Err(Error::TypeError(
                        "argument must be empty or one-dimensional array".to_string(),
                    ));
                }
            }
            Ok(Value::Text(super::super::array_value::format_nested(&node)))
        }
        "array_remove" => {
            // array_remove(anyarray, anyelement): drop every
            // element equal to the second argument (pg_dump strips
            // check_option entries from reloptions). NULL array ->
            // NULL; NULL element -> array unchanged.
            let arr = args.first().copied().unwrap_or(ScalarRef::Null);
            let elem = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if arr.is_null() {
                return Ok(Value::Null);
            }
            let mut node = match array_node_arg(arr, dict)? {
                Some(n) => n,
                None => return Ok(Value::Null),
            };
            if elem.is_null() {
                return Ok(Value::Text(super::super::array_value::format_nested(&node)));
            }
            let leaf = array_elem_leaf(
                elem,
                arg_tys.get(1).copied().unwrap_or(SqlType::Null),
                array_result_elem_ty(ty),
                dict,
            )?;
            let want = super::super::array_value::format_nested(
                &super::super::array_value::Node::Leaf(leaf),
            );
            if let super::super::array_value::Node::List(items) = &mut node {
                items.retain(|it| super::super::array_value::format_nested(it) != want);
            }
            Ok(Value::Text(super::super::array_value::format_nested(&node)))
        }
        "array_upper" | "array_length" => {
            // Over the PG array-literal text form, any dimension:
            // the bound is the shape of that dimension (NULL when
            // the array or dimension is absent). Unlike array_upper
            // (whose empty-array 0 the psql describe rewrites rely
            // on), array_length follows PostgreSQL: NULL for a NULL
            // or empty array. psql 17+ \l and \dp test
            // `array_length(acl, 1) = 0` to print '(none)' for an
            // empty-but-present acl.
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            let dim = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if x.is_null() || dim.is_null() {
                return Ok(Value::Null);
            }
            let Some(d) = scalar_as_i64(dim) else {
                return Ok(Value::Null);
            };
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(s) => {
                    let node = super::super::array_value::require_nested(&s, name)?;
                    let shape = super::super::array_value::uniform_shape(&node).unwrap_or_default();
                    if shape.as_slice() == [0] {
                        return Ok(if name == "array_upper" && d == 1 {
                            Value::Long(0)
                        } else {
                            Value::Null
                        });
                    }
                    if d < 1 {
                        return Ok(Value::Null);
                    }
                    match shape.get((d - 1) as usize) {
                        Some(&n) => Ok(Value::Long(n as i64)),
                        None => Ok(Value::Null),
                    }
                }
            }
        }
        "current_setting" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(k) => {
                    // PostgreSQL `current_setting(name, true)` returns
                    // NULL (not "") for an undefined parameter.
                    let missing_ok = !args.get(1).copied().unwrap_or(ScalarRef::Null).is_null()
                        && args.get(1).copied().is_some_and(|a| {
                            scalar_as_bool(a).unwrap_or_else(|| {
                                scalar_to_text_string(a, dict).is_some_and(|t| {
                                    matches!(
                                        t.trim().to_ascii_lowercase().as_str(),
                                        "true" | "t" | "on" | "yes" | "1"
                                    )
                                })
                            })
                        });
                    let normalised = k.trim().to_ascii_lowercase();
                    // `port` is a known parameter only once a server
                    // has bound it (#547): the recorded bound port
                    // answers even when this session's store holds
                    // nothing (e.g. after RESET ALL).
                    let known_port =
                        normalised == "port" && super::super::pg_funcs::listen_port().is_some();
                    if missing_ok
                        && super::super::session_guc::current_value(&normalised).is_none()
                        && !known_port
                        && !matches!(
                            normalised.as_str(),
                            "server_version"
                                | "server_encoding"
                                | "client_encoding"
                                | "datestyle"
                                | "intervalstyle"
                                | "timezone"
                                | "integer_datetimes"
                                | "standard_conforming_strings"
                                | "search_path"
                                | "is_superuser"
                                | "transaction_isolation"
                                | "default_transaction_isolation"
                                | "bytea_output"
                                | "server_version_num"
                                | "max_index_keys"
                                | "application_name"
                        )
                    {
                        return Ok(Value::Null);
                    }
                    Ok(Value::Text(session_setting_value(&k)))
                }
            }
        }
        "set_config" => {
            // set_config(name, value, is_local): install `value` as
            // the session setting `name` (consulted by
            // `session_setting_value`, hence by `current_setting`)
            // and return it, as PostgreSQL does. A NULL value leaves
            // the setting unchanged and returns the current value;
            // a NULL name yields NULL.
            let name_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            let value_arg = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let Some(name) = scalar_to_text_string(name_arg, dict) else {
                return Ok(Value::Null);
            };
            // Fold case only, never trim (#584): a padded
            // lookalike is a different name in PostgreSQL.
            let normalised = name.to_ascii_lowercase();
            if let Some(msg) = super::super::session_guc::immutable_setting_message(&normalised) {
                // Start-only GUC: PostgreSQL 55P02, like SET/RESET
                // on it (postmaster names append the restart text).
                return Err(Error::ParameterCannotBeChanged(msg));
            }
            if super::super::session_guc::immutable_setting_message(normalised.trim()).is_some() {
                // Padded lookalike of a start-only name: unknown
                // parameter (42704), not the 55P02 refusal (#584).
                return Err(Error::UndefinedObject(format!(
                    "unrecognized configuration parameter \"{normalised}\""
                )));
            }
            match scalar_to_text_string(value_arg, dict) {
                None => Ok(Value::Text(session_setting_value(&normalised))),
                Some(value) => {
                    // Round 2 (F1): integer-ms timeout GUCs are
                    // validated and canonicalised exactly as at SET
                    // (PG `set_config('statement_timeout','3000')`
                    // returns `3s` and rejects `5sec` with 22023);
                    // the esuyo limit GUCs reject unparseable values
                    // instead of storing them for a resolver fallback.
                    let mut store_value = value.clone();
                    if super::super::session_guc::is_timeout_guc(&normalised) {
                        store_value = super::super::session_guc::canonical_timeout_guc_value(
                            &normalised,
                            &value,
                        )
                        .map_err(|e| {
                            Error::InvalidParameterValue(e.message(&normalised, &value))
                        })?;
                    } else if (matches!(
                        normalised.as_str(),
                        "esuyo_query_memory_limit" | "esuyo_result_memory_limit"
                    ) && super::super::mem_budget::parse_limit(&value).is_none())
                        || (normalised == "esuyo_timestamp_precision"
                            && !matches!(value.trim().trim_matches('\''), "6" | "9"))
                    {
                        return Err(Error::InvalidParameterValue(format!(
                            "invalid value for parameter \"{normalised}\": \"{value}\""
                        )));
                    }
                    // The per-statement memory budget is an
                    // operator-set safety ceiling: a registered
                    // non-superuser session may not raise or disable
                    // it through set_config either (PostgreSQL SUSET
                    // behaviour, 42501). Compare against the OPERATOR
                    // ceiling entered for this statement (#171), not
                    // the current (possibly session-lowered) statement
                    // guard; absent an entered ceiling, fall back to
                    // the guard limit (0 = no operator limit).
                    if normalised == "esuyo_query_memory_limit" {
                        let ident = super::super::roles::current_identity();
                        if ident.registered && !ident.superuser {
                            let ceiling = super::super::session_guc::operator_ceiling()
                                .unwrap_or_else(|| {
                                    super::super::mem_budget::current_limit().unwrap_or(0)
                                });
                            let raises = ceiling > 0
                                && match super::super::mem_budget::parse_limit(&value) {
                                    Some(0) => true,
                                    Some(v) => v > ceiling,
                                    None => false,
                                };
                            if raises {
                                return Err(Error::PermissionDenied(format!(
                                    "permission denied to set parameter \"{normalised}\""
                                )));
                            }
                        }
                    }
                    // `is_local` (third argument): transaction-local
                    // in PostgreSQL; honoured by the per-session
                    // store (#176). Text spellings PG accepts for a
                    // bool argument are recognised too.
                    let is_local = match args.get(2).copied().unwrap_or(ScalarRef::Null) {
                        a if a.is_null() => false,
                        a => scalar_as_bool(a).unwrap_or_else(|| {
                            scalar_to_text_string(a, dict).is_some_and(|t| {
                                matches!(
                                    t.trim().to_ascii_lowercase().as_str(),
                                    "true" | "t" | "on" | "yes" | "1"
                                )
                            })
                        }),
                    };
                    super::super::session_guc::current_set(&normalised, &store_value, is_local);
                    Ok(Value::Text(store_value))
                }
            }
        }
        "__bitwise_and" | "__bitwise_or" => {
            // Internal lowering of `a & b` / `a | b` (plan.rs):
            // strict (NULL propagates), integer operands; text
            // forms parse, as catalog int2vector elements can
            // arrive either way.
            let int_arg = |a: ScalarRef<'_>| -> Option<i64> {
                scalar_as_i64(a).or_else(|| {
                    scalar_to_text_string(a, dict).and_then(|t| t.trim().parse::<i64>().ok())
                })
            };
            let a = args.first().copied().unwrap_or(ScalarRef::Null);
            let b = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if a.is_null() || b.is_null() {
                return Ok(Value::Null);
            }
            match (int_arg(a), int_arg(b)) {
                (Some(x), Some(y)) => Ok(Value::Long(if name == "__bitwise_and" {
                    x & y
                } else {
                    x | y
                })),
                _ => Ok(Value::Null),
            }
        }
        "__array_subscript" => {
            // Internal lowering of `arr[idx]` (plan.rs): arr is an
            // array-text value ("{2,3}" catalog key vectors reach
            // here), idx is 1-based. Out-of-range and NULL inputs
            // yield NULL, as in PostgreSQL. Elements that parse as
            // integers come back as Long (attnums), others as Text.
            let base = args.first().copied().unwrap_or(ScalarRef::Null);
            let idx_arg = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let Some(text) = scalar_to_text_string(base, dict) else {
                return Ok(Value::Null);
            };
            let Some(idx) = scalar_as_i64(idx_arg) else {
                return Ok(Value::Null);
            };
            // int2vector values (pg_index.indkey/indoption) are
            // space-separated integers without braces, and
            // PostgreSQL subscripts them 0-based (pgjdbc reads
            // `indoption[ordinal_position - 1]`). Real arrays reach
            // here in brace form and stay 1-based comma-split.
            let trimmed0 = text.trim();
            // A one-column int2vector ("3") has no separator space,
            // so integer-token text without braces/commas is a
            // vector too (pgjdbc subscripts indoption[0] on
            // single-column indexes).
            let is_vector = !trimmed0.starts_with('{')
                && !trimmed0.contains(',')
                && !trimmed0.is_empty()
                && trimmed0
                    .split_whitespace()
                    .all(|t| t.parse::<i64>().is_ok());
            if idx < 1 && !is_vector {
                return Ok(Value::Null);
            }
            if is_vector {
                let elems: Vec<&str> = trimmed0.split_whitespace().collect();
                return Ok(match elems.get(idx as usize) {
                    None => Value::Null,
                    Some(e) => e
                        .parse::<i64>()
                        .map(Value::Long)
                        .unwrap_or_else(|_| Value::Text((*e).to_string())),
                });
            }
            let inner = text.trim();
            let inner = inner
                .strip_prefix('{')
                .and_then(|s| s.strip_suffix('}'))
                .unwrap_or(inner);
            if inner.is_empty() {
                return Ok(Value::Null);
            }
            // Top-level comma split (quoted elements may contain
            // commas/braces).
            let mut elems: Vec<String> = Vec::new();
            let mut cur = String::new();
            let mut in_str = false;
            let mut depth = 0i32;
            for c in inner.chars() {
                match c {
                    '"' if !in_str => in_str = true,
                    '"' if in_str => in_str = false,
                    '{' if !in_str => {
                        depth += 1;
                        cur.push(c);
                    }
                    '}' if !in_str => {
                        depth -= 1;
                        cur.push(c);
                    }
                    ',' if !in_str && depth == 0 => {
                        elems.push(std::mem::take(&mut cur));
                    }
                    _ => cur.push(c),
                }
            }
            elems.push(cur);
            match elems.get((idx - 1) as usize) {
                None => Ok(Value::Null),
                Some(e) => {
                    let e = e.trim();
                    let e = e
                        .strip_prefix('"')
                        .and_then(|s| s.strip_suffix('"'))
                        .unwrap_or(e);
                    Ok(match e.parse::<i64>() {
                        Ok(n) => Value::Long(n),
                        Err(_) => Value::Text(e.to_string()),
                    })
                }
            }
        }
        "acldefault" => {
            // acldefault(objtype, owner_oid): pg_dump selects this
            // for every object class (namespace, table, …). The
            // value only matters when ACL statements are emitted;
            // return the owner's default-privilege acltext in
            // PostgreSQL shape (constraints4 F6 pg_dump path).
            let owner_arg = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let ident = super::super::roles::current_identity();
            let owner = scalar_as_i64(owner_arg)
                .and_then(|o| {
                    ident
                        .catalog
                        .roles
                        .values()
                        .find(|d| d.oid as i64 == o)
                        .map(|d| d.name.clone())
                        .or_else(|| {
                            if o == 10 {
                                Some(ident.bootstrap_user.clone())
                            } else {
                                None
                            }
                        })
                })
                .unwrap_or_else(|| ident.bootstrap_user.clone());
            // Per-object-type default letters (PostgreSQL acldefault_sql):
            // relations get the full table privileges, namespaces and
            // types only USAGE+CREATE. Returning the relation set for
            // 'n'/'T' made pg_dump compare unequal against real PG
            // ACLs.
            let objtype = args
                .first()
                .and_then(|a| scalar_to_text_string(*a, dict))
                .unwrap_or_default();
            // sequences grant the
            // owner U ('S'; lowercase 's' gives rwU), functions grant
            // EXECUTE to PUBLIC and the owner ('f'), databases grant
            // CONNECT/TEMPORARY to PUBLIC and CREATE+CONNECT+TEMPORARY to
            // the owner ('d'). Relations keep the PG16-targeted set used
            // by the information_schema fixtures (PG18 adds 'm').
            let body = match objtype.chars().next() {
                Some('n') | Some('T') => format!("{owner}=UC/{owner}"),
                Some('S') => format!("{owner}=U/{owner}"),
                Some('s') => format!("{owner}=rwU/{owner}"),
                Some('f') => format!("=X/{owner},{owner}=X/{owner}"),
                Some('d') => format!("=Tc/{owner},{owner}=CTc/{owner}"),
                _ => format!("{owner}=arwdDxt/{owner}"),
            };
            Ok(Value::Text(format!("{{{body}}}")))
        }
        "tableoid" => {
            // Internal scalar backing the `alias.tableoid`
            // substitution in pg_compat: identity over the
            // substituted oid literal. The call form (vs a bare
            // literal) keeps the output column named `tableoid`,
            // which pg_dump looks up by name.
            let arg = args.first().copied().unwrap_or(ScalarRef::Null);
            Ok(match scalar_as_i64(arg) {
                Some(n) => Value::Long(n),
                None => Value::Null,
            })
        }
        "pg_get_userbyid" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let ident = super::super::roles::current_identity();
            let oid = scalar_as_i64(x);
            let name = oid.and_then(|o| {
                ident
                    .catalog
                    .roles
                    .values()
                    .find(|d| d.oid as i64 == o)
                    .map(|d| d.name.clone())
                    .or_else(|| {
                        if o == 10 {
                            Some(ident.bootstrap_user.clone())
                        } else {
                            None
                        }
                    })
            });
            Ok(match name {
                Some(n) => Value::Text(n),
                None => Value::Null,
            })
        }
        "pg_table_is_visible" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_as_i64(x) {
                None => Ok(Value::Null),
                Some(oid) => Ok(Value::Bool(
                    super::super::pg_compat::relation_oid_is_visible(oid),
                )),
            }
        }
        "has_table_privilege" | "has_any_column_privilege" | "has_column_privilege" => {
            // Forms: (table, priv), (table, column, priv),
            // (user, table, priv), (user, table, column, priv).
            let text_of = |i: usize| -> Option<String> {
                args.get(i).and_then(|a| scalar_to_text_string(*a, dict))
            };
            let priv_bit_of = |s: &str| -> Option<u8> {
                use super::super::roles::*;
                Some(match s.trim().to_ascii_uppercase().as_str() {
                    "SELECT" => PRIV_SELECT,
                    "INSERT" => PRIV_INSERT,
                    "UPDATE" => PRIV_UPDATE,
                    "DELETE" => PRIV_DELETE,
                    "TRUNCATE" => PRIV_TRUNCATE,
                    "REFERENCES" => PRIV_REFERENCES,
                    "TRIGGER" => PRIV_TRIGGER,
                    "ALL" | "ALL PRIVILEGES" => PRIV_ALL,
                    _ => return None,
                })
            };
            let ident = super::super::roles::current_identity();
            let cur = ident.current_user.clone();
            let unpacked: Option<(String, String, Option<String>, String)> = match args.len() {
                2 => text_of(0)
                    .zip(text_of(1))
                    .map(|(t, p)| (cur.clone(), t, None, p)),
                3 if name == "has_table_privilege" => {
                    // (user, table, priv): PG overloads are typed;
                    // text forms here treat 3-arg as (user, table, priv).
                    text_of(1)
                        .zip(text_of(2))
                        .map(|(t, p)| (text_of(0).unwrap_or_else(|| cur.clone()), t, None, p))
                }
                3 => text_of(0)
                    .zip(text_of(2))
                    .map(|(t, p)| (cur.clone(), t, text_of(1), p)),
                4 => text_of(1)
                    .zip(text_of(3))
                    .map(|(t, p)| (text_of(0).unwrap_or_else(|| cur.clone()), t, text_of(2), p)),
                _ => None,
            };
            let Some((user, table, column, priv_text)) = unpacked else {
                return Ok(Value::Null);
            };
            let Some(bit) = priv_bit_of(&priv_text) else {
                return Ok(Value::Null);
            };
            let table = table
                .trim_matches('"')
                .rsplit('.')
                .next()
                .unwrap_or(&table)
                .to_string();
            let snap = if user == ident.current_user {
                (*ident).clone()
            } else {
                let (effective, superuser) = ident.catalog.effective_set(&user);
                super::super::roles::IdentitySnapshot {
                    login_user: user.clone(),
                    session_user: user.clone(),
                    current_user: user.clone(),
                    effective,
                    superuser,
                    guc_superuser: superuser,
                    catalog: ident.catalog.clone(),
                    bootstrap_user: ident.bootstrap_user.clone(),
                    registered: ident.registered,
                }
            };
            let cols: Option<Vec<String>> = column.map(|c| vec![c]);
            let ok = if name == "has_any_column_privilege" && cols.is_none() {
                // Table-level or any column grant of the privilege.
                crate::Engine::snapshot_has_table_priv(&snap, &table, bit, None)
                    || snap
                        .catalog
                        .column_grants
                        .iter()
                        .any(|((t, _, g), (bits, _))| {
                            t == &table && snap.effective.contains(g) && bits & bit != 0
                        })
            } else {
                crate::Engine::snapshot_has_table_priv(&snap, &table, bit, cols.as_deref())
            };
            Ok(Value::Bool(ok))
        }
        "has_schema_privilege" => {
            use super::super::roles::{SCHEMA_PRIV_ALL, SCHEMA_PRIV_CREATE, SCHEMA_PRIV_USAGE};
            let text_of = |i: usize| -> Option<String> {
                args.get(i).and_then(|a| scalar_to_text_string(*a, dict))
            };
            let ident = super::super::roles::current_identity();
            let cur = ident.current_user.clone();
            let unpacked: Option<(String, String, String)> = match args.len() {
                2 => text_of(0).zip(text_of(1)).map(|(s, p)| (cur.clone(), s, p)),
                3 => text_of(1)
                    .zip(text_of(2))
                    .map(|(s, p)| (text_of(0).unwrap_or_else(|| cur.clone()), s, p)),
                _ => None,
            };
            let Some((user, schema, priv_text)) = unpacked else {
                return Ok(Value::Null);
            };
            let bit = match priv_text.trim().to_ascii_uppercase().as_str() {
                "CREATE" => SCHEMA_PRIV_CREATE,
                "USAGE" => SCHEMA_PRIV_USAGE,
                "ALL" | "ALL PRIVILEGES" => SCHEMA_PRIV_ALL,
                _ => return Ok(Value::Null),
            };
            let schema = schema
                .trim_matches('"')
                .rsplit('.')
                .next()
                .unwrap_or(&schema)
                .to_ascii_lowercase();
            let snap = if user == ident.current_user {
                (*ident).clone()
            } else {
                let (effective, superuser) = ident.catalog.effective_set(&user);
                super::super::roles::IdentitySnapshot {
                    login_user: user.clone(),
                    session_user: user.clone(),
                    current_user: user.clone(),
                    effective,
                    superuser,
                    guc_superuser: superuser,
                    catalog: ident.catalog.clone(),
                    bootstrap_user: ident.bootstrap_user.clone(),
                    registered: ident.registered,
                }
            };
            let ok = if bit == SCHEMA_PRIV_ALL {
                crate::Engine::snapshot_has_schema_priv(&snap, &schema, SCHEMA_PRIV_CREATE)
                    && crate::Engine::snapshot_has_schema_priv(&snap, &schema, SCHEMA_PRIV_USAGE)
            } else {
                crate::Engine::snapshot_has_schema_priv(&snap, &schema, bit)
            };
            Ok(Value::Bool(ok))
        }
        "has_database_privilege"
        | "has_type_privilege"
        | "has_sequence_privilege"
        | "pg_type_is_visible"
        | "pg_function_is_visible"
        | "pg_operator_is_visible"
        | "pg_opclass_is_visible"
        | "pg_collation_is_visible"
        | "pg_conversion_is_visible"
        | "pg_ts_config_is_visible"
        | "pg_ts_dict_is_visible"
        | "pg_ts_parser_is_visible"
        | "pg_ts_template_is_visible"
        | "pg_opfamily_is_visible"
        | "pg_statistics_obj_is_visible" => Ok(Value::Bool(true)),
        "pg_get_indexdef" => {
            let oid = args.first().copied().and_then(scalar_as_i64);
            let def = oid.and_then(super::super::catalog_meta::definition);
            let colno = args.get(1).copied().and_then(scalar_as_i64).unwrap_or(0);
            match (def, colno) {
                (None, _) => Ok(Value::Null),
                (Some(def), 0) => Ok(Value::Text(def)),
                (Some(def), n) if n > 0 => {
                    // 3-arg form returns just the n-th key column:
                    // PostgreSQL deparsed bare (direction modifiers
                    // and simple quoting dropped), as pgjdbc reads
                    // COLUMN_NAME from it.
                    let picked =
                        index_column_at(&def, n as usize).map(|c| pg_index_column_text(&c));
                    Ok(picked.map_or(Value::Null, Value::Text))
                }
                (Some(_), _) => Ok(Value::Null),
            }
        }
        "pg_get_constraintdef" | "pg_get_viewdef" => {
            // Definitions are published by the catalog view builder
            // alongside the pg_index / pg_constraint rows, so a client
            // reading those rows gets the matching definition. Objects
            // whose SQL is not retained (e.g. CHECK expressions) stay
            // NULL rather than being guessed.
            let oid = args.first().copied().and_then(scalar_as_i64);
            let def = oid.and_then(super::super::catalog_meta::definition);
            // pg_get_indexdef(oid, attnum[, pretty]): PostgreSQL
            // returns the attnum-th indexed column/expression, not
            // the full CREATE INDEX text (constraints4 F8).
            if name == "pg_get_indexdef" {
                if let (Some(def_sql), Some(attnum)) =
                    (&def, args.get(1).copied().and_then(scalar_as_i64))
                {
                    if attnum >= 1 {
                        if let Some(col) = index_column_at(def_sql, attnum as usize) {
                            return Ok(Value::Text(col));
                        }
                    }
                }
            }
            Ok(def.map_or(Value::Null, Value::Text))
        }
        "pg_get_expr" => {
            // pg_get_expr(node, relid[, pretty]): our pg_attrdef.adbin
            // carries the expression SQL text directly (defaults and
            // generated expressions), so return it verbatim.
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            Ok(scalar_text_cow(x, dict).map_or(Value::Null, |cow| Value::Text(cow.into_owned())))
        }
        "obj_description"
        | "col_description"
        | "shobj_description"
        | "pg_get_function_result"
        | "pg_get_function_arguments"
        | "pg_get_function_identity_arguments"
        | "pg_get_triggerdef"
        | "pg_get_ruledef"
        | "pg_get_statisticsobjdef"
        | "pg_get_statisticsobjdef_columns"
        | "pg_get_publicationdef"
        | "pg_get_partkeydef"
        | "pg_get_partition_constraintdef"
        | "pg_get_serial_sequence"
        | "pg_describe_object"
        | "pg_partition_ancestors"
        | "pg_partition_tree"
        | "pg_options_to_table"
        | "ts_token_type" => Ok(Value::Null),
        "pg_relation_is_publishable" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            Ok(if x.is_null() {
                Value::Null
            } else {
                Value::Bool(true)
            })
        }
        "pg_has_role" => {
            if args.iter().any(|a| a.is_null()) {
                return Ok(Value::Null);
            }
            let ident = super::super::roles::current_identity();
            let text_of = |i: usize| -> Option<String> {
                args.get(i).and_then(|a| scalar_to_text_string(*a, dict))
            };
            let resolve_user = |s: &str| -> String {
                if let Ok(oid) = s.trim().parse::<i64>() {
                    if let Some(d) = ident.catalog.roles.values().find(|d| d.oid as i64 == oid) {
                        return d.name.clone();
                    }
                    if oid == 10 {
                        return ident.bootstrap_user.clone();
                    }
                }
                s.trim_matches('"').to_string()
            };
            let (user, role) = match args.len() {
                1 => (
                    ident.current_user.clone(),
                    text_of(0).map(|s| resolve_user(&s)).unwrap_or_default(),
                ),
                _ => (
                    text_of(0)
                        .map(|s| resolve_user(&s))
                        .unwrap_or_else(|| ident.current_user.clone()),
                    text_of(1).map(|s| resolve_user(&s)).unwrap_or_default(),
                ),
            };
            let user_super = ident
                .catalog
                .roles
                .get(&user)
                .map(|d| d.superuser)
                .unwrap_or(
                    user == ident.bootstrap_user && !ident.catalog.roles.contains_key(&user),
                );
            let ok = user_super
                || user == role
                || (user == ident.current_user && ident.effective.contains(&role))
                || ident.catalog.is_member_of(&user, &role);
            Ok(Value::Bool(ok))
        }
        "pg_cardinality_error" => {
            // Internal helper generated by correlated-subquery
            // decorrelation for non-aggregate scalar subqueries
            // without LIMIT: evaluated only when the per-key row
            // count exceeds one, reproducing PostgreSQL's
            // cardinality error (21000).
            Err(Error::TypeError(
                "more than one row returned by a subquery used as an expression".to_string(),
            ))
        }
        "pg_any_array_eq" | "pg_any_all_array" => {
            // `left <op> ANY/ALL(array-as-text)`: parse the PG array
            // literal on the right and compare element-wise (array
            // columns in the catalog stubs are stored as literal
            // text). `pg_any_array_eq` is the legacy `=`/ANY form;
            // `pg_any_all_array` takes the operator text and an
            // ANY(0)/ALL(1) flag as extra literal arguments.
            let all = name == "pg_any_all_array"
                && matches!(
                    args.get(3).copied().unwrap_or(ScalarRef::Null),
                    ScalarRef::Long(1)
                );
            let op_text: &str = if name == "pg_any_all_array" {
                match args.get(2).copied().unwrap_or(ScalarRef::Null) {
                    ScalarRef::Text(t) => t,
                    _ => "=",
                }
            } else {
                "="
            };
            let l = args.first().copied().unwrap_or(ScalarRef::Null);
            let r = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if r.is_null() {
                return Ok(Value::Null);
            }
            let arr = scalar_to_text_string(r, dict).unwrap_or_default();
            let t = arr.trim();
            let inner = t
                .strip_prefix('{')
                .and_then(|s| s.strip_suffix('}'))
                .unwrap_or(t);
            // Empty array identities: ANY -> FALSE, ALL -> TRUE,
            // even when the left side is NULL.
            if inner.trim().is_empty() {
                return Ok(Value::Bool(all));
            }
            let mut saw_null = false;
            // True array literals are comma-separated; catalog key
            // vectors (`'1 2 3'` for int2vector/oidvector) are
            // space-separated without braces.
            let comma_list = t.starts_with('{');
            let tokens: Vec<&str> = if comma_list {
                inner.split(',').collect()
            } else {
                inner.split_whitespace().collect()
            };
            let mut saw_true = false;
            let mut saw_false = false;
            for raw in tokens {
                let tok = raw.trim();
                let (elem, quoted) = if let Some(q) = tok.strip_prefix('"') {
                    (
                        q.trim_end_matches('"')
                            .replace("\\\"", "\"")
                            .replace("\\\\", "\\"),
                        true,
                    )
                } else {
                    (tok.to_string(), false)
                };
                if !quoted && elem.eq_ignore_ascii_case("NULL") {
                    saw_null = true;
                    continue;
                }
                let ord = compare_scalars(l, ScalarRef::Text(&elem), dict)?;
                match ord {
                    None => saw_null = true,
                    Some(o) => {
                        let hit = match op_text {
                            "<>" | "!=" => o != Ordering::Equal,
                            "<" => o == Ordering::Less,
                            "<=" => o != Ordering::Greater,
                            ">" => o == Ordering::Greater,
                            ">=" => o != Ordering::Less,
                            _ => o == Ordering::Equal,
                        };
                        if hit {
                            saw_true = true;
                        } else {
                            saw_false = true;
                        }
                    }
                }
                // Early exits mirror the 3VL fold.
                if all && saw_false {
                    return Ok(Value::Bool(false));
                }
                if !all && saw_true {
                    return Ok(Value::Bool(true));
                }
            }
            if all {
                Ok(if saw_null {
                    Value::Null
                } else {
                    Value::Bool(true)
                })
            } else if saw_null {
                Ok(Value::Null)
            } else {
                Ok(Value::Bool(false))
            }
        }
        "unnest" => {
            // Single-value stub: a set-returning call in SELECT-list
            // position yields its first element (psql only uses
            // `unnest(...)` in FROM clauses, which plan separately).
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            if let ScalarRef::Long(v) = x {
                return Ok(Value::Long(v));
            }
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(s) => {
                    let t = s.trim();
                    let first = if let Some(inner) = t.strip_prefix('{') {
                        inner.split(',').next().unwrap_or("")
                    } else {
                        t
                    };
                    let first = first.trim().trim_matches('"');
                    // pg_index.indkey / pg_constraint.conkey are integer
                    // vectors stored as space-separated text; decode numeric
                    // elements as integers so SQLAlchemy's reflection join on
                    // pg_attribute.attnum (= unnest(indkey)) type-checks.
                    if let Ok(n) = first.parse::<i64>() {
                        return Ok(Value::Long(n));
                    }
                    Ok(Value::Text(first.to_string()))
                }
            }
        }
        "generate_subscripts" => {
            // Single-value stub: in SELECT-list position this set-returning
            // function yields its first subscript (1) for a non-NULL array,
            // mirroring `unnest`'s first-element stub. SQLAlchemy's PK/index
            // reflection pairs `generate_subscripts(indkey, 1)` with
            // `unnest(indkey)` in the projection; returning 1 gives a correct
            // single-column key (a multi-column key is degraded to its first
            // column, like the existing unnest stub).
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                Ok(Value::Null)
            } else {
                Ok(Value::Long(1))
            }
        }
        "pg_get_functiondef" => {
            // pg_proc is empty in this engine, so every function lookup
            // misses — the same outcome psql \sf expects for an unknown
            // function name ("function... does not exist").
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            // A text argument (from an unknown `::regproc` literal
            // rewrite) errors like PG's regproc input function:
            //   function "nosuch" does not exist
            if let ScalarRef::Text(t) = x {
                return Err(Error::TypeError(format!("function \"{t}\" does not exist")));
            }
            let oid = scalar_as_i64(x).unwrap_or(0);
            Err(Error::TypeError(format!("function {oid} does not exist")))
        }
        "version" => Ok(Value::Text("PostgreSQL 16.0 on esuyo-tsdb 0.1".into())),
        "current_database" => Ok(Value::Text("esuyo".into())),
        "current_schema" => Ok(Value::Text("public".into())),
        "pg_notify" => {
            // NOTIFY (channel, payload): delivered at COMMIT when
            // inside an explicit block, immediately otherwise;
            // duplicates collapse within the block. A NULL payload
            // is the empty string (PostgreSQL); a NULL channel is
            // an error. Returns empty text (PostgreSQL `void`).
            let ch_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            let pl_arg = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if ch_arg.is_null() {
                return Err(Error::TypeError(
                    "channel name must not be null".to_string(),
                ));
            }
            let channel = scalar_to_text_string(ch_arg, dict)
                .ok_or_else(|| Error::TypeError("pg_notify channel must be text".to_string()))?;
            let payload = if pl_arg.is_null() {
                String::new()
            } else {
                scalar_to_text_string(pl_arg, dict)
                    .ok_or_else(|| Error::TypeError("pg_notify payload must be text".to_string()))?
            };
            super::super::notify::validate_payload(&payload)?;
            if super::super::notify::normalize_channel(&channel).is_empty() {
                return Err(Error::TypeError(
                    "channel name must not be empty".to_string(),
                ));
            }
            if let Some(hub) = super::super::notify::current_hub() {
                let sid = super::super::sequences::current_session_id();
                if hub.tx_is_active(sid) {
                    hub.tx_stage(sid, &channel, &payload);
                } else {
                    let pid = super::super::sessions::current_pid();
                    hub.publish(pid, &channel, &payload);
                }
            }
            Ok(Value::Text(String::new()))
        }
        "pg_notification_queue_usage" => {
            // Fraction of the notification queue in use (0..=1).
            let usage = super::super::notify::current_hub().map_or(0.0, |h| h.queue_usage());
            Ok(float_value(usage))
        }
        "pg_listening_channels" => {
            // Set-returning in PostgreSQL; in scalar position
            // yield the first channel (or NULL when listening to
            // none), mirroring the `unnest` stub. The FROM form
            // is rewritten to a derived table in pg_compat.
            let sid = super::super::sequences::current_session_id();
            match super::super::notify::current_hub() {
                Some(hub) => match hub.listening_channels(sid).into_iter().next() {
                    Some(c) => Ok(Value::Text(c)),
                    None => Ok(Value::Null),
                },
                None => Ok(Value::Null),
            }
        }
        "pg_backend_pid" => {
            // Over the wire this is the same synthetic pid the startup
            // handler registered in `pg_stat_activity`, so the standard
            // `pg_cancel_backend(pg_backend_pid())` idiom signals self.
            // Embedded engines have no wire session: report the OS pid.
            let wire_pid = super::super::sessions::current_pid();
            let pid = if wire_pid == 0 {
                std::process::id() as i64
            } else {
                i64::from(wire_pid)
            };
            Ok(Value::Long(pid))
        }
        // Backend administration. Like PostgreSQL these take a pid and
        // return whether the target was signalled; another user's backend
        // is refused. `current_user` is the single engine role.
        "pg_cancel_backend" | "pg_terminate_backend" => {
            let pid = args.first().copied().unwrap_or(ScalarRef::Null);
            let pid = match scalar_as_i64(pid) {
                Some(p) => p,
                None => return Ok(Value::Null),
            };
            let reg = super::super::sessions::registry();
            let who = super::super::roles::current_identity().session_user.clone();
            let ok = if name == "pg_cancel_backend" {
                reg.cancel_as(pid as i32, &who)
            } else {
                reg.terminate_as(pid as i32, &who)
            };
            Ok(Value::Bool(ok))
        }
        "current_user" | "current_role" => Ok(Value::Text(
            super::super::roles::current_identity().current_user.clone(),
        )),
        "session_user" | "user" => Ok(Value::Text(
            super::super::roles::current_identity().session_user.clone(),
        )),
        "greatest" | "least" => {
            // Postgres semantics: NULL arguments are ignored; the result
            // is NULL only when every argument is NULL.
            let mut best: Option<ScalarRef<'_>> = None;
            for arg in args {
                if arg.is_null() {
                    continue;
                }
                best = Some(match best {
                    None => *arg,
                    Some(cur) => {
                        let ord = compare_scalars(*arg, cur, dict)?;
                        // `None` ordering (e.g. NaN scalars, already
                        // normalized away) keeps the incumbent.
                        let take = match ord {
                            Some(o) => {
                                if name == "greatest" {
                                    o == Ordering::Greater
                                } else {
                                    o == Ordering::Less
                                }
                            }
                            None => false,
                        };
                        if take {
                            *arg
                        } else {
                            cur
                        }
                    }
                });
            }
            match best {
                Some(v) => cast_scalar(v, ty, dict),
                None => Ok(Value::Null),
            }
        }
        "sign" | "signum" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match x {
                ScalarRef::Null => Ok(Value::Null),
                ScalarRef::Long(v) => {
                    let s = match v.cmp(&0) {
                        Ordering::Greater => 1,
                        Ordering::Less => -1,
                        Ordering::Equal => 0,
                    };
                    // PG sign(int|real) returns float8; the planned
                    // type (Float) drives the runtime value kind.
                    Ok(if ty == SqlType::Float {
                        Value::Float(s as f64)
                    } else {
                        Value::Long(s)
                    })
                }
                ScalarRef::Float(f) => Ok(float_value(if f > 0.0 {
                    1.0
                } else if f < 0.0 {
                    -1.0
                } else {
                    0.0
                })),
                // PG `sign(numeric)` returns numeric (§8.2 consequence:
                // decimal literals now reach this function as numeric).
                s if scalar_is_decimal_family(s) => {
                    let d = scalar_decimal_required(s)?;
                    if d.is_nan() {
                        return Ok(Value::Numeric(Decimal::nan()));
                    }
                    let sign = if d.is_zero() {
                        0
                    } else if d.is_negative() {
                        -1
                    } else {
                        1
                    };
                    Ok(Value::Numeric(Decimal::from_i64(sign)))
                }
                other => Err(Error::TypeError(format!(
                    "sign requires a numeric argument, got {}",
                    scalar_kind(other)
                ))),
            }
        }
        "trunc" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let digits = match args.get(1).copied().unwrap_or(ScalarRef::Null) {
                ScalarRef::Null => {
                    if args.len() > 1 {
                        return Ok(Value::Null);
                    }
                    0i64
                }
                ScalarRef::Long(d) => d,
                _ => return Err(Error::TypeError("trunc digits must be a long".into())),
            };
            if matches!(ty, SqlType::Float | SqlType::Real) {
                let xf = scalar_as_f64(x)
                    .ok_or_else(|| Error::TypeError("trunc requires a numeric argument".into()))?;
                let d = digits.clamp(-30, 30) as i32;
                let factor = 10f64.powi(d);
                Ok(float_value((xf * factor).trunc() / factor))
            } else if matches!(ty, SqlType::Numeric(_)) || scalar_is_decimal_family(x) {
                let d = scalar_decimal_required(x)?;
                let scale = digits.clamp(-1000, 1000) as i32;
                Ok(Value::Numeric(d.trunc(scale)))
            } else {
                let xi = scalar_as_i64(x)
                    .ok_or_else(|| Error::TypeError("trunc requires a long argument".into()))?;
                if digits >= 0 {
                    Ok(Value::Long(xi))
                } else {
                    let xf = xi as f64;
                    let d = digits.clamp(-30, 0) as i32;
                    let factor = 10f64.powi(d);
                    Ok(Value::Long(float_to_i64_trunc(
                        (xf * factor).trunc() / factor,
                    )?))
                }
            }
        }
        "log10" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let xf = scalar_as_f64(x)
                .ok_or_else(|| Error::TypeError("log10 requires a numeric argument".into()))?;
            if xf < 0.0 {
                return Err(Error::FloatDomain(
                    "cannot take logarithm of a negative number".into(),
                ));
            }
            if xf == 0.0 {
                return Err(Error::FloatDomain("cannot take logarithm of zero".into()));
            }
            Ok(float_value(xf.log10()))
        }
        "substring" | "substr" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let start = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let len_arg = args.get(2).copied();
            if text.is_null() || start.is_null() || matches!(len_arg, Some(s) if s.is_null()) {
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let start_n = match start {
                ScalarRef::Long(v) => v,
                _ => return Err(Error::TypeError("substring start must be a long".into())),
            };
            let chars: Vec<char> = text_str.chars().collect();
            let n = chars.len() as i64;
            // 1-based start (Postgres): characters before position 1
            // consume part of the requested length.
            let mut begin = start_n.saturating_sub(1);
            let mut length: Option<i64> = match len_arg {
                None => None,
                Some(ScalarRef::Long(v)) => Some(v),
                Some(_) => return Err(Error::TypeError("substring length must be a long".into())),
            };
            if let Some(l) = length {
                if l < 0 {
                    return Err(Error::TypeError("negative substring length".to_string()));
                }
            }
            if begin < 0 {
                if let Some(l) = length {
                    length = Some((l + begin).max(0));
                }
                begin = 0;
            }
            let end = match length {
                Some(l) => begin.saturating_add(l).min(n),
                None => n,
            };
            let begin = begin.min(n).max(0) as usize;
            let end = end.max(begin as i64).min(n) as usize;
            Ok(Value::Text(chars[begin..end].iter().collect()))
        }
        "replace" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let from = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let to = args.get(2).copied().unwrap_or(ScalarRef::Null);
            if text.is_null() || from.is_null() || to.is_null() {
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let from_str = scalar_to_text_string(from, dict).unwrap_or_default();
            let to_str = scalar_to_text_string(to, dict).unwrap_or_default();
            if from_str.is_empty() {
                return Ok(Value::Text(text_str));
            }
            Ok(Value::Text(text_str.replace(&from_str, &to_str)))
        }
        "trim" | "btrim" | "ltrim" | "rtrim" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            if text.is_null() {
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let chars_arg = args.get(1).copied();
            if matches!(chars_arg, Some(s) if s.is_null()) {
                return Ok(Value::Null);
            }
            let set: Vec<char> = match chars_arg {
                None => vec![' '],
                Some(s) => scalar_to_text_string(s, dict)
                    .unwrap_or_default()
                    .chars()
                    .collect(),
            };
            let trimmed = match name {
                "ltrim" => text_str.trim_start_matches(|c: char| set.contains(&c)),
                "rtrim" => text_str.trim_end_matches(|c: char| set.contains(&c)),
                _ => text_str.trim_matches(|c: char| set.contains(&c)),
            };
            Ok(Value::Text(trimmed.to_string()))
        }
        "strpos" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let needle = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if text.is_null() || needle.is_null() {
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let needle_str = scalar_to_text_string(needle, dict).unwrap_or_default();
            if needle_str.is_empty() {
                return Ok(Value::Long(1));
            }
            let hay: Vec<char> = text_str.chars().collect();
            let needle_chars: Vec<char> = needle_str.chars().collect();
            if needle_chars.len() > hay.len() {
                return Ok(Value::Long(0));
            }
            for i in 0..=(hay.len() - needle_chars.len()) {
                if hay[i..i + needle_chars.len()] == needle_chars[..] {
                    return Ok(Value::Long(i as i64 + 1));
                }
            }
            Ok(Value::Long(0))
        }
        "left" | "right" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let count = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if text.is_null() || count.is_null() {
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let n = match count {
                ScalarRef::Long(v) => v,
                _ => return Err(Error::TypeError(format!("{name} count must be a long"))),
            };
            let chars: Vec<char> = text_str.chars().collect();
            let len = chars.len() as i64;
            let slice: &[char] = if name == "left" {
                let take = if n >= 0 { n.min(len) } else { (len + n).max(0) };
                &chars[..take as usize]
            } else if n >= 0 {
                let take = n.min(len);
                &chars[(len - take) as usize..]
            } else {
                let drop = (-n).min(len);
                &chars[drop as usize..]
            };
            Ok(Value::Text(slice.iter().collect()))
        }
        "to_json" | "to_jsonb" => {
            // PostgreSQL `to_json`/`to_jsonb` of a scalar: numbers and
            // booleans stay JSON scalars, everything else (including text)
            // is escaped into a JSON string. A value already typed json or
            // jsonb is inserted verbatim (canonicalised for jsonb).
            let canonical = name == "to_jsonb";
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            let xt = arg_tys.first().copied().unwrap_or(SqlType::Null);
            let value = x.to_value(dict);
            Ok(Value::Text(super::super::json_value::sql_to_json(
                &value,
                xt,
                xt == SqlType::Json || xt == SqlType::Jsonb,
                canonical,
            )?))
        }
        "json_build_object" | "jsonb_build_object" => {
            // Variadic alternating key/value pairs. Keys are coerced to text,
            // values converted as per to_json/to_jsonb — except a value
            // already carrying json/jsonb type, which is inserted verbatim.
            let canonical = name == "jsonb_build_object";
            if !args.len().is_multiple_of(2) {
                return Err(Error::TypeError(format!(
                    "{name} requires an even number of arguments"
                )));
            }
            let mut members: Vec<(String, String)> = Vec::with_capacity(args.len() / 2);
            for (i, pair) in args.chunks(2).enumerate() {
                // Object keys may not be NULL (same rule and SQLSTATE as
                // json_object_agg); a NULL value is fine and becomes null.
                let key = scalar_to_text_string(pair[0], dict).ok_or_else(|| {
                    Error::TypeError(format!("null value not allowed as {name} object key"))
                })?;
                let vt = arg_tys.get(2 * i + 1).copied().unwrap_or(SqlType::Null);
                let fragment = super::super::json_value::sql_to_json(
                    &pair[1].to_value(dict),
                    vt,
                    vt == SqlType::Json || vt == SqlType::Jsonb,
                    canonical,
                )?;
                // Last duplicate key wins, as in PostgreSQL.
                if let Some(existing) = members.iter_mut().find(|(k, _)| *k == key) {
                    existing.1 = fragment;
                } else {
                    members.push((key, fragment));
                }
            }
            if canonical {
                members.sort_by(|a, b| {
                    a.0.len()
                        .cmp(&b.0.len())
                        .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
                });
            }
            let mut out = String::from("{");
            for (i, (key, fragment)) in members.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                super::super::json_value::escape_json_string(key, &mut out);
                out.push_str(if canonical { ": " } else { " : " });
                out.push_str(fragment);
            }
            out.push('}');
            Ok(Value::Text(out))
        }
        "json_extract_path"
        | "jsonb_extract_path"
        | "json_extract_path_text"
        | "jsonb_extract_path_text" => {
            if args.len() < 2 {
                return Err(Error::TypeError(format!(
                    "{name} requires at least 2 arguments"
                )));
            }
            let text = match scalar_to_text_string(args[0], dict) {
                None => return Ok(Value::Null),
                Some(t) => t,
            };
            let mut path: Vec<super::super::json_value::PathStep> = Vec::new();
            for step in &args[1..] {
                if let Some(i) = scalar_as_i64(*step) {
                    path.push(super::super::json_value::PathStep::Index(i));
                } else {
                    match scalar_to_text_string(*step, dict) {
                        Some(k) => path.push(super::super::json_value::PathStep::Key(k)),
                        None => return Ok(Value::Null),
                    }
                }
            }
            let found = super::super::json_value::extract_from_text(&text, &path)?;
            let as_text = name.ends_with("_text");
            Ok(match found {
                None => Value::Null,
                Some(ref v) if as_text => {
                    super::super::json_value::as_text(v).map_or(Value::Null, Value::Text)
                }
                Some(v) => Value::Text(if name.starts_with("jsonb") {
                    v.to_jsonb_text()
                } else {
                    v.to_json_text()
                }),
            })
        }
        "__json_get" | "__json_get_text" => {
            // Internal helpers for the `->` / `->>` operators.
            let text = match scalar_to_text_string(args[0], dict) {
                None => return Ok(Value::Null),
                Some(t) => t,
            };
            let step = match args.get(1).copied().unwrap_or(ScalarRef::Null) {
                ScalarRef::Null => return Ok(Value::Null),
                ScalarRef::Long(i) => super::super::json_value::PathStep::Index(i),
                s => match scalar_to_text_string(s, dict) {
                    Some(t) => super::super::json_value::PathStep::Key(t),
                    None => return Ok(Value::Null),
                },
            };
            let found = super::super::json_value::extract_from_text(&text, &[step])?;
            let as_text = name == "__json_get_text";
            Ok(match found {
                None => Value::Null,
                Some(ref v) if as_text => {
                    super::super::json_value::as_text(v).map_or(Value::Null, Value::Text)
                }
                Some(v) => Value::Text(v.to_json_text()),
            })
        }
        "__json_exists" | "__json_exists_any" | "__json_exists_all" => {
            // Internal helpers for the jsonb `?`/`?|`/`?&` operators.
            // NULL on either side yields NULL; NULL array elements in
            // `?|`/`?&` are ignored (PostgreSQL behaviour, probed).
            let text = match scalar_to_text_string(args[0], dict) {
                None => return Ok(Value::Null),
                Some(t) => t,
            };
            let rhs = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if rhs.is_null() {
                return Ok(Value::Null);
            }
            let root = super::super::json_value::parse_json(&text)?;
            if name == "__json_exists" {
                let key = match scalar_to_text_string(rhs, dict) {
                    None => return Ok(Value::Null),
                    Some(k) => k,
                };
                Ok(Value::Bool(super::super::json_value::jsonb_exists_key(
                    &root, &key,
                )))
            } else {
                let rhs_text = scalar_to_text_string(rhs, dict).unwrap_or_default();
                let elems = super::super::array_value::parse(&rhs_text).ok_or_else(|| {
                    Error::TypeError(format!("malformed array literal: {rhs_text:?}"))
                })?;
                let keys: Vec<&str> = elems.iter().filter_map(|e| e.as_deref()).collect();
                let hit = if name == "__json_exists_any" {
                    keys.iter()
                        .any(|k| super::super::json_value::jsonb_exists_key(&root, k))
                } else {
                    keys.iter()
                        .all(|k| super::super::json_value::jsonb_exists_key(&root, k))
                };
                Ok(Value::Bool(hit))
            }
        }
        "__json_contains" => {
            // Internal helper for the jsonb `@>`/`<@` operators.
            let (Some(lt), Some(rt)) = (
                scalar_to_text_string(args[0], dict),
                scalar_to_text_string(args.get(1).copied().unwrap_or(ScalarRef::Null), dict),
            ) else {
                return Ok(Value::Null);
            };
            let a = super::super::json_value::parse_json(&lt)?;
            let b = super::super::json_value::parse_json(&rt)?;
            Ok(Value::Bool(super::super::json_value::jsonb_contains(
                &a, &b,
            )))
        }
        "__json_get_path" | "__json_get_path_text" => {
            // Internal helpers for the jsonb `#>`/`#>>` operators: the
            // right operand is a text[] path.
            let text = match scalar_to_text_string(args[0], dict) {
                None => return Ok(Value::Null),
                Some(t) => t,
            };
            let rhs = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if rhs.is_null() {
                return Ok(Value::Null);
            }
            let rhs_text = scalar_to_text_string(rhs, dict).unwrap_or_default();
            let elems = super::super::array_value::parse(&rhs_text).ok_or_else(|| {
                Error::TypeError(format!("malformed array literal: {rhs_text:?}"))
            })?;
            if elems.iter().any(|e| e.is_none()) {
                return Ok(Value::Null);
            }
            let path: Vec<super::super::json_value::PathStep> = elems
                .into_iter()
                .map(|e| {
                    super::super::json_value::PathStep::Key(e.expect("checked non-null above"))
                })
                .collect();
            let found = super::super::json_value::extract_from_text(&text, &path)?;
            Ok(match found {
                None => Value::Null,
                Some(ref v) if name == "__json_get_path_text" => {
                    super::super::json_value::as_text(v).map_or(Value::Null, Value::Text)
                }
                Some(v) => Value::Text(v.to_jsonb_text()),
            })
        }
        other => match apply_extra(other, args, arg_tys, ty, dict, now_ns)? {
            Some(value) => Ok(value),
            None => Err(Error::Unsupported(format!("function {other}"))),
        },
    }
}
