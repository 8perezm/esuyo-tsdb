use super::*;

/// Encode all rows; the first returned chunk carries the binary
/// header / CSV header, folded into the first data row. For a zero-row
/// COPY the header is emitted as its own chunk so the stream still
/// carries the framing bytes PostgreSQL sends (see the empty-COPY
/// handling in `pg/mod.rs`, which bypasses pgwire's CopyData row
/// counting to keep the tag at `COPY 0`). Retained as the reference
/// implementation: production COPY TO uses [`encode_copy_out_rs`],
/// and tests assert byte-equality.
#[allow(dead_code)]
pub(crate) fn encode_copy_out(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rows: &[Vec<Value>],
    cancel: Option<&crate::CancelToken>,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    crate::sql::cancel::check_token(cancel)?;
    if let Some(name) = spec.unknown_force_quote_column(defs) {
        return Err(crate::Error::UnknownColumn(name));
    }
    let mut chunks: Vec<Vec<u8>> = Vec::with_capacity(rows.len() + 1);
    let mut prefix: Vec<u8> = Vec::new();
    match spec.format {
        CopyFormat::Binary => {
            prefix.extend_from_slice(BINARY_HEADER);
            prefix.extend_from_slice(&0i32.to_be_bytes());
            prefix.extend_from_slice(&0i32.to_be_bytes());
        }
        CopyFormat::Text | CopyFormat::Csv => {
            if spec.header {
                prefix.extend_from_slice(encode_header_line(spec, defs).as_bytes());
            }
        }
    }
    for (ri, row) in rows.iter().enumerate() {
        if ri & 4095 == 0 {
            crate::sql::cancel::check_token(cancel)?;
        }
        let mut chunk = Vec::new();
        if !prefix.is_empty() {
            chunk.extend_from_slice(&prefix);
            prefix.clear();
        }
        match spec.format {
            CopyFormat::Binary => {
                chunk.extend_from_slice(&(defs.len() as i16).to_be_bytes());
                for (i, def) in defs.iter().enumerate() {
                    let value = row.get(i).cloned().unwrap_or(Value::Null);
                    encode_field_binary(&mut chunk, def, &value);
                }
            }
            CopyFormat::Text => {
                let mut line = String::new();
                let delim = spec.delimiter.chars().next().unwrap_or('\t');
                for (i, value) in row.iter().enumerate() {
                    if i > 0 {
                        line.push(delim);
                    }
                    match value.to_text() {
                        None => line.push_str(&spec.null_str),
                        Some(text) => escape_text_value(&mut line, &text, delim),
                    }
                }
                line.push('\n');
                chunk.extend_from_slice(line.as_bytes());
            }
            CopyFormat::Csv => {
                let mut line = String::new();
                encode_csv_row(spec, defs, row, &mut line);
                chunk.extend_from_slice(line.as_bytes());
            }
        }
        chunks.push(chunk);
    }
    if !prefix.is_empty() {
        // Zero-row COPY: the header is the whole stream. Keep it so
        // CSV HEADER / binary clients receive PostgreSQL's framing.
        chunks.push(prefix);
    }
    Ok(chunks)
}

#[allow(dead_code)] // reference form used by the byte-equality tests
fn encode_csv_row_rs(spec: &CopySpec, rs: &crate::ResultSet, row_idx: usize, out: &mut String) {
    encode_csv_row_rs_precision(
        spec,
        &[],
        rs,
        row_idx,
        out,
        6,
        crate::sql::tz::current_interval_style(),
    );
}

fn encode_csv_row_rs_precision(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    row_idx: usize,
    out: &mut String,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) {
    // Dispatch once per row on FORCE_QUOTE presence (#246 round 2):
    // the `false` instantiation is the pre-FORCE_QUOTE loop verbatim
    // (no force locals, no extra parameter to `encode_csv_field`),
    // so the default CSV COPY TO path does the same work as main.
    if spec.force_quote.is_none() {
        encode_csv_row_rs_impl::<false>(spec, defs, rs, row_idx, out, digits, interval_style)
    } else {
        encode_csv_row_rs_impl::<true>(spec, defs, rs, row_idx, out, digits, interval_style)
    }
}

fn encode_csv_row_rs_impl<const FORCE: bool>(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    row_idx: usize,
    out: &mut String,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) {
    let delim = spec.delimiter.chars().next().unwrap_or(',');
    // FORCE_QUOTE resolution exists only in the `true`
    // instantiation; with `FORCE == false` both locals are const
    // (`false` / `None`) and every use below folds away.
    let force_all = FORCE && matches!(spec.force_quote, Some(ForceQuote::All));
    let force_cols: Option<&[String]> = match &spec.force_quote {
        Some(ForceQuote::Columns(names)) if FORCE => Some(names),
        _ => None,
    };
    for (i, col) in rs.columns.iter().enumerate() {
        if i > 0 {
            out.push(delim);
        }
        match cell_text_rs_precision(col, row_idx, digits, interval_style) {
            None => out.push_str(&spec.null_str),
            Some(text) => {
                let force = force_all
                    || match force_cols {
                        Some(names) => defs
                            .get(i)
                            .map(|d| names.iter().any(|n| n == &d.name))
                            .or_else(|| {
                                rs.column_names.get(i).map(|n| names.iter().any(|m| m == n))
                            })
                            .unwrap_or(false),
                        None => false,
                    };
                if force {
                    encode_csv_field::<true>(spec, &text, delim, out)
                } else {
                    encode_csv_field::<false>(spec, &text, delim, out)
                }
            }
        }
    }
    out.push('\n');
}

/// [`encode_copy_out`] over a [`crate::ResultSet`]: identical bytes,
/// but text/symbol cells encode from borrowed dictionary text
/// instead of materialising every row as `Vec<Value>` first.
#[allow(dead_code)] // reference form used by the byte-equality tests
pub(crate) fn encode_copy_out_rs(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    cancel: Option<&crate::CancelToken>,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    encode_copy_out_rs_precision(
        spec,
        defs,
        rs,
        cancel,
        6,
        crate::sql::tz::current_interval_style(),
    )
}

/// Parallel, columnar COPY OUT encoder. Encodes disjoint row ranges on
/// the rayon pool, one CopyData payload per row (unchanged framing and
/// row-count tag), and concatenates the groups in scan order so the byte
/// stream is identical to the serial encoder.
fn encode_copy_out_rs_bulk(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    cancel: Option<&crate::CancelToken>,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
    prefix: Vec<u8>,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    use rayon::prelude::*;
    const JOB_ROWS: usize = 4096;
    let nrows = rs.row_count();
    let jobs: Vec<(usize, usize)> = (0..nrows)
        .step_by(JOB_ROWS)
        .map(|s| (s, (s + JOB_ROWS).min(nrows)))
        .collect();
    // Formatting reads session state (zone, datestyle/intervalstyle
    // rendering) that pool workers do not inherit (#252): capture
    // once on this thread, re-enter per 4096-row job.
    let stmt_ctx = crate::sql::stmt_context::StmtContext::capture();
    let groups: Vec<std::result::Result<Vec<Vec<u8>>, crate::Error>> = jobs
        .par_iter()
        .map(|&(start, end)| {
            let _ctx_guard = stmt_ctx.enter();
            crate::sql::cancel::check_token(cancel)?;
            let mut rows: Vec<Vec<u8>> = Vec::with_capacity(end - start);
            for ri in start..end {
                if (ri - start) & 1023 == 0 {
                    crate::sql::cancel::check_token(cancel)?;
                }
                let mut chunk = Vec::with_capacity(96);
                match spec.format {
                    CopyFormat::Binary => {
                        chunk.extend_from_slice(&(defs.len() as i16).to_be_bytes());
                        for (ci, def) in defs.iter().enumerate() {
                            match rs.columns.get(ci) {
                                Some(col) => encode_field_binary_rs(&mut chunk, def, col, ri),
                                None => encode_field_binary(&mut chunk, def, &Value::Null),
                            }
                        }
                    }
                    CopyFormat::Text => {
                        let delim = spec.delimiter.chars().next().unwrap_or('\t');
                        for (ci, col) in rs.columns.iter().enumerate() {
                            if ci > 0 {
                                push_char_bytes(&mut chunk, delim);
                            }
                            write_text_cell_bytes(
                                &mut chunk,
                                spec,
                                col,
                                ri,
                                digits,
                                interval_style,
                            );
                        }
                        chunk.push(b'\n');
                    }
                    CopyFormat::Csv => {
                        let mut line = String::with_capacity(96);
                        encode_csv_row_rs_precision(
                            spec,
                            defs,
                            rs,
                            ri,
                            &mut line,
                            digits,
                            interval_style,
                        );
                        chunk.extend_from_slice(line.as_bytes());
                    }
                }
                rows.push(chunk);
            }
            Ok(rows)
        })
        .collect();
    let mut chunks: Vec<Vec<u8>> = Vec::with_capacity(nrows + 1);
    for group in groups {
        chunks.extend(group?);
    }
    if !prefix.is_empty() {
        if chunks.is_empty() {
            chunks.push(prefix);
        } else {
            let mut first = prefix;
            first.extend_from_slice(&chunks[0]);
            chunks[0] = first;
        }
    }
    Ok(chunks)
}

/// [`encode_copy_out_rs`] with an explicit TIMESTAMP text precision
/// and intervalstyle (#267: style is explicit so no encoder thread —
/// serial, rayon bulk, or streaming producer — reads TLS session
/// state for INTERVAL cells; BINARY is style-free 16-byte fields).
pub(crate) fn encode_copy_out_rs_precision(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    cancel: Option<&crate::CancelToken>,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    crate::sql::cancel::check_token(cancel)?;
    if let Some(name) = spec.unknown_force_quote_column(defs) {
        return Err(crate::Error::UnknownColumn(name));
    }
    let nrows = rs.row_count();
    let mut chunks: Vec<Vec<u8>> = Vec::with_capacity(nrows + 1);
    let mut prefix: Vec<u8> = Vec::new();
    match spec.format {
        CopyFormat::Binary => {
            prefix.extend_from_slice(BINARY_HEADER);
            prefix.extend_from_slice(&0i32.to_be_bytes());
            prefix.extend_from_slice(&0i32.to_be_bytes());
        }
        CopyFormat::Text | CopyFormat::Csv => {
            if spec.header {
                prefix.extend_from_slice(encode_header_line(spec, defs).as_bytes());
            }
        }
    }
    // Large finite COPY (e.g. 10M rows) goes through the parallel
    // columnar encoder; small results keep the original serial loop.
    if nrows >= 8192 {
        return encode_copy_out_rs_bulk(spec, defs, rs, cancel, digits, interval_style, prefix);
    }
    for ri in 0..nrows {
        if ri & 4095 == 0 {
            crate::sql::cancel::check_token(cancel)?;
        }
        let mut chunk = Vec::new();
        if !prefix.is_empty() {
            chunk.extend_from_slice(&prefix);
            prefix.clear();
        }
        match spec.format {
            CopyFormat::Binary => {
                chunk.extend_from_slice(&(defs.len() as i16).to_be_bytes());
                for (i, def) in defs.iter().enumerate() {
                    match rs.columns.get(i) {
                        Some(col) => encode_field_binary_rs(&mut chunk, def, col, ri),
                        None => encode_field_binary(&mut chunk, def, &Value::Null),
                    }
                }
            }
            CopyFormat::Text => {
                let mut line = String::new();
                let delim = spec.delimiter.chars().next().unwrap_or('\t');
                for (i, col) in rs.columns.iter().enumerate() {
                    if i > 0 {
                        line.push(delim);
                    }
                    match cell_text_rs_precision(col, ri, digits, interval_style) {
                        None => line.push_str(&spec.null_str),
                        Some(text) => escape_text_value(&mut line, &text, delim),
                    }
                }
                line.push('\n');
                chunk.extend_from_slice(line.as_bytes());
            }
            CopyFormat::Csv => {
                let mut line = String::new();
                encode_csv_row_rs_precision(spec, defs, rs, ri, &mut line, digits, interval_style);
                chunk.extend_from_slice(line.as_bytes());
            }
        }
        chunks.push(chunk);
    }
    if !prefix.is_empty() {
        // Zero-row COPY: emit the header on its own so the stream has
        // PostgreSQL's framing bytes. The empty-COPY path in pg/mod.rs
        // writes the response itself so pgwire cannot count it as a row.
        chunks.push(prefix);
    }
    Ok(chunks)
}

/// Header payload for a COPY OUT stream: the binary file header, or
/// the text/CSV header line when `HEADER` was requested. The streaming
/// path creates this once and folds it into the first row chunk (or
/// sends it alone for a zero-row COPY), exactly like
/// [`encode_copy_out_rs`].
pub(crate) fn copy_out_initial_prefix(spec: &CopySpec, defs: &[ColumnDef]) -> Vec<u8> {
    let mut prefix: Vec<u8> = Vec::new();
    match spec.format {
        CopyFormat::Binary => {
            prefix.extend_from_slice(BINARY_HEADER);
            prefix.extend_from_slice(&0i32.to_be_bytes());
            prefix.extend_from_slice(&0i32.to_be_bytes());
        }
        CopyFormat::Text | CopyFormat::Csv => {
            if spec.header {
                prefix.extend_from_slice(encode_header_line(spec, defs).as_bytes());
            }
        }
    }
    prefix
}

/// Stream counterpart of [`encode_copy_out_rs`]: encode one bounded
/// chunk `ResultSet` into one CopyData payload per row. `prefix` is
/// carried across calls and moved into the first emitted row chunk.
/// The per-row match arms are deliberately identical to the
/// materialised encoder; tests assert byte equality for every format
/// and column type.
#[allow(dead_code)] // reference form used by the byte-equality tests
pub(crate) fn encode_copy_out_stream_chunk(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    prefix: &mut Vec<u8>,
    cancel: Option<&crate::CancelToken>,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    encode_copy_out_stream_chunk_precision(
        spec,
        defs,
        rs,
        prefix,
        cancel,
        6,
        crate::sql::tz::current_interval_style(),
    )
}

/// [`encode_copy_out_stream_chunk`] with an explicit TIMESTAMP
/// precision and intervalstyle (#267).
pub(crate) fn encode_copy_out_stream_chunk_precision(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    prefix: &mut Vec<u8>,
    cancel: Option<&crate::CancelToken>,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    crate::sql::cancel::check_token(cancel)?;
    if let Some(name) = spec.unknown_force_quote_column(defs) {
        return Err(crate::Error::UnknownColumn(name));
    }
    let nrows = rs.row_count();
    let mut chunks: Vec<Vec<u8>> = Vec::with_capacity(nrows + 1);
    for ri in 0..nrows {
        if ri & 4095 == 0 {
            crate::sql::cancel::check_token(cancel)?;
        }
        let mut chunk = Vec::new();
        if !prefix.is_empty() {
            chunk.append(prefix);
        }
        match spec.format {
            CopyFormat::Binary => {
                chunk.extend_from_slice(&(defs.len() as i16).to_be_bytes());
                for (i, def) in defs.iter().enumerate() {
                    match rs.columns.get(i) {
                        Some(col) => encode_field_binary_rs(&mut chunk, def, col, ri),
                        None => encode_field_binary(&mut chunk, def, &Value::Null),
                    }
                }
            }
            CopyFormat::Text => {
                let mut line = String::new();
                let delim = spec.delimiter.chars().next().unwrap_or('\t');
                for (i, col) in rs.columns.iter().enumerate() {
                    if i > 0 {
                        line.push(delim);
                    }
                    match cell_text_rs_precision(col, ri, digits, interval_style) {
                        None => line.push_str(&spec.null_str),
                        Some(text) => escape_text_value(&mut line, &text, delim),
                    }
                }
                line.push('\n');
                chunk.extend_from_slice(line.as_bytes());
            }
            CopyFormat::Csv => {
                let mut line = String::new();
                encode_csv_row_rs_precision(spec, defs, rs, ri, &mut line, digits, interval_style);
                chunk.extend_from_slice(line.as_bytes());
            }
        }
        chunks.push(chunk);
    }
    Ok(chunks)
}

/// The COPY header line. PostgreSQL encodes header names with the
/// same format as data rows (CSV names are CSV-quoted/escaped,
/// oracle-probed: a column named `a,b` dumps as `"a,b"` under CSV),
/// so the CSV header never goes through the text escaper.
pub(super) fn encode_header_line(spec: &CopySpec, defs: &[ColumnDef]) -> String {
    let mut line = String::new();
    if spec.format == CopyFormat::Csv {
        let delim = spec.delimiter.chars().next().unwrap_or(',');
        for (i, def) in defs.iter().enumerate() {
            if i > 0 {
                line.push(delim);
            }
            // Header names are never FORCE_QUOTE-forced (PG 18.7).
            encode_csv_field::<false>(spec, &def.name, delim, &mut line);
        }
        line.push('\n');
    } else {
        let names: Vec<String> = defs.iter().map(|d| d.name.clone()).collect();
        encode_text_row(
            spec,
            &names.iter().map(|n| Some(n.clone())).collect::<Vec<_>>(),
            &mut line,
        );
    }
    line
}

fn encode_text_row(spec: &CopySpec, fields: &[Option<String>], out: &mut String) {
    let delim = spec.delimiter.chars().next().unwrap_or('\t');
    for (i, field) in fields.iter().enumerate() {
        if i > 0 {
            out.push(delim);
        }
        match field {
            None => out.push_str(&spec.null_str),
            Some(text) => escape_text_value(out, text, delim),
        }
    }
    out.push('\n');
}

#[allow(dead_code)] // only called by `encode_copy_out` (reference/tests)
pub(super) fn encode_csv_row(spec: &CopySpec, defs: &[ColumnDef], row: &[Value], out: &mut String) {
    let delim = spec.delimiter.chars().next().unwrap_or(',');
    for (i, value) in row.iter().enumerate() {
        if i > 0 {
            out.push(delim);
        }
        match value.to_text() {
            None => out.push_str(&spec.null_str),
            Some(text) => {
                let force = defs
                    .get(i)
                    .map(|d| spec.force_quotes_column(&d.name))
                    .unwrap_or(false);
                if force {
                    encode_csv_field::<true>(spec, &text, delim, out)
                } else {
                    encode_csv_field::<false>(spec, &text, delim, out)
                }
            }
        }
    }
    out.push('\n');
}
