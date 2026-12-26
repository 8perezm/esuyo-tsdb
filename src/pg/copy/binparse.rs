use super::*;

pub(crate) struct BinaryParser {
    pub(super) buffer: Vec<u8>,
    pub(super) header_parsed: bool,
    pub(super) finished: bool,
    /// 0xFF bytes of PostgreSQL's optional 4-byte (-1) file trailer
    /// consumed after the 2-byte row terminator, across chunks.
    pub(super) trailer_bytes: u8,
}

// --- binary -----------------------------------------------------------------

pub(super) const BINARY_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\x00";

fn decode_binary_field<'a>(def: &ColumnDef, bytes: &'a [u8]) -> Result<RawScalar<'a>, ErrorInfo> {
    match def.ty {
        ColumnType::Bool => {
            if bytes.len() != 1 {
                return Err(data_err(format!(
                    "invalid binary boolean for column {:?}",
                    def.name
                )));
            }
            match bytes[0] {
                0 => Ok(RawScalar::Bool(false)),
                1 => Ok(RawScalar::Bool(true)),
                b => Err(data_err(format!(
                    "invalid binary boolean for column {:?}: {b}",
                    def.name
                ))),
            }
        }
        ColumnType::Short => {
            if bytes.len() != 2 {
                return Err(data_err(format!(
                    "invalid binary smallint for column {:?}",
                    def.name
                )));
            }
            Ok(RawScalar::Long(
                i16::from_be_bytes([bytes[0], bytes[1]]) as i64
            ))
        }
        ColumnType::Int => {
            if bytes.len() != 4 {
                return Err(data_err(format!(
                    "invalid binary integer for column {:?}",
                    def.name
                )));
            }
            Ok(RawScalar::Long(
                i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as i64,
            ))
        }
        ColumnType::Long => {
            let v: i64 = match bytes.len() {
                2 => i16::from_be_bytes([bytes[0], bytes[1]]) as i64,
                4 => i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as i64,
                8 => i64::from_be_bytes([
                    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
                ]),
                _ => {
                    return Err(data_err(format!(
                        "invalid binary long for column {:?}",
                        def.name
                    )))
                }
            };
            Ok(RawScalar::Long(v))
        }
        ColumnType::Real => {
            if bytes.len() != 4 {
                return Err(data_err(format!(
                    "invalid binary real for column {:?}",
                    def.name
                )));
            }
            Ok(RawScalar::Float(
                f32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as f64,
            ))
        }
        ColumnType::Float => {
            let v: f64 = match bytes.len() {
                4 => f32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as f64,
                8 => f64::from_be_bytes([
                    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
                ]),
                _ => {
                    return Err(data_err(format!(
                        "invalid binary double for column {:?}",
                        def.name
                    )))
                }
            };
            Ok(RawScalar::Float(v))
        }
        ColumnType::Timestamp => {
            // Binary DATE is PostgreSQL's signed 4-byte day count
            // (days since 2000-01-01); accept it for DATE columns
            // (the legacy 8-byte µs form stays accepted too).
            if def.is_date() && bytes.len() == 4 {
                let days = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                let ns = crate::sql::value::pg_days_to_date_ns(days).map_err(|_| {
                    data_err(format!("date out of range for column {:?}", def.name))
                })?;
                return Ok(RawScalar::Date(ns));
            }
            if bytes.len() != 8 {
                return Err(data_err(format!(
                    "invalid binary timestamp for column {:?}",
                    def.name
                )));
            }
            let us = i64::from_be_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            const PG_EPOCH_US: i64 = 946_684_800_000_000;
            // Binary TIME is microseconds since midnight (no epoch
            // shift); TIMESTAMPTZ shares the TIMESTAMP wire form.
            let ns = if def.is_time() {
                us.checked_mul(1_000)
                    .filter(|v| *v != i64::MIN)
                    .ok_or_else(|| data_err("time out of range in COPY binary"))?
            } else {
                us.checked_add(PG_EPOCH_US)
                    .and_then(|v| v.checked_mul(1_000))
                    .filter(|v| *v != i64::MIN)
                    .ok_or_else(|| data_err("timestamp out of range in COPY binary"))?
            };
            // binary COPY fields already carry the *target*
            // kind's wire value (instant µs for TIMESTAMPTZ, wall µs
            // for TIMESTAMP, day count for DATE) — tag by def so the
            // ingest assignment cast stays the identity.
            Ok(if def.is_timestamptz() {
                RawScalar::TimestampTz(ns)
            } else if def.is_date() && !def.is_time() {
                RawScalar::Date(ns)
            } else {
                RawScalar::Timestamp(ns)
            })
        }
        ColumnType::Symbol => {
            if bytes.contains(&0) {
                return Err(data_err("invalid NUL byte in COPY binary data"));
            }
            let s = std::str::from_utf8(bytes).map_err(|_| utf8_err())?;
            Ok(RawScalar::Text(s))
        }
        ColumnType::Numeric => {
            let d = Decimal::from_pg_binary(bytes).map_err(|e| {
                data_err(format!(
                    "invalid binary numeric for column {:?}: {e}",
                    def.name
                ))
            })?;
            Ok(RawScalar::Numeric(d))
        }
        ColumnType::Uuid => {
            let u = crate::uuid::Uuid::from_binary(bytes)
                .and_then(|u| u.checked())
                .map_err(|_| data_err(format!("invalid binary uuid for column {:?}", def.name)))?;
            Ok(RawScalar::Uuid(u))
        }
    }
}

impl BinaryParser {
    pub(super) fn feed(&mut self, data: &[u8], state: &mut CopyInState) -> Result<(), ErrorInfo> {
        if self.finished {
            // PostgreSQL appends a 4-byte -1 file trailer after the
            // 2-byte row terminator; accept it (possibly split across
            // CopyData messages), but nothing beyond it.
            let total = self.trailer_bytes as usize + data.len();
            return if total <= 4 && data.iter().all(|&b| b == 0xFF) {
                self.trailer_bytes = total as u8;
                Ok(())
            } else {
                Err(after_eof_err())
            };
        }
        self.buffer.extend_from_slice(data);
        let mut pos = 0usize;
        let mut spans: Vec<Option<(usize, usize)>> = Vec::new();
        let mut fields: Vec<RawScalar<'_>> = Vec::new();
        loop {
            if !self.header_parsed {
                let avail = self.buffer.len() - pos;
                if avail < BINARY_HEADER.len() + 8 {
                    break;
                }
                if &self.buffer[pos..pos + BINARY_HEADER.len()] != BINARY_HEADER {
                    self.buffer.drain(..pos);
                    return Err(data_err("invalid COPY binary header"));
                }
                let base = pos + BINARY_HEADER.len();
                let ext_len = i32::from_be_bytes([
                    self.buffer[base + 4],
                    self.buffer[base + 5],
                    self.buffer[base + 6],
                    self.buffer[base + 7],
                ]);
                if ext_len < 0 {
                    self.buffer.drain(..pos);
                    return Err(data_err("invalid COPY binary header extension length"));
                }
                let total = BINARY_HEADER.len() + 8 + ext_len as usize;
                if total > MAX_INCOMPLETE_COPY_BYTES {
                    self.buffer.drain(..pos);
                    return Err(copy_too_large_err("binary header"));
                }
                if avail < total {
                    break;
                }
                pos += total;
                self.header_parsed = true;
                continue;
            }
            if self.buffer.len() - pos < 2 {
                break;
            }
            // A binary header may only appear at the very start of
            // the stream. A repeated header at a row boundary is a
            // protocol violation, not a row with 20551 fields (and
            // a split-across-CopyData prefix simply waits for the
            // rest of the row/header to arrive).
            {
                let remaining = &self.buffer[pos..];
                if remaining.len() >= BINARY_HEADER.len() && remaining.starts_with(BINARY_HEADER) {
                    self.buffer.drain(..pos);
                    return Err(proto_err("unexpected COPY binary header mid-stream"));
                }
                if remaining.len() < BINARY_HEADER.len()
                    && remaining.len() >= 2
                    && BINARY_HEADER.starts_with(remaining)
                {
                    break;
                }
            }
            let nfields = i16::from_be_bytes([self.buffer[pos], self.buffer[pos + 1]]);
            if nfields == -1 {
                self.finished = true;
                // PostgreSQL's optional 4-byte -1 file trailer may
                // follow in this same chunk; anything past it (e.g. a
                // whole second header+rows+trailer in one CopyData)
                // is data after EOF — never silent data loss.
                let extra = &self.buffer[pos + 2..];
                let ok = extra.len() <= 4 && extra.iter().all(|&b| b == 0xFF);
                self.trailer_bytes = extra.len() as u8;
                self.buffer.clear();
                return if ok { Ok(()) } else { Err(after_eof_err()) };
            }
            if nfields < 0 {
                self.buffer.drain(..pos);
                return Err(data_err("invalid field count in COPY binary"));
            }
            // Binary has no physical lines; report the 1-based row index.
            state.line_no += 1;
            if nfields as usize > state.target_defs.len() {
                self.buffer.drain(..pos);
                return Err(data_err(
                    "extra data after last expected column in COPY binary",
                ));
            }
            // Scan the row without consuming.
            let mut offset = pos + 2;
            let mut complete = true;
            spans.clear();
            for _ in 0..nfields {
                if self.buffer.len() < offset + 4 {
                    complete = false;
                    break;
                }
                let flen = i32::from_be_bytes([
                    self.buffer[offset],
                    self.buffer[offset + 1],
                    self.buffer[offset + 2],
                    self.buffer[offset + 3],
                ]);
                offset += 4;
                if flen == -1 {
                    spans.push(None);
                } else if flen < 0 {
                    self.buffer.drain(..pos);
                    return Err(data_err("invalid field length in COPY binary"));
                } else {
                    let flen = flen as usize;
                    if flen > MAX_INCOMPLETE_COPY_BYTES {
                        self.buffer.drain(..pos);
                        return Err(copy_too_large_err("binary field"));
                    }
                    if self.buffer.len() < offset + flen {
                        complete = false;
                        break;
                    }
                    spans.push(Some((offset, flen)));
                    offset += flen;
                }
            }
            if !complete {
                break;
            }
            if spans.len() != state.target_defs.len() {
                self.buffer.drain(..pos);
                let msg = if spans.len() < state.target_defs.len() {
                    "missing data for column in COPY binary"
                } else {
                    "extra data after last expected column in COPY binary"
                };
                return Err(data_err(msg));
            }
            fields.clear();
            for (i, span) in spans.iter().enumerate() {
                match span {
                    None => fields.push(RawScalar::Null),
                    Some((start, len)) => {
                        let bytes = &self.buffer[*start..*start + *len];
                        match decode_binary_field(&state.target_defs[i], bytes) {
                            Ok(v) => fields.push(v),
                            Err(e) => {
                                self.buffer.drain(..pos);
                                return Err(located_copy_err(
                                    state,
                                    &e,
                                    Some(&state.target_defs[i].name),
                                    None,
                                ));
                            }
                        }
                    }
                }
            }
            let result = push_row_fields(state, &mut fields);
            pos = offset;
            if let Err(e) = result {
                self.buffer.drain(..pos);
                return Err(e);
            }
        }
        if pos > 0 {
            self.buffer.drain(..pos);
        }
        if self.buffer.len() > MAX_INCOMPLETE_COPY_BYTES {
            self.buffer.clear();
            return Err(copy_too_large_err("binary row"));
        }
        Ok(())
    }

    pub(super) fn finish(&mut self, state: &mut CopyInState) -> Result<(), ErrorInfo> {
        let _ = state;
        if !self.header_parsed {
            // PostgreSQL reads the 11-byte signature unconditionally
            // (`ReceiveCopyBinaryHeader`): an empty stream is a
            // signature error, not a successful zero-row COPY. A
            // partial signature/flags/length is likewise truncated.
            return Err(data_err(if self.buffer.is_empty() {
                "COPY file signature not recognized"
            } else {
                "truncated COPY binary header"
            }));
        }
        if !self.finished && !self.buffer.is_empty() {
            return Err(data_err("truncated COPY binary row"));
        }
        Ok(())
    }
}
