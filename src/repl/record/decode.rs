use super::*;

/// Decode one schema block: the legacy v2 layout (`v21 == false`,
/// typmods decode as unconstrained) or the v2.1 layout with the
/// per-column `[typmod i32]` field.
fn decode_schema(r: &mut Reader, v21: bool) -> Result<Vec<ColumnDef>> {
    let n = r.u32()? as usize;
    if n == 0 || n > 4096 {
        return Err(corrupt(format!("schema v2 column count {n} out of range")));
    }
    // Each column needs at least 10 bytes (len + type + id + tag);
    // v2.1 adds the 4-byte typmod.
    let min_col = if v21 { 14 } else { 10 };
    if n.checked_mul(min_col)
        .is_none_or(|need| need > r.remaining())
    {
        return Err(corrupt(format!(
            "schema v2 column count {n} exceeds remaining payload {} bytes",
            r.remaining()
        )));
    }
    let mut schema = Vec::with_capacity(n);
    for _ in 0..n {
        let name = r.string()?;
        let ty = tag_type(r.u8()?)?;
        let typmod = if v21 { r.i32()? } else { -1 };
        let id = r.u32()?;
        let tag = r.u8()?;
        let tag_ty = match tag {
            DEFAULT_TAG_NONE => None,
            DEFAULT_TAG_BOOL => Some(ColumnType::Bool),
            DEFAULT_TAG_LONG => Some(ColumnType::Long),
            DEFAULT_TAG_FLOAT => Some(ColumnType::Float),
            DEFAULT_TAG_SYMBOL => Some(ColumnType::Symbol),
            DEFAULT_TAG_TIMESTAMP => Some(ColumnType::Timestamp),
            DEFAULT_TAG_SHORT => Some(ColumnType::Short),
            DEFAULT_TAG_INT => Some(ColumnType::Int),
            DEFAULT_TAG_REAL => Some(ColumnType::Real),
            DEFAULT_TAG_NUMERIC => Some(ColumnType::Numeric),
            DEFAULT_TAG_UUID => Some(ColumnType::Uuid),
            // `NextVal` is legal on any integer-family column; the
            // concrete type is checked against `ty` in the default arm.
            DEFAULT_TAG_NEXTVAL => None,
            other => return Err(corrupt(format!("unknown column default tag {other}"))),
        };
        if let Some(want) = tag_ty {
            if want != ty {
                return Err(corrupt(format!(
                    "default tag {tag} for column {name:?} has type {want:?}, column is {ty:?}"
                )));
            }
        }
        let default = match tag {
            DEFAULT_TAG_NONE => None,
            DEFAULT_TAG_BOOL => {
                let b = r.u8()?;
                if b > 1 {
                    return Err(corrupt(format!("bad bool default byte {b}")));
                }
                Some(ColumnDefault::Bool(b == 1))
            }
            DEFAULT_TAG_SHORT => Some(ColumnDefault::Short(r.i16()?)),
            DEFAULT_TAG_INT => Some(ColumnDefault::Int(r.i32()?)),
            DEFAULT_TAG_LONG => Some(ColumnDefault::Long(r.i64()?)),
            DEFAULT_TAG_REAL => Some(ColumnDefault::Real(f32::from_bits(r.u32()?))),
            DEFAULT_TAG_FLOAT => Some(ColumnDefault::Float(f64::from_bits(r.u64()?))),
            DEFAULT_TAG_SYMBOL => Some(ColumnDefault::Symbol(r.string()?)),
            DEFAULT_TAG_TIMESTAMP => Some(ColumnDefault::Timestamp(r.i64()?)),
            DEFAULT_TAG_NUMERIC => Some(ColumnDefault::Numeric(
                crate::Decimal::parse(&r.string()?)
                    .map_err(|e| corrupt(format!("bad numeric default: {e}")))?,
            )),
            DEFAULT_TAG_UUID => {
                let bytes: [u8; 16] = r
                    .take(16)?
                    .try_into()
                    .map_err(|_| corrupt("bad uuid default in log"))?;
                Some(ColumnDefault::Uuid(crate::uuid::Uuid::from_bytes(bytes)))
            }
            DEFAULT_TAG_NEXTVAL => {
                if !matches!(ty, ColumnType::Short | ColumnType::Int | ColumnType::Long) {
                    return Err(corrupt(format!(
                        "nextval default tag for column {name:?} has non-integer type {ty:?}"
                    )));
                }
                Some(ColumnDefault::NextVal(r.u64()?))
            }
            _ => unreachable!("tag checked above"),
        };
        let mut def =
            ColumnDef::new(name, ty).map_err(|e| corrupt(format!("bad column def: {e}")))?;
        def.typmod = typmod;
        def.id = id;
        def.default = default;
        schema.push(def);
    }
    validate_schema(&schema).map_err(|e| corrupt(format!("invalid schema: {e}")))?;
    Ok(schema)
}

fn decode_primary_key(r: &mut Reader, schema: &[ColumnDef]) -> Result<Vec<u32>> {
    match r.u8()? {
        0 => Ok(Vec::new()),
        1 => {
            let count = r.u32()? as usize;
            if count == 0 || count > schema.len() {
                return Err(corrupt(format!(
                    "CreateTable primary key count {count} out of range"
                )));
            }
            if count.checked_mul(4).is_none_or(|need| need > r.remaining()) {
                return Err(corrupt(format!(
                    "CreateTable primary key count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut ids = Vec::with_capacity(count);
            for _ in 0..count {
                let id = r.u32()?;
                if id == 0 {
                    return Err(corrupt("CreateTable primary key id 0 is invalid"));
                }
                if !schema.iter().any(|c| c.id == id) {
                    return Err(corrupt(format!(
                        "CreateTable primary key id {id} not in schema"
                    )));
                }
                if ids.contains(&id) {
                    return Err(corrupt(format!(
                        "CreateTable primary key id {id} duplicated"
                    )));
                }
                ids.push(id);
            }
            Ok(ids)
        }
        other => Err(corrupt(format!("bad primary key flag {other}"))),
    }
}

fn decode_alter_op(r: &mut Reader) -> Result<AlterOp> {
    Ok(match r.u8()? {
        0 => AlterOp::AddColumn { id: r.u32()? },
        1 => AlterOp::DropColumn { id: r.u32()? },
        2 => {
            let dst_id = r.u32()?;
            let src_id = r.u32()?;
            AlterOp::CopyColumn { dst_id, src_id }
        }
        3 => {
            let id = r.u32()?;
            let using_sql = match r.u8()? {
                0 => None,
                1 => Some(r.string()?),
                other => return Err(corrupt(format!("bad RetypeColumn using flag {other}"))),
            };
            AlterOp::RetypeColumn { id, using_sql }
        }
        4 => {
            let col_id = match r.u8()? {
                0 => None,
                1 => Some(r.u32()?),
                other => return Err(corrupt(format!("bad SetClustered flag {other}"))),
            };
            AlterOp::SetClustered { col_id }
        }
        5 => AlterOp::SetSortedCol { id: r.u32()? },
        6 => AlterOp::ClearSortedCol { id: r.u32()? },
        7 => AlterOp::SetGrouped { id: r.u32()? },
        8 => AlterOp::ClearGrouped { id: r.u32()? },
        9 => {
            let id = r.u32()?;
            let expr = r.string()?;
            AlterOp::AddColumnExprDefault { id, expr }
        }
        10 => {
            let id = r.u32()?;
            let expr = r.string()?;
            AlterOp::AddColumnGenerated { id, expr }
        }
        other => return Err(corrupt(format!("unknown AlterOp tag {other}"))),
    })
}

/// Decode one column block (`[rows u32][ncols u32]` + per-column
/// `[tag u8][values…]`), shared by `Append` and `TxPartitionChunk`.
/// Allocation bounds mirror the Append Finding-7 guards: rows are
/// never allocated beyond what the remaining payload can hold.
fn decode_columns(r: &mut Reader) -> Result<Vec<ColumnData>> {
    let rows = r.u32()? as usize;
    let ncols = r.u32()? as usize;
    if ncols == 0 || ncols > 4096 {
        return Err(corrupt(format!("column block count {ncols} out of range")));
    }
    // Every column carries at least one byte per row, so
    // rows*ncols must fit the remaining payload before any
    // rows-sized allocation below.
    if rows
        .checked_mul(ncols)
        .is_none_or(|need| need > r.remaining())
    {
        return Err(corrupt(format!(
            "column block {rows} rows x {ncols} columns exceeds remaining payload {} bytes",
            r.remaining()
        )));
    }
    let mut columns = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let tag = r.u8()?;
        // Per-tag minimum bytes/row must also fit what's left.
        let min_per_row = match tag {
            TAG_NUMERIC_F16 | TAG_UUID => 16,
            TAG_LONG | TAG_FLOAT | TAG_TIMESTAMP | TAG_NUMERIC_F8 => 8,
            TAG_INTEGER | TAG_REAL | TAG_NUMERIC_VAR => 4,
            TAG_SMALLINT => 2,
            _ => 1,
        };
        if rows
            .checked_mul(min_per_row)
            .is_none_or(|need| need > r.remaining())
        {
            return Err(corrupt(format!(
                "column block data for {rows} rows exceeds remaining payload {} bytes",
                r.remaining()
            )));
        }
        let col = match tag {
            TAG_BOOL => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    let b = r.u8()?;
                    if b > crate::types::BOOL_NULL {
                        return Err(corrupt("bool value > 2 in log"));
                    }
                    v.push(b);
                }
                ColumnData::Bool(v)
            }
            TAG_SMALLINT => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i16()?);
                }
                ColumnData::Short(v)
            }
            TAG_INTEGER => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i32()?);
                }
                ColumnData::Int(v)
            }
            TAG_LONG => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i64()?);
                }
                ColumnData::Long(v)
            }
            TAG_REAL => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(f32::from_bits(r.u32()?));
                }
                ColumnData::Real(v)
            }
            TAG_FLOAT => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(f64::from_bits(r.u64()?));
                }
                ColumnData::Float(v)
            }
            TAG_NUMERIC_F8 => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i64()?);
                }
                ColumnData::Numeric8(v)
            }
            TAG_NUMERIC_F16 => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i128()?);
                }
                ColumnData::Numeric16(v)
            }
            TAG_NUMERIC_VAR => {
                let mut v = Vec::new();
                v.try_reserve(rows)
                    .map_err(|_| corrupt("column block numeric-var allocation too large"))?;
                for _ in 0..rows {
                    let len = r.u32()? as usize;
                    if len == 0 {
                        v.push(None);
                    } else {
                        let blob = r.take(len)?;
                        v.push(Some(crate::decimal::Decimal::from_var_blob(blob).map_err(
                            |e| corrupt(format!("bad numeric-var record: {e}")),
                        )?));
                    }
                }
                ColumnData::NumericVar(v)
            }
            TAG_TIMESTAMP => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i64()?);
                }
                ColumnData::Timestamp(v)
            }
            TAG_SYMBOL_STR => {
                // Vec<Option<String>> is 24 B/row against a
                // 1 B/row wire minimum; reserve fallibly so
                // an extreme record errors instead of aborting.
                let mut v = Vec::new();
                v.try_reserve(rows)
                    .map_err(|_| corrupt("column block symbol column allocation too large"))?;
                for _ in 0..rows {
                    let present = r.u8()?;
                    if present == 0 {
                        v.push(None);
                    } else if present == 1 {
                        let s = r.string()?;
                        if s.contains('\0') {
                            return Err(corrupt("symbol contains NUL in log"));
                        }
                        v.push(Some(s));
                    } else {
                        return Err(corrupt(format!("bad symbol presence byte {present}")));
                    }
                }
                ColumnData::SymbolStr(v)
            }
            TAG_UUID => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    let bytes: [u8; 16] = r
                        .take(16)?
                        .try_into()
                        .map_err(|_| corrupt("bad uuid column value in log"))?;
                    v.push(crate::uuid::Uuid::from_bytes(bytes));
                }
                ColumnData::Uuid(v)
            }
            other => return Err(corrupt(format!("unknown column tag {other}"))),
        };
        columns.push(col);
    }
    Ok(columns)
}

/// The pre-v2 CREATE_TABLE layout (design §5.1 backward-compatible
/// decode): `[name][count][name,type…][cluster flag?]` with no ids
/// or defaults. On success the schema's ids are assigned
/// positionally, exactly as a v1 `.schema` file parses. The reader
/// must be exhausted on return — callers use that exact-consumption
/// property to decide whether this layout applies at all.
fn decode_create_table_v1(r: &mut Reader) -> Result<RecordKind> {
    let name = r.string()?;
    check_name(&name)?;
    let n = r.u32()? as usize;
    if n == 0 || n > 4096 {
        return Err(corrupt(format!(
            "CreateTable column count {n} out of range"
        )));
    }
    let mut schema = Vec::with_capacity(n);
    for _ in 0..n {
        let cname = r.string()?;
        let ty = tag_type(r.u8()?)?;
        let def = ColumnDef::new(cname, ty).map_err(|e| corrupt(format!("bad column def: {e}")))?;
        schema.push(def);
    }
    validate_schema(&schema).map_err(|e| corrupt(format!("invalid schema: {e}")))?;
    // Phase 7a trailing [flag][name]; absent on pre-7a logs.
    let cluster_by = if r.remaining() > 0 {
        decode_cluster_flag(r, &schema)?
    } else {
        None
    };
    r.finish()?;
    normalize_column_ids(&mut schema);
    Ok(RecordKind::CreateTable {
        name,
        schema,
        cluster_by,
        primary_key: Vec::new(),
    })
}

/// The v2 CREATE_TABLE layout (design §5.1): `[marker][name]
/// [schema v2][cluster flag]`, always written by current encoders, so
/// the cluster flag is required here.
fn decode_create_table_v2(r: &mut Reader) -> Result<RecordKind> {
    // Decode ladder (NUMERIC-TYPES §4.3): try the legacy v2 layout
    // first, then v2.1, then v2.1+PK (keyed tables); each attempt
    // must consume the payload exactly, so pre-typmod and unkeyed
    // logs still replay byte-identically.
    let saved = r.pos;
    let mut try_body = |pos: usize, v21: bool, with_pk: bool| {
        let mut trial = Reader { buf: r.buf, pos };
        match decode_create_table_v2_body(&mut trial, v21, with_pk) {
            Ok(kind) => {
                r.pos = trial.pos;
                Some(Ok(kind))
            }
            Err(e) => {
                r.pos = saved;
                // Only fall through to the next rung on a clean
                // mismatch; remember the first error as the final
                // verdict if no rung matches.
                let _ = e;
                None
            }
        }
    };
    if let Some(kind) = try_body(saved, false, false) {
        return kind;
    }
    if let Some(kind) = try_body(saved, true, false) {
        return kind;
    }
    try_body(saved, true, true).unwrap_or_else(|| decode_create_table_v2_body(r, true, true))
}

pub(super) fn decode_create_table_v2_body(
    r: &mut Reader,
    v21: bool,
    with_pk: bool,
) -> Result<RecordKind> {
    if r.u32()? != CREATE_V2_MARKER {
        return Err(corrupt("bad CreateTable v2 marker".to_string()));
    }
    let name = r.string()?;
    check_name(&name)?;
    let schema = decode_schema(r, v21)?;
    let cluster_by = decode_cluster_flag(r, &schema)?;
    let primary_key = if with_pk {
        decode_primary_key(r, &schema)?
    } else {
        Vec::new()
    };
    r.finish()?;
    Ok(RecordKind::CreateTable {
        name,
        schema,
        cluster_by,
        primary_key,
    })
}

fn decode_alter_table_body(r: &mut Reader, v21: bool) -> Result<RecordKind> {
    let txid = r.u64()?;
    let table = r.string()?;
    check_name(&table)?;
    let expected_version = r.u64()?;
    let final_schema = decode_schema(r, v21)?;
    let final_cluster_by = decode_cluster_flag(r, &final_schema)?;
    let op_count = r.u32()? as usize;
    if op_count > 100_000 {
        return Err(corrupt(format!(
            "AlterTable op count {op_count} out of range"
        )));
    }
    // Each op needs at least 2 bytes (tag + flag/id byte).
    if op_count
        .checked_mul(2)
        .is_none_or(|need| need > r.remaining())
    {
        return Err(corrupt(format!(
            "AlterTable op count {op_count} exceeds remaining payload {} bytes",
            r.remaining()
        )));
    }
    let mut ops = Vec::with_capacity(op_count);
    for _ in 0..op_count {
        ops.push(decode_alter_op(r)?);
    }
    r.finish()?;
    Ok(RecordKind::AlterTable {
        txid,
        table,
        expected_version,
        final_schema,
        final_cluster_by,
        ops,
    })
}

pub fn decode_payload(kind_byte: u8, payload: &[u8]) -> Result<RecordKind> {
    // WAL frame format v2 sets bit 7 and v3 (issue #405) sets bit 6 of
    // the kind byte (see `crate::repl::log`); strip both flag bits.
    // Batch sub-entries carry raw kind bytes with neither flag set.
    let kind_byte = kind_byte & 0x3F;
    let mut r = Reader::new(payload);
    let kind = match kind_byte {
        KIND_NOOP => RecordKind::Noop,
        KIND_TERM_START => RecordKind::TermStart { term: r.u64()? },
        // Backward-compatible decode (design §5.1): the marker says
        // which layout this is. Current encoders always write v2.
        KIND_CREATE_TABLE => {
            if payload.starts_with(&CREATE_V2_MARKER.to_le_bytes()) {
                decode_create_table_v2(&mut r)?
            } else {
                decode_create_table_v1(&mut r)?
            }
        }
        KIND_DROP_TABLE => {
            let name = r.string()?;
            check_name(&name)?;
            RecordKind::DropTable { name }
        }
        KIND_APPEND => {
            let table = r.string()?;
            check_name(&table)?;
            let date_s = r.string()?;
            let date = Date::parse(&date_s)
                .map_err(|_| corrupt(format!("bad date in Append: {date_s:?}")))?;
            let start_row = r.u64()?;
            let columns = decode_columns(&mut r)?;
            RecordKind::Append {
                table,
                date,
                start_row,
                columns,
            }
        }
        KIND_CLOSE_PARTITION => {
            let table = r.string()?;
            check_name(&table)?;
            let date_s = r.string()?;
            let date = Date::parse(&date_s)
                .map_err(|_| corrupt(format!("bad date in ClosePartition: {date_s:?}")))?;
            RecordKind::ClosePartition { table, date }
        }
        KIND_SEAL_PARTITION => {
            let table = r.string()?;
            check_name(&table)?;
            let date_s = r.string()?;
            let date = Date::parse(&date_s)
                .map_err(|_| corrupt(format!("bad date in SealPartition: {date_s:?}")))?;
            // Trailing optional seal fence (absent on legacy logs).
            let (target_rows, expected_epoch) = if r.remaining() == 0 {
                (None, None)
            } else {
                match r.u8()? {
                    0 => (None, None),
                    1 => (Some(r.u64()?), Some(r.u64()?)),
                    flag => return Err(corrupt(format!("bad SealPartition fence flag {flag}"))),
                }
            };
            RecordKind::SealPartition {
                table,
                date,
                target_rows,
                expected_epoch,
            }
        }
        KIND_COMPRESS_PARTITION => {
            let table = r.string()?;
            check_name(&table)?;
            let date_s = r.string()?;
            let date = Date::parse(&date_s)
                .map_err(|_| corrupt(format!("bad date in CompressPartition: {date_s:?}")))?;
            RecordKind::CompressPartition {
                table,
                date,
                source_desc: r_layout_desc(&mut r)?,
                expected_desc: r_layout_desc(&mut r)?,
                suite: r.u32()?,
                plan_id: r.u32()?,
            }
        }
        KIND_VACUUM_PARTITION => {
            let table = r.string()?;
            check_name(&table)?;
            let date_s = r.string()?;
            let date = Date::parse(&date_s)
                .map_err(|_| corrupt(format!("bad date in VacuumPartition: {date_s:?}")))?;
            let source_desc = r_layout_desc(&mut r)?;
            let deleted_txid = match r.u8()? {
                0 => None,
                1 => Some(r.u64()?),
                flag => return Err(corrupt(format!("bad VacuumPartition deleted flag {flag}"))),
            };
            let deleted_count = r.u64()?;
            let updated_txid = match r.u8()? {
                0 => None,
                1 => Some(r.u64()?),
                flag => return Err(corrupt(format!("bad VacuumPartition updated flag {flag}"))),
            };
            let deleted_crc32c = r.u64()?;
            let updated_crc32c = r.u64()?;
            let post_body_rows = r.u64()?;
            let post_parted_crc = r.u32()?;
            // Trailing optional (#485): lowest tombstoned position
            // (absent on legacy logs).
            let deleted_min_pos = if r.remaining() == 0 {
                None
            } else {
                match r.u8()? {
                    0 => None,
                    1 => Some(r.u64()?),
                    flag => {
                        return Err(corrupt(format!(
                            "bad VacuumPartition deleted_min_pos flag {flag}"
                        )))
                    }
                }
            };
            RecordKind::VacuumPartition {
                table,
                date,
                source_desc,
                deleted_txid,
                deleted_count,
                updated_txid,
                deleted_crc32c,
                updated_crc32c,
                post_body_rows,
                post_parted_crc,
                deleted_min_pos,
            }
        }
        KIND_BATCH => {
            let count = r.u32()? as usize;
            if count == 0 || count > 100_000 {
                return Err(corrupt(format!("Batch entry count {count} out of range")));
            }
            // Each entry needs at least 5 bytes (kind u8 + len u32).
            if count.checked_mul(5).is_none_or(|need| need > r.remaining()) {
                return Err(corrupt(format!(
                    "Batch entry count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let sub_kind = r.u8()?;
                if sub_kind == KIND_BATCH {
                    return Err(corrupt("nested Batch entry in log record"));
                }
                let sub_len = r.u32()? as usize;
                let sub_payload = r.take(sub_len)?;
                let entry = decode_payload(sub_kind, sub_payload)?;
                entries.push(entry);
            }
            RecordKind::Batch { entries }
        }
        KIND_RAFT_MEMBERSHIP => {
            let len = r.u32()? as usize;
            if len > 16 * 1024 * 1024 {
                return Err(corrupt(format!(
                    "RaftMembership payload length {len} out of range"
                )));
            }
            let bytes = r.take(len)?.to_vec();
            RecordKind::RaftMembership { bytes }
        }
        KIND_TX_BEGIN => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            let purpose = TxPurpose::from_tag(r.u8()?)?;
            RecordKind::TxBegin {
                txid,
                table,
                schema_version,
                purpose,
            }
        }
        KIND_TX_CHUNK => {
            if payload.len() > TX_CHUNK_MAX_PAYLOAD {
                return Err(corrupt(format!(
                    "TxChunk payload {} exceeds cap {TX_CHUNK_MAX_PAYLOAD}",
                    payload.len()
                )));
            }
            let txid = r.u64()?;
            let chunk_seq = r.u64()?;
            let count = r.u32()? as usize;
            if count == 0 || count > 100_000 {
                return Err(corrupt(format!(
                    "TxChunk partition count {count} out of range"
                )));
            }
            // Each partition needs >= 21 bytes (date len+bytes,
            // placement, start_row, rows+ncols); bound the
            // allocation before reserving.
            if count.checked_mul(8).is_none_or(|need| need > r.remaining()) {
                return Err(corrupt(format!(
                    "TxChunk partition count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date = parse_date(&mut r, "TxChunk")?;
                let placement = TxPlacement::from_tag(r.u8()?)?;
                let start_row = r.u64()?;
                let columns = decode_columns(&mut r)?;
                partitions.push(TxPartitionChunk {
                    date,
                    placement,
                    start_row,
                    columns,
                });
            }
            RecordKind::TxChunk {
                txid,
                chunk_seq,
                partitions,
            }
        }
        KIND_TX_COMMIT => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            let count = r.u32()? as usize;
            if count > 100_000 {
                return Err(corrupt(format!(
                    "TxCommit partition count {count} out of range"
                )));
            }
            // Each partition needs >= 21 bytes (date, placement,
            // start_row, row_count); bound the allocation first.
            if count.checked_mul(8).is_none_or(|need| need > r.remaining()) {
                return Err(corrupt(format!(
                    "TxCommit partition count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date = parse_date(&mut r, "TxCommit")?;
                let placement = TxPlacement::from_tag(r.u8()?)?;
                let start_row = r.u64()?;
                let row_count = r.u64()?;
                partitions.push(TxPartitionCommit {
                    date,
                    placement,
                    start_row,
                    row_count,
                });
            }
            RecordKind::TxCommit {
                txid,
                table,
                schema_version,
                partitions,
            }
        }
        KIND_TX_ABORT => {
            let txid = r.u64()?;
            RecordKind::TxAbort { txid }
        }
        KIND_ALTER_TABLE => {
            // Same v2 → v2.1 decode ladder as CREATE_TABLE (the
            // final_schema rides the schema codec).
            let mut legacy = Reader {
                buf: r.buf,
                pos: r.pos,
            };
            match decode_alter_table_body(&mut legacy, false) {
                Ok(kind) => {
                    r.pos = legacy.pos;
                    kind
                }
                Err(_) => decode_alter_table_body(&mut r, true)?,
            }
        }
        KIND_RENAME_TABLE => {
            let txid = r.u64()?;
            let table_id = r.u64()?;
            let old_name = r.string()?;
            check_name(&old_name)?;
            let new_name = r.string()?;
            check_name(&new_name)?;
            RecordKind::RenameTable {
                txid,
                table_id,
                old_name,
                new_name,
            }
        }
        KIND_REPAIR_PARTITIONS => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            RecordKind::RepairPartitions {
                txid,
                table,
                schema_version,
            }
        }
        KIND_DELETE_COMMIT => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            let now_ns = r.u64()? as i64;
            let count = r.u32()? as usize;
            if count == 0 || count > 100_000 {
                return Err(corrupt(format!(
                    "DeleteCommit partition count {count} out of range"
                )));
            }
            // Every partition needs at least a date, 8+8+4+4+8+8 layout/
            // count fields and a u32 bitmap length (>= 41 bytes).
            if count
                .checked_mul(16)
                .is_none_or(|need| need > r.remaining())
            {
                return Err(corrupt(format!(
                    "DeleteCommit partition count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date = parse_date(&mut r, "DeleteCommit")?;
                let layout = LayoutDesc {
                    epoch: r.u64()?,
                    body_rows: r.u64()?,
                    parted_crc: r.u32()?,
                    body_crc: r.u32()?,
                    codec_crc: 0,
                };
                let snapshot_end = r.u64()?;
                let deleted_count = r.u64()?;
                let bitmap_len = r.u32()? as usize;
                let bitmap = r.take(bitmap_len)?.to_vec();
                partitions.push(DeletePartitionCommit {
                    date,
                    layout,
                    snapshot_end,
                    deleted_count,
                    bitmap,
                });
            }
            // Optional trailing codec_crc section (see encode):
            // absent in old logs (all zero), else exactly 4×count.
            if r.remaining() > 0 {
                if r.remaining() != count.saturating_mul(4) {
                    return Err(corrupt(format!(
                        "DeleteCommit trailing codec_crc bytes {} != {}",
                        r.remaining(),
                        count.saturating_mul(4)
                    )));
                }
                let mut partitions = partitions;
                for part in partitions.iter_mut() {
                    part.layout.codec_crc = r.u32()?;
                }
                return Ok(RecordKind::DeleteCommit {
                    txid,
                    table,
                    schema_version,
                    now_ns,
                    partitions,
                });
            }
            RecordKind::DeleteCommit {
                txid,
                table,
                schema_version,
                now_ns,
                partitions,
            }
        }
        KIND_DELETE_BEGIN | KIND_DELETE_COMMIT_MARKER => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            let now_ns = r.u64()? as i64;
            let count = r.u32()? as usize;
            if count == 0 || count > 100_000 {
                return Err(corrupt(format!(
                    "chunked DELETE partition count {count} out of range"
                )));
            }
            if count
                .checked_mul(16)
                .is_none_or(|need| need > r.remaining())
            {
                return Err(corrupt(format!(
                    "chunked DELETE partition count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date = parse_date(&mut r, "chunked DELETE")?;
                let layout = LayoutDesc {
                    epoch: r.u64()?,
                    body_rows: r.u64()?,
                    parted_crc: r.u32()?,
                    body_crc: r.u32()?,
                    codec_crc: 0,
                };
                let snapshot_end = r.u64()?;
                let deleted_count = r.u64()?;
                let bitmap_len = r.u64()?;
                partitions.push(DeletePartitionMeta {
                    date,
                    layout,
                    snapshot_end,
                    deleted_count,
                    bitmap_len,
                });
            }
            if r.remaining() > 0 {
                if r.remaining() != count.saturating_mul(4) {
                    return Err(corrupt(format!(
                        "chunked DELETE trailing codec_crc bytes {} != {}",
                        r.remaining(),
                        count.saturating_mul(4)
                    )));
                }
                for part in partitions.iter_mut() {
                    part.layout.codec_crc = r.u32()?;
                }
            }
            if kind_byte == KIND_DELETE_BEGIN {
                RecordKind::DeleteBegin {
                    txid,
                    table,
                    schema_version,
                    now_ns,
                    partitions,
                }
            } else {
                RecordKind::DeleteCommitMarker {
                    txid,
                    table,
                    schema_version,
                    now_ns,
                    partitions,
                }
            }
        }
        KIND_DELETE_CHUNK => {
            let txid = r.u64()?;
            let date = parse_date(&mut r, "DeleteChunk")?;
            let offset = r.u64()?;
            let len = r.u32()? as usize;
            if len > DELETE_CHUNK_MAX_BYTES {
                return Err(corrupt(format!(
                    "DeleteChunk length {len} exceeds cap {DELETE_CHUNK_MAX_BYTES}"
                )));
            }
            let bytes = r.take(len)?.to_vec();
            RecordKind::DeleteChunk {
                txid,
                date,
                offset,
                bytes,
            }
        }
        KIND_DELETE_ABORT => {
            let txid = r.u64()?;
            RecordKind::DeleteAbort { txid }
        }
        KIND_UPDATE_COMMIT => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            let now_ns = r.u64()? as i64;
            let count = r.u32()? as usize;
            if count == 0 || count > 100_000 {
                return Err(corrupt(format!(
                    "UpdateCommit partition count {count} out of range"
                )));
            }
            if count
                .checked_mul(16)
                .is_none_or(|need| need > r.remaining())
            {
                return Err(corrupt(format!(
                    "UpdateCommit partition count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date = parse_date(&mut r, "UpdateCommit")?;
                let layout = LayoutDesc {
                    epoch: r.u64()?,
                    body_rows: r.u64()?,
                    parted_crc: r.u32()?,
                    body_crc: r.u32()?,
                    codec_crc: r.u32()?,
                };
                let snapshot_end = r.u64()?;
                let patch_count = r.u32()? as usize;
                if patch_count == 0 || patch_count > 10_000 {
                    return Err(corrupt(format!(
                        "UpdateCommit patch count {patch_count} out of range"
                    )));
                }
                let mut patches = Vec::with_capacity(patch_count);
                for _ in 0..patch_count {
                    let column = r.string()?;
                    check_name(&column)?;
                    let n = r.u32()? as usize;
                    // positions are 4 bytes each; bound before alloc
                    if n.checked_mul(4)
                        .is_none_or(|need| need > r.remaining().saturating_add(64))
                    {
                        // still allow: decode_columns will also bound; but guard huge alloc
                        if n > 16_777_216 {
                            return Err(corrupt(format!(
                                "UpdateCommit patch positions {n} too large"
                            )));
                        }
                    }
                    let mut positions = Vec::with_capacity(n);
                    for _ in 0..n {
                        positions.push(r.u32()?);
                    }
                    // validate strictly increasing and < snapshot_end
                    for w in positions.windows(2) {
                        if w[0] >= w[1] {
                            return Err(corrupt("UpdateCommit positions not strictly increasing"));
                        }
                    }
                    if let Some(&last) = positions.last() {
                        if (last as u64) >= snapshot_end {
                            return Err(corrupt("UpdateCommit position >= snapshot_end"));
                        }
                    }
                    let cols = decode_columns(&mut r)?;
                    if cols.len() != 1 {
                        return Err(corrupt(format!(
                            "UpdateCommit patch column block has {} columns, expected 1",
                            cols.len()
                        )));
                    }
                    let values = cols.into_iter().next().unwrap();
                    if values.len() != positions.len() {
                        return Err(corrupt(format!(
                            "UpdateCommit patch for {column:?}: {} values vs {} positions",
                            values.len(),
                            positions.len()
                        )));
                    }
                    patches.push(UpdateColumnPatch {
                        column,
                        positions,
                        values,
                    });
                }
                partitions.push(UpdatePartitionCommit {
                    date,
                    layout,
                    snapshot_end,
                    patches,
                });
            }
            RecordKind::UpdateCommit {
                txid,
                table,
                schema_version,
                now_ns,
                partitions,
            }
        }
        KIND_TX_DML_COMMIT => {
            let txid = r.u64()?;
            let now_ns = r.u64()? as i64;
            let table_count = r.u32()? as usize;
            if table_count == 0 || table_count > 10_000 {
                return Err(corrupt(format!(
                    "TxDmlCommit table count {table_count} out of range"
                )));
            }
            let mut tables = Vec::with_capacity(table_count);
            for _ in 0..table_count {
                let table = r.string()?;
                check_name(&table)?;
                let schema_version = r.u64()?;
                let del_count = r.u32()? as usize;
                if del_count > 100_000 {
                    return Err(corrupt(format!(
                        "TxDmlCommit delete count {del_count} out of range"
                    )));
                }
                let mut deletes = Vec::with_capacity(del_count);
                for _ in 0..del_count {
                    let date = parse_date(&mut r, "TxDmlCommit")?;
                    let layout = r_layout_desc(&mut r)?;
                    let snapshot_end = r.u64()?;
                    let deleted_count = r.u64()?;
                    if deleted_count > snapshot_end {
                        return Err(corrupt("TxDmlCommit deleted_count > snapshot_end"));
                    }
                    let bitmap_len = r.u32()? as usize;
                    let max_bitmap = snapshot_end
                        .checked_add(7)
                        .map_or(usize::MAX, |v| (v / 8) as usize)
                        .max(1);
                    if bitmap_len > max_bitmap || bitmap_len > 16 * 1024 * 1024 {
                        return Err(corrupt(format!(
                            "TxDmlCommit bitmap len {bitmap_len} out of range"
                        )));
                    }
                    let bitmap = r.take(bitmap_len)?.to_vec();
                    if bitmap.is_empty() {
                        if deleted_count != snapshot_end {
                            return Err(corrupt(
                                "TxDmlCommit whole-mode deleted_count != snapshot_end",
                            ));
                        }
                    } else {
                        let expected = snapshot_end.div_ceil(8) as usize;
                        if bitmap.len() != expected {
                            return Err(corrupt(format!(
                                "TxDmlCommit bitmap len {} != expected {expected}",
                                bitmap.len()
                            )));
                        }
                    }
                    deletes.push(TxDmlDeletePartition {
                        date,
                        layout,
                        snapshot_end,
                        deleted_count,
                        bitmap,
                    });
                }
                let upd_count = r.u32()? as usize;
                if upd_count > 100_000 {
                    return Err(corrupt(format!(
                        "TxDmlCommit update count {upd_count} out of range"
                    )));
                }
                let mut updates = Vec::with_capacity(upd_count);
                for _ in 0..upd_count {
                    let date = parse_date(&mut r, "TxDmlCommit")?;
                    let layout = r_layout_desc(&mut r)?;
                    let snapshot_end = r.u64()?;
                    let patch_count = r.u32()? as usize;
                    if patch_count == 0 || patch_count > 10_000 {
                        return Err(corrupt(format!(
                            "TxDmlCommit patch count {patch_count} out of range"
                        )));
                    }
                    let mut patches = Vec::with_capacity(patch_count);
                    for _ in 0..patch_count {
                        let column = r.string()?;
                        check_name(&column)?;
                        let n = r.u32()? as usize;
                        if n.checked_mul(4).is_none_or(|need| need > r.remaining())
                            || n > 16_777_216
                        {
                            return Err(corrupt(format!(
                                "TxDmlCommit patch positions {n} out of range"
                            )));
                        }
                        let mut positions = Vec::with_capacity(n);
                        for _ in 0..n {
                            positions.push(r.u32()?);
                        }
                        for w in positions.windows(2) {
                            if w[0] >= w[1] {
                                return Err(corrupt(
                                    "TxDmlCommit positions not strictly increasing",
                                ));
                            }
                        }
                        if let Some(&last) = positions.last() {
                            if (last as u64) >= snapshot_end {
                                return Err(corrupt("TxDmlCommit position >= snapshot_end"));
                            }
                        }
                        let cols = decode_columns(&mut r)?;
                        if cols.len() != 1 {
                            return Err(corrupt(format!(
                                "TxDmlCommit patch column block has {} columns, expected 1",
                                cols.len()
                            )));
                        }
                        let values = cols.into_iter().next().unwrap();
                        if values.len() != positions.len() {
                            return Err(corrupt(format!(
                                "TxDmlCommit patch for {column:?}: {} values vs {} positions",
                                values.len(),
                                positions.len()
                            )));
                        }
                        patches.push(UpdateColumnPatch {
                            column,
                            positions,
                            values,
                        });
                    }
                    updates.push(UpdatePartitionCommit {
                        date,
                        layout,
                        snapshot_end,
                        patches,
                    });
                }
                let ins_count = r.u32()? as usize;
                if ins_count > 100_000 {
                    return Err(corrupt(format!(
                        "TxDmlCommit insert count {ins_count} out of range"
                    )));
                }
                let mut inserts = Vec::with_capacity(ins_count);
                for _ in 0..ins_count {
                    let date = parse_date(&mut r, "TxDmlCommit")?;
                    let start_row = r.u64()?;
                    let columns = decode_columns(&mut r)?;
                    let rows = columns.first().map_or(0, ColumnData::len);
                    if columns.is_empty() || rows == 0 {
                        return Err(corrupt("TxDmlCommit insert has no rows"));
                    }
                    inserts.push(TxDmlInsertPartition {
                        date,
                        start_row,
                        columns,
                    });
                }
                if deletes.is_empty() && updates.is_empty() && inserts.is_empty() {
                    return Err(corrupt(format!(
                        "TxDmlCommit table {table:?} has no effects"
                    )));
                }
                tables.push(TxDmlTableCommit {
                    table,
                    schema_version,
                    deletes,
                    updates,
                    inserts,
                });
            }
            RecordKind::TxDmlCommit(TxDmlCommit {
                txid,
                now_ns,
                tables,
            })
        }
        KIND_CREATE_VIEW => {
            let name = r.string()?;
            check_name(&name)?;
            let query = r.string()?;
            if query.is_empty() || query.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateView query length {} out of range",
                    query.len()
                )));
            }
            RecordKind::CreateView { name, query }
        }
        KIND_DROP_VIEW => {
            let name = r.string()?;
            check_name(&name)?;
            RecordKind::DropView { name }
        }
        KIND_CREATE_FUNCTION => {
            let name = r.string()?;
            check_name(&name)?;
            let definition = r.string()?;
            if definition.is_empty() || definition.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateFunction definition length {} out of range",
                    definition.len()
                )));
            }
            RecordKind::CreateFunction { name, definition }
        }
        KIND_DROP_FUNCTION => {
            let name = r.string()?;
            check_name(&name)?;
            let signature = r.string()?;
            if signature.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "DropFunction signature length {} out of range",
                    signature.len()
                )));
            }
            RecordKind::DropFunction { name, signature }
        }
        KIND_ROLE_CATALOG => {
            let text = r.string()?;
            if text.len() > 16 * 1024 * 1024 {
                return Err(corrupt(format!(
                    "RoleCatalog text length {} out of range",
                    text.len()
                )));
            }
            RecordKind::RoleCatalog { text }
        }
        KIND_CREATE_INDEX => {
            let name = r.string()?;
            check_name(&name)?;
            let definition = r.string()?;
            if definition.is_empty() || definition.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateIndex definition length {} out of range",
                    definition.len()
                )));
            }
            RecordKind::CreateIndex { name, definition }
        }
        KIND_DROP_INDEX => {
            let name = r.string()?;
            check_name(&name)?;
            RecordKind::DropIndex { name }
        }
        KIND_MATVIEW_PUBLISH => {
            let name = r.string()?;
            check_name(&name)?;
            let physical = r.string()?;
            check_name(&physical)?;
            let populated = r.u8()? != 0;
            let auto_refresh_secs = r.u64()?;
            let last_refresh_ms = r.u64()?;
            let invalid = r.string()?;
            let query = r.string()?;
            if query.is_empty() || query.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "MatViewPublish query length {} out of range",
                    query.len()
                )));
            }
            let n_sources = r.u32()? as usize;
            if n_sources > 4096 {
                return Err(corrupt("MatViewPublish sources too large".to_string()));
            }
            let mut sources = Vec::with_capacity(n_sources);
            for _ in 0..n_sources {
                let s = r.string()?;
                check_name(&s)?;
                sources.push(s);
            }
            let n_keys = r.u32()? as usize;
            if n_keys > 4096 {
                return Err(corrupt("MatViewPublish key_columns too large".to_string()));
            }
            let mut key_columns = Vec::with_capacity(n_keys);
            for _ in 0..n_keys {
                key_columns.push(r.string()?);
            }
            let n_wms = r.u32()? as usize;
            if n_wms > 1_000_000 {
                return Err(corrupt("MatViewPublish watermarks too large".to_string()));
            }
            let mut watermarks = Vec::with_capacity(n_wms);
            for _ in 0..n_wms {
                watermarks.push(MatViewWatermark {
                    table: r.string()?,
                    date: r.string()?,
                    rows: r.u64()?,
                    gen: r.u64()?,
                });
            }
            RecordKind::MatViewPublish {
                name,
                physical,
                populated,
                auto_refresh_secs,
                last_refresh_ms,
                invalid,
                query,
                sources,
                key_columns,
                watermarks,
            }
        }
        KIND_DROP_MATVIEW => {
            let name = r.string()?;
            check_name(&name)?;
            RecordKind::DropMatView { name }
        }
        KIND_RENAME_MATVIEW => {
            let old = r.string()?;
            check_name(&old)?;
            let new = r.string()?;
            check_name(&new)?;
            RecordKind::RenameMatView { old, new }
        }
        KIND_SET_TABLE_CONSTRAINTS => {
            let table = r.string()?;
            check_name(&table)?;
            let payload = r.string()?;
            if payload.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "SetTableConstraints payload length {} out of range",
                    payload.len()
                )));
            }
            RecordKind::SetTableConstraints { table, payload }
        }
        KIND_SEQ_ALLOC => RecordKind::SeqAlloc {
            seq_id: r.u64()?,
            high_water: r.i64()?,
        },
        KIND_SEQ_SETVAL => {
            let seq_id = r.u64()?;
            let value = r.i64()?;
            let called = r.u8()?;
            if called > 1 {
                return Err(corrupt(format!("SeqSetVal is_called byte {called} > 1")));
            }
            RecordKind::SeqSetVal {
                seq_id,
                value,
                is_called: called == 1,
            }
        }
        other => return Err(corrupt(format!("unknown record kind {other}"))),
    };
    r.finish()?;
    Ok(kind)
}
