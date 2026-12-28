use super::*;

/// Checked conversion of a WAL record row count to the `u32`
/// wire field (audit F-13): a count at or beyond 2^32 must error
/// at encode time instead of wrapping via a truncating cast.
#[inline]
pub(super) fn checked_rows_u32(rows: usize) -> Result<u32> {
    u32::try_from(rows).map_err(|_| corrupt(format!("row count {rows} exceeds u32 range")))
}

#[inline]
pub(super) fn check_name(name: &str) -> Result<()> {
    validate_name(name).map_err(|_| corrupt(format!("invalid name in log record: {name:?}")))
}

/// Encode one partition's typed columns: `[rows u32][ncols u32]`
/// then per column `[tag u8][values…]` (the `Append` column block,
/// shared with `TxPartitionChunk`). Symbols travel as strings.
pub(super) fn encode_columns(out: &mut Vec<u8>, columns: &[ColumnData]) -> Result<usize> {
    if columns.is_empty() {
        return Err(corrupt("column block with no columns"));
    }
    let rows = row_count_of(columns);
    for c in columns {
        if c.len() != rows {
            return Err(corrupt("column block has unequal lengths"));
        }
    }
    w_u32(out, checked_rows_u32(rows)?);
    w_u32(out, columns.len() as u32);
    for col in columns {
        match col {
            ColumnData::Bool(v) => {
                w_u8(out, TAG_BOOL);
                for &b in v {
                    if b > crate::types::BOOL_NULL {
                        return Err(corrupt("bool value > 2"));
                    }
                    w_u8(out, b);
                }
            }
            ColumnData::Short(v) => {
                w_u8(out, TAG_SMALLINT);
                for &x in v {
                    w_i16(out, x);
                }
            }
            ColumnData::Int(v) => {
                w_u8(out, TAG_INTEGER);
                for &x in v {
                    w_i32(out, x);
                }
            }
            ColumnData::Long(v) => {
                w_u8(out, TAG_LONG);
                for &x in v {
                    w_i64(out, x);
                }
            }
            ColumnData::Real(v) => {
                w_u8(out, TAG_REAL);
                for &x in v {
                    w_u32(out, x.to_bits());
                }
            }
            ColumnData::Numeric8(v) => {
                w_u8(out, TAG_NUMERIC_F8);
                for &x in v {
                    w_i64(out, x);
                }
            }
            ColumnData::Numeric16(v) => {
                w_u8(out, TAG_NUMERIC_F16);
                for &x in v {
                    w_i128(out, x);
                }
            }
            ColumnData::NumericVar(v) => {
                w_u8(out, TAG_NUMERIC_VAR);
                for item in v {
                    match item {
                        Some(d) => {
                            let blob = d.to_var_blob();
                            w_u32(out, blob.len() as u32);
                            out.extend_from_slice(&blob);
                        }
                        None => w_u32(out, 0),
                    }
                }
            }
            ColumnData::Float(v) => {
                w_u8(out, TAG_FLOAT);
                for &x in v {
                    w_u64(out, x.to_bits());
                }
            }
            ColumnData::SymbolStr(v) => {
                w_u8(out, TAG_SYMBOL_STR);
                for item in v {
                    match item {
                        None => w_u8(out, 0),
                        Some(s) => {
                            if s.contains('\0') {
                                return Err(corrupt("symbol contains NUL"));
                            }
                            w_u8(out, 1);
                            w_str(out, s);
                        }
                    }
                }
            }
            ColumnData::Symbol(_) => {
                return Err(corrupt(
                    "raw Symbol indexes cannot be logged; use SymbolStr",
                ))
            }
            ColumnData::Timestamp(v) => {
                w_u8(out, TAG_TIMESTAMP);
                for &x in v {
                    w_i64(out, x);
                }
            }
            ColumnData::Uuid(v) => {
                w_u8(out, TAG_UUID);
                for &u in v {
                    out.extend_from_slice(u.as_bytes());
                }
            }
        }
    }
    Ok(rows)
}

fn encode_schema_v21(out: &mut Vec<u8>, schema: &[ColumnDef]) -> Result<()> {
    w_u32(out, schema.len() as u32);
    for c in schema {
        w_str(out, &c.name);
        w_u8(out, type_tag(c.ty));
        w_i32(out, c.typmod);
        w_u32(out, c.id);
        match &c.default {
            None => w_u8(out, DEFAULT_TAG_NONE),
            Some(value) => {
                let mismatched = || {
                    corrupt(format!(
                        "default for column {:?} does not match column type {:?}",
                        c.name, c.ty
                    ))
                };
                match (value, c.ty) {
                    (ColumnDefault::Bool(b), ColumnType::Bool) => {
                        w_u8(out, DEFAULT_TAG_BOOL);
                        w_u8(out, u8::from(*b));
                    }
                    (ColumnDefault::Short(n), ColumnType::Short) => {
                        w_u8(out, DEFAULT_TAG_SHORT);
                        w_i16(out, *n);
                    }
                    (ColumnDefault::Int(n), ColumnType::Int) => {
                        w_u8(out, DEFAULT_TAG_INT);
                        w_i32(out, *n);
                    }
                    (ColumnDefault::Long(n), ColumnType::Long) => {
                        w_u8(out, DEFAULT_TAG_LONG);
                        w_i64(out, *n);
                    }
                    (ColumnDefault::Real(f), ColumnType::Real) => {
                        w_u8(out, DEFAULT_TAG_REAL);
                        w_u32(out, f.to_bits());
                    }
                    (ColumnDefault::Float(f), ColumnType::Float) => {
                        w_u8(out, DEFAULT_TAG_FLOAT);
                        w_u64(out, f.to_bits());
                    }
                    (ColumnDefault::Symbol(s), ColumnType::Symbol) => {
                        w_u8(out, DEFAULT_TAG_SYMBOL);
                        w_str(out, s);
                    }
                    (ColumnDefault::Timestamp(ns), ColumnType::Timestamp) => {
                        w_u8(out, DEFAULT_TAG_TIMESTAMP);
                        w_i64(out, *ns);
                    }
                    (ColumnDefault::Numeric(d), ColumnType::Numeric) => {
                        w_u8(out, DEFAULT_TAG_NUMERIC);
                        w_str(out, &d.to_display_string());
                    }
                    (ColumnDefault::Uuid(u), ColumnType::Uuid) => {
                        w_u8(out, DEFAULT_TAG_UUID);
                        out.extend_from_slice(u.as_bytes());
                    }
                    (ColumnDefault::NextVal(id), ColumnType::Short)
                    | (ColumnDefault::NextVal(id), ColumnType::Int)
                    | (ColumnDefault::NextVal(id), ColumnType::Long) => {
                        w_u8(out, DEFAULT_TAG_NEXTVAL);
                        w_u64(out, *id);
                    }
                    _ => return Err(mismatched()),
                }
            }
        }
    }
    Ok(())
}

/// Trailing PRIMARY KEY block appended to CREATE_TABLE payloads
/// (keyed tables only): `[1 u8][count u32][ids u32…]`. Written only
/// when the key is non-empty; absence decodes as an empty key.
fn encode_primary_key(out: &mut Vec<u8>, schema: &[ColumnDef], primary_key: &[u32]) -> Result<()> {
    if primary_key.is_empty() {
        return Ok(());
    }
    if primary_key.len() > schema.len() {
        return Err(corrupt(format!(
            "CreateTable primary key has {} ids for {} columns",
            primary_key.len(),
            schema.len()
        )));
    }
    let mut seen: Vec<u32> = Vec::with_capacity(primary_key.len());
    for id in primary_key {
        if *id == 0 {
            return Err(corrupt("CreateTable primary key id 0 is invalid"));
        }
        if !schema.iter().any(|c| c.id == *id) {
            return Err(corrupt(format!(
                "CreateTable primary key id {id} not in schema"
            )));
        }
        if seen.contains(id) {
            return Err(corrupt(format!(
                "CreateTable primary key id {id} duplicated"
            )));
        }
        seen.push(*id);
    }
    w_u8(out, 1);
    w_u32(out, primary_key.len() as u32);
    for id in primary_key {
        w_u32(out, *id);
    }
    Ok(())
}

/// AlterOp tags (design §5.1 lists the ops; byte values are ours):
/// 0 AddColumn, 1 DropColumn, 2 CopyColumn, 3 RetypeColumn,
/// 4 SetClustered, 5 SetSortedCol, 6 ClearSortedCol, 7 SetGrouped,
/// 8 ClearGrouped. Id-carrying ops are followed by one `u32` id
/// (CopyColumn: dst then src; RetypeColumn: id then
/// `[flag u8][using_sql]`; SetClustered: `[flag u8][col_id u32?]`).
fn encode_alter_op(out: &mut Vec<u8>, op: &AlterOp) {
    match op {
        AlterOp::AddColumn { id } => {
            w_u8(out, 0);
            w_u32(out, *id);
        }
        AlterOp::AddColumnExprDefault { id, expr } => {
            w_u8(out, 9);
            w_u32(out, *id);
            w_str(out, expr);
        }
        AlterOp::AddColumnGenerated { id, expr } => {
            w_u8(out, 10);
            w_u32(out, *id);
            w_str(out, expr);
        }
        AlterOp::DropColumn { id } => {
            w_u8(out, 1);
            w_u32(out, *id);
        }
        AlterOp::CopyColumn { dst_id, src_id } => {
            w_u8(out, 2);
            w_u32(out, *dst_id);
            w_u32(out, *src_id);
        }
        AlterOp::RetypeColumn { id, using_sql } => {
            w_u8(out, 3);
            w_u32(out, *id);
            match using_sql {
                None => w_u8(out, 0),
                Some(sql) => {
                    w_u8(out, 1);
                    w_str(out, sql);
                }
            }
        }
        AlterOp::SetClustered { col_id } => {
            w_u8(out, 4);
            match col_id {
                None => w_u8(out, 0),
                Some(id) => {
                    w_u8(out, 1);
                    w_u32(out, *id);
                }
            }
        }
        AlterOp::SetSortedCol { id } => {
            w_u8(out, 5);
            w_u32(out, *id);
        }
        AlterOp::ClearSortedCol { id } => {
            w_u8(out, 6);
            w_u32(out, *id);
        }
        AlterOp::SetGrouped { id } => {
            w_u8(out, 7);
            w_u32(out, *id);
        }
        AlterOp::ClearGrouped { id } => {
            w_u8(out, 8);
            w_u32(out, *id);
        }
    }
}

pub fn encode_payload(kind: &RecordKind) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    match kind {
        RecordKind::Noop => {}
        RecordKind::TermStart { term } => w_u64(&mut out, *term),
        RecordKind::CreateTable {
            name,
            schema,
            cluster_by,
            primary_key,
        } => {
            check_name(name)?;
            validate_schema(schema)
                .map_err(|e| corrupt(format!("invalid schema in CreateTable: {e}")))?;
            if let Some(col) = cluster_by {
                match schema.iter().find(|c| &c.name == col) {
                    Some(def) if def.ty == ColumnType::Symbol => {}
                    _ => {
                        return Err(corrupt(format!(
                            "CLUSTER BY column {col:?} is not a symbol column in schema"
                        )))
                    }
                }
            }
            // Schema v2 (design §5.1): ids and defaults ride the
            // payload, announced by a marker so older logs (which
            // start with the name's length) still replay.
            w_u32(&mut out, CREATE_V2_MARKER);
            w_str(&mut out, name);
            encode_schema_v21(&mut out, schema)?;
            encode_cluster_flag(&mut out, cluster_by);
            encode_primary_key(&mut out, schema, primary_key)?;
        }
        RecordKind::DropTable { name } => {
            check_name(name)?;
            w_str(&mut out, name);
        }
        RecordKind::Append {
            table,
            date,
            start_row,
            columns,
        } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
            w_u64(&mut out, *start_row);
            encode_columns(&mut out, columns)?;
        }
        RecordKind::ClosePartition { table, date } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
        }
        RecordKind::SealPartition {
            table,
            date,
            target_rows,
            expected_epoch,
        } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
            // Trailing optional seal fence: 0 = legacy record, 1 =
            // target_rows + expected_epoch follow. The pair must be
            // specified together or not at all.
            match (target_rows, expected_epoch) {
                (Some(rows), Some(epoch)) => {
                    out.push(1u8);
                    w_u64(&mut out, *rows);
                    w_u64(&mut out, *epoch);
                }
                (None, None) => out.push(0u8),
                _ => {
                    return Err(corrupt(
                        "SealPartition target_rows/expected_epoch must be paired",
                    ))
                }
            }
        }
        RecordKind::CompressPartition {
            table,
            date,
            source_desc,
            expected_desc,
            suite,
            plan_id,
        } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
            w_layout_desc(&mut out, source_desc);
            w_layout_desc(&mut out, expected_desc);
            w_u32(&mut out, *suite);
            w_u32(&mut out, *plan_id);
        }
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
        } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
            w_layout_desc(&mut out, source_desc);
            match deleted_txid {
                Some(txid) => {
                    w_u8(&mut out, 1);
                    w_u64(&mut out, *txid);
                }
                None => w_u8(&mut out, 0),
            }
            w_u64(&mut out, *deleted_count);
            match updated_txid {
                Some(txid) => {
                    w_u8(&mut out, 1);
                    w_u64(&mut out, *txid);
                }
                None => w_u8(&mut out, 0),
            }
            w_u64(&mut out, *deleted_crc32c);
            w_u64(&mut out, *updated_crc32c);
            w_u64(&mut out, *post_body_rows);
            w_u32(&mut out, *post_parted_crc);
            // Trailing optional (#485): lowest tombstoned position.
            // Older binaries fail the exact-consumption check on
            // these bytes and fence — never a silent ignore.
            match deleted_min_pos {
                Some(min_pos) => {
                    w_u8(&mut out, 1);
                    w_u64(&mut out, *min_pos);
                }
                None => w_u8(&mut out, 0),
            }
        }
        RecordKind::Batch { entries } => {
            if entries.is_empty() {
                return Err(corrupt("Batch with no entries"));
            }
            if entries.len() > 100_000 {
                return Err(corrupt("Batch with too many entries"));
            }
            w_u32(&mut out, entries.len() as u32);
            for entry in entries {
                if matches!(entry, RecordKind::Batch { .. }) {
                    return Err(corrupt("nested Batch entries are not allowed"));
                }
                if matches!(entry, RecordKind::RaftMembership { .. }) {
                    return Err(corrupt("RaftMembership inside Batch is not allowed"));
                }
                let sub = encode_payload(entry)?;
                w_u8(&mut out, kind_byte_of(entry));
                w_u32(&mut out, sub.len() as u32);
                out.extend_from_slice(&sub);
            }
        }
        RecordKind::RaftMembership { bytes } => {
            if bytes.len() > 16 * 1024 * 1024 {
                return Err(corrupt("RaftMembership payload too large"));
            }
            w_u32(&mut out, bytes.len() as u32);
            out.extend_from_slice(bytes);
        }
        RecordKind::TxBegin {
            txid,
            table,
            schema_version,
            purpose,
        } => {
            check_name(table)?;
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
            w_u8(&mut out, purpose.tag());
        }
        RecordKind::TxChunk {
            txid,
            chunk_seq,
            partitions,
        } => {
            if partitions.is_empty() {
                return Err(corrupt("TxChunk with no partitions"));
            }
            if partitions.len() > 100_000 {
                return Err(corrupt("TxChunk with too many partitions"));
            }
            w_u64(&mut out, *txid);
            w_u64(&mut out, *chunk_seq);
            w_u32(&mut out, partitions.len() as u32);
            for part in partitions {
                w_str(&mut out, &part.date.to_string());
                w_u8(&mut out, part.placement.tag());
                w_u64(&mut out, part.start_row);
                encode_columns(&mut out, &part.columns)?;
            }
        }
        RecordKind::TxCommit {
            txid,
            table,
            schema_version,
            partitions,
        } => {
            check_name(table)?;
            if partitions.len() > 100_000 {
                return Err(corrupt("TxCommit with too many partitions"));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
            w_u32(&mut out, partitions.len() as u32);
            for part in partitions {
                w_str(&mut out, &part.date.to_string());
                w_u8(&mut out, part.placement.tag());
                w_u64(&mut out, part.start_row);
                w_u64(&mut out, part.row_count);
            }
        }
        RecordKind::TxAbort { txid } => {
            w_u64(&mut out, *txid);
        }
        RecordKind::AlterTable {
            txid,
            table,
            expected_version,
            final_schema,
            final_cluster_by,
            ops,
        } => {
            check_name(table)?;
            validate_schema(final_schema)
                .map_err(|e| corrupt(format!("invalid schema in AlterTable: {e}")))?;
            if let Some(col) = final_cluster_by {
                check_cluster_column(final_schema, col)?;
            }
            if ops.len() > 100_000 {
                return Err(corrupt("AlterTable op count out of range"));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *expected_version);
            encode_schema_v21(&mut out, final_schema)?;
            encode_cluster_flag(&mut out, final_cluster_by);
            w_u32(&mut out, ops.len() as u32);
            for op in ops {
                encode_alter_op(&mut out, op);
            }
        }
        RecordKind::RenameTable {
            txid,
            table_id,
            old_name,
            new_name,
        } => {
            check_name(old_name)?;
            check_name(new_name)?;
            w_u64(&mut out, *txid);
            w_u64(&mut out, *table_id);
            w_str(&mut out, old_name);
            w_str(&mut out, new_name);
        }
        RecordKind::RepairPartitions {
            txid,
            table,
            schema_version,
        } => {
            check_name(table)?;
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
        }
        RecordKind::DeleteCommit {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        } => {
            check_name(table)?;
            if partitions.is_empty() || partitions.len() > 100_000 {
                return Err(corrupt(format!(
                    "DeleteCommit partition count {} out of range",
                    partitions.len()
                )));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
            w_u64(&mut out, *now_ns as u64);
            w_u32(&mut out, partitions.len() as u32);
            for part in partitions {
                w_str(&mut out, &part.date.to_string());
                w_u64(&mut out, part.layout.epoch);
                w_u64(&mut out, part.layout.body_rows);
                w_u32(&mut out, part.layout.parted_crc);
                w_u32(&mut out, part.layout.body_crc);
                w_u64(&mut out, part.snapshot_end);
                w_u64(&mut out, part.deleted_count);
                w_u32(&mut out, part.bitmap.len() as u32);
                out.extend_from_slice(&part.bitmap);
            }
            // COMPRESSION §8.4: trailing codec_crc section, present
            // only when some partition's layout is compressed.
            // Old logs have no trailing bytes here and decode as 0.
            if partitions.iter().any(|part| part.layout.codec_crc != 0) {
                for part in partitions {
                    w_u32(&mut out, part.layout.codec_crc);
                }
            }
        }
        RecordKind::DeleteBegin {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        }
        | RecordKind::DeleteCommitMarker {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        } => {
            check_name(table)?;
            if partitions.is_empty() || partitions.len() > 100_000 {
                return Err(corrupt(format!(
                    "chunked DELETE partition count {} out of range",
                    partitions.len()
                )));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
            w_u64(&mut out, *now_ns as u64);
            w_u32(&mut out, partitions.len() as u32);
            for part in partitions {
                w_str(&mut out, &part.date.to_string());
                w_u64(&mut out, part.layout.epoch);
                w_u64(&mut out, part.layout.body_rows);
                w_u32(&mut out, part.layout.parted_crc);
                w_u32(&mut out, part.layout.body_crc);
                w_u64(&mut out, part.snapshot_end);
                w_u64(&mut out, part.deleted_count);
                w_u64(&mut out, part.bitmap_len);
            }
            // Same optional trailing codec_crc section as DeleteCommit.
            if partitions.iter().any(|part| part.layout.codec_crc != 0) {
                for part in partitions {
                    w_u32(&mut out, part.layout.codec_crc);
                }
            }
        }
        RecordKind::DeleteChunk {
            txid,
            date,
            offset,
            bytes,
        } => {
            if bytes.len() > DELETE_CHUNK_MAX_BYTES {
                return Err(corrupt(format!(
                    "DeleteChunk {} bytes exceeds cap {DELETE_CHUNK_MAX_BYTES}",
                    bytes.len()
                )));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, &date.to_string());
            w_u64(&mut out, *offset);
            w_u32(&mut out, bytes.len() as u32);
            out.extend_from_slice(bytes);
        }
        RecordKind::DeleteAbort { txid } => {
            w_u64(&mut out, *txid);
        }
        RecordKind::CreateView { name, query } => {
            check_name(name)?;
            if query.is_empty() || query.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateView query length {} out of range",
                    query.len()
                )));
            }
            w_str(&mut out, name);
            w_str(&mut out, query);
        }
        RecordKind::DropView { name } => {
            check_name(name)?;
            w_str(&mut out, name);
        }
        RecordKind::CreateFunction { name, definition } => {
            check_name(name)?;
            if definition.is_empty() || definition.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateFunction definition length {} out of range",
                    definition.len()
                )));
            }
            w_str(&mut out, name);
            w_str(&mut out, definition);
        }
        RecordKind::DropFunction { name, signature } => {
            check_name(name)?;
            // Signatures are bounded by the CREATE definition cap
            // (1 MiB); the pre-fix 1024-byte cap made oversized
            // functions undroppable (review N2).
            if signature.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "DropFunction signature length {} out of range",
                    signature.len()
                )));
            }
            w_str(&mut out, name);
            w_str(&mut out, signature);
        }
        RecordKind::RoleCatalog { text } => {
            // A catalog is small (roles/grants), but bound it anyway:
            // a forged record must not force a huge allocation. The
            // cap (16 MiB) is far above any plausible catalog.
            if text.len() > 16 * 1024 * 1024 {
                return Err(corrupt(format!(
                    "RoleCatalog text length {} out of range",
                    text.len()
                )));
            }
            w_str(&mut out, text);
        }
        RecordKind::CreateIndex { name, definition } => {
            check_name(name)?;
            if definition.is_empty() || definition.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateIndex definition length {} out of range",
                    definition.len()
                )));
            }
            w_str(&mut out, name);
            w_str(&mut out, definition);
        }
        RecordKind::DropIndex { name } => {
            check_name(name)?;
            w_str(&mut out, name);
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
        } => {
            check_name(name)?;
            check_name(physical)?;
            if query.is_empty() || query.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "MatViewPublish query length {} out of range",
                    query.len()
                )));
            }
            if sources.len() > 4096 || key_columns.len() > 4096 || watermarks.len() > 1_000_000 {
                return Err(corrupt("MatViewPublish list too large".to_string()));
            }
            w_str(&mut out, name);
            w_str(&mut out, physical);
            w_u8(&mut out, u8::from(*populated));
            w_u64(&mut out, *auto_refresh_secs);
            w_u64(&mut out, *last_refresh_ms);
            w_str(&mut out, invalid);
            w_str(&mut out, query);
            w_u32(&mut out, sources.len() as u32);
            for s in sources {
                check_name(s)?;
                w_str(&mut out, s);
            }
            w_u32(&mut out, key_columns.len() as u32);
            for s in key_columns {
                w_str(&mut out, s);
            }
            w_u32(&mut out, watermarks.len() as u32);
            for wm in watermarks {
                w_str(&mut out, &wm.table);
                w_str(&mut out, &wm.date);
                w_u64(&mut out, wm.rows);
                w_u64(&mut out, wm.gen);
            }
        }
        RecordKind::DropMatView { name } => {
            check_name(name)?;
            w_str(&mut out, name);
        }
        RecordKind::RenameMatView { old, new } => {
            check_name(old)?;
            check_name(new)?;
            w_str(&mut out, old);
            w_str(&mut out, new);
        }
        RecordKind::TxDmlCommit(commit) => {
            if commit.tables.is_empty() || commit.tables.len() > 100_000 {
                return Err(corrupt(format!(
                    "TxDmlCommit table count {} out of range",
                    commit.tables.len()
                )));
            }
            w_u64(&mut out, commit.txid);
            w_i64(&mut out, commit.now_ns);
            w_u32(&mut out, commit.tables.len() as u32);
            for t in &commit.tables {
                check_name(&t.table)?;
                if t.deletes.is_empty() && t.updates.is_empty() && t.inserts.is_empty() {
                    return Err(corrupt(format!(
                        "TxDmlCommit table {:?} has no effects",
                        t.table
                    )));
                }
                w_str(&mut out, &t.table);
                w_u64(&mut out, t.schema_version);
                w_u32(&mut out, t.deletes.len() as u32);
                for d in &t.deletes {
                    if d.deleted_count > d.snapshot_end {
                        return Err(corrupt("TxDmlCommit deleted_count > snapshot_end"));
                    }
                    if d.bitmap.is_empty() && d.deleted_count != d.snapshot_end {
                        return Err(corrupt(
                            "TxDmlCommit whole-partition delete must delete snapshot_end rows",
                        ));
                    }
                    if !d.bitmap.is_empty()
                        && d.bitmap.len() as u64 != d.snapshot_end.div_ceil(8).max(1)
                    {
                        return Err(corrupt("TxDmlCommit bitmap length mismatch"));
                    }
                    w_str(&mut out, &d.date.to_string());
                    w_layout_desc(&mut out, &d.layout);
                    w_u64(&mut out, d.snapshot_end);
                    w_u64(&mut out, d.deleted_count);
                    w_u32(&mut out, d.bitmap.len() as u32);
                    out.extend_from_slice(&d.bitmap);
                }
                w_u32(&mut out, t.updates.len() as u32);
                for u in &t.updates {
                    w_str(&mut out, &u.date.to_string());
                    w_layout_desc(&mut out, &u.layout);
                    w_u64(&mut out, u.snapshot_end);
                    if u.patches.is_empty() || u.patches.len() > 10_000 {
                        return Err(corrupt(format!(
                            "TxDmlCommit update patch count {} out of range",
                            u.patches.len()
                        )));
                    }
                    w_u32(&mut out, u.patches.len() as u32);
                    for patch in &u.patches {
                        check_name(&patch.column)?;
                        if patch.values.len() != patch.positions.len() {
                            return Err(corrupt(format!(
                                "TxDmlCommit patch for {:?}: {} values vs {} positions",
                                patch.column,
                                patch.values.len(),
                                patch.positions.len()
                            )));
                        }
                        w_str(&mut out, &patch.column);
                        w_u32(&mut out, patch.positions.len() as u32);
                        for &pos in &patch.positions {
                            w_u32(&mut out, pos);
                        }
                        encode_columns(&mut out, std::slice::from_ref(&patch.values))?;
                    }
                }
                w_u32(&mut out, t.inserts.len() as u32);
                for ins in &t.inserts {
                    let rows = ins.columns.first().map_or(0, ColumnData::len);
                    if ins.columns.is_empty() || rows == 0 {
                        return Err(corrupt("TxDmlCommit insert has no rows"));
                    }
                    if ins.columns.iter().any(|c| ColumnData::len(c) != rows) {
                        return Err(corrupt("TxDmlCommit insert column length mismatch"));
                    }
                    w_str(&mut out, &ins.date.to_string());
                    w_u64(&mut out, ins.start_row);
                    encode_columns(&mut out, &ins.columns)?;
                }
            }
        }
        RecordKind::SetTableConstraints { table, payload } => {
            check_name(table)?;
            if payload.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "SetTableConstraints payload length {} out of range",
                    payload.len()
                )));
            }
            w_str(&mut out, table);
            w_str(&mut out, payload);
        }
        RecordKind::SeqAlloc { seq_id, high_water } => {
            w_u64(&mut out, *seq_id);
            w_i64(&mut out, *high_water);
        }
        RecordKind::SeqSetVal {
            seq_id,
            value,
            is_called,
        } => {
            w_u64(&mut out, *seq_id);
            w_i64(&mut out, *value);
            w_u8(&mut out, u8::from(*is_called));
        }
        RecordKind::UpdateCommit {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        } => {
            check_name(table)?;
            if partitions.is_empty() || partitions.len() > 100_000 {
                return Err(corrupt(format!(
                    "UpdateCommit partition count {} out of range",
                    partitions.len()
                )));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
            w_u64(&mut out, *now_ns as u64);
            w_u32(&mut out, partitions.len() as u32);
            for part in partitions {
                if part.patches.is_empty() || part.patches.len() > 10_000 {
                    return Err(corrupt(format!(
                        "UpdateCommit patch count {} out of range",
                        part.patches.len()
                    )));
                }
                w_str(&mut out, &part.date.to_string());
                w_u64(&mut out, part.layout.epoch);
                w_u64(&mut out, part.layout.body_rows);
                w_u32(&mut out, part.layout.parted_crc);
                w_u32(&mut out, part.layout.body_crc);
                w_u32(&mut out, part.layout.codec_crc);
                w_u64(&mut out, part.snapshot_end);
                w_u32(&mut out, part.patches.len() as u32);
                for patch in &part.patches {
                    check_name(&patch.column)?;
                    if patch.values.len() != patch.positions.len() {
                        return Err(corrupt(format!(
                            "UpdateCommit patch for {:?}: {} values vs {} positions",
                            patch.column,
                            patch.values.len(),
                            patch.positions.len()
                        )));
                    }
                    w_str(&mut out, &patch.column);
                    w_u32(&mut out, patch.positions.len() as u32);
                    for &pos in &patch.positions {
                        w_u32(&mut out, pos);
                    }
                    encode_columns(&mut out, std::slice::from_ref(&patch.values))?;
                }
            }
        }
    }
    // TX chunk payload cap (see TX_CHUNK_MAX_PAYLOAD): enforced at
    // encode so an oversized chunk can never enter the log; decode
    // enforces the same bound for forged payloads.
    if matches!(kind, RecordKind::TxChunk { .. }) && out.len() > TX_CHUNK_MAX_PAYLOAD {
        return Err(corrupt(format!(
            "TxChunk payload {} exceeds cap {TX_CHUNK_MAX_PAYLOAD}",
            out.len()
        )));
    }
    Ok(out)
}
