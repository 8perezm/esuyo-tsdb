//! Logical WAL records and their payload encoding.
//!
//! Payloads are hand-rolled little-endian (see <https://esuyo.com/tsdb/docs/run/replication/>):
//! strings are `u32` length-prefixed UTF-8, counts are `u32`, and an
//! `Append` carries `u32` row count followed by one typed vector per
//! schema column. Symbol columns travel as strings, never dictionary
//! indexes, so replicas intern in their own order-independent way.

use crate::error::{Error, Result};

use crate::partition::LayoutDesc;

use crate::types::{
    normalize_column_ids, validate_name, validate_schema, ColumnData, ColumnDef, ColumnDefault,
    ColumnType, Date,
};
mod codec;
mod core;
mod decode;
mod encode;
mod kinds;
mod payload_types;
#[cfg(test)]
mod tests;
use self::codec::check_cluster_column;
use self::codec::corrupt;
use self::codec::decode_cluster_flag;
use self::codec::encode_cluster_flag;
use self::codec::parse_date;
use self::codec::r_layout_desc;
use self::codec::tag_type;
use self::codec::type_tag;
use self::codec::w_i128;
use self::codec::w_i16;
use self::codec::w_i32;
use self::codec::w_i64;
use self::codec::w_layout_desc;
use self::codec::w_str;
use self::codec::w_u32;
use self::codec::w_u64;
use self::codec::w_u8;
use self::codec::Reader;
use self::codec::CREATE_V2_MARKER;
use self::codec::DEFAULT_TAG_BOOL;
use self::codec::DEFAULT_TAG_FLOAT;
use self::codec::DEFAULT_TAG_INT;
use self::codec::DEFAULT_TAG_LONG;
use self::codec::DEFAULT_TAG_NEXTVAL;
use self::codec::DEFAULT_TAG_NONE;
use self::codec::DEFAULT_TAG_NUMERIC;
use self::codec::DEFAULT_TAG_REAL;
use self::codec::DEFAULT_TAG_SHORT;
use self::codec::DEFAULT_TAG_SYMBOL;
use self::codec::DEFAULT_TAG_TIMESTAMP;
use self::codec::DEFAULT_TAG_UUID;
use self::codec::TAG_BOOL;
use self::codec::TAG_FLOAT;
use self::codec::TAG_INTEGER;
use self::codec::TAG_LONG;
use self::codec::TAG_NUMERIC_F16;
use self::codec::TAG_NUMERIC_F8;
use self::codec::TAG_NUMERIC_VAR;
use self::codec::TAG_REAL;
use self::codec::TAG_SMALLINT;
use self::codec::TAG_SYMBOL_STR;
use self::codec::TAG_TIMESTAMP;
use self::codec::TAG_UUID;
pub use self::core::row_count_of;
pub use self::core::slice_columns_tail;
pub use self::core::LogRecord;
#[cfg(test)]
use self::decode::decode_create_table_v2_body;
pub use self::decode::decode_payload;
use self::encode::check_name;
#[cfg(test)]
use self::encode::checked_rows_u32;
#[cfg(test)]
use self::encode::encode_columns;
pub use self::encode::encode_payload;
pub use self::kinds::kind_byte_of;
pub use self::kinds::RecordKind;
pub use self::kinds::DELETE_CHUNK_MAX_BYTES;
pub use self::kinds::KIND_ALTER_TABLE;
pub use self::kinds::KIND_APPEND;
pub use self::kinds::KIND_BATCH;
pub use self::kinds::KIND_CLOSE_PARTITION;
pub use self::kinds::KIND_COMPRESS_PARTITION;
pub use self::kinds::KIND_CREATE_FUNCTION;
pub use self::kinds::KIND_CREATE_INDEX;
pub use self::kinds::KIND_CREATE_TABLE;
pub use self::kinds::KIND_CREATE_VIEW;
pub use self::kinds::KIND_DELETE_ABORT;
pub use self::kinds::KIND_DELETE_BEGIN;
pub use self::kinds::KIND_DELETE_CHUNK;
pub use self::kinds::KIND_DELETE_COMMIT;
pub use self::kinds::KIND_DELETE_COMMIT_MARKER;
pub use self::kinds::KIND_DROP_FUNCTION;
pub use self::kinds::KIND_DROP_INDEX;
pub use self::kinds::KIND_DROP_MATVIEW;
pub use self::kinds::KIND_DROP_TABLE;
pub use self::kinds::KIND_DROP_VIEW;
pub use self::kinds::KIND_MATVIEW_PUBLISH;
pub use self::kinds::KIND_NOOP;
pub use self::kinds::KIND_RAFT_MEMBERSHIP;
pub use self::kinds::KIND_RENAME_MATVIEW;
pub use self::kinds::KIND_RENAME_TABLE;
pub use self::kinds::KIND_REPAIR_PARTITIONS;
pub use self::kinds::KIND_ROLE_CATALOG;
pub use self::kinds::KIND_SEAL_PARTITION;
pub use self::kinds::KIND_SEQ_ALLOC;
pub use self::kinds::KIND_SEQ_SETVAL;
pub use self::kinds::KIND_SET_TABLE_CONSTRAINTS;
pub use self::kinds::KIND_TERM_START;
pub use self::kinds::KIND_TX_ABORT;
pub use self::kinds::KIND_TX_BEGIN;
pub use self::kinds::KIND_TX_CHUNK;
pub use self::kinds::KIND_TX_COMMIT;
pub use self::kinds::KIND_TX_DML_COMMIT;
pub use self::kinds::KIND_UPDATE_COMMIT;
pub use self::kinds::KIND_VACUUM_PARTITION;
pub use self::kinds::TX_CHUNK_MAX_PAYLOAD;
pub use self::payload_types::AlterOp;
pub use self::payload_types::DeletePartitionCommit;
pub use self::payload_types::DeletePartitionMeta;
pub use self::payload_types::MatViewWatermark;
pub use self::payload_types::TxDmlCommit;
pub use self::payload_types::TxDmlDeletePartition;
pub use self::payload_types::TxDmlInsertPartition;
pub use self::payload_types::TxDmlTableCommit;
pub use self::payload_types::TxPartitionChunk;
pub use self::payload_types::TxPartitionCommit;
pub use self::payload_types::TxPlacement;
pub use self::payload_types::TxPurpose;
pub use self::payload_types::UpdateColumnPatch;
pub use self::payload_types::UpdatePartitionCommit;
