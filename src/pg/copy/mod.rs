//! Phase 7b: PostgreSQL `COPY` support.
//!
//! Format parsers are incremental across `CopyData` chunks and feed
//! the shared typed builder in `crate::sql::exec`. Atomic semantics
//! (design §3): chunks of `--copy-chunk-rows` (default 100k) land
//! invisibly under one transaction on the TX substrate; a single
//! commit marker at `CopyDone` publishes the whole load. Any
//! failure — parse error, cancel, disconnect — discards every
//! landed row and reports the error.

use pgwire::error::ErrorInfo;

use crate::decimal::Decimal;

use crate::sql::catalog::TableHandle;

use crate::sql::exec::{CopyTxState, PartitionedColumns, RawScalar};

use crate::sql::value::column_value;

use crate::types::{ColumnData, ColumnDef, ColumnType, Date};

use crate::Value;

use std::sync::Arc;
mod binparse;
mod encode;
mod encode_out;
mod spec;
mod state;
#[cfg(test)]
mod tests;
mod textin;
pub(crate) use self::binparse::BinaryParser;
use self::binparse::BINARY_HEADER;
use self::encode::cell_text_rs_precision;
use self::encode::encode_csv_field;
use self::encode::encode_field_binary;
use self::encode::encode_field_binary_rs;
#[cfg(test)]
use self::encode::escape_text_bytes;
use self::encode::escape_text_value;
use self::encode::push_char_bytes;
use self::encode::write_text_cell_bytes;
pub(crate) use self::encode::OUT_INTERVAL_TYPMOD;
pub(crate) use self::encode_out::copy_out_initial_prefix;
#[cfg(test)]
pub(crate) use self::encode_out::encode_copy_out;
#[cfg(test)]
pub(crate) use self::encode_out::encode_copy_out_rs;
pub(crate) use self::encode_out::encode_copy_out_rs_precision;
#[cfg(test)]
pub(crate) use self::encode_out::encode_copy_out_stream_chunk;
pub(crate) use self::encode_out::encode_copy_out_stream_chunk_precision;
#[cfg(test)]
use self::encode_out::encode_csv_row;
#[cfg(test)]
use self::encode_out::encode_header_line;
pub(crate) use self::spec::parse_copy_spec;
pub(crate) use self::spec::CopyDirection;
pub(crate) use self::spec::CopyFormat;
pub(crate) use self::spec::CopySpec;
pub(crate) use self::spec::ForceQuote;
#[cfg(test)]
pub(crate) use self::spec::SubscribeSpec;
use self::state::after_eof_err;
use self::state::check_header_fields;
use self::state::copy_parse_err;
use self::state::copy_too_large_err;
use self::state::data_err;
use self::state::located_copy_err;
use self::state::nul_err;
use self::state::proto_err;
use self::state::push_row_fields;
use self::state::utf8_err;
pub(crate) use self::state::CopyInState;
use self::state::MAX_INCOMPLETE_COPY_BYTES;
pub(crate) use self::textin::CsvParser;
use self::textin::CsvState;
pub(crate) use self::textin::TextParser;
