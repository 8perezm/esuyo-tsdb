//! PostgreSQL wire protocol server (`esuyo-server`).
//!
//! Serves the existing synchronous SQL engine over the PostgreSQL
//! frontend/backend protocol (version 3.0) using the `pgwire` crate on
//! tokio. All engine work runs on the blocking thread pool via
//! `tokio::task::spawn_blocking` against a shared `Arc<Engine>`.
//!
//! Deviations from a real PostgreSQL backend (also in <https://tsdb.esuyo.com/docs/reference/postgresql-compatibility/>):
//! no TLS, timestamps truncated to microseconds on
//! the wire (binary format is i64 microseconds since 2000-01-01 UTC),
//! `CancelRequest` and `statement_timeout` cancel statements
//! cooperatively: a per-statement [`crate::CancelToken`] is checked by
//! the engine at chunk granularity and surfaces as SQLSTATE `57014`
//! (the blocking thread is awaited; it is never abandoned detached,
//! except as a last-resort fallback after a long grace period if the
//! engine is stuck in an uninterruptible segment), and
//! `--max-message-bytes` is enforced at the transport layer
//! ([`LimitedFrameStream`]): pgwire's codec alone accepts up to
//! ~1 GiB frames, so oversized frames are rejected from their length
//! header before the body is buffered (SQLSTATE `54000`, then the
//! connection is closed). Bind and CopyData may reach 64 MiB.

use std::collections::HashMap;

use std::fmt::Debug;

use std::net::SocketAddr;

use std::path::PathBuf;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use std::sync::Arc;

use std::time::Duration;

use async_trait::async_trait;

use bytes::{BufMut, Bytes, BytesMut};

use futures::sink::{Sink, SinkExt};

use futures::stream::StreamExt;

use pgwire::api::auth::cleartext::CleartextPasswordAuthStartupHandler;

use pgwire::api::auth::md5pass::{hash_md5_password, Md5PasswordAuthStartupHandler};

use pgwire::api::auth::sasl::scram::{gen_salted_password, ScramAuth, ScramSecret};

use pgwire::api::auth::sasl::SASLAuthStartupHandler;

use pgwire::api::auth::{
    finish_authentication, protocol_negotiation, save_startup_parameters_to_metadata, AuthSource,
    DefaultServerParameterProvider, LoginInfo, Password, ServerParameterProvider, StartupHandler,
};

use pgwire::api::cancel::DefaultCancelHandler;

use pgwire::api::copy::CopyHandler;

use pgwire::api::portal::{Format, Portal};

use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};

use pgwire::api::results::{CopyResponse, FieldFormat, FieldInfo, QueryResponse, Response, Tag};

use pgwire::api::stmt::{QueryParser, StoredStatement};

use pgwire::api::store::{Entry, MemPortalStore, PortalStore};

use pgwire::api::{
    ClientInfo, ClientPortalStore, ConnectionGuard, ConnectionHandle, ConnectionManager,
    DefaultClient, PgWireServerHandlers, PidSecretKeyGenerator, RandomPidSecretKeyGenerator, Type,
};

use pgwire::error::{
    ErrorInfo, PgWireError, PgWireResult, SEVERITY_ERROR, SEVERITY_FATAL, SEVERITY_WARNING,
};

use pgwire::messages::copy::{CopyData, CopyDone, CopyOutResponse};

use pgwire::messages::extendedquery::{
    Bind, BindComplete, Close, CloseComplete, Execute, Flush, Parse, ParseComplete,
};

use pgwire::messages::response::{
    GssEncResponse, NoticeResponse, NotificationResponse, ReadyForQuery, SslResponse,
    TransactionStatus,
};

use pgwire::messages::simplequery::Query;

use pgwire::messages::startup::ParameterStatus;

use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage, SslNegotiationMetaMessage};

use pgwire::tokio::server::{process_error, process_message, PgWireMessageServerCodec};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use tokio::net::{TcpListener, TcpStream};

use tokio::sync::Semaphore;

use tokio_util::codec::Framed;

use rayon::prelude::{IntoParallelIterator, ParallelIterator};

use crate::{CancelToken, Engine, Error as EngineError, QueryResult, ResultSet, SqlType, Value};

use copy::{CopyDirection, CopyFormat, CopyInState, CopySpec};

thread_local! {
    /// One-entry civil-date cache for the pg text encoder, keyed by
    /// exact day count. Time-series results are overwhelmingly
    /// timestamp-ordered, so consecutive rows usually share a day and
    /// skip `civil_from_days`' division chain entirely. A miss
    /// recomputes the pure function, so results are identical.
    static PG_CIVIL_CACHE: std::cell::Cell<(bool, i64, i64, u32, u32)> =
        const { std::cell::Cell::new((false, 0, 0, 0, 0)) };
}

// The connection's synthetic backend pid, carried across the await
// boundary until the engine call is handed to a `spawn_blocking` thread,
// where it becomes a thread-local for `pg_backend_pid()`.
tokio::task_local! {
    static BACKEND_PID: i32;
}

mod copy;

mod copy_file;

mod copy_out;

mod select_out;

mod auth;
mod cancel;
mod classify;
mod copy_resp;
mod core;
mod encoding;
mod extended;
mod params;
mod query;
mod server;
mod session;
mod subscription;
#[cfg(test)]
mod tests;
use self::auth::random_bytes;
#[cfg(test)]
use self::auth::stable_scram_salt;
pub use self::auth::AuthMode;
use self::auth::EnumStartupHandler;
use self::auth::EsuyoAuthSource;
pub use self::auth::PgConfig;
use self::auth::SilentAuthDrop;
use self::auth::TrustStartupHandler;
use self::auth::SCRAM_ITERATIONS;
use self::cancel::arm_query_cancel;
use self::cancel::arm_query_cancel_with_timeout;
use self::cancel::cancel_cycle_end;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::cancel::cancel_cycle_latched_count;
use self::cancel::cancel_cycle_start;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::cancel::cancel_idle_ignored_count;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::cancel::cancel_watcher_idle_exit_count;
use self::cancel::install_cancel_routing;
use self::cancel::CancelShared;
use self::cancel::QueryCancel;
use self::cancel::CANCEL_GRACE;
use self::classify::classify;
use self::classify::end_stmt_chain_and_error;
use self::classify::end_stmt_syntax_error;
use self::classify::err_info;
use self::classify::first_word;
use self::classify::map_engine_error;
use self::classify::next_token;
use self::classify::parse_options_param;
use self::classify::parse_result_memory_limit_value;
pub(crate) use self::classify::parse_startup_options;
use self::classify::split_top_level;
pub(crate) use self::classify::startup_pair_refusal;
use self::classify::stmt_and_chain;
use self::classify::stmt_end_and_chain;
use self::classify::strip_leading_comments;
use self::classify::take_parse_complete_markers;
#[cfg(feature = "fault-inject")]
pub use self::copy_resp::arm_copy_finish_panic_after_once;
#[cfg(feature = "fault-inject")]
pub use self::copy_resp::arm_copy_from_file_panic_after_once;
use self::copy_resp::copy_from_file_response;
use self::copy_resp::copy_out_response;
use self::copy_resp::copy_to_file_response;
use self::copy_resp::start_copy_in;
use self::copy_resp::EsuyoCopyHandler;
#[cfg(feature = "fault-inject")]
pub use self::core::arm_implicit_commit_panic_after_once;
use self::core::array_elem_oid;
use self::core::await_blocking_with_grace;
#[cfg(test)]
use self::core::build_writer_lane;
use self::core::canonical_show_value;
use self::core::canonicalise_timeout_pairs;
use self::core::cleanup_after_tx_end;
use self::core::clear_aborted_for_rollback_to;
use self::core::cursor_name_token;
use self::core::cursor_window_sql;
use self::core::drop_all_cursors;
use self::core::drop_cursors_at_commit;
use self::core::estimate_result_set_bytes;
use self::core::feed_last_write_seq;
use self::core::feed_write_seq;
use self::core::file_error_response;
use self::core::first_word_is_commit_end;
use self::core::first_word_is_write_head;
use self::core::handle_connection;
use self::core::implicit_tx_begin;
use self::core::implicit_tx_commit;
use self::core::implicit_tx_rollback;
use self::core::invalid_input;
use self::core::is_unnamed_portal;
use self::core::is_write_statement;
use self::core::journal_drain_epochs;
use self::core::journal_forget;
use self::core::journal_new_savepoint_epoch;
use self::core::journal_retag_epochs;
use self::core::mark_extended_error;
use self::core::note_cursor_declared;
use self::core::note_portal_created;
use self::core::note_statement_name;
use self::core::pump_notifications_for_client;
use self::core::reconcile_tx_status_after_error;
use self::core::rewrite_retry_safe;
use self::core::run_engine_blocking;
use self::core::run_engine_blocking_typed_lane;
use self::core::savepoint_name_token;
use self::core::schema_changed_retry_allowed;
use self::core::scrub_safety_limit_params;
#[cfg(test)]
use self::core::select_preflight;
use self::core::send_notice;
#[cfg(feature = "fault-inject")]
pub use self::core::set_engine_task_panic_after_once;
#[cfg(feature = "fault-inject")]
pub use self::core::set_engine_task_panic_before_once;
use self::core::simple_piece_kind;
use self::core::spawn_engine_blocking;
use self::core::statement_may_write;
use self::core::take_no_data_markers;
use self::core::try_stream_select_response;
use self::core::unquote_value;
use self::core::validate_esuyo_limit_pairs;
use self::core::validate_safety_limit_sets;
use self::core::CursorState;
use self::core::DataRowOwned;
use self::core::FetchAmount;
use self::core::FetchDir;
use self::core::PermitSlot;
use self::core::SimplePieceKind;
use self::core::SimpleSeg;
use self::core::MAX_EXECUTE_ROWS;
use self::core::PG_EPOCH_US;
use self::core::PG_USER_SETTABLE_NAMES;
use self::core::SCHEMA_CHANGED_RETRIES;
use self::core::SMALL_PACKET_LIMIT;
use self::core::TIMEOUT_GUCS;
use self::core::TYPE_INTERVAL;
use self::core::TYPE_TIME;
use self::core::TYPE_TIMESTAMPTZ;
use self::encoding::command_tag;
#[cfg(test)]
use self::encoding::encode_binary_text_value;
#[cfg(test)]
use self::encoding::encode_field;
#[cfg(test)]
use self::encoding::encode_field_from_column;
#[cfg(test)]
use self::encoding::encode_row_stream_item;
use self::encoding::encode_row_with_hint;
#[cfg(test)]
use self::encoding::fields_from_result_set;
use self::encoding::fields_from_select_plan;
use self::encoding::query_response;
use self::encoding::returning_command_tag;
use self::encoding::row_capacity_hint;
#[cfg(test)]
use self::encoding::row_stream;
use self::encoding::text_query_response;
use self::encoding::ROW_BATCH_PARALLEL_MIN;
use self::extended::flush_deferred;
use self::params::array_binary_encodable;
use self::params::d7_field_format;
#[cfg(test)]
use self::params::decode_binary;
use self::params::decode_params;
#[cfg(test)]
use self::params::decode_text;
use self::params::field_format;
use self::params::field_format_for_type;
#[cfg(test)]
use self::params::infer_text_value;
use self::params::pg_array_elem_oid;
#[cfg(test)]
use self::params::pg_type_of;
#[cfg(test)]
use self::params::pg_type_size;
#[cfg(test)]
use self::params::placeholder_scan_count;
use self::params::resolve_query_memory_limit;
use self::params::resolve_result_memory_limit;
use self::params::resolve_statement_timeout;
use self::params::resolve_timestamp_precision;
use self::params::PgQueryParser;
use self::params::PgStatement;
use self::query::handle_sql;
use self::query::quote_ident;
#[cfg(test)]
use self::query::sql_preview_for_log;
use self::query::Backend;
pub(crate) use self::query::StreamStatementRecorder;
use self::server::frame_read_timeout_secs_from_env;
use self::server::pump_notifications_at_ext_start;
use self::server::seed_params_from_startup;
pub use self::server::serve;
pub use self::server::start;
#[cfg(test)]
use self::server::FrameMemoryBudget;
#[cfg(test)]
use self::server::FrameScanner;
use self::server::LimitedFrameStream;
pub use self::server::ServerHandle;
use self::server::ServerInner;
use self::server::StartupKind;
use self::server::SERVER_VERSION;
use self::server::STARTUP_TIMEOUT;
#[cfg(test)]
use self::session::accepted_set_name;
use self::session::cycle_committed_counter;
use self::session::decode_params_in_session_zone;
use self::session::end_tx_params;
use self::session::enter_session_interval_style;
use self::session::feed_reported_params;
use self::session::lock_session;
use self::session::register_pg_session;
use self::session::resolve_role_limits;
use self::session::resolve_session_interval_style;
use self::session::resolve_session_timeout_ms;
use self::session::resolve_session_zone_name;
use self::session::session_is_superuser_live;
use self::session::session_state;
use self::session::validate_set_names;
use self::session::validate_style_params;
use self::session::wire_log;
use self::session::DeferredExecutes;
use self::session::EsuyoParamProvider;
use self::session::RoleConnReservation;
use self::session::SessionCmd;
use self::session::SessionState;
use self::session::TxOwnedEntry;
use self::session::TxOwnedKind;
