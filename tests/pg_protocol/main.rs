//! PostgreSQL wire protocol tests: an in-process `esuyo-server` on
//! port 0 driven by `tokio-postgres` (extended + simple protocol), plus
//! raw-protocol tests (portal suspension, transaction-status bytes,
//! binary parameters/results, fuzzing) via hand-built frontend messages.
//!
//! The psql-16 introspection commands (`\l`, `\dt`, `\d t`, `\dn`,
//! `\conninfo`) are reproduced as the SQL they issue (see
//! `psql_introspection_sql`) since psql itself is only available inside
//! WSL on the development machine.

#![cfg(feature = "server")]

use std::collections::HashMap;

use std::net::SocketAddr;

use std::sync::Arc;

use std::time::{Duration, Instant};

use futures::StreamExt;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use tokio::net::TcpStream;

use tokio_postgres::types::Type;

use tokio_postgres::{Client, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};

use esuyo_tsdb::{
    arm_insert_many_pause, arm_query_pause_next_for_engine, delete_fault_checkpoint_disarm,
    insert_many_pause_reached, query_pause_reached, release_insert_many_pause, release_query_pause,
    set_delete_fault, Engine, QueryResult, Value, DELETE_FAULT_AFTER_JOURNAL,
};
mod auth_simple;
mod binary_types;
mod extended;
mod harness;
mod pipelined;
mod session_guc;
mod wire_sql;
use self::harness::base_config;
use self::harness::bind_msg;
use self::harness::connect;
use self::harness::connect_ok;
use self::harness::count_kind;
use self::harness::cstr;
use self::harness::days_from_civil;
use self::harness::db_code;
use self::harness::decode_raw_row;
use self::harness::decode_text_row;
use self::harness::describe_msg;
use self::harness::engine_value_rows;
use self::harness::error_code;
use self::harness::execute_msg;
use self::harness::flush_msg;
use self::harness::frame;
use self::harness::parse_fields;
use self::harness::parse_msg;
use self::harness::pg_us;
use self::harness::raw_connect;
use self::harness::raw_simple;
use self::harness::read_backend_msg;
use self::harness::read_until_ready;
use self::harness::ready_status;
use self::harness::seeded_engine;
use self::harness::simple_text_rows;
use self::harness::start_server;
use self::harness::startup_packet;
use self::harness::sync_msg;
