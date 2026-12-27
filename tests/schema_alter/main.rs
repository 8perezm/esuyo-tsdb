//! Schema v2 / ALTER (design §§4–7): B1 omission-fill tests.
//!
//! A schema carrying `ColumnDefault`s is created through the library
//! `Database` API (so the defaults land in the on-disk `.schema` v2
//! file), then reopened through `Engine`. INSERTs that omit a
//! defaulted column must fill the default; explicitly targeted
//! NULLs and columns without defaults keep the NULL sentinel.

use std::fs;

use std::path::{Path, PathBuf};

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use std::sync::Arc;

use std::time::{Duration, Instant};

use esuyo_tsdb::repl::record::AlterOp;

use esuyo_tsdb::repl::state::Role;

#[cfg(feature = "fault-inject")]
use esuyo_tsdb::{
    set_alter_fault, ALTER_FAULT_AFTER_FLIP, ALTER_FAULT_AFTER_MARKER, ALTER_FAULT_MID_BUILD,
    ALTER_FAULT_MID_SCHEMA, ALTER_FAULT_PRE_FLIP,
};

use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnDefault, ColumnType, Database, Date, Decimal, Engine,
    EngineOptions, Error, LogRecord, QueryResult, RecordKind, ReplConfig, ReplState, Value,
    FLOAT_NULL, INT_NULL, LONG_NULL, REAL_NULL, SHORT_NULL,
};
mod basics;
mod checkpoint_pause;
mod faults_crash;
mod late_forms;
mod replay_crash;
mod retype;
use self::basics::alter_test_lock;
use self::basics::col_with;
use self::basics::find_files;
use self::basics::ok;
use self::basics::value_rows;
use self::basics::TS_2026_12_11_09_00;
use self::checkpoint_pause::alter_record;
use self::checkpoint_pause::col_numeric;
use self::checkpoint_pause::fresh_numeric_engine;
use self::checkpoint_pause::numeric_final_schema;
use self::checkpoint_pause::retype_op;
use self::checkpoint_pause::stored_floats;
use self::checkpoint_pause::stored_ints;
use self::checkpoint_pause::stored_longs;
use self::checkpoint_pause::stored_schema;
use self::checkpoint_pause::stored_shorts;
use self::faults_crash::clear_wal_files;
use self::faults_crash::replicated_engine_one_record_segments;
use self::faults_crash::seed_drop_shape;
use self::faults_crash::seed_syms;
#[cfg(feature = "fault-inject")]
use self::faults_crash::PUBLISH_FAULT_POINTS;
use self::late_forms::n7_num;
use self::replay_crash::assert_pairs;
use self::replay_crash::count_rows;
use self::replay_crash::insert_post_fault_rows;
use self::replay_crash::replicated_engine;
use self::replay_crash::seed_three_dates;
