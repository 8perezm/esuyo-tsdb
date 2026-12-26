//! Phase 6a Raft consensus tests: in-process 1/3/5-node clusters over
//! the real TCP transport (port 0 allocated first), an in-process
//! per-edge fault layer (drop/delay/partition/heal, apply pause), and
//! kill/restart at seeded points.
//!
//! Ignored soak variants (documented long runs):
//!   cargo test --features server --test raft_cluster -- --ignored
//! These repeat the acked-writes-survive-leader-kill loop with many
//! more seeds / longer churn and are excluded from the default
//! (<180s debug) suite.

#![cfg(feature = "server")]

use std::collections::BTreeMap;

use std::fs;

use std::path::{Path, PathBuf};

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use std::sync::Arc;

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use esuyo_tsdb::gateway::{start as gw_start, GatewayConfig, NodeSpec};

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};

use esuyo_tsdb::repl::net::{admin_command, start_node, NodeConfig, NodeHandle};

use esuyo_tsdb::repl::raft::{
    start_raft_node, FaultControl, RaftConfig, RaftReadMode, RaftRuntime,
};

#[cfg(feature = "fault-inject")]
use esuyo_tsdb::{
    arm_delete_pause_for, delete_pause_reached, release_delete_pause, set_alter_fault,
    ALTER_FAULT_AFTER_FLIP, ALTER_FAULT_AFTER_MARKER, ALTER_FAULT_MID_BUILD,
    ALTER_FAULT_MID_SCHEMA, ALTER_FAULT_PRE_FLIP,
};

use esuyo_tsdb::{
    CancelToken, Engine, EngineOptions, Error, QueryResult, ReplConfig, ReplMode, ReplState, Role,
    Value, WalSync,
};
mod harness;
mod tests_a;
mod tests_b;
mod tests_c;
mod tests_d;
mod tests_e;
mod tests_f;
mod tests_g;
use self::harness::assert_byte_identical;
use self::harness::assert_prefix;
use self::harness::count;
use self::harness::create_table;
use self::harness::default_secret;
use self::harness::insert_batch;
use self::harness::insert_batch_sql;
use self::harness::make_engine;
use self::harness::state_digest;
use self::harness::try_count;
use self::harness::values;
use self::harness::wait_applied;
use self::harness::wait_count;
use self::harness::Cluster;
use self::harness::RNode;
use self::harness::ELECTION_MAX_MS;
use self::harness::ELECTION_MIN_MS;
use self::harness::SECRET;
use self::tests_b::cluster_diag;
use self::tests_b::gw_connect;
use self::tests_d::assert_no_failed_nodes;
use self::tests_d::start_pg_chunk2;
#[cfg(feature = "fault-inject")]
use self::tests_e::raft_alter_test_lock;
use self::tests_f::assert_clustered_layout_equal;
use self::tests_f::assert_delete_converged;
use self::tests_f::assert_partition_sealed_everywhere;
use self::tests_f::create_clustered_trades_on_leader;
use self::tests_f::delete_on_leader;
use self::tests_f::insert_clustered_on_leader;
use self::tests_f::insert_clustered_syms_sql;
use self::tests_f::raft_delete_lock;
use self::tests_f::sql_on_leader;
use self::tests_f::wait_all_applied;
