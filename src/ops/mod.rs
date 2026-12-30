//! Operability surface (see <https://tsdb.esuyo.com/docs/run/health-and-metrics/>):
//!
//! * [`MetricsRegistry`] — lock-free counters (connections, statements
//!   by kind/result, a latency histogram, rows ingested) recorded by
//!   the SQL engine, the `pg` frontend and the gateway. No SQL text
//!   or secrets are ever recorded: statement *kinds* come from a
//!   fixed allow-list derived from the first keyword.
//! * A hand-written HTTP/1.1 responder ([`start_metrics_server`])
//!   serving `/health`, `/ready` and `/metrics` (Prometheus text
//!   format) on an opt-in, loopback-only-by-default listen socket.
//!   Requests are size- and time-bounded; the responder has no
//!   dependencies beyond tokio.
//! * Offline backup/restore of a *stopped* data directory
//!   ([`backup_data_dir`] / [`restore_backup`] /
//!   [`verify_backup`]): a plain tree copy under a
//!   `<dest>/data/` + manifest layout, where the manifest lists
//!   every file with its size and CRC32C. Backup holds the source
//!   data-dir lock and restore holds the target's for the whole
//!   run, so both refuse while a server holds the directory; the
//!   root `.lock` file is never backed up or counted as data.
//!   Restore verifies the whole backup before touching the target
//!   and refuses to overwrite a non-empty target; a failed restore
//!   removes everything it created.

use std::collections::{BTreeMap, BTreeSet};

use std::fs;

use std::io;

use std::net::SocketAddr;

use std::path::{Component, Path, PathBuf};

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use std::sync::Arc;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::repl::Role;

// Test-only fault injection: fail the fsync of a file copied into a
// backup (ENOSPC simulation), so a test can prove a failed backup is
// never advertised as a valid one. One-shot, thread-local.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static BACKUP_SYNC_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
mod backup;
mod backup_manifest;
mod backup_tree;
mod checksum;
mod core;
mod metrics;
#[cfg(test)]
mod tests;
pub use self::backup::backup_data_dir;
pub use self::backup::backup_data_dir_allow_corrupt;
#[cfg(test)]
use self::backup::backup_dest_lock_path;
pub use self::backup::backup_online;
#[cfg(any(test, feature = "fault-inject"))]
use self::backup::backup_sync_check;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::backup::backup_sync_check;
pub use self::backup::cleanup_orphan_backup_staging;
use self::backup::create_dir_0700;
use self::backup::is_root_lock_file;
#[cfg(test)]
use self::backup::lock_backup_dest;
use self::backup::resolved_lexical;
pub use self::backup::restore_backup;
pub use self::backup::restore_backup_allow_corrupt;
#[cfg(test)]
use self::backup::restore_backup_inner;
pub use self::backup::restore_backup_until;
pub use self::backup::restore_backup_until_allow_corrupt;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::backup::set_backup_sync_fault;
use self::backup::set_file_mode_0600;
use self::backup::table_stats_for;
use self::backup::unique_tmp_suffix;
use self::backup::verify_restored_tree_clean;
pub use self::backup::BackupReport;
pub use self::backup::OnlineBackupOptions;
pub use self::backup::RestoreReport;
pub use self::backup::TableStat;
pub use self::backup::BACKUP_DATA_DIR;
use self::backup::DATA_DIR_LOCK_NAME;
use self::backup_manifest::archive_record_anchor;
pub use self::backup_manifest::archive_wal_segments;
pub use self::backup_manifest::archive_wal_segments_with_lineage;
use self::backup_manifest::read_archive_lineage;
use self::backup_manifest::read_manifest;
use self::backup_manifest::resolve_chain;
use self::backup_manifest::scan_effective_missing_columns;
use self::backup_manifest::segment_first_seq;
pub use self::backup_manifest::verify_backup;
pub use self::backup_manifest::verify_backup_deep;
use self::backup_manifest::verify_resolved;
use self::backup_manifest::verify_tree;
use self::backup_manifest::write_manifest;
pub use self::backup_manifest::ArchiveReport;
use self::backup_manifest::Manifest;
use self::backup_manifest::ManifestEntry;
pub use self::backup_manifest::VerifyReport;
pub use self::backup_manifest::BACKUP_MANIFEST_NAME;
pub use self::backup_manifest::WAL_LINEAGE_FILE;
use self::backup_tree::backup_pool;
#[cfg(test)]
use self::backup_tree::backup_thread_count;
use self::backup_tree::collect_partition_metas;
use self::backup_tree::collect_tree;
use self::backup_tree::create_parent_dirs;
use self::backup_tree::escape_rel;
use self::backup_tree::has_data_evidence;
use self::backup_tree::mtime_ms_of;
use self::backup_tree::refuse_corrupt_source;
use self::backup_tree::rel_is_schema_stamp_partition;
use self::backup_tree::rel_path_from_slash;
use self::backup_tree::scan_tree_source;
use self::backup_tree::schema_column_files;
use self::backup_tree::sealed_all_zero_columns_corrupt;
use self::backup_tree::slash_rel;
use self::backup_tree::unescape_rel;
use self::backup_tree::FileHash;
use self::backup_tree::SourceCheck;
use self::checksum::copy_file_crc;
use self::checksum::copy_file_crc_prefix;
pub use self::checksum::crc32c;
use self::checksum::file_crc;
use self::checksum::prefix_crc32c;
pub use self::checksum::sha256_hex;
pub use self::checksum::Crc32c;
pub use self::checksum::Sha256;
use self::core::corrupt;
use self::core::invalid;
pub use self::core::OpsError;
pub use self::core::OpsResult;
use self::core::PartialDestGuard;
use self::core::BACKUP_STAGING_MARKER_MAGIC;
pub use self::core::BACKUP_STAGING_MARKER_NAME;
pub use self::metrics::count_partitions;
pub use self::metrics::data_dir_writable;
pub use self::metrics::drop_trash_stats;
pub use self::metrics::engine_snapshot;
pub use self::metrics::gateway_readiness;
#[cfg(feature = "server")]
pub use self::metrics::gateway_snapshot;
pub use self::metrics::parse_request_head;
pub use self::metrics::readiness;
pub use self::metrics::readiness_with_quorum_fresh;
pub use self::metrics::render_prometheus;
pub use self::metrics::sanitize_label;
#[cfg(feature = "server")]
pub use self::metrics::start_metrics_server;
pub use self::metrics::strip_leading_comments;
pub use self::metrics::validate_metrics_addr;
pub use self::metrics::wal_bytes_in;
pub use self::metrics::ConnectionGuard;
pub use self::metrics::GatewayNodeSnapshot;
pub use self::metrics::MetricsRegistry;
#[cfg(feature = "server")]
pub use self::metrics::MetricsServerHandle;
pub use self::metrics::MetricsSnapshot;
pub use self::metrics::RegistrySnapshot;
#[cfg(feature = "server")]
pub use self::metrics::SnapshotProvider;
pub use self::metrics::StatementKind;
pub use self::metrics::LATENCY_BUCKETS_SECS;
pub use self::metrics::MAX_CONCURRENT_REQUESTS;
pub use self::metrics::MAX_REQUEST_BYTES;
pub use self::metrics::REQUEST_TIMEOUT;
pub use self::metrics::RESPONSE_TIMEOUT;
pub use self::metrics::STATEMENT_KIND_COUNT;
