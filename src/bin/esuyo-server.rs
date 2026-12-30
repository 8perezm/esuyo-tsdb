//! `esuyo-server`: serve the esuyo-tsdb engine over the PostgreSQL wire
//! protocol. See <https://tsdb.esuyo.com/docs/reference/postgresql-compatibility/> for the supported surface and
//! deviations from a real PostgreSQL backend.
//!
//! Usage:
//!   esuyo-server --data-dir <path|:memory:> [--listen 127.0.0.1:5432]
//!                [--user esuyo] [--password-file <path>]
//!                [--auth scram|md5|cleartext|trust]
//!                [--max-connections 100] [--idle-timeout-secs N]
//!                [--statement-timeout-ms N] [--max-message-bytes N]
//!                [--log-queries]
//!                [--copy-dir <dir>] [--copy-file-max-bytes <n>]
//!                [--tier <name>=<path>]... [--tier-move-rate-bytes-per-sec <n>]
//!                [--tier-policy-scan-secs <n>]
//!
//! The password comes from `--password-file` (trailing newline stripped)
//! or the `ESUYO_PASSWORD` environment variable. `--data-dir :memory:`
//! runs an in-memory engine (data lost on exit), intended for tests and
//! demos. Press Ctrl-C for graceful shutdown.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use esuyo_tsdb::pg::{AuthMode, PgConfig};
use esuyo_tsdb::repl::net::{admin_command, read_secret_file, start_node, NodeConfig};
use esuyo_tsdb::repl::raft::{start_raft_node, FaultControl, RaftConfig, RaftReadMode};
use esuyo_tsdb::{AckMode, Engine, EngineOptions, ReplConfig, ReplMode, ReplState, Role, WalSync};

const USAGE: &str = "\
Usage: esuyo-server --data-dir <path|:memory:> [options]

Options:
  --data-dir <path>        Data directory (created if needed), or :memory:
  --listen <addr>          Listen address (default 127.0.0.1:5432)
  --user <name>            Accepted user name (default esuyo)
  --password-file <path>   File holding the password (one trailing newline stripped)
  --auth <mode>            scram|md5|cleartext|trust (default scram; trust is loopback-only)
  --max-connections <n>    Maximum concurrent connections (default 100)
  --idle-timeout-secs <n>  Close connections idle this long; 0 disables (default 0)
  --frame-read-timeout-secs <n>  Per-frame read deadline in seconds: a declared frame body must complete within n seconds or the connection closes (mid-frame only; idle pooled connections unaffected); 0 disables (default 30, env ESUYO_FRAME_READ_TIMEOUT_SECS). Applies to PG + replication ports
  --statement-timeout-ms <n> Per-statement timeout in ms (cooperative; SQLSTATE 57014), overridable per session via SET statement_timeout; 0 disables (default 0)
  --idle-in-transaction-timeout-ms <n> Terminate (FATAL 25P03, transaction rolled back) a session idle in a transaction block longer than n ms; 0 disables (default 0); overridable per session via SET idle_in_transaction_session_timeout
  --idle-session-timeout-ms <n> Terminate (FATAL 57P05) a session idle outside a transaction longer than n ms; 0 disables (default 0); overridable per session via SET idle_session_timeout
  --max-message-bytes <n>  Maximum query message size in bytes (default 16777216)
  --copy-chunk-rows <n>    Rows per invisible chunk during COPY FROM STDIN (default 100000; the whole COPY is atomic — a failed COPY lands zero rows)
  --copy-dir <dir>         Enable server-side COPY FROM/TO '<path>' under <dir> (Linux only, superuser sessions only — table privileges alone never reach a server file). Paths are confined to this directory: symlinks, escapes, devices and FIFOs are refused. Must not be, contain, or be inside the data dir. Without this flag both statements are refused
  --copy-file-max-bytes <n>  Hard size limit for one server-side COPY file (default 1073741824)
  --result-memory-limit-bytes <n>  Per-query result-memory guard for shapes that must materialise: REJECTS an oversized result with SQLSTATE 53200 after building it (does not bound memory). Default 0 = off; overridable per session via SET esuyo_result_memory_limit (non-superusers may only lower an operator-set limit, else 42501)
  --query-memory-limit-bytes <n>  Per-statement materialisation budget (bytes, 0 = off, default min(1/8 of physical memory, 4 GiB)). Oversized sorts/GROUP BY/windows/joins fail with SQLSTATE 53200 while building, leaving the server and concurrent INSERTs unaffected. Env ESUYO_QUERY_MEMORY_LIMIT_BYTES; per session SET esuyo_query_memory_limit (non-superusers may only lower an operator-set limit; raising or 0 needs superuser, else 42501)
  --total-memory-limit-bytes <n>  Process-wide budget across all active statements (bytes, 0 = off, default min(1/4 of physical memory, 4 GiB)). Env ESUYO_TOTAL_MEMORY_LIMIT_BYTES
  --log-queries            Log every query to stderr (useful for capturing real-client SQL, e.g. psql -E output)
  --role <leader|replica|standalone>  Node role (default standalone; persisted in <data-dir>/.repl_state)
  --repl-listen <addr|off> Replication listen address (default 127.0.0.1:5433 for leader/replica)
  --follow <addr>          Follow the leader at repl address host:port (implies replica)
  --cluster-secret-file <path>  Cluster secret file for replication HMAC auth (required unless --repl-insecure-loopback)
  --repl-insecure-loopback  Allow replication/Raft listener WITHOUT a cluster secret, loopback only: any local process can then read the replication stream, and mutating admin ops (promote/demote/compact/add-node/remove-node) still require a secret. The server refuses to start replication without a secret unless this flag is given, and prints a WARNING when it is used
  --node-id <id>           Node identity persisted in .repl_state
  --wal-sync <always|batch|none>  WAL fsync policy (default batch)
  --wal-dir <path>         WAL directory override (default <data-dir>/wal)
  --wal-segment-bytes <n>  WAL segment rotation size (default 67108864)
  --wal-retain-bytes <n>   Retain at most n bytes of sealed WAL segments; default 268435456 (256 MiB); 0 = unlimited (explicit opt-out; with --archive-wal the purge still never deletes a segment before it is archived)
  --wal-retain-segments <n> Retain at least n WAL segments; 0 = no minimum
  --archive-wal <dir>      Continuously archive WAL segments into <dir> (for point-in-time recovery with admin restore --until)
  --ack-mode <local|replicas=N>  Leader ack mode (default local; raft mode requires local)
  --ack-timeout-ms <n>     Ack-mode timeout (default 5000)
  --raft-id <n>            Raft node id (u64); enables Raft mode (automatic leader election, no --role/--follow)
  --raft-peer <id>=<pg_host:port>@<raft_host:port>  Cluster peer (repeatable; @pg part optional); advertised raft addr is the right side
  --raft-listen <addr>     Raft RPC bind address (default: this node's raft-peer addr, else --repl-listen)
  --raft-proxy-peer <id>=<addr>  Dial override for a peer (repeatable; used by scripts/raft_nemesis.py proxies)
  --raft-election-timeout-ms <min>-<max>  Randomized election timeout range (default 500-1000)
  --raft-heartbeat-ms <n>  Raft heartbeat interval (default 150)
  --raft-read-mode <readindex|lease|none>  Leader read mode (default readindex)
  --raft-write-timeout-ms <n>  Write confirmation timeout; 0 = derived from election timeouts
  --tier <name>=<path>     Extra storage tier root (repeatable; hot tier is --data-dir), e.g. --tier warm=/data2/esuyo --tier cold=/data3/esuyo. Persisted in <data-dir>/.tiers: a restart with a recorded tier root missing refuses to boot rather than hide its partitions
  --tier-move-rate-bytes-per-sec <n>  Tier-move copy rate cap in bytes/sec (0 = unlimited, default)
  --tier-policy-scan-secs <n>  Background tier-policy scan interval in seconds (default 30)
  --metrics-listen <addr|off>  HTTP /health+/ready+/metrics listen address (default off); loopback only unless --metrics-allow-non-loopback
  --metrics-allow-non-loopback  Allow --metrics-listen on a non-loopback address (explicit opt-in)
  -v, --version            Show version and exit
  -h, --help               Show this help

Password: --password-file, else $ESUYO_PASSWORD. Required unless --auth trust.

Admin: esuyo-server admin [--addr host:port] <status|promote|demote|compact|snapshot|add-node|remove-node|backup|restore|verify|verify-data|cluster> [arg]
       [--cluster-secret-file <path>] [--node-id <id>]
       (raft mode: promote/demote disabled; add-node takes <id>=<raft-addr>, remove-node takes <id>;
        snapshot, add-node and remove-node are raft mode only;
        backup/restore/verify/verify-data/cluster are offline commands, detailed below)

Offline clustering converter (Phase 7a; no running node needed — stop the
server first; see https://tsdb.esuyo.com/docs/model/clustered-partitions/):
  esuyo-server admin cluster <data-dir> --table <name> [--column <sym-col>]
       Rewrites every partition of the table into symbol-clustered
       (parted) layout. --column defaults to the table's persisted
       CLUSTER BY column (<data-dir>/<table>.cluster), else `sym`.
       Crash-safe and idempotent; prints per-partition throughput.

Backup/restore (see https://tsdb.esuyo.com/docs/run/backup-and-restore/):
  esuyo-server admin backup <data-dir> <dest>   Offline backup (server stopped;
       enforced via the data-dir lock). dest must not exist or be empty.
  esuyo-server admin backup --online <dest> [--addr host:port] [--user name]
       [--password-file path] [--incremental-from <parent-backup>]
       [--rate-limit-mb-s <n>] [--prefer-follower]
       Online backup against a RUNNING server: sends the admin-only
       SQL BACKUP TO '<dest>' over the PostgreSQL wire. <dest> (and
       <parent-backup>) are server-side paths. --addr points at any
       node's pg listener (default 127.0.0.1:5432); with
       --prefer-follower point --addr at a follower to back up from it
       (BACKUP is node-local; gateway routing is leader-bound).
       Progress is not streamed over the wire; the final row reports
       dest/wal_seq/term/files/bytes.
  esuyo-server admin restore <backup-dir> <data-dir> [--until <wal_seq> --wal-dir <archive>]
       Restore requires the target empty/absent and verifies first.
       --until replays archived WAL records base_seq+1..=<wal_seq>
       (numeric seq only; timestamps are not supported) from
       --wal-dir onto the restored base backup.
  esuyo-server admin verify <backup-dir> [--deep]
       Verify is read-only. --deep additionally restores into a
       scratch tree, opens it, and compares per-table row counts and
       content CRCs against the manifest.
  esuyo-server admin verify-data <data-dir>
       Verifies every partition's column files against their
       .checksums sidecars and checks that all columns hold the
       same number of complete rows (read-only; exit 1 on any
       mismatch, malformed sidecar, unequal or partial column
       lengths, a missing raw column or a partition that is behind
       the WAL). Partitions without a sidecar report unverified
       and are counted as unprotected in the summary.
";

/// Every working `admin` subcommand (online ops against a running
/// node plus the offline backup/restore/verify/cluster commands).
/// The unknown-subcommand error lists all of them.
const ADMIN_SUBCOMMANDS: &str = "status|promote|demote|compact|snapshot|add-node|remove-node|backup|restore|verify|verify-data|cluster";

const ADMIN_OPS: [&str; 12] = [
    "status",
    "promote",
    "demote",
    "compact",
    "snapshot",
    "add-node",
    "remove-node",
    "backup",
    "restore",
    "verify",
    "verify-data",
    "cluster",
];

/// Focused help for one `admin` subcommand (`admin <op> --help`).
/// Deliberately NOT the whole top-level usage: each text stands on
/// its own and mentions only that subcommand.
fn admin_subcommand_help(op: &str) -> String {
    match op {
        "backup" => "\
Usage: esuyo-server admin backup <data-dir> <dest> [--allow-corrupt]
       esuyo-server admin backup --online <dest> [--addr host:port] [--user name]
           [--password-file path] [--incremental-from <parent-backup>]
           [--rate-limit-mb-s <n>] [--prefer-follower] [--allow-corrupt]
Offline backup (server stopped; enforced via the data-dir lock). dest must
not exist or be empty. A destination already in use by another backup
(in this process or another) is refused with a clear error; a sibling
lock file .<dest-name>.backup-lock guards it across processes. The
manifest (written last, fsynced) is the completion marker: a backup
without one is incomplete. --online backs up a RUNNING server over the
wire (SQL BACKUP TO '<dest>'); <dest> is then a server-side path.
Success output reports manifest_sha256: pin it outside the backup
directory to anchor later verifies.
"
        .to_string(),
        "restore" => "\
Usage: esuyo-server admin restore <backup-dir> <data-dir> [--until <wal_seq> --wal-dir <archive>] [--allow-corrupt]
Restore requires the target empty/absent and verifies first. --until
replays archived WAL records base_seq+1..=<wal_seq> (numeric seq only)
from --wal-dir onto the restored base backup.
"
        .to_string(),
        "verify" => "\
Usage: esuyo-server admin verify <backup-dir> [--deep]
Verify a backup-directory manifest (read-only): per-file SHA-256
digests and the manifest digest are checked when recorded, plus
CRC32C. Output reports integrity=sha256|legacy_crc_only and
manifest_sha256. Legacy backups without SHA-256 digests still verify
and restore, with a VERIFY-LEGACY-CRC-ONLY notice. --deep additionally
restores into a scratch tree, opens it, and compares per-table row
counts and content CRCs against the manifest.
"
        .to_string(),
        "verify-data" => "\
Usage: esuyo-server admin verify-data <data-dir>
Verifies every partition's column files against their .checksums
sidecars and checks that all columns hold the same number of
complete rows (read-only; exit 1 on any mismatch, malformed
sidecar, or unequal/partial column lengths). Partitions without a
sidecar report unverified and are counted as unprotected in the
summary ('N partitions unprotected (no checksum yet)').
"
        .to_string(),
        "cluster" => "\
Usage: esuyo-server admin cluster <data-dir> --table <name> [--column <sym-col>]
Rewrites every partition of the table into symbol-clustered (parted)
layout, in place (server stopped). --column defaults to the table's
persisted CLUSTER BY column (<data-dir>/<table>.cluster), else `sym`.
Crash-safe and idempotent; prints per-partition throughput.
"
        .to_string(),
        "status" => "\
Usage: esuyo-server admin [--addr host:port] [--cluster-secret-file <path>] status
Ask a running node (over its replication listener) for its status:
role, term, applied seq, peers and lag. Mutating ops need the secret.
"
        .to_string(),
        "promote" => "\
Usage: esuyo-server admin [--addr host:port] [--cluster-secret-file <path>] promote
Manual mode only: bump the persisted term, write a TermStart record
and become Leader on the addressed node. Refused in Raft mode (the
leader is elected automatically).
"
        .to_string(),
        "demote" => "\
Usage: esuyo-server admin [--addr host:port] [--cluster-secret-file <path>] demote [<leader-addr>]
Manual mode only: become Replica and follow <leader-addr> (persisted;
the follower loop re-resolves it on every poll cycle). Refused in
Raft mode.
"
        .to_string(),
        "compact" => "\
Usage: esuyo-server admin [--addr host:port] [--cluster-secret-file <path>] compact
Manual mode: compact WAL segments before the applied seq (no
snapshot). Raft mode: maps to the snapshot bridge operation.
"
        .to_string(),
        "snapshot" => "\
Usage: esuyo-server admin [--addr host:port] [--cluster-secret-file <path>] snapshot
Raft mode only: trigger a snapshot on the addressed node.
"
        .to_string(),
        "add-node" => "\
Usage: esuyo-server admin [--addr host:port] [--cluster-secret-file <path>] add-node <id>=<raft-addr>
Raft mode only: add a learner node and then voter <id> at <raft-addr>
via joint consensus; the new node catches up by replication/snapshot.
"
        .to_string(),
        "remove-node" => "\
Usage: esuyo-server admin [--addr host:port] [--cluster-secret-file <path>] remove-node <id>
Raft mode only: remove node <id> from the membership via joint
consensus.
"
        .to_string(),
        _ => format!(
            "Usage: esuyo-server admin <{ADMIN_SUBCOMMANDS}> [args]\n\
             Run `esuyo-server admin <subcommand> --help` for one subcommand.\n"
        ),
    }
}

/// If `argv` is `admin ... -h|--help`, print the help for the first
/// recognised subcommand token (or the admin overview when there is
/// none) and return the exit code to use.
fn admin_help_exit(argv: &[String]) -> Option<ExitCode> {
    if argv.get(1).map(|s| s.as_str()) != Some("admin") {
        return None;
    }
    if !argv[2..].iter().any(|t| t == "-h" || t == "--help") {
        return None;
    }
    match argv[2..].iter().find(|t| ADMIN_OPS.contains(&t.as_str())) {
        Some(op) => print!("{}", admin_subcommand_help(op)),
        None => print!(
            "Usage: esuyo-server admin <{ADMIN_SUBCOMMANDS}> [args]\n\
             Run `esuyo-server admin <subcommand> --help` for one subcommand.\n"
        ),
    }
    Some(ExitCode::SUCCESS)
}

struct Args {
    data_dir: Option<String>,
    listen: SocketAddr,
    user: String,
    password_file: Option<String>,
    auth: AuthMode,
    max_connections: usize,
    idle_timeout_secs: u64,
    frame_read_timeout_secs: u64,
    statement_timeout_ms: u64,
    idle_in_transaction_timeout_ms: u64,
    idle_session_timeout_ms: u64,
    max_message_bytes: usize,
    copy_chunk_rows: usize,
    copy_dir: Option<String>,
    copy_file_max_bytes: u64,
    result_memory_limit_bytes: u64,
    query_memory_limit_bytes: u64,
    total_memory_limit_bytes: u64,
    log_queries: bool,
    help: bool,
    role: Option<Role>,
    repl_listen: Option<String>,
    follow: Option<String>,
    cluster_secret_file: Option<String>,
    node_id: Option<String>,
    wal_sync: Option<WalSync>,
    wal_dir: Option<String>,
    wal_segment_bytes: Option<u64>,
    wal_retain_bytes: Option<u64>,
    wal_retain_segments: Option<usize>,
    archive_wal: Option<String>,
    ack_mode: Option<AckMode>,
    ack_timeout_ms: Option<u64>,
    raft_id: Option<u64>,
    raft_peers: Vec<String>,
    raft_proxy_peers: Vec<String>,
    raft_listen: Option<String>,
    raft_election_timeout_ms: Option<(u64, u64)>,
    raft_heartbeat_ms: Option<u64>,
    raft_read_mode: Option<RaftReadMode>,
    raft_write_timeout_ms: Option<u64>,
    metrics_listen: Option<SocketAddr>,
    metrics_allow_non_loopback: bool,
    tiers: Vec<String>,
    tier_move_rate_bytes_per_sec: Option<u64>,
    tier_policy_scan_secs: Option<u64>,
    repl_insecure_loopback: bool,
}

/// Parse `--tier <name>=<path>`.
fn parse_tier_arg(v: &str) -> Result<(String, PathBuf), String> {
    let (name, path) = v
        .split_once('=')
        .ok_or_else(|| format!("--tier expects <name>=<path>, got {v}"))?;
    let name = name.trim().to_ascii_lowercase();
    if !esuyo_tsdb::tiering::valid_tier_name(&name) || name == esuyo_tsdb::tiering::HOT_TIER {
        return Err(format!(
            "--tier name {name:?} is invalid (hot is reserved for --data-dir; use [a-z0-9_-])"
        ));
    }
    if path.trim().is_empty() {
        return Err(format!("--tier expects a non-empty path, got {v}"));
    }
    Ok((name, PathBuf::from(path.trim())))
}

/// Parse `--raft-peer <id>=<pg>@<raft>` (or `<id>=<raft>`): returns
/// (id, raft advertised addr). The pg part, when present, is validated
/// only as non-empty; clients/gateway discover nodes separately.
fn parse_raft_peer(v: &str) -> Result<(u64, String), String> {
    let (id_s, rest) = v
        .split_once('=')
        .ok_or_else(|| format!("--raft-peer expects <id>=<pg>@<raft>, got {v}"))?;
    let id: u64 = id_s
        .trim()
        .parse()
        .map_err(|_| format!("--raft-peer bad node id {id_s:?}"))?;
    let raft_addr = match rest.split_once('@') {
        Some((pg, raft)) => {
            if pg.trim().is_empty() || raft.trim().is_empty() || raft.contains('@') {
                return Err(format!("--raft-peer expects <id>=<pg>@<raft>, got {v}"));
            }
            raft.trim().to_string()
        }
        None => rest.trim().to_string(),
    };
    if raft_addr.is_empty() {
        return Err(format!("--raft-peer expects a raft addr, got {v}"));
    }
    Ok((id, raft_addr))
}

fn parse_id_addr(v: &str, flag: &str) -> Result<(u64, String), String> {
    let (id_s, addr) = v
        .split_once('=')
        .ok_or_else(|| format!("{flag} expects <id>=<addr>, got {v}"))?;
    let id: u64 = id_s
        .trim()
        .parse()
        .map_err(|_| format!("{flag} bad node id {id_s:?}"))?;
    // Tolerate an @-separated advertised form; dial addr is the right side.
    let addr = match addr.split_once('@') {
        Some((_, right)) => right.trim().to_string(),
        None => addr.trim().to_string(),
    };
    if addr.is_empty() {
        return Err(format!("{flag} expects a non-empty addr, got {v}"));
    }
    Ok((id, addr))
}

fn parse_election_timeout(v: &str) -> Result<(u64, u64), String> {
    let err = || format!("--raft-election-timeout-ms expects <min>-<max>, got {v}");
    if let Some((a, b)) = v.split_once('-') {
        let min: u64 = a.trim().parse().map_err(|_| err())?;
        let max: u64 = b.trim().parse().map_err(|_| err())?;
        if min == 0 || max <= min {
            return Err(err());
        }
        Ok((min, max))
    } else {
        let n: u64 = v.trim().parse().map_err(|_| err())?;
        if n == 0 {
            return Err(err());
        }
        Ok((n, n.saturating_mul(2).max(n + 1)))
    }
}

/// Parse `--metrics-listen <addr|off>`: `off` disables the HTTP
/// operability endpoint (the default).
fn parse_metrics_listen(v: &str) -> Result<Option<SocketAddr>, String> {
    if v == "off" {
        return Ok(None);
    }
    v.parse()
        .map(Some)
        .map_err(|_| format!("--metrics-listen expects host:port or off, got {v}"))
}

fn parse_args(argv: &[String]) -> Result<Args, String> {
    let mut args = Args {
        data_dir: None,
        listen: "127.0.0.1:5432"
            .parse()
            .map_err(|e| format!("bad default listen: {e}"))?,
        user: "esuyo".to_string(),
        password_file: None,
        auth: AuthMode::Scram,
        max_connections: 100,
        idle_timeout_secs: 0,
        frame_read_timeout_secs: PgConfig::default().frame_read_timeout_secs,
        statement_timeout_ms: 0,
        idle_in_transaction_timeout_ms: 0,
        idle_session_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        copy_chunk_rows: 100_000,
        copy_dir: None,
        copy_file_max_bytes: 1024 * 1024 * 1024,
        result_memory_limit_bytes: 0,
        query_memory_limit_bytes: EngineOptions::default().query_memory_limit_bytes,
        total_memory_limit_bytes: EngineOptions::default().total_memory_limit_bytes,
        log_queries: false,
        help: false,
        role: None,
        repl_listen: None,
        follow: None,
        cluster_secret_file: None,
        node_id: None,
        wal_sync: None,
        wal_dir: None,
        wal_segment_bytes: None,
        wal_retain_bytes: None,
        wal_retain_segments: None,
        archive_wal: None,
        ack_mode: None,
        ack_timeout_ms: None,
        raft_id: None,
        raft_peers: Vec::new(),
        raft_proxy_peers: Vec::new(),
        raft_listen: None,
        raft_election_timeout_ms: None,
        raft_heartbeat_ms: None,
        raft_read_mode: None,
        raft_write_timeout_ms: None,
        metrics_listen: None,
        metrics_allow_non_loopback: false,
        tiers: Vec::new(),
        tier_move_rate_bytes_per_sec: None,
        tier_policy_scan_secs: None,
        repl_insecure_loopback: false,
    };
    let mut i = 1;
    while i < argv.len() {
        let flag = argv[i].as_str();
        let take_value = |i: &mut usize| -> Result<String, String> {
            if *i + 1 >= argv.len() {
                return Err(format!("missing value for {}", argv[*i]));
            }
            *i += 1;
            Ok(argv[*i].clone())
        };
        match flag {
            "-h" | "--help" => args.help = true,
            "--log-queries" => args.log_queries = true,
            "--metrics-allow-non-loopback" => args.metrics_allow_non_loopback = true,
            "--tier" => args.tiers.push(take_value(&mut i)?),
            "--tier-move-rate-bytes-per-sec" => {
                let v = take_value(&mut i)?;
                args.tier_move_rate_bytes_per_sec = Some(v.parse().map_err(|_| {
                    format!("--tier-move-rate-bytes-per-sec expects a number, got {v}")
                })?);
            }
            "--tier-policy-scan-secs" => {
                let v = take_value(&mut i)?;
                args.tier_policy_scan_secs =
                    Some(v.parse().map_err(|_| {
                        format!("--tier-policy-scan-secs expects a number, got {v}")
                    })?);
            }
            "--repl-insecure-loopback" => args.repl_insecure_loopback = true,
            "--metrics-listen" => {
                let v = take_value(&mut i)?;
                args.metrics_listen = parse_metrics_listen(&v)?;
            }
            "--data-dir" => args.data_dir = Some(take_value(&mut i)?),
            "--listen" => {
                let v = take_value(&mut i)?;
                args.listen = v
                    .parse()
                    .map_err(|_| format!("--listen expects host:port, got {v}"))?;
            }
            "--user" => args.user = take_value(&mut i)?,
            "--password-file" => args.password_file = Some(take_value(&mut i)?),
            "--auth" => {
                let v = take_value(&mut i)?;
                args.auth = AuthMode::parse(&v)
                    .ok_or_else(|| format!("--auth expects scram|md5|cleartext|trust, got {v}"))?;
            }
            "--max-connections" => {
                let v = take_value(&mut i)?;
                args.max_connections = v
                    .parse()
                    .map_err(|_| format!("--max-connections expects a number, got {v}"))?;
            }
            "--idle-timeout-secs" => {
                let v = take_value(&mut i)?;
                args.idle_timeout_secs = v
                    .parse()
                    .map_err(|_| format!("--idle-timeout-secs expects a number, got {v}"))?;
            }
            "--frame-read-timeout-secs" => {
                let v = take_value(&mut i)?;
                args.frame_read_timeout_secs = v
                    .parse()
                    .map_err(|_| format!("--frame-read-timeout-secs expects a number, got {v}"))?;
            }
            "--statement-timeout-ms" => {
                let v = take_value(&mut i)?;
                args.statement_timeout_ms = v
                    .parse()
                    .map_err(|_| format!("--statement-timeout-ms expects a number, got {v}"))?;
            }
            "--idle-in-transaction-timeout-ms" => {
                let v = take_value(&mut i)?;
                args.idle_in_transaction_timeout_ms = v.parse().map_err(|_| {
                    format!("--idle-in-transaction-timeout-ms expects a number, got {v}")
                })?;
            }
            "--idle-session-timeout-ms" => {
                let v = take_value(&mut i)?;
                args.idle_session_timeout_ms = v
                    .parse()
                    .map_err(|_| format!("--idle-session-timeout-ms expects a number, got {v}"))?;
            }
            "--max-message-bytes" => {
                let v = take_value(&mut i)?;
                args.max_message_bytes = v
                    .parse()
                    .map_err(|_| format!("--max-message-bytes expects a number, got {v}"))?;
            }
            "--copy-chunk-rows" => {
                let v = take_value(&mut i)?;
                args.copy_chunk_rows = v
                    .parse()
                    .map_err(|_| format!("--copy-chunk-rows expects a number, got {v}"))?;
            }
            "--copy-dir" => args.copy_dir = Some(take_value(&mut i)?),
            "--copy-file-max-bytes" => {
                let v = take_value(&mut i)?;
                args.copy_file_max_bytes = v
                    .parse()
                    .map_err(|_| format!("--copy-file-max-bytes expects a number, got {v}"))?;
            }
            "--result-memory-limit-bytes" => {
                let v = take_value(&mut i)?;
                args.result_memory_limit_bytes = v.parse().map_err(|_| {
                    format!("--result-memory-limit-bytes expects a number, got {v}")
                })?;
            }
            "--query-memory-limit-bytes" => {
                let v = take_value(&mut i)?;
                args.query_memory_limit_bytes = v
                    .parse()
                    .map_err(|_| format!("--query-memory-limit-bytes expects a number, got {v}"))?;
            }
            "--total-memory-limit-bytes" => {
                let v = take_value(&mut i)?;
                args.total_memory_limit_bytes = v
                    .parse()
                    .map_err(|_| format!("--total-memory-limit-bytes expects a number, got {v}"))?;
            }
            "--role" => {
                let v = take_value(&mut i)?;
                args.role =
                    Some(Role::parse(&v).ok_or_else(|| {
                        format!("--role expects leader|replica|standalone, got {v}")
                    })?);
            }
            "--repl-listen" => args.repl_listen = Some(take_value(&mut i)?),
            "--follow" => args.follow = Some(take_value(&mut i)?),
            "--cluster-secret-file" => args.cluster_secret_file = Some(take_value(&mut i)?),
            "--node-id" => args.node_id = Some(take_value(&mut i)?),
            "--wal-sync" => {
                let v = take_value(&mut i)?;
                args.wal_sync = Some(
                    WalSync::parse(&v)
                        .ok_or_else(|| format!("--wal-sync expects always|batch|none, got {v}"))?,
                );
            }
            "--wal-dir" => args.wal_dir = Some(take_value(&mut i)?),
            "--wal-segment-bytes" => {
                let v = take_value(&mut i)?;
                args.wal_segment_bytes = Some(
                    v.parse()
                        .map_err(|_| format!("--wal-segment-bytes expects a number, got {v}"))?,
                );
            }
            "--wal-retain-bytes" => {
                let v = take_value(&mut i)?;
                args.wal_retain_bytes = Some(
                    v.parse()
                        .map_err(|_| format!("--wal-retain-bytes expects a number, got {v}"))?,
                );
            }
            "--wal-retain-segments" => {
                let v = take_value(&mut i)?;
                args.wal_retain_segments = Some(
                    v.parse()
                        .map_err(|_| format!("--wal-retain-segments expects a number, got {v}"))?,
                );
            }
            "--archive-wal" => args.archive_wal = Some(take_value(&mut i)?),
            "--ack-mode" => {
                let v = take_value(&mut i)?;
                args.ack_mode = Some(
                    AckMode::parse(&v)
                        .ok_or_else(|| format!("--ack-mode expects local|replicas=N, got {v}"))?,
                );
            }
            "--ack-timeout-ms" => {
                let v = take_value(&mut i)?;
                args.ack_timeout_ms = Some(
                    v.parse()
                        .map_err(|_| format!("--ack-timeout-ms expects a number, got {v}"))?,
                );
            }
            "--raft-id" => {
                let v = take_value(&mut i)?;
                args.raft_id = Some(
                    v.parse()
                        .map_err(|_| format!("--raft-id expects a number, got {v}"))?,
                );
            }
            "--raft-peer" => args.raft_peers.push(take_value(&mut i)?),
            "--raft-proxy-peer" => args.raft_proxy_peers.push(take_value(&mut i)?),
            "--raft-listen" => args.raft_listen = Some(take_value(&mut i)?),
            "--raft-election-timeout-ms" => {
                let v = take_value(&mut i)?;
                args.raft_election_timeout_ms = Some(parse_election_timeout(&v)?);
            }
            "--raft-heartbeat-ms" => {
                let v = take_value(&mut i)?;
                args.raft_heartbeat_ms = Some(
                    v.parse()
                        .map_err(|_| format!("--raft-heartbeat-ms expects a number, got {v}"))?,
                );
            }
            "--raft-read-mode" => {
                let v = take_value(&mut i)?;
                args.raft_read_mode = Some(RaftReadMode::parse(&v).ok_or_else(|| {
                    format!("--raft-read-mode expects readindex|lease|none, got {v}")
                })?);
            }
            "--raft-write-timeout-ms" => {
                let v = take_value(&mut i)?;
                args.raft_write_timeout_ms =
                    Some(v.parse().map_err(|_| {
                        format!("--raft-write-timeout-ms expects a number, got {v}")
                    })?);
            }
            other if other.starts_with("--") => {
                // Support --flag=value forms for value flags.
                if let Some(eq) = other.find('=') {
                    let (name, value) = other.split_at(eq);
                    let value = &value[1..];
                    match name {
                        "--data-dir" => args.data_dir = Some(value.to_string()),
                        "--listen" => {
                            args.listen = value
                                .parse()
                                .map_err(|_| format!("--listen expects host:port, got {value}"))?;
                        }
                        "--user" => args.user = value.to_string(),
                        "--password-file" => args.password_file = Some(value.to_string()),
                        "--auth" => {
                            args.auth = AuthMode::parse(value).ok_or_else(|| {
                                format!("--auth expects scram|md5|cleartext|trust, got {value}")
                            })?;
                        }
                        "--max-connections" => {
                            args.max_connections = value.parse().map_err(|_| {
                                format!("--max-connections expects a number, got {value}")
                            })?;
                        }
                        "--idle-timeout-secs" => {
                            args.idle_timeout_secs = value.parse().map_err(|_| {
                                format!("--idle-timeout-secs expects a number, got {value}")
                            })?;
                        }
                        "--frame-read-timeout-secs" => {
                            args.frame_read_timeout_secs = value.parse().map_err(|_| {
                                format!("--frame-read-timeout-secs expects a number, got {value}")
                            })?;
                        }
                        "--statement-timeout-ms" => {
                            args.statement_timeout_ms = value.parse().map_err(|_| {
                                format!("--statement-timeout-ms expects a number, got {value}")
                            })?;
                        }
                        "--idle-in-transaction-timeout-ms" => {
                            args.idle_in_transaction_timeout_ms = value.parse().map_err(|_| {
                                format!(
                                    "--idle-in-transaction-timeout-ms expects a number, got {value}"
                                )
                            })?;
                        }
                        "--idle-session-timeout-ms" => {
                            args.idle_session_timeout_ms = value.parse().map_err(|_| {
                                format!("--idle-session-timeout-ms expects a number, got {value}")
                            })?;
                        }
                        "--max-message-bytes" => {
                            args.max_message_bytes = value.parse().map_err(|_| {
                                format!("--max-message-bytes expects a number, got {value}")
                            })?;
                        }
                        "--copy-chunk-rows" => {
                            args.copy_chunk_rows = value.parse().map_err(|_| {
                                format!("--copy-chunk-rows expects a number, got {value}")
                            })?;
                        }
                        "--copy-dir" => args.copy_dir = Some(value.to_string()),
                        "--copy-file-max-bytes" => {
                            args.copy_file_max_bytes = value.parse().map_err(|_| {
                                format!("--copy-file-max-bytes expects a number, got {value}")
                            })?;
                        }
                        "--result-memory-limit-bytes" => {
                            args.result_memory_limit_bytes = value.parse().map_err(|_| {
                                format!("--result-memory-limit-bytes expects a number, got {value}")
                            })?;
                        }
                        "--query-memory-limit-bytes" => {
                            args.query_memory_limit_bytes = value.parse().map_err(|_| {
                                format!("--query-memory-limit-bytes expects a number, got {value}")
                            })?;
                        }
                        "--total-memory-limit-bytes" => {
                            args.total_memory_limit_bytes = value.parse().map_err(|_| {
                                format!("--total-memory-limit-bytes expects a number, got {value}")
                            })?;
                        }
                        "--role" => {
                            args.role = Some(Role::parse(value).ok_or_else(|| {
                                format!("--role expects leader|replica|standalone, got {value}")
                            })?)
                        }
                        "--repl-listen" => args.repl_listen = Some(value.to_string()),
                        "--follow" => args.follow = Some(value.to_string()),
                        "--cluster-secret-file" => {
                            args.cluster_secret_file = Some(value.to_string())
                        }
                        "--node-id" => args.node_id = Some(value.to_string()),
                        "--wal-sync" => {
                            args.wal_sync = Some(WalSync::parse(value).ok_or_else(|| {
                                format!("--wal-sync expects always|batch|none, got {value}")
                            })?)
                        }
                        "--wal-dir" => args.wal_dir = Some(value.to_string()),
                        "--wal-segment-bytes" => {
                            args.wal_segment_bytes = Some(value.parse().map_err(|_| {
                                format!("--wal-segment-bytes expects a number, got {value}")
                            })?)
                        }
                        "--wal-retain-bytes" => {
                            args.wal_retain_bytes = Some(value.parse().map_err(|_| {
                                format!("--wal-retain-bytes expects a number, got {value}")
                            })?)
                        }
                        "--wal-retain-segments" => {
                            args.wal_retain_segments = Some(value.parse().map_err(|_| {
                                format!("--wal-retain-segments expects a number, got {value}")
                            })?)
                        }
                        "--archive-wal" => args.archive_wal = Some(value.to_string()),
                        "--ack-mode" => {
                            args.ack_mode = Some(AckMode::parse(value).ok_or_else(|| {
                                format!("--ack-mode expects local|replicas=N, got {value}")
                            })?)
                        }
                        "--ack-timeout-ms" => {
                            args.ack_timeout_ms = Some(value.parse().map_err(|_| {
                                format!("--ack-timeout-ms expects a number, got {value}")
                            })?)
                        }
                        "--raft-id" => {
                            args.raft_id =
                                Some(value.parse().map_err(|_| {
                                    format!("--raft-id expects a number, got {value}")
                                })?)
                        }
                        "--metrics-listen" => args.metrics_listen = parse_metrics_listen(value)?,
                        "--tier" => args.tiers.push(value.to_string()),
                        "--tier-move-rate-bytes-per-sec" => {
                            args.tier_move_rate_bytes_per_sec = Some(value.parse().map_err(|_| {
                                format!("--tier-move-rate-bytes-per-sec expects a number, got {value}")
                            })?);
                        }
                        "--tier-policy-scan-secs" => {
                            args.tier_policy_scan_secs = Some(value.parse().map_err(|_| {
                                format!("--tier-policy-scan-secs expects a number, got {value}")
                            })?);
                        }
                        "--raft-peer" => args.raft_peers.push(value.to_string()),
                        "--raft-proxy-peer" => args.raft_proxy_peers.push(value.to_string()),
                        "--raft-listen" => args.raft_listen = Some(value.to_string()),
                        "--raft-election-timeout-ms" => {
                            args.raft_election_timeout_ms = Some(parse_election_timeout(value)?)
                        }
                        "--raft-heartbeat-ms" => {
                            args.raft_heartbeat_ms = Some(value.parse().map_err(|_| {
                                format!("--raft-heartbeat-ms expects a number, got {value}")
                            })?)
                        }
                        "--raft-read-mode" => {
                            args.raft_read_mode =
                                Some(RaftReadMode::parse(value).ok_or_else(|| {
                                    format!(
                                        "--raft-read-mode expects readindex|lease|none, got {value}"
                                    )
                                })?)
                        }
                        "--raft-write-timeout-ms" => {
                            args.raft_write_timeout_ms = Some(value.parse().map_err(|_| {
                                format!("--raft-write-timeout-ms expects a number, got {value}")
                            })?)
                        }
                        _ => return Err(format!("unknown option {name}")),
                    }
                } else {
                    return Err(format!("unknown option {other}"));
                }
            }
            other => return Err(format!("unexpected argument {other}")),
        }
        i += 1;
    }
    Ok(args)
}

fn read_password(args: &Args) -> Result<Option<String>, String> {
    if let Some(path) = &args.password_file {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read --password-file {path}: {e}"))?;
        // Strip one trailing newline (CRLF or LF), keep the rest verbatim.
        let pw = raw
            .strip_suffix("\r\n")
            .or_else(|| raw.strip_suffix('\n'))
            .unwrap_or(&raw);
        return Ok(Some(pw.to_string()));
    }
    Ok(std::env::var("ESUYO_PASSWORD").ok())
}

/// Offline clustering converter: `esuyo-server admin cluster <data-dir>
/// --table <name> [--column <sym-col>]`. Runs directly on the data
/// directory (the server must be stopped — single-writer assumption,
/// see <https://tsdb.esuyo.com/docs/model/clustered-partitions/>) and seals every partition of the table via
/// `esuyo_tsdb::cluster::seal_table_dir` (crash-safe, idempotent).
fn run_offline_cluster(argv: &[String]) -> ExitCode {
    let mut data_dir: Option<String> = None;
    let mut table: Option<String> = None;
    let mut column: Option<String> = None;
    let mut i = 3usize; // argv[0]=exe, [1]=admin, [2]=cluster
    while i < argv.len() {
        let tok = argv[i].clone();
        let take = |i: &mut usize| -> Result<String, String> {
            if *i + 1 >= argv.len() {
                let f = argv[*i].clone();
                return Err(format!("missing value for {f}"));
            }
            *i += 1;
            Ok(argv[*i].clone())
        };
        if let Some(v) = tok.strip_prefix("--table=") {
            table = Some(v.to_string());
        } else if let Some(v) = tok.strip_prefix("--column=") {
            column = Some(v.to_string());
        } else if let Some(v) = tok.strip_prefix("--col=") {
            column = Some(v.to_string());
        } else if tok == "--table" {
            match take(&mut i) {
                Ok(v) => table = Some(v),
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin cluster: {e}");
                    return ExitCode::from(2);
                }
            }
        } else if tok == "--column" || tok == "--col" {
            match take(&mut i) {
                Ok(v) => column = Some(v),
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin cluster: {e}");
                    return ExitCode::from(2);
                }
            }
        } else if tok == "-h" || tok == "--help" {
            print!("{}", admin_subcommand_help("cluster"));
            return ExitCode::SUCCESS;
        } else if tok.starts_with('-') {
            esuyo_tsdb::log_line!("esuyo-server admin cluster: unknown option {tok}\n{USAGE}");
            return ExitCode::from(2);
        } else if data_dir.is_none() {
            data_dir = Some(tok);
        } else {
            esuyo_tsdb::log_line!("esuyo-server admin cluster: unexpected argument {tok}\n{USAGE}");
            return ExitCode::from(2);
        }
        i += 1;
    }
    let (Some(data_dir), Some(table)) = (data_dir, table) else {
        esuyo_tsdb::log_line!(
            "esuyo-server admin cluster: <data-dir> and --table <name> are required\n{USAGE}"
        );
        return ExitCode::from(2);
    };
    let root = std::path::Path::new(&data_dir);
    // Column resolution: flag > persisted CLUSTER BY config
    // (<data-dir>/<table>.cluster) > `sym`.
    let column = match column {
        Some(c) if !c.trim().is_empty() => c.trim().to_string(),
        _ => {
            let cfg = root.join(format!("{}.cluster", esuyo_tsdb::column_file_name(&table)));
            match std::fs::read_to_string(&cfg) {
                Ok(s) if !s.trim().is_empty() => s.trim().to_string(),
                _ => "sym".to_string(),
            }
        }
    };
    // The converter rewrites data files in place: it must hold the
    // data directory's writer lock (refuses clearly while a server
    // is running) instead of racing a live writer's recovery/appends.
    let _lock = match esuyo_tsdb::Database::lock_data_dir(root) {
        Ok(g) => g,
        Err(e) => {
            esuyo_tsdb::log_line!("esuyo-server admin cluster: {e}");
            return ExitCode::from(1);
        }
    };
    match esuyo_tsdb::cluster::seal_table_dir(root, &table, &column) {
        Ok(outcomes) => {
            let mut total_rows: usize = 0;
            let mut total_ms: u64 = 0;
            for o in &outcomes {
                total_rows += o.rows;
                total_ms += o.elapsed_ms;
                let secs = o.elapsed_ms as f64 / 1000.0;
                let rps = if secs > 0.0 {
                    (o.rows as f64 / secs) as u64
                } else {
                    0
                };
                println!(
                    "SEAL table={table} date={} column={column} rows={} symbols={} gen={} already_sealed={} secs={secs:.3} rows_per_s={rps}",
                    o.date
                        .map(|d| d.to_string())
                        .unwrap_or_else(|| "-".to_string()),
                    o.rows,
                    o.symbols,
                    o.generation,
                    o.already_sealed,
                );
            }
            if outcomes.is_empty() {
                esuyo_tsdb::log_line!(
                    "esuyo-server admin cluster: no partitions of table {table:?} under {}",
                    root.display()
                );
                return ExitCode::from(1);
            }
            let total_secs = total_ms as f64 / 1000.0;
            let rps = if total_secs > 0.0 {
                (total_rows as f64 / total_secs) as u64
            } else {
                0
            };
            println!(
                "CLUSTERED table={table} column={column} partitions={} rows={total_rows} secs={total_secs:.3} rows_per_s={rps}",
                outcomes.len()
            );
            ExitCode::SUCCESS
        }
        Err(e) => {
            esuyo_tsdb::log_line!("esuyo-server admin cluster: {e}");
            ExitCode::from(1)
        }
    }
}

fn take_opt_value(
    argv: &[String],
    i: &mut usize,
    inline: Option<String>,
    flag: &str,
) -> Result<String, String> {
    if let Some(v) = inline {
        return Ok(v);
    }
    if *i + 1 >= argv.len() {
        return Err(format!("missing value for {flag}"));
    }
    *i += 1;
    Ok(argv[*i].clone())
}

#[cfg(feature = "pg-client")]
fn sql_string_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Run an online backup against a running server over the
/// PostgreSQL wire: connect as the admin user and send the SQL
/// `BACKUP TO '<dest>' …` statement. Returns the result row
/// `(dest, wal_seq, term, files, bytes)`.
/// Requires the `pg-client` feature (tokio-postgres); see the stub
/// below for builds without it.
#[cfg(feature = "pg-client")]
async fn run_online_backup_cli(
    addr: &str,
    user: &str,
    password_file: Option<&str>,
    dest: &str,
    incremental_from: Option<&str>,
    rate_limit_mb_s: u64,
    allow_corrupt: bool,
) -> Result<(String, Option<i64>, Option<i64>, i64, i64, String, String), String> {
    let (host, port_s) = addr
        .rsplit_once(':')
        .ok_or_else(|| format!("--addr expects host:port, got {addr}"))?;
    let port: u16 = port_s
        .parse()
        .map_err(|_| format!("--addr expects host:port, got {addr}"))?;
    let password: Option<String> = match password_file {
        Some(path) => {
            let raw = std::fs::read_to_string(path)
                .map_err(|e| format!("cannot read --password-file {path}: {e}"))?;
            let pw = raw
                .strip_suffix("\r\n")
                .or_else(|| raw.strip_suffix('\n'))
                .unwrap_or(&raw);
            Some(pw.to_string())
        }
        None => std::env::var("ESUYO_PASSWORD").ok(),
    };
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(host).port(port).user(user);
    if let Some(pw) = &password {
        cfg.password(pw);
    }
    let (client, connection) = cfg
        .connect(tokio_postgres::NoTls)
        .await
        .map_err(|e| format!("cannot connect to {addr} as {user}: {e}"))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let mut sql = format!("BACKUP TO {}", sql_string_literal(dest));
    if let Some(parent) = incremental_from {
        sql.push_str(&format!(" INCREMENTAL FROM {}", sql_string_literal(parent)));
    }
    if rate_limit_mb_s > 0 {
        sql.push_str(&format!(" RATE LIMIT {rate_limit_mb_s}"));
    }
    if allow_corrupt {
        sql.push_str(" ALLOW CORRUPT");
    }
    let rows = client.query(&sql, &[]).await.map_err(|e| {
        // MED-1: `Display` for a Db-kind error prints only
        // "db error"; surface the server's full message/detail/hint
        // and SQLSTATE so operators can tell a corrupt source from
        // a permission or I/O failure (psycopg sees all of it).
        if let Some(db) = e.as_db_error() {
            let mut s = format!(
                "online backup failed (sqlstate {}): {}",
                db.code().code(),
                db.message()
            );
            if let Some(detail) = db.detail() {
                s.push_str(&format!(" detail: {detail}"));
            }
            if let Some(hint) = db.hint() {
                s.push_str(&format!(" hint: {hint}"));
            }
            s
        } else {
            format!("online backup failed: {e}")
        }
    })?;
    let row = rows
        .into_iter()
        .next()
        .ok_or_else(|| "online backup: server returned no result row".to_string())?;
    // Sixth column (round-5 LOW-2): source_corrupt marker, empty
    // for a clean source. Older servers return five columns.
    let corrupt_marker: String = if row.len() > 5 {
        row.get::<_, Option<String>>(5).unwrap_or_default()
    } else {
        String::new()
    };
    // Seventh column: manifest_sha256 (empty from older servers).
    let manifest_sha256: String = if row.len() > 6 {
        row.get::<_, Option<String>>(6).unwrap_or_default()
    } else {
        String::new()
    };
    Ok((
        row.get::<_, String>(0),
        row.get::<_, Option<i64>>(1),
        row.get::<_, Option<i64>>(2),
        row.get::<_, i64>(3),
        row.get::<_, i64>(4),
        corrupt_marker,
        manifest_sha256,
    ))
}

/// Stub for builds without the `pg-client` feature (see Cargo.toml):
/// the shipped server excludes the tokio-postgres client stack, so
/// wire online backup is unavailable with a clear error; offline
/// backup/restore/verify and SQL `BACKUP TO` (server-side) are
/// unaffected.
#[cfg(not(feature = "pg-client"))]
async fn run_online_backup_cli(
    _addr: &str,
    _user: &str,
    _password_file: Option<&str>,
    _dest: &str,
    _incremental_from: Option<&str>,
    _rate_limit_mb_s: u64,
    _allow_corrupt: bool,
) -> Result<(String, Option<i64>, Option<i64>, i64, i64, String, String), String> {
    Err(
        "admin backup --online: this binary was built without the pg-client feature \
         (tokio-postgres); rebuild with --features pg-client to back up from a running server"
            .to_string(),
    )
}

/// Backup/restore/verify: `esuyo-server admin backup <data-dir>
/// <dest>` (offline; server stopped), `admin backup --online
/// <dest>` (running server, over the wire), `admin restore
/// <backup-dir> <data-dir> [--until <seq> --wal-dir <archive>]`,
/// `admin verify <backup-dir> [--deep]`. Offline backup/restore
/// take the data-dir lock and refuse while a server holds it,
/// while verify is a pure read (see <https://tsdb.esuyo.com/docs/run/backup-and-restore/>).
async fn run_offline_backup_restore(argv: &[String]) -> ExitCode {
    let op = argv.get(2).map(|s| s.as_str()).unwrap_or("");
    let mut positional: Vec<String> = Vec::new();
    let mut online = false;
    let mut prefer_follower = false;
    let mut deep = false;
    let mut allow_corrupt = false;
    let mut addr = "127.0.0.1:5432".to_string();
    let mut user = "esuyo".to_string();
    let mut password_file: Option<String> = None;
    let mut incremental_from: Option<String> = None;
    let mut rate_limit_mb_s: u64 = 0;
    let mut until_raw: Option<String> = None;
    let mut wal_dir: Option<String> = None;
    let mut i = 3usize;
    while i < argv.len() {
        let tok = argv[i].clone();
        if tok == "-h" || tok == "--help" {
            print!("{}", admin_subcommand_help(op));
            return ExitCode::SUCCESS;
        }
        let (name, inline_val): (String, Option<String>) =
            if tok.starts_with("--") && tok.contains('=') {
                let (n, v) = tok.split_once('=').expect("contains '='");
                (n.to_string(), Some(v.to_string()))
            } else {
                (tok.clone(), None)
            };
        let bool_flag = |flag: &str, inline: &Option<String>| -> bool {
            inline.is_none() && flag == name.as_str()
        };
        if bool_flag("--online", &inline_val) {
            online = true;
        } else if bool_flag("--prefer-follower", &inline_val) {
            prefer_follower = true;
        } else if bool_flag("--deep", &inline_val) {
            deep = true;
        } else if bool_flag("--allow-corrupt", &inline_val) {
            allow_corrupt = true;
        } else if name == "--addr" || name == "--listen" {
            match take_opt_value(argv, &mut i, inline_val, &name) {
                Ok(v) => addr = v,
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin {op}: {e}\n{USAGE}");
                    return ExitCode::from(2);
                }
            }
        } else if name == "--user" {
            match take_opt_value(argv, &mut i, inline_val, &name) {
                Ok(v) => user = v,
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin {op}: {e}\n{USAGE}");
                    return ExitCode::from(2);
                }
            }
        } else if name == "--password-file" {
            match take_opt_value(argv, &mut i, inline_val, &name) {
                Ok(v) => password_file = Some(v),
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin {op}: {e}\n{USAGE}");
                    return ExitCode::from(2);
                }
            }
        } else if name == "--incremental-from" {
            match take_opt_value(argv, &mut i, inline_val, &name) {
                Ok(v) => incremental_from = Some(v),
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin {op}: {e}\n{USAGE}");
                    return ExitCode::from(2);
                }
            }
        } else if name == "--rate-limit-mb-s" {
            match take_opt_value(argv, &mut i, inline_val, &name) {
                Ok(v) => match v.parse::<u64>() {
                    Ok(n) => rate_limit_mb_s = n,
                    Err(_) => {
                        esuyo_tsdb::log_line!(
                            "esuyo-server admin {op}: --rate-limit-mb-s expects a number, got {v}\n{USAGE}"
                        );
                        return ExitCode::from(2);
                    }
                },
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin {op}: {e}\n{USAGE}");
                    return ExitCode::from(2);
                }
            }
        } else if name == "--until" {
            match take_opt_value(argv, &mut i, inline_val, &name) {
                Ok(v) => until_raw = Some(v),
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin {op}: {e}\n{USAGE}");
                    return ExitCode::from(2);
                }
            }
        } else if name == "--wal-dir" {
            match take_opt_value(argv, &mut i, inline_val, &name) {
                Ok(v) => wal_dir = Some(v),
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin {op}: {e}\n{USAGE}");
                    return ExitCode::from(2);
                }
            }
        } else if tok.starts_with('-') {
            esuyo_tsdb::log_line!("esuyo-server admin {op}: unknown option {tok}\n{USAGE}");
            return ExitCode::from(2);
        } else {
            positional.push(tok.clone());
        }
        i += 1;
    }
    let usage_err = |expected: &str| -> ExitCode {
        esuyo_tsdb::log_line!("esuyo-server admin {op}: expected {expected}\n{USAGE}");
        ExitCode::from(2)
    };
    match op {
        "backup" => {
            if online {
                if positional.len() != 1 {
                    return usage_err(
                        "admin backup --online <dest> [--addr host:port] [--user name] \
                         [--password-file path] [--incremental-from <parent>] \
                         [--rate-limit-mb-s <n>] [--prefer-follower]",
                    );
                }
                if prefer_follower {
                    esuyo_tsdb::log_line!(
                        "esuyo-server admin backup: --prefer-follower: BACKUP is node-local \
                         and gateway routing is leader-bound, so point --addr at the \
                         follower node's pg listener to back up from it"
                    );
                }
                return match run_online_backup_cli(
                    &addr,
                    &user,
                    password_file.as_deref(),
                    &positional[0],
                    incremental_from.as_deref(),
                    rate_limit_mb_s,
                    allow_corrupt,
                )
                .await
                {
                    Ok((dest, wal_seq, term, files, bytes, corrupt_marker, manifest_sha256)) => {
                        let show = |v: Option<i64>| {
                            v.map(|n| n.to_string()).unwrap_or_else(|| "-".to_string())
                        };
                        let manifest_sha256 = if manifest_sha256.is_empty() {
                            "-".to_string()
                        } else {
                            manifest_sha256
                        };
                        if corrupt_marker.is_empty() {
                            println!(
                                "BACKUP-ONLINE dest={} wal_seq={} term={} files={} bytes={} \
                                 manifest_sha256={}",
                                dest,
                                show(wal_seq),
                                show(term),
                                files,
                                bytes,
                                manifest_sha256
                            );
                        } else {
                            // LOW-2: the primary success line
                            // itself must carry the corrupt marker.
                            println!(
                                "BACKUP-ONLINE dest={} wal_seq={} term={} files={} bytes={} \
                                 manifest_sha256={} {}",
                                dest,
                                show(wal_seq),
                                show(term),
                                files,
                                bytes,
                                manifest_sha256,
                                corrupt_marker
                            );
                            esuyo_tsdb::log_line!(
                                "esuyo-server admin backup: source_corrupt {}",
                                corrupt_marker
                            );
                        }
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        esuyo_tsdb::log_line!("esuyo-server admin backup: {e}");
                        ExitCode::from(1)
                    }
                };
            }
            if incremental_from.is_some() || rate_limit_mb_s > 0 || prefer_follower {
                esuyo_tsdb::log_line!(
                    "esuyo-server admin backup: --incremental-from/--rate-limit-mb-s/\
                     --prefer-follower require --online\n{USAGE}"
                );
                return ExitCode::from(2);
            }
            if positional.len() != 2 {
                return usage_err("admin backup <data-dir> <dest>");
            }
            let src = std::path::Path::new(&positional[0]);
            let dest = std::path::Path::new(&positional[1]);
            match esuyo_tsdb::ops::backup_data_dir_allow_corrupt(src, dest, allow_corrupt) {
                Ok(r) => {
                    if r.source_corrupt_files.is_empty() {
                        println!(
                            "BACKUP files={} bytes={} dest={} source_verified_files={} \
                             source_partially_verified_files={} source_unverified_partitions={} \
                             source_verified_bytes={} source_total_bytes={} manifest_sha256={}",
                            r.files,
                            r.bytes,
                            r.dest.display(),
                            r.source_verified_files,
                            r.source_partially_verified_files,
                            r.source_unverified_partitions,
                            r.source_verified_bytes,
                            r.source_total_bytes,
                            r.manifest_sha256
                        );
                    } else {
                        println!(
                            "BACKUP files={} bytes={} dest={} source_verified_files={} \
                             source_partially_verified_files={} source_unverified_partitions={} \
                             source_corrupt_files={} source_verified_bytes={} source_total_bytes={} \
                             manifest_sha256={}",
                            r.files,
                            r.bytes,
                            r.dest.display(),
                            r.source_verified_files,
                            r.source_partially_verified_files,
                            r.source_unverified_partitions,
                            r.source_corrupt_files.len(),
                            r.source_verified_bytes,
                            r.source_total_bytes,
                            r.manifest_sha256
                        );
                        for s in &r.source_corrupt_files {
                            esuyo_tsdb::log_line!("esuyo-server admin backup: source_corrupt {s}");
                        }
                    }
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin backup: {e}");
                    ExitCode::from(1)
                }
            }
        }
        "restore" => {
            if positional.len() != 2 {
                return usage_err(
                    "admin restore <backup-dir> <data-dir> [--until <wal_seq> --wal-dir <archive>]",
                );
            }
            let src = std::path::Path::new(&positional[0]);
            let dest = std::path::Path::new(&positional[1]);
            let restore_result = match (&until_raw, &wal_dir) {
                (None, None) => {
                    esuyo_tsdb::ops::restore_backup_allow_corrupt(src, dest, allow_corrupt)
                }
                (Some(u), Some(w)) => match u.parse::<u64>() {
                    Ok(seq) => esuyo_tsdb::ops::restore_backup_until_allow_corrupt(
                        src,
                        dest,
                        std::path::Path::new(w),
                        seq,
                        allow_corrupt,
                    ),
                    Err(_) => {
                        esuyo_tsdb::log_line!(
                            "esuyo-server admin restore: --until expects a WAL seq number \
                             (timestamp form is not supported: archived WAL records carry \
                             no commit timestamp), got {u:?}\n{USAGE}"
                        );
                        return ExitCode::from(2);
                    }
                },
                _ => {
                    esuyo_tsdb::log_line!(
                        "esuyo-server admin restore: --until and --wal-dir must be given together\n{USAGE}"
                    );
                    return ExitCode::from(2);
                }
            };
            match restore_result {
                Ok(r) => {
                    println!(
                        "RESTORE files={} bytes={} dest={} applied_seq={} manifest_sha256={}",
                        r.files,
                        r.bytes,
                        r.dest.display(),
                        r.wal_seq
                            .map(|v| v.to_string())
                            .unwrap_or_else(|| "-".to_string()),
                        r.manifest_sha256
                    );
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin restore: {e}");
                    ExitCode::from(1)
                }
            }
        }
        "verify" => {
            if positional.len() != 1 {
                return usage_err("admin verify <backup-dir> [--deep]");
            }
            let src = std::path::Path::new(&positional[0]);
            let verify_result = if deep {
                esuyo_tsdb::ops::verify_backup_deep(src)
            } else {
                esuyo_tsdb::ops::verify_backup(src)
            };
            match verify_result {
                Ok(r) => {
                    if deep {
                        let show = |v: Option<u64>| {
                            v.map(|n| n.to_string()).unwrap_or_else(|| "-".to_string())
                        };
                        println!(
                            "VERIFY-DEEP files={} bytes={} src={} kind={} wal_seq={} term={} \
                             integrity={} manifest_sha256={}",
                            r.files,
                            r.bytes,
                            r.src.display(),
                            r.kind,
                            show(r.wal_seq),
                            show(r.term),
                            r.integrity,
                            r.manifest_sha256
                        );
                    } else {
                        println!(
                            "VERIFY files={} bytes={} src={} integrity={} manifest_sha256={}",
                            r.files,
                            r.bytes,
                            r.src.display(),
                            r.integrity,
                            r.manifest_sha256
                        );
                    }
                    if r.integrity == "legacy_crc_only" {
                        println!(
                            "VERIFY-LEGACY-CRC-ONLY src={} backup has no SHA-256 digests; \
                             integrity rests on CRC32C alone (legacy manifest)",
                            r.src.display()
                        );
                    }
                    if !r.source_corrupt.is_empty() {
                        for s in &r.source_corrupt {
                            println!("VERIFY-SOURCE-CORRUPT {s}");
                        }
                        return ExitCode::from(1);
                    }
                    if !r.missing_columns.is_empty() {
                        for s in &r.missing_columns {
                            println!("VERIFY-MISSING-COLUMN {s}");
                        }
                        return ExitCode::from(1);
                    }
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin verify: {e}");
                    ExitCode::from(1)
                }
            }
        }
        _ => usage_err("admin backup|restore|verify ..."),
    }
}

/// Offline data verification (F3, durability audit):
/// `esuyo-server admin verify-data <data-dir>` checks every
/// partition's column files against their `.checksums` sidecars and
/// audits column lengths (all columns must hold the same number of
/// complete rows, with or without a sidecar).
/// Pure read (no lock, no recovery): exit 1 on any checksum
/// mismatch, malformed sidecar or length issue, 0 otherwise
/// (partitions without a sidecar report unverified and are counted
/// as unprotected in the summary).
fn run_offline_verify_data(argv: &[String]) -> ExitCode {
    let mut positional: Vec<String> = Vec::new();
    for tok in &argv[3..] {
        if tok == "-h" || tok == "--help" {
            print!("{}", admin_subcommand_help("verify-data"));
            return ExitCode::SUCCESS;
        } else if tok.starts_with('-') {
            esuyo_tsdb::log_line!("esuyo-server admin verify-data: unknown option {tok}\n{USAGE}");
            return ExitCode::from(2);
        } else {
            positional.push(tok.clone());
        }
    }
    if positional.len() != 1 {
        esuyo_tsdb::log_line!(
            "esuyo-server admin verify-data: expected admin verify-data <data-dir>\n{USAGE}"
        );
        return ExitCode::from(2);
    }
    let root = std::path::Path::new(&positional[0]);
    match esuyo_tsdb::verify_data_dir(root) {
        Ok(reports) => {
            let mut corrupt = 0usize;
            let mut unprotected = 0usize;
            for (part_root, report) in &reports {
                match &report.sidecar {
                    esuyo_tsdb::ChecksumsSidecarState::Corrupt(detail) => {
                        corrupt += 1;
                        println!("PARTITION {} SIDECAR-CORRUPT {detail}", part_root.display());
                    }
                    esuyo_tsdb::ChecksumsSidecarState::Absent => {
                        println!("PARTITION {} NO-SIDECAR unverified", part_root.display());
                    }
                    esuyo_tsdb::ChecksumsSidecarState::Present => {}
                }
                let present = matches!(&report.sidecar, esuyo_tsdb::ChecksumsSidecarState::Present);
                for (column, status) in &report.columns {
                    match status {
                        esuyo_tsdb::ColumnChecksumStatus::Mismatch {
                            recorded_len,
                            recorded_crc,
                            computed_crc,
                        } => {
                            corrupt += 1;
                            println!(
                                "COLUMN {}/{} MISMATCH len={} \
                                 recorded_crc={recorded_crc:#010x} \
                                 computed_crc={computed_crc:#010x}",
                                part_root.display(),
                                column,
                                recorded_len
                            );
                        }
                        esuyo_tsdb::ColumnChecksumStatus::MissingFile { recorded_len } => {
                            corrupt += 1;
                            println!(
                                "COLUMN {}/{} missing-file recorded_len={recorded_len}",
                                part_root.display(),
                                column
                            );
                        }
                        esuyo_tsdb::ColumnChecksumStatus::ShorterThanRecorded {
                            recorded_len,
                            actual_len,
                        } => {
                            corrupt += 1;
                            println!(
                                "COLUMN {}/{} shorter-than-recorded recorded_len={recorded_len} \
                                 actual_len={actual_len}",
                                part_root.display(),
                                column
                            );
                        }
                        other => {
                            if present {
                                println!(
                                    "COLUMN {}/{} {}",
                                    part_root.display(),
                                    column,
                                    other.label()
                                );
                            }
                        }
                    }
                }
                for issue in &report.length_issues {
                    corrupt += 1;
                    println!("LENGTH {} {issue}", part_root.display());
                }
                if report.is_unprotected() {
                    unprotected += 1;
                }
                for issue in &report.wal_issues {
                    corrupt += 1;
                    println!("WAL {} {issue}", part_root.display());
                }
                for issue in &report.meta_issues {
                    corrupt += 1;
                    println!("META {} {issue}", part_root.display());
                }
                // WARN-class: stale-by-construction descriptors the
                // engine loads cleanly. Reported, but never counted
                // as corruption and never changes the exit code.
                for warn in &report.meta_warns {
                    println!("WARN {} {warn}", part_root.display());
                }
            }
            if unprotected > 0 {
                println!("{unprotected} partitions unprotected (no checksum yet)");
            }
            println!(
                "VERIFY-DATA partitions={} corrupt={} unprotected={} root={}",
                reports.len(),
                corrupt,
                unprotected,
                root.display()
            );
            if corrupt > 0 {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(e) => {
            esuyo_tsdb::log_line!("esuyo-server admin verify-data: {e}");
            ExitCode::from(1)
        }
    }
}

struct AdminArgs {
    addr: String,
    op: String,
    arg: String,
    secret_file: Option<String>,
    node_id: Option<String>,
}

fn parse_admin(argv: &[String]) -> Result<AdminArgs, String> {
    let mut addr: Option<String> = None;
    let mut secret_file: Option<String> = None;
    let mut node_id: Option<String> = None;
    let mut leader_arg: Option<String> = None;
    let mut positional: Vec<String> = Vec::new();
    let mut i = 2usize;
    while i < argv.len() {
        let tok = argv[i].clone();
        let take = |i: &mut usize| -> Result<String, String> {
            if *i + 1 >= argv.len() {
                return Err(format!("missing value for {}", argv[*i]));
            }
            *i += 1;
            Ok(argv[*i].clone())
        };
        if let Some(v) = tok.strip_prefix("--addr=") {
            addr = Some(v.to_string());
        } else if let Some(v) = tok.strip_prefix("--repl-addr=") {
            addr = Some(v.to_string());
        } else if let Some(v) = tok.strip_prefix("--cluster-secret-file=") {
            secret_file = Some(v.to_string());
        } else if let Some(v) = tok.strip_prefix("--node-id=") {
            node_id = Some(v.to_string());
        } else if let Some(v) = tok.strip_prefix("--leader=") {
            leader_arg = Some(v.to_string());
        } else {
            match tok.as_str() {
                "--addr" | "--repl-addr" => addr = Some(take(&mut i)?),
                "--cluster-secret-file" => secret_file = Some(take(&mut i)?),
                "--node-id" => node_id = Some(take(&mut i)?),
                "--leader" => leader_arg = Some(take(&mut i)?),
                "-h" | "--help" => positional.push("help".to_string()),
                other if other.starts_with("--") => return Err(format!("unknown option {other}")),
                other => positional.push(other.to_string()),
            }
        }
        i += 1;
    }
    if positional.first().map(|s| s.as_str()) == Some("help") || positional.is_empty() {
        return Err(USAGE.to_string());
    }
    let ops = [
        "status",
        "promote",
        "demote",
        "compact",
        "snapshot",
        "add-node",
        "remove-node",
    ];
    let op_idx = positional.iter().position(|p| ops.contains(&p.as_str()));
    let Some(op_idx) = op_idx else {
        return Err(format!(
            "admin expects one of {ADMIN_SUBCOMMANDS}, got {:?}",
            positional.first().unwrap_or(&String::new())
        ));
    };
    let op = positional[op_idx].clone();
    // Address: flag wins; else a positional that is not the op (before or after).
    // Tokens containing '=' (raft add-node args like "4=127.0.0.1:7001") are
    // never the node address.
    if addr.is_none() {
        for (idx, p) in positional.iter().enumerate() {
            if idx != op_idx && p.contains(':') && !p.contains('=') {
                addr = Some(p.clone());
                break;
            }
        }
    }
    if leader_arg.is_none() {
        for (idx, p) in positional.iter().enumerate() {
            if idx != op_idx && Some(p) != addr.as_ref() {
                leader_arg = Some(p.clone());
                break;
            }
        }
    }
    Ok(AdminArgs {
        addr: addr.unwrap_or_else(|| "127.0.0.1:5433".to_string()),
        op,
        arg: leader_arg.unwrap_or_default(),
        secret_file,
        node_id,
    })
}

fn main() -> ExitCode {
    // `--version` is answered before any runtime/watchdog setup so it
    // works on a bare invocation (no data dir, no password).
    if matches!(
        std::env::args().nth(1).as_deref(),
        Some("--version") | Some("-v")
    ) {
        println!("esuyo-server {}", esuyo_tsdb::VERSION);
        return ExitCode::SUCCESS;
    }
    // F2: preallocation crosses RLIMIT_FSIZE on the first WAL record.
    // With the default disposition SIGXFSZ kills the process; ignoring
    // it turns the write into a normal EFBIG the statement can report,
    // leaving the node alive. User-space only, no signal handler logic.
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
    }
    // Wedge watchdog (wedge3): ticks once a second; if apply progress
    // stops while table guards are held it logs `runtime stalled`
    // with the stuck guard holders named.  No-op cost when healthy.
    // Allocator retention tuning + periodic heap trim (#335): glibc
    // keeps freed transient peaks (seals, DELETEs, query
    // materialisations) in anonymous RSS, mostly in fragmented
    // non-main arenas that `malloc_trim` cannot release. The tuning
    // (arena cap 16, lower trim threshold; env-overridable) plus a
    // 10 s `malloc_trim(0)` thread live in `alloc_tune`. Applied here,
    // before the runtime spawns worker threads. No-op off Linux.
    esuyo_tsdb::alloc_tune::init_allocator_tuning();
    esuyo_tsdb::rt_watchdog::spawn_watchdog();
    // Defence in depth (H-1): statement shapes are depth-bounded
    // before parsing, but planner/evaluator recursion over a
    // bounded tree still needs headroom. Tokio's default worker
    // stack (2 MiB) overflowed on a 1000-leg UNION ALL; give every
    // worker (and blocking) thread an explicit 64 MiB stack.
    match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(64 * 1024 * 1024)
        .build()
    {
        Ok(runtime) => runtime.block_on(run()),
        Err(e) => {
            esuyo_tsdb::log_line!("cannot start the async runtime: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> ExitCode {
    esuyo_tsdb::raise_open_files_limit();
    let argv: Vec<String> = std::env::args().collect();
    if let Some(code) = admin_help_exit(&argv) {
        return code;
    }
    if argv.get(1).map(|s| s.as_str()) == Some("admin")
        && argv.get(2).map(|s| s.as_str()) == Some("cluster")
    {
        return run_offline_cluster(&argv);
    }
    if argv.get(1).map(|s| s.as_str()) == Some("admin")
        && matches!(
            argv.get(2).map(|s| s.as_str()),
            Some("backup") | Some("restore") | Some("verify")
        )
    {
        return run_offline_backup_restore(&argv).await;
    }
    if argv.get(1).map(|s| s.as_str()) == Some("admin")
        && argv.get(2).map(|s| s.as_str()) == Some("verify-data")
    {
        return run_offline_verify_data(&argv);
    }
    if argv.get(1).map(|s| s.as_str()) == Some("admin") {
        let admin = match parse_admin(&argv) {
            Ok(a) => a,
            Err(e) => {
                esuyo_tsdb::log_line!("esuyo-server admin: {e}\n{USAGE}");
                return ExitCode::from(2);
            }
        };
        let secret = match &admin.secret_file {
            Some(path) => match read_secret_file(std::path::Path::new(path)) {
                Ok(s) => Some(s),
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server admin: {e}");
                    return ExitCode::from(2);
                }
            },
            None => None,
        };
        let label = admin
            .node_id
            .clone()
            .unwrap_or_else(|| format!("admin-{}", std::process::id()));
        return match admin_command(&admin.addr, &secret, &label, &admin.op, &admin.arg).await {
            Ok(reply) => {
                println!("{reply}");
                if reply.starts_with("error:") {
                    ExitCode::from(1)
                } else {
                    ExitCode::SUCCESS
                }
            }
            Err(e) => {
                esuyo_tsdb::log_line!("esuyo-server admin: {e}");
                ExitCode::from(1)
            }
        };
    }
    let args = match parse_args(&argv) {
        Ok(a) => a,
        Err(e) => {
            esuyo_tsdb::log_line!("esuyo-server: {e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    if args.help {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    // The replication readers share the PG port's frame-read knob
    // through the env var (read once, lazily, by `repl::net`); publish
    // the parsed CLI value (already env-derived by default) before
    // any listener starts.
    std::env::set_var(
        "ESUYO_FRAME_READ_TIMEOUT_SECS",
        args.frame_read_timeout_secs.to_string(),
    );
    let data_dir = match &args.data_dir {
        Some(d) => d.clone(),
        None => {
            esuyo_tsdb::log_line!("esuyo-server: --data-dir is required\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let password = match read_password(&args) {
        Ok(p) => p,
        Err(e) => {
            esuyo_tsdb::log_line!("esuyo-server: {e}");
            return ExitCode::from(2);
        }
    };
    if args.auth != AuthMode::Trust && password.as_deref().map(|p| p.is_empty()).unwrap_or(true) {
        esuyo_tsdb::log_line!(
            "esuyo-server: a password is required for --auth {} (use --password-file or ESUYO_PASSWORD)",
            args.auth.as_str()
        );
        return ExitCode::from(2);
    }

    // --- Phase 6 Raft mode discipline --------------------------------
    // Raft mode is opt-in via --raft-id and never mixable with the
    // manual leader/replica mode on one data dir.
    let raft_mode = args.raft_id.is_some();
    if raft_mode {
        if args.role.is_some() {
            esuyo_tsdb::log_line!("esuyo-server: --raft-id cannot be combined with --role (raft mode has automatic leader election; no manual role)");
            return ExitCode::from(2);
        }
        if args.follow.is_some() {
            esuyo_tsdb::log_line!("esuyo-server: --raft-id cannot be combined with --follow (raft mode discovers peers via --raft-peer)");
            return ExitCode::from(2);
        }
        if args.wal_sync == Some(WalSync::None) {
            esuyo_tsdb::log_line!("esuyo-server: raft mode refuses --wal-sync none (quorum-counted entries must be fsynced)");
            return ExitCode::from(2);
        }
        if matches!(args.ack_mode, Some(AckMode::Replicas(_))) {
            esuyo_tsdb::log_line!("esuyo-server: raft mode refuses --ack-mode replicas=N (raft quorum commit replaces manual ack modes; use --ack-mode local)");
            return ExitCode::from(2);
        }
        if let Some(nid) = &args.node_id {
            if nid != &args.raft_id.unwrap().to_string() {
                esuyo_tsdb::log_line!("esuyo-server: --node-id {nid} conflicts with --raft-id {} (in raft mode node_id is the raft id)", args.raft_id.unwrap());
                return ExitCode::from(2);
            }
        }
        // Validate peer spellings early (before opening the data dir).
        for raw in &args.raft_peers {
            if let Err(e) = parse_raft_peer(raw) {
                esuyo_tsdb::log_line!("esuyo-server: {e}");
                return ExitCode::from(2);
            }
        }
        for raw in &args.raft_proxy_peers {
            if let Err(e) = parse_id_addr(raw, "--raft-proxy-peer") {
                esuyo_tsdb::log_line!("esuyo-server: {e}");
                return ExitCode::from(2);
            }
        }
    }

    // --- Operability endpoint discipline ---------------------------
    // Off by default; a non-loopback --metrics-listen requires the
    // explicit --metrics-allow-non-loopback opt-in.
    if let Some(addr) = args.metrics_listen {
        if let Err(e) =
            esuyo_tsdb::ops::validate_metrics_addr(addr, args.metrics_allow_non_loopback)
        {
            esuyo_tsdb::log_line!("esuyo-server: {e}");
            return ExitCode::from(2);
        }
    }

    let raft_peers_parsed: Vec<(u64, String)> = if raft_mode {
        args.raft_peers
            .iter()
            .filter_map(|raw| parse_raft_peer(raw).ok())
            .collect()
    } else {
        Vec::new()
    };
    let raft_proxy_parsed: std::collections::BTreeMap<u64, String> = if raft_mode {
        args.raft_proxy_peers
            .iter()
            .filter_map(|raw| parse_id_addr(raw, "--raft-proxy-peer").ok())
            .collect()
    } else {
        std::collections::BTreeMap::new()
    };

    // --- Replication setup -------------------------------------------
    // Disk-backed servers always run with a WAL (standalone by default);
    // in-memory servers only when replication flags are given.
    let is_memory = data_dir == ":memory:";
    let repl_flags_given = raft_mode
        || args.role.is_some()
        || args.repl_listen.is_some()
        || args.follow.is_some()
        || args.wal_dir.is_some();
    let want_repl = !is_memory || repl_flags_given;
    let secret: Option<Vec<u8>> = match &args.cluster_secret_file {
        Some(path) => match read_secret_file(std::path::Path::new(path)) {
            Ok(s) => Some(s),
            Err(e) => {
                esuyo_tsdb::log_line!("esuyo-server: {e}");
                return ExitCode::from(2);
            }
        },
        None => None,
    };
    let repl_state: Option<Arc<ReplState>> = if want_repl {
        let mut rcfg = ReplConfig::default();
        if let Some(s) = args.wal_sync {
            rcfg.wal_sync = s;
        }
        if let Some(v) = args.wal_segment_bytes {
            rcfg.wal_segment_bytes = v;
        }
        if let Some(v) = args.wal_retain_bytes {
            rcfg.wal_retain_bytes = v;
        }
        if let Some(v) = args.wal_retain_segments {
            rcfg.wal_retain_segments = v;
        }
        if let Some(v) = args.ack_mode {
            rcfg.ack_mode = v;
        }
        if let Some(v) = args.ack_timeout_ms {
            rcfg.ack_timeout_ms = v;
        }
        if let Some(id) = &args.node_id {
            rcfg.node_id = id.clone();
        }
        if raft_mode {
            // Raft node identity is the raft id string (peers verify it
            // from the repl Welcome frame); role is mirrored by the
            // Raft watcher, never set from CLI.
            rcfg.mode = ReplMode::Raft;
            rcfg.node_id = args.raft_id.unwrap().to_string();
            rcfg.initial_role = Some(Role::Replica);
        }
        rcfg.leader_addr = if raft_mode { None } else { args.follow.clone() };
        rcfg.wal_dir = args.wal_dir.as_ref().map(std::path::PathBuf::from);
        // #591: continuous archiving floors WAL retention at the
        // first not-yet-archived sealed segment, so the bounded
        // default purge can never gap a PITR restore.
        rcfg.wal_archive_dir = args.archive_wal.as_ref().map(std::path::PathBuf::from);
        rcfg.initial_role = if raft_mode {
            rcfg.initial_role
        } else {
            args.role
        };
        let root = if is_memory {
            std::path::PathBuf::new()
        } else {
            std::path::PathBuf::from(&data_dir)
        };
        match ReplState::new(root, rcfg) {
            // #617 advisor follow-up: the CLI role/node_id writes
            // (`set_role`/`set_node_id`, each a `.repl_state`
            // rewrite) must NOT run here — they would land before
            // `Engine::open_with_options` takes `<root>/.lock`, so
            // a second server start on a live root could rewrite
            // the running server's state before being refused.
            // They are applied after engine open + the read-only
            // refusal below instead.
            Ok(s) => Some(s),
            Err(e) => {
                esuyo_tsdb::log_line!("esuyo-server: cannot init replication state: {e}");
                return ExitCode::from(1);
            }
        }
    } else {
        None
    };

    let engine = if is_memory {
        if let Some(state) = &repl_state {
            Arc::new(Engine::in_memory_with_options(EngineOptions {
                replication: Some(Arc::clone(state)),
                query_memory_limit_bytes: args.query_memory_limit_bytes,
                result_memory_limit_bytes: args.result_memory_limit_bytes,
                total_memory_limit_bytes: args.total_memory_limit_bytes,
                ..EngineOptions::default()
            }))
        } else {
            Arc::new(Engine::in_memory_with_options(EngineOptions {
                query_memory_limit_bytes: args.query_memory_limit_bytes,
                result_memory_limit_bytes: args.result_memory_limit_bytes,
                total_memory_limit_bytes: args.total_memory_limit_bytes,
                ..EngineOptions::default()
            }))
        }
    } else {
        let parsed_tiers: Vec<(String, PathBuf)> = match args
            .tiers
            .iter()
            .map(|t| parse_tier_arg(t))
            .collect::<Result<Vec<_>, String>>()
        {
            Ok(t) => t,
            Err(e) => {
                esuyo_tsdb::log_line!("esuyo-server: {e}\n{USAGE}");
                return ExitCode::from(2);
            }
        };
        let opts = EngineOptions {
            replication: repl_state.clone(),
            query_memory_limit_bytes: args.query_memory_limit_bytes,
            result_memory_limit_bytes: args.result_memory_limit_bytes,
            total_memory_limit_bytes: args.total_memory_limit_bytes,
            tiers: parsed_tiers,
            tier_move_rate_bytes_per_sec: args.tier_move_rate_bytes_per_sec.unwrap_or(0),
            tier_policy_scan_secs: args
                .tier_policy_scan_secs
                .unwrap_or(EngineOptions::default().tier_policy_scan_secs),
            ..EngineOptions::default()
        };
        match Engine::open_with_options(&data_dir, opts) {
            Ok(e) => Arc::new(e),
            Err(e) => {
                if matches!(e, esuyo_tsdb::Error::ReadOnly(_)) {
                    esuyo_tsdb::log_line!(
                        "esuyo-server: refusing to start: data directory {data_dir} \
                         is locked by another process ({e}); stop the other server first"
                    );
                } else {
                    esuyo_tsdb::log_line!("esuyo-server: cannot open data dir {data_dir}: {e}");
                }
                return ExitCode::from(1);
            }
        }
    };

    // Periodic auto-vacuum sweep (DELETE design §9.6): leader-only on
    // replicated nodes (the sweep logs records; followers never do).
    esuyo_tsdb::bg_vacuum::register_engine(&engine);

    // A second server on a locked data directory must refuse to
    // start (clear message, non-zero exit) instead of quietly
    // serving read-only. (Library/tool opens may still degrade to
    // read-only; the server may not.) This also covers the
    // empty-WAL case where opening a read-only engine succeeds.
    if engine.is_read_only() {
        esuyo_tsdb::log_line!(
            "esuyo-server: refusing to start: data directory {data_dir} is locked \
             by another process; stop the other server first"
        );
        return ExitCode::from(1);
    }

    // #617: now that the engine holds `<root>/.lock` (and the
    // writer claim, for a replicated disk engine), apply the CLI
    // role/node_id — see the note at `ReplState::new` above.
    if let Some(s) = &repl_state {
        if let Some(r) = args.role {
            let _ = s.set_role(r);
        } else if args.follow.is_some() {
            let _ = s.set_role(Role::Replica);
        }
        if let Some(id) = &args.node_id {
            let _ = s.set_node_id(id.clone());
        }
    }

    // Continuous WAL archiving (--archive-wal): a detached thread
    // copies sealed/growing segments into the archive dir once a
    // second, enabling point-in-time recovery (`admin restore
    // --until`). The active segment is re-copied as it grows
    // (tmp + rename in the archive); gaps are refused loudly at
    // restore time. Detached: process exit ends it.
    if let Some(archive_dir) = &args.archive_wal {
        if is_memory && args.wal_dir.is_none() {
            esuyo_tsdb::log_line!(
                "esuyo-server: --archive-wal requires an on-disk WAL \
                 (use --data-dir <path> or --wal-dir <path>)"
            );
            return ExitCode::from(2);
        }
        let wal_path = match &args.wal_dir {
            Some(w) => PathBuf::from(w),
            None => PathBuf::from(&data_dir).join("wal"),
        };
        let archive_path = PathBuf::from(archive_dir);
        // HIGH-6: record this timeline's lineage id in the archive
        // so PITR can refuse a foreign timeline's WAL.
        let archive_lineage = repl_state.as_ref().map(|s| s.lineage_id());
        esuyo_tsdb::log_line!(
            "[esuyo-archive] WAL retention will not purge a sealed segment before it is archived in {}",
            archive_path.display()
        );
        std::thread::spawn(move || loop {
            match esuyo_tsdb::ops::archive_wal_segments_with_lineage(
                &wal_path,
                &archive_path,
                archive_lineage.as_deref(),
            ) {
                Ok(r) => {
                    if r.copied > 0 {
                        esuyo_tsdb::log_line!(
                            "[esuyo-archive] copied {} segment(s), {} bytes -> {}",
                            r.copied,
                            r.bytes,
                            archive_path.display()
                        );
                    }
                }
                Err(e) => esuyo_tsdb::log_line!("[esuyo-archive] {e}"),
            }
            std::thread::sleep(std::time::Duration::from_secs(1));
        });
    }

    // Repl listener / follower plan.
    let effective_role = repl_state.as_ref().map(|s| s.role());
    // Raft listen address: explicit --raft-listen, else --repl-listen,
    // else this node's own advertised raft-peer address, else the
    // historical default. Raft mode never runs the manual follower loop.
    let raft_listen_addr: Option<String> = if raft_mode {
        let self_id = args.raft_id.unwrap();
        let own_peer = raft_peers_parsed
            .iter()
            .find(|(id, _)| *id == self_id)
            .map(|(_, addr)| addr.clone());
        match (&args.raft_listen, &args.repl_listen) {
            (Some(v), _) => Some(v.clone()),
            (None, Some(v)) if v != "off" => Some(v.clone()),
            (None, _) => Some(own_peer.unwrap_or_else(|| "127.0.0.1:5433".to_string())),
        }
    } else {
        None
    };
    let listen_addr: Option<String> = if raft_mode {
        raft_listen_addr.clone()
    } else {
        match &args.repl_listen {
            Some(v) if v == "off" => None,
            Some(v) => Some(v.clone()),
            None => match effective_role {
                Some(Role::Leader) | Some(Role::Replica) => Some("127.0.0.1:5433".to_string()),
                _ => None,
            },
        }
    };
    let follow_addr: Option<String> = if raft_mode {
        None
    } else {
        args.follow.clone().or_else(|| match effective_role {
            Some(Role::Replica) => repl_state.as_ref().and_then(|s| s.leader_addr()),
            _ => None,
        })
    };
    let mut node_handle = None;
    if let Some(state) = &repl_state {
        if listen_addr.is_some() || follow_addr.is_some() {
            let ncfg = NodeConfig {
                allow_insecure_loopback: args.repl_insecure_loopback,
                secret: secret.clone(),
                listen_addr: listen_addr.clone(),
                follow_addr: follow_addr.clone(),
            };
            match start_node(Arc::clone(&engine), Arc::clone(state), ncfg).await {
                Ok(h) => node_handle = Some(h),
                Err(e) => {
                    esuyo_tsdb::log_line!("esuyo-server: cannot start replication node: {e}");
                    return ExitCode::from(1);
                }
            }
        }
    }

    // Phase 6: start Raft on top of the repl listener (no follower loop).
    let mut raft_runtime = None;
    if raft_mode {
        let state = repl_state
            .clone()
            .expect("raft mode always creates repl state");
        let self_id = args.raft_id.unwrap();
        let mut peers = raft_peers_parsed.clone();
        if peers.is_empty() {
            // Single-node convenience cluster.
            peers.push((
                self_id,
                raft_listen_addr
                    .clone()
                    .unwrap_or_else(|| "127.0.0.1:5433".to_string()),
            ));
        }
        if !peers.iter().any(|(id, _)| *id == self_id) {
            esuyo_tsdb::log_line!(
                "esuyo-server: --raft-peer list does not include this node's --raft-id {self_id}"
            );
            return ExitCode::from(2);
        }
        // Phase 7f Bug #23: defaults (500, 1000), halved from
        // (1000, 2000). openraft derives leader_lease =
        // election_timeout_max and followers campaign only after
        // lease + rand(min..max), so detection was ~3-4 s at the
        // old defaults. Halved: ~1.5-2.0 s, lease = 6.7 heartbeats
        // at the 150 ms default heartbeat.
        let (election_min, election_max) = args.raft_election_timeout_ms.unwrap_or((500, 1000));
        let rcfg = RaftConfig {
            raft_id: self_id,
            peers,
            dial_overrides: raft_proxy_parsed.clone(),
            election_timeout_min_ms: election_min,
            election_timeout_max_ms: election_max,
            heartbeat_ms: args.raft_heartbeat_ms.unwrap_or(150),
            read_mode: args.raft_read_mode.unwrap_or(RaftReadMode::ReadIndex),
            write_timeout_ms: args.raft_write_timeout_ms.unwrap_or(0),
            secret: secret.clone(),
            faults: Arc::new(FaultControl::new()),
        };
        match start_raft_node(Arc::clone(&engine), state, rcfg).await {
            Ok(rt) => raft_runtime = Some(rt),
            Err(e) => {
                esuyo_tsdb::log_line!("esuyo-server: cannot start raft node: {e}");
                return ExitCode::from(1);
            }
        }
    }

    // Operability HTTP endpoint (opt-in; see crate::ops).
    let mut metrics_handle = None;
    if let Some(addr) = args.metrics_listen {
        let engine_for_metrics = Arc::clone(&engine);
        let provider: esuyo_tsdb::ops::SnapshotProvider =
            Arc::new(move || esuyo_tsdb::ops::engine_snapshot(&engine_for_metrics));
        match esuyo_tsdb::ops::start_metrics_server(addr, args.metrics_allow_non_loopback, provider)
            .await
        {
            Ok(h) => {
                esuyo_tsdb::log_line!("esuyo-server metrics listening on {}", h.local_addr());
                metrics_handle = Some(h);
            }
            Err(e) => {
                esuyo_tsdb::log_line!("esuyo-server: cannot start metrics server: {e}");
                return ExitCode::from(1);
            }
        }
    }

    let config = PgConfig {
        listen: args.listen,
        user: args.user.clone(),
        password,
        auth: args.auth,
        max_connections: args.max_connections,
        idle_timeout_secs: args.idle_timeout_secs,
        frame_read_timeout_secs: args.frame_read_timeout_secs,
        statement_timeout_ms: args.statement_timeout_ms,
        idle_in_transaction_timeout_ms: args.idle_in_transaction_timeout_ms,
        idle_session_timeout_ms: args.idle_session_timeout_ms,
        max_message_bytes: args.max_message_bytes,
        copy_chunk_rows: args.copy_chunk_rows,
        copy_dir: args.copy_dir.map(PathBuf::from),
        copy_file_max_bytes: args.copy_file_max_bytes,
        result_memory_limit_bytes: args.result_memory_limit_bytes,
        query_memory_limit_bytes: args.query_memory_limit_bytes,
        total_memory_limit_bytes: args.total_memory_limit_bytes,
        log_queries: args.log_queries,
        replication: repl_state.clone(),
        // PUBSUB design §7 defaults (100k seq / 30 s / 16 producers);
        // exposed as PgConfig knobs for embedded/test use.
        ..PgConfig::default()
    };

    let shutdown = async {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {}
            Err(e) => esuyo_tsdb::log_line!("esuyo-server: failed to install Ctrl-C handler: {e}"),
        }
    };
    // Start (not `serve`) so the log line can name the *bound*
    // address: with `--listen 127.0.0.1:0` the requested port is 0
    // and only the handle knows the assigned one (the metrics line
    // above already logs its bound address the same way). Callers
    // that pass port 0 — tests avoiding a free-port probe race —
    // read the real port from this line.
    let listen_user = config.user.clone();
    let listen_auth = config.auth.as_str().to_string();
    let outcome = match esuyo_tsdb::pg::start(engine, config).await {
        Ok(handle) => {
            esuyo_tsdb::log_line!(
                "esuyo-server {} listening on {} (user {}, auth {}, data {})",
                esuyo_tsdb::VERSION,
                handle.local_addr(),
                listen_user,
                listen_auth,
                if data_dir == ":memory:" {
                    ":memory:".to_string()
                } else {
                    data_dir
                }
            );
            shutdown.await;
            handle.shutdown().await;
            esuyo_tsdb::log_line!("esuyo-server: shut down");
            ExitCode::SUCCESS
        }
        Err(e) => {
            esuyo_tsdb::log_line!("esuyo-server: server error: {e}");
            ExitCode::from(1)
        }
    };
    if let Some(h) = metrics_handle.take() {
        h.shutdown().await;
    }
    if let Some(rt) = raft_runtime.take() {
        rt.shutdown().await;
    }
    if let Some(h) = node_handle.take() {
        h.shutdown();
    }
    outcome
}
