//! `esuyo-gateway`: PostgreSQL read gateway in front of an
//! esuyo-tsdb cluster (1 leader + N replicas). Client authentication
//! terminates here; statements are routed by class and session
//! consistency mode to the leader or an eligible replica. See
//! <https://esuyo.com/tsdb/docs/run/gateway/>.
//!
//! Usage:
//!   esuyo-gateway --listen 127.0.0.1:6543
//!                 --node 127.0.0.1:5432@127.0.0.1:5433 [--node ...]
//!                 [--cluster-secret-file <path>]
//!                 [--user esuyo] [--password-file <path>] [--auth scram]
//!                 [--backend-user esuyo] [--backend-password-file <path>]
//!                 [--backend-auth scram] [--max-lag-records 1000]
//!                 [--poll-interval-ms 250] [--wait-for-seq-timeout-ms 2000]
//!                 [--max-connections 100] [--idle-timeout-secs N]
//!                 [--log-routing]
//!
//! All `--flag value` options also accept the `--flag=value` form.
//! Press Ctrl-C for graceful shutdown.

use std::net::SocketAddr;
use std::process::ExitCode;

use esuyo_tsdb::gateway::{start, GatewayConfig, NodeSpec};
use esuyo_tsdb::pg::AuthMode;
use esuyo_tsdb::repl::net::read_secret_file;

const USAGE: &str = "\
Usage: esuyo-gateway --listen <addr> --node <pg@repl> [options]

Options:
  --listen <addr>            Listen address (default 127.0.0.1:5432)
  --node <pg@repl>           Cluster node: pg host:port @ repl host:port (repeatable, required)
  --user <name>              Accepted client user name (default esuyo)
  --password-file <path>     Client password file (one trailing newline stripped); else $ESUYO_PASSWORD
  --auth <mode>              Client auth: scram|md5|cleartext|trust (default scram; trust loopback-only)
  --cluster-secret-file <p>  Cluster secret for the replication status protocol
  --backend-user <name>      User the gateway connects to backends as (default esuyo)
  --backend-password-file <p> Backend password file; else $ESUYO_BACKEND_PASSWORD
  --backend-auth <mode>      Backend auth expectation: scram|md5|cleartext|trust (default scram)
  --max-lag-records <n>      Exclude replicas lagging the leader by more records (default 1000)
  --max-lag-ms <n>           Exclude replicas lagging by more ms (0 disables, default 0)
  --poll-interval-ms <n>     Node status poll interval (default 250)
  --wait-for-seq-timeout-ms <n>  read-your-writes verification budget (default 2000)
  --max-connections <n>      Maximum concurrent client connections (default 100)
  --idle-timeout-secs <n>    Close idle client connections after n seconds; 0 disables (default 0)
  --frame-read-timeout-secs <n>  Per-frame read deadline in seconds: a declared frame body must complete within n seconds or the connection closes (mid-frame only); 0 disables (default 30, env ESUYO_FRAME_READ_TIMEOUT_SECS)
  --max-frame-bytes <n>      Per-message size bound, frontend and backend (default 67108864)
  --log-routing              Log every routing decision to stderr
  --metrics-listen <addr|off>  HTTP /health+/ready+/metrics listen address (default off); loopback only unless --metrics-allow-non-loopback
  --metrics-allow-non-loopback  Allow --metrics-listen on a non-loopback address (explicit opt-in)
  -v, --version              Show version and exit
  -h, --help                 Show this help
";

struct Args {
    listen: SocketAddr,
    nodes: Vec<NodeSpec>,
    user: String,
    password_file: Option<String>,
    auth: AuthMode,
    cluster_secret_file: Option<String>,
    backend_user: String,
    backend_password_file: Option<String>,
    backend_auth: AuthMode,
    max_lag_records: u64,
    max_lag_ms: u64,
    poll_interval_ms: u64,
    wait_for_seq_timeout_ms: u64,
    max_connections: usize,
    idle_timeout_secs: u64,
    frame_read_timeout_secs: u64,
    max_frame_bytes: usize,
    log_routing: bool,
    metrics_listen: Option<SocketAddr>,
    metrics_allow_non_loopback: bool,
    help: bool,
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
    // Accept both `--flag value` and `--flag=value`.
    let mut expanded: Vec<String> = Vec::with_capacity(argv.len());
    for (i, a) in argv.iter().enumerate() {
        if i > 0 && a.starts_with("--") {
            if let Some((k, v)) = a.split_once('=') {
                expanded.push(k.to_string());
                expanded.push(v.to_string());
                continue;
            }
        }
        expanded.push(a.clone());
    }
    let argv = &expanded;

    let mut args = Args {
        listen: "127.0.0.1:5432"
            .parse()
            .map_err(|e| format!("bad default listen: {e}"))?,
        nodes: Vec::new(),
        user: "esuyo".to_string(),
        password_file: None,
        auth: AuthMode::Scram,
        cluster_secret_file: None,
        backend_user: "esuyo".to_string(),
        backend_password_file: None,
        backend_auth: AuthMode::Scram,
        max_lag_records: 1000,
        max_lag_ms: 0,
        poll_interval_ms: 250,
        wait_for_seq_timeout_ms: 2000,
        max_connections: 100,
        idle_timeout_secs: 0,
        frame_read_timeout_secs: esuyo_tsdb::gateway::proto::frame_read_timeout_secs_from_env(),
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
        log_routing: false,
        metrics_listen: None,
        metrics_allow_non_loopback: false,
        help: false,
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
        let take_num = |i: &mut usize, name: &str| -> Result<String, String> {
            let v = take_value(i)?;
            if v.parse::<u64>().is_err() {
                return Err(format!("{name} expects a number, got {v}"));
            }
            Ok(v)
        };
        match flag {
            "-h" | "--help" => args.help = true,
            "--log-routing" => args.log_routing = true,
            "--metrics-allow-non-loopback" => args.metrics_allow_non_loopback = true,
            "--metrics-listen" => {
                let v = take_value(&mut i)?;
                args.metrics_listen = parse_metrics_listen(&v)?;
            }
            "--listen" => {
                let v = take_value(&mut i)?;
                args.listen = v
                    .parse()
                    .map_err(|_| format!("--listen expects host:port, got {v}"))?;
            }
            "--node" => {
                let v = take_value(&mut i)?;
                args.nodes
                    .push(NodeSpec::parse(&v).map_err(|e| format!("--node: {e}"))?);
            }
            "--user" => args.user = take_value(&mut i)?,
            "--password-file" => args.password_file = Some(take_value(&mut i)?),
            "--cluster-secret-file" => args.cluster_secret_file = Some(take_value(&mut i)?),
            "--backend-user" => args.backend_user = take_value(&mut i)?,
            "--backend-password-file" => args.backend_password_file = Some(take_value(&mut i)?),
            "--auth" => {
                let v = take_value(&mut i)?;
                args.auth = AuthMode::parse(&v)
                    .ok_or_else(|| format!("--auth expects scram|md5|cleartext|trust, got {v}"))?;
            }
            "--backend-auth" => {
                let v = take_value(&mut i)?;
                args.backend_auth = AuthMode::parse(&v).ok_or_else(|| {
                    format!("--backend-auth expects scram|md5|cleartext|trust, got {v}")
                })?;
            }
            "--max-lag-records" => {
                args.max_lag_records = take_num(&mut i, "--max-lag-records")?
                    .parse()
                    .unwrap_or(1000)
            }
            "--max-lag-ms" => {
                args.max_lag_ms = take_num(&mut i, "--max-lag-ms")?.parse().unwrap_or(0)
            }
            "--poll-interval-ms" => {
                args.poll_interval_ms = take_num(&mut i, "--poll-interval-ms")?
                    .parse()
                    .unwrap_or(250)
            }
            "--wait-for-seq-timeout-ms" => {
                args.wait_for_seq_timeout_ms = take_num(&mut i, "--wait-for-seq-timeout-ms")?
                    .parse()
                    .unwrap_or(2000)
            }
            "--max-connections" => {
                args.max_connections = take_num(&mut i, "--max-connections")?
                    .parse()
                    .unwrap_or(100)
            }
            "--idle-timeout-secs" => {
                args.idle_timeout_secs = take_num(&mut i, "--idle-timeout-secs")?
                    .parse()
                    .unwrap_or(0)
            }
            "--frame-read-timeout-secs" => {
                args.frame_read_timeout_secs = take_num(&mut i, "--frame-read-timeout-secs")?
                    .parse()
                    .unwrap_or(30)
            }
            "--max-frame-bytes" => {
                args.max_frame_bytes = take_num(&mut i, "--max-frame-bytes")?
                    .parse()
                    .unwrap_or(esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES)
            }
            other => return Err(format!("unknown option {other}")),
        }
        i += 1;
    }
    Ok(args)
}

fn read_password_file(path: &str) -> Result<String, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read password file {path:?}: {e}"))?;
    // One trailing newline stripped (matches esuyo-server).
    let text = text
        .strip_suffix("\r\n")
        .or_else(|| text.strip_suffix('\n'))
        .unwrap_or(&text);
    if text.trim().is_empty() {
        return Err(format!(
            "password file {path:?} is empty; refusing to start with an empty password"
        ));
    }
    Ok(text.to_string())
}

fn resolve_password(file: &Option<String>, env: &str) -> Result<Option<String>, String> {
    if let Some(p) = file {
        return read_password_file(p).map(Some);
    }
    match std::env::var(env) {
        Ok(v) if v.trim().is_empty() => Err(format!(
            "${env} is set but empty; refusing to start with an empty password"
        )),
        Ok(v) => Ok(Some(v)),
        Err(_) => Ok(None),
    }
}

fn main() -> ExitCode {
    // `--version` is answered before any runtime setup so it works on
    // a bare invocation (no --node, no password).
    if matches!(
        std::env::args().nth(1).as_deref(),
        Some("--version") | Some("-v")
    ) {
        println!("esuyo-gateway {}", esuyo_tsdb::VERSION);
        return ExitCode::SUCCESS;
    }
    // Allocator retention tuning + periodic heap trim (#335), as in
    // esuyo-server (see `alloc_tune` there). After `--version` so a
    // bare version query spawns no housekeeping thread.
    esuyo_tsdb::alloc_tune::init_allocator_tuning();
    // Explicit 64 MiB worker stacks (H-1 defence in depth, as in
    // esuyo-server): `#[tokio::main]` offers no stack-size knob.
    match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(67108864)
        .build()
    {
        Ok(runtime) => runtime.block_on(run_main()),
        Err(e) => {
            esuyo_tsdb::log_line!("esuyo-gateway: cannot start the async runtime: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_main() -> ExitCode {
    esuyo_tsdb::raise_open_files_limit();
    let argv: Vec<String> = std::env::args().collect();
    let args = match parse_args(&argv) {
        Ok(a) => a,
        Err(e) => {
            esuyo_tsdb::log_line!("esuyo-gateway: {e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    if args.help {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    // All gateway frame readers share the per-frame deadline knob
    // through the env var (read once, lazily, in `gateway::proto`);
    // publish the parsed CLI value (already env-derived by default)
    // before serving.
    std::env::set_var(
        "ESUYO_FRAME_READ_TIMEOUT_SECS",
        args.frame_read_timeout_secs.to_string(),
    );
    if args.nodes.is_empty() {
        esuyo_tsdb::log_line!("esuyo-gateway: at least one --node <pg@repl> is required\n{USAGE}");
        return ExitCode::from(2);
    }
    if let Some(addr) = args.metrics_listen {
        if let Err(e) =
            esuyo_tsdb::ops::validate_metrics_addr(addr, args.metrics_allow_non_loopback)
        {
            esuyo_tsdb::log_line!("esuyo-gateway: {e}");
            return ExitCode::from(2);
        }
    }

    let password = match resolve_password(&args.password_file, "ESUYO_PASSWORD") {
        Ok(p) => p,
        Err(e) => {
            esuyo_tsdb::log_line!("esuyo-gateway: {e}");
            return ExitCode::from(2);
        }
    };
    if args.auth != AuthMode::Trust && password.is_none() {
        esuyo_tsdb::log_line!(
            "esuyo-gateway: a client password is required for --auth {} \
             (use --password-file or $ESUYO_PASSWORD, or --auth trust on loopback)",
            args.auth.as_str()
        );
        return ExitCode::from(2);
    }
    let backend_password =
        match resolve_password(&args.backend_password_file, "ESUYO_BACKEND_PASSWORD") {
            Ok(p) => p,
            Err(e) => {
                esuyo_tsdb::log_line!("esuyo-gateway: {e}");
                return ExitCode::from(2);
            }
        };
    if args.backend_auth != AuthMode::Trust && backend_password.is_none() {
        esuyo_tsdb::log_line!(
            "esuyo-gateway: a backend password is required for --backend-auth {} \
             (use --backend-password-file or $ESUYO_BACKEND_PASSWORD, or --backend-auth trust)",
            args.backend_auth.as_str()
        );
        return ExitCode::from(2);
    }
    let cluster_secret = match &args.cluster_secret_file {
        Some(path) => match read_secret_file(std::path::Path::new(path)) {
            Ok(s) => Some(s),
            Err(e) => {
                esuyo_tsdb::log_line!("esuyo-gateway: {e}");
                return ExitCode::from(2);
            }
        },
        None => None,
    };

    let config = GatewayConfig {
        listen: args.listen,
        user: args.user,
        password,
        auth: args.auth,
        nodes: args.nodes.clone(),
        cluster_secret,
        backend_user: args.backend_user,
        backend_password,
        backend_auth: args.backend_auth,
        max_lag_records: args.max_lag_records,
        max_lag_ms: args.max_lag_ms,
        poll_interval_ms: args.poll_interval_ms,
        wait_for_seq_timeout_ms: args.wait_for_seq_timeout_ms,
        max_connections: args.max_connections,
        idle_timeout_secs: args.idle_timeout_secs,
        log_routing: args.log_routing,
        max_frame_bytes: args.max_frame_bytes,
    };

    let handle = match start(config).await {
        Ok(h) => h,
        Err(e) => {
            esuyo_tsdb::log_line!("esuyo-gateway: {e}");
            return ExitCode::from(1);
        }
    };
    esuyo_tsdb::log_line!(
        "[gateway] {} listening on {} with {} node(s): {}",
        esuyo_tsdb::VERSION,
        handle.local_addr(),
        args.nodes.len(),
        args.nodes
            .iter()
            .map(|n| n.label())
            .collect::<Vec<_>>()
            .join(", ")
    );
    // Operability HTTP endpoint (opt-in; see crate::ops). The
    // gateway snapshot is refreshed from the async cluster state by
    // a small task; the HTTP provider clones the latest cell.
    let mut metrics_handle = None;
    let mut metrics_refresh: Option<tokio::task::JoinHandle<()>> = None;
    if let Some(addr) = args.metrics_listen {
        let registry = handle.cluster.metrics_registry();
        let infos = handle.cluster.snapshot().await;
        let cell = std::sync::Arc::new(std::sync::Mutex::new(esuyo_tsdb::ops::gateway_snapshot(
            &infos, &registry,
        )));
        {
            let cell2 = std::sync::Arc::clone(&cell);
            let cluster2 = std::sync::Arc::clone(&handle.cluster);
            let registry2 = std::sync::Arc::clone(&registry);
            let interval = args.poll_interval_ms.max(50);
            metrics_refresh = Some(tokio::spawn(async move {
                loop {
                    let infos = cluster2.snapshot().await;
                    let snap = esuyo_tsdb::ops::gateway_snapshot(&infos, &registry2);
                    if let Ok(mut g) = cell2.lock() {
                        *g = snap;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(interval)).await;
                }
            }));
        }
        let provider_cell = std::sync::Arc::clone(&cell);
        let provider: esuyo_tsdb::ops::SnapshotProvider = std::sync::Arc::new(move || {
            provider_cell.lock().map(|g| g.clone()).unwrap_or_default()
        });
        match esuyo_tsdb::ops::start_metrics_server(addr, args.metrics_allow_non_loopback, provider)
            .await
        {
            Ok(h) => {
                esuyo_tsdb::log_line!("[gateway] metrics listening on {}", h.local_addr());
                metrics_handle = Some(h);
            }
            Err(e) => {
                esuyo_tsdb::log_line!("esuyo-gateway: cannot start metrics server: {e}");
                if let Some(t) = metrics_refresh.take() {
                    t.abort();
                }
                handle.shutdown().await;
                return ExitCode::from(1);
            }
        }
    }

    match tokio::signal::ctrl_c().await {
        Ok(()) => {
            esuyo_tsdb::log_line!("[gateway] shutting down");
            if let Some(t) = metrics_refresh.take() {
                t.abort();
            }
            if let Some(h) = metrics_handle.take() {
                h.shutdown().await;
            }
            handle.shutdown().await;
            ExitCode::SUCCESS
        }
        Err(e) => {
            esuyo_tsdb::log_line!("[gateway] signal handling failed: {e}");
            if let Some(t) = metrics_refresh.take() {
                t.abort();
            }
            if let Some(h) = metrics_handle.take() {
                h.shutdown().await;
            }
            handle.shutdown().await;
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn password_file_empty_rejected_and_env_empty_rejected() {
        // Regression (Finding 3): an empty password file used to be
        // accepted as a known empty credential.
        let dir = tempfile::tempdir().expect("tempdir");
        for content in ["", "\n", "\r\n", "   \n"] {
            let path = dir.path().join("pw");
            std::fs::write(&path, content).expect("write");
            assert!(
                read_password_file(path.to_str().expect("utf8")).is_err(),
                "content {content:?} must be rejected"
            );
        }
        let path = dir.path().join("pw");
        std::fs::write(&path, "s3cret\n").expect("write");
        assert_eq!(
            read_password_file(path.to_str().expect("utf8")).expect("ok"),
            "s3cret"
        );

        let var = "ESUYO_GATEWAY_TEST_PW";
        std::env::remove_var(var);
        assert_eq!(resolve_password(&None, var).expect("unset"), None);
        std::env::set_var(var, "");
        assert!(resolve_password(&None, var).is_err());
        std::env::set_var(var, "  ");
        assert!(resolve_password(&None, var).is_err());
        std::env::remove_var(var);
    }
}
