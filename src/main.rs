#![deny(unsafe_op_in_unsafe_fn)]
#![deny(clippy::undocumented_unsafe_blocks)]

use clap::Parser;
use std::sync::atomic::Ordering;
use std::thread;

use rudis::server::run_shard_worker;
use rudis::{log_fatal, log_notice, log_warning};

#[derive(Parser, Debug)]
#[command(
    name = "rudis",
    version = rudis::version::long_version(),
    about = "Multi-threaded Shared-Nothing Redis in Rust based on io_uring"
)]
struct Args {
    /// Path to configuration file (e.g. rudis.conf or redis.conf)
    #[arg(short = 'c', long)]
    config: Option<std::path::PathBuf>,

    /// Port to listen on
    #[arg(short, long)]
    port: Option<u16>,

    /// Interfaces to listen on, Redis `bind` syntax (e.g. "127.0.0.1 -::1"; default "* -::*")
    #[arg(long)]
    bind: Option<String>,

    /// Protected mode: with no default-user password, only accept loopback clients (yes|no, default yes)
    #[arg(long)]
    protected_mode: Option<String>,

    /// Number of worker threads / shards (defaults to the number of CPU
    /// cores, at most 8)
    #[arg(short, long)]
    threads: Option<usize>,

    /// Enable Append-Only File (AOF) persistence
    #[arg(long)]
    aof: Option<bool>,

    /// Directory to store AOF files
    #[arg(long)]
    aof_dir: Option<std::path::PathBuf>,

    /// Memory limit (e.g. 512mb, 1gb): `maxmemory`, enforced by eviction
    /// under `--maxmemory-policy` (or by spilling to the NVMe tier when
    /// tiering is enabled). Leave ~25% of RAM above it: it bounds
    /// `used_memory`, not RSS. Any other `--<directive> <value>` is applied
    /// as a config-file directive, e.g. `--maxmemory-policy allkeys-lru`.
    #[arg(long)]
    maxmemory: Option<String>,

    /// Offload memory threshold percentage (default: 60)
    #[arg(long)]
    tiered_offload_threshold: Option<u64>,

    /// Upload streaming memory threshold percentage (default: 80)
    #[arg(long)]
    tiered_upload_threshold: Option<u64>,

    /// Disable CPU core affinity pinning
    #[arg(long, default_value_t = false)]
    no_pin: bool,

    /// Auto-configure is enabled by default (kept for CLI compatibility)
    #[arg(long, default_value_t = false)]
    auto_configure: bool,

    /// Disable startup hardware auto-configuration (threads, maxmemory, overrides)
    #[arg(long, default_value_t = false)]
    no_auto_configure: bool,

    /// Runtime self-monitoring & auto-tuning mode: off | observe | suggest | auto
    #[arg(long)]
    autotune_mode: Option<String>,

    /// Microseconds a shard thread busy-polls for work before sleeping
    /// (default 50; 0 sleeps at once). Overrides `idle-poll-us` in the config file.
    #[arg(long)]
    idle_poll_us: Option<u64>,

    /// Optional TLS port to listen for secure TLS connections
    #[arg(long)]
    tls_port: Option<u16>,

    /// Optional Kafka wire-protocol gateway port (e.g. --kafka-port 9092)
    #[arg(long)]
    kafka_port: Option<u16>,

    /// Optional Kafka advertised host for Metadata/FindCoordinator (e.g. --kafka-advertise-host 10.0.0.5)
    #[arg(long)]
    kafka_advertise_host: Option<String>,

    /// Expose each shard as a virtual Kafka broker on `kafka_port + shard_id` for 0-hop partition direct routing
    #[arg(long)]
    kafka_per_shard_ports: bool,

    /// Kafka Produce WAL durability mode: none (default) | write | fsync
    #[arg(long)]
    kafka_wal_sync: Option<String>,

    /// Max rolled Kafka WAL segments kept on local NVMe after S3 archival (0 = keep all locally)
    #[arg(long)]
    kafka_local_wal_segments: Option<usize>,

    /// Optional S3 URI for RDB backup/restore & cold Kafka/Stream chunk archival (e.g. s3://bucket/prefix)
    #[arg(long)]
    s3_snapshot_uri: Option<String>,

    /// Optional Pub/Sub channel prefix for durable chunked NVMe/S3 replay (e.g. --durable-pubsub-prefix durable:)
    #[arg(long)]
    durable_pubsub_prefix: Option<String>,

    /// Path to TLS certificate PEM file
    #[arg(long)]
    tls_cert_file: Option<std::path::PathBuf>,

    /// Path to TLS private key PEM file
    #[arg(long)]
    tls_key_file: Option<std::path::PathBuf>,

    /// Enable Redis Cluster mode with per-shard direct routing (e.g. --cluster-enabled yes)
    #[arg(long)]
    cluster_enabled: Option<String>,

    /// Accept the experimental, non-Redis command families (JSON., BF., CF.,
    /// CMS., TOPK., FT., SEMANTIC., CRDT., LLM., MCP., XDP.). Their data is
    /// persisted and replicated like any other key; see docs/experimental.md
    /// (yes|no, default no)
    #[arg(long)]
    enable_experimental_commands: Option<String>,

    /// Refuse multi-key commands and transactions whose keys live on
    /// different shards, with Redis Cluster's CROSSSLOT error, instead of
    /// running them with weaker atomicity (yes|no, default no)
    #[arg(long)]
    cross_shard_strict: Option<String>,

    /// Full syncs send the RDB over a second connection while the stream
    /// flows over the main one, buffered by the replica (yes|no, default
    /// no; both master and replica must have it on). Also named
    /// --repl-rdb-channel, as in Redis 8.
    #[arg(long, alias = "repl-rdb-channel")]
    dual_channel_replication_enabled: Option<String>,

    /// Serve Prometheus metrics over HTTP (GET /metrics) on this port
    #[arg(long)]
    metrics_port: Option<u16>,

    /// Optional OTLP gRPC (HTTP/2 h2c) receiver port (e.g. --otlp-grpc-port 4317)
    #[arg(long)]
    otlp_grpc_port: Option<u16>,

    /// Address the metrics port listens on (default 127.0.0.1; the
    /// endpoint has no authentication)
    #[arg(long)]
    metrics_bind: Option<std::net::IpAddr>,
}

/// Long options handled by `Args` (with whether they take a value).
const RUDIS_FLAGS: &[(&str, bool)] = &[
    ("config", true),
    ("port", true),
    ("bind", true),
    ("protected-mode", true),
    ("threads", true),
    ("aof", true),
    ("aof-dir", true),
    ("maxmemory", true),
    ("tiered-offload-threshold", true),
    ("tiered-upload-threshold", true),
    ("no-pin", false),
    ("auto-configure", false),
    ("no-auto-configure", false),
    ("autotune-mode", true),
    ("idle-poll-us", true),
    ("tls-port", true),
    ("kafka-port", true),
    ("kafka-advertise-host", true),
    ("kafka-per-shard-ports", false),
    ("kafka-wal-sync", true),
    ("kafka-local-wal-segments", true),
    ("s3-snapshot-uri", true),
    ("durable-pubsub-prefix", true),
    ("tls-cert-file", true),
    ("tls-key-file", true),
    ("cluster-enabled", true),
    ("enable-experimental-commands", true),
    ("cross-shard-strict", true),
    ("dual-channel-replication-enabled", true),
    ("repl-rdb-channel", true),
    ("metrics-port", true),
    ("otlp-grpc-port", true),
    ("metrics-bind", true),
    ("help", false),
    ("version", false),
];

/// Accepts redis-server's command line too: `rudis /path/redis.conf` and
/// any config directive as `--name value [value ...]` (e.g. `--appendonly
/// yes`, `--save ""`, `--save 900 1 300 10`), as container images and init
/// scripts pass them. Returns the arguments for `Args`, a positional config
/// file, and the extra directives as config-file lines (applied after the
/// file, like Redis).
fn split_redis_server_args(raw: Vec<String>) -> (Vec<String>, Option<std::path::PathBuf>, String) {
    let mut out = Vec::with_capacity(raw.len());
    let mut config_file = None;
    let mut extra = String::new();
    let mut it = raw.into_iter().peekable();
    if let Some(prog) = it.next() {
        out.push(prog);
    }
    if let Some(first) = it.peek()
        && !first.starts_with('-')
    {
        config_file = it.next().map(std::path::PathBuf::from);
    }
    while let Some(arg) = it.next() {
        let Some(long) = arg.strip_prefix("--") else {
            out.push(arg);
            continue;
        };
        let name = long.split('=').next().unwrap_or(long);
        if let Some(&(_, takes_value)) = RUDIS_FLAGS
            .iter()
            .find(|(n, _)| *n == name || n.replace('-', "_") == name)
        {
            out.push(arg.clone());
            if takes_value
                && !long.contains('=')
                && let Some(v) = it.next()
            {
                out.push(v);
            }
            continue;
        }
        // A config directive: its values run up to the next `--option`.
        extra.push_str(name);
        let mut any = false;
        while let Some(v) = it.next_if(|v| !v.starts_with("--")) {
            any = true;
            extra.push(' ');
            extra.push_str(if v.is_empty() { "\"\"" } else { &v });
        }
        if !any {
            extra.push_str(" \"\"");
        }
        extra.push('\n');
    }
    (out, config_file, extra)
}

fn get_process_affinity_cores() -> Vec<usize> {
    // On Linux this is `sched_getaffinity` on the calling (main) thread, i.e.
    // the cores the process may run on (honours taskset/cgroup cpusets).
    core_affinity::get_core_ids()
        .unwrap_or_default()
        .into_iter()
        .map(|c| c.id)
        .collect()
}

fn main() {
    let raw_args: Vec<String> = std::env::args().collect();
    if let Some(sub) = raw_args.get(1).map(|s| s.as_str()) {
        if sub == "doctor" {
            std::process::exit(rudis::doctor::run_doctor(&raw_args[2..]));
        }
        if sub == "support-bundle" {
            std::process::exit(rudis::doctor::run_support_bundle(&raw_args[2..]));
        }
    }

    #[cfg(target_os = "linux")]
    // SAFETY: prctl(PR_SET_THP_DISABLE, ...) takes only integer arguments and
    // touches none of our memory; it runs before any other thread is spawned.
    unsafe {
        // Disable Linux Transparent Huge Pages (THP) for this process and all its worker threads.
        // Prevents the kernel from promoting allocations to 2MB physical pages and eliminates 512x COW amplification.
        libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
    }

    rudis::connection::mark_server_start();
    // Calibrate the per-command pipeline timer (SLOWLOG) before serving.
    rudis::cycleclock::init();
    rudis::telemetry::init_telemetry();
    rudis::shutdown::install_signal_handlers();
    rudis::crash::install();
    if let Ok(fmt) = std::env::var("LOG_FORMAT")
        && !fmt.is_empty()
    {
        let _ = rudis::log::set_log_format(&fmt);
    }
    let (clap_args, positional_config, extra_directives) =
        split_redis_server_args(std::env::args().collect());
    let mut args = Args::parse_from(clap_args);
    if args.config.is_none() {
        args.config = positional_config;
    }

    // 1. Load initial config from file if provided, else use defaults;
    // directives given on the command line apply after the file.
    let mut server_config = if let Some(ref config_path) = args.config {
        let loaded = std::fs::read_to_string(config_path)
            .map_err(|e| format!("Failed to read config file {:?}: {}", config_path, e))
            .and_then(|content| {
                rudis::config::RudisConfig::parse_str(&format!("{content}\n{extra_directives}"))
            })
            .and_then(|cfg| rudis::config::set_active_config_file(config_path).map(|()| cfg));
        match loaded {
            Ok(cfg) => cfg,
            Err(e) => {
                log_fatal!("Failed to load config file {:?}: {}", config_path, e);
                std::process::exit(1);
            }
        }
    } else if !extra_directives.is_empty() {
        rudis::config::RudisConfig::parse_str(&extra_directives).unwrap_or_else(|e| {
            log_fatal!("FATAL CONFIG: invalid command line directive: {}", e);
            std::process::exit(1);
        })
    } else {
        rudis::config::RudisConfig::default()
    };

    // 2. Merge CLI overrides
    let cluster_opt = args
        .cluster_enabled
        .as_ref()
        .map(|s| matches!(s.to_lowercase().as_str(), "yes" | "true" | "1"));
    server_config.merge_cli(
        args.port,
        args.threads,
        args.aof,
        args.aof_dir,
        args.maxmemory,
        args.tiered_offload_threshold,
        args.tiered_upload_threshold,
        args.tls_port,
        args.tls_cert_file,
        args.tls_key_file,
        cluster_opt,
    );
    if let Err(e) = server_config.validate_threads() {
        log_fatal!("FATAL CONFIG: {}", e);
        std::process::exit(1);
    }

    if let Some(kp) = args.kafka_port {
        server_config.kafka_port = if kp == 0 { None } else { Some(kp) };
    }
    if let Some(ah) = args.kafka_advertise_host {
        server_config.kafka_advertise_host = if ah.is_empty() { None } else { Some(ah) };
    }
    if args.kafka_per_shard_ports {
        server_config.kafka_per_shard_ports = true;
    }
    if let Some(ref mode_str) = args.kafka_wal_sync {
        match rudis::kafka::log::KafkaWalSync::parse(mode_str) {
            Ok(m) => server_config.kafka_wal_sync = m,
            Err(e) => {
                log_fatal!("FATAL CONFIG: {}", e);
                std::process::exit(1);
            }
        }
    }
    if let Some(local_segs) = args.kafka_local_wal_segments {
        server_config.kafka_local_wal_segments = local_segs;
    }
    if let Some(uri) = args.s3_snapshot_uri {
        server_config.s3_snapshot_uri = if uri.is_empty() { None } else { Some(uri) };
    }
    if let Some(dp) = args.durable_pubsub_prefix {
        server_config.durable_pubsub_prefix = if dp.is_empty() { None } else { Some(dp) };
    }
    if let Some(b) = args.bind {
        server_config.bind = b;
    }

    let port = server_config.port;
    let bind_addrs = rudis::netsec::parse_bind_spec(&server_config.bind).unwrap_or_else(|e| {
        log_fatal!("FATAL CONFIG: {}", e);
        std::process::exit(1);
    });
    let bind_display = rudis::netsec::format_bind_spec(&bind_addrs);
    rudis::netsec::set_bind_addrs(port, bind_addrs);
    if let Some(pm) = args.protected_mode {
        server_config.protected_mode = match pm.to_lowercase().as_str() {
            "yes" => true,
            "no" => false,
            other => {
                log_fatal!(
                    "FATAL CONFIG: --protected-mode expects yes|no, got '{}'",
                    other
                );
                std::process::exit(1);
            }
        };
    }
    rudis::netsec::set_protected_mode(port, server_config.protected_mode);
    if let Some(bytes) = server_config.maxmemory_bytes {
        rudis::tiering::set_max_memory(port, bytes);
    }
    if args.tiered_offload_threshold.is_some() {
        rudis::autotune::mark_user_override(rudis::autotune::PARAM_TIERED_OFFLOAD_THRESHOLD);
    }
    for line in extra_directives.lines() {
        if let Some(key) = line.split_whitespace().next()
            && let Some(bit) = rudis::autotune::param_override_bit(&key.to_ascii_lowercase())
        {
            rudis::autotune::mark_user_override(bit);
        }
    }
    rudis::tiering::set_offload_threshold_pct(port, server_config.tiered_offload_threshold);
    rudis::tiering::set_upload_threshold_pct(port, server_config.tiered_upload_threshold);
    rudis::connection::set_max_clients(server_config.maxclients);
    rudis::connection::set_max_memory_policy(&server_config.maxmemory_policy);

    if let Some(ref pass) = server_config.requirepass {
        rudis::acl::get_acl_for_port(port)
            .write()
            .set_requirepass(pass);
    }

    if server_config.threads == Some(0) {
        log_fatal!("FATAL CONFIG: --threads must be >= 1, got 0");
        std::process::exit(1);
    }

    let auto_configure_enabled = !args.no_auto_configure || args.auto_configure;
    if let Some((old_nofile, new_nofile)) = rudis::autoconfig::raise_nofile_limit(
        (server_config.maxclients as u64).saturating_add(1024),
    ) {
        log_notice!(
            "Auto-Config raised RLIMIT_NOFILE soft limit from {} to {} (for maxclients={})",
            old_nofile,
            new_nofile,
            server_config.maxclients
        );
    }

    let allowed_cores = get_process_affinity_cores();
    let topology = rudis::autoconfig::detect_hardware_topology(&allowed_cores);
    let auto_plan = rudis::autoconfig::compute_auto_config(
        topology,
        auto_configure_enabled,
        server_config.threads,
        server_config.maxmemory_bytes,
    );
    for w in &auto_plan.warnings {
        log_warning!("[AUTO-CONFIG] {}", w);
    }
    if auto_plan.auto_maxmemory_applied
        && let Some(bytes) = auto_plan.recommended_maxmemory_bytes
    {
        rudis::tiering::set_max_memory(port, bytes);
    }
    if let Some(ref mode_str) = args.autotune_mode {
        match rudis::autotune::AutotuneMode::parse(mode_str) {
            Some(m) => rudis::autotune::set_autotune_mode(m),
            None => {
                log_fatal!(
                    "FATAL CONFIG: --autotune-mode expects off|observe|suggest|auto, got '{}'",
                    mode_str
                );
                std::process::exit(1);
            }
        }
    } else if auto_configure_enabled {
        rudis::autotune::set_autotune_mode(rudis::autotune::AutotuneMode::Auto);
    }
    let num_shards = auto_plan.num_shards;
    let pinned_cpus = auto_plan.pinned_cpus.clone();
    rudis::autoconfig::record_startup_plan(auto_plan);

    let cluster_enabled = server_config.cluster_enabled;
    {
        let hub = rudis::cluster::get_cluster_hub(port);
        let cfg_name = server_config
            .extra_directives
            .iter()
            .rev()
            .find(|(k, _)| k.eq_ignore_ascii_case("cluster-config-file"))
            .map(|(_, v)| v.as_str())
            .unwrap_or("nodes.conf");
        let cfg_path = if std::path::Path::new(cfg_name).is_absolute() {
            std::path::PathBuf::from(cfg_name)
        } else {
            server_config.dir.join(cfg_name)
        };
        hub.set_config_file(cfg_path.clone());
        if cluster_enabled {
            hub.cluster_enabled.store(true, Ordering::Release);
            rudis::cluster::HAS_ACTIVE_CLUSTER.store(true, Ordering::Release);
            hub.num_shards.store(num_shards, Ordering::Release);
            match hub.load_config(&cfg_path) {
                Ok(true) => {
                    // A cluster replica resumes replicating its master.
                    if let Some((host, mport)) = hub.replication_master_addr() {
                        let _ = rudis::replication::set_startup_replicaof(
                            port,
                            &format!("{} {}", host, mport),
                        );
                    }
                }
                Ok(false) => {
                    let _ = hub.save_config();
                }
                Err(e) => {
                    log_warning!(
                        "Failed loading cluster config {}: {}",
                        cfg_path.display(),
                        e
                    );
                }
            }
        }
    }

    // Like Redis, refuse to start on a port something already listens on;
    // see `ensure_port_free` for why the shards' own bind can't tell.
    if cluster_enabled
        && (port.checked_add(10_000).is_none()
            || port
                .checked_add((num_shards.saturating_sub(1)) as u16)
                .is_none())
    {
        log_fatal!(
            "FATAL CONFIG: --port {} with --cluster-enabled yes ({} shards) overflows u16 port range (cluster bus requires port + 10000 <= 65535)",
            port,
            num_shards
        );
        std::process::exit(1);
    }
    let mut listen_ports: Vec<u16> = if cluster_enabled {
        (0..num_shards as u16).map(|i| port + i).collect()
    } else {
        vec![port]
    };
    listen_ports.extend(server_config.tls_port);
    if let Some(kp) = server_config.kafka_port {
        if server_config.kafka_per_shard_ports && num_shards > 1 {
            if kp.checked_add((num_shards - 1) as u16).is_none() {
                log_fatal!(
                    "FATAL CONFIG: --kafka-port {} + {} shards overflows u16 port range",
                    kp,
                    num_shards
                );
                std::process::exit(1);
            }
            for i in 0..num_shards as u16 {
                listen_ports.push(kp + i);
            }
        } else {
            listen_ports.push(kp);
        }
    }
    if cluster_enabled {
        listen_ports.push(port + 10000);
    }
    let listen_addrs = rudis::netsec::bind_addrs(port);
    for p in listen_ports {
        if let Err(e) = rudis::netsec::ensure_port_free_with_grace(
            &listen_addrs,
            p,
            std::time::Duration::from_secs(3),
        ) {
            log_fatal!("{}", e);
            log_fatal!("Failed listening on port {} (tcp), aborting.", p);
            std::process::exit(1);
        }
    }

    rudis::aof::set_aof_load_truncated(server_config.aof_load_truncated);
    rudis::mailbox::set_cross_shard_spin(server_config.cross_shard_spin);
    monoio::set_idle_poll_us(args.idle_poll_us.unwrap_or(server_config.idle_poll_us));
    if let Some(v) = args.enable_experimental_commands {
        server_config.enable_experimental_commands = match v.to_lowercase().as_str() {
            "yes" => true,
            "no" => false,
            other => {
                log_fatal!(
                    "FATAL CONFIG: --enable-experimental-commands expects yes|no, got '{}'",
                    other
                );
                std::process::exit(1);
            }
        };
    }
    rudis::resp::set_experimental_commands(server_config.enable_experimental_commands);
    if let Some(v) = args.cross_shard_strict {
        server_config.cross_shard_strict = match v.to_lowercase().as_str() {
            "yes" => true,
            "no" => false,
            other => {
                log_fatal!(
                    "FATAL CONFIG: --cross-shard-strict expects yes|no, got '{}'",
                    other
                );
                std::process::exit(1);
            }
        };
    }
    rudis::connection::set_cross_shard_strict(server_config.cross_shard_strict);
    if let Some(v) = args.dual_channel_replication_enabled {
        server_config.dual_channel_replication = match v.to_lowercase().as_str() {
            "yes" => true,
            "no" => false,
            other => {
                log_fatal!(
                    "FATAL CONFIG: --dual-channel-replication-enabled expects yes|no, got '{}'",
                    other
                );
                std::process::exit(1);
            }
        };
    }
    rudis::replication::set_dual_channel_replication(server_config.dual_channel_replication);
    rudis::replication::REPL_DISKLESS_SYNC
        .store(server_config.repl_diskless_sync, Ordering::Relaxed);
    rudis::config::set_save_points(port, server_config.save_points.clone());
    if let Some(p) = args.metrics_port {
        server_config.metrics_port = Some(p);
    }
    if let Some(b) = args.metrics_bind {
        server_config.metrics_bind = b;
    }
    let metrics_addr = server_config.metrics_port.map(|metrics_port| {
        let addr = std::net::SocketAddr::new(server_config.metrics_bind, metrics_port);
        rudis::telemetry::bind_metrics_listener(port, addr).unwrap_or_else(|e| {
            log_fatal!("FATAL CONFIG: cannot listen for metrics on {}: {}", addr, e);
            std::process::exit(1);
        })
    });
    if let Some(gp) = args.otlp_grpc_port {
        let addr = std::net::SocketAddr::new(server_config.metrics_bind, gp);
        rudis::observability::grpc::bind_otlp_grpc_listener(port, addr).unwrap_or_else(|e| {
            log_fatal!(
                "FATAL CONFIG: cannot listen for OTLP gRPC on {}: {}",
                addr,
                e
            );
            std::process::exit(1);
        });
    }
    #[cfg(unix)]
    let unix_socket_path = server_config.unixsocket.as_deref().map(|path| {
        let p = std::path::Path::new(path);
        rudis::server::bind_unix_listener(port, p, server_config.unixsocketperm).unwrap_or_else(
            |e| {
                log_fatal!("FATAL CONFIG: cannot listen on unixsocket {:?}: {}", p, e);
                std::process::exit(1);
            },
        );
        p.to_path_buf()
    });
    // Redis default `jemalloc-bg-thread yes` + aggressive decay (1s dirty,
    // 0ms muzzy): returns freed pages to the OS promptly so RSS stays close
    // to live `used_memory` after bulk fills and deletes.
    rudis::allocator::set_background_thread(true);
    rudis::allocator::configure_decay(1000, 0);
    let mut ignored_directives: Vec<&str> = Vec::new();
    for (name, value) in &server_config.extra_directives {
        if (name == "replicaof" || name == "slaveof")
            && let Err(e) = rudis::replication::set_startup_replicaof(port, value)
        {
            log_fatal!("FATAL CONFIG: invalid '{}' directive: {}", name, e);
            std::process::exit(1);
        }
        match rudis::connection::apply_config_value(port, port, name, value) {
            Ok(true) => {
                if let Some(bit) = rudis::autotune::param_override_bit(name) {
                    rudis::autotune::mark_user_override(bit);
                }
            }
            Ok(false) => {
                if !ignored_directives.contains(&name.as_str()) {
                    ignored_directives.push(name);
                }
            }
            Err(e) => {
                log_fatal!("FATAL CONFIG: invalid '{}' directive: {}", name, e);
                std::process::exit(1);
            }
        }
    }
    rudis::slot_stats::startup_done();
    // After the directives, so these go to `logfile` and honour `loglevel`.
    log_notice!("oO0OoO0OoO0Oo Rudis is starting oO0OoO0OoO0Oo");
    log_notice!(
        "Rudis version={}, bits={}, pid={}, just started",
        rudis::version::long_version(),
        usize::BITS,
        std::process::id()
    );
    if args.config.is_some() {
        log_notice!("Configuration loaded");
    } else {
        log_warning!(
            "Warning: no config file specified, using the default config. In order to specify a config file use rudis --config /path/to/rudis.conf"
        );
    }
    let maxmemory = rudis::tiering::get_max_memory(port);
    if maxmemory > 0 && maxmemory < 1024 * 1024 {
        log_warning!(
            "WARNING: You specified a maxmemory value that is less than 1MB (current value is {} bytes). Are you sure this is what you really want?",
            maxmemory
        );
    }
    if !ignored_directives.is_empty() {
        log_warning!(
            "WARNING: config directives not supported by rudis were ignored: {}",
            ignored_directives.join(", ")
        );
    }
    {
        let acl_arc = rudis::acl::get_acl_for_port(port);
        let mut acl = acl_arc.write();
        if let Some(ref p) = acl.aclfile.clone() {
            if p.is_relative() {
                acl.aclfile = Some(server_config.dir.join(p));
            }
            if let Err(e) = acl.load_from_aclfile() {
                log_fatal!("FATAL CONFIG: error loading ACL file: {}", e);
                std::process::exit(1);
            }
        }
        for (user, rules) in &server_config.users {
            if let Err(e) = acl.load_user_from_declaration(user, rules) {
                log_fatal!("FATAL CONFIG: error in user declaration '{}': {}", user, e);
                std::process::exit(1);
            }
        }
    }
    if server_config.appendfsync_always {
        let _ = rudis::aof::set_appendfsync(port, "always");
    }
    let aof_config = rudis::aof::AofConfig {
        enabled: server_config.appendonly,
        dir: server_config.dir.clone(),
        fsync_every_sec: server_config.appendfsync_every_sec,
    };
    if server_config.aof_multipart && !aof_config.enabled {
        // For AOF turned on at runtime; its files replace whatever is there.
        rudis::aof_manifest::register_layout(
            &aof_config.dir,
            rudis::aof_manifest::ShardAofFiles::new(
                aof_config.dir.join(&server_config.appenddirname),
                &server_config.appendfilename,
            ),
        );
    }
    if aof_config.enabled {
        let prepared = if server_config.aof_multipart {
            rudis::aof::prepare_multipart_aof_dir(
                &aof_config.dir,
                num_shards,
                port,
                &server_config.appenddirname,
                &server_config.appendfilename,
            )
        } else {
            rudis::aof::reshard_aof_dir(&aof_config.dir, num_shards, port)
        };
        match prepared {
            Ok(Some(old)) => log_notice!(
                "AOF files in {:?} were written with a different shard layout ({} shards); \
                 resharded them for {} shards (originals kept in an aof-reshard-backup-* dir)",
                aof_config.dir,
                old,
                num_shards
            ),
            Ok(None) => {}
            Err(e) => {
                log_fatal!(
                    "FATAL: cannot prepare (import or reshard) the AOF files in {:?}: {}",
                    aof_config.dir,
                    e
                );
                std::process::exit(1);
            }
        }
    }

    {
        let tls_rt = rudis::tls::get_tls_runtime(port);
        let mut rt = tls_rt.write();
        rt.cert_file = server_config.tls_cert_file.clone();
        rt.key_file = server_config.tls_key_file.clone();
        rt.ca_cert_file = server_config.tls_ca_cert_file.clone();
        rt.auth_clients = server_config.tls_auth_clients;
        // From the files whenever they are set, not only with a tls-port:
        // tls-cluster runs the cluster bus over TLS with them.
        if let Err(e) = rt.rebuild_server_config() {
            log_fatal!("FATAL CONFIG: TLS: {}", e);
            std::process::exit(1);
        }
    }

    let tls_config = if let Some(tls_port) = server_config.tls_port {
        let server_config_tls = match (&server_config.tls_cert_file, &server_config.tls_key_file) {
            (Some(cert_path), Some(key_path)) => rudis::tls::load_server_config_from_files(
                cert_path,
                key_path,
                server_config.tls_ca_cert_file.as_deref(),
                server_config.tls_auth_clients,
            )
            .expect("Failed to load TLS cert/key/CA files"),
            _ => {
                let (cert_der, key_der) = rudis::tls::generate_self_signed_cert(vec![
                    "localhost".to_string(),
                    "127.0.0.1".to_string(),
                ])
                .expect("Failed to generate in-memory self-signed TLS cert");
                rudis::tls::create_server_config(&cert_der, &key_der)
                    .expect("Failed to create TLS server config")
            }
        };
        rudis::tls::get_tls_runtime(port).write().server_config = Some(server_config_tls.clone());
        Some(rudis::tls::TlsWorkerConfig {
            tls_port,
            server_config: server_config_tls,
        })
    } else {
        None
    };

    let pinned = if args.no_pin {
        "not pinned to CPU cores"
    } else {
        "pinned to CPU cores"
    };
    log_notice!("============================================================");
    log_notice!("  rudis v{} (Redis in Rust)", env!("CARGO_PKG_VERSION"));
    log_notice!("  Architecture: Multi-threaded Shared-Nothing (Thread-per-Core)");
    // The driver monoio actually picked: it falls back to epoll where
    // io_uring is unavailable (an old kernel, or a seccomp profile such as
    // Docker's default blocking it), and the banner said io_uring anyway.
    if rudis::connection::io_driver_name() == "io_uring" {
        log_notice!("  I/O Backend:  Linux io_uring (Monoio)");
    } else {
        log_notice!("  I/O Backend:  epoll (Monoio legacy driver)");
        log_warning!(
            "WARNING: running on epoll, not io_uring, which is slower: {}",
            rudis::connection::io_uring_unavailable_reason()
        );
    }
    rudis::config::set_data_dir(port, server_config.dir.clone());
    if let Some(ref s3_uri) = server_config.s3_snapshot_uri {
        match rudis::s3::S3Config::from_uri(s3_uri) {
            Ok(cfg) => {
                let local_rdb = server_config.dir.join(rudis::config::dbfilename(port));
                match rudis::s3::restore_rdb_if_missing(&cfg, &local_rdb) {
                    Ok(true) => {
                        log_notice!("  S3 Restore:   downloaded {} -> {:?}", s3_uri, local_rdb)
                    }
                    Ok(false) => {}
                    Err(e) => log_warning!("S3 cold-start restore warning: {}", e),
                }
                rudis::s3::set_s3_config(port, Some(cfg));
                log_notice!("  S3 Storage:   {}", s3_uri);
            }
            Err(e) => {
                log_fatal!("FATAL CONFIG: invalid --s3-snapshot-uri: {}", e);
                std::process::exit(1);
            }
        }
    }
    rudis::kafka::set_kafka_port(port, server_config.kafka_port);
    rudis::kafka::set_kafka_advertise_host(port, server_config.kafka_advertise_host.clone());
    rudis::kafka::set_kafka_per_shard_ports(port, server_config.kafka_per_shard_ports);
    rudis::kafka::log::set_kafka_wal_sync(port, server_config.kafka_wal_sync);
    if server_config.kafka_local_wal_segments > 0 {
        rudis::kafka::log::set_local_wal_retention_segments(
            port,
            server_config.kafka_local_wal_segments,
        );
    }
    rudis::kafka::set_durable_pubsub_prefix(port, server_config.durable_pubsub_prefix.clone());
    log_notice!("  Listening:    port {} (bind {})", port, bind_display);
    if let Some(ref tls_cfg) = tls_config {
        log_notice!(
            "  TLS Port:     {} (bind {})",
            tls_cfg.tls_port,
            bind_display
        );
    }
    if let Some(kp) = server_config.kafka_port {
        if server_config.kafka_per_shard_ports && num_shards > 1 {
            log_notice!(
                "  Kafka Ports:  {}..={} (per-shard virtual brokers, bind {}, wal-sync={:?})",
                kp,
                kp + (num_shards - 1) as u16,
                bind_display,
                server_config.kafka_wal_sync
            );
        } else {
            log_notice!(
                "  Kafka Port:   {} (bind {}, wal-sync={:?})",
                kp,
                bind_display,
                server_config.kafka_wal_sync
            );
        }
    }
    log_notice!("  Shards:       {} worker threads ({})", num_shards, pinned);
    if let Some(plan) = rudis::autoconfig::startup_plan() {
        let irq_disp = if plan.reserved_irq_cpus.is_empty() {
            "none".to_string()
        } else {
            plan.reserved_irq_cpus
                .iter()
                .map(|c| c.to_string())
                .collect::<Vec<_>>()
                .join(",")
        };
        let pin_disp = plan
            .pinned_cpus
            .iter()
            .map(|c| c.to_string())
            .collect::<Vec<_>>()
            .join(",");
        log_notice!(
            "  Topology:     {} physical cores ({} logical, SMT={}, NUMA={}) | pinned=[{}] | reserved_irq=[{}]",
            plan.topology.physical_cores.len(),
            plan.topology.logical_cpu_count,
            if plan.topology.smt_enabled {
                "on"
            } else {
                "off"
            },
            plan.topology.numa_nodes,
            pin_disp,
            irq_disp,
        );
        if plan.auto_maxmemory_applied
            && let Some(bytes) = plan.recommended_maxmemory_bytes
        {
            log_notice!(
                "  Auto-Config:  maxmemory={} ({}% of {} effective RAM) | tcp_backlog={} | numa_mem=preferred | net=SO_INCOMING_CPU | autotune-mode={}",
                rudis::autoconfig::format_bytes_human(bytes),
                plan.memory_budget_pct,
                rudis::autoconfig::format_bytes_human(plan.topology.effective_memory_bytes),
                plan.recommended_tcp_backlog,
                rudis::autotune::autotune_mode().as_str(),
            );
        } else {
            log_notice!(
                "  Auto-Config:  tcp_backlog={} | numa_mem=preferred | net=SO_INCOMING_CPU | autotune-mode={}",
                plan.recommended_tcp_backlog,
                rudis::autotune::autotune_mode().as_str(),
            );
        }
    }
    if let Some(addr) = metrics_addr {
        log_notice!("  Metrics:      http://{}/metrics", addr);
    }
    #[cfg(unix)]
    if let Some(ref p) = unix_socket_path {
        log_notice!("  Unix socket:  {}", p.display());
    }
    if cluster_enabled {
        log_notice!(
            "  Cluster Mode: ENABLED (Per-shard ports: {}-{})",
            port,
            port + num_shards as u16 - 1
        );
    }
    log_notice!(
        "  AOF Persist:  {}",
        if aof_config.enabled {
            "ENABLED"
        } else {
            "disabled"
        }
    );
    let sanity_report = rudis::syscheck::run_system_sanity_checks();
    rudis::syscheck::print_sanity_warnings(&sanity_report);
    log_notice!("============================================================");
    log_notice!(
        "Running mode={}, port={}.",
        if cluster_enabled {
            "cluster"
        } else {
            "standalone"
        },
        port
    );

    log_notice!("Server initialized");

    // Create lock-free cross-shard communication mesh
    let (senders_mesh, receivers) = rudis::mailbox::create_shard_mesh(num_shards);

    let mut handles = Vec::with_capacity(num_shards);

    // Until the shards have loaded the dataset, SIGTERM exits at once.
    rudis::shutdown::begin_startup_load();
    for (shard_id, rx) in receivers.into_iter().enumerate() {
        let shard_senders = senders_mesh[shard_id].clone();
        let shard_aof_config = aof_config.clone();
        let shard_tls_config = tls_config.clone();
        let core_id = if !args.no_pin && shard_id < pinned_cpus.len() {
            Some(core_affinity::CoreId {
                id: pinned_cpus[shard_id],
            })
        } else {
            None
        };

        let handle = thread::Builder::new()
            .name(format!("rudis-shard-{}", shard_id))
            .stack_size(rudis::server::SHARD_THREAD_STACK_SIZE)
            .spawn(move || {
                rudis::crash::install_thread_stack();
                if let Some(cid) = core_id {
                    rudis::autoconfig::register_shard_pin(shard_id, cid.id);
                }
                let res = rudis::server::supervise_shard(shard_id, || {
                    run_shard_worker(
                        shard_id,
                        num_shards,
                        port,
                        shard_senders,
                        rx,
                        core_id,
                        shard_aof_config,
                        shard_tls_config,
                        cluster_enabled,
                    )
                });
                if let Err(e) = res {
                    // The other shards can't serve its keys nor finish requests
                    // waiting on it: exit so the supervisor restarts the server.
                    log_fatal!("FATAL: {}; exiting", e);
                    std::process::exit(1);
                }
            })
            .expect("Failed to spawn shard worker thread");

        handles.push(handle);
    }

    for handle in handles {
        let _ = handle.join();
    }
    #[cfg(unix)]
    rudis::server::cleanup_unix_socket(port);
    log_notice!("Redis is now ready to exit, bye bye...");
    log_notice!("rudis server gracefully stopped. Goodbye!");
}

#[cfg(test)]
mod tests {
    use super::split_redis_server_args;

    fn split(args: &[&str]) -> (Vec<String>, Option<std::path::PathBuf>, String) {
        split_redis_server_args(args.iter().map(|s| s.to_string()).collect())
    }

    #[test]
    fn test_redis_server_style_arguments() {
        let (clap, conf, extra) = split(&[
            "rudis",
            "/etc/redis.conf",
            "--port",
            "6380",
            "--appendonly",
            "yes",
            "--save",
            "900",
            "1",
            "300",
            "10",
            "--no-pin",
            "--threads=2",
            "--loglevel",
            "warning",
            "--save",
            "",
        ]);
        assert_eq!(clap, ["rudis", "--port", "6380", "--no-pin", "--threads=2"]);
        assert_eq!(
            conf.as_deref(),
            Some(std::path::Path::new("/etc/redis.conf"))
        );
        assert_eq!(
            extra,
            "appendonly yes\nsave 900 1 300 10\nloglevel warning\nsave \"\"\n"
        );
    }

    #[test]
    fn test_plain_rudis_arguments_pass_through() {
        let (clap, conf, extra) = split(&["rudis", "-c", "x.conf", "--port", "1", "-t", "4"]);
        assert_eq!(clap, ["rudis", "-c", "x.conf", "--port", "1", "-t", "4"]);
        assert!(conf.is_none());
        assert!(extra.is_empty());
    }
}
