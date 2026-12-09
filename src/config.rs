use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

/// Production configuration for Rudis, compatible with redis.conf / rudis.conf
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RudisConfig {
    pub bind: String,
    pub protected_mode: bool,
    pub port: u16,
    pub threads: Option<usize>,
    pub maxclients: usize,
    pub maxmemory: Option<String>,
    pub maxmemory_bytes: Option<u64>,
    pub maxmemory_policy: String,
    pub appendonly: bool,
    /// `appendfsync`: true = everysec (default) or always, false = no.
    pub appendfsync_every_sec: bool,
    /// `appendfsync always`: replies to writes wait for their fsync.
    pub appendfsync_always: bool,
    /// `cross-shard-spin`: polls before parking on a cross-shard reply.
    pub cross_shard_spin: usize,
    /// `idle-poll-us`: how long a shard thread busy-polls for work before it
    /// sleeps (default 50; 0 = sleep at once). Cuts cross-shard hop latency on a partly
    /// idle server at the cost of CPU spent polling.
    pub idle_poll_us: u64,
    /// `enable-experimental-commands`: accept the non-Redis command families
    /// (JSON., BF., FT., CRDT., ...; see `resp::is_experimental_command_name`).
    pub enable_experimental_commands: bool,
    /// `cross-shard-strict`: refuse multi-key commands and transactions
    /// whose keys live on different shards, with Redis Cluster's CROSSSLOT
    /// error (see `connection::cross_shard_strict`).
    pub cross_shard_strict: bool,
    /// `dual-channel-replication-enabled`, or `repl-rdb-channel` (see
    /// `replication::dual_channel_replication`). Default yes (matching Redis 8).
    pub dual_channel_replication: bool,
    /// `repl-diskless-sync` (see `replication::REPL_DISKLESS_SYNC`).
    pub repl_diskless_sync: bool,
    pub aof_load_truncated: bool,
    /// `aof-multipart`: keep the shard AOF files in Redis 7's multi-part
    /// layout (`appenddirname`, a manifest naming one incr file per shard)
    /// rather than as flat `appendonly-<i>.aof` files. Startup only.
    pub aof_multipart: bool,
    /// `appenddirname` (default `appendonlydir`), with `aof-multipart`.
    pub appenddirname: String,
    /// `appendfilename` (default `appendonly.aof`), with `aof-multipart`.
    pub appendfilename: String,
    pub dir: PathBuf,
    pub requirepass: Option<String>,
    pub tls_port: Option<u16>,
    /// Optional Kafka wire-protocol gateway port (e.g. `kafka-port 9092`). Off by default.
    pub kafka_port: Option<u16>,
    /// Optional advertised host returned by Kafka `Metadata`/`FindCoordinator` (e.g. `kafka-advertise-host 10.0.0.5`).
    pub kafka_advertise_host: Option<String>,
    /// Expose each shard as a dedicated Kafka virtual broker on `kafka_port + shard_id`
    /// and advertise exact partition `leader_id = owner_shard` in `Metadata` for 0-hop direct routing.
    pub kafka_per_shard_ports: bool,
    /// WAL durability mode for Kafka `Produce` (`none` | `write` | `fsync`). Default `none`.
    pub kafka_wal_sync: crate::kafka::log::KafkaWalSync,
    /// Max rolled Kafka WAL segments kept on local NVMe once archived to S3 (0 = keep all locally).
    pub kafka_local_wal_segments: usize,
    /// Optional S3 URI for RDB snapshot backup/restore and cold Stream/Kafka chunk archival
    /// (e.g. `s3-snapshot-uri s3://my-bucket/rudis`). Off by default.
    pub s3_snapshot_uri: Option<String>,
    /// Optional channel prefix for durable Pub/Sub replay via chunked NVMe/S3 streams
    /// (e.g. `durable-pubsub-prefix durable:`). Off by default.
    pub durable_pubsub_prefix: Option<String>,
    pub tls_cert_file: Option<PathBuf>,
    pub tls_key_file: Option<PathBuf>,
    pub tls_ca_cert_file: Option<PathBuf>,
    pub tls_auth_clients: crate::tls::TlsAuthClients,
    pub cluster_enabled: bool,
    pub tiered_offload_threshold: u64,
    pub tiered_upload_threshold: u64,
    /// `metrics-port`: serve Prometheus metrics over HTTP (`GET /metrics`)
    /// on this port. Off by default.
    pub metrics_port: Option<u16>,
    /// `metrics-bind`: address the metrics port listens on. Defaults to
    /// loopback because the endpoint has no authentication.
    pub metrics_bind: std::net::IpAddr,
    /// `unixsocket`: optional Unix domain socket path for local clients.
    pub unixsocket: Option<String>,
    /// `unixsocketperm`: octal permissions for `unixsocket` (0 = default umask).
    pub unixsocketperm: u32,
    /// `save <seconds> <changes>` points. Defaults to Redis's
    /// [`DEFAULT_SAVE_POINTS`]; the file's first `save` line replaces them,
    /// later ones add to it, and `save ""` disables snapshots.
    pub save_points: Vec<(u64, u64)>,
    /// Whether a `save` line was read yet (the first one drops the defaults).
    save_points_from_file: bool,
    /// `user <name> <rules...>` lines, applied to the ACL at startup.
    pub users: Vec<(String, Vec<String>)>,
    /// Other recognised directives, in file order (a directive such as
    /// `client-output-buffer-limit` may legitimately appear several times).
    /// Applied at startup through `connection::apply_config_value`; the ones
    /// rudis has no setting for are reported and ignored.
    pub extra_directives: Vec<(String, String)>,
}

/// Redis's default `save 3600 1 300 100 60 10000`: snapshot after an hour
/// with a change, 5 minutes with 100, or a minute with 10000.
pub const DEFAULT_SAVE_POINTS: [(u64, u64); 3] = [(3600, 1), (300, 100), (60, 10000)];

impl Default for RudisConfig {
    fn default() -> Self {
        Self {
            bind: crate::netsec::DEFAULT_BIND.to_string(),
            protected_mode: true,
            port: 6379,
            threads: None,
            maxclients: 10000,
            maxmemory: None,
            maxmemory_bytes: None,
            maxmemory_policy: "noeviction".to_string(),
            appendonly: false,
            appendfsync_every_sec: true,
            appendfsync_always: false,
            cross_shard_spin: 0,
            idle_poll_us: 50,
            enable_experimental_commands: false,
            cross_shard_strict: false,
            dual_channel_replication: true,
            repl_diskless_sync: true,
            aof_load_truncated: true,
            aof_multipart: false,
            appenddirname: "appendonlydir".to_string(),
            appendfilename: "appendonly.aof".to_string(),
            dir: PathBuf::from("."),
            requirepass: None,
            tls_port: None,
            kafka_port: None,
            kafka_advertise_host: None,
            kafka_per_shard_ports: false,
            kafka_wal_sync: crate::kafka::log::KafkaWalSync::None,
            kafka_local_wal_segments: 0,
            s3_snapshot_uri: None,
            durable_pubsub_prefix: None,
            tls_cert_file: None,
            tls_key_file: None,
            tls_ca_cert_file: None,
            tls_auth_clients: crate::tls::TlsAuthClients::Yes,
            cluster_enabled: false,
            tiered_offload_threshold: 60,
            tiered_upload_threshold: 80,
            metrics_port: None,
            metrics_bind: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            unixsocket: None,
            unixsocketperm: 0,
            save_points: DEFAULT_SAVE_POINTS.to_vec(),
            save_points_from_file: false,
            users: Vec::new(),
            extra_directives: Vec::new(),
        }
    }
}

/// Parses a `save` value: `<seconds> <changes>` pairs, or `""` for none.
pub fn parse_save_points(spec: &str) -> Result<Vec<(u64, u64)>, String> {
    let spec = spec.trim();
    if spec.is_empty() || spec == "\"\"" || spec == "''" {
        return Ok(Vec::new());
    }
    let nums = spec
        .split_whitespace()
        .map(|n| {
            n.parse::<u64>()
                .map_err(|_| format!("'{}' is not a number", n))
        })
        .collect::<Result<Vec<u64>, String>>()?;
    if nums.len() % 2 != 0 {
        return Err("expected <seconds> <changes> pairs".to_string());
    }
    Ok(nums.chunks(2).map(|p| (p[0], p[1])).collect())
}

const MAX_INCLUDE_DEPTH: usize = 16;

/// Directive names accepted by Redis 7 / Valkey 8 config files (generated
/// from valkey/src/config.c, plus its deprecated names and a few Redis 7.4+
/// additions). Used to tell directives rudis does not implement, which are
/// ignored with a warning, from typos, which are fatal like in Redis.
pub const REDIS_CONFIG_NAMES: &[&str] = &[
    "aclfile",
    "acllog-max-len",
    "acl-pubsub-default",
    "activedefrag",
    "active-defrag-cycle-max",
    "active-defrag-cycle-min",
    "active-defrag-cycle-us",
    "active-defrag-ignore-bytes",
    "active-defrag-max-scan-fields",
    "active-defrag-threshold-lower",
    "active-defrag-threshold-upper",
    "active-expire-effort",
    "activerehashing",
    "always-show-logo",
    "aof-disable-auto-gc",
    "aof-load-truncated",
    "aof-rewrite-cpulist",
    "aof_rewrite_cpulist",
    "aof-rewrite-incremental-fsync",
    "aof-timestamp-enabled",
    "aof-use-rdb-preamble",
    "appenddirname",
    "appendfilename",
    "appendfsync",
    "appendonly",
    "auto-aof-rewrite-min-size",
    "auto-aof-rewrite-percentage",
    "availability-zone",
    "bgsave-cpulist",
    "bgsave_cpulist",
    "bind",
    "bind-source-addr",
    "bio-cpulist",
    "bio_cpulist",
    "busy-reply-threshold",
    "client-default-resp",
    "client-output-buffer-limit",
    "client-query-buffer-limit",
    "cluster-allow-pubsubshard-when-down",
    "cluster-allow-reads-when-down",
    "cluster-allow-replica-migration",
    "cluster-announce-bus-port",
    "cluster-announce-client-ipv4",
    "cluster-announce-client-ipv6",
    "cluster-announce-client-port",
    "cluster-announce-client-tls-port",
    "cluster-announce-hostname",
    "cluster-announce-human-nodename",
    "cluster-announce-ip",
    "cluster-announce-port",
    "cluster-announce-tls-port",
    "cluster-blacklist-ttl",
    "cluster-config-file",
    "cluster-config-save-behavior",
    "cluster-databases",
    "cluster-enabled",
    "cluster-link-sendbuf-limit",
    "cluster-manual-failover-timeout",
    "cluster-message-gossip-perc",
    "cluster-migration-barrier",
    "cluster-node-timeout",
    "cluster-ping-interval",
    "cluster-port",
    "cluster-preferred-endpoint-type",
    "cluster-replica-no-failover",
    "cluster-replica-validity-factor",
    "cluster-replica-votes",
    "cluster-require-full-coverage",
    "cluster-slave-no-failover",
    "cluster-slave-validity-factor",
    "cluster-slot-migration-handoff-max-lag-bytes",
    "replica-full-sync-buffer-limit",
    "cluster-slot-migration-sync-buffer-drain-timeout",
    "cluster-slot-migration-log-max-len",
    "cluster-slot-migration-write-pause-timeout",
    "cluster-slot-stats-enabled",
    "commandlog-execution-slower-than",
    "commandlog-large-reply-max-len",
    "commandlog-large-request-max-len",
    "commandlog-reply-larger-than",
    "commandlog-request-larger-than",
    "commandlog-slow-execution-max-len",
    "crash-log-enabled",
    "crash-memcheck-enabled",
    "daemonize",
    "databases",
    "dbfilename",
    "debug-context",
    "dir",
    "disable-thp",
    "dual-channel-replication-enabled",
    "dynamic-hz",
    "enable-debug-assert",
    "enable-debug-command",
    "enable-module-command",
    "enable-protected-configs",
    "events-per-io-thread",
    "extended-redis-compatibility",
    "hash-max-listpack-entries",
    "hash-max-listpack-value",
    "hash-max-ziplist-entries",
    "hash-max-ziplist-value",
    "hash-min-template-entries",
    "hash-seed",
    "hide-user-data-from-log",
    "hll-sparse-max-bytes",
    "hz",
    "ignore-warnings",
    "import-mode",
    "io-threads",
    "io-threads-always-active",
    "io-threads-do-reads",
    "jemalloc-bg-thread",
    "key-load-delay",
    "key-memory-histograms",
    "latency-monitor-threshold",
    "latency-tracking",
    "latency-tracking-info-percentiles",
    "lazyfree-lazy-eviction",
    "lazyfree-lazy-expire",
    "lazyfree-lazy-server-del",
    "lazyfree-lazy-user-del",
    "lazyfree-lazy-user-flush",
    "lfu-decay-time",
    "lfu-log-factor",
    "list-compress-depth",
    "list-max-listpack-size",
    "list-max-ziplist-entries",
    "list-max-ziplist-size",
    "list-max-ziplist-value",
    "loading-process-events-interval-bytes",
    "locale-collate",
    "logfile",
    "log-format",
    "loglevel",
    "log-timestamp-format",
    "lua-enable-deprecated-api",
    "lua-enable-insecure-api",
    "lua-replicate-commands",
    "lua-time-limit",
    "masterauth",
    "masteruser",
    "maxclients",
    "maxmemory",
    "maxmemory-clients",
    "maxmemory-eviction-tenacity",
    "maxmemory-policy",
    "maxmemory-samples",
    "max-new-connections-per-cycle",
    "max-new-tls-connections-per-cycle",
    "min-io-threads-avoid-copy-reply",
    "min-replicas-max-lag",
    "min-replicas-to-write",
    "min-slaves-max-lag",
    "min-slaves-to-write",
    "min-string-size-avoid-copy-reply",
    "min-string-size-avoid-copy-reply-threaded",
    "mptcp",
    "no-appendfsync-on-rewrite",
    "notify-keyspace-events",
    "oom-score-adj",
    "oom-score-adj-values",
    "pidfile",
    "port",
    "prefetch-batch-max-size",
    "primaryauth",
    "primaryuser",
    "proc-title-template",
    "propagation-error-behavior",
    "protected-mode",
    "proto-max-bulk-len",
    "rdbchecksum",
    "rdbcompression",
    "rdb-del-sync-files",
    "rdb-key-save-delay",
    "rdb-save-incremental-fsync",
    "rdb-version-check",
    "rdma-bind",
    "rdma-completion-vector",
    "rdma-port",
    "rdma-rx-size",
    "repl-backlog-size",
    "repl-backlog-ttl",
    "repl-disable-tcp-nodelay",
    "repl-diskless-load",
    "repl-diskless-sync",
    "repl-diskless-sync-delay",
    "repl-diskless-sync-max-replicas",
    "repl-rdb-channel",
    "replica-announced",
    "replica-announce-ip",
    "replica-announce-port",
    "replica-ignore-disk-write-errors",
    "replica-ignore-maxmemory",
    "replica-lazy-flush",
    "replicaof",
    "replica-priority",
    "replica-read-only",
    "replica-serve-stale-data",
    "repl-mptcp",
    "repl-ping-replica-period",
    "repl-ping-slave-period",
    "repl-timeout",
    "req-res-logfile",
    "requirepass",
    "sanitize-dump-payload",
    "save",
    "server-cpulist",
    "server_cpulist",
    "set-max-intset-entries",
    "set-max-listpack-entries",
    "set-max-listpack-value",
    "set-proc-title",
    "shard-threads",
    "shutdown-on-sigint",
    "shutdown-on-sigterm",
    "shutdown-timeout",
    "slave-announce-ip",
    "slave-announce-port",
    "slave-ignore-maxmemory",
    "slave-lazy-flush",
    "slaveof",
    "slave-priority",
    "slave-read-only",
    "slave-serve-stale-data",
    "slot-migration-max-failover-repl-bytes",
    "slowlog-log-slower-than",
    "slowlog-max-len",
    "socket-mark-id",
    "stop-writes-on-bgsave-error",
    "stream-node-max-bytes",
    "stream-node-max-entries",
    "supervised",
    "syslog-enabled",
    "syslog-facility",
    "syslog-ident",
    "tcp-backlog",
    "tcp-keepalive",
    "timeout",
    "tls-auth-clients",
    "tls-auth-clients-user",
    "tls-auto-reload-interval",
    "tls-ca-cert-dir",
    "tls-ca-cert-file",
    "tls-cert-file",
    "tls-ciphers",
    "tls-ciphersuites",
    "tls-client-cert-file",
    "tls-client-key-file",
    "tls-client-key-file-pass",
    "tls-cluster",
    "tls-dh-params-file",
    "tls-key-file",
    "tls-key-file-pass",
    "tls-port",
    "tls-prefer-server-ciphers",
    "tls-protocols",
    "tls-replication",
    "tls-session-cache-size",
    "tls-session-cache-timeout",
    "tls-session-caching",
    "tracking-table-max-keys",
    "unixsocket",
    "unixsocketgroup",
    "unixsocketperm",
    "use-exit-on-panic",
    "watchdog-period",
    "zset-max-listpack-entries",
    "zset-max-listpack-value",
    "zset-max-ziplist-entries",
    "zset-max-ziplist-value",
];

/// rudis-specific directives that are not handled by `RudisConfig::parse_str`
/// itself but by `connection::apply_config_value`.
const RUDIS_CONFIG_NAMES: &[&str] = &[
    "backup-sealed-ttl",
    "backupdirname",
    "key-load-delay",
    "repl-backpressure-max-delay",
    "repl-backpressure-threshold",
    "slowlog-entry-max-argc",
    "slowlog-entry-max-string-len",
    "stream-idmp-duration",
    "stream-idmp-maxsize",
];

/// Whether `name` is a directive Redis/Valkey or rudis accept. Module
/// configs (`module.option`) are accepted too; they are reported as ignored.
fn is_known_directive(name: &str) -> bool {
    REDIS_CONFIG_NAMES.contains(&name) || RUDIS_CONFIG_NAMES.contains(&name) || name.contains('.')
}

/// Strips one pair of matching surrounding quotes, so `notify-keyspace-events ""`
/// means the empty string as it does in Redis.
fn unquote(v: &str) -> &str {
    let b = v.as_bytes();
    if b.len() >= 2 && (b[0] == b'"' || b[0] == b'\'') && b[b.len() - 1] == b[0] {
        &v[1..v.len() - 1]
    } else {
        v
    }
}

static SAVE_POINTS: parking_lot::Mutex<Option<HashMap<u16, Vec<(u64, u64)>>>> =
    parking_lot::Mutex::new(None);

pub fn set_save_points(port: u16, points: Vec<(u64, u64)>) {
    let mut map = SAVE_POINTS.lock();
    map.get_or_insert_with(HashMap::new).insert(port, points);
}

pub fn save_points(port: u16) -> Vec<(u64, u64)> {
    let map = SAVE_POINTS.lock();
    map.as_ref()
        .and_then(|m| m.get(&port).cloned())
        .unwrap_or_default()
}

static DB_FILENAMES: parking_lot::Mutex<Option<HashMap<u16, String>>> =
    parking_lot::Mutex::new(None);

pub const DEFAULT_DBFILENAME: &str = "dump.rdb";

/// Sets `dbfilename`, the RDB file name inside `dir`. Like Redis, it must be
/// a plain file name, not a path.
pub fn set_dbfilename(port: u16, name: &str) -> Result<(), String> {
    validate_dbfilename(name)?;
    let mut map = DB_FILENAMES.lock();
    map.get_or_insert_with(HashMap::new)
        .insert(port, name.to_string());
    Ok(())
}

pub fn validate_dbfilename(name: &str) -> Result<(), String> {
    if name.is_empty() || name.contains('/') || name == "." || name == ".." {
        return Err("dbfilename can't be a path, just a filename".to_string());
    }
    Ok(())
}

pub fn dbfilename(port: u16) -> String {
    let map = DB_FILENAMES.lock();
    map.as_ref()
        .and_then(|m| m.get(&port).cloned())
        .unwrap_or_else(|| DEFAULT_DBFILENAME.to_string())
}

static DATA_DIRS: parking_lot::Mutex<Option<std::collections::HashMap<u16, PathBuf>>> =
    parking_lot::Mutex::new(None);

pub fn set_data_dir(port: u16, dir: PathBuf) {
    let mut map = DATA_DIRS.lock();
    map.get_or_insert_with(std::collections::HashMap::new)
        .insert(port, dir);
}

pub fn data_dir(port: u16) -> PathBuf {
    let map = DATA_DIRS.lock();
    map.as_ref()
        .and_then(|m| m.get(&port).cloned())
        .unwrap_or_else(|| PathBuf::from("."))
}

static NUM_DATABASES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(16);

#[inline(always)]
pub fn databases_count() -> usize {
    NUM_DATABASES.load(Ordering::Relaxed)
}

pub fn set_databases_count(n: usize) {
    NUM_DATABASES.store(n.max(1), Ordering::Relaxed);
}

pub fn validate_maxmemory_policy(policy: &str) -> Result<String, String> {
    let p = policy.trim().to_ascii_lowercase();
    match p.as_str() {
        "noeviction" | "volatile-lru" | "allkeys-lru" | "volatile-lfu" | "allkeys-lfu"
        | "volatile-random" | "allkeys-random" | "volatile-ttl" => Ok(p),
        other => Err(format!(
            "Invalid maxmemory-policy '{}' (expected noeviction|allkeys-lru|volatile-lru|allkeys-lfu|volatile-lfu|allkeys-random|volatile-random|volatile-ttl)",
            other
        )),
    }
}

/// Redis rule: `SHUTDOWN SAVE` always snapshots, `NOSAVE` never does, and
/// plain `SHUTDOWN` (or SIGTERM) snapshots when save points are configured.
pub fn should_save_on_shutdown(save: Option<bool>, has_save_points: bool) -> bool {
    save.unwrap_or(has_save_points)
}

impl RudisConfig {
    /// Loads configuration from a string formatted like redis.conf
    pub fn parse_str(content: &str) -> Result<Self, String> {
        let mut config = Self::default();
        config.parse_into(content, 0)?;
        Ok(config)
    }

    fn parse_into(&mut self, content: &str, depth: usize) -> Result<(), String> {
        let config = self;
        for (line_num, raw_line) in content.lines().enumerate() {
            let line = raw_line.trim();
            // Ignore empty lines and comment lines starting with #
            if line.is_empty() || line.starts_with('#') {
                continue;
            }

            // Directives are whitespace-separated
            let mut parts = line.split_whitespace();
            let directive = match parts.next() {
                Some(d) => d.to_lowercase(),
                None => continue,
            };

            let rest: Vec<&str> = parts.collect();
            if rest.is_empty() {
                continue;
            }

            match directive.as_str() {
                "bind" => {
                    let spec = rest.join(" ");
                    crate::netsec::parse_bind_spec(&spec)
                        .map_err(|e| format!("Invalid bind at line {}: {}", line_num + 1, e))?;
                    config.bind = spec;
                }
                "protected-mode" => {
                    config.protected_mode = match rest[0].to_lowercase().as_str() {
                        "yes" => true,
                        "no" => false,
                        other => {
                            return Err(format!(
                                "Invalid protected-mode at line {}: '{}' (expected yes|no)",
                                line_num + 1,
                                other
                            ));
                        }
                    };
                }
                "port" => {
                    config.port = rest[0]
                        .parse::<u16>()
                        .map_err(|e| format!("Invalid port at line {}: {}", line_num + 1, e))?;
                }
                "threads" | "io-threads" => {
                    let n = rest[0]
                        .parse::<usize>()
                        .map_err(|e| format!("Invalid threads at line {}: {}", line_num + 1, e))?;
                    config.threads = Some(n);
                }
                "maxclients" => {
                    config.maxclients = rest[0].parse::<usize>().map_err(|e| {
                        format!("Invalid maxclients at line {}: {}", line_num + 1, e)
                    })?;
                }
                "maxmemory" => {
                    let raw_mem = unquote(rest[0]).to_string();
                    let bytes = crate::tiering::parse_memory_bytes(&raw_mem);
                    config.maxmemory = Some(raw_mem);
                    config.maxmemory_bytes = bytes;
                }
                "maxmemory-policy" => {
                    config.maxmemory_policy =
                        validate_maxmemory_policy(unquote(rest[0])).map_err(|e| {
                            format!("Invalid maxmemory-policy at line {}: {}", line_num + 1, e)
                        })?;
                }
                "appendonly" => {
                    config.appendonly = match rest[0].to_lowercase().as_str() {
                        "yes" => true,
                        "no" => false,
                        other => {
                            return Err(format!(
                                "Invalid appendonly at line {}: '{}' (expected yes|no)",
                                line_num + 1,
                                other
                            ));
                        }
                    };
                }
                "metrics-port" => {
                    config.metrics_port = Some(rest[0].parse::<u16>().map_err(|e| {
                        format!("Invalid metrics-port at line {}: {}", line_num + 1, e)
                    })?);
                }
                "metrics-bind" => {
                    config.metrics_bind = rest[0].parse().map_err(|e| {
                        format!("Invalid metrics-bind at line {}: {}", line_num + 1, e)
                    })?;
                }
                "cross-shard-spin" => {
                    config.cross_shard_spin = rest[0].parse::<usize>().map_err(|e| {
                        format!("Invalid cross-shard-spin at line {}: {}", line_num + 1, e)
                    })?;
                }
                "idle-poll-us" => {
                    config.idle_poll_us = rest[0].parse::<u64>().map_err(|e| {
                        format!("Invalid idle-poll-us at line {}: {}", line_num + 1, e)
                    })?;
                }
                "repl-diskless-sync" => {
                    config.repl_diskless_sync = match rest[0].to_lowercase().as_str() {
                        "yes" => true,
                        "no" => false,
                        other => {
                            return Err(format!(
                                "Invalid repl-diskless-sync at line {}: '{}' (expected yes|no)",
                                line_num + 1,
                                other
                            ));
                        }
                    };
                }
                "dual-channel-replication-enabled" | "repl-rdb-channel" => {
                    config.dual_channel_replication = match rest[0].to_lowercase().as_str() {
                        "yes" => true,
                        "no" => false,
                        other => {
                            return Err(format!(
                                "Invalid {} at line {}: '{}' (expected yes|no)",
                                directive,
                                line_num + 1,
                                other
                            ));
                        }
                    };
                }
                "cross-shard-strict" => {
                    config.cross_shard_strict = match rest[0].to_lowercase().as_str() {
                        "yes" => true,
                        "no" => false,
                        other => {
                            return Err(format!(
                                "Invalid cross-shard-strict at line {}: '{}' (expected yes|no)",
                                line_num + 1,
                                other
                            ));
                        }
                    };
                }
                "enable-experimental-commands" => {
                    config.enable_experimental_commands = match rest[0].to_lowercase().as_str() {
                        "yes" => true,
                        "no" => false,
                        other => {
                            return Err(format!(
                                "Invalid enable-experimental-commands at line {}: '{}' (expected yes|no)",
                                line_num + 1,
                                other
                            ));
                        }
                    };
                }
                "appendfsync" => {
                    config.appendfsync_every_sec =
                        crate::aof::parse_appendfsync(rest[0]).map_err(|e| {
                            format!("Invalid appendfsync at line {}: {}", line_num + 1, e)
                        })?;
                    config.appendfsync_always = rest[0].eq_ignore_ascii_case("always");
                }
                "aof-load-truncated" => {
                    config.aof_load_truncated = match rest[0].to_lowercase().as_str() {
                        "yes" => true,
                        "no" => false,
                        other => {
                            return Err(format!(
                                "Invalid aof-load-truncated at line {}: '{}' (expected yes|no)",
                                line_num + 1,
                                other
                            ));
                        }
                    };
                }
                "aof-multipart" => {
                    config.aof_multipart = match rest[0].to_lowercase().as_str() {
                        "yes" => true,
                        "no" => false,
                        other => {
                            return Err(format!(
                                "Invalid aof-multipart at line {}: '{}' (expected yes|no)",
                                line_num + 1,
                                other
                            ));
                        }
                    };
                }
                "appenddirname" | "appendfilename" => {
                    let v = unquote(rest[0]).to_string();
                    // As Redis: a bare name, in `dir`.
                    if v.is_empty() || v.contains('/') || v == "." || v == ".." {
                        return Err(format!(
                            "Invalid {} at line {}: '{}' (must be a plain file name)",
                            directive,
                            line_num + 1,
                            v
                        ));
                    }
                    if directive == "appenddirname" {
                        config.appenddirname = v;
                    } else {
                        config.appendfilename = v;
                    }
                }
                "dir" => {
                    // Strip quotes if present
                    let mut p = rest.join(" ");
                    if (p.starts_with('"') && p.ends_with('"'))
                        || (p.starts_with('\'') && p.ends_with('\''))
                    {
                        p = p[1..p.len() - 1].to_string();
                    }
                    config.dir = PathBuf::from(p);
                }
                "requirepass" => {
                    let mut pass = rest.join(" ");
                    if (pass.starts_with('"') && pass.ends_with('"'))
                        || (pass.starts_with('\'') && pass.ends_with('\''))
                    {
                        pass = pass[1..pass.len() - 1].to_string();
                    }
                    config.requirepass = Some(pass);
                }
                "tls-port" => {
                    let p = rest[0]
                        .parse::<u16>()
                        .map_err(|e| format!("Invalid tls-port at line {}: {}", line_num + 1, e))?;
                    config.tls_port = Some(p);
                }
                "kafka-port" => {
                    let p = rest[0].parse::<u16>().map_err(|e| {
                        format!("Invalid kafka-port at line {}: {}", line_num + 1, e)
                    })?;
                    config.kafka_port = if p == 0 { None } else { Some(p) };
                }
                "kafka-advertise-host" => {
                    let h = rest[0].trim().trim_matches('"').to_string();
                    config.kafka_advertise_host = if h.is_empty() { None } else { Some(h) };
                }
                "kafka-per-shard-ports" => {
                    config.kafka_per_shard_ports =
                        matches!(rest[0].to_lowercase().as_str(), "yes" | "true" | "1");
                }
                "kafka-wal-sync" => {
                    config.kafka_wal_sync = crate::kafka::log::KafkaWalSync::parse(rest[0])
                        .map_err(|e| {
                            format!("Invalid kafka-wal-sync at line {}: {}", line_num + 1, e)
                        })?;
                }
                "kafka-local-wal-segments" => {
                    config.kafka_local_wal_segments = rest[0].parse::<usize>().map_err(|e| {
                        format!(
                            "Invalid kafka-local-wal-segments at line {}: {}",
                            line_num + 1,
                            e
                        )
                    })?;
                }
                "s3-snapshot-uri" => {
                    let uri = rest[0].trim().trim_matches('"').to_string();
                    config.s3_snapshot_uri = if uri.is_empty() { None } else { Some(uri) };
                }
                "durable-pubsub-prefix" => {
                    let p = rest[0].trim().trim_matches('"').to_string();
                    config.durable_pubsub_prefix = if p.is_empty() { None } else { Some(p) };
                }
                "unixsocket" => {
                    let joined = rest.join(" ");
                    let p = unquote(&joined);
                    config.unixsocket = if p.is_empty() {
                        None
                    } else {
                        Some(p.to_string())
                    };
                }
                "unixsocketperm" => {
                    let raw = rest[0].trim();
                    let perm = u32::from_str_radix(raw, 8).map_err(|e| {
                        format!(
                            "Invalid unixsocketperm '{}' at line {}: {}",
                            raw,
                            line_num + 1,
                            e
                        )
                    })?;
                    if perm > 0o777 {
                        return Err(format!(
                            "Invalid unixsocketperm '{}' at line {}: must be <= 777",
                            raw,
                            line_num + 1
                        ));
                    }
                    config.unixsocketperm = perm;
                }
                "tls-cert-file" => {
                    let joined = rest.join(" ");
                    let p = unquote(&joined);
                    config.tls_cert_file = if p.is_empty() {
                        None
                    } else {
                        Some(PathBuf::from(p))
                    };
                }
                "tls-key-file" => {
                    let joined = rest.join(" ");
                    let p = unquote(&joined);
                    config.tls_key_file = if p.is_empty() {
                        None
                    } else {
                        Some(PathBuf::from(p))
                    };
                }
                "tls-ca-cert-file" => {
                    let joined = rest.join(" ");
                    let p = unquote(&joined);
                    config.tls_ca_cert_file = if p.is_empty() {
                        None
                    } else {
                        Some(PathBuf::from(p))
                    };
                }
                "tls-auth-clients" => {
                    config.tls_auth_clients = crate::tls::TlsAuthClients::parse(unquote(rest[0]))
                        .map_err(|e| {
                        format!("Invalid tls-auth-clients at line {}: {}", line_num + 1, e)
                    })?;
                }
                "cluster-enabled" => {
                    config.cluster_enabled =
                        matches!(rest[0].to_lowercase().as_str(), "yes" | "true" | "1");
                }
                "tiered-offload-threshold" => {
                    let val = rest[0].parse::<u64>().map_err(|e| {
                        format!(
                            "Invalid tiered-offload-threshold at line {}: {}",
                            line_num + 1,
                            e
                        )
                    })?;
                    config.tiered_offload_threshold = val;
                }
                "tiered-upload-threshold" => {
                    let val = rest[0].parse::<u64>().map_err(|e| {
                        format!(
                            "Invalid tiered-upload-threshold at line {}: {}",
                            line_num + 1,
                            e
                        )
                    })?;
                    config.tiered_upload_threshold = val;
                }
                "save" => {
                    // Like Redis: each line adds points; `save ""` clears them.
                    let points = parse_save_points(&rest.join(" "))
                        .map_err(|e| format!("Invalid save at line {}: {}", line_num + 1, e))?;
                    if !config.save_points_from_file || points.is_empty() {
                        config.save_points.clear();
                    }
                    config.save_points_from_file = true;
                    config.save_points.extend(points);
                }
                "include" => {
                    // Like Redis, a relative path is resolved against the
                    // working directory, and later lines override earlier ones.
                    if rest.len() != 1 || rest[0].contains(['*', '?', '[']) {
                        return Err(format!(
                            "Invalid include at line {}: expected a single file path (glob patterns are not supported)",
                            line_num + 1
                        ));
                    }
                    if depth >= MAX_INCLUDE_DEPTH {
                        return Err(format!(
                            "Invalid include at line {}: includes nested more than {} levels deep",
                            line_num + 1,
                            MAX_INCLUDE_DEPTH
                        ));
                    }
                    let path = unquote(rest[0]);
                    let content = fs::read_to_string(path).map_err(|e| {
                        format!(
                            "Failed to read included config file {:?} (line {}): {}",
                            path,
                            line_num + 1,
                            e
                        )
                    })?;
                    config
                        .parse_into(&content, depth + 1)
                        .map_err(|e| format!("In included file {:?}: {}", path, e))?;
                }
                "user" => {
                    if config.users.iter().any(|(u, _)| u == rest[0]) {
                        return Err(format!("Duplicate user '{}' found", rest[0]));
                    }
                    config.users.push((
                        rest[0].to_string(),
                        rest[1..].iter().map(|r| r.to_string()).collect(),
                    ));
                }
                "rename-command" => {
                    // Silently keeping a command that the operator meant to
                    // rename or disable would be a security hole.
                    return Err(format!(
                        "Unsupported directive at line {}: rename-command is not supported by rudis; \
                         restrict commands with ACL rules instead (e.g. `user default on nopass ~* &* +@all -flushall`)",
                        line_num + 1
                    ));
                }
                "loadmodule" => {
                    return Err(format!(
                        "Unsupported directive at line {}: rudis cannot load Redis modules",
                        line_num + 1
                    ));
                }
                other => {
                    if !is_known_directive(other) {
                        return Err(format!(
                            "Bad directive or wrong number of arguments at line {}: '{}'",
                            line_num + 1,
                            other
                        ));
                    }
                    config
                        .extra_directives
                        .push((other.to_string(), unquote(&rest.join(" ")).to_string()));
                }
            }
        }

        Ok(())
    }

    /// Loads configuration from a file path
    pub fn load_file<P: AsRef<Path>>(path: P) -> Result<Self, String> {
        let content = fs::read_to_string(path.as_ref())
            .map_err(|e| format!("Failed to read config file {:?}: {}", path.as_ref(), e))?;
        Self::parse_str(&content)
    }

    /// Checks an explicit `threads` setting: at least 1, and at most
    /// `shardset::MAX_SHARDS` (the reach of the pipeline's pending-shard set
    /// and of the pub/sub presence masks).
    pub fn validate_threads(&self) -> Result<(), String> {
        match self.threads {
            Some(0) => Err("'threads' must be at least 1".to_string()),
            Some(n) if n > crate::shardset::MAX_SHARDS => Err(format!(
                "'threads' is {n}, but at most {} shards are supported",
                crate::shardset::MAX_SHARDS
            )),
            _ => Ok(()),
        }
    }

    /// Overrides configuration settings with explicitly provided CLI arguments
    pub fn merge_cli(
        &mut self,
        port: Option<u16>,
        threads: Option<usize>,
        aof: Option<bool>,
        aof_dir: Option<PathBuf>,
        maxmemory: Option<String>,
        tiered_offload_threshold: Option<u64>,
        tiered_upload_threshold: Option<u64>,
        tls_port: Option<u16>,
        tls_cert_file: Option<PathBuf>,
        tls_key_file: Option<PathBuf>,
        cluster_enabled: Option<bool>,
    ) {
        if let Some(p) = port {
            self.port = p;
        }
        if let Some(t) = threads {
            self.threads = Some(t);
        }
        if let Some(a) = aof {
            self.appendonly = a;
        }
        if let Some(d) = aof_dir {
            self.dir = d;
        }
        if let Some(m) = maxmemory {
            let bytes = crate::tiering::parse_memory_bytes(&m);
            self.maxmemory = Some(m);
            self.maxmemory_bytes = bytes;
        }
        if let Some(o) = tiered_offload_threshold {
            self.tiered_offload_threshold = o;
        }
        if let Some(u) = tiered_upload_threshold {
            self.tiered_upload_threshold = u;
        }
        if let Some(tp) = tls_port {
            self.tls_port = Some(tp);
        }
        if let Some(tc) = tls_cert_file {
            self.tls_cert_file = Some(tc);
        }
        if let Some(tk) = tls_key_file {
            self.tls_key_file = Some(tk);
        }
        if let Some(c) = cluster_enabled {
            self.cluster_enabled = c;
        }
    }
}

/// The file the server was started with (`--config`), stored as an absolute
/// path so that CONFIG REWRITE does not depend on the working directory.
pub static ACTIVE_CONFIG_FILE: parking_lot::RwLock<Option<PathBuf>> =
    parking_lot::RwLock::new(None);

/// Records `path` as the file CONFIG REWRITE updates.
pub fn set_active_config_file(path: &Path) -> Result<(), String> {
    let abs = std::path::absolute(path)
        .map_err(|e| format!("Failed to resolve config file {:?}: {}", path, e))?;
    *ACTIVE_CONFIG_FILE.write() = Some(abs);
    Ok(())
}

/// Rewrites the active configuration file atomically with current runtime settings
pub fn rewrite_config_file(port: u16) -> Result<(), String> {
    // Like Redis, there is nothing to rewrite without a config file; never
    // invent one in the working directory.
    let path = ACTIVE_CONFIG_FILE
        .read()
        .clone()
        .ok_or_else(|| "The server is running without a config file".to_string())?;

    // 1. Read existing file if it exists, or create a new template
    let mut lines: Vec<String> = if path.exists() {
        fs::read_to_string(&path)
            .map_err(|e| format!("Failed to read config file: {}", e))?
            .lines()
            .map(|s| s.to_string())
            .collect()
    } else {
        vec!["# Rudis configuration file (auto-generated by CONFIG REWRITE)".to_string()]
    };

    // 2. Prepare current dynamic directives
    let mut directives: HashMap<String, String> = HashMap::new();
    directives.insert("port".to_string(), port.to_string());
    // As Redis: AOF turned on (or off) at runtime is kept across restarts.
    let appendonly = if crate::aof::aof_on(port) {
        "yes"
    } else {
        "no"
    };
    directives.insert("appendonly".to_string(), appendonly.to_string());
    directives.insert(
        "maxclients".to_string(),
        crate::connection::get_max_clients().to_string(),
    );
    directives.insert(
        "maxmemory-policy".to_string(),
        crate::connection::get_max_memory_policy(),
    );
    let max_mem = crate::tiering::get_max_memory(port);
    if max_mem > 0 {
        directives.insert("maxmemory".to_string(), max_mem.to_string());
    }
    directives.insert(
        "tiered-offload-threshold".to_string(),
        crate::tiering::get_offload_threshold_pct(port).to_string(),
    );
    directives.insert(
        "tiered-upload-threshold".to_string(),
        crate::tiering::get_upload_threshold_pct(port).to_string(),
    );
    directives.insert(
        "slowlog-log-slower-than".to_string(),
        crate::slowlog::SLOWLOG_LOG_SLOWER_THAN
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "slowlog-max-len".to_string(),
        crate::slowlog::SLOWLOG_MAX_LEN
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "slowlog-entry-max-argc".to_string(),
        crate::slowlog::SLOWLOG_ENTRY_MAX_ARGC
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "slowlog-entry-max-string-len".to_string(),
        crate::slowlog::SLOWLOG_ENTRY_MAX_STRING_LEN
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "commandlog-execution-slower-than".to_string(),
        crate::slowlog::SLOWLOG_LOG_SLOWER_THAN
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "commandlog-slow-execution-max-len".to_string(),
        crate::slowlog::SLOWLOG_MAX_LEN
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "commandlog-request-larger-than".to_string(),
        crate::slowlog::COMMANDLOG_REQUEST_LARGER_THAN
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "commandlog-large-request-max-len".to_string(),
        crate::slowlog::COMMANDLOG_LARGE_REQUEST_MAX_LEN
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "commandlog-reply-larger-than".to_string(),
        crate::slowlog::COMMANDLOG_REPLY_LARGER_THAN
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "commandlog-large-reply-max-len".to_string(),
        crate::slowlog::COMMANDLOG_LARGE_REPLY_MAX_LEN
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "client-output-buffer-limit".to_string(),
        crate::connection::format_client_output_buffer_limit_config(),
    );
    directives.insert("loglevel".to_string(), crate::log::loglevel().to_string());

    // If requirepass is set
    let acl = crate::acl::get_acl_for_port(port);
    if let Some(pass) = acl.read().requirepass.clone() {
        directives.insert("requirepass".to_string(), pass);
    }
    directives.insert(
        "repl-ping-replica-period".to_string(),
        crate::replication::REPL_PING_PERIOD
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "repl-timeout".to_string(),
        crate::replication::REPL_TIMEOUT_SECS
            .load(Ordering::Relaxed)
            .to_string(),
    );
    directives.insert(
        "repl-backlog-size".to_string(),
        crate::replication::repl_backlog_size().to_string(),
    );
    let hub = crate::replication::get_replication_hub(port);
    directives.insert(
        "replica-priority".to_string(),
        hub.replica_priority.load(Ordering::Relaxed).to_string(),
    );
    if let Some(ann_ip) = hub.announce_ip.read().clone().filter(|s| !s.is_empty()) {
        directives.insert("replica-announce-ip".to_string(), ann_ip);
    }
    let ann_port = hub.announce_port.load(Ordering::Relaxed);
    if ann_port != 0 {
        directives.insert("replica-announce-port".to_string(), ann_port.to_string());
    }
    let cluster_hub = crate::cluster::get_cluster_hub(port);
    let cluster_cfg_name = cluster_hub.config_file_name();
    if cluster_cfg_name != "nodes.conf" {
        directives.insert("cluster-config-file".to_string(), cluster_cfg_name);
    }
    if cluster_hub.cluster_enabled.load(Ordering::Relaxed) {
        // Set at runtime, kept across a restart, as Redis does; written
        // even when empty or default so an older line doesn't come back.
        let quoted = |v: String| if v.is_empty() { "\"\"".to_string() } else { v };
        directives.insert(
            "cluster-announce-hostname".to_string(),
            quoted(cluster_hub.my_hostname()),
        );
        directives.insert(
            "cluster-announce-human-nodename".to_string(),
            quoted(cluster_hub.human_nodename.read().clone()),
        );
        directives.insert(
            "cluster-announce-ip".to_string(),
            quoted(cluster_hub.announce_ip.read().clone().unwrap_or_default()),
        );
        directives.insert(
            "cluster-preferred-endpoint-type".to_string(),
            cluster_hub.preferred_endpoint().name().to_string(),
        );
        directives.insert(
            "cluster-replica-validity-factor".to_string(),
            cluster_hub
                .replica_validity_factor
                .load(Ordering::Relaxed)
                .to_string(),
        );
        let migrate = cluster_hub.allow_replica_migration.load(Ordering::Relaxed);
        directives.insert(
            "cluster-allow-replica-migration".to_string(),
            if migrate { "yes" } else { "no" }.to_string(),
        );
        let votes = cluster_hub.replica_votes.load(Ordering::Relaxed);
        directives.insert(
            "cluster-replica-votes".to_string(),
            if votes { "yes" } else { "no" }.to_string(),
        );
        let full = cluster_hub.require_full_coverage.load(Ordering::Relaxed);
        directives.insert(
            "cluster-require-full-coverage".to_string(),
            if full { "yes" } else { "no" }.to_string(),
        );
    }
    {
        let tls_rt = crate::tls::get_tls_runtime(port);
        let rt = tls_rt.read();
        if rt.auth_clients != crate::tls::TlsAuthClients::Yes {
            directives.insert(
                "tls-auth-clients".to_string(),
                rt.auth_clients.as_str().to_string(),
            );
        }
        if let Some(ref p) = rt.ca_cert_file {
            directives.insert("tls-ca-cert-file".to_string(), p.display().to_string());
        }
        if let Some(ref p) = rt.cert_file {
            directives.insert("tls-cert-file".to_string(), p.display().to_string());
        }
        if let Some(ref p) = rt.key_file {
            directives.insert("tls-key-file".to_string(), p.display().to_string());
        }
    }

    // Directives written as a whole, replacing every line of theirs (and
    // of their aliases): `save` may span lines, and `replicaof` goes away
    // on a master, like Redis.
    let mut whole: Vec<String> = Vec::new();
    let points = save_points(port);
    whole.push(if points.is_empty() {
        "save \"\"".to_string()
    } else {
        let pairs: Vec<String> = points.iter().map(|(s, c)| format!("{s} {c}")).collect();
        format!("save {}", pairs.join(" "))
    });
    if let crate::replication::ReplicationRole::Slave {
        master_host,
        master_port,
        ..
    } = &*crate::replication::get_replication_hub(port).role.read()
    {
        whole.push(format!("replicaof {master_host} {master_port}"));
    }
    let rewrite_users =
        crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed) && acl.read().aclfile.is_none();
    if rewrite_users {
        for line in acl.read().list() {
            whole.push(line);
        }
    }
    lines.retain(|line| {
        let key = line
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();
        !matches!(key.as_str(), "save" | "replicaof" | "slaveof")
            && !(rewrite_users && key == "user")
    });
    lines.extend(whole);

    // 3. Update existing lines or track which ones were updated
    let mut updated_keys = std::collections::HashSet::new();
    for line in &mut lines {
        let trimmed = line.trim();
        if trimmed.starts_with('#') || trimmed.is_empty() {
            continue;
        }
        if let Some(key) = trimmed.split_whitespace().next() {
            let key_lower = key.to_lowercase();
            if let Some(val) = directives.get(&key_lower) {
                *line = format!("{} {}", key_lower, val);
                updated_keys.insert(key_lower);
            }
        }
    }

    // 4. Append remaining directives that were not present in the original file
    for (k, v) in directives {
        if !updated_keys.contains(&k) {
            lines.push(format!("{} {}", k, v));
        }
    }

    // 5. Write to temp file in the same directory, sync, rename, and sync parent dir!
    let tmp_path = format!("{}.tmp.{}", path.display(), std::process::id());
    {
        use std::io::Write;
        let mut opts = fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut tmp_file = opts
            .open(&tmp_path)
            .map_err(|e| format!("Failed to create temp config file: {}", e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = tmp_file.set_permissions(fs::Permissions::from_mode(0o600));
        }
        for l in lines {
            writeln!(tmp_file, "{}", l)
                .map_err(|e| format!("Failed to write config line: {}", e))?;
        }
        tmp_file.flush().map_err(|e| e.to_string())?;
        tmp_file.sync_all().map_err(|e| e.to_string())?;
    }

    fs::rename(&tmp_path, &path)
        .map_err(|e| format!("Failed to atomically rename config file: {}", e))?;
    crate::log_notice!("CONFIG REWRITE executed with success.");

    // Directory fsync for crash-durability!
    if let Some(parent) = path.parent() {
        let dir_path = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if let Ok(dir_file) = fs::File::open(dir_path) {
            let _ = dir_file.sync_all();
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The shipped rudis.conf (with its maxmemory headroom guidance) parses
    /// to the documented limit and policy.
    #[test]
    fn test_shipped_rudis_conf_sets_maxmemory_and_policy() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("rudis.conf");
        let cfg = RudisConfig::load_file(&path).expect("rudis.conf parses");
        assert_eq!(cfg.maxmemory_bytes, Some(4 << 30));
        assert_eq!(cfg.maxmemory_policy, "allkeys-lru");
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(
            text.contains("not the process RSS"),
            "headroom guidance missing"
        );
    }

    #[test]
    fn test_parse_empty_and_comments() {
        let text = r#"
        # This is a sample comment
        # Another line

        "#;
        let cfg = RudisConfig::parse_str(text).unwrap();
        assert_eq!(cfg.port, 6379);
        assert_eq!(cfg.maxclients, 10000);
        assert!(!cfg.appendonly);
    }

    #[test]
    fn test_parse_aof_load_truncated() {
        assert!(RudisConfig::parse_str("").unwrap().aof_load_truncated);
        assert!(
            !RudisConfig::parse_str("aof-load-truncated no")
                .unwrap()
                .aof_load_truncated
        );
        assert!(
            RudisConfig::parse_str("aof-load-truncated YES")
                .unwrap()
                .aof_load_truncated
        );
        assert!(RudisConfig::parse_str("aof-load-truncated maybe").is_err());
    }

    #[test]
    fn test_parse_metrics_port_and_bind() {
        let c = RudisConfig::parse_str("").unwrap();
        assert_eq!(c.metrics_port, None);
        assert_eq!(c.metrics_bind.to_string(), "127.0.0.1");
        let c = RudisConfig::parse_str("metrics-port 9121\nmetrics-bind 0.0.0.0").unwrap();
        assert_eq!(c.metrics_port, Some(9121));
        assert_eq!(c.metrics_bind.to_string(), "0.0.0.0");
        assert!(RudisConfig::parse_str("metrics-port 70000").is_err());
        assert!(RudisConfig::parse_str("metrics-bind localhost:1").is_err());
    }

    #[test]
    fn test_parse_idle_poll_us() {
        assert_eq!(RudisConfig::parse_str("").unwrap().idle_poll_us, 50);
        assert_eq!(
            RudisConfig::parse_str("idle-poll-us 0")
                .unwrap()
                .idle_poll_us,
            0
        );
        assert_eq!(
            RudisConfig::parse_str("idle-poll-us 50")
                .unwrap()
                .idle_poll_us,
            50
        );
        assert!(RudisConfig::parse_str("idle-poll-us -1").is_err());
    }

    #[test]
    fn test_parse_cross_shard_spin() {
        assert_eq!(RudisConfig::parse_str("").unwrap().cross_shard_spin, 0);
        assert_eq!(
            RudisConfig::parse_str("cross-shard-spin 64")
                .unwrap()
                .cross_shard_spin,
            64
        );
        assert!(RudisConfig::parse_str("cross-shard-spin -1").is_err());
        assert!(RudisConfig::parse_str("cross-shard-spin lots").is_err());
    }

    #[test]
    fn test_parse_dual_channel_replication() {
        assert!(RudisConfig::parse_str("").unwrap().dual_channel_replication);
        assert!(
            RudisConfig::parse_str("dual-channel-replication-enabled yes")
                .unwrap()
                .dual_channel_replication
        );
        // Redis 8's name for it.
        assert!(
            RudisConfig::parse_str("repl-rdb-channel yes")
                .unwrap()
                .dual_channel_replication
        );
        assert!(RudisConfig::parse_str("dual-channel-replication-enabled 2").is_err());
        assert!(RudisConfig::parse_str("repl-rdb-channel 2").is_err());
    }

    #[test]
    fn test_parse_cross_shard_strict() {
        assert!(!RudisConfig::parse_str("").unwrap().cross_shard_strict);
        assert!(
            RudisConfig::parse_str("cross-shard-strict yes")
                .unwrap()
                .cross_shard_strict
        );
        assert!(RudisConfig::parse_str("cross-shard-strict maybe").is_err());
    }

    #[test]
    fn test_parse_enable_experimental_commands() {
        assert!(
            !RudisConfig::parse_str("")
                .unwrap()
                .enable_experimental_commands
        );
        assert!(
            RudisConfig::parse_str("enable-experimental-commands yes")
                .unwrap()
                .enable_experimental_commands
        );
        assert!(RudisConfig::parse_str("enable-experimental-commands maybe").is_err());
    }

    #[test]
    fn test_parse_appendonly_and_appendfsync() {
        let cfg = RudisConfig::parse_str("").unwrap();
        assert!(!cfg.appendonly);
        assert!(cfg.appendfsync_every_sec);
        let cfg = RudisConfig::parse_str("appendonly yes\nappendfsync no").unwrap();
        assert!(cfg.appendonly);
        assert!(!cfg.appendfsync_every_sec);
        let cfg = RudisConfig::parse_str("appendfsync EVERYSEC").unwrap();
        assert!(cfg.appendfsync_every_sec);
        let cfg = RudisConfig::parse_str("appendfsync always").unwrap();
        assert!(cfg.appendfsync_always && cfg.appendfsync_every_sec);
        assert!(
            !RudisConfig::parse_str("appendfsync everysec")
                .unwrap()
                .appendfsync_always
        );
        assert!(RudisConfig::parse_str("appendfsync sometimes").is_err());
        assert!(RudisConfig::parse_str("appendonly on").is_err());
    }

    #[test]
    fn test_validate_threads_bounds() {
        let mut cfg = RudisConfig::parse_str("").unwrap();
        assert!(cfg.validate_threads().is_ok()); // unset: the default applies
        for ok in [1, 64, 65, crate::shardset::MAX_SHARDS] {
            cfg.threads = Some(ok);
            assert!(cfg.validate_threads().is_ok(), "threads {ok}");
        }
        cfg.threads = Some(0);
        assert!(cfg.validate_threads().is_err());
        cfg.threads = Some(crate::shardset::MAX_SHARDS + 1);
        let err = cfg.validate_threads().unwrap_err();
        assert!(err.contains("at most 256 shards"), "{err}");
    }

    #[test]
    fn test_parse_standard_redis_conf_options() {
        let text = r#"
        port 7777
        bind 0.0.0.0
        threads 4
        maxclients 5000
        maxmemory 2gb
        maxmemory-policy allkeys-lru
        appendonly yes
        dir /tmp/rudis-data
        requirepass "secret_pwd_123"
        tls-port 7778
        tls-cert-file /etc/ssl/cert.pem
        tls-key-file /etc/ssl/key.pem
        tls-ca-cert-file /etc/ssl/ca.pem
        tls-auth-clients optional
        cluster-enabled yes
        tiered-offload-threshold 65
        tiered-upload-threshold 85
        save 900 1
        "#;
        let cfg = RudisConfig::parse_str(text).unwrap();
        assert_eq!(cfg.port, 7777);
        assert_eq!(cfg.bind, "0.0.0.0");
        assert_eq!(cfg.threads, Some(4));
        assert_eq!(cfg.maxclients, 5000);
        assert_eq!(cfg.maxmemory.as_deref(), Some("2gb"));
        assert_eq!(cfg.maxmemory_bytes, Some(2 * 1024 * 1024 * 1024));
        assert_eq!(cfg.maxmemory_policy, "allkeys-lru");
        assert!(cfg.appendonly);
        assert_eq!(cfg.dir, PathBuf::from("/tmp/rudis-data"));
        assert_eq!(cfg.requirepass.as_deref(), Some("secret_pwd_123"));
        assert_eq!(cfg.tls_port, Some(7778));
        assert_eq!(cfg.tls_cert_file, Some(PathBuf::from("/etc/ssl/cert.pem")));
        assert_eq!(cfg.tls_key_file, Some(PathBuf::from("/etc/ssl/key.pem")));
        assert_eq!(cfg.tls_ca_cert_file, Some(PathBuf::from("/etc/ssl/ca.pem")));
        assert_eq!(cfg.tls_auth_clients, crate::tls::TlsAuthClients::Optional);
        assert!(cfg.cluster_enabled);
        assert_eq!(cfg.tiered_offload_threshold, 65);
        assert_eq!(cfg.tiered_upload_threshold, 85);
        assert_eq!(cfg.save_points, vec![(900, 1)]);
    }

    #[test]
    fn test_parse_save_points_and_shutdown_rule() {
        // Redis's defaults until the file says otherwise.
        assert_eq!(
            RudisConfig::parse_str("").unwrap().save_points,
            DEFAULT_SAVE_POINTS.to_vec()
        );
        let cfg = RudisConfig::parse_str("save 3 4\n").unwrap();
        assert_eq!(cfg.save_points, vec![(3, 4)]);
        assert!(
            RudisConfig::parse_str("save \"\"\n")
                .unwrap()
                .save_points
                .is_empty()
        );
        let cfg = RudisConfig::parse_str("save 900 1\nsave 300 10 60 10000\n").unwrap();
        assert_eq!(cfg.save_points, vec![(900, 1), (300, 10), (60, 10000)]);
        let cfg = RudisConfig::parse_str("save 900 1\nsave \"\"\n").unwrap();
        assert!(cfg.save_points.is_empty());
        assert!(RudisConfig::parse_str("save 900\n").is_err());
        assert!(RudisConfig::parse_str("save 900 x\n").is_err());
        assert_eq!(parse_save_points("''").unwrap(), vec![]);

        set_save_points(1, vec![(1, 1)]);
        assert_eq!(save_points(1), vec![(1, 1)]);
        assert!(save_points(2).is_empty());

        assert_eq!(dbfilename(3), "dump.rdb");
        set_dbfilename(3, "cache.rdb").unwrap();
        assert_eq!(dbfilename(3), "cache.rdb");
        assert!(set_dbfilename(3, "../x.rdb").is_err());
        assert!(set_dbfilename(3, "").is_err());
        assert_eq!(dbfilename(3), "cache.rdb");

        assert!(should_save_on_shutdown(Some(true), false));
        assert!(!should_save_on_shutdown(Some(false), true));
        assert!(should_save_on_shutdown(None, true));
        assert!(!should_save_on_shutdown(None, false));
    }

    #[test]
    fn test_bind_default_and_validation() {
        assert_eq!(RudisConfig::default().bind, "* -::*");
        let cfg = RudisConfig::parse_str("bind 127.0.0.1 -::1\n").unwrap();
        assert_eq!(cfg.bind, "127.0.0.1 -::1");
        assert!(RudisConfig::parse_str("bind 999.1.1.1\n").is_err());
    }

    #[test]
    fn test_protected_mode_directive() {
        assert!(RudisConfig::default().protected_mode);
        assert!(
            !RudisConfig::parse_str("protected-mode no\n")
                .unwrap()
                .protected_mode
        );
        assert!(
            RudisConfig::parse_str("protected-mode yes\n")
                .unwrap()
                .protected_mode
        );
        assert!(RudisConfig::parse_str("protected-mode maybe\n").is_err());
    }

    #[test]
    fn test_unknown_and_unsupported_directives() {
        // Typos are fatal, like in Redis.
        let err = RudisConfig::parse_str("maxmemroy 1gb\n").unwrap_err();
        assert!(err.contains("Bad directive"), "{}", err);
        assert!(RudisConfig::parse_str("rename-command FLUSHALL \"\"\n").is_err());
        assert!(RudisConfig::parse_str("loadmodule /x.so\n").is_err());
        // Known Redis directives are kept, in order and with repeats, for
        // startup to apply or report; one pair of quotes is stripped.
        let cfg = RudisConfig::parse_str(
            "client-output-buffer-limit normal 0 0 0\n\
             client-output-buffer-limit pubsub 32mb 8mb 60\n\
             notify-keyspace-events \"\"\n\
             databases 16\n\
             search.timeout 5\n\
             user bob on >pw +@all\n",
        )
        .unwrap();
        let names: Vec<&str> = cfg
            .extra_directives
            .iter()
            .map(|(k, _)| k.as_str())
            .collect();
        assert_eq!(
            names,
            [
                "client-output-buffer-limit",
                "client-output-buffer-limit",
                "notify-keyspace-events",
                "databases",
                "search.timeout"
            ]
        );
        assert_eq!(cfg.extra_directives[1].1, "pubsub 32mb 8mb 60");
        assert_eq!(cfg.extra_directives[2].1, "");
        assert_eq!(
            cfg.users,
            vec![(
                "bob".to_string(),
                vec!["on".to_string(), ">pw".to_string(), "+@all".to_string()]
            )]
        );
    }

    #[test]
    fn test_include_directive() {
        let dir = std::env::temp_dir().join(format!("rudis-include-test-{}", std::process::id()));
        let _ = fs::create_dir_all(&dir);
        let inc = dir.join("inc.conf");
        fs::write(&inc, "maxclients 42\nslowlog-max-len 7\n").unwrap();
        let cfg = RudisConfig::parse_str(&format!(
            "maxclients 1\ninclude {}\nport 7001\n",
            inc.display()
        ))
        .unwrap();
        assert_eq!(cfg.maxclients, 42);
        assert_eq!(cfg.port, 7001);
        assert_eq!(
            cfg.extra_directives,
            vec![("slowlog-max-len".to_string(), "7".to_string())]
        );
        // Errors inside the included file and missing files are reported.
        fs::write(&inc, "port nope\n").unwrap();
        assert!(RudisConfig::parse_str(&format!("include {}\n", inc.display())).is_err());
        assert!(RudisConfig::parse_str("include /nonexistent/rudis.conf\n").is_err());
        // A self-include is cut off instead of recursing forever.
        fs::write(&inc, format!("include {}\n", inc.display())).unwrap();
        assert!(RudisConfig::parse_str(&format!("include {}\n", inc.display())).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_parse_invalid_number_error() {
        let text = "port not_a_number\n";
        assert!(RudisConfig::parse_str(text).is_err());
    }

    #[test]
    fn test_config_merge_cli() {
        let mut cfg = RudisConfig::default();
        assert_eq!(cfg.port, 6379);
        assert!(!cfg.appendonly);

        cfg.merge_cli(
            Some(8888),
            Some(2),
            Some(true),
            Some(PathBuf::from("/data/aof")),
            Some("1gb".to_string()),
            Some(75),
            Some(90),
            Some(8889),
            None,
            None,
            Some(true),
        );

        assert_eq!(cfg.port, 8888);
        assert_eq!(cfg.threads, Some(2));
        assert!(cfg.appendonly);
        assert_eq!(cfg.dir, PathBuf::from("/data/aof"));
        assert_eq!(cfg.maxmemory.as_deref(), Some("1gb"));
        assert_eq!(cfg.maxmemory_bytes, Some(1024 * 1024 * 1024));
        assert_eq!(cfg.tiered_offload_threshold, 75);
        assert_eq!(cfg.tiered_upload_threshold, 90);
        assert_eq!(cfg.tls_port, Some(8889));
        assert!(cfg.cluster_enabled);
    }

    /// Serializes the tests that set the process-wide `ACTIVE_CONFIG_FILE`.
    static ACTIVE_CONFIG_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

    #[test]
    fn test_rewrite_requires_a_config_file_and_resolves_it_absolutely() {
        let _guard = ACTIVE_CONFIG_LOCK.lock();
        let saved = ACTIVE_CONFIG_FILE.write().take();

        let err = rewrite_config_file(9999).unwrap_err();
        assert_eq!(err, "The server is running without a config file");
        assert!(ACTIVE_CONFIG_FILE.read().is_none());

        set_active_config_file(Path::new("conf/rudis.conf")).unwrap();
        let active = ACTIVE_CONFIG_FILE.read().clone().unwrap();
        assert!(active.is_absolute(), "{active:?}");
        assert_eq!(
            active,
            std::env::current_dir().unwrap().join("conf/rudis.conf")
        );

        *ACTIVE_CONFIG_FILE.write() = saved;
    }

    #[test]
    fn test_rewrite_config_file_atomic_and_durable() {
        let _guard = ACTIVE_CONFIG_LOCK.lock();
        let temp_dir = std::env::temp_dir().join(format!("rudis-cfg-test-{}", std::process::id()));
        let _ = fs::create_dir_all(&temp_dir);
        let cfg_path = temp_dir.join("test_rudis.conf");

        // Initial config file
        fs::write(
            &cfg_path,
            "# Sample config\nport 6379\nmaxclients 1000\n# Custom comment\n",
        )
        .unwrap();

        *ACTIVE_CONFIG_FILE.write() = Some(cfg_path.clone());

        // Rewrite with port 9999
        let res = rewrite_config_file(9999);
        assert!(res.is_ok());

        // Verify content
        let content = fs::read_to_string(&cfg_path).unwrap();
        assert!(content.contains("port 9999"));
        assert!(content.contains("# Custom comment"));
        assert!(content.contains("slowlog-log-slower-than"));
        assert!(content.contains("client-output-buffer-limit"));

        let _ = fs::remove_file(&cfg_path);
        let _ = fs::remove_dir_all(&temp_dir);
    }

    /// Cluster announce settings changed at runtime survive CONFIG REWRITE,
    /// and an emptied one replaces its old line.
    #[test]
    fn test_rewrite_config_file_keeps_cluster_announce_settings() {
        let _guard = ACTIVE_CONFIG_LOCK.lock();
        let port = 9871;
        let temp_dir =
            std::env::temp_dir().join(format!("rudis-cfg-cluster-{}", std::process::id()));
        let _ = fs::create_dir_all(&temp_dir);
        let cfg_path = temp_dir.join("cluster.conf");
        fs::write(&cfg_path, "cluster-announce-ip 10.0.0.9\n").unwrap();
        *ACTIVE_CONFIG_FILE.write() = Some(cfg_path.clone());
        let hub = crate::cluster::get_cluster_hub(port);
        hub.cluster_enabled.store(true, Ordering::Relaxed);
        *hub.announce_hostname.write() = "node-1.example.com".to_string();
        *hub.announce_ip.write() = None;
        hub.require_full_coverage.store(false, Ordering::Relaxed);

        rewrite_config_file(port).unwrap();
        let content = fs::read_to_string(&cfg_path).unwrap();
        assert!(content.contains("cluster-announce-hostname node-1.example.com"));
        assert!(content.contains("cluster-announce-ip \"\""), "{content}");
        assert!(!content.contains("10.0.0.9"));
        assert!(content.contains("cluster-require-full-coverage no"));
        assert!(content.contains("cluster-announce-human-nodename \"\""));
        assert!(content.contains("cluster-preferred-endpoint-type ip"));
        assert_eq!(unquote("\"\""), "");

        let _ = fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn test_dockerfile_copies_path_dependencies_and_has_healthcheck() {
        let cargo_toml = fs::read_to_string("Cargo.toml").unwrap();
        let dockerfile = fs::read_to_string("Dockerfile").unwrap();
        let build_idx = dockerfile
            .find("cargo build")
            .expect("Dockerfile should run cargo build");
        let before_build = &dockerfile[..build_idx];

        for line in cargo_toml.lines() {
            if let Some(idx) = line.find("path = \"") {
                let rest = &line[idx + "path = \"".len()..];
                if let Some(end) = rest.find('"') {
                    let dep_path = &rest[..end];
                    let top_dir = dep_path.split('/').next().unwrap_or(dep_path);
                    assert!(
                        before_build.contains(&format!("COPY {top_dir} "))
                            || before_build.contains(&format!("COPY {dep_path} ")),
                        "Dockerfile must COPY local path dependency '{dep_path}' before cargo build"
                    );
                }
            }
        }
        assert!(
            dockerfile.contains("HEALTHCHECK"),
            "Dockerfile must define a HEALTHCHECK instruction"
        );
        let service = fs::read_to_string("rudis.service").unwrap();
        assert!(service.contains("Type=notify"));
        assert!(service.contains("TimeoutStopSec=300s"));
        // READY=1 waits for the dataset load: no start timeout may cut it.
        assert!(service.contains("\nTimeoutStartSec=infinity\n"));
        // docs/reference.md shows the unit as shipped.
        let reference = fs::read_to_string("docs/reference.md").unwrap();
        assert!(
            reference.contains(&format!("```ini\n{service}```")),
            "docs/reference.md's copy of rudis.service differs from the file"
        );
        assert!(Path::new("LICENSE").exists());
        assert_eq!(
            validate_maxmemory_policy("ALLKEYS-LFU").unwrap(),
            "allkeys-lfu"
        );
        assert!(validate_maxmemory_policy("bogus-policy").is_err());
        assert!(RudisConfig::parse_str("maxmemory-policy bogus").is_err());
        let quoted =
            RudisConfig::parse_str("maxmemory '700mb'\nmaxmemory-policy 'volatile-lru'").unwrap();
        assert_eq!(quoted.maxmemory_policy, "volatile-lru");
        assert_eq!(quoted.maxmemory_bytes, Some(700 * 1024 * 1024));
    }

    #[test]
    fn test_docs_truthfulness_and_no_stale_contradictions() {
        let readme = fs::read_to_string("README.md").unwrap();
        let reference = fs::read_to_string("docs/reference.md").unwrap();
        assert!(reference.contains("Type=notify"));
        assert!(readme.contains("MIT License"));
        let experimental = fs::read_to_string("docs/experimental.md").unwrap();
        assert!(experimental.contains("EXT_TYPE_LLM_QUOTA"));
        assert!(!readme.contains("save is not currently acted on"));
        assert!(!readme.contains("does not currently include a `LICENSE` file"));

        let diffs = fs::read_to_string("docs/differences.md").unwrap();
        assert!(diffs.contains("proto-max-bulk-len"));
        assert!(diffs.contains("client-query-buffer-limit"));
        assert!(!diffs.contains("No maximum bulk-string/array length is currently enforced"));

        let repl = fs::read_to_string("docs/replication.md").unwrap();
        assert!(repl.contains("masterauth"));
        assert!(repl.contains("repl-backlog-size"));
        assert!(repl.contains("master_last_io_seconds_ago"));
        assert!(!repl.contains("no `masterauth`-equivalent"));

        let rdbsave = fs::read_to_string("docs/rdbsave.md").unwrap();
        assert!(rdbsave.contains("EXT_TYPE_SEARCH_INDEX"));
        assert!(rdbsave.contains("EXT_TYPE_LLM_QUOTA"));
        assert!(rdbsave.contains("dbfilename"));
        assert!(!rdbsave.contains("There is no `dbfilename` directive"));

        let arch = fs::read_to_string("docs/architecture.md").unwrap();
        assert!(arch.contains("RudisEntry (56 Bytes Total"));
        assert!(arch.contains("CompactKey (16 Bytes)"));
    }
}
