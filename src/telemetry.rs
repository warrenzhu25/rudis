use parking_lot::Mutex;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

static TELEMETRY_INITIALIZED: AtomicBool = AtomicBool::new(false);

/// Initializes `tracing`: events go through the Redis-format server log
/// (`crate::log`), filtered by `loglevel`. `RUST_LOG`, when set, filters
/// them further by target.
pub fn init_telemetry() {
    if !TELEMETRY_INITIALIZED.swap(true, Ordering::SeqCst) {
        let env_filter = EnvFilter::try_from_default_env().ok();

        let _ = tracing_subscriber::registry()
            .with(env_filter)
            .with(crate::log::RedisLogLayer)
            .try_init();
    }
}

/// Formats Prometheus openmetrics format for server statistics
pub fn format_prometheus_metrics(port: u16, total_used_memory: usize) -> String {
    let stats = crate::tiering::get_tier_stats(port);
    let max_mem = crate::tiering::get_max_memory(port);
    let expired = crate::table::get_expired_keys();
    let evicted = crate::table::get_evicted_keys();
    let active_clients = crate::connection::connected_clients(port);
    let max_clients = crate::connection::get_max_clients();
    let isolated_panics = crate::connection::get_isolated_panics();

    format!(
        "# HELP rudis_connected_clients Current active client connections\n\
         # TYPE rudis_connected_clients gauge\n\
         rudis_connected_clients {}\n\
         # HELP rudis_max_clients Configured max client connections\n\
         # TYPE rudis_max_clients gauge\n\
         rudis_max_clients {}\n\
         # HELP rudis_isolated_panics_total Total count of panics caught and isolated\n\
         # TYPE rudis_isolated_panics_total counter\n\
         rudis_isolated_panics_total {}\n\
         # HELP rudis_used_memory_bytes Total RAM memory in bytes used by keyspace\n\
         # TYPE rudis_used_memory_bytes gauge\n\
         rudis_used_memory_bytes {}\n\
         # HELP rudis_max_memory_bytes Configured maximum memory limit in bytes\n\
         # TYPE rudis_max_memory_bytes gauge\n\
         rudis_max_memory_bytes {}\n\
         # HELP rudis_expired_keys_total Total number of key expiration events\n\
         # TYPE rudis_expired_keys_total counter\n\
         rudis_expired_keys_total {}\n\
         # HELP rudis_evicted_keys_total Total number of keys evicted due to maxmemory limit\n\
         # TYPE rudis_evicted_keys_total counter\n\
         rudis_evicted_keys_total {}\n\
         # HELP rudis_tiered_keys Current number of keys stored on NVMe disk\n\
         # TYPE rudis_tiered_keys gauge\n\
         rudis_tiered_keys {}\n\
         # HELP rudis_ram_hits_total Number of keyspace read hits in RAM\n\
         # TYPE rudis_ram_hits_total counter\n\
         rudis_ram_hits_total {}\n\
         # HELP rudis_ram_misses_total Number of keyspace read misses in RAM needing disk fetch\n\
         # TYPE rudis_ram_misses_total counter\n\
         rudis_ram_misses_total {}\n",
        active_clients,
        max_clients,
        isolated_panics,
        total_used_memory,
        max_mem,
        expired,
        evicted,
        stats.tiered_keys.load(Ordering::Relaxed),
        stats.ram_hits.load(Ordering::Relaxed),
        stats.ram_misses.load(Ordering::Relaxed),
    ) + &format_server_stats()
        + &crate::autotune::prometheus_metrics_snapshot()
}

/// The INFO `# Stats` counters as Prometheus counters.
fn format_server_stats() -> String {
    use crate::server_stats::{Stat, total};
    let counters = [
        ("commands_processed", "Commands processed", Stat::Commands),
        (
            "connections_received",
            "Client connections accepted",
            Stat::ConnectionsReceived,
        ),
        (
            "rejected_connections",
            "Client connections rejected because of maxclients",
            Stat::RejectedConnections,
        ),
        (
            "net_input_bytes",
            "Bytes read from clients",
            Stat::NetInputBytes,
        ),
        (
            "net_output_bytes",
            "Bytes written to clients",
            Stat::NetOutputBytes,
        ),
        (
            "keyspace_hits",
            "Key lookups that found the key",
            Stat::KeyspaceHits,
        ),
        (
            "keyspace_misses",
            "Key lookups that did not find the key",
            Stat::KeyspaceMisses,
        ),
        (
            "client_output_buffer_limit_disconnections",
            "Clients disconnected for exceeding their output buffer limit",
            Stat::ClientOutputBufferLimitDisconnections,
        ),
        (
            "client_query_buffer_limit_disconnections",
            "Clients disconnected for exceeding client-query-buffer-limit",
            Stat::ClientQueryBufferLimitDisconnections,
        ),
    ];
    let mut out = String::new();
    for (name, help, stat) in counters {
        out += &format!(
            "# HELP rudis_{name}_total {help}\n\
             # TYPE rudis_{name}_total counter\n\
             rudis_{name}_total {}\n",
            total(stat)
        );
    }
    out += &format!(
        "# HELP rudis_cached_scripts Number of Lua scripts currently in SCRIPT_CACHE\n\
         # TYPE rudis_cached_scripts gauge\n\
         rudis_cached_scripts {}\n\
         # HELP kafka_server_brokertopicmetrics_messagesin_total Kafka RecordBatch v2 batches produced\n\
         # TYPE kafka_server_brokertopicmetrics_messagesin_total counter\n\
         kafka_server_brokertopicmetrics_messagesin_total {}\n\
         # HELP kafka_server_brokertopicmetrics_fetch_requests_total Kafka Fetch requests served\n\
         # TYPE kafka_server_brokertopicmetrics_fetch_requests_total counter\n\
         kafka_server_brokertopicmetrics_fetch_requests_total {}\n\
         # HELP kafka_server_idempotent_deduplicated_batches_total Duplicate Kafka Produce retries deduplicated\n\
         # TYPE kafka_server_idempotent_deduplicated_batches_total counter\n\
         kafka_server_idempotent_deduplicated_batches_total {}\n\
         # HELP kafka_server_replication_acks_all_timeouts_total Kafka acks=-1 replication wait timeouts\n\
         # TYPE kafka_server_replication_acks_all_timeouts_total counter\n\
         kafka_server_replication_acks_all_timeouts_total {}\n\
         # HELP prometheus_tsdb_head_samples_appended_total Time-series samples appended\n\
         # TYPE prometheus_tsdb_head_samples_appended_total counter\n\
         prometheus_tsdb_head_samples_appended_total {}\n\
         # HELP prometheus_tsdb_head_chunks_created_total Gorilla compressed chunks sealed\n\
         # TYPE prometheus_tsdb_head_chunks_created_total counter\n\
         prometheus_tsdb_head_chunks_created_total {}\n\
         # HELP prometheus_tsdb_s3_cold_reads_total Gorilla chunks fetched from S3 cold storage\n\
         # TYPE prometheus_tsdb_s3_cold_reads_total counter\n\
         prometheus_tsdb_s3_cold_reads_total {}\n\
         # HELP otelcol_receiver_accepted_spans_total OpenTelemetry trace spans ingested\n\
         # TYPE otelcol_receiver_accepted_spans_total counter\n\
         otelcol_receiver_accepted_spans_total {}\n\
         # HELP otelcol_receiver_accepted_log_records_total Observability log records ingested\n\
         # TYPE otelcol_receiver_accepted_log_records_total counter\n\
         otelcol_receiver_accepted_log_records_total {}\n\
         # HELP rudis_observability_correlate_queries_total Unified 3-in-1 correlate queries served\n\
         # TYPE rudis_observability_correlate_queries_total counter\n\
         rudis_observability_correlate_queries_total {}\n\
         # HELP otelcol_processor_evicted_traces_total Observability traces evicted from hot RAM by TTL or capacity\n\
         # TYPE otelcol_processor_evicted_traces_total counter\n\
         otelcol_processor_evicted_traces_total {}\n\
         # HELP otelcol_processor_evicted_log_records_total Observability log records evicted from hot RAM by TTL or capacity\n\
         # TYPE otelcol_processor_evicted_log_records_total counter\n\
         otelcol_processor_evicted_log_records_total {}\n\
         # HELP otelcol_exporter_s3_archived_traces_total Evicted observability trace bundles archived to S3\n\
         # TYPE otelcol_exporter_s3_archived_traces_total counter\n\
         otelcol_exporter_s3_archived_traces_total {}\n\
         # HELP otelcol_exporter_s3_cold_reads_total Cold observability trace bundles fetched from S3\n\
         # TYPE otelcol_exporter_s3_cold_reads_total counter\n\
         otelcol_exporter_s3_cold_reads_total {}\n",
        crate::scripting::cached_scripts_count(),
        crate::kafka::log::KAFKA_PRODUCE_BATCHES_TOTAL.load(Ordering::Relaxed),
        crate::kafka::log::KAFKA_FETCH_REQUESTS_TOTAL.load(Ordering::Relaxed),
        crate::kafka::log::KAFKA_IDEMPOTENT_DEDUPS_TOTAL.load(Ordering::Relaxed),
        crate::kafka::log::KAFKA_REPLICATION_TIMEOUTS_TOTAL.load(Ordering::Relaxed),
        crate::timeseries::TS_SAMPLES_INGESTED_TOTAL.load(Ordering::Relaxed),
        crate::timeseries::TS_CHUNKS_SEALED_TOTAL.load(Ordering::Relaxed),
        crate::timeseries::TS_S3_COLD_READS_TOTAL.load(Ordering::Relaxed),
        crate::observability::OBS_SPANS_INGESTED_TOTAL.load(Ordering::Relaxed),
        crate::observability::OBS_LOGS_INGESTED_TOTAL.load(Ordering::Relaxed),
        crate::observability::OBS_CORRELATE_QUERIES_TOTAL.load(Ordering::Relaxed),
        crate::observability::OBS_EVICTED_TRACES_TOTAL.load(Ordering::Relaxed),
        crate::observability::OBS_EVICTED_LOGS_TOTAL.load(Ordering::Relaxed),
        crate::observability::OBS_S3_ARCHIVED_TRACES_TOTAL.load(Ordering::Relaxed),
        crate::observability::OBS_S3_COLD_READS_TOTAL.load(Ordering::Relaxed),
    );
    out
}

/// Escapes a Prometheus label value.
fn label(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Per-command calls, time, failures and latency histograms (from the
/// same data as INFO commandstats / LATENCY HISTOGRAM), error counts by
/// prefix, and persistence and replication state.
pub fn format_server_state_metrics(router: &crate::router::Router) -> String {
    use crate::connection::{CMD_STATS, ERROR_STATS, FAILED_CMD_STATS, REJECTED_CMD_STATS};
    let mut out = String::new();

    let stats: Vec<(String, crate::connection::CmdStat)> = {
        let map = CMD_STATS.read();
        let mut v: Vec<_> = map.iter().map(|(k, s)| (k.clone(), *s)).collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    };
    out += "# HELP rudis_command_calls_total Calls per command\n# TYPE rudis_command_calls_total counter\n";
    for (cmd, s) in &stats {
        out += &format!(
            "rudis_command_calls_total{{cmd=\"{}\"}} {}\n",
            label(cmd),
            s.calls
        );
    }
    out += "# HELP rudis_command_duration_seconds_total Time spent executing each command\n# TYPE rudis_command_duration_seconds_total counter\n";
    for (cmd, s) in &stats {
        out += &format!(
            "rudis_command_duration_seconds_total{{cmd=\"{}\"}} {:.9}\n",
            label(cmd),
            s.nanos as f64 / 1e9
        );
    }
    for (name, help, map) in [
        ("failed", "Calls that returned an error", &FAILED_CMD_STATS),
        (
            "rejected",
            "Calls rejected before execution",
            &REJECTED_CMD_STATS,
        ),
    ] {
        out += &format!(
            "# HELP rudis_command_{name}_total {help}\n# TYPE rudis_command_{name}_total counter\n"
        );
        let map = map.read();
        let mut v: Vec<_> = map.iter().collect();
        v.sort();
        for (cmd, n) in v {
            out += &format!(
                "rudis_command_{name}_total{{cmd=\"{}\"}} {}\n",
                label(cmd),
                n
            );
        }
    }
    // Histogram buckets are powers of two microseconds (1 us .. ~16.8 s).
    out += "# HELP rudis_command_latency_seconds Command execution latency\n# TYPE rudis_command_latency_seconds histogram\n";
    for (cmd, s) in &stats {
        let c = label(cmd);
        let mut cum = 0u64;
        for i in 0..=24 {
            cum += s.hist[i];
            out += &format!(
                "rudis_command_latency_seconds_bucket{{cmd=\"{c}\",le=\"{}\"}} {cum}\n",
                (1u64 << i) as f64 / 1e6
            );
        }
        out += &format!(
            "rudis_command_latency_seconds_bucket{{cmd=\"{c}\",le=\"+Inf\"}} {}\n\
             rudis_command_latency_seconds_sum{{cmd=\"{c}\"}} {:.9}\n\
             rudis_command_latency_seconds_count{{cmd=\"{c}\"}} {}\n",
            s.calls,
            s.nanos as f64 / 1e9,
            s.calls
        );
    }
    out += "# HELP rudis_errors_total Error replies by error prefix\n# TYPE rudis_errors_total counter\n";
    {
        let map = ERROR_STATS.read();
        let mut v: Vec<_> = map.iter().collect();
        v.sort();
        for (prefix, n) in v {
            out += &format!("rudis_errors_total{{prefix=\"{}\"}} {}\n", label(prefix), n);
        }
    }

    let snap = crate::snapshot::state(router.base_port);
    let aof_rw = crate::snapshot::aof_rewrite_state(router.base_port);
    for (name, help, v) in [
        (
            "rdb_changes_since_last_save",
            "Writes since the last successful save",
            snap.changes_since_last_save(),
        ),
        (
            "rdb_last_save_timestamp_seconds",
            "Unix time of the last successful save",
            snap.last_save_unix(),
        ),
        (
            "rdb_bgsave_in_progress",
            "1 while a save runs",
            u64::from(snap.in_progress()),
        ),
        (
            "rdb_last_bgsave_ok",
            "1 if the last save succeeded",
            u64::from(snap.last_save_ok()),
        ),
        (
            "aof_enabled",
            "1 if AOF is on",
            u64::from(router.aof().is_some()),
        ),
        (
            "aof_rewrite_in_progress",
            "1 while an AOF rewrite runs",
            u64::from(aof_rw.in_progress()),
        ),
        (
            "aof_last_rewrite_ok",
            "1 if the last AOF rewrite succeeded",
            u64::from(aof_rw.last_ok()),
        ),
        (
            "aof_last_write_ok",
            "1 unless AOF writes are failing (e.g. disk full; writes then get -MISCONF)",
            u64::from(crate::aof::aof_write_misconf(router.port).is_none()),
        ),
        (
            "loading",
            "1 while loading data at startup or from a master",
            u64::from(crate::replication::is_loading(router.base_port)),
        ),
    ] {
        out +=
            &format!("# HELP rudis_{name} {help}\n# TYPE rudis_{name} gauge\nrudis_{name} {v}\n");
    }

    // INFO replication fields that are plain numbers become gauges; the
    // role becomes a labelled 1.
    let repl = crate::replication::get_replication_hub(router.base_port).format_info_replication();
    for line in repl.lines() {
        let Some((k, v)) = line.trim_end().split_once(':') else {
            continue;
        };
        if k == "role" {
            out += &format!(
                "# HELP rudis_replication_role Replication role\n# TYPE rudis_replication_role gauge\nrudis_replication_role{{role=\"{}\"}} 1\n",
                label(v)
            );
        } else if !k.is_empty()
            && k.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            && let Ok(n) = v.parse::<i64>()
        {
            out += &format!(
                "# HELP rudis_replication_{k} INFO replication {k}\n# TYPE rudis_replication_{k} gauge\nrudis_replication_{k} {n}\n"
            );
        }
    }
    out
}

/// The process's resident set size in bytes (`/proc/self/statm`), which
/// `maxmemory` doesn't bound: allocator fragmentation and buffers sit on top
/// of `used_memory`.
pub fn process_rss_bytes() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: sysconf takes no pointers and only reads a system setting.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    (page > 0).then(|| pages * page as u64)
}

/// Per-shard and process-level gauges: each shard's keys (`shard_keys`)
/// and used memory (`shard_used`), indexed by shard id; the process RSS;
/// and mailbox overflows. In a thread-per-core server one hot or
/// oversized shard limits the whole node, which server totals hide.
pub fn format_shard_metrics(
    shard_keys: &[usize],
    shard_used: &[usize],
    rss: Option<u64>,
    mailbox_overflows: u64,
) -> String {
    let mut out = String::from(
        "# HELP rudis_shard_keys Keys held by each shard (current DB)\n# TYPE rudis_shard_keys gauge\n",
    );
    for (shard, n) in shard_keys.iter().enumerate() {
        out += &format!("rudis_shard_keys{{shard=\"{shard}\"}} {n}\n");
    }
    out += "# HELP rudis_shard_used_memory_bytes Memory used by each shard\n# TYPE rudis_shard_used_memory_bytes gauge\n";
    for (shard, n) in shard_used.iter().enumerate() {
        out += &format!("rudis_shard_used_memory_bytes{{shard=\"{shard}\"}} {n}\n");
    }
    if let Some(rss) = rss {
        out += &format!(
            "# HELP rudis_process_resident_memory_bytes Resident set size of the process\n# TYPE rudis_process_resident_memory_bytes gauge\nrudis_process_resident_memory_bytes {rss}\n"
        );
    }
    out += &format!(
        "# HELP rudis_mailbox_overflows_total Cross-shard messages that found the target's ring full\n# TYPE rudis_mailbox_overflows_total counter\nrudis_mailbox_overflows_total {mailbox_overflows}\n"
    );
    out
}

/// `--metrics-port` listeners, bound at startup so a bad address fails
/// fast, then served by shard 0. Keyed by the server's base port.
static METRICS_LISTENERS: Mutex<Option<HashMap<u16, std::net::TcpListener>>> = Mutex::new(None);

/// How long a scraper may take to send its request.
const METRICS_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Largest request head accepted on the metrics port.
const METRICS_MAX_REQUEST: usize = 8192;

/// Binds the HTTP metrics listener for the server on `port`.
pub fn bind_metrics_listener(port: u16, addr: SocketAddr) -> std::io::Result<SocketAddr> {
    let listener = std::net::TcpListener::bind(addr)?;
    listener.set_nonblocking(true)?;
    let local = listener.local_addr()?;
    METRICS_LISTENERS
        .lock()
        .get_or_insert_with(HashMap::new)
        .insert(port, listener);
    Ok(local)
}

/// Takes the listener bound by [`bind_metrics_listener`], if any.
pub fn take_metrics_listener(port: u16) -> Option<std::net::TcpListener> {
    METRICS_LISTENERS.lock().as_mut()?.remove(&port)
}

/// Probe state passed to [`metrics_http_response_with_state`].
#[derive(Debug, Clone, Copy)]
pub struct ProbeState {
    pub ready: bool,
    pub is_master: bool,
}

/// The HTTP response for a request head: `GET /metrics` (Prometheus text),
/// `GET /healthz` (liveness), `GET /readyz` (readiness, 200 or 503),
/// `GET /readyz/master` (200 only when ready and active master),
/// `GET /readyz/replica` (200 only when ready and replica), 404 for other
/// paths, 405 for other methods. `metrics` is only called for `/metrics`.
pub fn metrics_http_response(request: &[u8], metrics: impl FnOnce() -> String) -> Vec<u8> {
    metrics_http_response_with_state(
        request,
        ProbeState {
            ready: true,
            is_master: true,
        },
        metrics,
    )
}

pub fn metrics_http_response_with_ready(
    request: &[u8],
    is_ready: bool,
    metrics: impl FnOnce() -> String,
) -> Vec<u8> {
    metrics_http_response_with_state(
        request,
        ProbeState {
            ready: is_ready,
            is_master: true,
        },
        metrics,
    )
}

pub fn metrics_http_response_with_state(
    request: &[u8],
    state: ProbeState,
    metrics: impl FnOnce() -> String,
) -> Vec<u8> {
    let line = request.split(|&b| b == b'\r' || b == b'\n').next();
    let mut parts = line.unwrap_or_default().split(|&b| b == b' ');
    let (method, path) = (parts.next(), parts.next());
    let path = path.map(|p| p.split(|&b| b == b'?').next().unwrap_or_default());
    let (status, content_type, body) = match (method, path) {
        (Some(b"GET"), Some(b"/metrics")) => (
            "200 OK",
            "text/plain; version=0.0.4; charset=utf-8",
            metrics(),
        ),
        (Some(b"GET"), Some(b"/healthz")) => ("200 OK", "text/plain", "ok\n".to_string()),
        (Some(b"GET"), Some(b"/readyz")) => {
            if state.ready {
                ("200 OK", "text/plain", "ready\n".to_string())
            } else {
                (
                    "503 Service Unavailable",
                    "text/plain",
                    "not ready\n".to_string(),
                )
            }
        }
        (Some(b"GET"), Some(b"/readyz/master")) => {
            if state.ready && state.is_master {
                ("200 OK", "text/plain", "master\n".to_string())
            } else {
                (
                    "503 Service Unavailable",
                    "text/plain",
                    "not master\n".to_string(),
                )
            }
        }
        (Some(b"GET"), Some(b"/readyz/replica")) => {
            if state.ready && !state.is_master {
                ("200 OK", "text/plain", "replica\n".to_string())
            } else {
                (
                    "503 Service Unavailable",
                    "text/plain",
                    "not replica\n".to_string(),
                )
            }
        }
        (Some(b"GET"), _) => ("404 Not Found", "text/plain", "not found\n".to_string()),
        _ => (
            "405 Method Not Allowed",
            "text/plain",
            "method not allowed\n".to_string(),
        ),
    };
    let mut out = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body.as_bytes());
    out
}

/// Cap on concurrent HTTP requests handled on the metrics/health port so a
/// scrape flood cannot overwhelm shard 0.
const METRICS_MAX_CONCURRENT: usize = 64;

/// Serves `GET /metrics`, `GET /healthz`, and `GET /readyz` on `listener`
/// until the shard stops. Runs on shard 0; `/healthz` and `/readyz` perform
/// zero cross-shard fan-out.
pub async fn serve_metrics(router: Rc<crate::router::Router>, listener: monoio::net::TcpListener) {
    let in_flight = Rc::new(std::cell::Cell::new(0usize));
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            // e.g. out of file descriptors: back off instead of spinning.
            monoio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        if in_flight.get() >= METRICS_MAX_CONCURRENT {
            monoio::spawn(async move {
                use monoio::io::AsyncWriteRentExt;
                let _ = monoio::time::timeout(
                    Duration::from_secs(1),
                    stream.write_all(
                        b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: 5\r\nConnection: close\r\n\r\nbusy\n"
                            .to_vec(),
                    ),
                )
                .await;
            });
            continue;
        }
        in_flight.set(in_flight.get() + 1);
        let router = router.clone();
        let counter = in_flight.clone();
        monoio::spawn(async move {
            struct Guard(Rc<std::cell::Cell<usize>>);
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.0.set(self.0.get().saturating_sub(1));
                }
            }
            let _g = Guard(counter);
            let _ =
                monoio::time::timeout(METRICS_REQUEST_TIMEOUT, serve_metrics_conn(&router, stream))
                    .await;
        });
    }
}

async fn serve_metrics_conn(router: &crate::router::Router, mut stream: monoio::net::TcpStream) {
    use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
    let mut request = Vec::new();
    let mut buf = vec![0u8; 4096];
    let mut header_end = None;
    while header_end.is_none() {
        let (res, b) = stream.read(buf).await;
        buf = b;
        match res {
            Ok(0) | Err(_) => return,
            Ok(n) => request.extend_from_slice(&buf[..n]),
        }
        if let Some(pos) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = Some(pos + 4);
            break;
        }
        if request.len() > METRICS_MAX_REQUEST {
            return;
        }
    }
    let hdr_end = header_end.unwrap();
    let headers_str = String::from_utf8_lossy(&request[..hdr_end]).to_string();
    let first_line = headers_str.lines().next().unwrap_or("");
    let mut line_parts = first_line.split_whitespace();
    let method = line_parts.next().unwrap_or("");
    let path_and_query = line_parts.next().unwrap_or("");
    let path_only = path_and_query.split('?').next().unwrap_or("");

    // Check if this is an Upstash-compatible Serverless HTTP REST request (`POST /` or `POST /pipeline`).
    if matches!((method, path_only), ("POST", "/") | ("POST", "/pipeline")) {
        const MAX_REST_BODY: usize = 16 * 1024 * 1024;
        let is_chunked = headers_str.lines().any(|l| {
            l.split_once(':').is_some_and(|(k, v)| {
                k.trim().eq_ignore_ascii_case("transfer-encoding")
                    && v.to_ascii_lowercase().contains("chunked")
            })
        });
        let body = if is_chunked {
            let mut raw = request[hdr_end..].to_vec();
            let mut decoded = Vec::new();
            let mut cursor = 0usize;
            loop {
                let line_end = loop {
                    if let Some(pos) = raw[cursor..].windows(2).position(|w| w == b"\r\n") {
                        break cursor + pos;
                    }
                    let (res, b) = stream.read(buf).await;
                    buf = b;
                    match res {
                        Ok(0) | Err(_) => return,
                        Ok(n) => raw.extend_from_slice(&buf[..n]),
                    }
                    if raw.len() > MAX_REST_BODY + 65_536 {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                    .to_vec(),
                            )
                            .await;
                        return;
                    }
                };
                let size_str = std::str::from_utf8(&raw[cursor..line_end])
                    .unwrap_or("")
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim();
                let Ok(chunk_len) = usize::from_str_radix(size_str, 16) else {
                    return;
                };
                cursor = line_end + 2;
                if chunk_len == 0 {
                    break;
                }
                if decoded.len().saturating_add(chunk_len) > MAX_REST_BODY {
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                .to_vec(),
                        )
                        .await;
                    return;
                }
                let needed = cursor + chunk_len + 2;
                while raw.len() < needed {
                    let (res, b) = stream.read(buf).await;
                    buf = b;
                    match res {
                        Ok(0) | Err(_) => return,
                        Ok(n) => raw.extend_from_slice(&buf[..n]),
                    }
                }
                decoded.extend_from_slice(&raw[cursor..cursor + chunk_len]);
                cursor += chunk_len + 2;
            }
            decoded
        } else {
            let content_len: usize = headers_str
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    if k.trim().eq_ignore_ascii_case("content-length") {
                        v.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            if content_len > MAX_REST_BODY {
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_vec(),
                    )
                    .await;
                return;
            }
            let mut body = request[hdr_end..].to_vec();
            while body.len() < content_len {
                let (res, b) = stream.read(buf).await;
                buf = b;
                match res {
                    Ok(0) | Err(_) => return,
                    Ok(n) => body.extend_from_slice(&buf[..n]),
                }
            }
            body.truncate(content_len);
            body
        };

        let resp = crate::serverless::handle_http_rest_async(
            router.base_port,
            path_only,
            &headers_str,
            &body,
        )
        .await;
        let _ = stream.write_all(resp).await;
        return;
    }

    // Check if this is a TSDB or Unified Observability HTTP API request
    // (Prometheus / InfluxDB / OTLP Metrics+Logs+Traces / Loki / Tempo / Correlate).

    #[cfg(feature = "mcp")]
    if (method, path_only) == ("POST", "/mcp") {
        const MAX_MCP_BODY: usize = 1024 * 1024;
        let is_chunked = headers_str.lines().any(|l| {
            l.split_once(':').is_some_and(|(k, v)| {
                k.trim().eq_ignore_ascii_case("transfer-encoding")
                    && v.to_ascii_lowercase().contains("chunked")
            })
        });
        let body = if is_chunked {
            let mut raw = request[hdr_end..].to_vec();
            let mut decoded = Vec::new();
            let mut cursor = 0usize;
            loop {
                let line_end = loop {
                    if let Some(pos) = raw[cursor..].windows(2).position(|w| w == b"\r\n") {
                        break cursor + pos;
                    }
                    let (res, b) = stream.read(buf).await;
                    buf = b;
                    match res {
                        Ok(0) | Err(_) => return,
                        Ok(n) => raw.extend_from_slice(&buf[..n]),
                    }
                    if raw.len() > MAX_MCP_BODY + 65_536 {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                    .to_vec(),
                            )
                            .await;
                        return;
                    }
                };
                let size_str = std::str::from_utf8(&raw[cursor..line_end])
                    .unwrap_or("")
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim();
                let Ok(chunk_len) = usize::from_str_radix(size_str, 16) else {
                    return;
                };
                cursor = line_end + 2;
                if chunk_len == 0 {
                    break;
                }
                if decoded.len().saturating_add(chunk_len) > MAX_MCP_BODY {
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                .to_vec(),
                        )
                        .await;
                    return;
                }
                let needed = cursor + chunk_len + 2;
                while raw.len() < needed {
                    let (res, b) = stream.read(buf).await;
                    buf = b;
                    match res {
                        Ok(0) | Err(_) => return,
                        Ok(n) => raw.extend_from_slice(&buf[..n]),
                    }
                }
                decoded.extend_from_slice(&raw[cursor..cursor + chunk_len]);
                cursor += chunk_len + 2;
            }
            decoded
        } else {
            let content_len: usize = headers_str
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    if k.trim().eq_ignore_ascii_case("content-length") {
                        v.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            if content_len > MAX_MCP_BODY {
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_vec(),
                    )
                    .await;
                return;
            }
            let mut body = request[hdr_end..].to_vec();
            while body.len() < content_len {
                let (res, b) = stream.read(buf).await;
                buf = b;
                match res {
                    Ok(0) | Err(_) => return,
                    Ok(n) => body.extend_from_slice(&buf[..n]),
                }
            }
            body.truncate(content_len);
            body
        };

        let (status, resp_body) =
            crate::mcp::handle_mcp_jsonrpc_http_async(router.base_port, &body).await;
        let status_line = match status {
            200 => "200 OK",
            400 => "400 Bad Request",
            413 => "413 Payload Too Large",
            502 => "502 Bad Gateway",
            _ => "500 Internal Server Error",
        };
        let mut out = format!(
            "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            resp_body.len()
        )
        .into_bytes();
        out.extend_from_slice(resp_body.as_bytes());
        let _ = stream.write_all(out).await;
        return;
    }

    let is_obs_or_ts_route = matches!(
        (method, path_only),
        ("POST", "/api/v1/write")
            | ("POST", "/api/v2/write")
            | ("POST", "/write")
            | ("POST", "/v1/metrics")
            | ("POST", "/v1/logs")
            | ("POST", "/v1/traces")
            | ("POST", "/loki/api/v1/push")
            | ("GET", "/api/v1/query")
            | ("GET", "/api/v1/query_range")
            | ("GET", "/api/v1/labels")
            | ("GET", "/api/v1/series")
            | ("GET", "/api/v1/correlate")
            | ("GET", "/loki/api/v1/query_range")
            | ("GET", "/api/search")
            | ("GET", "/api/v1/export/parquet")
            | ("POST", "/api/v1/export/parquet")
    ) || (method == "GET"
        && (path_only.starts_with("/api/traces/") || path_only.starts_with("/api/v1/label/")));
    if is_obs_or_ts_route {
        const MAX_HTTP_BODY: usize = 16 * 1024 * 1024;
        let is_chunked = headers_str.lines().any(|l| {
            l.split_once(':').is_some_and(|(k, v)| {
                k.trim().eq_ignore_ascii_case("transfer-encoding")
                    && v.to_ascii_lowercase().contains("chunked")
            })
        });
        let body = if is_chunked {
            let mut raw = request[hdr_end..].to_vec();
            let mut decoded = Vec::new();
            let mut cursor = 0usize;
            loop {
                // Ensure we have the chunk-size line ending in `\r\n`.
                let line_end = loop {
                    if let Some(pos) = raw[cursor..].windows(2).position(|w| w == b"\r\n") {
                        break cursor + pos;
                    }
                    let (res, b) = stream.read(buf).await;
                    buf = b;
                    match res {
                        Ok(0) | Err(_) => return,
                        Ok(n) => raw.extend_from_slice(&buf[..n]),
                    }
                    if raw.len() > MAX_HTTP_BODY + 65_536 {
                        return;
                    }
                };
                let size_str = std::str::from_utf8(&raw[cursor..line_end])
                    .unwrap_or("")
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim();
                let Ok(chunk_len) = usize::from_str_radix(size_str, 16) else {
                    return;
                };
                cursor = line_end + 2;
                if chunk_len == 0 {
                    break;
                }
                if decoded.len().saturating_add(chunk_len) > MAX_HTTP_BODY {
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                .to_vec(),
                        )
                        .await;
                    return;
                }
                let needed = cursor + chunk_len + 2;
                while raw.len() < needed {
                    let (res, b) = stream.read(buf).await;
                    buf = b;
                    match res {
                        Ok(0) | Err(_) => return,
                        Ok(n) => raw.extend_from_slice(&buf[..n]),
                    }
                }
                decoded.extend_from_slice(&raw[cursor..cursor + chunk_len]);
                cursor += chunk_len + 2;
            }
            decoded
        } else {
            let content_len: usize = headers_str
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    if k.trim().eq_ignore_ascii_case("content-length") {
                        v.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            if content_len > MAX_HTTP_BODY {
                let _ = stream
                    .write_all(b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec())
                    .await;
                return;
            }
            let mut body = request[hdr_end..].to_vec();
            while body.len() < content_len {
                let (res, b) = stream.read(buf).await;
                buf = b;
                match res {
                    Ok(0) | Err(_) => return,
                    Ok(n) => body.extend_from_slice(&buf[..n]),
                }
            }
            body.truncate(content_len);
            body
        };
        let resp = match crate::timeseries::http::try_handle_ts_http(
            method,
            path_and_query,
            &headers_str,
            &body,
            router.base_port,
        ) {
            Some(r) => Some(r),
            None => {
                crate::observability::http::try_handle_obs_http(
                    method,
                    path_and_query,
                    &headers_str,
                    &body,
                    router.base_port,
                )
                .await
            }
        };
        if let Some(resp) = resp {
            let _ = stream.write_all(resp).await;
            return;
        }
    }

    let wants_metrics = request.starts_with(b"GET /metrics");
    let (used, shard_keys) = if wants_metrics {
        // Per-command stats are buffered per shard; merge them first.
        router.flush_all_command_stats().await;
        (
            router.get_total_used_memory().await,
            router.shard_dbsizes().await,
        )
    } else {
        (0, Vec::new())
    };
    let is_ready =
        !crate::replication::is_loading(router.base_port) && !crate::shutdown::is_shutting_down();
    let cluster = crate::cluster::get_cluster_hub(router.base_port);
    let cluster_down = cluster.cluster_enabled.load(Ordering::Relaxed) && cluster.is_down();
    let is_master = !crate::replication::cached_hub(router.base_port).is_slave() && !cluster_down;
    let response = metrics_http_response_with_state(
        &request,
        ProbeState {
            ready: is_ready,
            is_master,
        },
        || {
            // Fresh: `get_total_used_memory` just had every shard publish.
            let shard_used: Vec<usize> = (0..router.num_shards)
                .map(|s| router.tier_stats.published_shard_used(s))
                .collect();
            format_prometheus_metrics(router.base_port, used)
                + &format_server_state_metrics(router)
                + &format_shard_metrics(
                    &shard_keys,
                    &shard_used,
                    process_rss_bytes(),
                    crate::mailbox::MAILBOX_OVERFLOWS.load(Ordering::Relaxed),
                )
        },
    );
    let _ = stream.write_all(response).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_shard_metrics() {
        let m = format_shard_metrics(&[10, 0, 7], &[4096, 0, 2048], Some(1 << 20), 3);
        assert!(m.contains("rudis_shard_keys{shard=\"0\"} 10\n"));
        assert!(m.contains("rudis_shard_keys{shard=\"2\"} 7\n"));
        assert!(m.contains("rudis_shard_used_memory_bytes{shard=\"0\"} 4096\n"));
        assert!(m.contains("rudis_process_resident_memory_bytes 1048576\n"));
        assert!(m.contains("rudis_mailbox_overflows_total 3\n"));
        assert!(!format_shard_metrics(&[], &[], None, 0).contains("resident"));
        assert!(process_rss_bytes().is_some_and(|b| b > 0));
    }

    #[test]
    fn test_init_telemetry_idempotency() {
        init_telemetry();
        init_telemetry(); // safe multiple invocations
        assert!(TELEMETRY_INITIALIZED.load(Ordering::Relaxed));
    }

    #[test]
    fn test_format_prometheus_metrics() {
        let metrics = format_prometheus_metrics(0, 1024 * 1024);
        assert!(metrics.contains("rudis_connected_clients"));
        assert!(metrics.contains("rudis_used_memory_bytes 1048576"));
        assert!(metrics.contains("rudis_expired_keys_total"));
        assert!(metrics.contains("rudis_evicted_keys_total"));
        assert!(metrics.contains("rudis_isolated_panics_total"));
        assert!(metrics.contains("# TYPE rudis_commands_processed_total counter\n"));
        assert!(metrics.contains("rudis_keyspace_misses_total "));
        assert!(metrics.contains("rudis_client_output_buffer_limit_disconnections_total "));
        assert!(metrics.contains("rudis_client_query_buffer_limit_disconnections_total "));
    }

    #[test]
    fn test_metrics_http_response_routes_requests() {
        let ok = metrics_http_response(b"GET /metrics?x=1 HTTP/1.1\r\nHost: a\r\n\r\n", || {
            "m 1\n".to_string()
        });
        let ok = String::from_utf8(ok).unwrap();
        assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
        assert!(ok.contains("Content-Type: text/plain; version=0.0.4"));
        assert!(ok.ends_with("Content-Length: 4\r\nConnection: close\r\n\r\nm 1\n"));

        let not_metrics = |_: &str| -> String { panic!("metrics built for a non-metrics request") };
        let missing = metrics_http_response(b"GET / HTTP/1.1\r\n\r\n", || not_metrics(""));
        assert!(missing.starts_with(b"HTTP/1.1 404 "));
        let post = metrics_http_response(b"POST /metrics HTTP/1.1\r\n\r\n", || not_metrics(""));
        assert!(post.starts_with(b"HTTP/1.1 405 "));
        let junk = metrics_http_response(b"\r\n\r\n", || not_metrics(""));
        assert!(junk.starts_with(b"HTTP/1.1 405 "));

        let health =
            metrics_http_response_with_ready(b"GET /healthz HTTP/1.1\r\n\r\n", false, || {
                not_metrics("")
            });
        assert!(health.starts_with(b"HTTP/1.1 200 OK\r\n"));
        assert!(health.ends_with(b"\r\n\r\nok\n"));

        let ready = metrics_http_response_with_ready(b"GET /readyz HTTP/1.1\r\n\r\n", true, || {
            not_metrics("")
        });
        assert!(ready.starts_with(b"HTTP/1.1 200 OK\r\n"));
        assert!(ready.ends_with(b"\r\n\r\nready\n"));

        let not_ready =
            metrics_http_response_with_ready(b"GET /readyz HTTP/1.1\r\n\r\n", false, || {
                not_metrics("")
            });
        assert!(not_ready.starts_with(b"HTTP/1.1 503 Service Unavailable\r\n"));
        assert!(not_ready.ends_with(b"\r\n\r\nnot ready\n"));

        let master_ok = metrics_http_response_with_state(
            b"GET /readyz/master HTTP/1.1\r\n\r\n",
            ProbeState {
                ready: true,
                is_master: true,
            },
            || not_metrics(""),
        );
        assert!(master_ok.starts_with(b"HTTP/1.1 200 OK\r\n"));
        assert!(master_ok.ends_with(b"\r\n\r\nmaster\n"));

        let master_on_replica = metrics_http_response_with_state(
            b"GET /readyz/master HTTP/1.1\r\n\r\n",
            ProbeState {
                ready: true,
                is_master: false,
            },
            || not_metrics(""),
        );
        assert!(master_on_replica.starts_with(b"HTTP/1.1 503 Service Unavailable\r\n"));

        let replica_ok = metrics_http_response_with_state(
            b"GET /readyz/replica HTTP/1.1\r\n\r\n",
            ProbeState {
                ready: true,
                is_master: false,
            },
            || not_metrics(""),
        );
        assert!(replica_ok.starts_with(b"HTTP/1.1 200 OK\r\n"));
        assert!(replica_ok.ends_with(b"\r\n\r\nreplica\n"));

        let replica_not_ready = metrics_http_response_with_state(
            b"GET /readyz/replica HTTP/1.1\r\n\r\n",
            ProbeState {
                ready: false,
                is_master: false,
            },
            || not_metrics(""),
        );
        assert!(replica_not_ready.starts_with(b"HTTP/1.1 503 Service Unavailable\r\n"));
    }

    #[test]
    fn test_perf_regression_gate_validates_throughput_and_latency_invariants() {
        let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let script = repo_root.join("scripts/check_perf_regression.py");
        let default_json = repo_root.join("docs/benchmarks/results/benchmark_perf_counters.json");

        // 1. Committed baseline passes hardware counter, throughput, and latency gates.
        let ok_out = std::process::Command::new("python3")
            .arg(&script)
            .arg(&default_json)
            .output()
            .expect("run check_perf_regression.py");
        assert!(
            ok_out.status.success(),
            "stdout: {}\nstderr: {}",
            String::from_utf8_lossy(&ok_out.stdout),
            String::from_utf8_lossy(&ok_out.stderr)
        );

        // 2. Throughput floor violation fails the gate.
        let tmp_dir = std::env::temp_dir().join(format!("rudis_perf_gate_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&tmp_dir);
        let bad_tput_json = tmp_dir.join("bad_tput.json");
        std::fs::write(
            &bad_tput_json,
            r#"{
              "GET": {
                "page-faults": {"per_op_median": 0.0},
                "context-switches": {"per_op_median": 0.0},
                "_ops_sec_median": 500000.0,
                "_avg_latency_ms_median": 0.25,
                "_p99_latency_ms_median": 0.80,
                "_p999_latency_ms_median": 2.50
              }
            }"#,
        )
        .unwrap();
        let bad_tput = std::process::Command::new("python3")
            .arg(&script)
            .arg(&bad_tput_json)
            .output()
            .unwrap();
        assert!(!bad_tput.status.success());
        assert!(String::from_utf8_lossy(&bad_tput.stdout).contains("GET throughput:"));

        // 3. p99 tail latency ceiling violation fails the gate.
        let bad_lat_json = tmp_dir.join("bad_lat.json");
        std::fs::write(
            &bad_lat_json,
            r#"{
              "SET": {
                "context-switches": {"per_op_median": 0.0},
                "_ops_sec_median": 3200000.0,
                "_avg_latency_ms_median": 0.35,
                "_p99_latency_ms_median": 5.50,
                "_p999_latency_ms_median": 8.00
              }
            }"#,
        )
        .unwrap();
        let bad_lat = std::process::Command::new("python3")
            .arg(&script)
            .arg(&bad_lat_json)
            .output()
            .unwrap();
        assert!(!bad_lat.status.success());
        assert!(String::from_utf8_lossy(&bad_lat.stdout).contains("SET p99 latency:"));

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
