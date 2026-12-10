use super::*;
use std::sync::atomic::Ordering;

pub(super) fn parse_config_num<T: std::str::FromStr>(name: &str, val: &str) -> Result<T, String> {
    val.trim()
        .parse::<T>()
        .map_err(|_| format!("argument '{}' for '{}' is not a valid number", val, name))
}

/// A `proto-max-bulk-len` value: a memory size, units allowed (`512mb`), as
/// in Redis. CONFIG SET took digits only, though the setting applied below
/// and the config file accept units.
pub(super) fn proto_max_bulk_len_arg(val: &str) -> Option<u64> {
    crate::tiering::parse_memory_bytes(val)
}

pub(super) fn parse_config_bytes(name: &str, val: &str) -> Result<u64, String> {
    crate::tiering::parse_memory_bytes(val).ok_or_else(|| {
        format!(
            "argument '{}' for '{}' is not a valid memory size",
            val, name
        )
    })
}

pub(super) fn parse_config_bool(name: &str, val: &str) -> Result<bool, String> {
    match val.to_ascii_lowercase().as_str() {
        "yes" => Ok(true),
        "no" => Ok(false),
        _ => Err(format!("argument for '{}' must be 'yes' or 'no'", name)),
    }
}

/// Why a `cluster-announce-ip` was refused: it must be an IP address or,
/// as in Redis 8, a hostname.
pub(super) const ANNOUNCE_IP_ERR: &str =
    "must be an IP address or a hostname of alphanumeric characters, hyphens or dots";

/// Applies one runtime-settable config parameter. Shared by `CONFIG SET`
/// (after its own validation pass) and by config-file loading at startup.
///
/// Returns `Ok(true)` when the parameter was applied, `Ok(false)` when rudis
/// has no runtime setting for it, and `Err` when the value is invalid.
pub fn apply_config_value(
    port: u16,
    base_port: u16,
    name: &str,
    val_str: &str,
) -> Result<bool, String> {
    use std::sync::atomic::Ordering;
    match name {
        "proto-max-bulk-len" => {
            crate::resp::set_proto_max_bulk_len(parse_config_bytes(name, val_str)? as usize)
        }
        "maxmemory" => crate::tiering::set_max_memory(port, parse_config_bytes(name, val_str)?),
        "tiered-offload-threshold" => {
            crate::tiering::set_offload_threshold_pct(port, parse_config_num(name, val_str)?)
        }
        "tiered-upload-threshold" => {
            crate::tiering::set_upload_threshold_pct(port, parse_config_num(name, val_str)?)
        }
        "hash-max-listpack-entries" | "hash-max-ziplist-entries" => {
            HASH_MAX_ENTRIES.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "list-max-listpack-size" | "list-max-ziplist-size" => {
            LIST_MAX_LISTPACK_SIZE.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "hash-max-listpack-value" | "hash-max-ziplist-value" => {
            HASH_MAX_VALUE.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "stream-node-max-entries" => crate::table::STREAM_NODE_MAX_ENTRIES
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "stream-idmp-duration" => crate::table::STREAM_IDMP_DURATION.store(
            parse_config_num::<i64>(name, val_str)? as u64,
            Ordering::Relaxed,
        ),
        "stream-idmp-maxsize" => crate::table::STREAM_IDMP_MAXSIZE.store(
            parse_config_num::<i64>(name, val_str)? as usize,
            Ordering::Relaxed,
        ),
        "min-replicas-to-write" | "min-slaves-to-write" => {
            MIN_REPLICAS_TO_WRITE.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "shutdown-timeout" => crate::replication::SHUTDOWN_TIMEOUT_SECS
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "cluster-slot-migration-write-pause-timeout" => crate::asm::WRITE_PAUSE_TIMEOUT_MS
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "cluster-slot-migration-handoff-max-lag-bytes" => crate::asm::HANDOFF_MAX_LAG_BYTES
            .store(parse_config_bytes(name, val_str)?, Ordering::Relaxed),
        "replica-full-sync-buffer-limit" => crate::asm::FULL_SYNC_BUFFER_LIMIT
            .store(parse_config_bytes(name, val_str)?, Ordering::Relaxed),
        "cluster-slot-migration-sync-buffer-drain-timeout" => {
            crate::asm::SYNC_BUFFER_DRAIN_TIMEOUT_MS
                .store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "repl-diskless-sync-delay" => crate::replication::REPL_DISKLESS_SYNC_DELAY
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "repl-diskless-load" => crate::replication::REPL_DISKLESS_LOAD.store(
            crate::replication::parse_repl_diskless_load(val_str)?,
            Ordering::Relaxed,
        ),
        "repl-timeout" => {
            let secs: u64 = parse_config_num(name, val_str)?;
            if secs == 0 {
                return Err(format!("argument for '{}' must be greater than 0", name));
            }
            crate::replication::REPL_TIMEOUT_SECS.store(secs, Ordering::Relaxed)
        }
        "repl-backlog-ttl" => crate::replication::REPL_BACKLOG_TTL
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "repl-backpressure-threshold" => crate::replication::REPL_BACKPRESSURE_THRESHOLD
            .store(parse_config_bytes(name, val_str)?, Ordering::Relaxed),
        "repl-backpressure-max-delay" => crate::replication::REPL_BACKPRESSURE_MAX_DELAY_MS
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "repl-ping-replica-period" | "repl-ping-slave-period" => {
            let secs: u64 = parse_config_num(name, val_str)?;
            if secs == 0 {
                return Err(format!("argument for '{}' must be greater than 0", name));
            }
            crate::replication::REPL_PING_PERIOD.store(secs, Ordering::Relaxed)
        }
        "min-replicas-max-lag" | "min-slaves-max-lag" => {
            MIN_REPLICAS_MAX_LAG.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "slowlog-log-slower-than" | "commandlog-execution-slower-than" => {
            crate::slowlog::SLOWLOG_LOG_SLOWER_THAN
                .store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "slowlog-max-len" | "commandlog-slow-execution-max-len" => {
            crate::slowlog::SLOWLOG_MAX_LEN
                .store(parse_config_num(name, val_str)?, Ordering::Relaxed);
            crate::slowlog::trim_slowlog_buffer();
        }
        "commandlog-request-larger-than" => crate::slowlog::COMMANDLOG_REQUEST_LARGER_THAN
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "commandlog-large-request-max-len" => {
            crate::slowlog::COMMANDLOG_LARGE_REQUEST_MAX_LEN
                .store(parse_config_num(name, val_str)?, Ordering::Relaxed);
            crate::slowlog::trim_large_request_buffer();
        }
        "commandlog-reply-larger-than" => crate::slowlog::COMMANDLOG_REPLY_LARGER_THAN
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "commandlog-large-reply-max-len" => {
            crate::slowlog::COMMANDLOG_LARGE_REPLY_MAX_LEN
                .store(parse_config_num(name, val_str)?, Ordering::Relaxed);
            crate::slowlog::trim_large_reply_buffer();
        }
        "slowlog-entry-max-argc" => crate::slowlog::SLOWLOG_ENTRY_MAX_ARGC
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "slowlog-entry-max-string-len" => crate::slowlog::SLOWLOG_ENTRY_MAX_STRING_LEN
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "client-output-buffer-limit" => {
            set_client_output_buffer_limit_str(val_str).map_err(|e| {
                e.trim_start_matches("-ERR ")
                    .trim_end_matches("\r\n")
                    .to_string()
            })?
        }
        "latency-monitor-threshold" => {
            LATENCY_MONITOR_THRESHOLD.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "maxclients" => set_max_clients(parse_config_num(name, val_str)?),
        "max-new-conns-per-sec" => {
            crate::server::set_max_new_conns_per_sec(parse_config_num(name, val_str)?)
        }
        "max-keys-scan-limit" => set_max_keys_scan_limit(parse_config_num(name, val_str)?),
        "protected-mode" => {
            crate::netsec::set_protected_mode(base_port, parse_config_bool(name, val_str)?)
        }
        "maxmemory-policy" => {
            let p = crate::config::validate_maxmemory_policy(val_str)?;
            set_max_memory_policy(&p);
        }
        "requirepass" => {
            let acl = crate::acl::get_acl_for_port(port);
            acl.write().set_requirepass(val_str);
        }
        "acllog-max-len" => {
            let max_len: usize = parse_config_num(name, val_str)?;
            crate::acl::get_acl_for_port(port).write().acllog_max_len = max_len;
        }
        "acl-pubsub-default" => {
            let acl_arc = crate::acl::get_acl_for_port(port);
            let mut acl = acl_arc.write();
            if val_str.eq_ignore_ascii_case("allchannels") {
                acl.acl_pubsub_default_all = true;
            } else if val_str.eq_ignore_ascii_case("resetchannels") {
                acl.acl_pubsub_default_all = false;
            } else {
                return Err(
                    "acl-pubsub-default must be 'allchannels' or 'resetchannels'".to_string(),
                );
            }
        }
        "aclfile" => {
            let acl_arc = crate::acl::get_acl_for_port(port);
            let mut acl = acl_arc.write();
            if val_str.is_empty() {
                acl.aclfile = None;
            } else {
                acl.aclfile = Some(std::path::PathBuf::from(val_str));
            }
        }
        "notify-keyspace-events" => set_notify_keyspace_events_str(val_str),
        "aof-load-truncated" => {
            crate::aof::set_aof_load_truncated(parse_config_bool(name, val_str)?)
        }
        "lazyfree-lazy-expire" => {
            crate::table::set_lazyfree_lazy_expire(parse_config_bool(name, val_str)?)
        }
        "lazyfree-lazy-server-del" => crate::table::LAZYFREE_LAZY_SERVER_DEL
            .store(parse_config_bool(name, val_str)?, Ordering::Relaxed),
        "replica-lazy-flush" | "slave-lazy-flush" => crate::router::REPLICA_LAZY_FLUSH
            .store(parse_config_bool(name, val_str)?, Ordering::Relaxed),
        "tracking-table-max-keys" => {
            TRACKING_TABLE_MAX_KEYS.store(parse_config_num(name, val_str)?, Ordering::Relaxed);
            if !PAUSE_CRON.load(Ordering::Relaxed) {
                enforce_tracking_max_keys(port);
            }
        }
        "rdb-key-save-delay" => {
            let v: u64 = parse_config_num(name, val_str)?;
            RDB_KEY_SAVE_DELAY.store(v, Ordering::Relaxed);
            if v == 0 {
                RDB_BGSAVE_IN_PROGRESS.store(false, Ordering::Relaxed);
            }
        }
        "repl-backlog-size" => {
            crate::replication::set_repl_backlog_size(parse_config_bytes(name, val_str)? as usize)
        }
        "backup-sealed-ttl" => {
            CONFIG_BACKUP_SEALED_TTL.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "maxmemory-samples" => {
            CONFIG_MAXMEMORY_SAMPLES.store(maxmemory_samples_arg(val_str)?, Ordering::Relaxed)
        }
        "auto-aof-rewrite-percentage" => crate::aof::auto_rewrite_config(base_port)
            .percentage
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "auto-aof-rewrite-min-size" => crate::aof::auto_rewrite_config(base_port)
            .min_size
            .store(parse_config_bytes(name, val_str)?, Ordering::Relaxed),
        "lfu-log-factor" => {
            crate::table::LFU_LOG_FACTOR.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "lfu-decay-time" => {
            crate::table::LFU_DECAY_TIME.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "client-query-buffer-limit" => {
            let limit = parse_config_bytes(name, val_str)?;
            if limit < MIN_CLIENT_QUERY_BUFFER_LIMIT {
                return Err(format!(
                    "argument must be between {} and {} inclusive",
                    MIN_CLIENT_QUERY_BUFFER_LIMIT,
                    i64::MAX
                ));
            }
            CONFIG_CLIENT_QUERY_BUFFER_LIMIT.store(limit, Ordering::Relaxed)
        }
        "key-load-delay" => {
            CONFIG_KEY_LOAD_DELAY.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "lua-time-limit" | "busy-reply-threshold" => {
            CONFIG_LUA_TIME_LIMIT.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "oom-score-adj" | "oom-score-adj-values" => {
            let (mode, values) = if name == "oom-score-adj" {
                (
                    val_str.to_ascii_lowercase(),
                    CONFIG_OOM_SCORE_ADJ_VALUES.read().clone(),
                )
            } else {
                (CONFIG_OOM_SCORE_ADJ.read().clone(), val_str.to_string())
            };
            oom_score_adj_target(&mode, &parse_oom_score_adj_values(&values)?, 0, false)?;
            let old = if name == "oom-score-adj" {
                std::mem::replace(&mut *CONFIG_OOM_SCORE_ADJ.write(), mode)
            } else {
                std::mem::replace(&mut *CONFIG_OOM_SCORE_ADJ_VALUES.write(), values)
            };
            let is_replica = crate::replication::cached_hub(base_port).is_slave();
            if let Err(e) = apply_oom_score_adj(is_replica) {
                // Keep the setting in effect.
                if name == "oom-score-adj" {
                    *CONFIG_OOM_SCORE_ADJ.write() = old;
                } else {
                    *CONFIG_OOM_SCORE_ADJ_VALUES.write() = old;
                }
                return Err(e);
            }
        }
        "cross-shard-spin" => {
            crate::mailbox::set_cross_shard_spin(parse_config_num(name, val_str)?)
        }
        "idle-poll-us" => monoio::set_idle_poll_us(parse_config_num(name, val_str)?),
        "latency-tracking" => {
            LATENCY_TRACKING.store(parse_config_bool(name, val_str)?, Ordering::Relaxed)
        }
        "cross-shard-strict" => set_cross_shard_strict(parse_config_bool(name, val_str)?),
        "dual-channel-replication-enabled" | "repl-rdb-channel" => {
            crate::replication::set_dual_channel_replication(parse_config_bool(name, val_str)?)
        }
        "repl-parallel-flows" => {
            crate::replication::set_repl_parallel_flows(parse_config_bool(name, val_str)?)
        }
        "repl-diskless-sync" => crate::replication::REPL_DISKLESS_SYNC
            .store(parse_config_bool(name, val_str)?, Ordering::Relaxed),
        "latency-tracking-info-percentiles" => {
            let mut ps = Vec::new();
            for t in val_str.split_whitespace() {
                match t.parse::<f64>() {
                    Ok(v) if (0.0..=100.0).contains(&v) => ps.push(v),
                    _ => {
                        return Err(format!(
                            "ERR CONFIG SET failed (possibly related to argument '{}') - percentile should be between 0.0 and 100.0",
                            name
                        ));
                    }
                }
            }
            *LATENCY_PERCENTILES.write() = ps;
        }
        "appendfsync" => crate::aof::set_appendfsync(base_port, val_str)?,
        "save" => {
            crate::config::set_save_points(base_port, crate::config::parse_save_points(val_str)?)
        }
        "maxmemory-clients" => {
            let (bytes, pct) = parse_maxmemory_clients(val_str)?;
            MAXMEMORY_CLIENTS_BYTES.store(bytes, Ordering::Relaxed);
            MAXMEMORY_CLIENTS_PCT.store(pct, Ordering::Relaxed);
            // As CONFIG GET shows it: a percentage, or bytes.
            *CONFIG_MAXMEMORY_CLIENTS.write() = if pct > 0 {
                format!("{pct}%")
            } else {
                bytes.to_string()
            }
        }
        "backupdirname" => *CONFIG_BACKUPDIRNAME.write() = val_str.to_string(),
        "slaveof" | "replicaof" => *CONFIG_SLAVEOF.write() = val_str.to_string(),
        "dbfilename" => crate::config::set_dbfilename(base_port, val_str)?,
        "timeout" => {
            CLIENT_IDLE_TIMEOUT_SECS.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "tcp-keepalive" => {
            TCP_KEEPALIVE_SECS.store(parse_config_num(name, val_str)?, Ordering::Relaxed)
        }
        "replica-serve-stale-data" | "slave-serve-stale-data" => {
            REPLICA_SERVE_STALE_DATA.store(parse_config_bool(name, val_str)?, Ordering::Relaxed)
        }
        "replica-read-only" | "slave-read-only" => {
            REPLICA_READ_ONLY.store(parse_config_bool(name, val_str)?, Ordering::Relaxed)
        }
        "stop-writes-on-bgsave-error" => {
            STOP_WRITES_ON_BGSAVE_ERROR.store(parse_config_bool(name, val_str)?, Ordering::Relaxed)
        }
        "replica-ignore-maxmemory" | "slave-ignore-maxmemory" => {
            REPLICA_IGNORE_MAXMEMORY.store(parse_config_bool(name, val_str)?, Ordering::Relaxed)
        }
        "replica-priority" | "slave-priority" => {
            crate::replication::cached_hub(base_port)
                .replica_priority
                .store(parse_config_num(name, val_str)?, Ordering::Relaxed);
        }
        "replica-announce-ip" | "slave-announce-ip" => {
            let hub = crate::replication::cached_hub(base_port);
            *hub.announce_ip.write() = if val_str.is_empty() {
                None
            } else {
                Some(val_str.to_string())
            };
        }
        "replica-announce-port" | "slave-announce-port" => {
            crate::replication::cached_hub(base_port)
                .announce_port
                .store(parse_config_num(name, val_str)?, Ordering::Relaxed);
        }
        "client-default-resp" => {
            CLIENT_DEFAULT_RESP3.store(parse_client_default_resp(val_str)?, Ordering::Relaxed);
        }
        "cluster-allow-reads-when-down" => {
            crate::cluster::get_cluster_hub(base_port)
                .allow_reads_when_down
                .store(parse_config_bool(name, val_str)?, Ordering::Relaxed);
        }
        "cluster-announce-human-nodename" => {
            if !crate::cluster::valid_human_nodename(val_str) {
                return Err("Human nodename contains an invalid character".to_string());
            }
            *crate::cluster::get_cluster_hub(base_port)
                .human_nodename
                .write() = val_str.to_string();
        }
        "cluster-announce-hostname" => {
            if !crate::cluster::valid_hostname(val_str) {
                return Err(if val_str.len() >= 256 {
                    "Hostnames must be less than 256 characters".to_string()
                } else {
                    "Hostnames may only contain alphanumeric characters, hyphens or dots"
                        .to_string()
                });
            }
            *crate::cluster::get_cluster_hub(base_port)
                .announce_hostname
                .write() = val_str.to_string();
        }
        "cluster-preferred-endpoint-type" => {
            let e = crate::cluster::Endpoint::parse(val_str).ok_or_else(|| {
                "argument must be one of: ip, hostname, unknown-endpoint".to_string()
            })?;
            crate::cluster::get_cluster_hub(base_port)
                .preferred_endpoint
                .store(e as u8, Ordering::Relaxed);
        }
        "cluster-replica-validity-factor" | "cluster-slave-validity-factor" => {
            crate::cluster::get_cluster_hub(base_port)
                .replica_validity_factor
                .store(parse_config_num(name, val_str)?, Ordering::Relaxed);
        }
        "cluster-allow-replica-migration" => {
            crate::cluster::get_cluster_hub(base_port)
                .allow_replica_migration
                .store(parse_config_bool(name, val_str)?, Ordering::Relaxed);
        }
        "cluster-replica-votes" => {
            crate::cluster::get_cluster_hub(base_port)
                .replica_votes
                .store(parse_config_bool(name, val_str)?, Ordering::Relaxed);
        }
        "cluster-slot-stats-enabled" => crate::slot_stats::set(val_str)?,
        "hot-slot-rebalance" => {
            crate::router::set_hot_slot_rebalance(parse_config_bool(name, val_str)?);
        }
        "hot-key-cache" => {
            crate::hot_cache::set_enabled(parse_config_bool(name, val_str)?);
        }
        "string-compression" => {
            crate::compact::set_string_compression(parse_config_bool(name, val_str)?);
        }
        "rdb-skip-unsupported-modules" => {
            crate::redis_rdb::set_rdb_skip_unsupported_modules(parse_config_bool(name, val_str)?);
        }
        "no-appendfsync-on-rewrite" => {
            crate::aof::set_no_appendfsync_on_rewrite(parse_config_bool(name, val_str)?);
        }
        "autotune-mode" => {
            let mode = crate::autotune::AutotuneMode::parse(val_str).ok_or_else(|| {
                format!(
                    "Invalid argument '{}' for CONFIG SET 'autotune-mode' (expected off|observe|suggest|auto)",
                    val_str
                )
            })?;
            crate::autotune::set_autotune_mode(mode);
        }
        "cluster-require-full-coverage" => {
            crate::cluster::get_cluster_hub(base_port)
                .require_full_coverage
                .store(parse_config_bool(name, val_str)?, Ordering::Relaxed);
        }
        "cluster-link-sendbuf-limit" => {
            let limit = parse_config_bytes(name, val_str)?;
            let hub = crate::cluster::get_cluster_hub(base_port);
            hub.link_sendbuf_limit.store(limit, Ordering::Relaxed);
            if limit > 0 {
                hub.enforce_sendbuf_limit();
            }
        }
        "cluster-node-timeout" => {
            let ms: u64 = parse_config_num(name, val_str)?;
            if ms == 0 {
                return Err("cluster-node-timeout must be positive".to_string());
            }
            crate::cluster::get_cluster_hub(base_port)
                .node_timeout_ms
                .store(ms, Ordering::Relaxed);
        }
        "cluster-announce-ip" => {
            if !val_str.is_empty() && !crate::cluster::valid_announced_ip(val_str) {
                return Err(ANNOUNCE_IP_ERR.to_string());
            }
            *crate::cluster::get_cluster_hub(base_port)
                .announce_ip
                .write() = (!val_str.is_empty()).then(|| val_str.to_string());
        }
        "tls-cluster" => crate::cluster::get_cluster_hub(base_port)
            .tls
            .store(parse_config_bool(name, val_str)?, Ordering::Relaxed),
        "cluster-announce-port" => crate::cluster::get_cluster_hub(base_port)
            .announce_port
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "cluster-announce-bus-port" => crate::cluster::get_cluster_hub(base_port)
            .announce_bus_port
            .store(parse_config_num(name, val_str)?, Ordering::Relaxed),
        "cluster-config-file" => {
            if val_str.is_empty() {
                return Err("Invalid cluster-config-file".to_string());
            }
            let hub = crate::cluster::get_cluster_hub(base_port);
            let new_path = hub
                .config_file
                .read()
                .as_ref()
                .and_then(|p| p.parent().map(|dir| dir.join(val_str)))
                .unwrap_or_else(|| std::path::PathBuf::from(val_str));
            hub.set_config_file(new_path);
        }
        "tls-auth-clients" => {
            let mode = crate::tls::TlsAuthClients::parse(val_str)?;
            let tls_rt = crate::tls::get_tls_runtime(base_port);
            let mut rt = tls_rt.write();
            let prev = rt.auth_clients;
            rt.auth_clients = mode;
            if let Err(e) = rt.rebuild_server_config() {
                rt.auth_clients = prev;
                return Err(format!("Unable to update TLS configuration: {}", e));
            }
        }
        "tls-ca-cert-file" => {
            let tls_rt = crate::tls::get_tls_runtime(base_port);
            let mut rt = tls_rt.write();
            let prev = rt.ca_cert_file.clone();
            rt.ca_cert_file = if val_str.is_empty() {
                None
            } else {
                Some(std::path::PathBuf::from(val_str))
            };
            if let Err(e) = rt.rebuild_server_config() {
                rt.ca_cert_file = prev;
                return Err(format!("Unable to update TLS configuration: {}", e));
            }
        }
        "tls-cert-file" => {
            let tls_rt = crate::tls::get_tls_runtime(base_port);
            let mut rt = tls_rt.write();
            let prev = rt.cert_file.clone();
            rt.cert_file = if val_str.is_empty() {
                None
            } else {
                Some(std::path::PathBuf::from(val_str))
            };
            if let Err(e) = rt.rebuild_server_config() {
                rt.cert_file = prev;
                return Err(format!("Unable to update TLS configuration: {}", e));
            }
        }
        "tls-key-file" => {
            let tls_rt = crate::tls::get_tls_runtime(base_port);
            let mut rt = tls_rt.write();
            let prev = rt.key_file.clone();
            rt.key_file = if val_str.is_empty() {
                None
            } else {
                Some(std::path::PathBuf::from(val_str))
            };
            if let Err(e) = rt.rebuild_server_config() {
                rt.key_file = prev;
                return Err(format!("Unable to update TLS configuration: {}", e));
            }
        }
        "masterauth" => crate::replication::set_masterauth(port, val_str),
        "masteruser" => crate::replication::set_masteruser(port, val_str),
        "jemalloc-bg-thread" => {
            crate::allocator::set_background_thread(parse_config_bool(name, val_str)?);
        }
        "activedefrag" => {
            if parse_config_bool(name, val_str)? {
                return Err(
                    "Active defragmentation cannot be enabled: not supported in this build"
                        .to_string(),
                );
            }
        }
        "loglevel" => crate::log::set_loglevel(val_str)?,
        "log-format" => crate::log::set_log_format(val_str)?,
        "log-timestamp-format" => crate::log::set_log_timestamp_format(val_str)?,
        // Config file only (immutable in CONFIG SET, as in Redis).
        "logfile" => crate::log::set_logfile(val_str)?,
        "enable-debug-command" => crate::netsec::set_enable_debug_command(
            base_port,
            crate::netsec::ProtectedAction::parse(val_str)?,
        ),
        "enable-module-command" => crate::netsec::set_enable_module_command(
            base_port,
            crate::netsec::ProtectedAction::parse(val_str)?,
        ),
        "databases" => {
            let n: usize = parse_config_num(name, val_str)?;
            if n == 0 {
                return Err("Invalid number of databases".to_string());
            }
            crate::config::set_databases_count(n);
        }
        _ => {
            if crate::config::REDIS_CONFIG_NAMES.contains(&name) {
                EXTRA_COMPAT_CONFIG
                    .write()
                    .insert((base_port, name.to_string()), val_str.to_string());
            }
            return Ok(false);
        }
    }
    Ok(true)
}

/// Shadow store for accepted Redis configuration names that Rudis does not act
/// on at runtime, so `CONFIG SET` / `CONFIG GET` round-trip cleanly (Issue #1).
static EXTRA_COMPAT_CONFIG: std::sync::LazyLock<
    parking_lot::RwLock<std::collections::HashMap<(u16, String), String>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(std::collections::HashMap::new()));

fn default_compat_config_value(name: &str) -> &'static str {
    match name {
        "hz" => "10",
        "dynamic-hz" => "yes",
        "tcp-backlog" => "511",
        "tcp-keepalive" => "300",
        "cluster-enabled" => "no",
        "tls-port" => "0",
        "zset-max-listpack-entries" | "zset-max-ziplist-entries" => "128",
        "zset-max-listpack-value" | "zset-max-ziplist-value" => "64",
        "set-max-intset-entries" => "512",
        "set-max-listpack-entries" => "128",
        "set-max-listpack-value" => "64",
        "list-compress-depth" => "0",
        "lazyfree-lazy-eviction"
        | "lazyfree-lazy-expire"
        | "lazyfree-lazy-server-del"
        | "lazyfree-lazy-user-del"
        | "lazyfree-lazy-user-flush"
        | "slave-lazy-flush"
        | "activedefrag"
        | "active-defrag-enabled"
        | "aof-load-truncated"
        | "rdb-del-sync-files" => "no",
        "rdbcompression"
        | "rdbchecksum"
        | "aof-use-rdb-preamble"
        | "activerehashing"
        | "stop-writes-on-bgsave-error"
        | "replica-serve-stale-data"
        | "slave-serve-stale-data"
        | "replica-read-only"
        | "slave-read-only"
        | "repl-diskless-sync" => "yes",
        "replica-priority" | "slave-priority" => "100",
        "repl-backlog-size" => "1048576",
        "repl-backlog-ttl" => "3600",
        "repl-timeout" => "60",
        "repl-ping-replica-period" | "repl-ping-slave-period" => "10",
        "hll-sparse-max-bytes" => "3000",
        "stream-node-max-bytes" => "4096",
        "cluster-migration-barrier" => "1",
        "cluster-require-full-coverage" => "yes",
        "cluster-replica-validity-factor" | "cluster-slave-validity-factor" => "10",
        "lua-time-limit" => "5000",
        _ => "",
    }
}

fn get_compat_config_value(base_port: u16, name: &str) -> String {
    if let Some(v) = EXTRA_COMPAT_CONFIG
        .read()
        .get(&(base_port, name.to_string()))
    {
        return v.clone();
    }
    default_compat_config_value(name).to_string()
}

/// Reads one config parameter for CONFIG GET.
type ConfigGetter = fn(&Router) -> String;

/// A getter reporting an atomic's value.
macro_rules! get_num {
    ($a:expr) => {
        (|_: &Router| $a.load(Ordering::Relaxed).to_string()) as ConfigGetter
    };
}

/// A getter reporting an atomic flag as `yes`/`no`.
macro_rules! get_flag {
    ($a:expr) => {
        (|_: &Router| yes_no($a.load(Ordering::Relaxed))) as ConfigGetter
    };
}

/// A getter reporting a lock-protected string.
macro_rules! get_locked_str {
    ($a:expr) => {
        (|_: &Router| $a.read().clone()) as ConfigGetter
    };
}

/// A getter from an expression over the router `r`.
macro_rules! get_with {
    (|$r:ident| $e:expr) => {
        (|$r: &Router| $e) as ConfigGetter
    };
}

fn path_or_empty(p: Option<&std::path::PathBuf>) -> String {
    p.map(|p| p.display().to_string()).unwrap_or_default()
}

/// Every parameter CONFIG GET reports, in reply order. Aliases (`slave-*`,
/// `*-ziplist-*`, ...) are separate rows sharing a getter, as Redis lists
/// both names.
static CONFIG_GETTERS: &[(&str, ConfigGetter)] = &[
    ("port", get_with!(|r| r.port.to_string())),
    (
        "client-default-resp",
        get_with!(|_r| if client_default_resp3() { "3" } else { "2" }.to_string()),
    ),
    (
        "cluster-allow-reads-when-down",
        get_with!(|r| yes_no(
            crate::cluster::get_cluster_hub(r.base_port)
                .allow_reads_when_down
                .load(Ordering::Relaxed)
        )),
    ),
    (
        "cluster-announce-hostname",
        get_with!(|r| crate::cluster::get_cluster_hub(r.base_port).my_hostname()),
    ),
    (
        "cluster-announce-human-nodename",
        get_with!(|r| crate::cluster::get_cluster_hub(r.base_port)
            .human_nodename
            .read()
            .clone()),
    ),
    (
        "cluster-preferred-endpoint-type",
        get_with!(|r| crate::cluster::get_cluster_hub(r.base_port)
            .preferred_endpoint()
            .name()
            .to_string()),
    ),
    (
        "cluster-replica-validity-factor",
        get_with!(|r| crate::cluster::get_cluster_hub(r.base_port)
            .replica_validity_factor
            .load(Ordering::Relaxed)
            .to_string()),
    ),
    (
        "cluster-allow-replica-migration",
        get_with!(|r| yes_no(
            crate::cluster::get_cluster_hub(r.base_port)
                .allow_replica_migration
                .load(Ordering::Relaxed)
        )),
    ),
    (
        "cluster-replica-votes",
        get_with!(|r| yes_no(
            crate::cluster::get_cluster_hub(r.base_port)
                .replica_votes
                .load(Ordering::Relaxed)
        )),
    ),
    (
        "cluster-slot-stats-enabled",
        get_with!(|_r| crate::slot_stats::config_value()),
    ),
    (
        "hot-slot-rebalance",
        get_with!(|_r| if crate::router::hot_slot_rebalance_enabled() {
            "yes".to_string()
        } else {
            "no".to_string()
        }),
    ),
    (
        "hot-key-cache",
        get_with!(|_r| if crate::hot_cache::enabled() {
            "yes".to_string()
        } else {
            "no".to_string()
        }),
    ),
    (
        "autotune-mode",
        get_with!(|_r| crate::autotune::autotune_mode().as_str().to_string()),
    ),
    (
        "string-compression",
        get_with!(|_r| yes_no(crate::compact::string_compression_enabled())),
    ),
    (
        "rdb-skip-unsupported-modules",
        get_with!(|_r| yes_no(crate::redis_rdb::rdb_skip_unsupported_modules())),
    ),
    (
        "no-appendfsync-on-rewrite",
        get_with!(|_r| yes_no(crate::aof::no_appendfsync_on_rewrite())),
    ),
    (
        "cluster-require-full-coverage",
        get_with!(|r| yes_no(
            crate::cluster::get_cluster_hub(r.base_port)
                .require_full_coverage
                .load(Ordering::Relaxed)
        )),
    ),
    (
        "tls-auth-clients",
        get_with!(|r| crate::tls::get_tls_runtime(r.base_port)
            .read()
            .auth_clients
            .as_str()
            .to_string()),
    ),
    (
        "tls-ca-cert-file",
        get_with!(|r| path_or_empty(
            crate::tls::get_tls_runtime(r.base_port)
                .read()
                .ca_cert_file
                .as_ref()
        )),
    ),
    (
        "tls-cert-file",
        get_with!(|r| path_or_empty(
            crate::tls::get_tls_runtime(r.base_port)
                .read()
                .cert_file
                .as_ref()
        )),
    ),
    (
        "tls-key-file",
        get_with!(|r| path_or_empty(
            crate::tls::get_tls_runtime(r.base_port)
                .read()
                .key_file
                .as_ref()
        )),
    ),
    (
        "cluster-config-file",
        get_with!(|r| crate::cluster::get_cluster_hub(r.base_port).config_file_name()),
    ),
    (
        "cluster-node-timeout",
        get_with!(|r| crate::cluster::get_cluster_hub(r.base_port)
            .node_timeout_ms
            .load(Ordering::Relaxed)
            .to_string()),
    ),
    (
        "cluster-announce-ip",
        get_with!(|r| crate::cluster::get_cluster_hub(r.base_port)
            .announce_ip
            .read()
            .clone()
            .unwrap_or_default()),
    ),
    (
        "tls-cluster",
        get_with!(|r| yes_no(
            crate::cluster::get_cluster_hub(r.base_port)
                .tls
                .load(Ordering::Relaxed)
        )),
    ),
    (
        "cluster-announce-port",
        get_with!(|r| crate::cluster::get_cluster_hub(r.base_port)
            .announce_port
            .load(Ordering::Relaxed)
            .to_string()),
    ),
    (
        "cluster-announce-bus-port",
        get_with!(|r| crate::cluster::get_cluster_hub(r.base_port)
            .announce_bus_port
            .load(Ordering::Relaxed)
            .to_string()),
    ),
    (
        "acllog-max-len",
        get_with!(|r| crate::acl::get_acl_for_port(r.port)
            .read()
            .acllog_max_len
            .to_string()),
    ),
    (
        "acl-pubsub-default",
        get_with!(|r| if crate::acl::get_acl_for_port(r.port)
            .read()
            .acl_pubsub_default_all
        {
            "allchannels"
        } else {
            "resetchannels"
        }
        .to_string()),
    ),
    (
        "aclfile",
        get_with!(|r| path_or_empty(crate::acl::get_acl_for_port(r.port).read().aclfile.as_ref())),
    ),
    (
        "databases",
        get_with!(|_r| crate::config::databases_count().to_string()),
    ),
    (
        "loglevel",
        get_with!(|_r| crate::log::loglevel().to_string()),
    ),
    ("logfile", get_with!(|_r| crate::log::logfile())),
    (
        "log-format",
        get_with!(|_r| crate::log::log_format().to_string()),
    ),
    (
        "log-timestamp-format",
        get_with!(|_r| crate::log::log_timestamp_format().to_string()),
    ),
    (
        "idle-poll-us",
        get_with!(|_r| monoio::idle_poll_us().to_string()),
    ),
    (
        "dual-channel-replication-enabled",
        get_with!(|_r| yes_no(crate::replication::dual_channel_replication())),
    ),
    (
        "repl-parallel-flows",
        get_with!(|_r| yes_no(crate::replication::repl_parallel_flows())),
    ),
    (
        "cross-shard-strict",
        get_with!(|_r| yes_no(cross_shard_strict())),
    ),
    ("latency-tracking", get_flag!(LATENCY_TRACKING)),
    (
        "latency-tracking-info-percentiles",
        get_with!(|_r| latency_percentiles()
            .iter()
            .map(|p| format_percentile(*p))
            .collect::<Vec<_>>()
            .join(" ")),
    ),
    (
        "protected-mode",
        get_with!(|r| yes_no(crate::netsec::protected_mode(r.base_port))),
    ),
    ("daemonize", get_with!(|_r| "no".to_string())),
    (
        "enable-debug-command",
        get_with!(|r| crate::netsec::enable_debug_command(r.base_port)
            .name()
            .to_string()),
    ),
    (
        "enable-module-command",
        get_with!(|r| crate::netsec::enable_module_command(r.base_port)
            .name()
            .to_string()),
    ),
    (
        "maxmemory",
        get_with!(|r| crate::tiering::get_max_memory(r.base_port).to_string()),
    ),
    ("maxmemory-samples", get_num!(CONFIG_MAXMEMORY_SAMPLES)),
    (
        "auto-aof-rewrite-percentage",
        get_with!(|r| crate::aof::auto_rewrite_config(r.base_port)
            .percentage
            .load(Ordering::Relaxed)
            .to_string()),
    ),
    (
        "auto-aof-rewrite-min-size",
        get_with!(|r| crate::aof::auto_rewrite_config(r.base_port)
            .min_size
            .load(Ordering::Relaxed)
            .to_string()),
    ),
    ("lfu-log-factor", get_num!(crate::table::LFU_LOG_FACTOR)),
    ("lfu-decay-time", get_num!(crate::table::LFU_DECAY_TIME)),
    (
        "maxmemory-clients",
        get_locked_str!(CONFIG_MAXMEMORY_CLIENTS),
    ),
    ("maxmemory-policy", get_with!(|_r| get_max_memory_policy())),
    (
        "client-query-buffer-limit",
        get_num!(CONFIG_CLIENT_QUERY_BUFFER_LIMIT),
    ),
    (
        "repl-backlog-size",
        get_with!(|_r| crate::replication::repl_backlog_size().to_string()),
    ),
    (
        "save",
        get_with!(
            |r| crate::snapshot::format_save_points(&crate::config::save_points(r.base_port))
        ),
    ),
    ("backup-sealed-ttl", get_num!(CONFIG_BACKUP_SEALED_TTL)),
    ("backupdirname", get_locked_str!(CONFIG_BACKUPDIRNAME)),
    (
        "bind",
        get_with!(|r| crate::netsec::format_bind_spec(&crate::netsec::bind_addrs(r.base_port))),
    ),
    ("slaveof", get_locked_str!(CONFIG_SLAVEOF)),
    ("replicaof", get_locked_str!(CONFIG_SLAVEOF)),
    ("oom-score-adj", get_locked_str!(CONFIG_OOM_SCORE_ADJ)),
    (
        "oom-score-adj-values",
        get_locked_str!(CONFIG_OOM_SCORE_ADJ_VALUES),
    ),
    ("busy-reply-threshold", get_num!(CONFIG_LUA_TIME_LIMIT)),
    ("lua-time-limit", get_num!(CONFIG_LUA_TIME_LIMIT)),
    (
        "tiered-offload-threshold",
        get_with!(|r| crate::tiering::get_offload_threshold_pct(r.base_port).to_string()),
    ),
    (
        "tiered-upload-threshold",
        get_with!(|r| crate::tiering::get_upload_threshold_pct(r.base_port).to_string()),
    ),
    ("list-max-listpack-size", get_num!(LIST_MAX_LISTPACK_SIZE)),
    ("list-max-ziplist-size", get_num!(LIST_MAX_LISTPACK_SIZE)),
    ("hash-max-listpack-entries", get_num!(HASH_MAX_ENTRIES)),
    ("hash-max-ziplist-entries", get_num!(HASH_MAX_ENTRIES)),
    ("hash-max-listpack-value", get_num!(HASH_MAX_VALUE)),
    ("hash-max-ziplist-value", get_num!(HASH_MAX_VALUE)),
    (
        "stream-node-max-entries",
        get_num!(crate::table::STREAM_NODE_MAX_ENTRIES),
    ),
    (
        "stream-idmp-duration",
        get_num!(crate::table::STREAM_IDMP_DURATION),
    ),
    (
        "stream-idmp-maxsize",
        get_num!(crate::table::STREAM_IDMP_MAXSIZE),
    ),
    ("maxclients", get_with!(|_r| get_max_clients().to_string())),
    (
        "max-new-conns-per-sec",
        get_num!(crate::server::MAX_NEW_CONNS_PER_SEC),
    ),
    ("max-keys-scan-limit", get_num!(MAX_KEYS_SCAN_LIMIT)),
    (
        "slowlog-log-slower-than",
        get_num!(crate::slowlog::SLOWLOG_LOG_SLOWER_THAN),
    ),
    ("slowlog-max-len", get_num!(crate::slowlog::SLOWLOG_MAX_LEN)),
    (
        "commandlog-execution-slower-than",
        get_num!(crate::slowlog::SLOWLOG_LOG_SLOWER_THAN),
    ),
    (
        "commandlog-slow-execution-max-len",
        get_num!(crate::slowlog::SLOWLOG_MAX_LEN),
    ),
    (
        "commandlog-request-larger-than",
        get_num!(crate::slowlog::COMMANDLOG_REQUEST_LARGER_THAN),
    ),
    (
        "commandlog-large-request-max-len",
        get_num!(crate::slowlog::COMMANDLOG_LARGE_REQUEST_MAX_LEN),
    ),
    (
        "commandlog-reply-larger-than",
        get_num!(crate::slowlog::COMMANDLOG_REPLY_LARGER_THAN),
    ),
    (
        "commandlog-large-reply-max-len",
        get_num!(crate::slowlog::COMMANDLOG_LARGE_REPLY_MAX_LEN),
    ),
    (
        "slowlog-entry-max-argc",
        get_num!(crate::slowlog::SLOWLOG_ENTRY_MAX_ARGC),
    ),
    (
        "slowlog-entry-max-string-len",
        get_num!(crate::slowlog::SLOWLOG_ENTRY_MAX_STRING_LEN),
    ),
    (
        "client-output-buffer-limit",
        get_with!(|_r| format_client_output_buffer_limit_config()),
    ),
    (
        "requirepass",
        get_with!(|r| crate::acl::get_acl_for_port(r.port)
            .read()
            .requirepass
            .clone()
            .unwrap_or_default()),
    ),
    ("appendonly", get_with!(|r| yes_no(r.aof().is_some()))),
    (
        "aof-multipart",
        get_with!(|r| yes_no(crate::aof_manifest::layout_for(&r.db_dir).is_some())),
    ),
    (
        "appenddirname",
        get_with!(|r| crate::aof_manifest::layout_for(&r.db_dir)
            .as_ref()
            .and_then(|l| l.dir.file_name())
            .map_or("appendonlydir".to_string(), |n| n
                .to_string_lossy()
                .into_owned())),
    ),
    (
        "appendfilename",
        get_with!(|r| crate::aof_manifest::layout_for(&r.db_dir)
            .as_ref()
            .map_or("appendonly.aof".to_string(), |l| l.name.clone())),
    ),
    (
        "appendfsync",
        get_with!(|r| crate::aof::appendfsync_name(r.base_port).to_string()),
    ),
    (
        "cross-shard-spin",
        get_with!(|_r| crate::mailbox::cross_shard_spin().to_string()),
    ),
    (
        "aof-load-truncated",
        get_with!(|_r| yes_no(crate::aof::aof_load_truncated())),
    ),
    (
        "proto-max-bulk-len",
        get_with!(|_r| crate::resp::get_proto_max_bulk_len().to_string()),
    ),
    (
        "notify-keyspace-events",
        get_with!(|_r| get_notify_keyspace_events_str()),
    ),
    (
        "lazyfree-lazy-expire",
        get_with!(|_r| yes_no(crate::table::is_lazyfree_lazy_expire())),
    ),
    (
        "replica-lazy-flush",
        get_flag!(crate::router::REPLICA_LAZY_FLUSH),
    ),
    (
        "lazyfree-lazy-server-del",
        get_flag!(crate::table::LAZYFREE_LAZY_SERVER_DEL),
    ),
    (
        "latency-monitor-threshold",
        get_num!(LATENCY_MONITOR_THRESHOLD),
    ),
    ("tracking-table-max-keys", get_num!(TRACKING_TABLE_MAX_KEYS)),
    (
        "dir",
        get_with!(|r| std::fs::canonicalize(&r.db_dir)
            .unwrap_or_else(|_| r.db_dir.clone())
            .display()
            .to_string()),
    ),
    (
        "dbfilename",
        get_with!(|r| crate::config::dbfilename(r.base_port)),
    ),
    ("timeout", get_num!(CLIENT_IDLE_TIMEOUT_SECS)),
    ("tcp-keepalive", get_num!(TCP_KEEPALIVE_SECS)),
    (
        "stop-writes-on-bgsave-error",
        get_flag!(STOP_WRITES_ON_BGSAVE_ERROR),
    ),
    ("replica-read-only", get_flag!(REPLICA_READ_ONLY)),
    ("slave-read-only", get_flag!(REPLICA_READ_ONLY)),
    (
        "replica-serve-stale-data",
        get_flag!(REPLICA_SERVE_STALE_DATA),
    ),
    (
        "replica-ignore-maxmemory",
        get_flag!(REPLICA_IGNORE_MAXMEMORY),
    ),
    (
        "slave-ignore-maxmemory",
        get_flag!(REPLICA_IGNORE_MAXMEMORY),
    ),
    ("replica-priority", get_with!(|r| replica_priority(r))),
    ("slave-priority", get_with!(|r| replica_priority(r))),
    ("replica-announce-ip", get_with!(|r| replica_announce_ip(r))),
    ("slave-announce-ip", get_with!(|r| replica_announce_ip(r))),
    (
        "replica-announce-port",
        get_with!(|r| replica_announce_port(r)),
    ),
    (
        "slave-announce-port",
        get_with!(|r| replica_announce_port(r)),
    ),
    ("min-replicas-to-write", get_num!(MIN_REPLICAS_TO_WRITE)),
    ("min-slaves-to-write", get_num!(MIN_REPLICAS_TO_WRITE)),
    ("min-replicas-max-lag", get_num!(MIN_REPLICAS_MAX_LAG)),
    ("min-slaves-max-lag", get_num!(MIN_REPLICAS_MAX_LAG)),
    (
        "repl-backlog-ttl",
        get_num!(crate::replication::REPL_BACKLOG_TTL),
    ),
    (
        "repl-ping-replica-period",
        get_num!(crate::replication::REPL_PING_PERIOD),
    ),
    (
        "repl-ping-slave-period",
        get_num!(crate::replication::REPL_PING_PERIOD),
    ),
    (
        "repl-timeout",
        get_num!(crate::replication::REPL_TIMEOUT_SECS),
    ),
    (
        "repl-backpressure-threshold",
        get_num!(crate::replication::REPL_BACKPRESSURE_THRESHOLD),
    ),
    (
        "repl-backpressure-max-delay",
        get_num!(crate::replication::REPL_BACKPRESSURE_MAX_DELAY_MS),
    ),
    (
        "shutdown-timeout",
        get_num!(crate::replication::SHUTDOWN_TIMEOUT_SECS),
    ),
    (
        "repl-diskless-load",
        get_with!(|_r| crate::replication::repl_diskless_load_name().to_string()),
    ),
    (
        "cluster-slot-migration-write-pause-timeout",
        get_num!(crate::asm::WRITE_PAUSE_TIMEOUT_MS),
    ),
    (
        "cluster-slot-migration-handoff-max-lag-bytes",
        get_num!(crate::asm::HANDOFF_MAX_LAG_BYTES),
    ),
    (
        "cluster-slot-migration-sync-buffer-drain-timeout",
        get_num!(crate::asm::SYNC_BUFFER_DRAIN_TIMEOUT_MS),
    ),
    (
        "replica-full-sync-buffer-limit",
        get_num!(crate::asm::FULL_SYNC_BUFFER_LIMIT),
    ),
    (
        "repl-diskless-sync-delay",
        get_num!(crate::replication::REPL_DISKLESS_SYNC_DELAY),
    ),
    (
        "repl-diskless-sync",
        get_flag!(crate::replication::REPL_DISKLESS_SYNC),
    ),
    (
        "jemalloc-bg-thread",
        get_with!(|_r| yes_no(crate::allocator::background_thread_enabled())),
    ),
    (
        "cluster-link-sendbuf-limit",
        get_with!(|r| {
            crate::cluster::get_cluster_hub(r.base_port)
                .link_sendbuf_limit
                .load(Ordering::Relaxed)
                .to_string()
        }),
    ),
];

/// Parameters CONFIG GET reports only when named exactly, never for a
/// pattern (as Redis hides repl-rdb-channel from CONFIG GET *).
static HIDDEN_CONFIG_GETTERS: &[(&str, ConfigGetter)] = &[
    ("key-load-delay", get_num!(CONFIG_KEY_LOAD_DELAY)),
    ("rdb-key-save-delay", get_num!(RDB_KEY_SAVE_DELAY)),
    (
        "repl-rdb-channel",
        get_with!(|_r| yes_no(crate::replication::dual_channel_replication())),
    ),
];

fn replica_priority(r: &Router) -> String {
    crate::replication::cached_hub(r.base_port)
        .replica_priority
        .load(Ordering::Relaxed)
        .to_string()
}

fn replica_announce_ip(r: &Router) -> String {
    crate::replication::cached_hub(r.base_port)
        .announce_ip
        .read()
        .clone()
        .unwrap_or_default()
}

fn replica_announce_port(r: &Router) -> String {
    crate::replication::cached_hub(r.base_port)
        .announce_port
        .load(Ordering::Relaxed)
        .to_string()
}

/// The current value of config parameter `name` (lowercase), as CONFIG GET
/// reports it, or `None` when CONFIG GET doesn't know it.
pub(super) fn config_value_string(router: &Router, name: &str) -> Option<String> {
    if let Some(v) = CONFIG_GETTERS
        .iter()
        .chain(HIDDEN_CONFIG_GETTERS)
        .find(|(n, _)| *n == name)
        .map(|(_, get)| get(router))
    {
        return Some(v);
    }
    if crate::config::REDIS_CONFIG_NAMES.contains(&name) {
        return Some(get_compat_config_value(router.base_port, name));
    }
    None
}

#[inline(never)]
pub(super) fn write_config_get_reply(router: &Router, patterns: &[Bytes], out: &mut Vec<u8>) {
    let mut matched: Vec<(&str, String)> = Vec::new();
    let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();

    for pat in patterns {
        let pat_str = String::from_utf8_lossy(pat).to_lowercase();
        let is_exact = !pat_str.contains('*') && !pat_str.contains('?') && !pat_str.contains('[');
        for &(name, get) in CONFIG_GETTERS {
            if ((is_exact && pat_str == name)
                || (!is_exact && crate::pubsub::glob_match(pat_str.as_bytes(), name.as_bytes())))
                && seen.insert(name)
            {
                matched.push((name, get(router)));
            }
        }
        if is_exact {
            for &(name, get) in HIDDEN_CONFIG_GETTERS {
                if pat_str == name && seen.insert(name) {
                    matched.push((name, get(router)));
                }
            }
        }
        for &name in crate::config::REDIS_CONFIG_NAMES {
            if !is_exact && HIDDEN_CONFIG_GETTERS.iter().any(|(h, _)| *h == name) {
                continue;
            }
            if ((is_exact && pat_str == name)
                || (!is_exact && crate::pubsub::glob_match(pat_str.as_bytes(), name.as_bytes())))
                && seen.insert(name)
            {
                matched.push((name, get_compat_config_value(router.base_port, name)));
            }
        }
    }

    write_resp_map_len(out, matched.len());
    for (k, v) in matched {
        write_resp_bulk(out, k.as_bytes());
        write_resp_bulk(out, v.as_bytes());
    }
}

/// Why CONFIG SET refused a value.
enum SetError {
    /// Rendered as Redis's `CONFIG SET failed (possibly related to
    /// argument '<name>') - <reason>`.
    Failed(std::borrow::Cow<'static, str>),
    /// A complete error line, without the leading `-` and the CRLF.
    Line(std::borrow::Cow<'static, str>),
}

impl SetError {
    fn write(&self, name: &str, out: &mut Vec<u8>) {
        let line = match self {
            SetError::Failed(reason) => format!(
                "-ERR CONFIG SET failed (possibly related to argument '{}') - {}\r\n",
                err_arg(name),
                err_arg(reason)
            ),
            SetError::Line(line) => format!("-{}\r\n", err_arg(line)),
        };
        out.extend_from_slice(line.as_bytes());
    }
}

fn failed(reason: impl Into<std::borrow::Cow<'static, str>>) -> SetError {
    SetError::Failed(reason.into())
}

fn invalid_for(name: &str) -> SetError {
    SetError::Line(format!("ERR Invalid argument for CONFIG SET {name}").into())
}

const INVALID_ARGUMENT: SetError = SetError::Line(std::borrow::Cow::Borrowed(
    "ERR Invalid argument for CONFIG SET",
));

fn yes_no_arg(val: &str) -> Result<(), SetError> {
    if matches!(val.to_ascii_lowercase().as_str(), "yes" | "no") {
        Ok(())
    } else {
        Err(failed("argument must be 'yes' or 'no'"))
    }
}

/// CONFIG SET's first pass over one parameter: checks `val` without
/// applying it, so a bad value anywhere fails the whole command before
/// anything changes. Values only `apply_config_value` can check are
/// checked there (and rolled back).
fn validate_config_set_value(router: &Router, name: &str, val: &str) -> Result<(), SetError> {
    match name {
        "daemonize"
        | "logfile"
        | "databases"
        | "enable-debug-command"
        | "enable-module-command" => Err(failed("can't set immutable config")),
        // Redis 7 refuses these unless enable-protected-configs allows it:
        // pointing `dir` at a directory of the client's choosing is the
        // classic way to make a server write files there. rudis can't move
        // its data directory at run time either, so it always refuses.
        "dir" => Err(failed("can't set protected config")),
        "loglevel" => crate::log::validate_loglevel(val).map_err(failed),
        "log-format" => crate::log::validate_log_format(val).map_err(failed),
        "log-timestamp-format" => crate::log::validate_log_timestamp_format(val).map_err(failed),
        "repl-timeout" | "repl-ping-replica-period" | "repl-ping-slave-period" => {
            if val.parse::<u64>().is_ok_and(|v| v > 0) {
                Ok(())
            } else {
                Err(failed("argument must be greater than 0"))
            }
        }
        // appendonly is applied by the caller once every pair is valid (it
        // is async: see `Router::enable_aof`).
        "aof-load-truncated" | "appendonly" => yes_no_arg(val),
        "cross-shard-spin" => val
            .parse::<usize>()
            .map(drop)
            .map_err(|_| failed("argument must be a non-negative integer")),
        "appendfsync" => crate::aof::parse_appendfsync(val).map(drop).map_err(failed),
        "timeout" | "tcp-keepalive" | "replica-priority" | "slave-priority" => val
            .parse::<u64>()
            .map(drop)
            .map_err(|_| failed("argument couldn't be parsed into an integer")),
        "cluster-announce-ip" => {
            if val.is_empty() || crate::cluster::valid_announced_ip(val) {
                Ok(())
            } else {
                Err(failed(ANNOUNCE_IP_ERR))
            }
        }
        "replica-announce-port"
        | "slave-announce-port"
        | "cluster-announce-port"
        | "cluster-announce-bus-port" => val
            .parse::<u16>()
            .map(drop)
            .map_err(|_| failed("argument couldn't be parsed into an integer")),
        "replica-read-only"
        | "slave-read-only"
        | "replica-serve-stale-data"
        | "slave-serve-stale-data"
        | "replica-ignore-maxmemory"
        | "slave-ignore-maxmemory"
        | "stop-writes-on-bgsave-error"
        | "tls-cluster"
        | "protected-mode" => yes_no_arg(val),
        "dbfilename" => crate::config::validate_dbfilename(val).map_err(failed),
        "save" => crate::config::parse_save_points(val)
            .map(drop)
            .map_err(|_| failed("Invalid save parameters")),
        "bind" => match crate::netsec::parse_bind_spec(val) {
            Ok(requested) if requested == crate::netsec::bind_addrs(router.base_port) => Ok(()),
            Ok(_) => Err(failed(
                "changing bind at runtime is not supported; set it in the config file and restart",
            )),
            Err(_) => Err(failed("Failed to bind to specified addresses.")),
        },
        "maxmemory-clients" => match val.strip_suffix('%') {
            Some(pct) => match pct.parse::<i64>() {
                Ok(pct) if (0..=100).contains(&pct) => Ok(()),
                _ => Err(failed("percentage argument must be less or equal to 100")),
            },
            None if crate::tiering::parse_memory_bytes(val).is_none() => {
                Err(failed("invalid maxmemory-clients"))
            }
            None => Ok(()),
        },
        "client-query-buffer-limit" => match crate::tiering::parse_memory_bytes(val) {
            None => Err(failed("invalid client-query-buffer-limit")),
            Some(v) if v < MIN_CLIENT_QUERY_BUFFER_LIMIT => Err(failed(format!(
                "argument must be between {} and {} inclusive",
                MIN_CLIENT_QUERY_BUFFER_LIMIT,
                i64::MAX
            ))),
            Some(_) => Ok(()),
        },
        "port" => match val.parse::<u16>() {
            Ok(new_port) if new_port != 0 && new_port != router.port => {
                std::net::TcpListener::bind(("127.0.0.1", new_port))
                    .map(drop)
                    .map_err(|e| failed(format!("Unable to listen on this port: {e}")))
            }
            Ok(_) => Ok(()),
            Err(_) => Err(failed("Invalid argument")),
        },
        "proto-max-bulk-len" => match proto_max_bulk_len_arg(val) {
            Some(_) => Ok(()),
            None => Err(invalid_for(name)),
        },
        "maxmemory" => match crate::tiering::parse_memory_bytes(val) {
            Some(_) => Ok(()),
            None => Err(SetError::Line(
                "ERR CONFIG SET failed (Invalid argument for 'maxmemory')".into(),
            )),
        },
        "maxmemory-policy" => crate::config::validate_maxmemory_policy(val)
            .map(drop)
            .map_err(failed),
        "tiered-offload-threshold" | "tiered-upload-threshold" => {
            val.parse::<u64>().map(drop).map_err(|_| invalid_for(name))
        }
        "list-max-listpack-size" | "list-max-ziplist-size" => {
            val.parse::<i64>().map(drop).map_err(|_| INVALID_ARGUMENT)
        }
        "hash-max-listpack-entries"
        | "hash-max-ziplist-entries"
        | "hash-max-listpack-value"
        | "hash-max-ziplist-value" => val.parse::<usize>().map(drop).map_err(|_| INVALID_ARGUMENT),
        "stream-node-max-entries" => match val.parse::<usize>() {
            Ok(n) if n > 0 => Ok(()),
            Ok(_) => Err(SetError::Line(
                "ERR stream-node-max-entries must be a positive integer".into(),
            )),
            Err(_) => Err(INVALID_ARGUMENT),
        },
        "stream-idmp-duration" => match val.parse::<i64>() {
            Ok(n) if (1..=86400).contains(&n) => Ok(()),
            _ => Err(SetError::Line(
                "ERR stream-idmp-duration must be between 1 and 86400".into(),
            )),
        },
        "stream-idmp-maxsize" => match val.parse::<i64>() {
            Ok(n) if (1..=10000).contains(&n) => Ok(()),
            _ => Err(SetError::Line(
                "ERR stream-idmp-maxsize must be between 1 and 10000".into(),
            )),
        },
        "min-replicas-to-write"
        | "min-slaves-to-write"
        | "min-replicas-max-lag"
        | "min-slaves-max-lag" => val.parse::<u32>().map(drop).map_err(|_| invalid_for(name)),
        "slowlog-log-slower-than"
        | "commandlog-execution-slower-than"
        | "commandlog-request-larger-than"
        | "commandlog-reply-larger-than"
        | "latency-monitor-threshold" => {
            val.parse::<i64>().map(drop).map_err(|_| invalid_for(name))
        }
        "slowlog-max-len"
        | "commandlog-slow-execution-max-len"
        | "commandlog-large-request-max-len"
        | "commandlog-large-reply-max-len"
        | "maxclients"
        | "max-keys-scan-limit"
        | "tracking-table-max-keys" => val
            .parse::<usize>()
            .map(drop)
            .map_err(|_| invalid_for(name)),
        "max-new-conns-per-sec" => val.parse::<u64>().map(drop).map_err(|_| invalid_for(name)),
        "slowlog-entry-max-argc" => match val.parse::<usize>() {
            Ok(v) if v >= 2 => Ok(()),
            _ => Err(SetError::Line(
                "ERR argument must be between 2 and 2147483647".into(),
            )),
        },
        "slowlog-entry-max-string-len" => match val.parse::<usize>() {
            Ok(v) if v >= 1 => Ok(()),
            _ => Err(SetError::Line(
                "ERR argument must be between 1 and 2147483647".into(),
            )),
        },
        // Applies the limits as it checks them.
        "client-output-buffer-limit" => set_client_output_buffer_limit_str(val)
            .map_err(|e| SetError::Line(e.trim_start_matches('-').trim_end_matches("\r\n").into())),
        "oom-score-adj" => oom_score_adj_target(val, &[0; 3], 0, false)
            .map(drop)
            .map_err(failed),
        "oom-score-adj-values" => parse_oom_score_adj_values(val).map(drop).map_err(failed),
        "maxmemory-samples" => maxmemory_samples_arg(val).map(drop).map_err(failed),
        "client-default-resp" => parse_client_default_resp(val).map(drop).map_err(|_| {
            SetError::Line(
                "ERR Invalid argument for CONFIG SET client-default-resp (must be 2 or 3)".into(),
            )
        }),
        "cluster-allow-reads-when-down" => parse_config_bool(name, val)
            .map(drop)
            .map_err(|_| invalid_for(name)),
        _ => Ok(()),
    }
}

/// Redis parameters rudis has no setting for (from Redis 7.4's config.c and
/// the Redis 8 test suite): CONFIG SET accepts them and ignores the value,
/// so clients and scripts written for Redis keep working. A name neither
/// here nor in CONFIG GET's tables is refused, as Redis refuses it. Sorted.
static REDIS_ONLY_CONFIGS: &[&str] = &[
    "active-defrag-cycle-max",
    "active-defrag-cycle-min",
    "active-defrag-ignore-bytes",
    "active-defrag-max-scan-fields",
    "active-defrag-threshold-lower",
    "active-defrag-threshold-upper",
    "active-expire-effort",
    "activedefrag",
    "activerehashing",
    "always-show-logo",
    "aof-disable-auto-gc",
    "aof-rewrite-cpulist",
    "aof-rewrite-incremental-fsync",
    "aof-timestamp-enabled",
    "aof-use-rdb-preamble",
    "aof_rewrite_cpulist",
    "array-slice-size",
    "array-sparse-kmax",
    "array-sparse-kmin",
    "bgsave-cpulist",
    "bgsave_cpulist",
    "bind-source-addr",
    "bio-cpulist",
    "bio_cpulist",
    "cluster-allow-pubsubshard-when-down",
    "cluster-announce-tls-port",
    "cluster-compatibility-sample-ratio",
    "cluster-enabled",
    "cluster-link-sendbuf-limit",
    "cluster-migration-barrier",
    "cluster-ping-interval",
    "cluster-port",
    "cluster-replica-no-failover",
    "cluster-slave-no-failover",
    "cluster-slave-validity-factor",
    "crash-log-enabled",
    "crash-memcheck-enabled",
    "disable-thp",
    "dynamic-hz",
    "enable-protected-configs",
    "hash-max-template-entries",
    "hash-min-template-entries",
    "hash-rdb-load-min-template-entries",
    "hash-rdb-load-template-disassembly-threshold",
    "hide-user-data-from-log",
    "hll-sparse-max-bytes",
    "hz",
    "ignore-warnings",
    "io-threads",
    "io-threads-do-reads",
    "jemalloc-bg-thread",
    "key-memory-histograms",
    "lazyexpire-nested-arbitrary-keys",
    "lazyfree-lazy-eviction",
    "lazyfree-lazy-user-del",
    "lazyfree-lazy-user-flush",
    "list-compress-depth",
    "loading-process-events-interval-bytes",
    "locale-collate",
    "lookahead",
    "masterauth",
    "masteruser",
    "max-new-connections-per-cycle",
    "max-new-tls-connections-per-cycle",
    "maxmemory-eviction-tenacity",
    "pidfile",
    "prefetch-batch-max-size",
    "proc-title-template",
    "propagation-error-behavior",
    "rdb-del-sync-files",
    "rdb-save-incremental-fsync",
    "rdbchecksum",
    "rdbcompression",
    "repl-disable-tcp-nodelay",
    "repl-diskless-sync-max-replicas",
    "replica-announced",
    "replica-ignore-disk-write-errors",
    "req-res-logfile",
    "sanitize-dump-payload",
    "server-cpulist",
    "server_cpulist",
    "set-max-intset-entries",
    "set-max-listpack-entries",
    "set-max-listpack-value",
    "set-proc-title",
    "shutdown-on-sigint",
    "shutdown-on-sigterm",
    "slave-lazy-flush",
    "slave-serve-stale-data",
    "socket-mark-id",
    "stream-node-max-bytes",
    "supervised",
    "syslog-enabled",
    "syslog-facility",
    "syslog-ident",
    "tcp-backlog",
    "tls-auth-clients-user",
    "tls-ca-cert-dir",
    "tls-ciphers",
    "tls-ciphersuites",
    "tls-client-cert-file",
    "tls-client-key-file",
    "tls-client-key-file-pass",
    "tls-dh-params-file",
    "tls-groups",
    "tls-key-file-pass",
    "tls-port",
    "tls-prefer-server-ciphers",
    "tls-protocols",
    "tls-replication",
    "tls-session-cache-size",
    "tls-session-cache-timeout",
    "tls-session-caching",
    "unixsocket",
    "unixsocketperm",
    "use-exit-on-panic",
    "watchdog-period",
    "zset-max-listpack-entries",
    "zset-max-listpack-value",
    "zset-max-ziplist-entries",
    "zset-max-ziplist-value",
];

/// Whether CONFIG SET knows `name` (lowercase).
fn config_set_known(name: &str) -> bool {
    CONFIG_GETTERS
        .iter()
        .chain(HIDDEN_CONFIG_GETTERS)
        .any(|(n, _)| *n == name)
        || REDIS_ONLY_CONFIGS.binary_search(&name).is_ok()
        || crate::config::REDIS_CONFIG_NAMES.contains(&name)
}

pub(super) fn apply_config_set_pairs(router: &Router, pairs: &[(Bytes, Bytes)], out: &mut Vec<u8>) {
    // Phase 1: Validate all pairs and check for duplicates before applying any change
    let mut seen_canonical: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (param, val) in pairs {
        let p_str = String::from_utf8_lossy(param).to_lowercase();
        let val_str = String::from_utf8_lossy(val);
        if !config_set_known(&p_str) {
            out.extend_from_slice(b"-ERR Unknown option or number of arguments for CONFIG SET - '");
            out.extend_from_slice(
                String::from_utf8_lossy(param)
                    .replace(['\r', '\n'], " ")
                    .as_bytes(),
            );
            out.extend_from_slice(b"'\r\n");
            return;
        }
        let canonical = match p_str.as_str() {
            "busy-reply-threshold" | "lua-time-limit" => "lua-time-limit",
            "slaveof" | "replicaof" => "replicaof",
            "slave-read-only" | "replica-read-only" => "replica-read-only",
            "slave-serve-stale-data" | "replica-serve-stale-data" => "replica-serve-stale-data",
            "slave-ignore-maxmemory" | "replica-ignore-maxmemory" => "replica-ignore-maxmemory",
            "slave-priority" | "replica-priority" => "replica-priority",
            "slave-announce-ip" | "replica-announce-ip" => "replica-announce-ip",
            "slave-announce-port" | "replica-announce-port" => "replica-announce-port",
            "min-slaves-to-write" | "min-replicas-to-write" => "min-replicas-to-write",
            "min-slaves-max-lag" | "min-replicas-max-lag" => "min-replicas-max-lag",
            "hash-max-ziplist-entries" | "hash-max-listpack-entries" => "hash-max-listpack-entries",
            "list-max-ziplist-size" | "list-max-listpack-size" => "list-max-listpack-size",
            "hash-max-ziplist-value" | "hash-max-listpack-value" => "hash-max-listpack-value",
            other => other,
        };
        if !seen_canonical.insert(canonical.to_string()) {
            out.extend_from_slice(
                b"-ERR Cannot set duplicate config parameters in a single CONFIG SET call\r\n",
            );
            return;
        }

        if let Err(e) = validate_config_set_value(router, &p_str, &val_str) {
            e.write(&p_str, out);
            return;
        }
    }

    // Phase 2: Apply all validated config parameters. Some values are only
    // checked by `apply_config_value`; on such an error the parameters
    // already applied get their previous values back and the command
    // fails, so CONFIG SET is all-or-nothing as in Redis.
    //
    // TLS parameters (`tls-cert-file`, `tls-key-file`, `tls-ca-cert-file`,
    // `tls-auth-clients`) are applied together in one batch so rotating both
    // cert and key in a single CONFIG SET does not hit a transient mismatch.
    let is_tls_param = |p: &str| {
        matches!(
            p,
            "tls-cert-file" | "tls-key-file" | "tls-ca-cert-file" | "tls-auth-clients"
        )
    };
    let mut tls_updates: Vec<(String, String)> = Vec::new();
    let mut applied: Vec<(String, Option<String>)> = Vec::new();
    for (param, val) in pairs {
        let p_str = String::from_utf8_lossy(param).to_lowercase();
        let val_str = String::from_utf8_lossy(val);
        if is_tls_param(&p_str) {
            tls_updates.push((p_str, val_str.into_owned()));
            continue;
        }
        let old = config_value_string(router, &p_str);
        if let Err(e) = apply_config_value(router.port, router.base_port, &p_str, &val_str) {
            for (name, old) in applied.iter().rev() {
                if let Some(old) = old {
                    let _ = apply_config_value(router.port, router.base_port, name, old);
                }
            }
            let msg = if e.starts_with("ERR ") {
                e
            } else {
                format!(
                    "ERR CONFIG SET failed (possibly related to argument '{}') - {}",
                    err_arg(&p_str),
                    e
                )
            };
            out.extend_from_slice(b"-");
            out.extend_from_slice(msg.replace(['\r', '\n'], " ").as_bytes());
            out.extend_from_slice(b"\r\n");
            return;
        }
        applied.push((p_str, old));
    }
    if !tls_updates.is_empty() {
        let refs: Vec<(&str, &str)> = tls_updates
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        if let Err(e) = crate::tls::apply_tls_config_batch(router.base_port, &refs) {
            for (name, old) in applied.iter().rev() {
                if let Some(old) = old {
                    let _ = apply_config_value(router.port, router.base_port, name, old);
                }
            }
            let first_param = tls_updates[0].0.as_str();
            let msg = if e.starts_with("ERR ") {
                e
            } else {
                format!(
                    "ERR CONFIG SET failed (possibly related to argument '{}') - {}",
                    err_arg(first_param),
                    e
                )
            };
            out.extend_from_slice(b"-");
            out.extend_from_slice(msg.replace(['\r', '\n'], " ").as_bytes());
            out.extend_from_slice(b"\r\n");
            return;
        }
    }
    // A lower client memory limit evicts before CONFIG SET replies, as in
    // Redis, from fresh readings of this shard's clients (the others'
    // come from their shards' periodic measurement).
    if applied
        .iter()
        .any(|(n, _)| n == "maxmemory-clients" || n == "maxmemory")
    {
        let limit = maxmemory_clients_limit(router.base_port);
        if limit > 0 {
            SHARD_CLIENTS.with(|c| {
                if let Some(reg) = c.borrow().as_ref() {
                    measure_client_memory(reg, router.port, &router.pubsub.borrow());
                }
            });
            evict_clients(router.base_port, limit);
        }
    }
    for (name, _) in &applied {
        if let Some(bit) = crate::autotune::param_override_bit(name) {
            crate::autotune::mark_user_override(bit);
        }
    }
    out.extend_from_slice(b"+OK\r\n");
}

/// A flag as CONFIG GET reports it.
pub(super) fn yes_no(on: bool) -> String {
    if on { "yes" } else { "no" }.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::rc::Rc;

    fn test_router(port: u16) -> Router {
        let local_db = Rc::new(RefCell::new(ShardDb::new(port).with_shard(0)));
        let pubsub = Rc::new(RefCell::new(crate::pubsub::PubSubHub::new()));
        let aof_slot = crate::aof::AofSlot::default();
        Router::new(
            0,
            1,
            port,
            local_db,
            Vec::new(),
            aof_slot,
            pubsub,
            std::env::temp_dir(),
        )
    }

    #[test]
    fn test_config_roundtrip_storm_and_keys_scan_limits() {
        static TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
        let _guard = TEST_LOCK.lock();

        let prev_conns = crate::server::max_new_conns_per_sec();
        let prev_keys = max_keys_scan_limit();

        let router = test_router(63991);

        // CONFIG SET max-new-conns-per-sec 250
        let mut out = Vec::new();
        apply_config_set_pairs(
            &router,
            &[(
                Bytes::from_static(b"max-new-conns-per-sec"),
                Bytes::from_static(b"250"),
            )],
            &mut out,
        );
        assert_eq!(out, b"+OK\r\n");
        assert_eq!(crate::server::max_new_conns_per_sec(), 250);
        assert_eq!(
            config_value_string(&router, "max-new-conns-per-sec").as_deref(),
            Some("250")
        );

        // CONFIG SET max-keys-scan-limit 5000
        out.clear();
        apply_config_set_pairs(
            &router,
            &[(
                Bytes::from_static(b"max-keys-scan-limit"),
                Bytes::from_static(b"5000"),
            )],
            &mut out,
        );
        assert_eq!(out, b"+OK\r\n");
        assert_eq!(max_keys_scan_limit(), 5000);
        assert_eq!(
            config_value_string(&router, "max-keys-scan-limit").as_deref(),
            Some("5000")
        );

        // Invalid values must be rejected cleanly.
        out.clear();
        apply_config_set_pairs(
            &router,
            &[(
                Bytes::from_static(b"max-keys-scan-limit"),
                Bytes::from_static(b"-5"),
            )],
            &mut out,
        );
        assert!(
            out.starts_with(b"-ERR"),
            "got: {:?}",
            String::from_utf8_lossy(&out)
        );
        assert_eq!(max_keys_scan_limit(), 5000);

        out.clear();
        apply_config_set_pairs(
            &router,
            &[(
                Bytes::from_static(b"max-new-conns-per-sec"),
                Bytes::from_static(b"notanumber"),
            )],
            &mut out,
        );
        assert!(
            out.starts_with(b"-ERR"),
            "got: {:?}",
            String::from_utf8_lossy(&out)
        );
        assert_eq!(crate::server::max_new_conns_per_sec(), 250);

        // CONFIG GET replies include both values.
        out.clear();
        write_config_get_reply(
            &router,
            &[
                Bytes::from_static(b"max-new-conns-per-sec"),
                Bytes::from_static(b"max-keys-scan-limit"),
            ],
            &mut out,
        );
        let reply = String::from_utf8_lossy(&out);
        assert!(reply.contains("max-new-conns-per-sec"), "{reply}");
        assert!(reply.contains("250"), "{reply}");
        assert!(reply.contains("max-keys-scan-limit"), "{reply}");
        assert!(reply.contains("5000"), "{reply}");

        crate::server::set_max_new_conns_per_sec(prev_conns);
        set_max_keys_scan_limit(prev_keys);
    }

    #[monoio::test]
    #[allow(clippy::await_holding_lock)]
    async fn test_keys_command_scan_budget_guard() {
        static TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
        let _guard = TEST_LOCK.lock();

        let prev_keys = max_keys_scan_limit();
        let router = test_router(63992);
        {
            let mut db = router.local_db.borrow_mut();
            for i in 0..10 {
                db.set(
                    Bytes::from(format!("k:{i}")),
                    Bytes::from_static(b"v"),
                    None,
                );
            }
        }
        let reg = RefCell::new(hashbrown::HashMap::<u64, ClientInfo>::new());
        let mut asking = false;
        let mut authenticated = true;
        let mut auth_user = "default".to_string();

        // With limit=0 (unlimited), KEYS * returns all 10 keys.
        set_max_keys_scan_limit(0);
        let mut out = Vec::new();
        execute_command(
            Command::Keys(Bytes::from_static(b"*")),
            &router,
            1,
            &reg,
            &mut out,
            &mut asking,
            &mut authenticated,
            &mut auth_user,
        )
        .await;
        let reply = String::from_utf8_lossy(&out);
        assert!(reply.starts_with("*10\r\n"), "got: {reply}");

        // With limit=5 (< 10 keys), KEYS * trips the guard cleanly.
        let trips_before = keys_scan_guard_trips();
        set_max_keys_scan_limit(5);
        out.clear();
        execute_command(
            Command::Keys(Bytes::from_static(b"*")),
            &router,
            1,
            &reg,
            &mut out,
            &mut asking,
            &mut authenticated,
            &mut auth_user,
        )
        .await;
        let reply = String::from_utf8_lossy(&out);
        assert!(
            reply.starts_with("-ERR KEYS scan limit exceeded"),
            "got: {reply}"
        );
        assert_eq!(keys_scan_guard_trips(), trips_before + 1);

        // With limit=10 (== 10 keys), KEYS * is permitted.
        set_max_keys_scan_limit(10);
        out.clear();
        execute_command(
            Command::Keys(Bytes::from_static(b"*")),
            &router,
            1,
            &reg,
            &mut out,
            &mut asking,
            &mut authenticated,
            &mut auth_user,
        )
        .await;
        let reply = String::from_utf8_lossy(&out);
        assert!(reply.starts_with("*10\r\n"), "got: {reply}");
        assert_eq!(keys_scan_guard_trips(), trips_before + 1);

        set_max_keys_scan_limit(prev_keys);
    }
}
