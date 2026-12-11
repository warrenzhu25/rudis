use super::*;
use crate::errors;
mod bitmap;
mod cluster;
mod connection;
mod crdt;
mod hash;
mod hyperloglog;
mod json;
mod keys;
mod list;
mod memcached;
mod other;
mod pubsub;
mod scripting;
mod search;
mod server;
mod set;
mod stream;
mod string;
mod zset;
use std::sync::atomic;

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_command_inner(
    cmd: Command,
    raw_argv: Option<crate::resp::RawArgv>,
    stat_slot: Option<u16>,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
    asking: &mut bool,
    authenticated: &mut bool,
    auth_user: &mut String,
) -> bool {
    let mut initial_reply_mode = crate::resp::ClientReplyMode::On;
    let mut client_stats = None;
    if let Some(client) = client_registry.borrow().get(&client_id) {
        CURRENT_CLIENT_RESP3.set(client.is_resp3);
        CURRENT_DB.set(client.db);
        initial_reply_mode = client.reply_mode;
        client_stats = Some(client.stats.clone());
    }
    if crate::shard::aof_image_active() {
        // The router's fast paths change this shard's keys directly.
        aof_image_before_command(&router.local_db.borrow(), &cmd, |k| {
            router.target_shard(k) == router.shard_id
        });
    }
    router.local_db.borrow_mut().select_db(CURRENT_DB.get());
    struct ExecutingClientGuard {
        prev_local: u64,
        prev_exec: u64,
        stats: Option<std::sync::Arc<ClientStats>>,
    }
    impl Drop for ExecutingClientGuard {
        fn drop(&mut self) {
            CURRENT_CLIENT_ID.set(self.prev_local);
            EXECUTING_CLIENT_ID.set(self.prev_exec);
            if let Some(ref st) = self.stats {
                st.tot_cmds.fetch_add(1, atomic::Ordering::Relaxed);
            }
        }
    }
    let _exec_client_guard = ExecutingClientGuard {
        prev_local: CURRENT_CLIENT_ID.replace(client_id),
        prev_exec: EXECUTING_CLIENT_ID.replace(client_id),
        stats: client_stats,
    };

    let is_caching_or_trackinginfo = matches!(
        cmd,
        Command::Client(ClientSubcommand::Caching(_) | ClientSubcommand::TrackingInfo)
            | Command::Multi
    );
    struct CachingResetGuard {
        port: u16,
        client_id: u64,
        should_reset: bool,
    }
    impl Drop for CachingResetGuard {
        fn drop(&mut self) {
            if self.should_reset && HAS_TRACKING_CLIENTS.load(atomic::Ordering::Relaxed) {
                reset_client_caching(self.port, self.client_id);
            }
        }
    }
    let _caching_guard = CachingResetGuard {
        port: router.port,
        client_id,
        should_reset: !is_caching_or_trackinginfo,
    };

    if crate::asm::any_write_pause() && counts_as_running_write(&cmd) {
        crate::asm::wait_write_pause(router.base_port, &cmd).await;
    }
    let _write_running = wait_if_client_paused(router.port, client_id, &cmd).await;
    let _rb_guard = if should_guard_rebalance(&cmd) {
        Some(crate::router::acquire_rebalance_inflight(router.shard_id).await)
    } else {
        if !is_rebalance_slot_cmd(&cmd) {
            crate::router::wait_if_rebalance_paused().await;
        }
        None
    };
    if !allowed_while_busy(&cmd)
        && let Some(busy) = crate::scripting::busy_script_reply(router.port)
    {
        out.extend_from_slice(busy);
        return false;
    }
    if has_monitor_clients() && !matches!(cmd, Command::Monitor | Command::Reset | Command::Quit) {
        let addr_s = client_registry
            .borrow()
            .get(&client_id)
            .map(|c| c.addr.to_string())
            .unwrap_or_default();
        let monitor_argv = monitor_argv(raw_argv.as_ref(), &cmd);
        broadcast_monitor(router.port, &addr_s, &monitor_argv);
    }
    // Also feeds LATENCY HISTOGRAM, all in thread-local state.
    crate::scripting::SCRIPT_RECORDED_ERROR.set(false);
    let stat_start = (!may_block(&cmd)).then(crate::cycleclock::now);
    let cmd_stat_guard = CmdStatGuard {
        name: stat_cmd_name(&cmd),
        start: stat_start,
        port: router.port,
        client_id,
        rejected: std::cell::Cell::new(false),
        slot: stat_slot,
        hot: crate::hotkeys::active().then(|| hotkeys_command_info(&cmd)),
    };
    if cmd.is_write_command() && !dirty_counted_on_change(&cmd) {
        crate::snapshot::note_write();
    }

    let slow_threshold = crate::slowlog::SLOWLOG_LOG_SLOWER_THAN.load(atomic::Ordering::Relaxed);
    let lat_threshold = LATENCY_MONITOR_THRESHOLD.load(atomic::Ordering::Relaxed);
    let skip_slowlog = matches!(cmd, Command::Quit | Command::Exec | Command::Commandlog(_))
        || (slow_threshold >= 10_000 && matches!(cmd, Command::Mset(_) | Command::Mget(_)));
    let (cmd_for_slowlog, exec_start) =
        if (slow_threshold >= 0 && !skip_slowlog) || lat_threshold > 0 {
            (
                Some(cmd.clone()),
                Some(stat_start.unwrap_or_else(crate::cycleclock::now)),
            )
        } else {
            (None, None)
        };
    struct SlowlogTracker<'a> {
        cmd: Option<Command>,
        /// The command's arguments as sent, for its log entries.
        raw_argv: Option<crate::resp::RawArgv>,
        start: Option<u64>,
        threshold: i64,
        skip_slowlog: bool,
        reply_bytes: usize,
        client_id: u64,
        client_registry: &'a RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    }
    impl<'a> Drop for SlowlogTracker<'a> {
        fn drop(&mut self) {
            if let (Some(cmd), Some(start)) = (self.cmd.take(), self.start.take()) {
                let duration_us = crate::cycleclock::micros_since(start);
                let duration_ms = duration_us / 1000;
                if duration_ms > 0 {
                    record_latency_event("command", duration_ms);
                }
                if !self.skip_slowlog {
                    let req_thresh = crate::slowlog::COMMANDLOG_REQUEST_LARGER_THAN
                        .load(atomic::Ordering::Relaxed);
                    let rep_thresh = crate::slowlog::COMMANDLOG_REPLY_LARGER_THAN
                        .load(atomic::Ordering::Relaxed);
                    let is_slow = self.threshold >= 0 && duration_us >= self.threshold as u64;
                    let is_large_rep = rep_thresh >= 0 && (self.reply_bytes as i64) >= rep_thresh;
                    // Only materialize `shown_argv` (which re-scans the raw RESP
                    // frame and allocates a Vec<Bytes>) when this command could
                    // actually exceed `req_thresh` (checked in O(1) via the wire
                    // frame upper bound) or tripped slowlog / large-reply.
                    let mut raw_opt: Option<Option<Vec<Bytes>>> = None;
                    let req_bytes = if req_thresh >= 0
                        && self
                            .raw_argv
                            .as_ref()
                            .is_none_or(|a| (a.upper_bound_bytes() as i64) >= req_thresh)
                    {
                        let raw = shown_argv(self.raw_argv.as_ref(), &cmd);
                        let b = raw.as_ref().map_or_else(
                            || crate::slowlog::estimate_command_request_bytes(&cmd),
                            |r| r.iter().map(|a| a.len()).sum(),
                        );
                        raw_opt = Some(raw);
                        ((b as i64) >= req_thresh).then_some(b)
                    } else {
                        None
                    };
                    if is_slow || is_large_rep || req_bytes.is_some() {
                        let raw =
                            raw_opt.unwrap_or_else(|| shown_argv(self.raw_argv.as_ref(), &cmd));
                        let _raw = crate::slowlog::RawArgvScope::set(raw);
                        let (addr_str, name_str) =
                            if let Some(c) = self.client_registry.borrow().get(&self.client_id) {
                                (c.addr.to_string(), c.name.clone().unwrap_or_default())
                            } else {
                                ("".to_string(), "".to_string())
                            };
                        if is_slow {
                            crate::slowlog::log_command_if_slow(
                                &cmd,
                                duration_us,
                                &addr_str,
                                &name_str,
                            );
                        }
                        if let Some(b) = req_bytes {
                            crate::slowlog::log_command_if_large_request(
                                &cmd, b, &addr_str, &name_str,
                            );
                        }
                        if is_large_rep {
                            crate::slowlog::log_command_if_large_reply(
                                &cmd,
                                self.reply_bytes,
                                &addr_str,
                                &name_str,
                            );
                        }
                    }
                }
            }
        }
    }
    let mut _slowlog_guard = SlowlogTracker {
        raw_argv: if cmd_for_slowlog.is_some() {
            raw_argv
        } else {
            None
        },
        cmd: cmd_for_slowlog,
        start: exec_start,
        threshold: slow_threshold,
        skip_slowlog,
        reply_bytes: 0,
        client_id,
        client_registry,
    };

    let error_stat_start = out.len();
    let is_client_reply_cmd = matches!(cmd, Command::Client(ClientSubcommand::Reply(_)));
    // Set once the command reaches the point where CLIENT REPLY OFF/SKIP
    // applies; its reply is then dropped after the body below.
    let mut reply_mode_start: Option<usize> = None;
    // The body runs as an async block so that its many early `return`s
    // leave only the block, and the reply post-processing below sees `out`
    // through the normal borrow (it used to be done by drop guards holding
    // a raw pointer to `out`, aliasing the live `&mut`).
    let ret: bool = async {

    CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = auth_user.clone());

    // Before the auth checks, as in Redis' processCommand.
    if let Some(reply) =
        protected_command_denied(&cmd, router.base_port, client_id, client_registry)
    {
        cmd_stat_guard.rejected.set(true);
        out.extend_from_slice(reply);
        return false;
    }

    if MIN_REPLICAS_TO_WRITE.load(atomic::Ordering::Relaxed) > 0
        && cmd.is_write_command()
        && not_enough_good_replicas(router.base_port)
    {
        cmd_stat_guard.rejected.set(true);
        out.extend_from_slice(b"-NOREPLICAS Not enough good replicas to write.\r\n");
        return false;
    }

    if !*authenticated
        && !matches!(
            cmd,
            Command::Auth { .. } | Command::Hello { .. } | Command::Quit
        )
    {
        cmd_stat_guard.rejected.set(true);
        out.extend_from_slice(b"-NOAUTH Authentication required.\r\n");
        return false;
    }

    if *authenticated
        && let Some(err) = acl_denied(router.port, auth_user, &cmd)
    {
        cmd_stat_guard.rejected.set(true);
        out.extend_from_slice(&err);
        return false;
    }

    if let Command::Asking = cmd {
        *asking = true;
        out.extend_from_slice(b"+OK\r\n");
        return false;
    }

    let is_asking = *asking || matches!(cmd, Command::Restore { asking: true, .. });
    *asking = false;

    if router.cluster_enabled {
        let keys = cmd_keys(&cmd);
        if keys.len() > 1 {
            let first_slot = key_slot(keys[0]);
            for k in &keys[1..] {
                if key_slot(k) != first_slot {
                    out.extend_from_slice(
                        RESP_ERR_CROSSSLOT,
                    );
                    return false;
                }
            }
        }
    } else if cross_shard_strict()
        && router.num_shards > 1
        && keys_on_several_shards(cmd_keys(&cmd), router.num_shards)
    {
        out.extend_from_slice(RESP_ERR_CROSSSLOT);
        return false;
    }

    if (router.cluster_enabled
        || router.has_slot_states()
        || crate::cluster::has_active_cluster(router.base_port))
        && cluster_redirects(&cmd, router, is_asking, client_id, client_registry, out).await
    {
        return false;
    }

    if crate::replication::is_loading(router.base_port)
        && (!allowed_while_loading(&cmd)
            || (crate::replication::is_startup_loading(router.base_port)
                && refused_during_startup_load(&cmd)))
        && !crate::replication::wait_out_short_load(router.base_port).await
    {
        out.extend_from_slice(b"-LOADING Redis is loading the dataset in memory\r\n");
        return false;
    }
    if crate::replication::is_async_loading(router.base_port) && refused_during_async_load(&cmd) {
        out.extend_from_slice(b"-LOADING Redis is loading the dataset in memory\r\n");
        return false;
    }

    if let Some(err) = persistence_misconf(router)
        && (cmd.is_write_command() || crate::aof::command_to_resp(&cmd).is_some())
    {
        out.extend_from_slice(err.as_bytes());
        return false;
    }

    if !in_tx(client_id)
        && let Some(reason) = masterdown_refuses(router, &cmd)
    {
        out.push(b'-');
        out.extend_from_slice(reason);
        return false;
    }

    // Not for a command of a running EXEC: like Redis, those passed the
    // check when queued, and run even after a REPLICAOF in the same EXEC.
    if crate::replication::HAS_SLAVE_INSTANCE.load(atomic::Ordering::Relaxed)
        && REPLICA_READ_ONLY.load(atomic::Ordering::Relaxed)
        && crate::replication::cached_hub(router.base_port).is_slave()
        && (cmd.is_write_command() || crate::aof::command_to_resp(&cmd).is_some())
        && !in_tx(client_id)
    {
        cmd_stat_guard.rejected.set(true);
        out.extend_from_slice(b"-READONLY You can't write against a read only replica.\r\n");
        return false;
    }

    // Enforce maxmemory: evict or return OOM if memory limit is exceeded.
    // Like Redis, a replica with `replica-ignore-maxmemory` (the default)
    // leaves that to its master, whose evictions reach it as DELs.
    let max_mem = router
        .tier_stats
        .max_memory
        .load(atomic::Ordering::Relaxed);
    if max_mem > 0 && !maxmemory_ignored_as_replica(router.base_port) {
        let policy = get_max_memory_policy();
        if policy != "noeviction" {
            if !matches!(
                cmd,
                Command::ConfigGet(_) | Command::ConfigSet { .. } | Command::Info(_)
            ) {
                let under = router
                    .evict_until_under_maxmemory(max_mem as usize, &policy, client_id, out)
                    .await;
                if !under && cmd.is_write_command() && !cmd.allows_oom() {
                    cmd_stat_guard.rejected.set(true);
                    log_oom_rejection(max_mem, &policy);
                    out.extend_from_slice(
                        RESP_ERR_OOM,
                    );
                    return false;
                }
            }
        } else if cmd.is_write_command() && !cmd.allows_oom() {
            // noeviction never deletes data, but values may still be offloaded
            // to the NVMe tier; reject only while the server stays over the
            // limit (other shards' published usage, refreshed when it says
            // "over") after the tier had a chance to make room.
            let over = router.over_maxmemory_checked().await && {
                router.check_auto_tier().await;
                router.over_maxmemory()
            };
            if over {
                cmd_stat_guard.rejected.set(true);
                log_oom_rejection(max_mem, &policy);
                out.extend_from_slice(
                    RESP_ERR_OOM,
                );
                return false;
            }
        }
    }

    reply_mode_start = Some(out.len());

    match cmd {
        Command::Get(key) => {
            let (target, key_hash) = router.target_shard_and_hash(&key);
            let cur_db = CURRENT_DB.get();
            if target != router.shard_id
                && crate::hot_cache::lookup_resp_into(
                    router.base_port,
                    cur_db,
                    key.as_ref(),
                    key_hash,
                    out,
                )
            {
                record_client_read(router.port, client_id, key.as_ref());
                return false;
            }
            let promote_epoch = if target != router.shard_id
                && crate::hot_cache::sample_remote_get(key_hash)
            {
                Some(crate::hot_cache::begin_promote(key_hash))
            } else {
                None
            };
            let val = if target == router.shard_id {
                router.get_local_checked(&key).await
            } else {
                router.get_checked(key.clone()).await
            };
            record_client_read(router.port, client_id, key.as_ref());
            match val {
                Ok(Some(v)) => {
                    if let Some(ep) = promote_epoch {
                        crate::hot_cache::finish_promote(
                            router.base_port,
                            cur_db,
                            key,
                            key_hash,
                            &crate::shard::CompactResp::Bulk(v.clone()),
                            ep,
                        );
                    }
                    write_resp_bulk(out, &v);
                }
                Ok(None) => {
                    if promote_epoch.is_some() {
                        crate::hot_cache::abort_promote(key_hash);
                    }
                    write_resp_null(out);
                }
                Err(err) => {
                    if promote_epoch.is_some() {
                        crate::hot_cache::abort_promote(key_hash);
                    }
                    write_resp_err(out, err);
                }
            }
            false
        }
        cmd @ Command::Getex { .. } => string::exec_getex(cmd, router, client_id, out).await,
        Command::Set {
            key,
            value,
            expire_in,
            condition,
            get,
            keepttl,
            past_expired,
        } => {
            let target = router.target_shard(&key);
            if target == router.shard_id {
                if condition == crate::resp::SetCondition::None
                    && !get
                    && !keepttl
                    && !past_expired
                    && router.aof().is_none()
                    && !crate::replication::has_connected_replicas(router.base_port)
                    && crate::connection::NOTIFY_KEYSPACE_FLAGS
                        .load(atomic::Ordering::Relaxed)
                        == 0
                {
                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                    {
                        let mut db = router.local_db.borrow_mut();
                        db.set_extended(key.clone(), value, expire_in, false);
                        notify_stream_or_defer(&mut db, &key);
                    }
                    notify_keyspace_event_sync(router, NOTIFY_STRING, "set", key.as_ref());
                    if expire_in.is_some() {
                        notify_keyspace_event_sync(router, NOTIFY_GENERIC, "expire", key.as_ref());
                    }
                    router.check_auto_tier_after_write();
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                }
                let mut db = router.local_db.borrow_mut();
                // The old value only for GET and the IF* conditions (see
                // `execute_local_command`).
                let needs_current = get
                    || matches!(
                        condition,
                        crate::resp::SetCondition::Ifeq(_)
                            | crate::resp::SetCondition::Ifne(_)
                            | crate::resp::SetCondition::Ifdeq(_)
                            | crate::resp::SetCondition::Ifdne(_)
                    );
                let current_val = if needs_current {
                    match db.table.get(&key) {
                        Ok(val) => val,
                        Err(err) => {
                            write_resp_err(out, err);
                            return false;
                        }
                    }
                } else {
                    None
                };

                let exists = db.exists(&key);
                let condition_met = match &condition {
                    crate::resp::SetCondition::None => true,
                    crate::resp::SetCondition::Nx => !exists,
                    crate::resp::SetCondition::Xx => exists,
                    crate::resp::SetCondition::Ifeq(expected) => {
                        current_val.as_deref() == Some(expected.as_ref())
                    }
                    crate::resp::SetCondition::Ifne(expected) => match &current_val {
                        None => true,
                        Some(val) => val != expected.as_ref(),
                    },
                    crate::resp::SetCondition::Ifdeq(expected_digest) => match &current_val {
                        None => false,
                        Some(val) => {
                            if expected_digest.len() != 16
                                || !expected_digest.iter().all(|b| b.is_ascii_hexdigit())
                            {
                                write_resp_err(
                                    out,
                                    "ERR digest must be exactly 16 hexadecimal characters",
                                );
                                return false;
                            }
                            let d = crate::table::compute_digest(val);
                            d.eq_ignore_ascii_case(&String::from_utf8_lossy(expected_digest))
                        }
                    },
                    crate::resp::SetCondition::Ifdne(expected_digest) => match &current_val {
                        None => true,
                        Some(val) => {
                            if expected_digest.len() != 16
                                || !expected_digest.iter().all(|b| b.is_ascii_hexdigit())
                            {
                                write_resp_err(
                                    out,
                                    "ERR digest must be exactly 16 hexadecimal characters",
                                );
                                return false;
                            }
                            let d = crate::table::compute_digest(val);
                            !d.eq_ignore_ascii_case(&String::from_utf8_lossy(expected_digest))
                        }
                    },
                };

                if !condition_met {
                    if get {
                        if let Some(v) = current_val {
                            out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                            out.extend_from_slice(&v);
                            out.extend_from_slice(b"\r\n");
                        } else {
                            write_resp_null(out);
                        }
                    } else {
                        write_resp_null(out);
                    }
                    return false;
                }

                if past_expired {
                    crate::table::inc_expired_keys();
                    if exists {
                        db.del(&key);
                        router.log_mutation(|| server_del_cmd(&key));
                    }
                    if get {
                        if let Some(v) = current_val {
                            out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                            out.extend_from_slice(&v);
                            out.extend_from_slice(b"\r\n");
                        } else {
                            write_resp_null(out);
                        }
                    } else {
                        out.extend_from_slice(b"+OK\r\n");
                    }
                    return false;
                }

                notify_key_invalidation(router.port, key.as_ref(), client_id);
                let prev_kind = db.type_of(key.as_ref());
                db.set_extended(key.clone(), value.clone(), expire_in, keepttl);
                notify_stream_or_defer(&mut db, &key);
                router.log_mutation(|| Command::Set {
                    key: key.clone(),
                    value: value.clone(),
                    expire_in,
                    condition,
                    get,
                    keepttl,
                    past_expired,
                });

                if get {
                    if let Some(v) = current_val {
                        write_resp_bulk(out, &v);
                    } else {
                        write_resp_null(out);
                    }
                } else {
                    out.extend_from_slice(b"+OK\r\n");
                }
                notify_set_key_events(router, prev_kind, "string", key.as_ref());
                notify_keyspace_event_sync(router, NOTIFY_STRING, "set", key.as_ref());
                if expire_in.is_some() {
                    notify_keyspace_event_sync(router, NOTIFY_GENERIC, "expire", key.as_ref());
                }
                false
            } else {
                if condition == crate::resp::SetCondition::None
                    && !get
                    && !keepttl
                    && !past_expired
                    && router.aof().is_none()
                    && !crate::replication::has_connected_replicas(router.base_port)
                    && crate::connection::NOTIFY_KEYSPACE_FLAGS
                        .load(atomic::Ordering::Relaxed)
                        == 0
                {
                    // The fast path's shard doesn't invalidate; the full
                    // path's does (its `record_change!`), so invalidating
                    // here too sent BCAST trackers every remote SET twice.
                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                    router.set(key.clone(), value, expire_in).await;
                    out.extend_from_slice(b"+OK\r\n");
                } else {
                    let resp = router
                        .execute_remote(
                            target,
                            Command::Set {
                                key,
                                value,
                                expire_in,
                                condition,
                                get,
                                keepttl,
                                past_expired,
                            },
                        )
                        .await;
                    out.extend_from_slice(&resp);
                }
                false
            }
        }
        Command::Mget(keys) => {
            // Inside EXEC the transaction's locks already keep cross-shard
            // writers out (and taking them again would wait on itself).
            let atomic = !in_tx(client_id);
            if HAS_TRACKING_CLIENTS.load(atomic::Ordering::Relaxed) {
                for key in &keys {
                    record_client_read(router.port, client_id, key.as_ref());
                }
            }
            if atomic {
                router.write_mget_resp_atomic(keys, out).await;
            } else {
                router.write_mget_resp(keys, out).await;
            }
            false
        }
        Command::Mset(pairs) => {
            // Each owner shard logs and replicates its part of the MSET.
            if HAS_TRACKING_CLIENTS.load(atomic::Ordering::Relaxed) {
                let was_defer = DEFER_BCAST_FLUSH.replace(true);
                for (key, _) in &pairs {
                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                }
                DEFER_BCAST_FLUSH.set(was_defer);
                if !was_defer {
                    flush_pending_bcast(router.port);
                }
            }
            let keys: Vec<Bytes> =
                if NOTIFY_KEYSPACE_FLAGS.load(atomic::Ordering::Relaxed) != 0 {
                    pairs.iter().map(|(k, _)| k.clone()).collect()
                } else {
                    Vec::new()
                };
            if in_tx(client_id) {
                router.mset(pairs).await;
            } else {
                router.mset_atomic(pairs).await;
            }
            for key in &keys {
                notify_keyspace_event_sync(router, NOTIFY_STRING, "set", key);
            }
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        cmd @ Command::Msetex { .. } => string::exec_msetex(cmd, router, client_id, out).await,
        cmd @ Command::Lcs { .. } => string::exec_lcs(cmd, router, out).await,
        Command::Del(keys) => {
            for key in &keys {
                notify_key_invalidation(router.port, key.as_ref(), client_id);
            }
            let count = if keys.len() == 1 {
                let deleted = router.del(keys[0].clone()).await;
                usize::from(deleted)
            } else {
                router.del_keys(keys.to_vec()).await
            };
            write_resp_integer(out, count as i64);
            false
        }
        Command::Unlink(keys) => {
            for key in &keys {
                notify_key_invalidation(router.port, key.as_ref(), client_id);
            }
            let (local, remote) = router.group_keys_by_shard(&keys);
            let mut count = 0usize;
            let mut any_lazy = false;
            for key in &local {
                let lazy = router.local_db.borrow().table.is_lazyfree_worthy(key);
                if router.del(key.clone()).await {
                    count += 1;
                    if lazy {
                        crate::table::add_lazyfreed_objects(1);
                        any_lazy = true;
                    }
                }
            }
            if any_lazy {
                crate::allocator::flush_thread_cache();
            }
            let remote = remote
                .into_iter()
                .map(|(shard, ks)| (shard, Command::Unlink(smallvec::SmallVec::from_vec(ks))))
                .collect();
            count += sum_remote_counts(router, remote).await;
            write_resp_integer(out, count as i64);
            false
        }
        Command::Exists(keys) => {
            if keys.len() == 1 {
        let (target, hash) = router.target_shard_and_hash(&keys[0]);
                let exists = if target == router.shard_id {
                    router
                        .local_db
                        .borrow_mut()
                        .exists_with_hash(keys[0].as_ref(), hash)
                } else {
                    router.exists(keys[0].clone()).await
                };
                crate::server_stats::note_key_lookup(exists);
                record_client_read(router.port, client_id, keys[0].as_ref());
                write_resp_integer(out, i64::from(exists));
                return false;
            }
            let (local, remote) = router.group_keys_by_shard(&keys);
            let mut count = {
                let mut db = router.local_db.borrow_mut();
                local
                    .iter()
                    .filter(|k| {
                        let found = db.exists(k.as_ref());
                        crate::server_stats::note_key_lookup(found);
                        found
                    })
                    .count()
            };
            // The remote shards run EXISTS through execute_local_command,
            // which counts their keys.
            let remote = remote
                .into_iter()
                .map(|(shard, ks)| (shard, Command::Exists(smallvec::SmallVec::from_vec(ks))))
                .collect();
            count += sum_remote_counts(router, remote).await;
            for key in &keys {
                record_client_read(router.port, client_id, key.as_ref());
            }
            write_resp_integer(out, count as i64);
            false
        }
        Command::IncrBy(key, delta, name) => {
            match router.incr_by(key.clone(), delta, name).await {
                Ok(val) => {
                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                    notify_keyspace_event_sync(router, NOTIFY_STRING, "incrby", key.as_ref());
                    write_resp_integer(out, val);
                }
                Err(err) => {
                    write_resp_err(out, err);
                }
            }
            false
        }
        Command::Expire {
            key,
            duration,
            opts,
        } => {
            let res = router.expire(key.clone(), duration, opts).await;
            if res {
                if HAS_WATCHED_KEYS.load(atomic::Ordering::Relaxed) {
                    touch_watched_key(router.port, key.as_ref());
                }
                if HAS_TRACKING_CLIENTS.load(atomic::Ordering::Relaxed) {
                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                }
                notify_keyspace_event_sync(router, NOTIFY_GENERIC, "expire", key.as_ref());
                out.extend_from_slice(b":1\r\n");
            } else {
                out.extend_from_slice(b":0\r\n");
            }
            false
        }
        cmd @ Command::Persist(..) => keys::exec_persist(cmd, router, client_id, out).await,
        Command::Ttl(key, in_millis) => {
            let res = router.ttl(key, in_millis).await;
            crate::server_stats::note_key_lookup(res != -2);
            write_resp_integer(out, res);
            false
        }
        Command::Ping(msg) => {
            match msg {
                Some(m) => {
                    out.extend_from_slice(format!("${}\r\n", m.len()).as_bytes());
                    out.extend_from_slice(&m);
                    out.extend_from_slice(b"\r\n");
                }
                None => {
                    out.extend_from_slice(b"+PONG\r\n");
                }
            }
            false
        }
        Command::Monitor => {
            if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                c.is_monitor = true;
                register_monitor_client(router.port, client_id, c.push.clone());
            }
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        Command::CommandDocs(ref cmds) => {
            crate::command_info::write_docs(out, cmds, CURRENT_CLIENT_RESP3.get());
            false
        }
        #[cfg(not(feature = "mcp"))]
        Command::McpTools | Command::McpCall { .. } | Command::McpRpc(_) => {
            out.extend_from_slice(b"-ERR MCP is not compiled into this build (cargo feature mcp)\r\n");
            false
        }
        #[cfg(feature = "mcp")]
        Command::McpTools => {
            let tools = crate::mcp::builtin_mcp_tools();
            write_resp_array_header(out, tools.len());
            for t in tools {
                write_resp_array_header(out, 6);
                write_resp_bulk(out, b"name");
                write_resp_bulk(out, t.name.as_bytes());
                write_resp_bulk(out, b"description");
                write_resp_bulk(out, t.description.as_bytes());
                write_resp_bulk(out, b"inputSchema");
                let schema_s = serde_json::to_string(&t.input_schema).unwrap_or_default();
                write_resp_bulk(out, schema_s.as_bytes());
            }
            false
        }
        #[cfg(feature = "mcp")]
        Command::McpCall { tool, args_json } => {
            let args: serde_json::Value = match serde_json::from_slice(&args_json) {
                Ok(v) => v,
                Err(e) => {
                    write_resp_err(out, format!("invalid JSON arguments: {}", e));
                    return false;
                }
            };
            let (val, is_err) = execute_mcp_tool_call(
                &tool,
                &args,
                router,
                client_id,
                client_registry,
                asking,
                authenticated,
                auth_user,
            )
            .await;
            let call_res = crate::mcp::format_mcp_call_result(val, is_err);
            let s = serde_json::to_string(&call_res).unwrap_or_default();
            write_resp_bulk(out, s.as_bytes());
            false
        }
        #[cfg(feature = "mcp")]
        Command::McpRpc(req_bytes) => {
            let req: serde_json::Value = match serde_json::from_slice(&req_bytes) {
                Ok(v) => v,
                Err(e) => {
                    let err_rpc = serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": serde_json::Value::Null,
                        "error": { "code": -32700, "message": format!("Parse error: {}", e) }
                    });
                    let s = serde_json::to_string(&err_rpc).unwrap_or_default();
                    write_resp_bulk(out, s.as_bytes());
                    return false;
                }
            };
            let id = req.get("id").cloned().unwrap_or(serde_json::Value::Null);
            let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
            let rpc_resp = match method {
                "initialize" => serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": "2024-11-05",
                        "capabilities": { "tools": { "listChanged": false } },
                        "serverInfo": { "name": "rudis-mcp", "version": "0.1.0" }
                    }
                }),
                "ping" => serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {}
                }),
                "tools/list" => serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": crate::mcp::tools_list_json()
                }),
                "tools/call" => {
                    let params = req
                        .get("params")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!({}));
                    let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    let tool_args = params
                        .get("arguments")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!({}));
                    let (val, is_err) = execute_mcp_tool_call(
                        tool_name,
                        &tool_args,
                        router,
                        client_id,
                        client_registry,
                        asking,
                        authenticated,
                        auth_user,
                    )
                    .await;
                    let call_res = crate::mcp::format_mcp_call_result(val, is_err);
                    serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": call_res
                    })
                }
                _ => serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32601, "message": format!("Method not found: {}", method) }
                }),
            };
            let s = serde_json::to_string(&rpc_resp).unwrap_or_default();
            write_resp_bulk(out, s.as_bytes());
            false
        }
        Command::Info(section) => {
            info_reply(router, section, out).await;
            false
        }
        Command::Role => {
            let hub = crate::replication::cached_hub(router.base_port);
            out.extend_from_slice(&hub.format_role_resp());
            false
        }
        cmd @ Command::Replconf(..) => server::exec_replconf(cmd, router, client_id, out).await,
        cmd @ Command::Failover { .. } => server::exec_failover(cmd, router, out).await,
        cmd @ Command::Replicaof { .. } => server::exec_replicaof(cmd, router, client_id, out).await,
        Command::Psync { .. } | Command::Sync => {
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        cmd @ Command::Trimslots(..) => keys::exec_trimslots(cmd, router, out).await,
        Command::SyncSlots(_) => {
            out.extend_from_slice(b"-ERR CLUSTER SYNCSLOTS is used between cluster nodes only\r\n");
            false
        }
        Command::Hotkeys(args) => {
            crate::hotkeys::run(router.base_port, router.cluster_enabled, &args, out);
            false
        }
        Command::Autotune(args) => {
            crate::autotune::run(router.base_port, router.num_shards, &args, out);
            false
        }
        Command::TimeSeries { cmd, args } => {
            crate::timeseries::run_for_port(router.base_port, cmd, &args, out);
            false
        }
        Command::Cdc { cmd, args } => {
            crate::cdc::run_for_port(router.base_port, cmd, &args, out).await;
            false
        }
        Command::Lakehouse { cmd, args } => {
            crate::lakehouse::run_for_port(router.base_port, cmd, &args, out).await;
            false
        }
        Command::Tenant { cmd, args } => {
            crate::serverless::run_for_port_async(router.base_port, cmd, &args, out).await;
            false
        }
        Command::KafkaReplicate {
            key,
            base_offset,
            raw_batch,
        } => {
            router
                .kafka_apply_replicated_raw(key, base_offset, raw_batch)
                .await;
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        cmd @ Command::Tier(..) => server::exec_tier(cmd, router, out).await,
        cmd @ (Command::ConfigGet(..) | Command::ConfigSet(..)) => other::exec_config_get(cmd, router, client_id, out).await,
        cmd @ Command::Cluster(..) => cluster::exec_cluster(cmd, router, out).await,
        Command::Client(sub) => {
            let mut close_conn = false;
            match sub {
                ClientSubcommand::List(ref filter_ids, ref ty) => {
                    let list = router.client_list(client_registry, filter_ids).await;
                    let list = filter_client_list_type(list, ty.as_deref());
                    out.extend_from_slice(format!("${}\r\n", list.len()).as_bytes());
                    out.extend_from_slice(list.as_bytes());
                    out.extend_from_slice(b"\r\n");
                }
                ClientSubcommand::Info => {
                    let reg = client_registry.borrow();
                    if let Some(c) = reg.get(&client_id) {
                        let info = format_client_line(
                            c,
                            router.port,
                            &router.pubsub.borrow(),
                            std::time::Instant::now(),
                        );
                        out.extend_from_slice(format!("${}\r\n", info.len()).as_bytes());
                        out.extend_from_slice(info.as_bytes());
                        out.extend_from_slice(b"\r\n");
                    } else {
                        write_resp_null(out);
                    }
                }
                ClientSubcommand::SetName(name) => {
                    if name.bytes().any(|b| !(b'!'..=b'~').contains(&b)) {
                        out.extend_from_slice(
                            b"-ERR Client names cannot contain spaces, newlines or special characters.\r\n",
                        );
                    } else {
                        if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                            c.name = if name.is_empty() { None } else { Some(name) };
                        }
                        out.extend_from_slice(b"+OK\r\n");
                    }
                }
                ClientSubcommand::SetInfo { attr, val } => {
                    if !attr.eq_ignore_ascii_case("lib-name")
                        && !attr.eq_ignore_ascii_case("lib-ver")
                    {
                        let msg =
                            format!("-ERR Unrecognized option '{}' for CLIENT SETINFO\r\n", err_arg(&attr));
                        out.extend_from_slice(msg.as_bytes());
                    } else if val.bytes().any(|b| !(b'!'..=b'~').contains(&b)) {
                        let msg = format!(
                            "-ERR {} cannot contain spaces, newlines or special characters.\r\n",
                            attr.to_lowercase()
                        );
                        out.extend_from_slice(msg.as_bytes());
                    } else {
                        if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                            if attr.eq_ignore_ascii_case("lib-name") {
                                c.lib_name = if val.is_empty() { None } else { Some(val) };
                            } else if attr.eq_ignore_ascii_case("lib-ver") {
                                c.lib_ver = if val.is_empty() { None } else { Some(val) };
                            }
                        }
                        out.extend_from_slice(b"+OK\r\n");
                    }
                }
                ClientSubcommand::GetName => {
                    let name = client_registry
                        .borrow()
                        .get(&client_id)
                        .and_then(|c| c.name.clone());
                    match name {
                        Some(n) => {
                            out.extend_from_slice(format!("${}\r\n", n.len()).as_bytes());
                            out.extend_from_slice(n.as_bytes());
                            out.extend_from_slice(b"\r\n");
                        }
                        None => {
                            write_resp_null(out);
                        }
                    }
                }
                ClientSubcommand::Id => {
                    out.extend_from_slice(format!(":{}\r\n", client_id).as_bytes());
                }
                ClientSubcommand::Tracking {
                    enabled,
                    redirect,
                    bcast,
                    prefixes,
                    optin,
                    optout,
                    noloop,
                } => {
                    if enabled {
                        if let Err(err) = register_client_tracking(
                            router.port,
                            client_id,
                            redirect,
                            bcast,
                            prefixes,
                            optin,
                            optout,
                            noloop,
                        ) {
                            write_resp_err(out, &err);
                            return false;
                        }
                    } else {
                        unregister_client_tracking(router.port, client_id);
                    }
                    out.extend_from_slice(b"+OK\r\n");
                }
                ClientSubcommand::Caching(yes) => {
                    if let Err(err) = set_client_caching(router.port, client_id, yes) {
                        write_resp_err(out, err);
                    } else {
                        out.extend_from_slice(b"+OK\r\n");
                    }
                }
                ClientSubcommand::GetRedir => {
                    let redir = get_client_redir(router.port, client_id);
                    write_resp_integer(out, redir);
                }
                ClientSubcommand::TrackingInfo => {
                    let is_resp3 = client_registry
                        .borrow()
                        .get(&client_id)
                        .map(|c| c.is_resp3)
                        .unwrap_or(false);
                    write_client_tracking_info(router.port, client_id, is_resp3, out);
                }
                ClientSubcommand::Kill(ref args) => {
                    if args.is_empty() {
                        out.extend_from_slice(
                            b"-ERR wrong number of arguments for 'client|kill' command\r\n",
                        );
                    } else if args.len() == 1 {
                        let target_addr = String::from_utf8_lossy(&args[0]);
                        let list = router.client_list(client_registry, &[]).await;
                        let mut killed_cids = Vec::new();
                        for line in list.lines() {
                            let mut cid_opt = None;
                            let mut addr_opt = None;
                            for tok in line.split_whitespace() {
                                if let Some(v) = tok.strip_prefix("id=") {
                                    cid_opt = v.parse::<u64>().ok();
                                } else if let Some(v) = tok.strip_prefix("addr=") {
                                    addr_opt = Some(v);
                                }
                            }
                            if let (Some(cid), Some(addr)) = (cid_opt, addr_opt)
                                && addr == target_addr
                            {
                                killed_cids.push(cid);
                            }
                        }
                        if killed_cids.is_empty() {
                            // A replica's link to its master is a client in
                            // Redis, listed under the master's address.
                            let hub = crate::replication::cached_hub(router.base_port);
                            if hub.drop_master_link_to(&target_addr) {
                                out.extend_from_slice(b"+OK\r\n");
                            } else {
                                out.extend_from_slice(b"-ERR No such client\r\n");
                            }
                        } else {
                            let map = GLOBAL_CLIENTS.read();
                            for cid in killed_cids {
                                if cid == client_id {
                                    close_conn = true;
                                } else if let Some(entry) = global_client_entry(&map, router.base_port, client_port_span(router), cid) {
                                    if entry
                                        .stats
                                        .killed
                                        .compare_exchange(
                                            false,
                                            true,
                                            atomic::Ordering::Relaxed,
                                            atomic::Ordering::Relaxed,
                                        )
                                        .is_ok()
                                    {
                                        ACTIVE_CLIENTS
                                            .fetch_sub(1, atomic::Ordering::Relaxed);
                                    }
                                    // SAFETY: shutdown(2) takes no pointers. The entry is read under the
                                    // GLOBAL_CLIENTS read lock and the connection removes its registry entry (ClientCleanup / PubsubCleanup) before its socket is closed, so the fd is not a reused number.
                                    unsafe {
                                        libc::shutdown(entry.raw_fd, libc::SHUT_RDWR);
                                    }
                                    crate::block::get_block_hub_for_port(router.port)
                                        .lock()
                                        .remove_waiters_for_client(cid);
                                }
                            }
                            out.extend_from_slice(b"+OK\r\n");
                        }
                    } else if args.len() % 2 != 0 {
                        out.extend_from_slice(b"-ERR syntax error\r\n");
                    } else {
                        let mut filter_ids: Vec<u64> = Vec::new();
                        let mut filter_type: Option<String> = None;
                        let mut filter_user: Option<String> = None;
                        let mut filter_addr: Option<String> = None;
                        let mut filter_laddr: Option<String> = None;
                        let mut skipme = true;
                        let mut maxage: Option<u64> = None;
                        let mut err_msg: Option<String> = None;

                        let mut i = 0;
                        while i < args.len() {
                            let k = crate::resp::UpperArg::new(&args[i]);
                            let v = String::from_utf8_lossy(&args[i + 1]);
                            match k.as_str() {
                                "ID" => match v.parse::<i64>() {
                                    Ok(id) if id > 0 => filter_ids.push(id as u64),
                                    _ => {
                                        err_msg = Some(
                                            "-ERR client-id should be greater than 0\r\n"
                                                .to_string(),
                                        );
                                        break;
                                    }
                                },
                                "TYPE" => {
                                    let t = v.to_lowercase();
                                    if matches!(
                                        t.as_str(),
                                        "normal" | "master" | "slave" | "replica" | "pubsub"
                                    ) {
                                        filter_type = Some(t);
                                    } else {
                                        err_msg =
                                            Some(format!("-ERR Unknown client type '{}'\r\n", err_arg(&v)));
                                        break;
                                    }
                                }
                                "USER" => {
                                    let acl = crate::acl::get_acl_for_port(router.port);
                                    if acl.read().get_user(&v).is_none() {
                                        err_msg = Some(format!("-ERR No such user '{}'\r\n", err_arg(&v)));
                                        break;
                                    }
                                    filter_user = Some(v.to_string());
                                }
                                "ADDR" => {
                                    filter_addr = Some(v.to_string());
                                }
                                "LADDR" => {
                                    filter_laddr = Some(v.to_string());
                                }
                                "SKIPME" => {
                                    if v.eq_ignore_ascii_case("yes") {
                                        skipme = true;
                                    } else if v.eq_ignore_ascii_case("no") {
                                        skipme = false;
                                    } else {
                                        err_msg = Some("-ERR syntax error\r\n".to_string());
                                        break;
                                    }
                                }
                                "MAXAGE" => match v.parse::<i64>() {
                                    Ok(a) if a >= 0 => maxage = Some(a as u64),
                                    Ok(_) => {
                                        err_msg = Some(
                                            "-ERR maxage should be greater than 0\r\n".to_string(),
                                        );
                                        break;
                                    }
                                    Err(_) => {
                                        err_msg = Some(
                                            "-ERR maxage is not an integer or out of range\r\n"
                                                .to_string(),
                                        );
                                        break;
                                    }
                                },
                                _ => {
                                    err_msg = Some("-ERR syntax error\r\n".to_string());
                                    break;
                                }
                            }
                            i += 2;
                        }

                        if let Some(err) = err_msg {
                            out.extend_from_slice(err.as_bytes());
                        } else {
                            let list = router.client_list(client_registry, &[]).await;
                            let map = GLOBAL_CLIENTS.read();
                            let mut killed_cids = Vec::new();
                            for line in list.lines() {
                                let mut cid_opt = None;
                                let mut addr_opt = None;
                                let mut laddr_opt = None;
                                let mut age_opt = None;
                                for tok in line.split_whitespace() {
                                    if let Some(v) = tok.strip_prefix("id=") {
                                        cid_opt = v.parse::<u64>().ok();
                                    } else if let Some(v) = tok.strip_prefix("addr=") {
                                        addr_opt = Some(v);
                                    } else if let Some(v) = tok.strip_prefix("laddr=") {
                                        laddr_opt = Some(v);
                                    } else if let Some(v) = tok.strip_prefix("age=") {
                                        age_opt = v.parse::<u64>().ok();
                                    }
                                }
                                let Some(cid) = cid_opt else { continue };
                                if skipme && cid == client_id {
                                    continue;
                                }
                                if !filter_ids.is_empty() && !filter_ids.contains(&cid) {
                                    continue;
                                }
                                if let Some(ref f_addr) = filter_addr
                                    && addr_opt != Some(f_addr.as_str())
                                {
                                    continue;
                                }
                                if let Some(ref f_laddr) = filter_laddr
                                    && laddr_opt != Some(f_laddr.as_str())
                                {
                                    continue;
                                }
                                if let Some(ma) = maxage
                                    && age_opt.unwrap_or(0) <= ma
                                {
                                    continue;
                                }
                                let entry_opt = global_client_entry(&map, router.base_port, client_port_span(router), cid);
                                if let Some(ref f_user) = filter_user {
                                    let u = entry_opt
                                        .map(|e| e.auth_user.as_str())
                                        .unwrap_or("default");
                                    if u != f_user {
                                        continue;
                                    }
                                }
                                if let Some(ref f_type) = filter_type {
                                    let is_ps = entry_opt.map(|e| e.is_pubsub).unwrap_or(false);
                                    let is_rep = entry_opt.is_some_and(|e| {
                                        e.stats.is_replica.load(atomic::Ordering::Relaxed)
                                    });
                                    let matches_type = match f_type.as_str() {
                                        "pubsub" => is_ps,
                                        "replica" | "slave" => is_rep,
                                        "normal" => !is_ps && !is_rep,
                                        _ => false,
                                    };
                                    if !matches_type {
                                        continue;
                                    }
                                }
                                killed_cids.push(cid);
                            }

                            let mut killed_count = killed_cids.len();
                            // A replica's master link is not in the client
                            // registry; TYPE master (alone or with ADDR)
                            // reaches it.
                            if filter_type.as_deref() == Some("master")
                                && filter_ids.is_empty()
                                && filter_user.is_none()
                                && filter_laddr.is_none()
                            {
                                let hub = crate::replication::cached_hub(router.base_port);
                                let addr = match &*hub.role.read() {
                                    crate::replication::ReplicationRole::Slave {
                                        master_host,
                                        master_port,
                                        ..
                                    } => Some(format!("{master_host}:{master_port}")),
                                    _ => None,
                                };
                                if let Some(addr) = addr
                                    && filter_addr.as_ref().is_none_or(|a| *a == addr)
                                    && hub.drop_master_link_to(&addr)
                                {
                                    killed_count += 1;
                                }
                            }
                            for cid in killed_cids {
                                if cid == client_id {
                                    close_conn = true;
                                } else if let Some(entry) = global_client_entry(&map, router.base_port, client_port_span(router), cid) {
                                    if entry
                                        .stats
                                        .killed
                                        .compare_exchange(
                                            false,
                                            true,
                                            atomic::Ordering::Relaxed,
                                            atomic::Ordering::Relaxed,
                                        )
                                        .is_ok()
                                    {
                                        ACTIVE_CLIENTS
                                            .fetch_sub(1, atomic::Ordering::Relaxed);
                                    }
                                    // SAFETY: shutdown(2) takes no pointers. The entry is read under the
                                    // GLOBAL_CLIENTS read lock and the connection removes its registry entry (ClientCleanup / PubsubCleanup) before its socket is closed, so the fd is not a reused number.
                                    unsafe {
                                        libc::shutdown(entry.raw_fd, libc::SHUT_RDWR);
                                    }
                                    crate::block::get_block_hub_for_port(router.port)
                                        .lock()
                                        .remove_waiters_for_client(cid);
                                }
                            }
                            out.extend_from_slice(format!(":{}\r\n", killed_count).as_bytes());
                        }
                    }
                }
                ClientSubcommand::Unblock {
                    client_id: target_id,
                    unblock_type,
                } => {
                    let hub_arc = crate::block::get_block_hub_for_port(router.port);
                    let mut hub = hub_arc.lock();
                    let unblocked = hub.unblock_client(target_id, unblock_type)
                        || crate::replication::unblock_waiter(
                            target_id,
                            unblock_type != crate::block::ClientUnblockType::Timeout,
                        );
                    if unblocked {
                        out.extend_from_slice(b":1\r\n");
                    } else {
                        out.extend_from_slice(b":0\r\n");
                    }
                }
                ClientSubcommand::Pause(timeout_ms, write_only) => {
                    set_client_pause(timeout_ms, write_only);
                    out.extend_from_slice(b"+OK\r\n");
                }
                ClientSubcommand::Unpause => {
                    let woken = unpause_clients();
                    if woken > 0 {
                        monoio::time::sleep(std::time::Duration::from_millis(2)).await;
                    }
                    out.extend_from_slice(b"+OK\r\n");
                }
                ClientSubcommand::NoTouch(enabled) => {
                    CLIENT_NO_TOUCH.set(enabled);
                    out.extend_from_slice(b"+OK\r\n");
                }
                ClientSubcommand::NoEvict(on) => {
                    if let Some(c) = client_registry.borrow().get(&client_id) {
                        c.stats
                            .no_evict
                            .store(on, atomic::Ordering::Relaxed);
                    }
                    out.extend_from_slice(b"+OK\r\n");
                }
                ClientSubcommand::Reply(mode) => {
                    if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                        c.reply_mode = mode;
                    }
                    if mode == crate::resp::ClientReplyMode::On {
                        out.extend_from_slice(b"+OK\r\n");
                    }
                }
            }
            close_conn
        }
        // Only connections' resolved HIMPORT SETs (above) reach a shard.
        Command::HimportSet { .. } => {
            out.extend_from_slice(b"-ERR HIMPORT SET must name a fieldset\r\n");
            false
        }
        Command::Himport(ref sub) => {
            let resolved = {
                let mut reg = client_registry.borrow_mut();
                match reg.get_mut(&client_id) {
                    Some(c) => himport_session(&mut c.himport_fieldsets, sub, out),
                    None => himport_session(&mut hashbrown::HashMap::new(), sub, out),
                }
            };
            if let Some(set) = resolved
                && let Some(target) = target_shard_of_cmd(&set, router.num_shards)
            {
                if target == router.shard_id {
                    execute_local_command(
                        &set,
                        &mut router.local_db.borrow_mut(),
                        out,
                        router.aof().as_deref(),
                    );
                } else {
                    let res = router.execute_remote(target, set).await;
                    out.extend_from_slice(&res);
                }
            }
            false
        }
        Command::Hset { .. }
        | Command::Hsetnx { .. }
        | Command::Hmset { .. }
        | Command::Hget { .. }
        | Command::Hmget { .. }
        | Command::Hdel { .. }
        | Command::Hexists { .. }
        | Command::Hlen(_)
        | Command::Hgetall(_)
        | Command::Hkeys(_)
        | Command::Hvals(_)
        | Command::Hstrlen { .. }
        | Command::Hgetdel { .. }
        | Command::Lpush { .. }
        | Command::Rpush { .. }
        | Command::Lpushx { .. }
        | Command::Rpushx { .. }
        | Command::Lpop { .. }
        | Command::Rpop { .. }
        | Command::Lrange { .. }
        | Command::Llen(_)
        | Command::Lindex { .. }
        | Command::Sadd { .. }
        | Command::Srem { .. }
        | Command::Smembers(_)
        | Command::Sismember { .. }
        | Command::Scard(_)
        | Command::Spop { .. }
        | Command::Zadd { .. }
        | Command::Zrem { .. }
        | Command::Zscore { .. }
        | Command::Zcard(_)
        | Command::Zrank { .. }
        | Command::Zrevrank { .. }
        | Command::Zcount { .. }
        | Command::Zincrby { .. }
        | Command::Zrange { .. }
        | Command::Zpopmin { .. }
        | Command::Zpopmax { .. }
        | Command::Type(_)
        | Command::Setnx { .. }
        | Command::Getset { .. }
        | Command::Getdel(_)
        | Command::Append { .. }
        | Command::Strlen(_)
        | Command::Setbit { .. }
        | Command::Getbit { .. }
        | Command::Bitcount { .. }
        | Command::Bitpos { .. }
        | Command::Bitfield { .. }
        | Command::Pfadd { .. }
        | Command::PfdebugGetreg(_)
        | Command::PfdebugEncoding(_)
        | Command::PfdebugTodense(_)
        | Command::Dump(_)
        | Command::Restore { .. }
        | Command::Xadd { .. }
        | Command::Xcfgset { .. }
        | Command::Xsetid { .. }
        | Command::Xdelex { .. }
        | Command::Xidmprecord { .. }
        | Command::Xlen(_)
        | Command::Xrange { .. }
        | Command::Xrevrange { .. }
        | Command::Xdel { .. }
        | Command::Xtrim { .. }
        | Command::XgroupCreate { .. }
        | Command::XgroupDestroy { .. }
        | Command::XgroupCreateConsumer { .. }
        | Command::XgroupDelConsumer { .. }
        | Command::XgroupSetId { .. }
        | Command::Xack { .. }
        | Command::Xackdel { .. }
        | Command::Xnack { .. }
        | Command::Xpending { .. }
        | Command::Hincrby { .. }
        | Command::Hincrbyfloat { .. }
        | Command::Hrandfield { .. }
        | Command::Hscan { .. }
        | Command::Ltrim { .. }
        | Command::Lset { .. }
        | Command::Lrem { .. }
        | Command::Lpos { .. }
        | Command::Linsert { .. }
        | Command::Smismember { .. }
        | Command::Srandmember { .. }
        | Command::Sscan { .. }
        | Command::Zmscore { .. }
        | Command::Zlexcount { .. }
        | Command::Zrandmember { .. }
        | Command::Zremrangebyrank { .. }
        | Command::Zremrangebyscore { .. }
        | Command::Zremrangebylex { .. }
        | Command::Zscan { .. }
        | Command::Incrbyfloat { .. }
        | Command::Setrange { .. }
        | Command::Getrange { .. }
        | Command::JsonSet { .. }
        | Command::JsonGet { .. }
        | Command::JsonDel { .. }
        | Command::JsonType { .. }
        | Command::JsonNumIncrBy { .. }
        | Command::JsonNumMultBy { .. }
        | Command::JsonStrAppend { .. }
        | Command::JsonStrLen { .. }
        | Command::JsonArrAppend { .. }
        | Command::JsonArrLen { .. }
        | Command::JsonArrPop { .. }
        | Command::JsonObjKeys { .. }
        | Command::JsonObjLen { .. }
        | Command::JsonToggle { .. }
        | Command::JsonClear { .. }
        | Command::Geoadd { .. }
        | Command::Geodist { .. }
        | Command::Geopos { .. }
        | Command::Geohash { .. }
        | Command::Georadius { .. }
        | Command::Georadiusbymember { .. }
        | Command::Geosearch { .. }
        | Command::Geosearchstore { .. }
        | Command::BfReserve { .. }
        | Command::BfAdd { .. }
        | Command::BfMadd { .. }
        | Command::BfExists { .. }
        | Command::BfMexists { .. }
        | Command::BfInfo(_)
        | Command::CfReserve { .. }
        | Command::CfAdd { .. }
        | Command::CfAddnx { .. }
        | Command::CfExists { .. }
        | Command::CfDel { .. }
        | Command::CfInfo(_)
        | Command::CmsInitbydim { .. }
        | Command::CmsInitbyprob { .. }
        | Command::CmsIncrby { .. }
        | Command::CmsQuery { .. }
        | Command::CmsInfo(_)
        | Command::TopkReserve { .. }
        | Command::TopkAdd { .. }
        | Command::TopkQuery { .. }
        | Command::TopkList(_)
        | Command::TopkInfo(_)
        | Command::ProbRestore { .. }
        | Command::Digest(_)
        | Command::Delex { .. }
        | Command::CrdtSet { .. }
        | Command::CrdtGet(_)
        | Command::CrdtDel(_)
        | Command::CrdtIncrby { .. }
        | Command::CrdtSadd { .. }
        | Command::CrdtSmembers(_)
        | Command::CrdtSrem { .. }
        | Command::SemanticSet { .. }
        | Command::SemanticGet { .. }
        | Command::SemanticDel { .. }
        | Command::SemanticFlush(_)
        | Command::SemanticInfo(_)
        | Command::AgentMemAdd { .. }
        | Command::AgentMemContext { .. }
        | Command::AgentMemCompact { .. }
        | Command::AgentMemInfo(_)
        | Command::AgentMemClear(_)
        | Command::LlmQuotaReserve { .. }
        | Command::LlmQuotaSettle { .. }
        | Command::LlmQuotaInfo(_)
        | Command::AgentCheckpointPut { .. }
        | Command::AgentCheckpointGet { .. }
        | Command::AgentCheckpointHistory { .. }
        | Command::AgentToolClaim { .. }
        | Command::AgentToolComplete { .. }
        | Command::Vadd { .. }
        | Command::Vquery { .. }
        | Command::Vsim { .. }
        | Command::Vdist { .. }
        | Command::Vdel { .. }
        | Command::Vinfo(_)
        | Command::Vcard(_)
        | Command::Vdim(_)
        | Command::Vemb { .. }
        | Command::Vlinks { .. }
        | Command::Vrandmember { .. }
        | Command::Vsetattr { .. }
        | Command::Vgetattr { .. }
        | Command::Vismember { .. }
        | Command::Object(crate::resp::ObjectSubcommand::Encoding(_))
        | Command::Object(crate::resp::ObjectSubcommand::Freq(_))
        | Command::Object(crate::resp::ObjectSubcommand::Idletime(_))
        | Command::Object(crate::resp::ObjectSubcommand::Refcount(_))
        | Command::Xinfo(crate::resp::XinfoSubcommand::Stream(_))
        | Command::Xinfo(crate::resp::XinfoSubcommand::StreamFull { .. })
        | Command::Xinfo(crate::resp::XinfoSubcommand::Groups(_))
        | Command::Xinfo(crate::resp::XinfoSubcommand::Consumers { .. }) => {
            let had_waiters = crate::block::has_blocked_waiters(router.port);
            if let Some(target) = target_shard_of_cmd(&cmd, router.num_shards) {
                if target == router.shard_id {
                    execute_local_command(
                        &cmd,
                        &mut router.local_db.borrow_mut(),
                        out,
                        router.aof().as_deref(),
                    );
                } else {
                    let res = router.execute_remote(target, cmd).await;
                    out.extend_from_slice(&res);
                }
            }
            if had_waiters && !in_tx(client_id) {
                monoio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            false
        }
        cmd @ Command::Increx { .. } => keys::exec_increx(cmd, router, out).await,
        cmd @ Command::JsonMget { .. } => json::exec_json_mget(cmd, router, out).await,

        cmd @ (Command::Xread { .. } | Command::Xreadgroup { .. }) => stream::exec_xread(cmd, router, client_id, client_registry, out).await,
        cmd @ Command::Auth { .. } => connection::exec_auth(cmd, router, client_id, out, authenticated, auth_user).await,
        cmd @ Command::Acl(..) => server::exec_acl(cmd, router, client_id, out, auth_user).await,
        cmd @ Command::Blpop { .. } => list::exec_blpop(cmd, router, client_id, client_registry, out).await,
        cmd @ Command::Brpop { .. } => list::exec_brpop(cmd, router, client_id, client_registry, out).await,
        cmd @ Command::Smove { .. } => set::exec_smove(cmd, router, client_id, out).await,
        cmd @ Command::Sort { .. } => keys::exec_sort(cmd, router, client_id, out).await,
        cmd @ Command::Lmove { .. } => list::exec_lmove(cmd, router, client_id, out).await,
        cmd @ Command::Blmove { .. } => list::exec_blmove(cmd, router, client_id, client_registry, out).await,
        cmd @ Command::Lmovem { .. } => keys::exec_lmovem(cmd, router, out).await,
        cmd @ Command::Blmovem { .. } => keys::exec_blmovem(cmd, router, client_id, client_registry, out).await,
        cmd @ Command::Lmpop { .. } => list::exec_lmpop(cmd, router, out).await,
        cmd @ Command::Blmpop { .. } => list::exec_blmpop(cmd, router, client_id, client_registry, out).await,
        Command::Bzpopmin { keys, timeout } => {
            handle_bzpop(router, client_id, client_registry, out, keys, timeout, true).await
        }
        cmd @ Command::Bzpopmax { .. } => zset::exec_bzpopmax(cmd, router, client_id, client_registry, out).await,
        cmd @ Command::Zmpop { .. } => zset::exec_zmpop(cmd, router, out).await,
        cmd @ Command::Bzmpop { .. } => zset::exec_bzmpop(cmd, router, client_id, client_registry, out).await,
        cmd @ Command::Hello { .. } => connection::exec_hello(cmd, router, client_id, client_registry, out, authenticated, auth_user).await,
        Command::Reset => connection::exec_reset(router, client_id, client_registry, out, asking, authenticated, auth_user).await,
        Command::Time => server::exec_time(out).await,
        Command::Echo(ref msg) => {
            write_resp_bulk(out, msg);
            false
        }
        cmd @ Command::Zrangestore { .. } => zset::exec_zrangestore(cmd, router, out).await,
        cmd @ (Command::Sintercard { .. } | Command::Zintercard { .. }) => set::exec_sintercard(cmd, router, out).await,
        Command::Sinter(ref keys)
        | Command::Sunion(ref keys)
        | Command::Sdiff(ref keys)
        | Command::Sunioncard { ref keys, .. }
        | Command::Sdiffcard { ref keys, .. } => {
            if keys.is_empty() {
                if matches!(cmd, Command::Sunioncard { .. } | Command::Sdiffcard { .. }) {
                    write_resp_integer(out, 0);
                } else {
                    out.extend_from_slice(b"*0\r\n");
                }
                return false;
            }
            let first_target = router.target_shard(&keys[0]);
            let all_same = keys[1..]
                .iter()
                .all(|k| router.target_shard(k) == first_target);
            if all_same {
                if first_target == router.shard_id {
                    execute_local_command(
                        &cmd,
                        &mut router.local_db.borrow_mut(),
                        out,
                        router.aof().as_deref(),
                    );
                } else {
                    let res = router.execute_remote(first_target, cmd).await;
                    out.extend_from_slice(&res);
                }
                return false;
            }
            if router.cluster_enabled
                && keys[1..]
                    .iter()
                    .any(|k| crate::router::key_slot(k) != crate::router::key_slot(&keys[0]))
            {
                out.extend_from_slice(
                    RESP_ERR_CROSSSLOT,
                );
                return false;
            }
            let mut sets = Vec::with_capacity(keys.len());
            for k in keys {
                match fetch_remote_set(router, k).await {
                    Ok(s) => sets.push(s),
                    Err(e) => {
                        out.extend_from_slice(&e);
                        return false;
                    }
                }
            }
            match cmd {
                Command::Sinter(_) => {
                    if sets.iter().any(|s| s.is_empty()) {
                        write_resp_set_len(out, 0);
                        return false;
                    }
                    sets.sort_unstable_by_key(|s| s.len());
                    let first = &sets[0];
                    let rest = &sets[1..];
                    let mut res = Vec::new();
                    for m in first {
                        if rest.iter().all(|s| s.contains(m)) {
                            res.push(m.clone());
                        }
                    }
                    write_resp_set_len(out, res.len());
                    for m in res {
                        write_resp_bulk(out, &m);
                    }
                }
                Command::Sunion(_) => {
                    let mut union_set = hashbrown::HashSet::new();
                    for s in sets {
                        for m in s {
                            union_set.insert(m);
                        }
                    }
                    write_resp_set_len(out, union_set.len());
                    for m in union_set {
                        write_resp_bulk(out, &m);
                    }
                }
                Command::Sdiff(_) => {
                    let first = sets.remove(0);
                    let mut diff = Vec::new();
                    for m in first {
                        if !sets.iter().any(|s| s.contains(&m)) {
                            diff.push(m);
                        }
                    }
                    write_resp_set_len(out, diff.len());
                    for m in diff {
                        write_resp_bulk(out, &m);
                    }
                }
                Command::Sunioncard { limit, .. } => {
                    let mut union_set = hashbrown::HashSet::new();
                    for s in sets {
                        for m in s {
                            union_set.insert(m);
                            if limit > 0 && union_set.len() >= limit {
                                break;
                            }
                        }
                        if limit > 0 && union_set.len() >= limit {
                            break;
                        }
                    }
                    let count = if limit > 0 {
                        union_set.len().min(limit)
                    } else {
                        union_set.len()
                    };
                    write_resp_integer(out, count as i64);
                }
                Command::Sdiffcard { limit, .. } => {
                    let first = sets.remove(0);
                    let mut count = 0;
                    for m in first {
                        if !sets.iter().any(|s| s.contains(&m)) {
                            count += 1;
                            if limit > 0 && count >= limit {
                                break;
                            }
                        }
                    }
                    write_resp_integer(out, count as i64);
                }
                _ => {}
            }
            false
        }
        cmd @ (Command::Sinterstore { .. } | Command::Sunionstore { .. } | Command::Sdiffstore { .. }) => set::exec_sinterstore(cmd, router, out).await,
        cmd @ (Command::Zdiff { .. } | Command::Zinter { .. } | Command::Zunion { .. }) => zset::exec_zdiff(cmd, router, out).await,
        Command::Zunionstore { .. } | Command::Zinterstore { .. } | Command::Zdiffstore { .. } => {
            let (destination, keys) = match &cmd {
                Command::Zunionstore {
                    destination, keys, ..
                }
                | Command::Zinterstore {
                    destination, keys, ..
                }
                | Command::Zdiffstore { destination, keys } => (destination, keys),
                _ => unreachable!(),
            };
            let dest_target = router.target_shard(destination);
            let all_same = keys.iter().all(|k| router.target_shard(k) == dest_target);
            if all_same {
                if dest_target == router.shard_id {
                    execute_local_command(
                        &cmd,
                        &mut router.local_db.borrow_mut(),
                        out,
                        router.aof().as_deref(),
                    );
                } else {
                    let res = router.execute_remote(dest_target, cmd).await;
                    out.extend_from_slice(&res);
                }
                return false;
            }
            if router.cluster_enabled
                && keys
                    .iter()
                    .any(|k| crate::router::key_slot(k) != crate::router::key_slot(destination))
            {
                out.extend_from_slice(
                    RESP_ERR_CROSSSLOT,
                );
                return false;
            }
            let mut maps = Vec::with_capacity(keys.len());
            for k in keys {
                match fetch_remote_zset(router, k).await {
                    Ok(m) => maps.push(m),
                    Err(e) => {
                        out.extend_from_slice(&e);
                        return false;
                    }
                }
            }
            let elements: Vec<(f64, Bytes)> = match &cmd {
                Command::Zdiffstore { .. } => {
                    let first = maps.remove(0);
                    first
                        .into_iter()
                        .filter(|(m, _)| !maps.iter().any(|other| other.contains_key(m)))
                        .map(|(m, s)| (s, m))
                        .collect()
                }
                Command::Zinterstore {
                    weights, aggregate, ..
                } => {
                    if maps.iter().any(|m| m.is_empty()) {
                        Vec::new()
                    } else {
                        let mut acc: hashbrown::HashMap<Bytes, f64> = hashbrown::HashMap::new();
                        for (i, m) in maps.into_iter().enumerate() {
                            let w = weights.get(i).copied().unwrap_or(1.0);
                            if i == 0 {
                                for (k, s) in m {
                                    let val = s * w;
                                    acc.insert(k, if val.is_nan() { 0.0 } else { val });
                                }
                            } else {
                                acc.retain(|k, cur| {
                                    if let Some(other_score) = m.get(k) {
                                        let val = *other_score * w;
                                        *cur = match aggregate {
                                            crate::table::Aggregate::Sum
                                            | crate::table::Aggregate::Count => {
                                                let r = *cur + val;
                                                if r.is_nan() { 0.0 } else { r }
                                            }
                                            crate::table::Aggregate::Min => cur.min(val),
                                            crate::table::Aggregate::Max => cur.max(val),
                                        };
                                        true
                                    } else {
                                        false
                                    }
                                });
                            }
                        }
                        acc.into_iter().map(|(m, s)| (s, m)).collect()
                    }
                }
                Command::Zunionstore {
                    weights, aggregate, ..
                } => {
                    let mut acc: hashbrown::HashMap<Bytes, f64> = hashbrown::HashMap::new();
                    for (i, m) in maps.into_iter().enumerate() {
                        let w = weights.get(i).copied().unwrap_or(1.0);
                        for (k, s) in m {
                            let val = s * w;
                            acc.entry(k)
                                .and_modify(|cur| {
                                    *cur = match aggregate {
                                        crate::table::Aggregate::Sum
                                        | crate::table::Aggregate::Count => {
                                            let r = *cur + val;
                                            if r.is_nan() { 0.0 } else { r }
                                        }
                                        crate::table::Aggregate::Min => cur.min(val),
                                        crate::table::Aggregate::Max => cur.max(val),
                                    };
                                })
                                .or_insert(if val.is_nan() { 0.0 } else { val });
                        }
                    }
                    acc.into_iter().map(|(m, s)| (s, m)).collect()
                }
                _ => Vec::new(),
            };
            let del_cmd = Command::Del(smallvec::smallvec![destination.clone()]);
            if dest_target == router.shard_id {
                let mut tmp = Vec::new();
                execute_local_command(
                    &del_cmd,
                    &mut router.local_db.borrow_mut(),
                    &mut tmp,
                    router.aof().as_deref(),
                );
            } else {
                let _ = router.execute_remote(dest_target, del_cmd).await;
            }
            let count = elements.len();
            if count > 0 {
                let zadd_cmd = Command::Zadd {
                    key: destination.clone(),
                    elements: elements.into(),
                    flags: crate::table::ZAddFlags::default(),
                };
                if dest_target == router.shard_id {
                    let mut tmp = Vec::new();
                    execute_local_command(
                        &zadd_cmd,
                        &mut router.local_db.borrow_mut(),
                        &mut tmp,
                        router.aof().as_deref(),
                    );
                } else {
                    let _ = router.execute_remote(dest_target, zadd_cmd).await;
                }
            }
            write_resp_integer(out, count as i64);
            false
        }
        Command::KeyspaceStats => {
            let (keys, expires) = router.keyspace_stats().await;
            out.extend_from_slice(format!("*2\r\n:{}\r\n:{}\r\n", keys, expires).as_bytes());
            false
        }
        Command::Dbsize => {
            let count = router.dbsize().await;
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
            false
        }
        cmd @ Command::Select(..) => connection::exec_select(cmd, router, client_id, client_registry, out).await,
        cmd @ Command::Slowlog(..) => server::exec_slowlog(cmd, out).await,
        Command::Commandlog(args) => {
            crate::slowlog::handle_commandlog(&args, out);
            false
        }
        Command::Lolwut(args) => {
            crate::slowlog::handle_lolwut(&args, out);
            false
        }
        Command::Sentinel(args) => {
            if !crate::cluster::get_cluster_hub(router.base_port)
                .handle_sentinel_discovery(&args, out)
            {
                crate::slowlog::handle_sentinel(&args, out);
            }
            false
        }
        Command::Flushdb | Command::Flushall => {
            let is_all = matches!(cmd, Command::Flushall);
            let cur_db = CURRENT_DB.get();
            // The slots a migration moves lose their keys: it stops.
            crate::asm::cancel_on_flush(router.base_port);
            if HAS_WATCHED_KEYS.load(atomic::Ordering::Relaxed) {
                let watched_keys_for_port: Vec<(usize, Bytes)> = {
                    let map = WATCHED_KEYS.read();
                    map.get(&router.port)
                        .map(|m| {
                            m.keys()
                                .filter(|(w_db, _)| is_all || *w_db == cur_db)
                                .cloned()
                                .collect()
                        })
                        .unwrap_or_default()
                };
                for (w_db, k) in watched_keys_for_port {
                    CURRENT_DB.set(w_db);
                    router.local_db.borrow_mut().select_db(w_db);
                    let ex = router.exists(k.clone()).await;
                    CURRENT_DB.set(cur_db);
                    router.local_db.borrow_mut().select_db(cur_db);
                    if ex {
                        touch_watched_key_in_db(router.port, w_db, k.as_ref());
                    }
                }
            }
            if !in_tx(client_id) {
                let n = if is_all {
                    router
                        .keyspace_stats_by_db()
                        .await
                        .into_values()
                        .map(|(k, _, _)| k)
                        .sum()
                } else {
                    router.dbsize().await
                };
                if n > 0 {
                    crate::table::add_lazyfreed_objects(n as u64);
                }
            }
            if is_all {
                router.flushall().await;
                // Like Redis killing its BGSAVE child, FLUSHALL aborts any
                // in-progress BGSAVE and clears the synthetic delay flag.
                RDB_BGSAVE_ABORTED.store(true, atomic::Ordering::SeqCst);
                RDB_BGSAVE_IN_PROGRESS.store(false, atomic::Ordering::Relaxed);
                save_empty_rdb_after_flushall(router).await;
            } else {
                router.flushdb().await;
            }
            notify_flush_invalidation(router.port, client_id);
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        cmd @ Command::Swapdb { .. } => server::exec_swapdb(cmd, router, client_id, out).await,
        cmd @ Command::Move { .. } => keys::exec_move(cmd, router, out).await,
        cmd @ Command::Touch(..) => keys::exec_touch(cmd, router, out).await,
        cmd @ Command::Rename { .. } => keys::exec_rename(cmd, router, client_id, out).await,
        cmd @ Command::Copy { .. } => keys::exec_copy(cmd, router, client_id, out).await,
        Command::Msetnx(ref pairs) => {
            if pairs.is_empty() {
                out.extend_from_slice(b":0\r\n");
                return false;
            }
            let first_shard = router.target_shard(&pairs[0].0);
            let all_same_shard = pairs
                .iter()
                .all(|(k, _)| router.target_shard(k) == first_shard);
            if !all_same_shard {
                if router.cluster_enabled {
                    out.extend_from_slice(
                        RESP_ERR_CROSSSLOT,
                    );
                } else {
                    out.extend_from_slice(&msetnx_across_shards(router, pairs, in_tx(client_id)).await);
                }
                return false;
            }
            if first_shard == router.shard_id {
                execute_local_command(
                    &cmd,
                    &mut router.local_db.borrow_mut(),
                    out,
                    router.aof().as_deref(),
                );
            } else {
                let res = router.execute_remote(first_shard, cmd).await;
                out.extend_from_slice(&res);
            }
            false
        }
        cmd @ Command::Pfcount { .. } => hyperloglog::exec_pfcount(cmd, router, out).await,
        cmd @ Command::Bitop { .. } => bitmap::exec_bitop(cmd, router, client_id, out).await,
        cmd @ Command::Pfmerge { .. } => hyperloglog::exec_pfmerge(cmd, router, out).await,
        Command::PfdebugSimd(_) => {
            out.extend_from_slice(b"+enabled\r\n");
            false
        }
        Command::Pfselftest => {
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        cmd @ (Command::Hexpire { .. } | Command::Httl { .. } | Command::Hpersist { .. } | Command::Hgetex { .. } | Command::Hsetex { .. } | Command::Xclaim { .. } | Command::Xautoclaim { .. }) => hash::exec_hexpire(cmd, router, out).await,
        Command::Save => server::exec_save(router, out).await,
        cmd @ Command::Bgsave { .. } => server::exec_bgsave(cmd, router, out).await,
        Command::Bgrewriteaof => server::exec_bgrewriteaof(router, out).await,
        Command::Lastsave => {
            let ts = router.lastsave();
            out.extend_from_slice(format!(":{}\r\n", ts).as_bytes());
            false
        }
        Command::Asking => {
            // Already handled at start of execute_command
            false
        }
        Command::Migrate {
            host,
            port,
            key,
            keys,
            destination_db,
            timeout_ms,
            copy,
            replace,
            auth,
        } => {
            let mut migrate_keys = Vec::new();
            if let Some(k) = key
                && !k.is_empty()
            {
                migrate_keys.push(k);
            }
            for k in keys {
                if !migrate_keys.contains(&k) {
                    migrate_keys.push(k);
                }
            }
            if migrate_keys.is_empty() {
                out.extend_from_slice(b"+NOKEY\r\n");
                return false;
            }

            // Redis treats a zero timeout as one second.
            let timeout =
                std::time::Duration::from_millis(if timeout_ms == 0 { 1000 } else { timeout_ms });
            let opts = MigrateOpts {
                db: Some(destination_db),
                auth: auth.map(|b| *b),
                copy,
                replace,
                timeout,
            };
            // Like Redis, connections to MIGRATE targets are cached (see
            // `migrate_cache_take`); a cached one that turns out to be dead
            // is replaced once. Unlike Redis, by credentials too: a
            // connection authenticated for one MIGRATE ... AUTH is never
            // reused by a MIGRATE with other (or no) credentials.
            let mut target = format!("{host}:{port}").into_bytes();
            if let Some((user, pass)) = &opts.auth {
                target.push(0);
                target.extend_from_slice(user.as_deref().unwrap_or(b"default"));
                target.push(0);
                target.extend_from_slice(pass);
            }
            let mut conn = migrate_cache_take(&target);
            let was_cached = conn.is_some();
            let mut res =
                migrate_keys_to_node(router, &migrate_keys, &host, port, opts.clone(), &mut conn)
                    .await;
            if was_cached && matches!(&res, Err(e) if e.starts_with("IOERR")) {
                conn = None;
                res = migrate_keys_to_node(router, &migrate_keys, &host, port, opts, &mut conn)
                    .await;
            }
            if let Some(c) = conn {
                migrate_cache_put(target, c);
            }
            match res {
                Ok(0) => out.extend_from_slice(b"+NOKEY\r\n"),
                Ok(_) => out.extend_from_slice(b"+OK\r\n"),
                Err(e) => out.extend_from_slice(format!("-{}\r\n", e).as_bytes()),
            }
            false
        }
        Command::Subscribe(_) | Command::Psubscribe(_) | Command::Ssubscribe(_) => false,
        cmd @ Command::Unsubscribe(..) => pubsub::exec_unsubscribe(cmd, out).await,
        cmd @ Command::Sunsubscribe(..) => pubsub::exec_sunsubscribe(cmd, out).await,
        cmd @ Command::Punsubscribe(..) => pubsub::exec_punsubscribe(cmd, out).await,
        Command::Publish { channel, message } => {
            if crate::cluster::cluster_mode(router.base_port) {
                crate::cluster::get_cluster_hub(router.base_port)
                    .broadcast_cluster_publish(false, &channel, &message);
            } else {
                propagate_publish(b"PUBLISH", &channel, &message);
            }
            let count = router.publish(channel, message).await;
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
            false
        }
        Command::Spublish { channel, message } => {
            if crate::cluster::cluster_mode(router.base_port) {
                crate::cluster::get_cluster_hub(router.base_port)
                    .broadcast_cluster_publish(true, &channel, &message);
            } else {
                propagate_publish(b"SPUBLISH", &channel, &message);
            }
            let count = router.spublish(channel, message).await;
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
            false
        }
        cmd @ Command::PubsubChannels(..) => other::exec_pubsub_channels(cmd, router, out).await,
        cmd @ Command::PubsubShardchannels(..) => other::exec_pubsub_shardchannels(cmd, router, out).await,
        cmd @ Command::PubsubNumsub(..) => other::exec_pubsub_numsub(cmd, router, out).await,
        cmd @ Command::PubsubShardnumsub(..) => other::exec_pubsub_shardnumsub(cmd, router, out).await,
        Command::PubsubNumpat => {
            let count = router.pubsub_numpat().await;
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
            false
        }
        Command::PubsubHelp => other::exec_pubsub_help(out).await,
        cmd @ Command::Keys(..) => keys::exec_keys(cmd, router, out).await,
        cmd @ Command::Scan { .. } => keys::exec_scan(cmd, router, out).await,
        Command::Randomkey => keys::exec_randomkey(router, out).await,
        Command::Expiretime(key, in_millis) => {
            let ts = router.expiretime(key, in_millis).await;
            crate::server_stats::note_key_lookup(ts != -2);
            write_resp_integer(out, ts);
            false
        }
        Command::Multi => {
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        Command::Exec => {
            out.extend_from_slice(b"-ERR EXEC without MULTI\r\n");
            false
        }
        Command::Discard => {
            out.extend_from_slice(b"-ERR DISCARD without MULTI\r\n");
            false
        }
        Command::Watch(keys) => {
            watch_command(router, client_id, &keys).await;
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        Command::Unwatch => {
            unwatch_keys(router.port, client_id);
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        cmd @ Command::Eval { .. } => scripting::exec_eval(cmd, router, out, auth_user).await,
        cmd @ Command::Evalsha { .. } => scripting::exec_evalsha(cmd, router, out, auth_user).await,
        Command::ScriptLoad(script) => {
            let sha = crate::scripting::load_script(&script);
            write_resp_bulk(out, sha.as_bytes());
            false
        }
        cmd @ Command::ScriptExists(..) => scripting::exec_script_exists(cmd, out).await,
        Command::ScriptKill => {
            out.extend_from_slice(crate::scripting::kill_running_script(router.port, true));
            false
        }
        Command::ScriptFlush => {
            crate::scripting::flush_scripts();
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        Command::CrdtDump => crdt::exec_crdt_dump(router, out).await,
        cmd @ Command::CrdtMerge(..) => crdt::exec_crdt_merge(cmd, router, out).await,
        cmd @ Command::CrdtGc(..) => crdt::exec_crdt_gc(cmd, router, out).await,
        cmd @ Command::FunctionLoad { .. } => scripting::exec_function_load(cmd, router, out).await,
        cmd @ Command::Fcall { .. } => scripting::exec_fcall(cmd, router, client_id, out, auth_user).await,
        cmd @ Command::FunctionList { .. } => scripting::exec_function_list(cmd, out).await,
        Command::FunctionDelete(lib) => {
            if crate::scripting::delete_function(&lib) {
                router.log_mutation(|| Command::FunctionDelete(lib.clone()));
                out.extend_from_slice(b"+OK\r\n");
            } else {
                write_resp_err(out, "ERR Library not found");
            }
            false
        }
        Command::FunctionDump => {
            let dump = crate::scripting::dump_functions();
            write_resp_bulk(out, &dump);
            false
        }
        cmd @ Command::FunctionRestore { .. } => scripting::exec_function_restore(cmd, router, out).await,
        Command::FunctionFlush => {
            crate::scripting::flush_functions();
            router.log_mutation(|| Command::FunctionFlush);
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        Command::FunctionKill => {
            out.extend_from_slice(crate::scripting::kill_running_script(router.port, false));
            false
        }
        Command::FunctionStats => scripting::exec_function_stats(router, out).await,
        cmd @ Command::FtCreate { .. } => search::exec_ft_create(cmd, router, out).await,
        cmd @ Command::FtSearch { .. } => search::exec_ft_search(cmd, router, out).await,
        cmd @ Command::FtAggregate { .. } => search::exec_ft_aggregate(cmd, router, out).await,
        cmd @ Command::FtInfo(..) => search::exec_ft_info(cmd, router, out).await,
        Command::FtDropIndex { index, dd } => {
            match router.drop_search_index(&index, dd).await {
                Ok(()) => out.extend_from_slice(b"+OK\r\n"),
                Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
            }
            false
        }
        Command::FtExplain { index: _, query } => {
            let ast = crate::search::parse_query(&query);
            let repr = format!("{:?}", ast);
            write_resp_bulk(out, repr.as_bytes());
            false
        }
        cmd @ Command::FtAdd { .. } => search::exec_ft_add(cmd, router, out).await,
        Command::FtList => {
            let names = crate::search::list_search_indices();
            write_resp_array_header(out, names.len());
            for name in names {
                write_resp_bulk(out, name.as_bytes());
            }
            false
        }
        cmd @ Command::FtAlter { .. } => search::exec_ft_alter(cmd, router, out).await,
        cmd @ Command::FtProfile { .. } => search::exec_ft_profile(cmd, router, out).await,
        #[cfg(not(feature = "xdp"))]
        Command::XdpInfo
        | Command::XdpRuleAdd { .. }
        | Command::XdpRuleDel(_)
        | Command::XdpRuleList
        | Command::XdpStats
        | Command::XdpSocket(_)
        | Command::XdpInject { .. }
        | Command::XdpPacket(_) => {
            out.extend_from_slice(b"-ERR XDP is not compiled into this build (cargo feature xdp)\r\n");
            false
        }
        #[cfg(feature = "xdp")]
        Command::XdpInfo => {
            let engine = crate::xdp::get_xdp_engine();
            for qid in 0..router.num_shards as u32 {
                let _ = engine.get_or_create_socket(router.port, qid);
            }
            let info = engine.info();
            write_resp_bulk(out, info.as_bytes());
            false
        }
        #[cfg(feature = "xdp")]
        Command::XdpRuleAdd { action, cidr } => {
            match crate::xdp::get_xdp_engine().add_rule(action, &cidr) {
                Ok(id) => write_resp_integer(out, id as i64),
                Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
            }
            false
        }
        #[cfg(feature = "xdp")]
        Command::XdpRuleDel(id) => {
            match crate::xdp::get_xdp_engine().del_rule(id) {
                Ok(()) => out.extend_from_slice(b"+OK\r\n"),
                Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
            }
            false
        }
        #[cfg(feature = "xdp")]
        Command::XdpRuleList => {
            let rules = crate::xdp::get_xdp_engine().list_rules();
            write_resp_array_header(out, rules.len());
            for r in rules {
                let line = format!("id:{} action:{} cidr:{}", r.id, r.action, r.cidr);
                write_resp_bulk(out, line.as_bytes());
            }
            false
        }
        #[cfg(feature = "xdp")]
        Command::XdpStats => {
            use std::sync::atomic::Ordering;
            let engine = crate::xdp::get_xdp_engine();
            out.extend_from_slice(b"*12\r\n");
            write_resp_bulk(out, b"rx_packets");
            write_resp_integer(out, engine.rx_packets.load(Ordering::Relaxed) as i64);
            write_resp_bulk(out, b"rx_bytes");
            write_resp_integer(out, engine.rx_bytes.load(Ordering::Relaxed) as i64);
            write_resp_bulk(out, b"dropped_packets");
            write_resp_integer(out, engine.dropped_packets.load(Ordering::Relaxed) as i64);
            write_resp_bulk(out, b"redirected_packets");
            write_resp_integer(
                out,
                engine.redirected_packets.load(Ordering::Relaxed) as i64,
            );
            write_resp_bulk(out, b"pass_packets");
            write_resp_integer(out, engine.pass_packets.load(Ordering::Relaxed) as i64);
            write_resp_bulk(out, b"rate_limit_drops");
            write_resp_integer(out, engine.rate_limit_drops.load(Ordering::Relaxed) as i64);
            false
        }
        #[cfg(feature = "xdp")]
        Command::XdpPacket(payload) => {
            let action = crate::xdp::get_xdp_engine().process_packet(&payload);
            let s = format!("+{}\r\n", action);
            out.extend_from_slice(s.as_bytes());
            false
        }
        #[cfg(feature = "xdp")]
        Command::XdpSocket(qid) => {
            let engine = crate::xdp::get_xdp_engine();
            let sock = engine.get_or_create_socket(router.port, qid);
            out.extend_from_slice(b"*8\r\n");
            write_resp_bulk(out, b"queue_id");
            write_resp_integer(out, qid as i64);
            write_resp_bulk(out, b"rx_len");
            write_resp_integer(out, sock.rx_ring.len() as i64);
            write_resp_bulk(out, b"fill_len");
            write_resp_integer(out, sock.fill_ring.len() as i64);
            write_resp_bulk(out, b"tx_len");
            write_resp_integer(out, sock.tx_ring.len() as i64);
            false
        }
        #[cfg(feature = "xdp")]
        Command::XdpInject { queue_id, payload } => {
            let engine = crate::xdp::get_xdp_engine();
            let sock = engine.get_or_create_socket(router.port, queue_id);
            if sock.inject_rx(&payload) {
                out.extend_from_slice(b"+OK\r\n");
            } else {
                out.extend_from_slice(b"-ERR ring full\r\n");
            }
            false
        }
        cmd @ Command::DflyCluster(..) => server::exec_dfly_cluster(cmd, router, out).await,
        cmd @ Command::DflyMigrate(..) => server::exec_dfly_migrate(cmd, router, out).await,
        Command::Stick(keys) => {
            let count = router.stick(&keys).await;
            write_resp_integer(out, count as i64);
            false
        }
        Command::Unstick(keys) => {
            let count = router.unstick(&keys).await;
            write_resp_integer(out, count as i64);
            false
        }
        Command::Sticky(key) => {
            let sticky = router.is_sticky(&key).await;
            write_resp_integer(out, i64::from(sticky));
            false
        }
        cmd @ Command::MemcachedSet { .. } => memcached::exec_memcached_set(cmd, router, out).await,
        cmd @ Command::MemcachedAdd { .. } => memcached::exec_memcached_add(cmd, router, out).await,
        cmd @ Command::MemcachedReplace { .. } => memcached::exec_memcached_replace(cmd, router, out).await,
        cmd @ Command::MemcachedGet { .. } => memcached::exec_memcached_get(cmd, router, out).await,
        cmd @ Command::MemcachedDelete { .. } => memcached::exec_memcached_delete(cmd, router, out).await,
        cmd @ Command::MemcachedIncr { .. } => memcached::exec_memcached_incr(cmd, router, out).await,
        cmd @ Command::MemcachedDecr { .. } => memcached::exec_memcached_decr(cmd, router, out).await,
        Command::MemcachedStats => {
            let dbsize = router.dbsize().await;
            out.extend_from_slice(format!("STAT pid {}\r\nSTAT uptime 3600\r\nSTAT version 1.6.0-rudis-dragonfly\r\nSTAT curr_items {}\r\nEND\r\n", std::process::id(), dbsize).as_bytes());
            false
        }
        Command::MemcachedVersion => {
            out.extend_from_slice(b"VERSION 1.6.0-rudis-dragonfly\r\n");
            false
        }
        Command::MemcachedQuit => true,
        Command::Shutdown { abort: true, .. } => {
            if crate::replication::abort_shutdown() {
                out.extend_from_slice(b"+OK\r\n");
            } else {
                out.extend_from_slice(b"-ERR No shutdown in progress.\r\n");
            }
            false
        }
        cmd @ Command::Shutdown { .. } => server::exec_shutdown(cmd, router, out).await,
        Command::Readonly => {
            if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                c.readonly = true;
            }
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        Command::Readwrite => {
            if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                c.readonly = false;
            }
            out.extend_from_slice(b"+OK\r\n");
            false
        }
        cmd @ Command::Wait { .. } => keys::exec_wait(cmd, router, client_id, out).await,
        cmd @ Command::WaitAof { .. } => keys::exec_wait_aof(cmd, router, client_id, out).await,
        cmd @ Command::Object(crate::resp::ObjectSubcommand::Help) => keys::exec_object(cmd, out).await,
        cmd @ Command::Xinfo(crate::resp::XinfoSubcommand::Help) => stream::exec_xinfo(cmd, out).await,
        Command::XgroupHelp => stream::exec_xgroup_help(out).await,
        Command::CommandCount => {
            crate::command_info::write_count(out);
            false
        }
        Command::CommandList => {
            crate::command_info::write_list(out, None);
            false
        }
        Command::CommandListFiltered {
            ref filter_type,
            ref filter_val,
        } => {
            crate::command_info::write_list(out, Some((filter_type.as_str(), filter_val.as_str())));
            false
        }
        Command::CommandGetkeys(ref cmd_args) => {
            write_command_getkeys(out, cmd_args);
            false
        }
        Command::CommandGetkeysAndFlags(ref cmd_args) => {
            write_command_getkeys_and_flags(out, cmd_args);
            false
        }
        Command::CommandInfo(ref cmds) => {
            crate::command_info::write_info(out, cmds, CURRENT_CLIENT_RESP3.get());
            false
        }
        Command::Quit => {
            out.extend_from_slice(b"+OK\r\n");
            true
        }
        cmd @ Command::Unknown(..) => other::exec_unknown(cmd, out).await,
        cmd @ Command::Memory(..) => server::exec_memory(cmd, router, out).await,
        Command::Latency(sub) => {
            if matches!(sub, LatencySubcommand::Histogram(_)) {
                router.flush_all_command_stats().await;
            }
            write_latency_response(&sub, out);
            false
        }
        Command::Debug(ref args) => {
            if let Some(sub) = args.first() {
                if sub.eq_ignore_ascii_case(b"clusterlink") {
                    // DEBUG CLUSTERLINK KILL TO|FROM <node-id>
                    if args.len() >= 4 && args[1].eq_ignore_ascii_case(b"kill") {
                        let dir = String::from_utf8_lossy(&args[2]);
                        let node_id = String::from_utf8_lossy(&args[3]);
                        crate::cluster::get_cluster_hub(router.base_port)
                            .kill_cluster_link(&dir, &node_id);
                        out.extend_from_slice(b"+OK\r\n");
                    } else {
                        out.extend_from_slice(
                            b"-ERR syntax: DEBUG CLUSTERLINK KILL TO|FROM <node-id>\r\n",
                        );
                    }
                    return false;
                }
                if sub.eq_ignore_ascii_case(b"repl-pause") {
                    if args
                        .get(1)
                        .is_some_and(|a| a.eq_ignore_ascii_case(b"before-rdb-channel"))
                    {
                        crate::replication::DEBUG_REPL_PAUSE_BEFORE_RDB_CHANNEL
                            .store(true, atomic::Ordering::Relaxed);
                    }
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                }
                if sub.eq_ignore_ascii_case(b"rebalance-slot") {
                    if args.len() != 3 {
                        out.extend_from_slice(
                            b"-ERR syntax: DEBUG REBALANCE-SLOT <slot> <shard_id|SUBSHARD>\r\n",
                        );
                        return false;
                    }
                    let slot = match std::str::from_utf8(&args[1])
                        .ok()
                        .and_then(|s| s.parse::<u16>().ok())
                    {
                        Some(s) if (s as usize) < crate::router::NUM_SLOTS => s,
                        _ => {
                            out.extend_from_slice(b"-ERR invalid slot\r\n");
                            return false;
                        }
                    };
                    let dst = if args[2].eq_ignore_ascii_case(b"subshard") {
                        crate::router::SUBSHARDED_SLOT
                    } else {
                        match std::str::from_utf8(&args[2])
                            .ok()
                            .and_then(|s| s.parse::<usize>().ok())
                        {
                            Some(sid) => sid,
                            None => {
                                out.extend_from_slice(b"-ERR invalid target shard\r\n");
                                return false;
                            }
                        }
                    };
                    match router.rebalance_slot_intra_node(slot, dst).await {
                        Ok(moved) => write_resp_integer(out, moved as i64),
                        Err(e) => write_resp_err(out, e),
                    }
                    return false;
                }
                if sub.eq_ignore_ascii_case(b"object") {
                    if let Some(key) = args.get(1) {
                        let shard_id = router.target_shard(key);
                        if shard_id == router.shard_id {
                            let mut db = router.local_db.borrow_mut();
                            // Like Redis, DEBUG OBJECT looks at the keyspace
                            // as stored: an expired key not yet deleted shows.
                            let _raw = ReplayingWrites::new();
                            if let Some(enc) = db.object_encoding(key) {
                                let (lru, idle) = db.lru_and_idletime(key).unwrap_or((0, 0));
                                out.extend_from_slice(format!("+Value at:0x12345678 refcount:1 encoding:{} serializedlength:10 lru:{} lru_seconds_idle:{}\r\n", enc, lru, idle).as_bytes());
                            } else {
                                out.extend_from_slice(b"-ERR no such key\r\n");
                            }
                        } else {
                            let res = router.execute_remote(shard_id, cmd).await;
                            out.extend_from_slice(&res);
                        }
                        return false;
                    }
                } else if sub.eq_ignore_ascii_case(b"pause-cron") {
                    let flag = args.get(1).map(|v| v.as_ref() == b"1").unwrap_or(false);
                    PAUSE_CRON.store(flag, atomic::Ordering::Relaxed);
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                } else if sub.eq_ignore_ascii_case(b"set-allow-access-expired") {
                    let flag = args.get(1).map(|v| v.as_ref() == b"1").unwrap_or(false);
                    ALLOW_ACCESS_EXPIRED.store(flag, atomic::Ordering::Relaxed);
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                } else if sub.eq_ignore_ascii_case(b"set-skip-checksum-validation") {
                    let flag = args.get(1).map(|v| v.as_ref() == b"1").unwrap_or(false);
                    crate::table::SKIP_DUMP_CHECKSUM.store(flag, atomic::Ordering::Relaxed);
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                } else if sub.eq_ignore_ascii_case(b"change-repl-id") {
                    crate::replication::cached_hub(router.base_port).change_replid();
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                } else if sub.eq_ignore_ascii_case(b"cross-shard-push-delay")
                    || sub.eq_ignore_ascii_case(b"cross-shard-move-timeout")
                {
                    let knob = if sub.eq_ignore_ascii_case(b"cross-shard-push-delay") {
                        &CROSS_SHARD_PUSH_DELAY_US
                    } else {
                        &CROSS_SHARD_MOVE_TIMEOUT_MS
                    };
                    match args.get(1).and_then(|v| std::str::from_utf8(v).ok()?.parse::<u64>().ok()) {
                        Some(v) => {
                            knob.store(v, atomic::Ordering::Relaxed);
                            out.extend_from_slice(b"+OK\r\n");
                        }
                        None => out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n"),
                    }
                    return false;
                } else if sub.eq_ignore_ascii_case(b"cross-shard-move-delay") {
                    match args.get(1).and_then(|v| std::str::from_utf8(v).ok()?.parse::<u64>().ok()) {
                        Some(us) => {
                            CROSS_SHARD_MOVE_DELAY_US.store(us, atomic::Ordering::Relaxed);
                            out.extend_from_slice(b"+OK\r\n");
                        }
                        None => out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n"),
                    }
                    return false;
                } else if sub.eq_ignore_ascii_case(b"segfault") {
                    // As in Redis: crash, to test the crash report
                    // (`crate::crash`). DEBUG is refused unless
                    // enable-debug-command allows it.
                    crate::log_warning!("DEBUG SEGFAULT: crashing the server on request");
                    // SAFETY: raise(3) with a valid signal; the crash
                    // handler reports it and the process dies by it.
                    unsafe {
                        libc::raise(libc::SIGSEGV);
                    }
                    return true;
                } else if sub.eq_ignore_ascii_case(b"asm-failpoint") {
                    crate::asm::set_fail_point(
                        args.get(1).map_or(&b""[..], |a| a),
                        args.get(2).map_or(&b""[..], |a| a),
                    );
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                } else if sub.eq_ignore_ascii_case(b"repl-pause") {
                    let point = args.get(1).map_or(&b""[..], |a| a);
                    crate::asm::set_repl_pause(if point.eq_ignore_ascii_case(b"clear") {
                        b""
                    } else {
                        point
                    });
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                } else if sub.eq_ignore_ascii_case(b"asm-trim-method") {
                    match crate::asm::set_trim_method(
                        args.get(1).map_or(&b""[..], |a| a),
                        args.get(2).map(|a| a.as_ref()),
                    ) {
                        Ok(()) => out.extend_from_slice(b"+OK\r\n"),
                        Err(e) => out.extend_from_slice(format!("-{e}\r\n").as_bytes()),
                    }
                    return false;
                } else if sub.eq_ignore_ascii_case(b"set-active-expire") {
                    let enabled = args.get(1).map(|v| v.as_ref() != b"0").unwrap_or(true);
                    PAUSE_CRON.store(!enabled, atomic::Ordering::Relaxed);
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                } else if sub.eq_ignore_ascii_case(b"sleep") && args.len() == 2 {
                    // Like Redis' single thread, every shard stalls.
                    if let Ok(s) = std::str::from_utf8(&args[1])
                        && let Ok(secs) = s.parse::<f64>()
                        && secs.is_finite()
                        && secs > 0.0
                    {
                        router
                            .debug_sleep_all(
                                std::time::Duration::from_secs_f64(secs),
                                args[1].clone(),
                            )
                            .await;
                    }
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                } else if sub.eq_ignore_ascii_case(b"panic") {
                    panic!("DEBUG PANIC requested by client");
                } else if sub.eq_ignore_ascii_case(b"digest") && args.len() == 1 {
                    let d = router.debug_digest().await;
                    crate::debug_cmd::write_digest(out, &d);
                    return false;
                } else if sub.eq_ignore_ascii_case(b"digest-value") {
                    let digests = router.debug_digest_values(&args[1..]).await;
                    crate::debug_cmd::write_digest_array(out, &digests);
                    return false;
                } else if sub.eq_ignore_ascii_case(b"reload") {
                    match crate::debug_cmd::parse_reload_options(&args[1..]) {
                        Err(e) => write_resp_err(out, e),
                        Ok(save) => match router.debug_reload(save).await {
                            Ok(()) => {
                                println!("DB reloaded by DEBUG RELOAD");
                                out.extend_from_slice(b"+OK\r\n");
                            }
                            Err(e) => {
                                eprintln!("DEBUG RELOAD failed: {}", e);
                                out.extend_from_slice(
                                    b"-ERR Error trying to load the RDB dump, check server logs.\r\n",
                                );
                            }
                        },
                    }
                    return false;
                } else if sub.eq_ignore_ascii_case(b"loadaof") && args.len() == 1 {
                    match router.debug_loadaof().await {
                        Ok(()) => {
                            println!("Append Only File loaded by DEBUG LOADAOF");
                            out.extend_from_slice(b"+OK\r\n");
                        }
                        Err(e) => write_resp_err(out, e),
                    }
                    return false;
                } else if sub.eq_ignore_ascii_case(b"populate") && (2..=4).contains(&args.len()) {
                    let count = crate::debug_cmd::parse_non_negative(&args[1]);
                    let size = args
                        .get(3)
                        .map(|s| crate::debug_cmd::parse_non_negative(s))
                        .transpose();
                    match (count, size) {
                        (Err(e), _) | (_, Err(e)) => write_resp_err(out, e),
                        (Ok(count), Ok(size)) => {
                            let prefix = args
                                .get(2)
                                .cloned()
                                .unwrap_or_else(|| Bytes::from_static(b"key"));
                            router.debug_populate(count, prefix, size).await;
                            out.extend_from_slice(b"+OK\r\n");
                        }
                    }
                    return false;
                } else if sub.eq_ignore_ascii_case(b"replicate") && args.len() >= 2 {
                    // Sent to the replicas only, never executed or logged
                    // to the AOF (Redis uses it to test replica error
                    // handling and data divergence).
                    let bytes = crate::debug_cmd::encode_resp_array(&args[1..]);
                    crate::replication::propagate_shard_bytes(router.base_port, router.shard_id, &bytes);
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                } else if (sub.eq_ignore_ascii_case(b"stringmatch-len")
                    || sub.eq_ignore_ascii_case(b"stringmatch-test"))
                    && args.len() == 1
                {
                    crate::debug_cmd::stringmatch_fuzz();
                    out.extend_from_slice(b"+Apparently Rudis did not crash: test passed\r\n");
                    return false;
                } else if sub.as_ref() == crate::router::DEBUG_DIGEST_SHARD
                    || sub.as_ref() == crate::router::DEBUG_KEYSIZES_SHARD
                    || sub.as_ref() == crate::router::DEBUG_SLOTSTATS_SHARD
                    || sub.as_ref() == crate::router::DEBUG_LOADAOF_SHARD
                    || sub.as_ref() == crate::router::DEBUG_POPULATE_SHARD
                    || sub.as_ref() == crate::router::DEBUG_FLUSH_SHARD
                {
                    // Internal shard messages, not client subcommands.
                    crate::debug_cmd::write_unknown_subcommand(out, sub);
                    return false;
                }
            } else {
                out.extend_from_slice(b"-ERR wrong number of arguments for 'debug' command\r\n");
                return false;
            }
            // HELP, PROTOCOL, ERROR, LOG, the accepted no-op subcommands and
            // the unknown-subcommand error need no shard data beyond this one.
            crate::debug_cmd::execute_shard_debug(
                args,
                &mut router.local_db.borrow_mut(),
                out,
                router.aof().as_deref(),
            );
            false
        }
        Command::DflyFlow { .. } => false,
    }
    }
    .await;

    if let Some(start_len) = reply_mode_start
        && !is_client_reply_cmd
        && initial_reply_mode != crate::resp::ClientReplyMode::On
    {
        out.truncate(start_len);
        if initial_reply_mode == crate::resp::ClientReplyMode::Skip
            && let Some(c) = client_registry.borrow_mut().get_mut(&client_id)
        {
            c.reply_mode = crate::resp::ClientReplyMode::On;
        }
    }
    _slowlog_guard.reply_bytes = out.len().saturating_sub(error_stat_start);
    if cmd_stat_guard.rejected.get() || blocked_rejected_pending(router.port, client_id) {
        // Refused, not failed: `CmdStatGuard` counts it as rejected.
        if let Some(prefix) = out[error_stat_start..]
            .strip_prefix(b"-")
            .and_then(|e| e.split(|&b| b == b' ').next())
            .and_then(|p| std::str::from_utf8(p).ok())
        {
            record_error_stat(prefix, None);
        }
    } else {
        record_reply_error_stat(out, error_stat_start, cmd_stat_guard.name);
    }
    ret
}

/// LMPOP / BLMPOP: pops up to `count` items from the first of `keys` that
/// holds a non-empty list (logging it as the LPOP / RPOP of what was
/// popped). `Err` when an error reply was written to `out`.
async fn lmpop_first_nonempty(
    router: &Router,
    keys: &[Bytes],
    where_from: crate::table::ListDirection,
    count: usize,
    out: &mut Vec<u8>,
) -> Result<Option<(Bytes, Vec<Bytes>)>, ()> {
    for k in keys {
        let target = router.target_shard(k);
        if target == router.shard_id {
            let mut db = router.local_db.borrow_mut();
            if !db.exists(k) {
                continue;
            }
            let res = match where_from {
                crate::table::ListDirection::Left => db.lpop(k, count),
                crate::table::ListDirection::Right => db.rpop(k, count),
            };
            match res {
                Ok(vals) => {
                    if !vals.is_empty() {
                        let rep_cmd = match where_from {
                            crate::table::ListDirection::Left => Command::Lpop {
                                key: k.clone(),
                                count: Some(vals.len()),
                            },
                            crate::table::ListDirection::Right => Command::Rpop {
                                key: k.clone(),
                                count: Some(vals.len()),
                            },
                        };
                        if let Some(bytes) = crate::aof::command_to_resp(&rep_cmd) {
                            if let Some(aof_w) = &router.aof() {
                                aof_w.borrow_mut().append(&bytes);
                            }
                            if crate::replication::has_connected_replicas(router.base_port) {
                                crate::replication::propagate_shard_bytes(
                                    router.base_port,
                                    router.shard_id,
                                    &bytes,
                                );
                            }
                        }
                        return Ok(Some((k.clone(), vals)));
                    }
                }
                Err(err) => {
                    write_resp_err(out, err);
                    return Err(());
                }
            }
        } else {
            let remote_cmd = match where_from {
                crate::table::ListDirection::Left => Command::Lpop {
                    key: k.clone(),
                    count: Some(count),
                },
                crate::table::ListDirection::Right => Command::Rpop {
                    key: k.clone(),
                    count: Some(count),
                },
            };
            let remote_res = router.execute_remote(target, remote_cmd).await;
            if remote_res.starts_with(b"-WRONGTYPE") {
                out.extend_from_slice(&remote_res);
                return Err(());
            }
            if remote_res.starts_with(b"*")
                && !remote_res.starts_with(b"*-1")
                && !remote_res.starts_with(b"*0")
                && let Some(vals) = parse_array_from_resp(&remote_res)
                && !vals.is_empty()
            {
                return Ok(Some((k.clone(), vals)));
            }
        }
    }
    Ok(None)
}

/// The `[key, [value, ...]]` reply of LMPOP / BLMPOP.
fn write_key_and_values(out: &mut Vec<u8>, k: &[u8], vals: &[Bytes]) {
    out.extend_from_slice(b"*2\r\n$");
    out.extend_from_slice(k.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(k);
    out.extend_from_slice(b"\r\n*");
    out.extend_from_slice(vals.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    for v in vals {
        out.extend_from_slice(b"$");
        out.extend_from_slice(v.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(v);
        out.extend_from_slice(b"\r\n");
    }
}

/// ZMPOP / BZMPOP: pops up to `count` members from the first of `keys`
/// that holds a non-empty sorted set (logging it as the ZPOPMIN / ZPOPMAX
/// of what was popped). `Err` when an error reply was written to `out`.
async fn zmpop_first_nonempty(
    router: &Router,
    keys: &[Bytes],
    is_min: bool,
    count: usize,
    out: &mut Vec<u8>,
) -> Result<Option<(Bytes, Vec<(Bytes, f64)>)>, ()> {
    for k in keys {
        let target = router.target_shard(k);
        if target == router.shard_id {
            let mut db = router.local_db.borrow_mut();
            if !db.exists(k) {
                continue;
            }
            let res = if is_min {
                db.zpopmin(k, count)
            } else {
                db.zpopmax(k, count)
            };
            match res {
                Ok(items) => {
                    if !items.is_empty() {
                        let rep_cmd = if is_min {
                            Command::Zpopmin {
                                key: k.clone(),
                                count: Some(items.len()),
                            }
                        } else {
                            Command::Zpopmax {
                                key: k.clone(),
                                count: Some(items.len()),
                            }
                        };
                        if let Some(bytes) = crate::aof::command_to_resp(&rep_cmd) {
                            if let Some(aof_w) = &router.aof() {
                                aof_w.borrow_mut().append(&bytes);
                            }
                            if crate::replication::has_connected_replicas(router.base_port) {
                                crate::replication::propagate_shard_bytes(
                                    router.base_port,
                                    router.shard_id,
                                    &bytes,
                                );
                            }
                        }
                        return Ok(Some((k.clone(), items)));
                    }
                }
                Err(err) => {
                    write_resp_err(out, err);
                    return Err(());
                }
            }
        } else {
            let remote_cmd = if is_min {
                Command::Zpopmin {
                    key: k.clone(),
                    count: Some(count),
                }
            } else {
                Command::Zpopmax {
                    key: k.clone(),
                    count: Some(count),
                }
            };
            let remote_res = router.execute_remote(target, remote_cmd).await;
            if remote_res.starts_with(b"-WRONGTYPE") {
                out.extend_from_slice(&remote_res);
                return Err(());
            }
            if let Some(items) = parse_zpop_items(&remote_res)
                && !items.is_empty()
            {
                return Ok(Some((k.clone(), items)));
            }
        }
    }
    Ok(None)
}

/// BLPOP / BRPOP: pops one item from the first of `keys` holding a
/// non-empty list, or blocks until one can, or `timeout` passes.
#[allow(clippy::too_many_arguments)]
async fn blocking_list_pop(
    from: crate::table::ListDirection,
    keys: Vec<Bytes>,
    timeout: f64,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    let left = matches!(from, crate::table::ListDirection::Left);
    let pop_local = |db: &mut ShardDb, k: &Bytes| if left { db.lpop(k, 1) } else { db.rpop(k, 1) };
    let pop_cmd = |key: Bytes| {
        if left {
            Command::Lpop { key, count: None }
        } else {
            Command::Rpop { key, count: None }
        }
    };
    let pop_type = if left {
        crate::block::ListPopType::Left
    } else {
        crate::block::ListPopType::Right
    };
    let mut popped: Option<(Bytes, Bytes)> = None;
    let mut popped_locally = false;
    for k in &keys {
        let target = router.target_shard(k);
        if target == router.shard_id {
            let mut db = router.local_db.borrow_mut();
            let exists = db.exists(k);
            if !exists {
                continue;
            }
            match pop_local(&mut db, k) {
                Ok(mut vals) => {
                    if let Some(v) = vals.pop() {
                        popped = Some((k.clone(), v));
                        popped_locally = true;
                        break;
                    }
                }
                Err(err) => {
                    write_resp_err(out, err);
                    return false;
                }
            }
        } else {
            let remote_res = router.execute_remote(target, pop_cmd(k.clone())).await;
            if remote_res.starts_with(b"-") {
                out.extend_from_slice(&remote_res);
                return false;
            }
            if let Some(v) = parse_bulk_str_from_resp(&remote_res) {
                popped = Some((k.clone(), v));
                break;
            }
        }
    }

    if let Some((k, v)) = popped {
        // A remote pop was already logged and replicated by the owner
        // shard's execute_local_command; only a local pop needs it here.
        if popped_locally {
            let rep_cmd = pop_cmd(k.clone());
            if let Some(bytes) = crate::aof::command_to_resp(&rep_cmd) {
                if let Some(aof_w) = &router.aof() {
                    aof_w.borrow_mut().append(&bytes);
                }
                if crate::replication::has_connected_replicas(router.base_port) {
                    crate::replication::propagate_shard_bytes(
                        router.base_port,
                        router.shard_id,
                        &bytes,
                    );
                }
            }
        }
        write_key_value(out, &k, &v);
        return false;
    }

    if in_tx(client_id) {
        write_resp_null_array(out);
        return false;
    }

    let _guard = BlockedClientGuard {
        port: router.port,
        client_id,
    };
    let (tx, rx) = flume::bounded(1);
    {
        let hub_arc = crate::block::get_block_hub_for_port(router.port);
        let mut hub = hub_arc.lock();
        hub.register_blocked_client(client_id, tx.clone());
        for k in &keys {
            hub.register_list_waiter(client_id, k.clone(), pop_type, 1, tx.clone());
        }
    }
    recheck_blocking_keys(router, keys.iter());

    let raw_fd = client_registry.borrow().get(&client_id).map(|c| c.raw_fd);
    let (recv_res, client_disconnected) = wait_for_blocked_result(&rx, timeout, raw_fd).await;
    if client_disconnected {
        return true;
    }

    match recv_res {
        Some(crate::block::BlockedListResult::Popped(k, mut vals)) => {
            if let Some(v) = vals.pop() {
                write_key_value(out, &k, &v);
            } else {
                write_resp_null_array(out);
            }
        }
        Some(crate::block::BlockedListResult::Unblocked(
            crate::block::ClientUnblockType::WrongType,
        )) => {
            out.extend_from_slice(errors::WRONGTYPE_REPLY);
        }
        Some(crate::block::BlockedListResult::Unblocked(
            crate::block::ClientUnblockType::NoPerm,
        )) => {
            out.extend_from_slice(BLOCKED_NOPERM_REPLY);
        }
        Some(crate::block::BlockedListResult::Unblocked(
            crate::block::ClientUnblockType::Error,
        )) => {
            out.extend_from_slice(RESP_ERR_UNBLOCKED);
        }
        Some(crate::block::BlockedListResult::Unblocked(
            crate::block::ClientUnblockType::Moved(slot),
        )) => {
            blocked_moved_reply(router, slot, out);
        }
        _ => {
            write_resp_null_array(out);
        }
    }
    false
}

/// A `[key, value]` reply.
fn write_key_value(out: &mut Vec<u8>, k: &[u8], v: &[u8]) {
    out.extend_from_slice(b"*2\r\n$");
    out.extend_from_slice(k.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(k);
    out.extend_from_slice(b"\r\n$");
    out.extend_from_slice(v.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(v);
    out.extend_from_slice(b"\r\n");
}

#[cfg(feature = "mcp")]
async fn collect_cdc_statuses_json(base_port: u16) -> Vec<serde_json::Value> {
    let mut list_buf = Vec::new();
    crate::cdc::run_for_port(base_port, "CDC.LIST", &[], &mut list_buf).await;
    let (list_val, list_err) = crate::mcp::resp_bytes_to_json(&list_buf);
    if list_err {
        return Vec::new();
    }
    let Some(names) = list_val.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(names.len());
    for n in names {
        let Some(name_str) = n.as_str() else {
            continue;
        };
        let mut st_buf = Vec::new();
        crate::cdc::run_for_port(
            base_port,
            "CDC.STATUS",
            &[Bytes::from(name_str.to_string())],
            &mut st_buf,
        )
        .await;
        let (st_val, st_err) = crate::mcp::resp_bytes_to_json(&st_buf);
        if st_err {
            out.push(serde_json::json!({ "name": name_str, "error": st_val }));
        } else {
            out.push(crate::mcp::resp_flat_kv_to_object(st_val));
        }
    }
    out
}

#[cfg(feature = "mcp")]
#[allow(clippy::too_many_arguments)]
async fn execute_mcp_tool_call(
    tool: &str,
    args: &serde_json::Value,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    asking: &mut bool,
    authenticated: &mut bool,
    auth_user: &mut String,
) -> (serde_json::Value, bool) {
    if let Some((mut val, is_err)) = crate::mcp::try_execute_ops_tool(router.base_port, tool, args)
    {
        if !is_err {
            match tool {
                "rudis_inspect_memory" => {
                    let mut doc_buf = Vec::new();
                    server::exec_memory(
                        Command::Memory(MemorySubcommand::Doctor),
                        router,
                        &mut doc_buf,
                    )
                    .await;
                    let (doc_val, _) = crate::mcp::resp_bytes_to_json(&doc_buf);

                    let mut stats_buf = Vec::new();
                    server::exec_memory(
                        Command::Memory(MemorySubcommand::Stats),
                        router,
                        &mut stats_buf,
                    )
                    .await;
                    let (stats_val, _) = crate::mcp::resp_bytes_to_json(&stats_buf);
                    let stats_obj = crate::mcp::resp_flat_kv_to_object(stats_val);

                    if let Some(obj) = val.as_object_mut() {
                        obj.insert("memory_doctor".to_string(), doc_val);
                        obj.insert("memory_stats".to_string(), stats_obj);
                    }
                }
                "rudis_inspect_cdc_and_replication" => {
                    let cdc_items = collect_cdc_statuses_json(router.base_port).await;
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert(
                            "cdc_subscriptions".to_string(),
                            serde_json::Value::Array(cdc_items),
                        );
                    }
                }
                "rudis_diagnose_all" => {
                    let cdc_items = collect_cdc_statuses_json(router.base_port).await;
                    if let Some(signals) = val.get_mut("signals").and_then(|v| v.as_object_mut()) {
                        signals.insert("cdc".to_string(), serde_json::Value::Array(cdc_items));
                    }
                }
                _ => {}
            }
        }
        return (val, is_err);
    }

    let planned = match crate::mcp::plan_tool_command(tool, args) {
        Ok(cmd) => cmd,
        Err(e) => return (serde_json::Value::String(e), true),
    };
    let mut sub_out = Vec::new();
    Box::pin(execute_command(
        planned,
        router,
        client_id,
        client_registry,
        &mut sub_out,
        asking,
        authenticated,
        auth_user,
    ))
    .await;
    let (val, is_err) = crate::mcp::resp_bytes_to_json(&sub_out);
    if tool == "rudis_safe_remediate" && !is_err {
        let param = args
            .get("parameter")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let value = args
            .get("value")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        return (
            serde_json::json!({
                "applied": true,
                "parameter": param,
                "value": value,
                "result": val,
            }),
            false,
        );
    }
    (val, is_err)
}
