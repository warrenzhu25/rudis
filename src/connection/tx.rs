//! MULTI / EXEC.

use super::*;
use crate::router::next_tx_id;

/// Publishes a client's MULTI state for CLIENT LIST (`multi`,
/// `multi-mem`) and `maxmemory-clients` after a step that may have
/// changed it (`queued_before`: the queue length before the step).
pub(crate) fn publish_tx_state(
    port: u16,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    client_id: u64,
    in_multi: bool,
    tx_queue: &[Command],
    queued_before: usize,
) {
    use std::sync::atomic::Ordering::Relaxed;
    let reg = client_registry.borrow();
    let Some(c) = reg.get(&client_id) else {
        return;
    };
    if !in_multi {
        c.stats.multi_count.store(-1, Relaxed);
        c.stats.multi_mem.store(0, Relaxed);
        return;
    }
    if tx_queue.len() < queued_before || c.stats.multi_count.load(Relaxed) < 0 {
        // A new MULTI (or the queue shrank): recount it whole.
        let mem = tx_queue.iter().map(queued_command_mem).sum();
        c.stats.multi_mem.store(mem, Relaxed);
    } else {
        let added: usize = tx_queue[queued_before..]
            .iter()
            .map(queued_command_mem)
            .sum();
        c.stats.multi_mem.fetch_add(added, Relaxed);
    }
    c.stats.multi_count.store(tx_queue.len() as i64, Relaxed);
    // maxmemory-clients: a growing MULTI queue is checked as it grows, as
    // Redis evicts on queueing.
    if tx_queue.len() > queued_before && maxmemory_clients_limit(port) > 0 {
        let now = Instant::now();
        let idle = now.duration_since(c.last_active).as_secs();
        // Each part once (the last measurement already includes the
        // queue, so it isn't the base here).
        let (qbuf, qbuf_free) = c.effective_qbuf(idle);
        let my_mem =
            CLIENT_BASE_MEM + qbuf + qbuf_free + c.omem_now() + c.stats.multi_mem.load(Relaxed);
        drop(reg);
        client_evicted_for_memory(port, client_id, my_mem);
    }
}

/// The bytes a command queued in MULTI holds: its arguments.
pub(crate) fn queued_command_mem(cmd: &Command) -> usize {
    let (argv, _) = crate::slowlog::command_to_slowlog_argv(cmd);
    argv.iter().map(|a| a.len()).sum::<usize>() + 16 * argv.len()
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_tx_step(
    cmd: Command,
    router: &Rc<Router>,
    client_id: u64,
    client_registry: &Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
    out_buf: &mut Vec<u8>,
    asking: &mut bool,
    authenticated: &mut bool,
    auth_user: &mut String,
    in_multi: &mut bool,
    tx_queue: &mut Vec<Command>,
    tx_has_error: &mut bool,
) -> bool {
    let was_in_multi = *in_multi;
    let queued_before = tx_queue.len();
    let quit = execute_tx_step_inner(
        cmd,
        router,
        client_id,
        client_registry,
        out_buf,
        asking,
        authenticated,
        auth_user,
        in_multi,
        tx_queue,
        tx_has_error,
    )
    .await;
    if was_in_multi || *in_multi {
        publish_tx_state(
            router.base_port,
            client_registry,
            client_id,
            *in_multi,
            tx_queue,
            queued_before,
        );
    }
    quit
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_tx_step_inner(
    cmd: Command,
    router: &Rc<Router>,
    client_id: u64,
    client_registry: &Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
    out_buf: &mut Vec<u8>,
    asking: &mut bool,
    authenticated: &mut bool,
    auth_user: &mut String,
    in_multi: &mut bool,
    tx_queue: &mut Vec<Command>,
    tx_has_error: &mut bool,
) -> bool {
    if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
        CURRENT_DB.set(c.db);
        if !in_tx(client_id) {
            c.last_active = Instant::now();
            c.last_cmd = get_cmd_name(&cmd);
        }
    }
    if *in_multi {
        match cmd {
            Command::Multi => {
                record_cmd_stat("MULTI");
                record_failed_stat("MULTI");
                record_error_stat("ERR", None);
                if let Some(c) = client_registry.borrow().get(&client_id) {
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                out_buf.extend_from_slice(b"-ERR MULTI calls can not be nested\r\n");
                false
            }
            Command::Watch(_) => {
                record_cmd_stat("WATCH");
                record_failed_stat("WATCH");
                record_error_stat("ERR", None);
                if let Some(c) = client_registry.borrow().get(&client_id) {
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                out_buf.extend_from_slice(b"-ERR WATCH inside MULTI is not allowed\r\n");
                false
            }
            Command::Unwatch => {
                record_cmd_stat("UNWATCH");
                if let Some(c) = client_registry.borrow().get(&client_id) {
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                out_buf.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::Discard => {
                record_cmd_stat("DISCARD");
                if let Some(c) = client_registry.borrow().get(&client_id) {
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                *in_multi = false;
                tx_queue.clear();
                *tx_has_error = false;
                unwatch_keys(router.port, client_id);
                out_buf.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::Reset => {
                record_cmd_stat("RESET");
                *in_multi = false;
                tx_queue.clear();
                *tx_has_error = false;
                unwatch_keys(router.port, client_id);
                if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                    c.name = None;
                    c.is_resp3 = client_default_resp3();
                    c.db = 0;
                    c.is_monitor = false;
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                CURRENT_DB.set(0);
                router.local_db.borrow_mut().select_db(0);
                CLIENT_NO_TOUCH.set(false);
                update_global_client_resp3(router.port, client_id, client_default_resp3());
                update_global_client_auth(router.port, client_id, "default");
                unregister_client_tracking(router.port, client_id);
                unregister_monitor_client(router.port, client_id);
                reset_client_pubsub(router, client_id);

                let acl = crate::acl::get_acl_for_port(router.port);
                let default_requires_auth = acl.read().is_auth_required_for_default();
                *authenticated = !default_requires_auth;
                *auth_user = "default".to_string();

                out_buf.extend_from_slice(b"+RESET\r\n");
                false
            }
            Command::Exec => {
                let _cluster_flush_guard =
                    crate::cluster::defer_cluster_link_flush(router.base_port);
                // Timed as a whole, as Redis does (its queued commands are
                // also counted on their own); CLUSTER SLOT-STATS gives the
                // transaction's slot the same time.
                struct ExecStat(Option<u16>, std::time::Instant);
                impl Drop for ExecStat {
                    fn drop(&mut self) {
                        let nanos = self.1.elapsed().as_nanos() as u64;
                        record_cmd_stats("EXEC", 1, nanos);
                        crate::slot_stats::record_cpu(self.0, nanos);
                    }
                }
                let _exec_stat = ExecStat(
                    crate::slot_stats::take_exec_slot(),
                    std::time::Instant::now(),
                );
                let monitor_addr = if has_monitor_clients() {
                    let addr_s = client_registry
                        .borrow()
                        .get(&client_id)
                        .map(|c| c.addr.to_string())
                        .unwrap_or_default();
                    broadcast_monitor(router.port, &addr_s, &[Bytes::from_static(b"multi")]);
                    Some(addr_s)
                } else {
                    None
                };
                if let Some(c) = client_registry.borrow().get(&client_id) {
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                *in_multi = false;
                // EXEC itself is refused while a script runs past its time
                // limit: like Redis, the transaction is discarded with the
                // reason.
                if let Some(busy) = crate::scripting::busy_script_reply(router.port) {
                    record_failed_stat("EXEC");
                    record_error_stat("EXECABORT", None);
                    tx_queue.clear();
                    *tx_has_error = false;
                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                        unwatch_keys(router.port, client_id);
                    }
                    out_buf.extend_from_slice(b"-EXECABORT Transaction discarded because of: ");
                    out_buf.extend_from_slice(&busy[1..]);
                    return false;
                }
                // So is a transaction with writes the server no longer takes
                // (as Redis checks an EXEC like its writes): a replica now, or
                // too few good replicas. Checked here, so none of it runs.
                let tx_writes = tx_queue
                    .iter()
                    .any(|c| c.is_write_command() || crate::aof::command_to_resp(c).is_some());
                let refused: Option<&[u8]> = if let Some(down) =
                    tx_queue.iter().find_map(|c| masterdown_refuses(router, c))
                {
                    Some(down)
                } else if !tx_writes {
                    None
                } else if crate::replication::HAS_SLAVE_INSTANCE.load(Ordering::Relaxed)
                    && REPLICA_READ_ONLY.load(Ordering::Relaxed)
                    && crate::replication::cached_hub(router.base_port).is_slave()
                {
                    Some(b"READONLY You can't write against a read only replica.\r\n")
                } else if MIN_REPLICAS_TO_WRITE.load(Ordering::Relaxed) > 0
                    && not_enough_good_replicas(router.base_port)
                {
                    Some(b"NOREPLICAS Not enough good replicas to write.\r\n")
                } else {
                    None
                };
                // And one with a write that uses memory, over maxmemory.
                let refused = match refused {
                    Some(r) => Some(r),
                    None => {
                        let mut oom = false;
                        for c in tx_queue.iter() {
                            if oom_refuses(router, c, client_id, out_buf).await {
                                oom = true;
                                break;
                            }
                        }
                        oom.then_some(
                            &b"OOM command not allowed when used memory > 'maxmemory'.\r\n"[..],
                        )
                    }
                };
                if let Some(reason) = refused {
                    record_failed_stat("EXEC");
                    record_error_stat("EXECABORT", None);
                    tx_queue.clear();
                    *tx_has_error = false;
                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                        unwatch_keys(router.port, client_id);
                    }
                    out_buf.extend_from_slice(b"-EXECABORT Transaction discarded because of: ");
                    out_buf.extend_from_slice(reason);
                    return false;
                }
                if *tx_has_error {
                    if let Some(ref addr_s) = monitor_addr {
                        broadcast_monitor(router.port, addr_s, &[Bytes::from_static(b"exec")]);
                    }
                    record_failed_stat("EXEC");
                    record_error_stat("EXECABORT", None);
                    tx_queue.clear();
                    *tx_has_error = false;
                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                        unwatch_keys(router.port, client_id);
                    }
                    out_buf.extend_from_slice(
                        b"-EXECABORT Transaction discarded because of previous errors.\r\n",
                    );
                    false
                } else if (router.cluster_enabled && tx_has_cross_slot(tx_queue))
                    || (cross_shard_strict()
                        && router.num_shards > 1
                        && keys_on_several_shards(
                            tx_queue.iter().flat_map(cmd_keys),
                            router.num_shards,
                        ))
                {
                    if let Some(ref addr_s) = monitor_addr {
                        broadcast_monitor(router.port, addr_s, &[Bytes::from_static(b"exec")]);
                    }
                    record_failed_stat("EXEC");
                    record_error_stat("CROSSSLOT", None);
                    tx_queue.clear();
                    *tx_has_error = false;
                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                        unwatch_keys(router.port, client_id);
                    }
                    out_buf.extend_from_slice(RESP_ERR_CROSSSLOT);
                    false
                } else if watch_failed(router, client_id).await {
                    if let Some(ref addr_s) = monitor_addr {
                        broadcast_monitor(router.port, addr_s, &[Bytes::from_static(b"exec")]);
                    }
                    tx_queue.clear();
                    *tx_has_error = false;
                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                        unwatch_keys(router.port, client_id);
                    }
                    write_resp_null_array(out_buf);
                    false
                } else {
                    if crate::asm::any_write_pause() {
                        for c in tx_queue.iter() {
                            crate::asm::wait_write_pause(router.base_port, c).await;
                        }
                    }
                    let _write_running = wait_if_tx_paused(router.port, client_id, tx_queue).await;
                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                        unwatch_keys(router.port, client_id);
                    }
                    let mut sorted_shards: smallvec::SmallVec<[usize; 4]> =
                        smallvec::SmallVec::new();
                    for cmd in tx_queue.iter() {
                        for_each_cmd_key(cmd, |k| {
                            let s = router.target_shard(k);
                            if !sorted_shards.contains(&s) {
                                sorted_shards.push(s);
                            }
                        });
                    }
                    sorted_shards.sort_unstable();

                    let use_vll = sorted_shards.len() > 1;
                    // Armed before anything it undoes, so a drop at any await
                    // below (a panicking queued command isolates the
                    // connection) still releases everything.
                    let mut cleanup = ExecCleanup {
                        router,
                        client_id,
                        locks: None,
                        xwrite: None,
                        hub: None,
                    };
                    let mut _key_tx_locks: Option<crate::router::KeyTxLocksGuard> = None;
                    let mut _key_xwrite: Option<crate::router::XShardKeyWriteGuard> = None;
                    if use_vll {
                        let id = next_tx_id();
                        let mut all_keys: smallvec::SmallVec<[&[u8]; 8]> =
                            smallvec::SmallVec::new();
                        let mut has_keyless = false;
                        for cmd in tx_queue.iter() {
                            let before = all_keys.len();
                            for_each_cmd_key(cmd, |k| all_keys.push(k));
                            if all_keys.len() == before && cmd.is_write_command() {
                                has_keyless = true;
                            }
                        }
                        if !has_keyless && !all_keys.is_empty() {
                            if let Some(kg) = crate::router::KeyTxLocksGuard::acquire(
                                router.shard_id,
                                all_keys.iter().copied(),
                                id,
                            )
                            .await
                            {
                                _key_tx_locks = Some(kg);
                                _key_xwrite = Some(
                                    crate::router::XShardKeyWriteGuard::locked_for_keys(all_keys),
                                );
                            } else {
                                cleanup.locks = Some((sorted_shards.to_vec(), id));
                                router.acquire_tx_locks(&sorted_shards, id).await;
                                _key_xwrite = Some(
                                    crate::router::XShardKeyWriteGuard::locked_for_keys(all_keys),
                                );
                            }
                        } else {
                            cleanup.locks = Some((sorted_shards.to_vec(), id));
                            router.acquire_tx_locks(&sorted_shards, id).await;
                            cleanup.xwrite = Some(crate::router::XShardWriteGuard::locked());
                        }
                    }

                    if crate::block::has_blocked_waiters(router.port) {
                        let hub_arc = crate::block::get_block_hub_for_port(router.port);
                        hub_arc.lock().pause();
                        cleanup.hub = Some(hub_arc);
                    }

                    // Writes go to replicas as one MULTI ... EXEC block; a
                    // single one goes alone, as Redis sends it.
                    let tx_block = if tx_queue.iter().filter(|c| c.is_write_command()).count() > 1 {
                        crate::replication::TxStreamBlock::open(router.base_port, router.num_shards)
                            .await
                    } else {
                        None
                    };
                    let count = tx_queue.len();
                    write_resp_array_header(out_buf, count);
                    let queued = std::mem::take(tx_queue);
                    let mut should_quit = false;
                    enter_tx(client_id);
                    DEFER_BCAST_FLUSH.set(true);
                    EXECUTING_CLIENT_ID.set(client_id);

                    // Parallel cross-shard EXEC fast path: when all queued commands are simple
                    // single-shard ops (e.g. DECR k1; INCR k2; GET; SET) under VLL locks, fire
                    // all remote shard batches concurrently in ONE round-trip instead of serially.
                    let can_parallel = use_vll
                        && count >= 2
                        && tx_block.is_none()
                        && router.aof().is_none()
                        && !has_monitor_clients()
                        && !crate::slot_stats::accounting(router.cluster_enabled)
                        && !crate::hotkeys::active()
                        && !HAS_TRACKING_CLIENTS.load(Ordering::Relaxed)
                        && !HAS_WATCHED_KEYS.load(Ordering::Relaxed)
                        && !(router.shard_memory_budget().is_some() && router.over_maxmemory())
                        && NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed) == 0
                        && !crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed)
                        && auth_user == "default"
                        && queued.iter().all(|c| {
                            matches!(
                                c,
                                Command::Get(_)
                                    | Command::IncrBy(..)
                                    | Command::Set {
                                        condition: crate::resp::SetCondition::None,
                                        get: false,
                                        keepttl: false,
                                        past_expired: false,
                                        ..
                                    }
                            )
                        });

                    if can_parallel {
                        let is_resp3 = CURRENT_CLIENT_RESP3.get();
                        let mut scratch = take_conn_scratch(router.num_shards);
                        scratch.squashed_responses.clear();
                        scratch
                            .squashed_responses
                            .resize(count, CompactResp::empty());
                        let mut targets = crate::shardset::ShardSet::new();
                        let mut local_cmds: smallvec::SmallVec<[(usize, Command); 4]> =
                            smallvec::SmallVec::new();
                        for (idx, q_cmd) in queued.into_iter().enumerate() {
                            if let Some(k) = cmd_primary_key(&q_cmd) {
                                let (target, key_hash) = router.target_shard_and_hash(k);
                                if target == router.shard_id {
                                    local_cmds.push((idx, q_cmd));
                                } else {
                                    scratch.remote_batches[target].push((idx, key_hash, q_cmd));
                                    targets.insert(target);
                                }
                            }
                        }
                        // Execute local commands first, then fire all remote shards in parallel!
                        let cur_db = CURRENT_DB.get();
                        if !local_cmds.is_empty() {
                            let mut db = router.local_db.borrow_mut();
                            db.select_db(cur_db);
                            let mut tmp = Vec::with_capacity(32);
                            for (idx, q_cmd) in local_cmds {
                                tmp.clear();
                                execute_local_command(&q_cmd, &mut db, &mut tmp, None);
                                scratch.squashed_responses[idx] = CompactResp::from_slice(&tmp);
                            }
                        }
                        if !targets.is_empty() {
                            flush_remote_batches_for(
                                router,
                                &scratch.responders,
                                &mut scratch.remote_batches,
                                targets,
                                &mut scratch.items_pool,
                                &mut scratch.squashed_responses,
                                is_resp3,
                            )
                            .await;
                        }
                        for r in &scratch.squashed_responses {
                            r.write_to(out_buf);
                        }
                        recycle_conn_scratch(scratch);
                    } else {
                        for q_cmd in queued {
                            let quit = execute_command(
                                q_cmd,
                                router,
                                client_id,
                                client_registry,
                                out_buf,
                                asking,
                                authenticated,
                                auth_user,
                            )
                            .await;
                            if quit {
                                should_quit = true;
                                break;
                            }
                        }
                    }
                    if let Some(block) = tx_block {
                        block.close().await;
                    }
                    if let Some(ref addr_s) = monitor_addr {
                        broadcast_monitor(router.port, addr_s, &[Bytes::from_static(b"exec")]);
                    }
                    if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                        c.last_active = Instant::now();
                        c.last_cmd = "EXEC";
                    }
                    drop(cleanup);
                    should_quit
                }
            }
            Command::Quit => {
                out_buf.extend_from_slice(b"+OK\r\n");
                true
            }
            Command::Save | Command::Bgsave { .. } | Command::Shutdown { .. } => {
                *tx_has_error = true;
                out_buf.extend_from_slice(b"-ERR Command not allowed inside a transaction\r\n");
                false
            }
            Command::Debug(_)
                if protected_command_denied(&cmd, router.base_port, client_id, client_registry)
                    .is_some() =>
            {
                *tx_has_error = true;
                out_buf.extend_from_slice(crate::netsec::DEBUG_COMMAND_NOT_ALLOWED);
                false
            }
            Command::Unknown(cmd_name) => {
                *tx_has_error = true;
                out_buf.extend_from_slice(
                    format!("-ERR unknown command '{}'\r\n", err_arg(&cmd_name)).as_bytes(),
                );
                false
            }
            // Redis checks permissions when queueing too: a denied command
            // gets its NOPERM now and aborts the EXEC.
            ref c => {
                if let Some(err) = acl_denied_in_context(
                    router.port,
                    auth_user,
                    c,
                    Some(("multi", acl_cmd_name(c))),
                ) {
                    *tx_has_error = true;
                    out_buf.extend_from_slice(&err);
                    return false;
                }
                // And the cluster: a key served elsewhere gets its -MOVED
                // now, as in Redis, and the EXEC aborts.
                if router.cluster_enabled
                    && cluster_redirects(c, router, false, client_id, client_registry, out_buf)
                        .await
                {
                    *tx_has_error = true;
                    return false;
                }
                // And a script running past its time limit: the command
                // gets -BUSY now and the EXEC aborts.
                if !allowed_while_busy(c)
                    && let Some(busy) = crate::scripting::busy_script_reply(router.port)
                {
                    *tx_has_error = true;
                    out_buf.extend_from_slice(busy);
                    return false;
                }
                // And memory: a write refused for OOM now aborts the EXEC.
                if oom_refuses(router, c, client_id, out_buf).await {
                    *tx_has_error = true;
                    let c_name = stat_cmd_name(c);
                    record_rejected_stat(c_name);
                    record_error_stat("OOM", Some(c_name));
                    out_buf.extend_from_slice(RESP_ERR_OOM);
                    return false;
                }
                if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                    enforce_tracking_max_keys(router.port);
                }
                tx_queue.push(cmd);
                out_buf.extend_from_slice(b"+QUEUED\r\n");
                false
            }
        }
    } else {
        match cmd {
            Command::Multi => {
                record_cmd_stat("MULTI");
                if let Some(c) = client_registry.borrow().get(&client_id) {
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                *in_multi = true;
                tx_queue.clear();
                *tx_has_error = false;
                out_buf.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::Discard => {
                record_cmd_stat("DISCARD");
                record_failed_stat("DISCARD");
                record_error_stat("ERR", None);
                if let Some(c) = client_registry.borrow().get(&client_id) {
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                out_buf.extend_from_slice(b"-ERR DISCARD without MULTI\r\n");
                false
            }
            Command::Exec => {
                record_cmd_stat("EXEC");
                record_failed_stat("EXEC");
                record_error_stat("ERR", None);
                if let Some(c) = client_registry.borrow().get(&client_id) {
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                out_buf.extend_from_slice(b"-ERR EXEC without MULTI\r\n");
                false
            }
            Command::Watch(keys) => {
                record_cmd_stat("WATCH");
                if let Some(c) = client_registry.borrow().get(&client_id) {
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                watch_command(router, client_id, &keys).await;
                out_buf.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::Unwatch => {
                record_cmd_stat("UNWATCH");
                if let Some(c) = client_registry.borrow().get(&client_id) {
                    c.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
                }
                unwatch_keys(router.port, client_id);
                out_buf.extend_from_slice(b"+OK\r\n");
                false
            }
            _ => {
                execute_command(
                    cmd,
                    router,
                    client_id,
                    client_registry,
                    out_buf,
                    asking,
                    authenticated,
                    auth_user,
                )
                .await
            }
        }
    }
}

/// Fast path for a pipelined batch consisting exclusively of `>= 2` complete
/// `[MULTI, <simple GET/SET/INCRBY>, EXEC]` transactions. Acquires the union of
/// all key-stripe VLL locks once (ascending order), dispatches all remote shard
/// commands across every transaction in ONE cross-shard RTT (preserving exact
/// FIFO per-shard order), and emits all `+OK` / `+QUEUED` / `*N` replies.
///
/// Returns `true` if the entire `commands` batch was executed and drained, or
/// `false` if any precondition fails (caller falls back to `execute_tx_step`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_execute_tx_pipeline_squashed(
    commands: &mut Vec<Command>,
    router: &Router,
    responders: &[std::sync::Arc<crate::mailbox::BatchResponder>],
    remote_batches: &mut [Vec<(usize, u64, Command)>],
    items_pool: &mut Vec<Vec<(usize, u64, Command)>>,
    responses: &mut Vec<CompactResp>,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out_buf: &mut Vec<u8>,
    authenticated: bool,
    auth_user: &str,
) -> bool {
    if !authenticated
        || auth_user != "default"
        || commands.len() < 6
        || router.num_shards <= 1
        || router.cluster_enabled
        || router.aof().is_some()
        || (router.shard_memory_budget().is_some() && router.over_maxmemory())
        || (crate::cluster::has_active_cluster(router.base_port)
            && !crate::cluster::get_cluster_hub(router.base_port)
                .nodes
                .read()
                .is_empty())
        || crate::replication::has_connected_replicas(router.base_port)
        || crate::replication::is_loading(router.base_port)
        || crate::replication::backpressure_active()
        || crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed)
        || HAS_WATCHED_KEYS.load(Ordering::Relaxed)
        || HAS_TRACKING_CLIENTS.load(Ordering::Relaxed)
        || has_monitor_clients()
        || crate::slot_stats::accounting(router.cluster_enabled)
        || crate::hotkeys::active()
        || NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed) != 0
        || is_client_paused().is_some()
        || crate::asm::any_write_pause()
        || crate::block::has_blocked_waiters(router.port)
        || persistence_misconf(router).is_some()
        || crate::scripting::script_busy(router.port)
    {
        return false;
    }

    // Check client reply mode and DB; skip if CLIENT REPLY OFF/SKIP is active.
    let (cur_db, is_resp3) = {
        let reg = client_registry.borrow();
        let Some(c) = reg.get(&client_id) else {
            return false;
        };
        if c.reply_mode != crate::resp::ClientReplyMode::On {
            return false;
        }
        (c.db, c.is_resp3)
    };
    if is_resp3 {
        return false;
    }

    // Validate that `commands` is a clean sequence of >= 2 complete
    // `[MULTI, <simple single-key ops>, EXEC]` transactions.
    let mut tx_lens: smallvec::SmallVec<[usize; 16]> = smallvec::SmallVec::new();
    let mut total_inner = 0usize;
    let mut has_writes = false;
    let mut i = 0usize;
    while i < commands.len() {
        if !matches!(commands[i], Command::Multi) {
            return false;
        }
        i += 1;
        let inner_start = i;
        while i < commands.len() && !matches!(commands[i], Command::Exec) {
            let ok = matches!(
                commands[i],
                Command::Get(_)
                    | Command::IncrBy(..)
                    | Command::Set {
                        condition: crate::resp::SetCondition::None,
                        get: false,
                        keepttl: false,
                        past_expired: false,
                        ..
                    }
            );
            if !ok {
                return false;
            }
            if commands[i].is_write_command() {
                has_writes = true;
            }
            i += 1;
        }
        if i >= commands.len() || !matches!(commands[i], Command::Exec) {
            return false;
        }
        let inner_len = i - inner_start;
        if inner_len == 0 {
            return false;
        }
        tx_lens.push(inner_len);
        total_inner += inner_len;
        i += 1; // consume EXEC
    }
    if tx_lens.len() < 2 {
        return false;
    }

    // Acquire union of all key-stripe VLL locks once (ascending order, deadlock-free).
    let tx_id = next_tx_id();
    let mut all_keys: smallvec::SmallVec<[&[u8]; 32]> =
        smallvec::SmallVec::with_capacity(total_inner);
    for cmd in commands.iter() {
        if let Some(k) = cmd_primary_key(cmd) {
            all_keys.push(k);
        }
    }
    let Some(_key_tx_locks) =
        crate::router::KeyTxLocksGuard::acquire(router.shard_id, all_keys.iter().copied(), tx_id)
            .await
    else {
        return false;
    };
    let _key_xwrite = crate::router::XShardKeyWriteGuard::locked_for_keys(all_keys);
    let _write_running = WriteRunning::enter(has_writes);

    CURRENT_DB.set(cur_db);
    CURRENT_CLIENT_RESP3.set(false);
    let total_cmds = commands.len() as u64;
    responses.clear();
    responses.resize(total_inner, CompactResp::empty());

    let mut targets = crate::shardset::ShardSet::new();
    let mut local_cmds: smallvec::SmallVec<[(usize, u64, Command); 16]> = smallvec::SmallVec::new();
    let mut slot = 0usize;
    for cmd in commands.drain(..) {
        if matches!(cmd, Command::Multi | Command::Exec) {
            continue;
        }
        if let Some(k) = cmd_primary_key(&cmd) {
            let (target, key_hash) = router.target_shard_and_hash(k);
            if target == router.shard_id {
                local_cmds.push((slot, key_hash, cmd));
            } else {
                remote_batches[target].push((slot, key_hash, cmd));
                targets.insert(target);
            }
        }
        slot += 1;
    }

    // Execute local commands directly (no allocation per command on SET/GET/INCRBY).
    if !local_cmds.is_empty() {
        let mut db = router.local_db.borrow_mut();
        db.select_db(cur_db);
        let mut tmp = Vec::with_capacity(32);
        for (idx, key_hash, cmd) in local_cmds {
            match cmd {
                Command::Set {
                    key,
                    value,
                    expire_in,
                    ..
                } => {
                    db.table.set_with_hash(key, key_hash, value, expire_in);
                    responses[idx] = CompactResp::OK;
                }
                Command::Get(key) => match db.table.get_compact_with_hash(key.as_ref(), key_hash) {
                    Ok(Some(resp)) => responses[idx] = resp,
                    _ => responses[idx] = CompactResp::null(false),
                },
                other => {
                    tmp.clear();
                    execute_local_command(&other, &mut db, &mut tmp, None);
                    responses[idx] = CompactResp::from_slice(&tmp);
                }
            }
        }
    }

    // Dispatch all remote shards across all K transactions in ONE single RTT!
    if !targets.is_empty() {
        flush_remote_batches_for(
            router,
            responders,
            remote_batches,
            targets,
            items_pool,
            responses,
            false,
        )
        .await;
    }

    if has_writes {
        crate::snapshot::note_write();
    }

    // Emit exact FIFO RESP replies: for each tx, +OK, m x +QUEUED, *m + replies.
    out_buf.reserve(tx_lens.len() * 16 + total_inner * 16);
    let mut cursor = 0usize;
    for inner_len in tx_lens {
        out_buf.extend_from_slice(b"+OK\r\n");
        for _ in 0..inner_len {
            out_buf.extend_from_slice(b"+QUEUED\r\n");
        }
        write_resp_array_header(out_buf, inner_len);
        for resp in &responses[cursor..cursor + inner_len] {
            resp.write_to(out_buf);
        }
        cursor += inner_len;
    }

    if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
        c.last_active = crate::cycleclock::approx_instant();
        c.last_cmd = "EXEC";
        c.stats.tot_cmds.fetch_add(total_cmds, Ordering::Relaxed);
    }
    true
}
