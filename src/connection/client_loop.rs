//! The connection loops: reading, executing and replying per client, and the pub/sub loop.

use super::*;

/// Serves a plaintext TCP client.
pub async fn handle_connection(
    stream: TcpStream,
    client_addr: SocketAddr,
    client_id: u64,
    client_registry: Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
    router: Rc<Router>,
) {
    handle_client(
        crate::transport::PlainTransport::new(stream),
        client_addr,
        client_id,
        client_registry,
        router,
    )
    .await
}

#[cfg(unix)]
pub async fn handle_unix_connection(
    stream: monoio::net::UnixStream,
    client_id: u64,
    client_registry: Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
    router: Rc<Router>,
) {
    let peer = SocketAddr::from(([127, 0, 0, 1], 0));
    handle_client(
        crate::transport::UnixTransport::new(stream),
        peer,
        client_id,
        client_registry,
        router,
    )
    .await
}

/// Reply to a replication handshake on a transport that cannot carry the
/// replication stream (it takes over the raw TCP socket).
pub(crate) const REPLICATION_NEEDS_PLAINTEXT: &[u8] =
    b"-ERR replication links are only supported on the plaintext port\r\n";

/// Per-client values the command path keeps in thread-locals. Connection
/// tasks on a shard thread interleave at every await (a cross-shard hop, a
/// blocking wait), so each task swaps its own copy in for the duration of
/// each poll; otherwise a RESP3 client's protocol or one client's id would
/// leak into another client's replies and tracking, and a script could be
/// ACL-checked as another client's user.
#[derive(Default)]
pub(crate) struct ClientThreadLocals {
    pub(crate) resp3: bool,
    pub(crate) db: usize,
    pub(crate) client_id: u64,
    pub(crate) executing_client_id: u64,
    pub(crate) defer_bcast_flush: bool,
    pub(crate) no_touch: bool,
    /// ACL user scripts check their commands against.
    pub(crate) auth_user: String,
}

impl ClientThreadLocals {
    #[inline]
    fn swap_with_thread(&mut self) {
        self.resp3 = CURRENT_CLIENT_RESP3.replace(self.resp3);
        self.db = CURRENT_DB.replace(self.db);
        self.client_id = CURRENT_CLIENT_ID.replace(self.client_id);
        self.executing_client_id = EXECUTING_CLIENT_ID.replace(self.executing_client_id);
        self.defer_bcast_flush = DEFER_BCAST_FLUSH.replace(self.defer_bcast_flush);
        self.no_touch = CLIENT_NO_TOUCH.replace(self.no_touch);
        CURRENT_AUTH_USER.with(|u| std::mem::swap(&mut *u.borrow_mut(), &mut self.auth_user));
    }
}

/// Runs a client's future with its own [`ClientThreadLocals`] installed
/// while it is polled, and the thread's previous values restored after.
pub(crate) struct ClientScope<F> {
    pub(crate) inner: std::pin::Pin<Box<F>>,
    pub(crate) locals: ClientThreadLocals,
}

impl<F: std::future::Future> std::future::Future for ClientScope<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        let this = &mut *self;
        this.locals.swap_with_thread();
        let res = this.inner.as_mut().poll(cx);
        this.locals.swap_with_thread();
        res
    }
}

/// The client connection loop, shared by every transport (see
/// `crate::transport`): parsing, transactions, pipeline squashing, Pub/Sub
/// and replication mode switches, output-buffer limits and client stats.
pub(crate) async fn handle_client<T: crate::transport::ClientTransport>(
    transport: T,
    client_addr: SocketAddr,
    client_id: u64,
    client_registry: Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
    router: Rc<Router>,
) {
    ClientScope {
        inner: Box::pin(handle_client_loop(
            transport,
            client_addr,
            client_id,
            client_registry,
            router,
        )),
        locals: ClientThreadLocals::default(),
    }
    .await
}

pub(crate) async fn handle_client_loop<T: crate::transport::ClientTransport>(
    mut transport: T,
    client_addr: SocketAddr,
    client_id: u64,
    client_registry: Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
    router: Rc<Router>,
) {
    let current_clients = ACTIVE_CLIENTS.fetch_add(1, Ordering::Relaxed) + 1;
    let max_c = MAX_CLIENTS.load(Ordering::Relaxed);
    if max_c > 0 && current_clients > max_c {
        ACTIVE_CLIENTS.fetch_sub(1, Ordering::Relaxed);
        crate::server_stats::add(crate::server_stats::Stat::RejectedConnections, 1);
        let err_msg = b"-ERR max number of clients reached\r\n";
        let _ = transport.write_all(err_msg.to_vec()).await;
        return;
    }
    crate::server_stats::add(crate::server_stats::Stat::ConnectionsReceived, 1);

    let raw_fd = transport.raw_fd();
    let push = transport.push_target();
    let now = Instant::now();
    let stats = std::sync::Arc::new(ClientStats::new(now, client_addr));
    // Bounded so a single massive invalidating command on a self-tracking
    // client cannot grow without bound; overflow disconnects the client.
    const TRACK_QUEUE_CAP: usize = 65536;
    let (track_tx, track_rx) = flume::bounded::<Vec<u8>>(TRACK_QUEUE_CAP);
    let default_resp3 = client_default_resp3();
    CURRENT_CLIENT_RESP3.set(default_resp3);
    register_global_client(
        router.port,
        client_id,
        raw_fd,
        push.clone(),
        track_tx.clone(),
        default_resp3,
        "default".to_string(),
        false,
        stats.clone(),
    );
    client_registry.borrow_mut().insert(
        client_id,
        ClientInfo {
            id: client_id,
            addr: client_addr,
            name: None,
            lib_name: None,
            lib_ver: None,
            connected_at: now,
            last_active: now,
            last_cmd: "NONE",
            is_resp3: default_resp3,
            db: 0,
            track_tx: Some(track_tx),
            raw_fd,
            omem: 0,
            qbuf_len: 0,
            qbuf_cap: 0,
            reply_mode: crate::resp::ClientReplyMode::On,
            is_monitor: false,
            readonly: false,
            stats: stats.clone(),
            push,
            himport_fieldsets: hashbrown::HashMap::new(),
            out_queue: None,
        },
    );

    struct ClientCleanup {
        port: u16,
        client_id: u64,
        registry: Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
        router: Rc<Router>,
        stats: std::sync::Arc<ClientStats>,
    }
    impl Drop for ClientCleanup {
        fn drop(&mut self) {
            if !self.stats.killed.swap(true, Ordering::Relaxed) {
                ACTIVE_CLIENTS.fetch_sub(1, Ordering::Relaxed);
            }
            flush_local_cmd_stats();
            self.registry.borrow_mut().remove(&self.client_id);
            unregister_global_client(self.port, self.client_id);
            unregister_monitor_client(self.port, self.client_id);
            if !self.router.pubsub.borrow().clients.is_empty() {
                self.router.pubsub.borrow_mut().remove_client_with_presence(
                    self.client_id,
                    Some((self.router.shard_id, &self.router.presence_table)),
                );
                for (sid, sender) in self.router.senders.iter().enumerate() {
                    if sid != self.router.shard_id {
                        let _ = sender.send(crate::shard::ShardMessage::RemoveClientPubSub {
                            client_id: self.client_id,
                        });
                    }
                }
            }
            unregister_client_tracking(self.port, self.client_id);
            unwatch_keys(self.port, self.client_id);
            if crate::block::has_blocked_waiters(self.port) {
                let hub_arc = crate::block::get_block_hub_for_port(self.port);
                let mut hub = hub_arc.lock();
                hub.unregister_blocked_client(self.client_id);
            }
        }
    }
    let _cleanup = ClientCleanup {
        port: router.port,
        client_id,
        registry: client_registry.clone(),
        router: router.clone(),
        stats: stats.clone(),
    };

    let ConnScratch {
        mut buf,
        mut out_buf,
        responders,
        mut remote_batches,
        mut items_pool,
        mut squashed_responses,
        mut commands,
    } = take_conn_scratch(router.num_shards);
    // The arguments each command in `commands` was sent with, and how many
    // bytes it took, in step with it (MONITOR and SLOWLOG show them,
    // CLUSTER SLOT-STATS counts them).
    let mut argvs: std::collections::VecDeque<(Option<crate::resp::RawArgv>, u64)> =
        std::collections::VecDeque::new();
    let mut slot_acct = crate::slot_stats::ClientAcct::default();

    let mut asking = false;
    let mut in_multi = false;
    let mut tx_queue: Vec<Command> = Vec::new();
    let mut tx_has_error = false;
    let mut authenticated = !crate::acl::get_acl_for_port(router.port)
        .read()
        .is_auth_required_for_default();
    let mut auth_user = "default".to_string();
    let mut soft_limit_start: Option<Instant> = None;
    let mut aof_appends_seen = crate::aof::AOF_APPENDS.load(Ordering::Relaxed);
    // AOF write-through before replies (see `aof_reply_barrier`): only with
    // an AOF, and only for batches that write.
    let aof_on = router.aof().is_some();
    let aof_progress = if aof_on {
        crate::aof::aof_progress_all(router.base_port, router.num_shards)
    } else {
        Vec::new()
    };

    use crate::transport::MIN_READ_SPARE;
    // Set when the previous batch stopped at MAX_DRAIN_BATCH_CMDS with
    // complete frames still in `buf`: run them before reading more.
    let mut carry_over = false;
    // Adaptive read buffer size for connections streaming consecutive large
    // blobs (> READ_BUFFER_SIZE, e.g. 64 KB..4 MB KV-cache chunks): activates
    // after 2 consecutive large frames so a single one-off large SET never
    // speculatively allocates a 4 MB read buffer. Resets on any small command.
    const MAX_ADAPTIVE_READ_BUF: usize = 4 * 1024 * 1024 + MIN_READ_SPARE + 4096;
    let mut last_big_frame: usize = 0;
    let mut big_frame_streak: u8 = 0;
    let mut qbuf_dirty = false;
    loop {
        if buf.is_empty() && big_frame_streak >= 2 && last_big_frame > 0 {
            if buf.capacity() < last_big_frame {
                buf = BytesMut::with_capacity(last_big_frame);
            }
        } else {
            release_big_query_buf(&mut buf);
            if buf.capacity() - buf.len() < MIN_READ_SPARE {
                buf.reserve(READ_BUFFER_SIZE);
            }
        }

        let res = if std::mem::take(&mut carry_over) {
            Ok(None)
        } else {
            let (res, returned_buf) = match idle_read_limit(&router, client_id, &client_registry) {
                None => transport.read(buf).await,
                Some(limit) => {
                    match monoio::time::timeout(limit, transport.read(buf)).await {
                        Ok(r) => r,
                        Err(_) => {
                            // Idle for `timeout` seconds: close, like Redis.
                            buf = BytesMut::new();
                            break;
                        }
                    }
                }
            };
            buf = returned_buf;
            res.map(Some)
        };

        match res {
            Ok(Some(0)) => {
                // Client disconnected
                break;
            }
            Ok(read) => {
                let n = read.unwrap_or(0);
                if read.is_some() {
                    stats.read_events.fetch_add(1, Ordering::Relaxed);
                    stats
                        .last_read_ms
                        .store(crate::table::coarse_now_ms(), Ordering::Relaxed);
                }
                stats.tot_net_in.fetch_add(n as u64, Ordering::Relaxed);
                crate::server_stats::add(crate::server_stats::Stat::NetInputBytes, n as u64);

                let batch_bytes = buf.len();
                let pause_cron = PAUSE_CRON.load(Ordering::Relaxed);
                if batch_bytes > 16384 {
                    if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                        c.qbuf_cap = if pause_cron {
                            c.qbuf_cap.max(batch_bytes)
                        } else {
                            batch_bytes
                        };
                    }
                } else if !pause_cron
                    && let Some(c) = client_registry.borrow_mut().get_mut(&client_id)
                    && c.qbuf_cap > 32768
                {
                    c.qbuf_cap = 16384;
                }

                // 1. Parse all complete commands currently in the buffer
                commands.clear();
                argvs.clear();
                let mut should_quit = false;
                let mut has_special = in_multi;
                let mut batch_in_bytes = n;
                // client-query-buffer-limit: one relaxed load per batch. Only the
                // bytes of a single command count (complete commands are parsed and
                // run batch by batch), so a long pipeline drained normally never
                // trips it; a huge partial command or one oversized command does.
                let qbuf_limit = client_query_buffer_limit();
                let mut qbuf_overflow = false;
                while !buf.is_empty() {
                    let len_before = buf.len();
                    match crate::resp::parse_command_with_argv(&mut buf) {
                        Ok(Some((cmd, argv))) => {
                            if parsed_query_over_limit(len_before, buf.len(), qbuf_limit) {
                                client_query_limit_reached(client_id, len_before - buf.len());
                                qbuf_overflow = true;
                                break;
                            }
                            let is_quit = matches!(cmd, Command::Quit);
                            if !has_special && is_special_pipeline_cmd(&cmd) {
                                has_special = true;
                            }
                            let frame_bytes = len_before - buf.len();
                            if frame_bytes > READ_BUFFER_SIZE {
                                last_big_frame =
                                    (frame_bytes + MIN_READ_SPARE).min(MAX_ADAPTIVE_READ_BUF);
                                big_frame_streak = big_frame_streak.saturating_add(1);
                            } else {
                                last_big_frame = 0;
                                big_frame_streak = 0;
                            }
                            commands.push(cmd);
                            argvs.push_back((argv, frame_bytes as u64));
                            if is_quit {
                                buf.clear();
                                break;
                            }
                            // Bound the batch even when one read delivered far
                            // more: memory checks (maxmemory), replies and other
                            // clients all wait for the whole batch to execute.
                            if commands.len() >= MAX_DRAIN_BATCH_CMDS {
                                carry_over = !buf.is_empty();
                                break;
                            }
                        }
                        Ok(None) => {
                            // `buf` now holds just one incomplete command.
                            if partial_query_over_limit(buf.len(), qbuf_limit) {
                                client_query_limit_reached(client_id, buf.len());
                                qbuf_overflow = true;
                                break;
                            }
                            // If a large bulk argument is already streaming in
                            // (>= 16 KB received, so a tiny slowloris header
                            // cannot trigger a big allocation), allocate the
                            // exact frame size (+ MIN_READ_SPARE so the final
                            // read never trips `buf.reserve(READ_BUFFER_SIZE)`
                            // and doubles the buffer) once instead of doubling
                            // 64K -> 128K -> ... -> 8M on every read.
                            const MAX_BULK_PRERESERVE: usize = 16 * 1024 * 1024;
                            if buf.len() >= 16384
                                && let Some(need_total) = crate::resp::incomplete_frame_len(&buf)
                                && need_total <= MAX_BULK_PRERESERVE
                                && (qbuf_limit == 0 || need_total <= qbuf_limit)
                            {
                                let target_cap = need_total + MIN_READ_SPARE;
                                if target_cap > buf.capacity() {
                                    let mut exact = BytesMut::with_capacity(target_cap);
                                    exact.extend_from_slice(&buf);
                                    buf = exact;
                                }
                            }
                            // Incomplete frame: check if remaining bytes just arrived in kernel buffer.
                            // Skip the non-blocking recv syscall when `buf` is already empty and we
                            // parsed at least one complete command (the common P=1 case, where the
                            // client is waiting for our reply and recv would always return EAGAIN).
                            let batch_full = commands.len() >= MAX_DRAIN_BATCH_CMDS
                                || (!commands.is_empty()
                                    && batch_in_bytes >= MAX_DRAIN_BATCH_BYTES);
                            let drain_n = if batch_full || (buf.is_empty() && !commands.is_empty())
                            {
                                0
                            } else {
                                transport.read_ready(&mut buf)
                            };
                            if drain_n > 0 {
                                batch_in_bytes += drain_n;
                                // The buffer grew to hold the rest of the
                                // command (CLIENT LIST qbuf). Recorded only
                                // after a read before: a big command whose
                                // first read was small and whose rest was
                                // drained here finished as qbuf=0 (the Redis
                                // unit/querybuf suite failed on it, depending
                                // on how the first segment arrived).
                                if buf.len() > 16384
                                    && let Some(c) =
                                        client_registry.borrow_mut().get_mut(&client_id)
                                {
                                    c.qbuf_cap = c.qbuf_cap.max(buf.len());
                                }
                                stats
                                    .tot_net_in
                                    .fetch_add(drain_n as u64, Ordering::Relaxed);
                                crate::server_stats::add(
                                    crate::server_stats::Stat::NetInputBytes,
                                    drain_n as u64,
                                );
                                continue;
                            }
                            if !buf.is_empty()
                                && let Some(c) = client_registry.borrow_mut().get_mut(&client_id)
                            {
                                c.last_active = Instant::now();
                                c.qbuf_len = buf.len() - pending_big_arg_start(&buf).unwrap_or(0);
                                c.qbuf_cap = c.qbuf_cap.max(estimate_incomplete_qbuf_cap(&buf));
                                qbuf_dirty = c.qbuf_len > 0;
                                // Fresh for maxmemory-clients (CONFIG SET
                                // evicts from these readings at once).
                                c.stats.tot_mem.store(
                                    client_tot_mem(c, 0, router.port, &router.pubsub.borrow()),
                                    Ordering::Relaxed,
                                );
                            }
                            break;
                        }
                        Err(err) => {
                            if err.starts_with("Protocol error:") {
                                write_resp_err(&mut out_buf, &err);
                                stats
                                    .tot_net_out
                                    .fetch_add(out_buf.len() as u64, Ordering::Relaxed);
                                crate::server_stats::add(
                                    crate::server_stats::Stat::NetOutputBytes,
                                    out_buf.len() as u64,
                                );
                                let write_chunk = std::mem::take(&mut out_buf);
                                let _ = transport.write_all(write_chunk).await.0;
                                return;
                            }
                            if in_multi {
                                for cmd in commands.drain(..) {
                                    let in_b = argvs.pop_front().map_or(0, |a| a.1);
                                    let ss_before = out_buf.len();
                                    let ss_slot = slot_stats_before(
                                        &router,
                                        &mut slot_acct,
                                        &cmd,
                                        in_multi,
                                        in_b,
                                    );
                                    let quit = execute_tx_step(
                                        cmd,
                                        &router,
                                        client_id,
                                        &client_registry,
                                        &mut out_buf,
                                        &mut asking,
                                        &mut authenticated,
                                        &mut auth_user,
                                        &mut in_multi,
                                        &mut tx_queue,
                                        &mut tx_has_error,
                                    )
                                    .await;
                                    slot_acct.after(ss_slot, (out_buf.len() - ss_before) as u64);
                                    if quit {
                                        should_quit = true;
                                        break;
                                    }
                                }
                                tx_has_error = true;
                            } else {
                                for cmd in commands.drain(..) {
                                    let (argv, _) = argvs.pop_front().unwrap_or((None, 0));
                                    if let Some(c) =
                                        client_registry.borrow_mut().get_mut(&client_id)
                                    {
                                        c.last_active = Instant::now();
                                        c.last_cmd = get_cmd_name(&cmd);
                                    }
                                    set_exec_argv(argv);
                                    let quit = execute_command(
                                        cmd,
                                        &router,
                                        client_id,
                                        &client_registry,
                                        &mut out_buf,
                                        &mut asking,
                                        &mut authenticated,
                                        &mut auth_user,
                                    )
                                    .await;
                                    if quit {
                                        should_quit = true;
                                        break;
                                    }
                                }
                            }
                            record_parse_error_stats(&err);
                            write_resp_err(&mut out_buf, &err);
                            if should_quit {
                                break;
                            }
                        }
                    }
                }

                // maxmemory-clients: a big batch (a large argv, or a long
                // pipeline) is checked before it runs, as Redis evicts on
                // reading input.
                if !qbuf_overflow
                    && batch_in_bytes.max(batch_bytes) > 32768
                    && maxmemory_clients_limit(router.base_port) > 0
                {
                    let my_mem = client_registry.borrow().get(&client_id).map_or(0, |c| {
                        CLIENT_BASE_MEM
                            + batch_in_bytes.max(batch_bytes).max(c.qbuf_cap)
                            + c.omem_now()
                            + c.stats.multi_mem.load(Ordering::Relaxed)
                    });
                    if client_evicted_for_memory(router.base_port, client_id, my_mem) {
                        qbuf_overflow = true;
                    }
                }
                if qbuf_overflow {
                    // Like Redis: close without running or answering what is
                    // buffered; the loop exit recycles the scratch buffers.
                    commands.clear();
                    argvs.clear();
                    buf.clear();
                    break;
                }

                // Hold the batch while a shutdown quiesces the server (see
                // `shutdown::quiesce`); close once the shutdown goes ahead.
                let mut batch_guard = crate::shutdown::enter_batch(router.shard_id);
                while batch_guard.is_none() && !crate::shutdown::is_shutting_down() {
                    monoio::time::sleep(std::time::Duration::from_millis(10)).await;
                    batch_guard = crate::shutdown::enter_batch(router.shard_id);
                }
                if batch_guard.is_none() {
                    commands.clear();
                    argvs.clear();
                    break;
                }
                let batch_writes = aof_on
                    && commands.iter().any(|c| {
                        c.is_write_command()
                            || matches!(
                                c,
                                Command::Exec
                                    | Command::Eval { .. }
                                    | Command::Evalsha { .. }
                                    | Command::Fcall { .. }
                            )
                    });
                if !commands.is_empty() {
                    stats
                        .pipeline_len_sum
                        .fetch_add(commands.len() as u64, Ordering::Relaxed);
                    stats.pipeline_len_cnt.fetch_add(1, Ordering::Relaxed);
                }

                // 2. Commands that hand the connection to a dedicated loop (pub/sub,
                // replica stream, DFLY flow) never reach execute_command, so AUTH and
                // ACL must be enforced here before switching modes.
                // Never preempt an active MULTI transaction (or a batch containing MULTI).
                while has_special
                    && !in_multi
                    && let Some(idx) = commands.iter().position(is_mode_switch_cmd)
                {
                    if commands[..idx].iter().any(|c| matches!(c, Command::Multi)) {
                        break;
                    }
                    let mut should_quit = false;
                    for c in commands.drain(..idx) {
                        set_exec_argv(argvs.pop_front().and_then(|a| a.0));
                        if execute_command(
                            c,
                            &router,
                            client_id,
                            &client_registry,
                            &mut out_buf,
                            &mut asking,
                            &mut authenticated,
                            &mut auth_user,
                        )
                        .await
                        {
                            should_quit = true;
                            break;
                        }
                    }
                    if should_quit {
                        if !out_buf.is_empty() {
                            let write_chunk = std::mem::take(&mut out_buf);
                            let _ = transport.write_all(write_chunk).await.0;
                        }
                        return;
                    }
                    if let Some(err) =
                        mode_switch_denied(&commands[0], router.port, authenticated, &auth_user)
                    {
                        commands.remove(0);
                        argvs.pop_front();
                        out_buf.extend_from_slice(&err);
                        continue;
                    }
                    if !out_buf.is_empty() {
                        aof_reply_barrier(
                            &router,
                            &mut aof_appends_seen,
                            batch_writes,
                            &aof_progress,
                        )
                        .await;
                        stats
                            .tot_net_out
                            .fetch_add(out_buf.len() as u64, Ordering::Relaxed);
                        crate::server_stats::add(
                            crate::server_stats::Stat::NetOutputBytes,
                            out_buf.len() as u64,
                        );
                        let write_chunk = std::mem::take(&mut out_buf);
                        let _ = transport.write_all(write_chunk).await.0;
                    }
                    let switch_cmd = commands.remove(0);
                    let switch_in = argvs.pop_front().map_or(0, |a| a.1);
                    if let Command::Ssubscribe(_) = switch_cmd
                        && crate::slot_stats::net_accounting()
                        && let Some(slot) = command_slot(&switch_cmd)
                    {
                        crate::slot_stats::record(slot, 0, switch_in, 0);
                    }
                    if matches!(
                        switch_cmd,
                        Command::Psync { .. }
                            | Command::Sync
                            | Command::DflyFlow { .. }
                            | Command::SyncSlots(_)
                    ) {
                        // The link lives as long as the replica: it isn't a
                        // command batch a shutdown waits for (every SHUTDOWN
                        // on a master with replicas sat out its whole drain
                        // timeout).
                        batch_guard.take();
                        stats.is_replica.store(true, Ordering::Relaxed);
                        if crate::replication::get_replication_hub(router.base_port)
                            .is_rdb_channel(client_id)
                        {
                            stats.is_rdb_channel.store(true, Ordering::Relaxed);
                        }
                        if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                            c.last_cmd = get_cmd_name(&switch_cmd);
                        }
                    }
                    match switch_cmd {
                        Command::Psync { .. } | Command::Sync => {
                            match transport.into_tcp_stream() {
                                Ok(stream) => {
                                    run_master_replica_stream(
                                        stream,
                                        client_id,
                                        client_registry,
                                        router,
                                        switch_cmd,
                                    )
                                    .await;
                                }
                                Err(mut transport) => {
                                    let _ = transport
                                        .write_all(REPLICATION_NEEDS_PLAINTEXT.to_vec())
                                        .await;
                                }
                            }
                        }
                        Command::SyncSlots(args) => match transport.into_tcp_stream() {
                            Ok(stream) => {
                                crate::asm::run_migrate_source(stream, client_id, router, args)
                                    .await;
                            }
                            Err(mut transport) => {
                                let _ = transport
                                    .write_all(REPLICATION_NEEDS_PLAINTEXT.to_vec())
                                    .await;
                            }
                        },
                        Command::DflyFlow { shard_id, lsn, .. } => {
                            match transport.into_tcp_stream() {
                                Ok(stream) => {
                                    run_shard_replication_flow(
                                        stream, client_id, router, shard_id, lsn,
                                    )
                                    .await;
                                }
                                Err(mut transport) => {
                                    let _ = transport
                                        .write_all(REPLICATION_NEEDS_PLAINTEXT.to_vec())
                                        .await;
                                }
                            }
                        }
                        initial_sub => {
                            update_global_client_pubsub(router.port, client_id, true);
                            std::mem::forget(_cleanup);
                            run_pubsub_loop(
                                transport,
                                client_id,
                                client_registry,
                                router,
                                initial_sub,
                                commands,
                                buf,
                                auth_user,
                            )
                            .await;
                        }
                    }
                    return;
                }

                // 3. Execute parsed commands with transaction support and pipeline squashing
                if !commands.is_empty() {
                    let has_tx = has_special
                        && (in_multi
                            || commands.iter().any(|c| {
                                matches!(
                                    c,
                                    Command::Multi
                                        | Command::Exec
                                        | Command::Discard
                                        | Command::Watch(_)
                                        | Command::Unwatch
                                )
                            }));

                    // A squashed batch's writes count as running (see
                    // `writes_running`); with writes paused it takes the
                    // per-command path, which waits at the pause gate.
                    let mut batch_running = None;
                    let mut batch_paused = false;
                    if !has_tx && commands.len() > 1 {
                        match enter_write_batch(&commands) {
                            Some(guard) => batch_running = Some(guard),
                            None => batch_paused = true,
                        }
                    }
                    if has_tx {
                        let squashed_tx = !in_multi
                            && tx_queue.is_empty()
                            && !tx_has_error
                            && commands.len() >= 6
                            && try_execute_tx_pipeline_squashed(
                                &mut commands,
                                &router,
                                &responders,
                                &mut remote_batches,
                                &mut items_pool,
                                &mut squashed_responses,
                                client_id,
                                &client_registry,
                                &mut out_buf,
                                authenticated,
                                &auth_user,
                            )
                            .await;
                        if squashed_tx {
                            argvs.clear();
                        } else {
                            for cmd in commands.drain(..) {
                                let in_b = argvs.pop_front().map_or(0, |a| a.1);
                                let ss_before = out_buf.len();
                                let ss_slot = slot_stats_before(
                                    &router,
                                    &mut slot_acct,
                                    &cmd,
                                    in_multi,
                                    in_b,
                                );
                                let quit = execute_tx_step(
                                    cmd,
                                    &router,
                                    client_id,
                                    &client_registry,
                                    &mut out_buf,
                                    &mut asking,
                                    &mut authenticated,
                                    &mut auth_user,
                                    &mut in_multi,
                                    &mut tx_queue,
                                    &mut tx_has_error,
                                )
                                .await;
                                slot_acct.after(ss_slot, (out_buf.len() - ss_before) as u64);
                                if quit {
                                    should_quit = true;
                                    break;
                                }
                                if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                    while let Ok(inval) = track_rx.try_recv() {
                                        out_buf.extend_from_slice(&inval);
                                    }
                                }
                            }
                        }
                    } else if batch_paused
                        || is_client_paused().is_some()
                        || cross_shard_strict()
                        || HAS_TRACKING_CLIENTS.load(Ordering::Relaxed)
                        || has_monitor_clients()
                        || crate::slot_stats::accounting(router.cluster_enabled)
                        || crate::hotkeys::active()
                        || crate::block::has_blocked_waiters(router.port)
                        // Over maxmemory: the squashed path has no per-command
                        // OOM/eviction gate, so take the per-command path.
                        || (router.shard_memory_budget().is_some() && router.over_maxmemory())
                        || client_registry
                            .borrow()
                            .get(&client_id)
                            .map(|c| c.reply_mode != crate::resp::ClientReplyMode::On)
                            .unwrap_or(false)
                        || (has_special
                            && commands.iter().any(|c| {
                                matches!(
                                    c,
                                    Command::Client(_)
                                        | Command::Blpop { .. }
                                        | Command::Brpop { .. }
                                        | Command::Blmove { .. }
                                        | Command::Blmovem { .. }
                                        | Command::Blmpop { .. }
                                        | Command::Bzpopmin { .. }
                                        | Command::Bzpopmax { .. }
                                        | Command::Bzmpop { .. }
                                        | Command::Xread {
                                            block_ms: Some(_),
                                            ..
                                        }
                                        | Command::Xreadgroup {
                                            block_ms: Some(_),
                                            ..
                                        }
                                )
                            }))
                    {
                        // Each command counts itself at the pause gate.
                        drop(batch_running.take());
                        for cmd in commands.drain(..) {
                            let (argv, in_b) = argvs.pop_front().unwrap_or((None, 0));
                            if (is_client_paused().is_some()
                                || matches!(
                                    cmd,
                                    Command::Blpop { .. }
                                        | Command::Brpop { .. }
                                        | Command::Blmove { .. }
                                        | Command::Blmovem { .. }
                                        | Command::Blmpop { .. }
                                        | Command::Bzpopmin { .. }
                                        | Command::Bzpopmax { .. }
                                        | Command::Bzmpop { .. }
                                        | Command::Xread {
                                            block_ms: Some(_),
                                            ..
                                        }
                                        | Command::Xreadgroup {
                                            block_ms: Some(_),
                                            ..
                                        }
                                ))
                                && !out_buf.is_empty()
                            {
                                aof_reply_barrier(
                                    &router,
                                    &mut aof_appends_seen,
                                    batch_writes,
                                    &aof_progress,
                                )
                                .await;
                                stats
                                    .tot_net_out
                                    .fetch_add(out_buf.len() as u64, Ordering::Relaxed);
                                crate::server_stats::add(
                                    crate::server_stats::Stat::NetOutputBytes,
                                    out_buf.len() as u64,
                                );
                                let write_chunk = std::mem::take(&mut out_buf);
                                let (res, returned_buf) = transport.write_all(write_chunk).await;
                                out_buf = returned_buf;
                                out_buf.clear();
                                if res.is_err() {
                                    should_quit = true;
                                    break;
                                }
                            }
                            if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                                c.last_active = Instant::now();
                                c.last_cmd = get_cmd_name(&cmd);
                            }
                            set_exec_argv(argv);
                            let ss_before = out_buf.len();
                            let ss_slot =
                                slot_stats_before(&router, &mut slot_acct, &cmd, in_multi, in_b);
                            let quit = execute_command(
                                cmd,
                                &router,
                                client_id,
                                &client_registry,
                                &mut out_buf,
                                &mut asking,
                                &mut authenticated,
                                &mut auth_user,
                            )
                            .await;
                            slot_acct
                                .after(ss_slot, out_buf.len().saturating_sub(ss_before) as u64);
                            if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                while let Ok(inval) = track_rx.try_recv() {
                                    out_buf.extend_from_slice(&inval);
                                }
                            }
                            if quit {
                                should_quit = true;
                                break;
                            }
                        }
                    } else if commands.len() == 1 {
                        let single_cmd = commands.pop().unwrap();
                        let (argv, in_b) = argvs.pop_back().unwrap_or((None, 0));
                        set_exec_argv(argv);
                        let ss_before = out_buf.len();
                        let ss_slot =
                            slot_stats_before(&router, &mut slot_acct, &single_cmd, in_multi, in_b);
                        if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                            c.last_active = crate::cycleclock::approx_instant();
                            c.last_cmd = get_cmd_name(&single_cmd);
                        }
                        let quit = execute_command(
                            single_cmd,
                            &router,
                            client_id,
                            &client_registry,
                            &mut out_buf,
                            &mut asking,
                            &mut authenticated,
                            &mut auth_user,
                        )
                        .await;
                        slot_acct.after(ss_slot, out_buf.len().saturating_sub(ss_before) as u64);
                        if quit {
                            should_quit = true;
                        }
                    } else {
                        let cmd_cnt = commands.len() as u64;
                        let mut fallbacks = 0u64;
                        // With a normal-client output limit set, run the batch
                        // in chunks of 1, 2, 4, ... commands and stop once the
                        // replies pass the hard limit: replies are only checked
                        // after the batch, so up to 1024 of them (e.g. large
                        // LRANGEs) were built first, several times the limit.
                        // Doubling keeps the overshoot near the limit and the
                        // squashing; with no limit (the default) it is one call.
                        let hard = if HAS_CUSTOM_BUFFER_LIMIT.load(Ordering::Relaxed) {
                            get_client_output_buffer_limit(ClientClass::Normal).hard_limit
                        } else {
                            0
                        };
                        let mut rest = if hard > 0 {
                            std::mem::take(&mut commands)
                        } else {
                            Vec::new()
                        };
                        let mut chunk = 1usize;
                        loop {
                            if hard > 0 {
                                commands = take_doubling_chunk(&mut rest, &mut chunk);
                            }
                            let quit = execute_commands_squashed(
                                &mut commands,
                                has_special,
                                SquashCtx {
                                    router: &router,
                                    responders: &responders,
                                    remote_batches: &mut remote_batches,
                                    items_pool: &mut items_pool,
                                    responses: &mut squashed_responses,
                                    client_id,
                                    client_registry: &client_registry,
                                    out: &mut out_buf,
                                    asking: &mut asking,
                                    authenticated: &mut authenticated,
                                    auth_user: &mut auth_user,
                                    fallbacks: &mut fallbacks,
                                },
                            )
                            .await;
                            if quit {
                                should_quit = true;
                            }
                            if quit || rest.is_empty() || out_buf.len() as u64 >= hard {
                                break;
                            }
                        }
                        // Applied and replicated: no longer running.
                        drop(batch_running.take());
                        // Those run through `execute_command` counted themselves.
                        stats
                            .tot_cmds
                            .fetch_add(cmd_cnt.saturating_sub(fallbacks), Ordering::Relaxed);
                    }
                    commands.clear();
                }
                if buf.is_empty() {
                    if qbuf_dirty {
                        qbuf_dirty = false;
                        if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                            c.qbuf_len = 0;
                        }
                    }
                    let _ = buf.try_reclaim(READ_BUFFER_SIZE);
                }

                // 4. Batch flush all accumulated responses: direct non-blocking send with io_uring fallback
                if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                    while let Ok(inval) = track_rx.try_recv() {
                        out_buf.extend_from_slice(&inval);
                    }
                }
                let has_custom_limit = HAS_CUSTOM_BUFFER_LIMIT.load(Ordering::Relaxed);
                if has_custom_limit {
                    if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                        c.omem = out_buf.len();
                    }

                    // Check normal client output buffer limit
                    let norm_limits = get_client_output_buffer_limit(ClientClass::Normal);
                    if norm_limits.hard_limit > 0 && out_buf.len() as u64 >= norm_limits.hard_limit
                    {
                        client_output_limit_reached(client_id, "N", out_buf.len());
                        break;
                    }
                    if norm_limits.soft_limit > 0 && out_buf.len() as u64 >= norm_limits.soft_limit
                    {
                        let now = Instant::now();
                        if let Some(st) = soft_limit_start {
                            if now.duration_since(st).as_secs() >= norm_limits.soft_seconds {
                                client_output_limit_reached(client_id, "N", out_buf.len());
                                break;
                            }
                        } else {
                            soft_limit_start = Some(now);
                        }
                    } else {
                        soft_limit_start = None;
                    }
                }

                if !out_buf.is_empty() {
                    aof_reply_barrier(&router, &mut aof_appends_seen, batch_writes, &aof_progress)
                        .await;
                    let len = out_buf.len();
                    stats.tot_net_out.fetch_add(len as u64, Ordering::Relaxed);
                    crate::server_stats::add(crate::server_stats::Stat::NetOutputBytes, len as u64);
                    let flushed = transport
                        .flush(&mut out_buf, |omem| {
                            if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                                c.omem = omem;
                            }
                        })
                        .await;
                    if flushed.is_err() {
                        break;
                    }
                }

                if has_custom_limit
                    && let Some(c) = client_registry.borrow_mut().get_mut(&client_id)
                {
                    c.omem = out_buf.len();
                }

                if should_quit {
                    break;
                }
            }
            Err(_) => {
                // Connection read error
                break;
            }
        }
    }
    recycle_conn_scratch(ConnScratch {
        buf,
        out_buf,
        responders,
        remote_batches,
        items_pool,
        squashed_responses,
        commands,
    });
}

pub(crate) struct ConnScratch {
    pub(crate) buf: BytesMut,
    pub(crate) out_buf: Vec<u8>,
    pub(crate) responders: Vec<std::sync::Arc<crate::mailbox::BatchResponder>>,
    pub(crate) remote_batches: Vec<Vec<(usize, u64, Command)>>,
    pub(crate) items_pool: Vec<Vec<(usize, u64, Command)>>,
    pub(crate) squashed_responses: Vec<CompactResp>,
    pub(crate) commands: Vec<Command>,
}

thread_local! {
    pub(crate) static CONN_SCRATCH_POOL: RefCell<Vec<PooledScratch>> = const { RefCell::new(Vec::new()) };
}

thread_local! {
    /// Bytes this thread's connection scratch pool holds for connections
    /// to come: a cache, left out of the shard's used_memory share (see
    /// `Router::publish_memory_state`) as Redis has nothing like it.
    /// Counted, a few clients connecting and going moved used_memory by
    /// megabytes, and a server near maxmemory evicted.
    static POOLED_SCRATCH_BYTES: std::cell::Cell<i64> = const { std::cell::Cell::new(0) };
}

/// [`POOLED_SCRATCH_BYTES`] of this thread.
pub fn pooled_scratch_bytes() -> i64 {
    POOLED_SCRATCH_BYTES.get()
}

/// A pooled [`ConnScratch`], counted in this thread's
/// [`POOLED_SCRATCH_BYTES`] while it is in the pool.
pub(crate) struct PooledScratch {
    pub(crate) scratch: Option<ConnScratch>,
    pub(crate) bytes: i64,
}

impl PooledScratch {
    fn new(scratch: ConnScratch) -> Self {
        let bytes = (scratch.buf.capacity() + scratch.out_buf.capacity()) as i64;
        POOLED_SCRATCH_BYTES.set(POOLED_SCRATCH_BYTES.get() + bytes);
        PooledScratch {
            scratch: Some(scratch),
            bytes,
        }
    }

    fn take(mut self) -> ConnScratch {
        self.scratch.take().expect("present until taken")
    }
}

impl std::ops::Deref for PooledScratch {
    type Target = ConnScratch;
    fn deref(&self) -> &ConnScratch {
        self.scratch.as_ref().expect("present until taken")
    }
}

impl Drop for PooledScratch {
    fn drop(&mut self) {
        POOLED_SCRATCH_BYTES.set(POOLED_SCRATCH_BYTES.get() - self.bytes);
    }
}

pub(crate) fn take_conn_scratch(num_shards: usize) -> ConnScratch {
    if let Some(mut s) = CONN_SCRATCH_POOL.with(|pool| {
        let mut p = pool.borrow_mut();
        p.iter()
            .rposition(|item| item.responders.len() == num_shards)
            .map(|idx| p.swap_remove(idx).take())
    }) {
        s.buf.clear();
        let _ = s.buf.try_reclaim(131072);
        s.out_buf.clear();
        s.squashed_responses.clear();
        s.commands.clear();
        for b in &mut s.remote_batches {
            b.clear();
        }
        return s;
    }
    ConnScratch {
        buf: BytesMut::with_capacity(131072),
        out_buf: Vec::with_capacity(65536),
        responders: (0..num_shards)
            .map(|_| std::sync::Arc::new(crate::mailbox::BatchResponder::new()))
            .collect(),
        remote_batches: (0..num_shards).map(|_| Vec::new()).collect(),
        items_pool: (0..num_shards).map(|_| Vec::new()).collect(),
        squashed_responses: Vec::with_capacity(64),
        commands: Vec::with_capacity(64),
    }
}

pub(crate) fn recycle_conn_scratch(mut s: ConnScratch) {
    // A remote shard holds an Arc clone of a BatchResponder for as long as its batch
    // is in flight, and writes the payload cross-thread through an UnsafeCell in
    // BatchResponder::finish(). If this connection tore down (client hang-up, write
    // error) while a batch was still outstanding, handing that responder to the next
    // connection would let the late finish() deliver another client's results, or
    // leave a stale ready=true that desyncs the new harvest loop. Only pool scratch
    // whose responders are provably unreferenced and idle; otherwise drop it and let
    // the straggling shard release the Arc normally.
    let reusable = s
        .responders
        .iter()
        .all(|r| std::sync::Arc::strong_count(r) == 1 && r.is_idle());
    if !reusable {
        return;
    }
    s.commands.clear();
    s.squashed_responses.clear();
    s.out_buf.clear();
    s.buf.clear();
    let _ = s.buf.try_reclaim(131072);
    for b in &mut s.remote_batches {
        b.clear();
    }
    for b in &mut s.items_pool {
        b.clear();
    }
    trim_conn_scratch(&mut s);
    CONN_SCRATCH_POOL.with(|pool| {
        let mut p = pool.borrow_mut();
        if p.len() < 32 {
            p.push(PooledScratch::new(s));
        }
    });
}

/// Shrinks (already cleared) scratch buffers that grew past what is worth
/// keeping for the next connection back to their initial sizes.
pub(crate) fn trim_conn_scratch(s: &mut ConnScratch) {
    fn trim<T>(v: &mut Vec<T>, keep: usize, initial: usize) {
        if v.capacity() > keep {
            v.shrink_to(initial);
        }
    }
    if s.buf.capacity() > SCRATCH_KEEP_BYTES {
        s.buf = BytesMut::with_capacity(131072);
    }
    trim(&mut s.out_buf, SCRATCH_KEEP_BYTES, 65536);
    trim(&mut s.commands, SCRATCH_KEEP_ITEMS, 64);
    trim(&mut s.squashed_responses, SCRATCH_KEEP_ITEMS, 64);
    for b in &mut s.remote_batches {
        trim(b, SCRATCH_KEEP_ITEMS, 64);
    }
    for b in &mut s.items_pool {
        trim(b, SCRATCH_KEEP_ITEMS, 64);
    }
}

pub fn reset_client_pubsub(router: &Router, client_id: u64) {
    router
        .pubsub
        .borrow_mut()
        .remove_client_with_presence(client_id, Some((router.shard_id, &router.presence_table)));
    for (sid, sender) in router.senders.iter().enumerate() {
        if sid != router.shard_id {
            let _ = sender.send(crate::shard::ShardMessage::RemoveClientPubSub { client_id });
        }
    }
}

pub(crate) async fn run_pubsub_loop<T: crate::transport::ClientTransport>(
    transport: T,
    client_id: u64,
    client_registry: Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
    router: Rc<Router>,
    initial_sub: Command,
    pending_cmds: Vec<Command>,
    mut buf: BytesMut,
    auth_user: String,
) {
    struct PubsubCleanup {
        client_id: u64,
        client_registry: Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
        router: Rc<Router>,
    }
    impl Drop for PubsubCleanup {
        fn drop(&mut self) {
            let already_killed = self
                .client_registry
                .borrow()
                .get(&self.client_id)
                .map(|c| c.stats.killed.swap(true, Ordering::Relaxed))
                .unwrap_or(false);
            if !already_killed {
                ACTIVE_CLIENTS.fetch_sub(1, Ordering::Relaxed);
            }
            flush_local_cmd_stats();
            self.client_registry.borrow_mut().remove(&self.client_id);
            unregister_global_client(self.router.port, self.client_id);
            unregister_monitor_client(self.router.port, self.client_id);
            unregister_client_tracking(self.router.port, self.client_id);
            unwatch_keys(self.router.port, self.client_id);
            self.router.pubsub.borrow_mut().remove_client_with_presence(
                self.client_id,
                Some((self.router.shard_id, &self.router.presence_table)),
            );
            for (sid, sender) in self.router.senders.iter().enumerate() {
                if sid != self.router.shard_id {
                    let _ = sender.send(crate::shard::ShardMessage::RemoveClientPubSub {
                        client_id: self.client_id,
                    });
                }
            }
        }
    }
    use crate::transport::{TransportRead, TransportWrite};
    // Unbounded: `SubscriberTx` bounds it by bytes, per the pubsub output
    // buffer limit.
    let (raw_tx, write_rx) = flume::unbounded::<Bytes>();
    let write_tx = crate::pubsub::SubscriberTx::new(raw_tx, router.port, client_id);
    if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
        c.out_queue = Some(write_tx.gauge());
    }
    let (mut reader, mut writer) = transport.into_split(write_tx.raw());
    // Declared after the split so it drops (and unregisters the client from
    // GLOBAL_CLIENTS) before `reader` closes the socket: other threads use the
    // registered fd for CLIENT KILL / MONITOR, and must never see a closed,
    // possibly reused, fd number.
    let _ps_cleanup = PubsubCleanup {
        client_id,
        client_registry: client_registry.clone(),
        router: router.clone(),
    };

    // When this loop ends (QUIT, a self-inflicted ACL kill, EOF), tells the
    // writer to send what is queued and stop: it holds a sender itself, so
    // its channel never closes, and it would keep the socket open forever.
    // Dropped before `_ps_cleanup`, so the replies already queued go out.
    struct StopWriter(crate::pubsub::SubscriberTx);
    impl Drop for StopWriter {
        fn drop(&mut self) {
            let _ = self.0.raw().send(Bytes::new());
        }
    }
    let _stop_writer = StopWriter(write_tx.clone());

    let reg_writer = client_registry.clone();
    let writer_tx = write_tx.clone();
    monoio::spawn(async move {
        // Limits are enforced where messages are queued
        // (`SubscriberTx::deliver`); this only writes and keeps the count.
        // Everything already queued (up to WRITE_BATCH bytes) goes out in one
        // write: one write per message could not keep up with several shards
        // publishing, so a subscriber reading as fast as it could still fell
        // behind and hit the output limit.
        const WRITE_BATCH: usize = 256 * 1024;
        let mut batch = bytes::BytesMut::new();
        // An empty message is `StopWriter`'s: nothing else queues one.
        let mut stop = false;
        while let Ok(first) = write_rx.recv_async().await {
            if first.is_empty() {
                break;
            }
            let data = if write_rx.is_empty() {
                first
            } else {
                batch.extend_from_slice(&first);
                while batch.len() < WRITE_BATCH
                    && let Ok(more) = write_rx.try_recv()
                {
                    if more.is_empty() {
                        stop = true;
                        break;
                    }
                    batch.extend_from_slice(&more);
                }
                batch.split().freeze()
            };
            let data_len = data.len();
            if let Some(c) = reg_writer.borrow_mut().get_mut(&client_id) {
                c.omem = writer_tx.queued();
            }
            crate::server_stats::add(crate::server_stats::Stat::NetOutputBytes, data_len as u64);
            if writer.write_bytes(data).await.is_err() {
                break;
            }
            writer_tx.written(data_len);
            if let Some(c) = reg_writer.borrow_mut().get_mut(&client_id) {
                c.omem = writer_tx.queued();
            }
            if stop {
                break;
            }
        }
    });

    let mut in_multi = false;
    let mut tx_queue: Vec<Command> = Vec::new();
    let mut asking = false;
    // Only reachable after mode_switch_denied() passed, i.e. already authenticated;
    // keep the real user so ACLs keep applying inside pub/sub mode.
    let mut authenticated = true;
    let mut auth_user = auth_user;

    /// [`handle_pubsub_cmd_inner`] under CLIENT REPLY OFF/SKIP, as in
    /// Redis: subscription confirmations are pushes and always go out, every
    /// other reply (PING's PONG, errors) is dropped. A subscribed client
    /// ignored its reply mode and still got PONG.
    #[allow(clippy::too_many_arguments)]
    async fn handle_pubsub_cmd(
        cmd: Command,
        router: &Router,
        client_id: u64,
        client_registry: &Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
        write_tx: &crate::pubsub::SubscriberTx,
        in_multi: &mut bool,
        tx_queue: &mut Vec<Command>,
        out: &mut Vec<u8>,
        asking: &mut bool,
        authenticated: &mut bool,
        auth_user: &mut String,
    ) -> bool {
        let mode = client_registry
            .borrow()
            .get(&client_id)
            .map_or(crate::resp::ClientReplyMode::On, |c| c.reply_mode);
        let sets_mode = matches!(cmd, Command::Client(ClientSubcommand::Reply(_)));
        let pushes = matches!(
            cmd,
            Command::Subscribe(_)
                | Command::Psubscribe(_)
                | Command::Ssubscribe(_)
                | Command::Unsubscribe(_)
                | Command::Punsubscribe(_)
                | Command::Sunsubscribe(_)
        );
        let start = out.len();
        let close = handle_pubsub_cmd_inner(
            cmd,
            router,
            client_id,
            client_registry,
            write_tx,
            in_multi,
            tx_queue,
            out,
            asking,
            authenticated,
            auth_user,
        )
        .await;
        if mode != crate::resp::ClientReplyMode::On && !sets_mode {
            if !pushes {
                out.truncate(start);
            }
            if mode == crate::resp::ClientReplyMode::Skip
                && let Some(c) = client_registry.borrow_mut().get_mut(&client_id)
            {
                c.reply_mode = crate::resp::ClientReplyMode::On;
            }
        }
        close
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_pubsub_cmd_inner(
        cmd: Command,
        router: &Router,
        client_id: u64,
        client_registry: &Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>,
        write_tx: &crate::pubsub::SubscriberTx,
        in_multi: &mut bool,
        tx_queue: &mut Vec<Command>,
        out: &mut Vec<u8>,
        asking: &mut bool,
        authenticated: &mut bool,
        auth_user: &mut String,
    ) -> bool {
        let is_resp3 = client_registry
            .borrow()
            .get(&client_id)
            .map(|c| c.is_resp3)
            .unwrap_or(false);

        if !*in_multi
            && matches!(
                cmd,
                Command::Subscribe(_) | Command::Psubscribe(_) | Command::Ssubscribe(_)
            )
            && subscribe_over_maxmemory(
                router,
                client_id,
                match &cmd {
                    Command::Subscribe(names)
                    | Command::Psubscribe(names)
                    | Command::Ssubscribe(names) => names.iter().map(|n| n.len()).sum(),
                    _ => 0,
                },
            )
            .await
        {
            let c_name = stat_cmd_name(&cmd);
            record_rejected_stat(c_name);
            record_error_stat("OOM", Some(c_name));
            out.extend_from_slice(RESP_ERR_OOM);
            return false;
        }

        if *in_multi {
            match cmd {
                Command::Multi => {
                    out.extend_from_slice(b"-ERR MULTI calls can not be nested\r\n");
                    return false;
                }
                Command::Discard => {
                    *in_multi = false;
                    tx_queue.clear();
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                }
                Command::Reset => {
                    *in_multi = false;
                    tx_queue.clear();
                    if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                        c.name = None;
                        c.is_resp3 = client_default_resp3();
                        c.db = 0;
                        c.is_monitor = false;
                    }
                    CURRENT_DB.set(0);
                    router.local_db.borrow_mut().select_db(0);
                    reset_client_pubsub(router, client_id);

                    let acl = crate::acl::get_acl_for_port(router.port);
                    let default_requires_auth = acl.read().is_auth_required_for_default();
                    *authenticated = !default_requires_auth;
                    *auth_user = "default".to_string();

                    CLIENT_NO_TOUCH.set(false);
                    out.extend_from_slice(b"+RESET\r\n");
                    return false;
                }
                Command::Exec => {
                    let _cluster_flush_guard =
                        crate::cluster::defer_cluster_link_flush(router.base_port);
                    *in_multi = false;
                    let queue = std::mem::take(tx_queue);
                    let mut exec_results = Vec::new();
                    for qcmd in queue {
                        let mut item_out = Vec::new();
                        if let Some(err) =
                            mode_switch_denied(&qcmd, router.port, *authenticated, auth_user)
                        {
                            exec_results.push(err);
                            continue;
                        }
                        match qcmd {
                            Command::Subscribe(channels) => {
                                let mut hub = router.pubsub.borrow_mut();
                                let presence_info =
                                    Some((router.shard_id, &*router.presence_table));
                                for ch in channels {
                                    let count = hub.subscribe_with_presence(
                                        client_id,
                                        ch.clone(),
                                        write_tx.clone(),
                                        is_resp3,
                                        presence_info,
                                    );
                                    let mut sub_resp = Vec::new();
                                    sub_resp.extend_from_slice(b"*3\r\n$9\r\nsubscribe\r\n$");
                                    sub_resp.extend_from_slice(ch.len().to_string().as_bytes());
                                    sub_resp.extend_from_slice(b"\r\n");
                                    sub_resp.extend_from_slice(&ch);
                                    sub_resp.extend_from_slice(b"\r\n:");
                                    sub_resp.extend_from_slice(count.to_string().as_bytes());
                                    sub_resp.extend_from_slice(b"\r\n");
                                    exec_results.push(sub_resp);
                                }
                            }
                            Command::Unsubscribe(channels) => {
                                let mut hub = router.pubsub.borrow_mut();
                                let presence_info =
                                    Some((router.shard_id, &*router.presence_table));
                                if channels.is_empty() {
                                    let unsubs =
                                        hub.unsubscribe_all_with_presence(client_id, presence_info);
                                    if unsubs.is_empty() {
                                        let total = hub.total_subscriptions(client_id);
                                        exec_results.push(
                                            format!(
                                                "*3\r\n$11\r\nunsubscribe\r\n$-1\r\n:{}\r\n",
                                                total
                                            )
                                            .into_bytes(),
                                        );
                                    } else {
                                        for (ch, rem) in unsubs {
                                            exec_results.push(unsubscribe_reply(
                                                "unsubscribe",
                                                &ch,
                                                rem,
                                            ));
                                        }
                                    }
                                } else {
                                    for ch in channels {
                                        let rem = hub.unsubscribe_with_presence(
                                            client_id,
                                            &ch,
                                            presence_info,
                                        );
                                        let mut un_resp = Vec::new();
                                        un_resp.extend_from_slice(b"*3\r\n$11\r\nunsubscribe\r\n$");
                                        un_resp.extend_from_slice(ch.len().to_string().as_bytes());
                                        un_resp.extend_from_slice(b"\r\n");
                                        un_resp.extend_from_slice(&ch);
                                        un_resp.extend_from_slice(b"\r\n:");
                                        un_resp.extend_from_slice(rem.to_string().as_bytes());
                                        un_resp.extend_from_slice(b"\r\n");
                                        exec_results.push(un_resp);
                                    }
                                }
                            }
                            Command::Psubscribe(patterns) => {
                                let mut hub = router.pubsub.borrow_mut();
                                let presence_info =
                                    Some((router.shard_id, &*router.presence_table));
                                for pat in patterns {
                                    let count = hub.psubscribe_with_presence(
                                        client_id,
                                        pat.clone(),
                                        write_tx.clone(),
                                        is_resp3,
                                        presence_info,
                                    );
                                    let mut psub_resp = Vec::new();
                                    psub_resp.extend_from_slice(b"*3\r\n$10\r\npsubscribe\r\n$");
                                    psub_resp.extend_from_slice(pat.len().to_string().as_bytes());
                                    psub_resp.extend_from_slice(b"\r\n");
                                    psub_resp.extend_from_slice(&pat);
                                    psub_resp.extend_from_slice(b"\r\n:");
                                    psub_resp.extend_from_slice(count.to_string().as_bytes());
                                    psub_resp.extend_from_slice(b"\r\n");
                                    exec_results.push(psub_resp);
                                }
                            }
                            Command::Punsubscribe(patterns) => {
                                let mut hub = router.pubsub.borrow_mut();
                                let presence_info =
                                    Some((router.shard_id, &*router.presence_table));
                                if patterns.is_empty() {
                                    let unsubs = hub
                                        .punsubscribe_all_with_presence(client_id, presence_info);
                                    if unsubs.is_empty() {
                                        let total = hub.total_subscriptions(client_id);
                                        exec_results.push(
                                            format!(
                                                "*3\r\n$12\r\npunsubscribe\r\n$-1\r\n:{}\r\n",
                                                total
                                            )
                                            .into_bytes(),
                                        );
                                    } else {
                                        for (pat, rem) in unsubs {
                                            exec_results.push(unsubscribe_reply(
                                                "punsubscribe",
                                                &pat,
                                                rem,
                                            ));
                                        }
                                    }
                                } else {
                                    for pat in patterns {
                                        let rem = hub.punsubscribe_with_presence(
                                            client_id,
                                            &pat,
                                            presence_info,
                                        );
                                        let mut un_resp = Vec::new();
                                        un_resp
                                            .extend_from_slice(b"*3\r\n$12\r\npunsubscribe\r\n$");
                                        un_resp.extend_from_slice(pat.len().to_string().as_bytes());
                                        un_resp.extend_from_slice(b"\r\n");
                                        un_resp.extend_from_slice(&pat);
                                        un_resp.extend_from_slice(b"\r\n:");
                                        un_resp.extend_from_slice(rem.to_string().as_bytes());
                                        un_resp.extend_from_slice(b"\r\n");
                                        exec_results.push(un_resp);
                                    }
                                }
                            }
                            _ => {
                                execute_command(
                                    qcmd,
                                    router,
                                    client_id,
                                    client_registry,
                                    &mut item_out,
                                    asking,
                                    authenticated,
                                    auth_user,
                                )
                                .await;
                                exec_results.push(item_out);
                            }
                        }
                    }
                    write_resp_array_header(out, exec_results.len());
                    for res in exec_results {
                        out.extend_from_slice(&res);
                    }
                    return false;
                }
                _ => {
                    tx_queue.push(cmd);
                    out.extend_from_slice(b"+QUEUED\r\n");
                    return false;
                }
            }
        }

        if matches!(cmd, Command::Multi) {
            *in_multi = true;
            tx_queue.clear();
            out.extend_from_slice(b"+OK\r\n");
            return false;
        }

        if let Some(err) = mode_switch_denied(&cmd, router.port, *authenticated, auth_user) {
            out.extend_from_slice(&err);
            return false;
        }

        let cmd_name = match &cmd {
            Command::Subscribe(_) => "SUBSCRIBE",
            Command::Unsubscribe(_) => "UNSUBSCRIBE",
            Command::Psubscribe(_) => "PSUBSCRIBE",
            Command::Punsubscribe(_) => "PUNSUBSCRIBE",
            Command::Ssubscribe(_) => "SSUBSCRIBE",
            Command::Sunsubscribe(_) => "SUNSUBSCRIBE",
            Command::Ping(_) => "PING",
            Command::Quit => "QUIT",
            _ => "OTHER",
        };
        if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
            c.last_active = Instant::now();
            c.last_cmd = cmd_name;
        }
        let prefix = if is_resp3 { b">3\r\n" } else { b"*3\r\n" };
        match cmd {
            Command::Subscribe(channels) => {
                let mut hub = router.pubsub.borrow_mut();
                let presence_info = Some((router.shard_id, &*router.presence_table));
                for ch in channels {
                    let count = hub.subscribe_with_presence(
                        client_id,
                        ch.clone(),
                        write_tx.clone(),
                        is_resp3,
                        presence_info,
                    );
                    out.extend_from_slice(prefix);
                    out.extend_from_slice(b"$9\r\nsubscribe\r\n$");
                    out.extend_from_slice(ch.len().to_string().as_bytes());
                    out.extend_from_slice(b"\r\n");
                    out.extend_from_slice(&ch);
                    out.extend_from_slice(b"\r\n:");
                    out.extend_from_slice(count.to_string().as_bytes());
                    out.extend_from_slice(b"\r\n");
                }
                false
            }
            Command::Unsubscribe(channels) => {
                let mut hub = router.pubsub.borrow_mut();
                let presence_info = Some((router.shard_id, &*router.presence_table));
                if channels.is_empty() {
                    let unsubs = hub.unsubscribe_all_with_presence(client_id, presence_info);
                    if unsubs.is_empty() {
                        let total = hub.total_subscriptions(client_id);
                        out.extend_from_slice(prefix);
                        out.extend_from_slice(
                            format!("$11\r\nunsubscribe\r\n$-1\r\n:{}\r\n", total).as_bytes(),
                        );
                    } else {
                        for (ch, remaining) in unsubs {
                            out.extend_from_slice(prefix);
                            out.extend_from_slice(b"$11\r\nunsubscribe\r\n$");
                            out.extend_from_slice(ch.len().to_string().as_bytes());
                            out.extend_from_slice(b"\r\n");
                            out.extend_from_slice(&ch);
                            out.extend_from_slice(b"\r\n:");
                            out.extend_from_slice(remaining.to_string().as_bytes());
                            out.extend_from_slice(b"\r\n");
                        }
                    }
                } else {
                    for ch in channels {
                        let remaining =
                            hub.unsubscribe_with_presence(client_id, &ch, presence_info);
                        out.extend_from_slice(prefix);
                        out.extend_from_slice(b"$11\r\nunsubscribe\r\n$");
                        out.extend_from_slice(ch.len().to_string().as_bytes());
                        out.extend_from_slice(b"\r\n");
                        out.extend_from_slice(&ch);
                        out.extend_from_slice(b"\r\n:");
                        out.extend_from_slice(remaining.to_string().as_bytes());
                        out.extend_from_slice(b"\r\n");
                    }
                }
                false
            }
            Command::Psubscribe(patterns) => {
                let mut hub = router.pubsub.borrow_mut();
                let presence_info = Some((router.shard_id, &*router.presence_table));
                for pat in patterns {
                    let count = hub.psubscribe_with_presence(
                        client_id,
                        pat.clone(),
                        write_tx.clone(),
                        is_resp3,
                        presence_info,
                    );
                    out.extend_from_slice(prefix);
                    out.extend_from_slice(b"$10\r\npsubscribe\r\n$");
                    out.extend_from_slice(pat.len().to_string().as_bytes());
                    out.extend_from_slice(b"\r\n");
                    out.extend_from_slice(&pat);
                    out.extend_from_slice(b"\r\n:");
                    out.extend_from_slice(count.to_string().as_bytes());
                    out.extend_from_slice(b"\r\n");
                }
                false
            }
            Command::Punsubscribe(patterns) => {
                let mut hub = router.pubsub.borrow_mut();
                let presence_info = Some((router.shard_id, &*router.presence_table));
                if patterns.is_empty() {
                    let unsubs = hub.punsubscribe_all_with_presence(client_id, presence_info);
                    if unsubs.is_empty() {
                        let total = hub.total_subscriptions(client_id);
                        out.extend_from_slice(prefix);
                        out.extend_from_slice(
                            format!("$12\r\npunsubscribe\r\n$-1\r\n:{}\r\n", total).as_bytes(),
                        );
                    } else {
                        for (pat, remaining) in unsubs {
                            out.extend_from_slice(prefix);
                            out.extend_from_slice(b"$12\r\npunsubscribe\r\n$");
                            out.extend_from_slice(pat.len().to_string().as_bytes());
                            out.extend_from_slice(b"\r\n");
                            out.extend_from_slice(&pat);
                            out.extend_from_slice(b"\r\n:");
                            out.extend_from_slice(remaining.to_string().as_bytes());
                            out.extend_from_slice(b"\r\n");
                        }
                    }
                } else {
                    for pat in patterns {
                        let remaining =
                            hub.punsubscribe_with_presence(client_id, &pat, presence_info);
                        out.extend_from_slice(prefix);
                        out.extend_from_slice(b"$12\r\npunsubscribe\r\n$");
                        out.extend_from_slice(pat.len().to_string().as_bytes());
                        out.extend_from_slice(b"\r\n");
                        out.extend_from_slice(&pat);
                        out.extend_from_slice(b"\r\n:");
                        out.extend_from_slice(remaining.to_string().as_bytes());
                        out.extend_from_slice(b"\r\n");
                    }
                }
                false
            }
            Command::Ssubscribe(channels) => {
                for ch in channels {
                    let count = router
                        .ssubscribe(client_id, ch.clone(), write_tx.clone(), is_resp3)
                        .await;
                    let reply_start = out.len();
                    out.extend_from_slice(prefix);
                    out.extend_from_slice(b"$10\r\nssubscribe\r\n$");
                    out.extend_from_slice(ch.len().to_string().as_bytes());
                    out.extend_from_slice(b"\r\n");
                    out.extend_from_slice(&ch);
                    out.extend_from_slice(b"\r\n:");
                    out.extend_from_slice(count.to_string().as_bytes());
                    out.extend_from_slice(b"\r\n");
                    if crate::slot_stats::net_accounting() {
                        let len = (out.len() - reply_start) as u64;
                        crate::slot_stats::record(crate::router::key_slot(&ch), 0, 0, len);
                    }
                }
                false
            }
            Command::Sunsubscribe(channels) => {
                if channels.is_empty() {
                    let unsubs = router.sunsubscribe_all(client_id).await;
                    if unsubs.is_empty() {
                        let total = router.pubsub.borrow().total_subscriptions(client_id);
                        out.extend_from_slice(prefix);
                        out.extend_from_slice(
                            format!("$12\r\nsunsubscribe\r\n$-1\r\n:{}\r\n", total).as_bytes(),
                        );
                    } else {
                        for (ch, remaining) in unsubs {
                            out.extend_from_slice(prefix);
                            out.extend_from_slice(b"$12\r\nsunsubscribe\r\n$");
                            out.extend_from_slice(ch.len().to_string().as_bytes());
                            out.extend_from_slice(b"\r\n");
                            out.extend_from_slice(&ch);
                            out.extend_from_slice(b"\r\n:");
                            out.extend_from_slice(remaining.to_string().as_bytes());
                            out.extend_from_slice(b"\r\n");
                        }
                    }
                } else {
                    for ch in channels {
                        let remaining = router.sunsubscribe(client_id, ch.clone()).await;
                        out.extend_from_slice(prefix);
                        out.extend_from_slice(b"$12\r\nsunsubscribe\r\n$");
                        out.extend_from_slice(ch.len().to_string().as_bytes());
                        out.extend_from_slice(b"\r\n");
                        out.extend_from_slice(&ch);
                        out.extend_from_slice(b"\r\n:");
                        out.extend_from_slice(remaining.to_string().as_bytes());
                        out.extend_from_slice(b"\r\n");
                    }
                }
                false
            }
            Command::Ping(msg) => {
                let total_subs = router.pubsub.borrow().total_subscriptions(client_id);
                if is_resp3 || total_subs == 0 {
                    match msg {
                        Some(m) => {
                            write_resp_bulk(out, &m);
                        }
                        None => {
                            out.extend_from_slice(b"+PONG\r\n");
                        }
                    }
                } else {
                    match msg {
                        Some(m) => {
                            out.extend_from_slice(
                                format!("*2\r\n$4\r\npong\r\n${}\r\n", m.len()).as_bytes(),
                            );
                            out.extend_from_slice(&m);
                            out.extend_from_slice(b"\r\n");
                        }
                        None => {
                            out.extend_from_slice(b"*2\r\n$4\r\npong\r\n$0\r\n\r\n");
                        }
                    }
                }
                false
            }
            Command::Client(ClientSubcommand::Reply(mode)) => {
                if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                    c.reply_mode = mode;
                }
                if mode == crate::resp::ClientReplyMode::On {
                    out.extend_from_slice(b"+OK\r\n");
                }
                false
            }
            Command::Quit => {
                out.extend_from_slice(b"+OK\r\n");
                true
            }
            Command::Reset => {
                *in_multi = false;
                tx_queue.clear();
                if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
                    c.name = None;
                    c.is_resp3 = client_default_resp3();
                    c.db = 0;
                    c.is_monitor = false;
                }
                CURRENT_DB.set(0);
                router.local_db.borrow_mut().select_db(0);
                reset_client_pubsub(router, client_id);

                let acl = crate::acl::get_acl_for_port(router.port);
                let default_requires_auth = acl.read().is_auth_required_for_default();
                *authenticated = !default_requires_auth;
                *auth_user = "default".to_string();

                CLIENT_NO_TOUCH.set(false);
                out.extend_from_slice(b"+RESET\r\n");
                false
            }
            other => {
                let total_subs = router.pubsub.borrow().total_subscriptions(client_id);
                if is_resp3 || total_subs == 0 {
                    execute_command(
                        other,
                        router,
                        client_id,
                        client_registry,
                        out,
                        asking,
                        authenticated,
                        auth_user,
                    )
                    .await
                } else {
                    let name = get_cmd_name(&other);
                    out.extend_from_slice(
                        format!(
                            "-ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n",
                            err_arg(name)
                        )
                        .as_bytes(),
                    );
                    false
                }
            }
        }
    }

    let mut out = Vec::new();
    crate::pubsub::CURRENT_COMMAND_CLIENT_ID.set(Some(client_id));
    let q = handle_pubsub_cmd(
        initial_sub,
        &router,
        client_id,
        &client_registry,
        &write_tx,
        &mut in_multi,
        &mut tx_queue,
        &mut out,
        &mut asking,
        &mut authenticated,
        &mut auth_user,
    )
    .await;
    crate::pubsub::CURRENT_COMMAND_CLIENT_ID.set(None);
    if !out.is_empty() {
        let _ = write_tx.send(Bytes::from(out));
    }
    let deferred =
        crate::pubsub::DEFERRED_SELF_PUBSUB.with(|d| std::mem::take(&mut *d.borrow_mut()));
    for msg in deferred {
        let _ = write_tx.send(msg);
    }
    if q {
        return;
    }

    for cmd in pending_cmds {
        let mut out = Vec::new();
        crate::pubsub::CURRENT_COMMAND_CLIENT_ID.set(Some(client_id));
        let q = handle_pubsub_cmd(
            cmd,
            &router,
            client_id,
            &client_registry,
            &write_tx,
            &mut in_multi,
            &mut tx_queue,
            &mut out,
            &mut asking,
            &mut authenticated,
            &mut auth_user,
        )
        .await;
        crate::pubsub::CURRENT_COMMAND_CLIENT_ID.set(None);
        if !out.is_empty() {
            let _ = write_tx.send(Bytes::from(out));
        }
        let deferred =
            crate::pubsub::DEFERRED_SELF_PUBSUB.with(|d| std::mem::take(&mut *d.borrow_mut()));
        for msg in deferred {
            let _ = write_tx.send(msg);
        }
        if q {
            return;
        }
    }

    while !buf.is_empty() {
        match parse_command(&mut buf) {
            Ok(Some(cmd)) => {
                let mut out = Vec::new();
                crate::pubsub::CURRENT_COMMAND_CLIENT_ID.set(Some(client_id));
                let q = handle_pubsub_cmd(
                    cmd,
                    &router,
                    client_id,
                    &client_registry,
                    &write_tx,
                    &mut in_multi,
                    &mut tx_queue,
                    &mut out,
                    &mut asking,
                    &mut authenticated,
                    &mut auth_user,
                )
                .await;
                crate::pubsub::CURRENT_COMMAND_CLIENT_ID.set(None);
                if !out.is_empty() {
                    let _ = write_tx.send(Bytes::from(out));
                }
                let deferred = crate::pubsub::DEFERRED_SELF_PUBSUB
                    .with(|d| std::mem::take(&mut *d.borrow_mut()));
                for msg in deferred {
                    let _ = write_tx.send(msg);
                }
                if q {
                    return;
                }
            }
            Ok(None) => break,
            Err(e) => {
                let mut out = Vec::new();
                write_resp_err(&mut out, &e);
                let _ = write_tx.send(Bytes::from(out));
                if e.starts_with("Protocol error:") {
                    return;
                }
            }
        }
    }

    loop {
        release_big_query_buf(&mut buf);
        match reader.read_append(&mut buf).await {
            Ok(0) => break,
            Ok(n) => {
                crate::server_stats::add(crate::server_stats::Stat::NetInputBytes, n as u64);
                let qbuf_limit = client_query_buffer_limit();
                while !buf.is_empty() {
                    let len_before = buf.len();
                    match parse_command(&mut buf) {
                        Ok(Some(cmd)) => {
                            if parsed_query_over_limit(len_before, buf.len(), qbuf_limit) {
                                client_query_limit_reached(client_id, len_before - buf.len());
                                return;
                            }
                            let mut out = Vec::new();
                            crate::pubsub::CURRENT_COMMAND_CLIENT_ID.set(Some(client_id));
                            let q = handle_pubsub_cmd(
                                cmd,
                                &router,
                                client_id,
                                &client_registry,
                                &write_tx,
                                &mut in_multi,
                                &mut tx_queue,
                                &mut out,
                                &mut asking,
                                &mut authenticated,
                                &mut auth_user,
                            )
                            .await;
                            crate::pubsub::CURRENT_COMMAND_CLIENT_ID.set(None);
                            if !out.is_empty() {
                                let _ = write_tx.send(Bytes::from(out));
                            }
                            let deferred = crate::pubsub::DEFERRED_SELF_PUBSUB
                                .with(|d| std::mem::take(&mut *d.borrow_mut()));
                            for msg in deferred {
                                let _ = write_tx.send(msg);
                            }
                            if q {
                                return;
                            }
                        }
                        Ok(None) => {
                            if partial_query_over_limit(buf.len(), qbuf_limit) {
                                client_query_limit_reached(client_id, buf.len());
                                return;
                            }
                            break;
                        }
                        Err(e) => {
                            let mut out = Vec::new();
                            write_resp_err(&mut out, &e);
                            let _ = write_tx.send(Bytes::from(out));
                            if e.starts_with("Protocol error:") {
                                return;
                            }
                        }
                    }
                }
            }
            Err(_) => break,
        }
    }
}

/// A query buffer at least this large is dropped once drained.
/// Kept at 512 KiB (4x the default 128 KiB ConnScratch buffer) so a 2 MiB
/// BytesMut split by a ~1 MiB command (leaving ~980 KiB capacity) is still
/// released instead of pinning the 2 MiB backing allocation.
pub(crate) const QUERY_BUF_KEEP_BYTES: usize = 512 * 1024;

/// Swaps a drained query buffer that grew past [`QUERY_BUF_KEEP_BYTES`]
/// (one big command: a 5 MB argument grew it to ~8 MB) for a fresh one.
/// Kept, it stayed allocated for the client's lifetime and counted in
/// used_memory, so later commands of every client hit -OOM under a
/// maxmemory the big one was already refused for (Redis hands a big
/// argument's buffer to the command and starts a new one).
pub(crate) fn release_big_query_buf(buf: &mut BytesMut) {
    let was_big = buf.capacity() >= QUERY_BUF_KEEP_BYTES;
    if buf.is_empty() && (was_big || buf.capacity() <= crate::transport::MIN_READ_SPARE) {
        *buf = BytesMut::with_capacity(READ_BUFFER_SIZE);
        if was_big {
            crate::allocator::flush_thread_cache();
        }
    }
}

/// Counts and logs a client dropped for breaking its output buffer limit
/// (Redis's wording; rate-limited, as many clients may break it at once).
/// Takes the next `*chunk` items off the front of `rest` (fewer at its end)
/// and doubles `*chunk`: a batch run 1, 2, 4, ... commands at a time, so
/// output checked between chunks overshoots a limit by at most about what
/// was already built.
pub(crate) fn take_doubling_chunk<T>(rest: &mut Vec<T>, chunk: &mut usize) -> Vec<T> {
    let tail = rest.split_off((*chunk).min(rest.len()));
    *chunk = chunk.saturating_mul(2);
    std::mem::replace(rest, tail)
}

/// `[kind, name, count]`, the reply to (P|S)UNSUBSCRIBE for one channel or
/// pattern, binary-safe. The name was formatted lossily as UTF-8 under its
/// raw byte length, so a non-UTF-8 channel name made the reply malformed
/// (the bulk body longer than its length) and desynced the client.
pub(crate) fn unsubscribe_reply(kind: &str, name: &[u8], count: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(32 + name.len());
    out.extend_from_slice(
        format!("*3\r\n${}\r\n{}\r\n${}\r\n", kind.len(), kind, name.len()).as_bytes(),
    );
    out.extend_from_slice(name);
    out.extend_from_slice(format!("\r\n:{}\r\n", count).as_bytes());
    out
}

pub(crate) fn client_output_limit_reached(client_id: u64, flags: &str, omem: usize) {
    static LOG_LIMIT: crate::log::RateLimit = crate::log::RateLimit::new();
    crate::server_stats::add(
        crate::server_stats::Stat::ClientOutputBufferLimitDisconnections,
        1,
    );
    if LOG_LIMIT.allow(std::time::Duration::from_secs(1)) {
        crate::log_warning!(
            "Client id={} flags={} omem={} scheduled to be closed ASAP for overcoming of output buffer limits.",
            client_id,
            flags,
            omem
        );
    }
}

/// Disconnects pub/sub client `client_id` on `port` for going over its
/// output buffer limit, from any thread (the publishing shard): logs and
/// counts it like Redis, then shuts its socket down the way CLIENT KILL
/// does, so its writer's pending write fails and the connection closes.
pub fn close_client_over_output_limit(port: u16, client_id: u64, omem: usize) {
    client_output_limit_reached(client_id, "P", omem);
    let map = GLOBAL_CLIENTS.read();
    if let Some(entry) = map.get(&(port, client_id)) {
        if entry
            .stats
            .killed
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            ACTIVE_CLIENTS.fetch_sub(1, Ordering::Relaxed);
        }
        // SAFETY: shutdown(2) takes no pointers. The entry is read under the
        // GLOBAL_CLIENTS read lock and the connection removes its registry
        // entry (PubsubCleanup) before its socket is closed, so the fd is not
        // a reused number.
        unsafe {
            libc::shutdown(entry.raw_fd, libc::SHUT_RDWR);
        }
    }
}

pub(crate) fn replica_output_limit_reached(client_id: u64, name: &str) {
    crate::server_stats::add(
        crate::server_stats::Stat::ClientOutputBufferLimitDisconnections,
        1,
    );
    crate::log_warning!(
        "Client id={} addr={} flags=S scheduled to be closed ASAP for overcoming of output buffer limits.",
        client_id,
        name
    );
}

pub(crate) fn parse_ack_offset(arg: &[u8]) -> Option<u64> {
    std::str::from_utf8(arg).ok()?.parse().ok()
}

/// The `FACK <aofoffset>` after `REPLCONF ACK <offset>` (args from `ACK`
/// on), sent by a replica with AOF on.
pub(crate) fn parse_fack(args: &[bytes::Bytes]) -> Option<u64> {
    match args.get(2..4) {
        Some([k, v]) if k.eq_ignore_ascii_case(b"fack") => parse_ack_offset(v),
        _ => None,
    }
}

/// A command's full lowercase name as Redis logs it: `container|sub` for a
/// subcommand (`slowlog|get`), from the arguments as sent when there are
/// any.
pub(crate) fn full_cmd_name(cmd: &Command, argv: Option<&crate::resp::RawArgv>) -> String {
    if let Some(args) = argv.map(|a| a.to_vec())
        && let Some(first) = args.first()
    {
        let name = String::from_utf8_lossy(first).to_ascii_lowercase();
        if let Some(sub) = args.get(1) {
            let full = format!(
                "{name}|{}",
                String::from_utf8_lossy(sub).to_ascii_lowercase()
            );
            if crate::acl::command_index(&full).is_some() {
                return full;
            }
        }
        return name;
    }
    stat_cmd_name(cmd).to_ascii_lowercase()
}

/// Reads what a replica sends back, which is only `REPLCONF ACK <offset>`,
/// until the link ends. Malformed input or a partial command longer than
/// any ack drops the link instead of being skipped or buffered without
/// bound.
pub(crate) async fn read_replica_acks<R: AsyncReadRent>(
    reader: &mut R,
    mut on_ack: impl FnMut(u64, Option<u64>),
) {
    let mut read_buf = vec![0u8; READ_BUFFER_SIZE];
    let mut buf = BytesMut::with_capacity(32768);
    loop {
        let (res, returned_buf) = reader.read(read_buf).await;
        read_buf = returned_buf;
        match res {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&read_buf[..n]),
        }
        loop {
            match crate::resp::parse_command_with_argv(&mut buf) {
                Ok(Some((Command::Replconf(args), _)))
                    if args.len() >= 2 && args[0].eq_ignore_ascii_case(b"ack") =>
                {
                    if let Some(ack_off) = parse_ack_offset(&args[1]) {
                        on_ack(ack_off, parse_fack(&args));
                    }
                }
                Ok(Some((Command::Replconf(_), _))) => {}
                // A replica's link carries no replies: a command that
                // would have one (anything but REPLCONF) drops it, as Redis
                // does rather than corrupt the stream it sends.
                Ok(Some((cmd, argv))) => {
                    let name = full_cmd_name(&cmd, argv.as_ref());
                    // Redis refuses a replica's keyspace command with an
                    // error, which it logs as a master erroring at its
                    // replica, before that reply drops the link.
                    if cmd.is_write_command() || !cmd_keys(&cmd).is_empty() {
                        crate::log_warning!(
                            "== CRITICAL == This master is sending an error to its replica: 'Replica can't interact with the keyspace' after processing the command '{}'",
                            name
                        );
                    }
                    crate::log_warning!(
                        "Replica generated a reply to command '{}', disconnecting it: replica link",
                        name
                    );
                    return;
                }
                Ok(None) => break,
                Err(_) => return,
            }
        }
        if buf.len() > crate::replication::MAX_REPL_LINE {
            return;
        }
    }
}
