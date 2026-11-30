//! MIGRATE and slot migration by key.

use super::*;

/// Takes the cached connection to `target`, if any and not idle too long.
pub(crate) fn migrate_cache_take(target: &[u8]) -> Option<TcpStream> {
    let (stream, last) = MIGRATE_CACHE.with(|c| c.borrow_mut().remove(target))?;
    MIGRATE_CACHED_SOCKETS.fetch_sub(1, Ordering::Relaxed);
    (last.elapsed() < MIGRATE_SOCKET_CACHE_TTL).then_some(stream)
}

/// Caches `stream` to `target` for the next MIGRATE, unless the cache is
/// full.
pub(crate) fn migrate_cache_put(target: Vec<u8>, stream: TcpStream) {
    if MIGRATE_CACHED_SOCKETS.load(Ordering::Relaxed) >= MIGRATE_SOCKET_CACHE_ITEMS {
        return;
    }
    let old = MIGRATE_CACHE.with(|c| {
        c.borrow_mut()
            .insert(target, (stream, std::time::Instant::now()))
    });
    if old.is_none() {
        MIGRATE_CACHED_SOCKETS.fetch_add(1, Ordering::Relaxed);
    }
}

/// Closes this thread's MIGRATE connections unused for
/// `MIGRATE_SOCKET_CACHE_TTL` (from the shard cron).
pub fn migrate_cache_prune() {
    MIGRATE_CACHE.with(|c| {
        let mut c = c.borrow_mut();
        let before = c.len();
        c.retain(|_, (_, last)| last.elapsed() < MIGRATE_SOCKET_CACHE_TTL);
        MIGRATE_CACHED_SOCKETS.fetch_sub(before - c.len(), Ordering::Relaxed);
    });
}

/// INFO `migrate_cached_sockets`.
pub fn migrate_cached_sockets() -> usize {
    MIGRATE_CACHED_SOCKETS.load(Ordering::Relaxed)
}

/// Moves `keys` to the node at `host:port` the way Redis MIGRATE does:
/// each key goes as its DUMP payload plus absolute expiry and is RESTOREd
/// there. Unless `copy`, a source key is deleted only after the target
/// replied +OK for it, and only if it is unchanged since it was dumped, so
/// a rejected, failed or interrupted transfer never loses a key. Missing
/// keys are skipped. Returns how many keys the target stored, or the first
/// error as a RESP error line without the leading '-'.
///
/// `conn` carries the connection to the target across calls (a slot moves
/// in many batches): it is opened when `None`, and dropped after an error
/// so the next call starts on a fresh one.
/// Sends `tx_buf` to the target and reads `expected` simple replies, in
/// order. On a write, read or timeout error, the replies read so far and
/// the error.
pub(crate) async fn exchange_with_target(
    stream: &mut TcpStream,
    tx_buf: Vec<u8>,
    expected: usize,
    timeout: std::time::Duration,
) -> (Vec<Result<(), String>>, Option<String>) {
    let mut replies = Vec::with_capacity(expected);
    if let Err(e) = stream.write_all(tx_buf).await.0 {
        return (
            replies,
            Some(format!("IOERR error sending to destination: {}", e)),
        );
    }
    let mut failure = None;
    let mut pending = Vec::new();
    let mut buf = vec![0u8; 4096];
    while replies.len() < expected {
        let (res, b) = match monoio::time::timeout(timeout, stream.read(buf)).await {
            Ok(r) => r,
            Err(_) => {
                failure = Some("IOERR timeout reading from destination".to_string());
                break;
            }
        };
        buf = b;
        match res {
            Ok(0) => {
                failure = Some("IOERR destination closed the connection".to_string());
                break;
            }
            Ok(n) => {
                pending.extend_from_slice(&buf[..n]);
                let used = take_simple_replies(&pending, &mut replies);
                pending.drain(..used);
            }
            Err(e) => {
                failure = Some(format!("IOERR error reading from destination: {}", e));
                break;
            }
        }
    }
    (replies, failure)
}

/// How many times a migrated key that clients keep changing is re-sent
/// before MIGRATE gives up on it.
pub(crate) const MIGRATE_SETTLE_ATTEMPTS: usize = 64;

/// Deletes a key just restored on the target from here, so it ends up on
/// the target only and with its latest value. Redis's MIGRATE blocks the
/// server from DUMP to DEL; here clients keep running, and one that
/// changed the key in between left the target an old copy: deleting the
/// source lost the write, keeping it left the key on both nodes (the
/// next `redis-cli --cluster reshard` of the slot failed "Target key
/// exists" and left it open). So a changed key is sent again with
/// REPLACE, and a key deleted meanwhile is deleted on the target too,
/// until the delete here finds the value the target has.
pub(crate) async fn settle_migrated_key(
    router: &Router,
    stream: &mut TcpStream,
    key: Bytes,
    mut payload: Bytes,
    opts: &MigrateOpts,
) -> Result<(), String> {
    let shard = router.target_shard(&key);
    for _ in 0..MIGRATE_SETTLE_ATTEMPTS {
        if router.del_if_unchanged(key.clone(), payload.clone()).await {
            return Ok(());
        }
        let dump = exec_on_shard(router, shard, Command::Dump(key.clone())).await;
        let mut tx_buf = Vec::new();
        let new_payload = resp_bulk_payload(&dump);
        match &new_payload {
            Some(p) => {
                let expire_at = resp_integer(
                    &exec_on_shard(router, shard, Command::Expiretime(key.clone(), true)).await,
                )
                .unwrap_or(-1);
                let ttl = expire_at.max(0).to_string();
                let mut args: Vec<&[u8]> =
                    vec![b"RESTORE-ASKING", &key, ttl.as_bytes(), p, b"REPLACE"];
                if expire_at > 0 {
                    args.push(b"ABSTTL");
                }
                write_resp_command(&mut tx_buf, &args);
            }
            None => {
                if let Some(err) = dump.strip_prefix(b"-") {
                    return Err(String::from_utf8_lossy(err).trim_end().to_string());
                }
                write_resp_command(&mut tx_buf, &[b"ASKING"]);
                write_resp_command(&mut tx_buf, &[b"DEL", &key]);
            }
        }
        let expected = if new_payload.is_some() { 1 } else { 2 };
        let (replies, failure) = exchange_with_target(stream, tx_buf, expected, opts.timeout).await;
        if let Some(e) = failure {
            return Err(e);
        }
        if let Some(Err(e)) = replies.iter().find(|r| r.is_err()) {
            return Err(format!("ERR Target instance replied with error: {}", e));
        }
        match new_payload {
            Some(p) => payload = p,
            None => return Ok(()),
        }
    }
    Err(format!(
        "ERR key {} kept changing while it was migrated",
        String::from_utf8_lossy(&key)
    ))
}

pub(crate) async fn migrate_keys_to_node(
    router: &Router,
    keys: &[Bytes],
    host: &str,
    port: u16,
    opts: MigrateOpts,
    conn: &mut Option<TcpStream>,
) -> Result<usize, String> {
    let mut dumps = Vec::with_capacity(keys.len());
    for k in keys {
        let shard = router.target_shard(k);
        let dump = exec_on_shard(router, shard, Command::Dump(k.clone())).await;
        let Some(payload) = resp_bulk_payload(&dump) else {
            if let Some(err) = dump.strip_prefix(b"-") {
                return Err(String::from_utf8_lossy(err).trim_end().to_string());
            }
            continue;
        };
        let expire_at =
            resp_integer(&exec_on_shard(router, shard, Command::Expiretime(k.clone(), true)).await)
                .unwrap_or(-1);
        dumps.push((k.clone(), payload, expire_at));
    }
    if dumps.is_empty() {
        return Ok(0);
    }

    let mut tx_buf = Vec::new();
    // Replies to these come before the RESTOREs'.
    let mut prefix = 0;
    match &opts.auth {
        Some((None, pass)) => write_resp_command(&mut tx_buf, &[b"AUTH", pass]),
        Some((Some(user), pass)) => write_resp_command(&mut tx_buf, &[b"AUTH", user, pass]),
        None => {}
    }
    prefix += usize::from(opts.auth.is_some());
    let db_s = opts.db.map(|d| d.to_string());
    if let Some(db) = &db_s {
        write_resp_command(&mut tx_buf, &[b"SELECT", db.as_bytes()]);
        prefix += 1;
    }
    // RESTORE-ASKING, which a target importing the slot accepts like a
    // command after ASKING (Redis has it with cluster mode off too). A
    // single ASKING up front covered only the first RESTORE (ASKING lasts
    // one command): with several keys (redis-cli --cluster reshard
    // migrates them 10 at a time) the target answered the rest -MOVED, the
    // reshard failed and left the slot open on both nodes.
    let restore: &[u8] = b"RESTORE-ASKING";
    for (k, payload, expire_at) in &dumps {
        let ttl = (*expire_at).max(0).to_string();
        let mut args: Vec<&[u8]> = vec![restore, k, ttl.as_bytes(), payload];
        if opts.replace {
            args.push(b"REPLACE");
        }
        if *expire_at > 0 {
            args.push(b"ABSTTL");
        }
        write_resp_command(&mut tx_buf, &args);
    }

    let mut stream = match conn.take() {
        Some(s) => s,
        None => {
            let target_addr = format!("{}:{}", host, port);
            let socket_addr = match std::net::ToSocketAddrs::to_socket_addrs(&target_addr) {
                Ok(mut iter) => match iter.next() {
                    Some(a) => a,
                    None => return Err("ERR cannot resolve destination host".to_string()),
                },
                Err(e) => return Err(format!("ERR invalid destination address: {}", e)),
            };
            match monoio::time::timeout(opts.timeout, TcpStream::connect(socket_addr)).await {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => return Err(format!("IOERR error connecting to destination: {}", e)),
                Err(_) => return Err("IOERR timeout connecting to destination".to_string()),
            }
        }
    };
    // One reply per prefix command, then one per RESTORE, in order.
    let (replies, mut failure) =
        exchange_with_target(&mut stream, tx_buf, dumps.len() + prefix, opts.timeout).await;

    // A refused AUTH or SELECT fails the whole MIGRATE (the RESTOREs then
    // failed too, or went to the wrong database).
    if let Some(Err(e)) = replies[..prefix.min(replies.len())]
        .iter()
        .find(|r| r.is_err())
    {
        failure.get_or_insert_with(|| format!("ERR Target instance replied with error: {}", e));
        return Err(failure.unwrap_or_default());
    }
    let mut stored = 0;
    let mut stream_ok = failure.is_none();
    for (i, (k, payload, _)) in dumps.into_iter().enumerate() {
        match replies.get(i + prefix) {
            Some(Ok(())) => {
                stored += 1;
                if opts.copy {
                    // MIGRATE COPY keeps the source key.
                } else if stream_ok {
                    if let Err(e) =
                        settle_migrated_key(router, &mut stream, k, payload, &opts).await
                    {
                        // The stream may be mid-reply: only plain deletes
                        // for the rest.
                        stream_ok = false;
                        failure.get_or_insert(e);
                    }
                } else {
                    router.del_if_unchanged(k, payload).await;
                }
            }
            Some(Err(e)) => {
                failure.get_or_insert_with(|| {
                    format!("ERR Target instance replied with error: {}", e)
                });
            }
            None => {}
        }
    }
    match failure {
        Some(e) => Err(e),
        None => {
            // Every reply was read: the connection is clean for the next batch.
            *conn = Some(stream);
            Ok(stored)
        }
    }
}

/// Whether a reply to `CLUSTER SETSLOT` is `+OK`; otherwise the reply (or
/// what was read of it) as the error.
pub(crate) fn setslot_reply_ok(reply: &[u8]) -> Result<(), String> {
    if reply.starts_with(b"+OK\r\n") {
        return Ok(());
    }
    let line = reply.split(|&b| b == b'\r').next().unwrap_or_default();
    Err(
        match String::from_utf8_lossy(line).trim_start_matches(['-', '+']) {
            "" => "no reply".to_string(),
            l => l.to_string(),
        },
    )
}

/// Sends `CLUSTER SETSLOT <slot> <args...>` to the node at `host:port` and
/// waits for its `+OK` (1 s to connect, 1 s for the reply).
pub(crate) async fn send_setslot(
    host: &str,
    port: u16,
    slot: u16,
    args: &[&str],
) -> Result<(), String> {
    let addr = std::net::ToSocketAddrs::to_socket_addrs(&(host, port))
        .ok()
        .and_then(|mut a| a.next())
        .ok_or_else(|| format!("cannot resolve {host}:{port}"))?;
    let mut stream = match monoio::time::timeout(
        Duration::from_millis(1000),
        monoio::net::TcpStream::connect(addr),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => return Err(format!("cannot connect to {host}:{port}: {e}")),
        Err(_) => return Err(format!("timed out connecting to {host}:{port}")),
    };
    let slot = slot.to_string();
    let mut parts = vec!["CLUSTER", "SETSLOT", slot.as_str()];
    parts.extend_from_slice(args);
    let mut cmd = format!("*{}\r\n", parts.len());
    for p in &parts {
        cmd.push_str(&format!("${}\r\n{}\r\n", p.len(), p));
    }
    let (res, _) = stream.write_all(cmd.into_bytes()).await;
    res.map_err(|e| format!("cannot write to {host}:{port}: {e}"))?;
    let mut reply = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_millis(1000);
    while !reply.windows(2).any(|w| w == b"\r\n") {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        match monoio::time::timeout(left, stream.read(Vec::with_capacity(256))).await {
            Ok((Ok(n), buf)) if n > 0 => reply.extend_from_slice(&buf[..n]),
            _ => break,
        }
    }
    setslot_reply_ok(&reply)
        .map_err(|e| format!("{host}:{port} refused SETSLOT {}: {e}", args.join(" ")))
}

/// Moves one slot of ours to the node at `host:port`, as `redis-cli
/// --cluster reshard` does: the target is set importing first (nothing
/// changes here if it refuses), then the slot migrating here, then the
/// keys move in batches, and only once every key moved does the target
/// take the slot (`SETSLOT NODE`). On a failure past the first step the slot
/// stays migrating: keys still here are served here, the moved ones via
/// `-ASK` at the target, and nothing is lost. Run the move again (or
/// `SETSLOT STABLE`) to settle it.
pub(crate) async fn migrate_slot_to(
    router: &Router,
    slot: u16,
    host: &str,
    port: u16,
    target_id: Option<&str>,
    batch_size: usize,
) -> Result<(), String> {
    let target_addr = format!("{host}:{port}");
    send_setslot(host, port, slot, &["IMPORTING", &router.my_id()]).await?;
    if let Some(id) = target_id {
        crate::cluster::get_cluster_hub(router.base_port)
            .slot_states
            .write()
            .insert(slot, ("migrating".to_string(), id.to_string()));
    }
    router.set_slot_state(
        slot,
        crate::shard::SlotState::Migrating(target_addr.clone()),
    );
    router.sync_slot_tables().await;

    let mut conn = None;
    loop {
        let keys = router.get_keys_in_slot(slot, batch_size).await;
        if keys.is_empty() {
            break;
        }
        migrate_keys_to_node(
            router,
            &keys,
            host,
            port,
            MigrateOpts {
                db: None,
                auth: None,
                copy: false,
                replace: true,
                timeout: SLOT_MIGRATION_TIMEOUT,
            },
            &mut conn,
        )
        .await?;
    }
    drop(conn);

    send_setslot(host, port, slot, &["NODE", "myself"]).await?;
    // The slot leaves our slot set before the MOVED goes in: a MOVED for
    // a slot we still own is ignored as stale (see
    // `Router::get_slot_state`).
    if let Some(id) = target_id {
        crate::cluster::get_cluster_hub(router.base_port).assign_slot(slot, id);
    }
    router.set_slot_state(slot, crate::shard::SlotState::Moved(target_addr));
    router.sync_slot_tables().await;
    Ok(())
}

/// Runs a rebalance or reshard plan. Returns how many plans were applied, or
/// stops at the first slot that could not be moved: that slot is left as
/// `migrate_slot_to` leaves it, and the rest of the plan is not run.
pub(crate) async fn execute_rebalance_plans(
    router: &Router,
    hub: &std::sync::Arc<crate::cluster::ClusterHub>,
    plans: &[crate::cluster::SlotMigrationPlan],
    pipeline: usize,
) -> Result<usize, String> {
    let mut moved = 0;
    for p in plans {
        let (host, port_str) = match p.target_addr.split_once(':') {
            Some((h, prt)) => (h.to_string(), prt),
            None => ("127.0.0.1".to_string(), "6379"),
        };
        let target_port: u16 = port_str.parse().unwrap_or(6379);

        if p.source_node_id == hub.my_id() {
            migrate_slot_to(
                router,
                p.slot,
                &host,
                target_port,
                Some(&p.target_node_id),
                pipeline.clamp(1, 1000),
            )
            .await
            .map_err(|e| {
                format!(
                    "slot {} not moved ({} slots moved before it): {}",
                    p.slot, moved, e
                )
            })?;
            hub.assign_slot(p.slot, &p.target_node_id);
            hub.slot_states.write().remove(&p.slot);
            // No epoch bump for giving the slot away: see CLUSTER SETSLOT
            // NODE. The target bumped its epoch when it took the slot;
            // learning that epoch now makes any older announcement from it
            // (still without the slot) stale.
            hub.refresh_peer(&p.target_node_id).await;
            moved += 1;
        } else if p.target_node_id == hub.my_id() {
            hub.slot_states
                .write()
                .insert(p.slot, ("importing".to_string(), p.source_node_id.clone()));
            router.set_slot_state(
                p.slot,
                crate::shard::SlotState::Importing(p.source_addr.clone()),
            );
            router.sync_slot_tables().await;

            hub.take_slot(p.slot);
            hub.slot_states.write().remove(&p.slot);
            // Ours now: the importing redirect goes.
            router.set_slot_state(p.slot, crate::shard::SlotState::Stable);
            router.sync_slot_tables().await;
            moved += 1;
        }
    }
    Ok(moved)
}
