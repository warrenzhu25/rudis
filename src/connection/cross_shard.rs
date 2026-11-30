//! Commands whose keys span shards.

use super::*;
use crate::router::next_tx_id;

/// The source half of a cross-shard LMOVE / SMOVE, on the source's shard
/// thread: pops `pop` (its own propagation left out), then has
/// `dst_shard` push what it took and stream the `logical` command, and
/// waits for that, blocking this thread, before returning the pop's reply.
/// So no other write on this shard can come between the pop and the
/// logical command in the replication stream: a racing RPUSH to the
/// source of an RPOPLPUSH reaches replicas on the same side of the move as
/// it ran here. Costs this shard one cross-shard round trip per move.
///
/// Can't deadlock: a move holds both shards' VLL locks (taken in shard
/// order), so no other move can block the destination's thread on ours.
pub(crate) fn move_element_from_source(
    router: &Router,
    db: usize,
    pop: &Command,
    dst_shard: usize,
    push: crate::shard::MovePush,
    logical: Bytes,
    client_id: u64,
) -> Vec<u8> {
    // Earlier writes here go out before the move.
    crate::replication::flush_stream_batch();
    let prev_db = CURRENT_DB.replace(db);
    // Run as the requesting client (tracking, NOLOOP), like a Batch.
    let prev_cid = CURRENT_CLIENT_ID.replace(client_id);
    let mut popped = Vec::new();
    {
        let _no_repl = crate::replication::SuppressPropagation::new();
        let mut local = router.local_db.borrow_mut();
        local.select_db(db);
        execute_local_command(pop, &mut local, &mut popped, router.aof().as_deref());
    }
    CURRENT_DB.set(prev_db);
    CURRENT_CLIENT_ID.set(prev_cid);
    // The push, and what puts the popped element back if it never runs.
    let (push, undo) = match push {
        crate::shard::MovePush::List { key, to } => {
            let Some(elem) = resp_bulk_payload(&popped) else {
                return popped;
            };
            let undo_values = smallvec::smallvec![elem.clone()];
            let undo = match pop {
                Command::Rpop { key, .. } => Command::Rpush {
                    key: key.clone(),
                    values: undo_values,
                },
                _ => Command::Lpush {
                    key: cmd_primary_key(pop).cloned().unwrap_or_default(),
                    values: undo_values,
                },
            };
            let values = smallvec::smallvec![elem];
            let push = match to {
                crate::table::ListDirection::Left => Command::Lpush { key, values },
                crate::table::ListDirection::Right => Command::Rpush { key, values },
            };
            (push, undo)
        }
        crate::shard::MovePush::Set { key, member } => {
            if resp_integer(&popped) != Some(1) {
                return popped;
            }
            let undo = Command::Sadd {
                key: cmd_primary_key(pop).cloned().unwrap_or_default(),
                members: smallvec::smallvec![member.clone()],
            };
            let push = Command::Sadd {
                key,
                members: smallvec::smallvec![member],
            };
            (push, undo)
        }
    };
    // Puts the element back (unreplicated, like the pop) and fails the move.
    let undo_pop = |why: &str| -> Vec<u8> {
        let prev_db = CURRENT_DB.replace(db);
        let prev_cid = CURRENT_CLIENT_ID.replace(client_id);
        {
            let _no_repl = crate::replication::SuppressPropagation::new();
            let mut local = router.local_db.borrow_mut();
            local.select_db(db);
            let mut ignored = Vec::new();
            execute_local_command(&undo, &mut local, &mut ignored, router.aof().as_deref());
        }
        CURRENT_DB.set(prev_db);
        CURRENT_CLIENT_ID.set(prev_cid);
        format!("-TRYAGAIN cross-shard move {why}; nothing was moved\r\n").into_bytes()
    };
    let delay = CROSS_SHARD_MOVE_DELAY_US.load(Ordering::Relaxed);
    if delay > 0 {
        std::thread::sleep(std::time::Duration::from_micros(delay));
    }
    let hash = cmd_primary_key(&push)
        .map(|k| crate::table::hash_key(k))
        .unwrap_or(0);
    // The reply slot lives on the heap; it is freed only once the
    // destination finished with it or can no longer touch it.
    let mut slot = Box::new(crate::shard::CompactResp::empty());
    let responder = std::sync::Arc::new(crate::mailbox::BatchResponder::new());
    responder.prepare(&mut *slot as *mut _, 1);
    responder.make_cancellable();
    let msg = ShardMessage::Batch {
        db,
        items: vec![(0, hash, push)],
        responder: responder.clone(),
        is_resp3: false,
        client_id,
        no_touch: false,
        defer_bcast: false,
        replicate_as: Some(logical),
    };
    if router.senders[dst_shard].send(msg).is_err() {
        crate::log_warning!("cross-shard move: shard {} is not reachable", dst_shard);
        return undo_pop("failed: the destination shard is not reachable");
    }
    let timeout_ms = CROSS_SHARD_MOVE_TIMEOUT_MS.load(Ordering::Relaxed);
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    let mut waited_out = false;
    while responder.try_take().is_none() {
        if !waited_out && std::time::Instant::now() >= deadline {
            waited_out = true;
            if responder.cancel() {
                // The destination will skip the push: the element is ours.
                crate::log_warning!(
                    "cross-shard move: shard {} did not take the push in {} ms; undoing the pop",
                    dst_shard,
                    timeout_ms
                );
                drop(slot);
                return undo_pop("timed out");
            }
            // Already running there: it completes, wait for it.
        }
        std::thread::yield_now();
    }
    popped
}

/// Runs the source half of a cross-shard move on shard `s` (see
/// [`move_element_from_source`]) and returns the pop's reply.
pub(crate) async fn move_element_via_source(
    router: &Router,
    s: usize,
    d: usize,
    pop: Command,
    push: crate::shard::MovePush,
    logical: Bytes,
) -> Vec<u8> {
    let db = CURRENT_DB.get();
    let client_id = requesting_client_id();
    if s == router.shard_id {
        return move_element_from_source(router, db, &pop, d, push, logical, client_id);
    }
    let (tx, rx) = flume::bounded(1);
    let msg = ShardMessage::MoveElement(Box::new(crate::shard::MoveElement {
        db,
        pop,
        dst_shard: d,
        push,
        logical,
        client_id,
        is_resp3: CURRENT_CLIENT_RESP3.get(),
        responder: tx,
    }));
    if router.senders[s].send(msg).is_err() {
        return errors::SHARD_ROUTING_REPLY.to_vec();
    }
    rx.recv_async()
        .await
        .unwrap_or_else(|_| errors::SHARD_ROUTING_REPLY.to_vec())
}

/// The RESP form of `cmd` to replicate (empty if it has none).
pub(crate) fn logical_repl_bytes(cmd: &Command) -> Bytes {
    crate::aof::command_to_resp(cmd)
        .map(Bytes::from)
        .unwrap_or_default()
}

/// Payload of a `$N\r\n...\r\n` bulk reply; None for nil or anything else.
pub(crate) fn resp_bulk_payload(resp: &[u8]) -> Option<Bytes> {
    let rest = resp.strip_prefix(b"$")?;
    let nl = rest.iter().position(|&b| b == b'\n')?;
    let len: usize = std::str::from_utf8(&rest[..nl])
        .ok()?
        .trim_end()
        .parse()
        .ok()?;
    let body = rest.get(nl + 1..nl + 1 + len)?;
    Some(Bytes::copy_from_slice(body))
}

/// Value of a `:N\r\n` integer reply, keeping the sign.
pub(crate) fn resp_integer(resp: &[u8]) -> Option<i64> {
    resp.strip_prefix(b":")
        .and_then(|r| r.strip_suffix(b"\r\n"))
        .and_then(|n| std::str::from_utf8(n).ok())
        .and_then(|n| n.parse().ok())
}

/// How [`move_key_across_shards`] treats the source and an existing target.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CrossShardMove {
    /// RENAME: overwrite the target, delete the source.
    Rename,
    /// RENAMENX: fail if the target exists, delete the source.
    RenameNx,
    /// COPY without REPLACE: fail if the target exists, keep the source.
    Copy,
    /// COPY REPLACE: overwrite the target, keep the source.
    CopyReplace,
}

/// RENAME / RENAMENX / COPY for keys owned by different shards. The value
/// moves as a DUMP payload plus its absolute expiry and is RESTOREd on the
/// target shard, then the source is deleted for renames. Both shards are
/// held with the same tx locks EXEC uses, so this is serialized with
/// transactions and other cross-shard moves (two concurrent renames of one
/// key cannot both copy it), with the same isolation EXEC gives against
/// plain commands. Each shard logs and replicates its own RESTORE / DEL.
/// Returns the command's reply.
pub(crate) async fn move_key_across_shards(
    router: &Router,
    src: &Bytes,
    dst: &Bytes,
    dst_db: usize,
    mode: CrossShardMove,
    in_tx: bool,
) -> Vec<u8> {
    let src_db = CURRENT_DB.get();
    router.ensure_loaded(src).await;
    if dst_db != src_db {
        CURRENT_DB.set(dst_db);
        router.local_db.borrow_mut().select_db(dst_db);
    }
    router.ensure_loaded(dst).await;
    if dst_db != src_db {
        CURRENT_DB.set(src_db);
        router.local_db.borrow_mut().select_db(src_db);
    }
    let (s, d) = (router.target_shard(src), router.target_shard(dst));
    let mut shards = [s, d];
    shards.sort_unstable();
    // Inside EXEC the transaction already holds the locks of all its keys.
    let lock = !in_tx;
    let tx_id = next_tx_id();
    if lock {
        router.acquire_tx_locks(&shards, tx_id).await;
    }
    let xwrite = lock.then(crate::router::XShardWriteGuard::locked);
    let res = async {
        let dump = exec_on_shard(router, s, Command::Dump(src.clone())).await;
        let Some(payload) = resp_bulk_payload(&dump) else {
            return if dump.starts_with(b"-") {
                Err(dump)
            } else {
                Ok(None)
            };
        };
        let expire_at =
            resp_integer(&exec_on_shard(router, s, Command::Expiretime(src.clone(), true)).await)
                .unwrap_or(-1);
        let replace = matches!(mode, CrossShardMove::Rename | CrossShardMove::CopyReplace);
        if dst_db != src_db {
            CURRENT_DB.set(dst_db);
            router.local_db.borrow_mut().select_db(dst_db);
        }
        if !replace {
            let exists =
                exec_on_shard(router, d, Command::Exists(smallvec::smallvec![dst.clone()])).await;
            if resp_integer(&exists).unwrap_or(0) > 0 {
                if dst_db != src_db {
                    CURRENT_DB.set(src_db);
                    router.local_db.borrow_mut().select_db(src_db);
                }
                return Ok(Some(false));
            }
        }
        let restored = exec_on_shard(
            router,
            d,
            Command::Restore {
                key: dst.clone(),
                ttl_ms: expire_at.max(0) as u64,
                serialized: payload,
                replace: true,
                absttl: expire_at > 0,
                asking: false,
                idletime: None,
                freq: None,
            },
        )
        .await;
        if dst_db != src_db {
            CURRENT_DB.set(src_db);
            router.local_db.borrow_mut().select_db(src_db);
        }
        if restored.starts_with(b"-") {
            return Err(restored);
        }
        if matches!(mode, CrossShardMove::Rename | CrossShardMove::RenameNx) {
            let _ = exec_on_shard(router, s, Command::Del(smallvec::smallvec![src.clone()])).await;
        }
        Ok(Some(true))
    }
    .await;
    drop(xwrite);
    if lock {
        router.release_tx_locks(&shards, tx_id).await;
    }
    let renames = matches!(mode, CrossShardMove::Rename | CrossShardMove::RenameNx);
    match res {
        Ok(Some(true)) if mode == CrossShardMove::Rename => b"+OK\r\n".to_vec(),
        Ok(Some(true)) => b":1\r\n".to_vec(),
        Ok(Some(false)) => b":0\r\n".to_vec(),
        Ok(None) if renames => b"-ERR no such key\r\n".to_vec(),
        Ok(None) => b":0\r\n".to_vec(),
        Err(e) => e,
    }
}

/// An element move between keys on different shards.
pub(crate) enum CrossShardElementMove {
    /// LMOVE / RPOPLPUSH: pop from `from` of the source list, push to `to`
    /// of the destination list.
    List {
        from: crate::table::ListDirection,
        to: crate::table::ListDirection,
        is_rpoplpush: bool,
    },
    /// SMOVE of one member between sets.
    Set { member: Bytes },
}

/// LMOVE / RPOPLPUSH / SMOVE for keys owned by different shards, under the
/// same tx locks as [`move_key_across_shards`]. Checks the types like Redis
/// does (a missing source wins over a wrong-typed destination), then pops or
/// removes the element on the source shard and pushes or adds it on the
/// destination shard; each shard logs to its AOF and notifies its own half,
/// while a single logical LMOVE / RPOPLPUSH / SMOVE is propagated to replicas.
/// Returns the command's reply.
pub(crate) async fn move_element_across_shards(
    router: &Router,
    src: &Bytes,
    dst: &Bytes,
    op: CrossShardElementMove,
    in_tx: bool,
) -> Vec<u8> {
    router.ensure_loaded(src).await;
    router.ensure_loaded(dst).await;
    let (s, d) = (router.target_shard(src), router.target_shard(dst));
    let mut shards = [s, d];
    shards.sort_unstable();
    // Inside EXEC the transaction already holds the locks of all its keys.
    let lock = !in_tx;
    let tx_id = next_tx_id();
    if lock {
        router.acquire_tx_locks(&shards, tx_id).await;
    }
    let xwrite = lock.then(crate::router::XShardWriteGuard::locked);
    const WRONGTYPE: &[u8] = errors::WRONGTYPE_REPLY;
    let (kind, missing): (&[u8], Vec<u8>) = match op {
        CrossShardElementMove::List { .. } => {
            let mut nil = Vec::new();
            write_resp_null(&mut nil);
            (b"+list\r\n", nil)
        }
        CrossShardElementMove::Set { .. } => (b"+set\r\n", b":0\r\n".to_vec()),
    };
    let reply = async {
        let src_type = exec_on_shard(router, s, Command::Type(src.clone())).await;
        if src_type == b"+none\r\n" {
            return missing;
        }
        if src_type != kind {
            return WRONGTYPE.to_vec();
        }
        let dst_type = exec_on_shard(router, d, Command::Type(dst.clone())).await;
        if dst_type != b"+none\r\n" && dst_type != kind {
            return WRONGTYPE.to_vec();
        }
        match op {
            CrossShardElementMove::List {
                from,
                to,
                is_rpoplpush,
            } => {
                let pop = match from {
                    crate::table::ListDirection::Left => Command::Lpop {
                        key: src.clone(),
                        count: None,
                    },
                    crate::table::ListDirection::Right => Command::Rpop {
                        key: src.clone(),
                        count: None,
                    },
                };
                // The destination's shard replicates the logical LMOVE with
                // the push, so it keeps its place among that list's other
                // writes (a later RPUSH from another client stays later),
                // while the source's shard waits, so none of its writes
                // comes between the pop and the LMOVE either.
                let lmove = logical_repl_bytes(&Command::Lmove {
                    source: src.clone(),
                    destination: dst.clone(),
                    where_from: from,
                    where_to: to,
                    is_rpoplpush,
                });
                let push = crate::shard::MovePush::List {
                    key: dst.clone(),
                    to,
                };
                let popped = move_element_via_source(router, s, d, pop, push, lmove).await;
                let Some(elem) = resp_bulk_payload(&popped) else {
                    return popped;
                };
                crate::replication::wait_streams_flushed(router.base_port, router.num_shards).await;
                let mut out = Vec::new();
                write_resp_bulk(&mut out, &elem);
                out
            }
            CrossShardElementMove::Set { member } => {
                let smove = logical_repl_bytes(&Command::Smove {
                    source: src.clone(),
                    destination: dst.clone(),
                    member: member.clone(),
                });
                let srem = Command::Srem {
                    key: src.clone(),
                    members: smallvec::smallvec![member.clone()],
                };
                let push = crate::shard::MovePush::Set {
                    key: dst.clone(),
                    member,
                };
                let removed = move_element_via_source(router, s, d, srem, push, smove).await;
                if resp_integer(&removed) != Some(1) {
                    return removed;
                }
                crate::replication::wait_streams_flushed(router.base_port, router.num_shards).await;
                b":1\r\n".to_vec()
            }
        }
    }
    .await;
    drop(xwrite);
    if lock {
        router.release_tx_locks(&shards, tx_id).await;
    }
    reply
}

/// BLMOVE / BRPOPLPUSH for keys owned by different shards (standalone
/// mode). Moves an element like LMOVE does, under both shards' locks. If the
/// source is empty, blocks until it has an element; the source's shard then
/// only wakes the client (keeping one element back from the waiters behind
/// it), and the move is tried again the same way, blocking again for the
/// rest of the timeout if another client took the element first. The pop
/// and push so always run as one locked move, which replicas get as one
/// LMOVE / RPOPLPUSH in the right place: a full sync holds it back while it
/// cuts, and the source's shard can't stream another write between them.
/// Returns whether the client disconnected.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn blmove_across_shards(
    router: &Router,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    client_id: u64,
    source: &Bytes,
    destination: &Bytes,
    where_from: crate::table::ListDirection,
    where_to: crate::table::ListDirection,
    timeout: f64,
    is_rpoplpush: bool,
    out: &mut Vec<u8>,
) -> bool {
    let deadline = (timeout > 0.0)
        .then(|| std::time::Instant::now() + std::time::Duration::from_secs_f64(timeout));
    let mut woken = false;
    loop {
        let op = CrossShardElementMove::List {
            from: where_from,
            to: where_to,
            is_rpoplpush,
        };
        let reply =
            move_element_across_shards(router, source, destination, op, in_tx(client_id)).await;
        let is_nil = reply == b"$-1\r\n" || reply == b"_\r\n";
        if !is_nil || in_tx(client_id) {
            if woken {
                // What this wakeup kept back may be more than we took.
                recheck_blocking_keys(router, std::iter::once(source));
                if !is_nil {
                    notify_key_invalidation(router.port, source.as_ref(), client_id);
                    notify_key_invalidation(router.port, destination.as_ref(), client_id);
                }
            }
            out.extend_from_slice(&reply);
            return false;
        }
        let remaining = match deadline {
            None => 0.0,
            Some(d) => {
                let left = d.saturating_duration_since(std::time::Instant::now());
                if left.is_zero() {
                    write_resp_null(out);
                    return false;
                }
                left.as_secs_f64()
            }
        };
        let _guard = BlockedClientGuard {
            port: router.port,
            client_id,
        };
        let (tx, rx) = flume::bounded(1);
        {
            let hub_arc = crate::block::get_block_hub_for_port(router.port);
            let mut hub = hub_arc.lock();
            hub.register_blocked_client(client_id, tx.clone());
            hub.register_list_wake_waiter(client_id, source.clone(), tx);
        }
        recheck_blocking_keys(router, std::iter::once(source));
        let raw_fd = client_registry.borrow().get(&client_id).map(|c| c.raw_fd);
        let (recv_res, client_disconnected) = wait_for_blocked_result(&rx, remaining, raw_fd).await;
        CURRENT_CLIENT_ID.set(client_id);
        EXECUTING_CLIENT_ID.set(client_id);
        match recv_res {
            _ if client_disconnected => return true,
            // Woken: the source has an element, try the move again.
            Some(crate::block::BlockedListResult::Popped(..)) => woken = true,
            Some(crate::block::BlockedListResult::Unblocked(
                crate::block::ClientUnblockType::WrongType,
            )) => {
                out.extend_from_slice(errors::WRONGTYPE_REPLY);
                return false;
            }
            Some(crate::block::BlockedListResult::Unblocked(
                crate::block::ClientUnblockType::NoPerm,
            )) => {
                out.extend_from_slice(BLOCKED_NOPERM_REPLY);
                return false;
            }
            Some(crate::block::BlockedListResult::Unblocked(
                crate::block::ClientUnblockType::Error,
            )) => {
                out.extend_from_slice(b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n");
                return false;
            }
            Some(crate::block::BlockedListResult::Unblocked(
                crate::block::ClientUnblockType::Moved(slot),
            )) => {
                blocked_moved_reply(router, slot, out);
                return false;
            }
            _ => {
                write_resp_null(out);
                return false;
            }
        }
    }
}

pub fn record_replica_cmd_stats(cmd: &Command, elapsed_ns: u64) {
    record_cmd_stats(stat_cmd_name(cmd), 1, elapsed_ns);
}

pub async fn execute_cross_shard_replica_command(router: &Router, cmd: Command) {
    if crate::shard::aof_image_active() {
        aof_image_before_command(&router.local_db.borrow(), &cmd, |k| {
            router.target_shard(k) == router.shard_id
        });
    }
    let start = std::time::Instant::now();
    let name = get_cmd_name(&cmd);
    let out = match cmd {
        Command::Lmove {
            ref source,
            ref destination,
            where_from,
            where_to,
            is_rpoplpush,
        } => {
            let op = CrossShardElementMove::List {
                from: where_from,
                to: where_to,
                is_rpoplpush,
            };
            move_element_across_shards(router, source, destination, op, false).await
        }
        Command::Smove {
            ref source,
            ref destination,
            ref member,
        } => {
            let op = CrossShardElementMove::Set {
                member: member.clone(),
            };
            move_element_across_shards(router, source, destination, op, false).await
        }
        Command::Rename {
            ref key,
            ref newkey,
            nx,
        } => {
            let mode = if nx {
                CrossShardMove::RenameNx
            } else {
                CrossShardMove::Rename
            };
            move_key_across_shards(router, key, newkey, CURRENT_DB.get(), mode, false).await
        }
        Command::Copy {
            ref source,
            ref destination,
            destination_db,
            replace,
        } => {
            let dst_db = destination_db
                .map(|d| d as usize)
                .unwrap_or_else(|| CURRENT_DB.get());
            let mode = if replace {
                CrossShardMove::CopyReplace
            } else {
                CrossShardMove::Copy
            };
            move_key_across_shards(router, source, destination, dst_db, mode, false).await
        }
        Command::Msetnx(ref pairs) => msetnx_across_shards(router, pairs, false).await,
        Command::Bitop {
            ref op,
            ref destkey,
            ref srckeys,
        } => bitop_across_shards(router, op, destkey, srckeys, false).await,
        // Index definitions live on every shard.
        Command::FtCreate {
            index,
            on_type,
            prefixes,
            fields,
            schema_fields,
        } => {
            let schema = crate::search::IndexSchema {
                name: index,
                on_type,
                prefixes,
                fields,
                schema_fields,
            };
            match router.create_search_index(schema).await {
                Ok(()) => b"+OK\r\n".to_vec(),
                Err(e) => format!("-ERR {}\r\n", e).into_bytes(),
            }
        }
        Command::FtAlter {
            ref index,
            ref fields,
            ref schema_fields,
        } => match router
            .alter_search_index(index, fields.clone(), schema_fields.clone())
            .await
        {
            Ok(()) => b"+OK\r\n".to_vec(),
            Err(e) => format!("-ERR {}\r\n", e).into_bytes(),
        },
        Command::FtDropIndex { ref index, dd } => match router.drop_search_index(index, dd).await {
            Ok(()) => b"+OK\r\n".to_vec(),
            Err(e) => format!("-ERR {}\r\n", e).into_bytes(),
        },
        other => {
            let mut dummy_out = Vec::new();
            execute_local_command(
                &other,
                &mut router.local_db.borrow_mut(),
                &mut dummy_out,
                router.aof().as_deref(),
            );
            dummy_out
        }
    };
    record_cmd_stats(name, 1, start.elapsed().as_nanos() as u64);
    if out.first() == Some(&b'-') {
        let end = out.iter().position(|&b| b == b'\r').unwrap_or(out.len());
        crate::log_warning!(
            "== CRITICAL == This replica is sending an error to its master: '{}' after processing the command '{}'",
            String::from_utf8_lossy(&out[1..end]),
            name.to_ascii_lowercase(),
        );
    }
}

/// Runs one command per `(shard, command)` pair, the local shard's inline
/// and all remote ones concurrently, and returns the replies in input order.
pub(crate) async fn exec_on_shards(router: &Router, cmds: Vec<(usize, Command)>) -> Vec<Vec<u8>> {
    let mut replies = vec![Vec::new(); cmds.len()];
    let mut remote_idx = Vec::new();
    let mut remote = Vec::new();
    for (i, (shard, cmd)) in cmds.into_iter().enumerate() {
        if shard == router.shard_id {
            replies[i] = exec_on_shard(router, shard, cmd).await;
        } else {
            remote_idx.push(i);
            remote.push((shard, cmd));
        }
    }
    if !remote.is_empty() {
        for (i, reply) in remote_idx
            .into_iter()
            .zip(router.execute_remote_many(remote).await)
        {
            replies[i] = reply;
        }
    }
    replies
}

/// MSETNX for keys owned by several shards. Holding all their tx locks
/// (unless inside EXEC, which already holds them), checks that none of the
/// keys exists, then MSETs each shard's pairs. Like EXEC, it is atomic
/// against transactions and other cross-shard moves, not against plain
/// commands. Returns the command's reply.
pub(crate) async fn msetnx_across_shards(
    router: &Router,
    pairs: &[(Bytes, Bytes)],
    in_tx: bool,
) -> Vec<u8> {
    let mut groups: Vec<(usize, Vec<(Bytes, Bytes)>)> = Vec::new();
    for (k, v) in pairs {
        router.ensure_loaded(k).await;
        let shard = router.target_shard(k);
        match groups.iter_mut().find(|(s, _)| *s == shard) {
            Some((_, group)) => group.push((k.clone(), v.clone())),
            None => groups.push((shard, vec![(k.clone(), v.clone())])),
        }
    }
    let mut shards: Vec<usize> = groups.iter().map(|(s, _)| *s).collect();
    shards.sort_unstable();
    let lock = !in_tx;
    let tx_id = next_tx_id();
    if lock {
        router.acquire_tx_locks(&shards, tx_id).await;
    }
    let xwrite = lock.then(crate::router::XShardWriteGuard::locked);
    let exists = exec_on_shards(
        router,
        groups
            .iter()
            .map(|(s, group)| {
                (
                    *s,
                    Command::Exists(group.iter().map(|(k, _)| k.clone()).collect()),
                )
            })
            .collect(),
    )
    .await;
    let reply = if let Some(err) = exists.iter().find(|r| r.starts_with(b"-")) {
        err.clone()
    } else if exists.iter().any(|r| resp_integer(r) != Some(0)) {
        b":0\r\n".to_vec()
    } else {
        let set = exec_on_shards(
            router,
            groups
                .into_iter()
                .map(|(s, group)| (s, Command::Mset(group)))
                .collect(),
        )
        .await;
        match set.into_iter().find(|r| r.starts_with(b"-")) {
            Some(err) => err,
            None => b":1\r\n".to_vec(),
        }
    };
    drop(xwrite);
    if lock {
        router.release_tx_locks(&shards, tx_id).await;
    }
    reply
}

/// BITOP for keys owned by several shards. Holding their tx locks (unless
/// inside EXEC), GETs the sources, computes the result here and stores it on
/// the destination's shard, deleting the destination for an empty result
/// like Redis. Returns the command's reply.
pub(crate) async fn bitop_across_shards(
    router: &Router,
    op: &str,
    destkey: &Bytes,
    srckeys: &[Bytes],
    in_tx: bool,
) -> Vec<u8> {
    let mut shards = Vec::with_capacity(srckeys.len() + 1);
    for k in std::iter::once(destkey).chain(srckeys) {
        router.ensure_loaded(k).await;
        shards.push(router.target_shard(k));
    }
    shards.sort_unstable();
    shards.dedup();
    let lock = !in_tx;
    let tx_id = next_tx_id();
    if lock {
        router.acquire_tx_locks(&shards, tx_id).await;
    }
    let xwrite = lock.then(crate::router::XShardWriteGuard::locked);
    let reply = async {
        let gets = exec_on_shards(
            router,
            srckeys
                .iter()
                .map(|k| (router.target_shard(k), Command::Get(k.clone())))
                .collect(),
        )
        .await;
        let mut buffers = Vec::with_capacity(gets.len());
        for reply in gets {
            if reply.starts_with(b"-") {
                return reply;
            }
            buffers.push(resp_bulk_payload(&reply).map_or_else(Vec::new, |b| b.to_vec()));
        }
        let result = match crate::table::RudisTable::bitop_compute(&op.to_uppercase(), &buffers) {
            Ok(result) => result,
            Err(err) => {
                let mut out = Vec::new();
                write_resp_err(&mut out, err);
                return out;
            }
        };
        let len = result.len();
        let dst = router.target_shard(destkey);
        let store = if len == 0 {
            Command::Del(smallvec::smallvec![destkey.clone()])
        } else {
            Command::Mset(vec![(destkey.clone(), Bytes::from(result))])
        };
        let stored = exec_on_shard(router, dst, store).await;
        if stored.starts_with(b"-") {
            return stored;
        }
        format!(":{len}\r\n").into_bytes()
    }
    .await;
    drop(xwrite);
    if lock {
        router.release_tx_locks(&shards, tx_id).await;
    }
    reply
}

/// Value of a `:N\r\n` integer reply; 0 for errors or any other reply.
pub(crate) fn resp_integer_or_zero(resp: &[u8]) -> usize {
    resp.strip_prefix(b":")
        .and_then(|r| r.strip_suffix(b"\r\n"))
        .and_then(|n| std::str::from_utf8(n).ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// Runs one command per remote shard concurrently (see
/// `Router::execute_remote_many`) and sums their integer replies.
pub(crate) async fn sum_remote_counts(router: &Router, cmds: Vec<(usize, Command)>) -> usize {
    if cmds.is_empty() {
        return 0;
    }
    router
        .execute_remote_many(cmds)
        .await
        .iter()
        .map(|r| resp_integer_or_zero(r))
        .sum()
}
