//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_blpop(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Blpop { keys, timeout } = cmd else {
        unreachable!()
    };
    blocking_list_pop(
        crate::table::ListDirection::Left,
        keys,
        timeout,
        router,
        client_id,
        client_registry,
        out,
    )
    .await
}

pub(super) async fn exec_brpop(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Brpop { keys, timeout } = cmd else {
        unreachable!()
    };
    blocking_list_pop(
        crate::table::ListDirection::Right,
        keys,
        timeout,
        router,
        client_id,
        client_registry,
        out,
    )
    .await
}

pub(super) async fn exec_lmove(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Lmove {
        ref source,
        ref destination,
        where_from,
        where_to,
        is_rpoplpush,
    } = cmd
    else {
        unreachable!()
    };
    let s_target = router.target_shard(source);
    let d_target = router.target_shard(destination);
    if s_target != d_target {
        if router.cluster_enabled {
            out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
        } else {
            let op = CrossShardElementMove::List {
                from: where_from,
                to: where_to,
                is_rpoplpush,
            };
            out.extend_from_slice(
                &move_element_across_shards(router, source, destination, op, in_tx(client_id))
                    .await,
            );
        }
        return false;
    }
    if s_target == router.shard_id {
        execute_local_command(
            &cmd,
            &mut router.local_db.borrow_mut(),
            out,
            router.aof().as_deref(),
        );
    } else {
        let res = router.execute_remote(s_target, cmd).await;
        out.extend_from_slice(&res);
    }
    false
}

pub(super) async fn exec_blmove(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Blmove {
        ref source,
        ref destination,
        where_from,
        where_to,
        timeout,
        is_rpoplpush,
    } = cmd
    else {
        unreachable!()
    };
    let s_target = router.target_shard(source);
    let d_target = router.target_shard(destination);
    if s_target != d_target {
        if router.cluster_enabled {
            out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
        } else {
            return blmove_across_shards(
                router,
                client_registry,
                client_id,
                source,
                destination,
                where_from,
                where_to,
                timeout,
                is_rpoplpush,
                out,
            )
            .await;
        }
        return false;
    }
    let start_len = out.len();
    if s_target == router.shard_id {
        execute_local_command(
            &Command::Lmove {
                source: source.clone(),
                destination: destination.clone(),
                where_from,
                where_to,
                is_rpoplpush,
            },
            &mut router.local_db.borrow_mut(),
            out,
            router.aof().as_deref(),
        );
    } else {
        let res = router
            .execute_remote(
                s_target,
                Command::Lmove {
                    source: source.clone(),
                    destination: destination.clone(),
                    where_from,
                    where_to,
                    is_rpoplpush,
                },
            )
            .await;
        out.extend_from_slice(&res);
    }

    if &out[start_len..] != b"$-1\r\n" && &out[start_len..] != b"_\r\n" {
        return false;
    }
    if in_tx(client_id) {
        return false;
    }
    out.truncate(start_len);

    let _guard = BlockedClientGuard {
        port: router.port,
        client_id,
    };
    let (tx, rx) = flume::bounded(1);
    {
        let hub_arc = crate::block::get_block_hub_for_port(router.port);
        let mut hub = hub_arc.lock();
        hub.register_blocked_client(client_id, tx.clone());
        let from_type = match where_from {
            crate::table::ListDirection::Left => crate::block::ListPopType::Left,
            crate::table::ListDirection::Right => crate::block::ListPopType::Right,
        };
        let to_type = match where_to {
            crate::table::ListDirection::Left => crate::block::ListPopType::Left,
            crate::table::ListDirection::Right => crate::block::ListPopType::Right,
        };
        hub.register_move_waiter(
            client_id,
            source.clone(),
            from_type,
            to_type,
            destination.clone(),
            is_rpoplpush,
            tx,
        );
    }
    recheck_blocking_keys(router, std::iter::once(source));

    let raw_fd = client_registry.borrow().get(&client_id).map(|c| c.raw_fd);
    let (recv_res, client_disconnected) = wait_for_blocked_result(&rx, timeout, raw_fd).await;
    CURRENT_CLIENT_ID.set(client_id);
    EXECUTING_CLIENT_ID.set(client_id);
    if client_disconnected {
        return true;
    }

    match recv_res {
        Some(crate::block::BlockedListResult::Popped(_, mut vals)) => {
            // The block hub logged and replicated the move on the
            // key's shard.
            if let Some(val) = vals.pop() {
                write_resp_bulk(out, &val);
                notify_key_invalidation(router.port, source.as_ref(), client_id);
                if source != destination {
                    notify_key_invalidation(router.port, destination.as_ref(), client_id);
                }
            } else {
                write_resp_null(out);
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
            out.extend_from_slice(b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n");
        }
        Some(crate::block::BlockedListResult::Unblocked(
            crate::block::ClientUnblockType::Moved(slot),
        )) => {
            blocked_moved_reply(router, slot, out);
        }
        _ => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) async fn exec_lmpop(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Lmpop {
        keys,
        where_from,
        count,
    } = cmd
    else {
        unreachable!()
    };
    let popped = match lmpop_first_nonempty(router, &keys, where_from, count, out).await {
        Ok(p) => p,
        Err(()) => return false,
    };
    if let Some((k, vals)) = popped {
        write_key_and_values(out, &k, &vals);
    } else {
        write_resp_null_array(out);
    }
    false
}

pub(super) async fn exec_blmpop(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Blmpop {
        timeout,
        keys,
        where_from,
        count,
    } = cmd
    else {
        unreachable!()
    };
    let popped = match lmpop_first_nonempty(router, &keys, where_from, count, out).await {
        Ok(p) => p,
        Err(()) => return false,
    };
    if let Some((k, vals)) = popped {
        write_key_and_values(out, &k, &vals);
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
    let pop_type = match where_from {
        crate::table::ListDirection::Left => crate::block::ListPopType::Left,
        crate::table::ListDirection::Right => crate::block::ListPopType::Right,
    };
    {
        let hub_arc = crate::block::get_block_hub_for_port(router.port);
        let mut hub = hub_arc.lock();
        hub.register_blocked_client(client_id, tx.clone());
        for k in &keys {
            hub.register_list_waiter(client_id, k.clone(), pop_type, count, tx.clone());
        }
    }
    recheck_blocking_keys(router, keys.iter());

    let raw_fd = client_registry.borrow().get(&client_id).map(|c| c.raw_fd);
    let (recv_res, client_disconnected) = wait_for_blocked_result(&rx, timeout, raw_fd).await;
    if client_disconnected {
        return true;
    }

    match recv_res {
        Some(crate::block::BlockedListResult::Popped(k, vals)) => {
            // The block hub logged and replicated the pop on the
            // key's shard.
            out.extend_from_slice(b"*2\r\n$");
            out.extend_from_slice(k.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            out.extend_from_slice(&k);
            out.extend_from_slice(b"\r\n*");
            out.extend_from_slice(vals.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            for v in &vals {
                out.extend_from_slice(b"$");
                out.extend_from_slice(v.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(v);
                out.extend_from_slice(b"\r\n");
            }
        }
        Some(crate::block::BlockedListResult::Unblocked(
            crate::block::ClientUnblockType::NoPerm,
        )) => {
            out.extend_from_slice(BLOCKED_NOPERM_REPLY);
        }
        Some(crate::block::BlockedListResult::Unblocked(
            crate::block::ClientUnblockType::Error,
        )) => {
            out.extend_from_slice(b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n");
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
