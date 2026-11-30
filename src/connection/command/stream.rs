//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_xread(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    let (Command::Xread {
        ref keys,
        ref ids,
        block_ms,
        ..
    }
    | Command::Xreadgroup {
        ref keys,
        ref ids,
        block_ms,
        ..
    }) = cmd
    else {
        unreachable!()
    };
    if keys.is_empty() {
        write_resp_null(out);
        return false;
    }
    let first_target = router.target_shard(&keys[0]);
    let all_same = keys[1..]
        .iter()
        .all(|k| router.target_shard(k) == first_target);
    if all_same {
        let start_len = out.len();
        if first_target == router.shard_id {
            execute_local_command(
                &cmd,
                &mut router.local_db.borrow_mut(),
                out,
                router.aof().as_deref(),
            );
        } else {
            let res = router.execute_remote(first_target, cmd.clone()).await;
            out.extend_from_slice(&res);
        }

        let can_block = match &cmd {
            Command::Xread { .. } => true,
            Command::Xreadgroup { ids, .. } => ids.iter().all(|id| id == ">"),
            _ => false,
        };
        let produced_empty = &out[start_len..] == b"$-1\r\n"
            || &out[start_len..] == b"_\r\n"
            || &out[start_len..] == b"*0\r\n";
        if let Some(wait_ms) = block_ms
            && produced_empty
            && can_block
            && !in_tx(client_id)
        {
            out.truncate(start_len);
            let _guard = BlockedClientGuard {
                port: router.port,
                client_id,
            };
            let resolved_ids = resolve_stream_last_ids(router, keys, ids).await;
            let (tx, rx) = flume::bounded(1);

            let mut unblocked_cmd = cmd.clone();
            match &mut unblocked_cmd {
                Command::Xread {
                    block_ms: b,
                    ids: cmd_ids,
                    ..
                }
                | Command::Xreadgroup {
                    block_ms: b,
                    ids: cmd_ids,
                    ..
                } => {
                    *b = None;
                    *cmd_ids = resolved_ids;
                }
                _ => {}
            }

            {
                let hub_arc = crate::block::get_block_hub_for_port(router.port);
                let mut hub = hub_arc.lock();
                for k in keys {
                    hub.register_stream_waiter(
                        client_id,
                        k.clone(),
                        unblocked_cmd.clone(),
                        CURRENT_CLIENT_RESP3.get(),
                        false,
                        tx.clone(),
                    );
                }
            }
            recheck_blocking_keys(router, keys.iter());

            let raw_fd = client_registry.borrow().get(&client_id).map(|c| c.raw_fd);
            if let Command::Xreadgroup {
                claim: Some(min_idle),
                ref group,
                ..
            } = cmd
            {
                let deadline = if wait_ms > 0 {
                    Some(std::time::Instant::now() + std::time::Duration::from_millis(wait_ms))
                } else {
                    None
                };
                loop {
                    let remaining_ms = match deadline {
                        Some(dl) => remaining_wait_ms(dl, std::time::Instant::now()),
                        None => 0,
                    };
                    if deadline.is_some() && remaining_ms == 0 {
                        write_resp_null(out);
                        return false;
                    }
                    let mut earliest_pel_wait: Option<u64> = None;
                    if first_target == router.shard_id {
                        let mut db = router.local_db.borrow_mut();
                        for k in keys {
                            if let Some(w) = db.earliest_claim_wait_ms(k, group, *min_idle) {
                                earliest_pel_wait = Some(earliest_pel_wait.map_or(w, |m| m.min(w)));
                            }
                        }
                    }
                    let target_wait = earliest_pel_wait.map_or(50, |w| w.clamp(1, 50));
                    let wait_timeout_ms = if deadline.is_some() {
                        remaining_ms.min(target_wait)
                    } else {
                        target_wait
                    };

                    let (wait_res, client_disconnected) =
                        wait_for_stream_result(&rx, wait_timeout_ms, raw_fd).await;
                    if client_disconnected {
                        return true;
                    }
                    match wait_res {
                        Some(crate::block::BlockedStreamResult::Data(data)) => {
                            out.extend_from_slice(&data);
                            return false;
                        }
                        Some(crate::block::BlockedStreamResult::Error(err)) => {
                            out.extend_from_slice(&err);
                            return false;
                        }
                        Some(crate::block::BlockedStreamResult::Unblocked(unblock_type)) => {
                            match unblock_type {
                                crate::block::ClientUnblockType::Timeout => write_resp_null(out),
                                crate::block::ClientUnblockType::NoPerm => {
                                    out.extend_from_slice(BLOCKED_NOPERM_REPLY)
                                }
                                crate::block::ClientUnblockType::Error => out.extend_from_slice(
                                    b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n",
                                ),
                                crate::block::ClientUnblockType::Moved(slot) => {
                                    blocked_moved_reply(router, slot, out)
                                }
                                crate::block::ClientUnblockType::WrongType => {
                                    out.extend_from_slice(errors::WRONGTYPE_REPLY)
                                }
                            }
                            return false;
                        }
                        _ => {
                            let read_start = out.len();
                            if first_target == router.shard_id {
                                execute_local_command(
                                    &unblocked_cmd,
                                    &mut router.local_db.borrow_mut(),
                                    out,
                                    router.aof().as_deref(),
                                );
                            } else {
                                let res = router
                                    .execute_remote(first_target, unblocked_cmd.clone())
                                    .await;
                                out.extend_from_slice(&res);
                            }
                            let unblocked_produced_empty = &out[read_start..] == b"$-1\r\n"
                                || &out[read_start..] == b"_\r\n"
                                || &out[read_start..] == b"*0\r\n";
                            if !unblocked_produced_empty {
                                return false;
                            }
                            out.truncate(read_start);
                        }
                    }
                }
            } else {
                let (wait_res, client_disconnected) =
                    wait_for_stream_result(&rx, wait_ms, raw_fd).await;
                if client_disconnected {
                    return true;
                }
                match wait_res {
                    Some(crate::block::BlockedStreamResult::Data(data)) => {
                        out.extend_from_slice(&data);
                        return false;
                    }
                    Some(crate::block::BlockedStreamResult::Error(err)) => {
                        out.extend_from_slice(&err);
                        return false;
                    }
                    Some(crate::block::BlockedStreamResult::Unblocked(unblock_type)) => {
                        match unblock_type {
                            crate::block::ClientUnblockType::Timeout => write_resp_null(out),
                            crate::block::ClientUnblockType::NoPerm => {
                                out.extend_from_slice(BLOCKED_NOPERM_REPLY)
                            }
                            crate::block::ClientUnblockType::Error => out.extend_from_slice(
                                b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n",
                            ),
                            crate::block::ClientUnblockType::Moved(slot) => {
                                blocked_moved_reply(router, slot, out)
                            }
                            crate::block::ClientUnblockType::WrongType => {
                                out.extend_from_slice(errors::WRONGTYPE_REPLY)
                            }
                        }
                        return false;
                    }
                    _ => {
                        write_resp_null(out);
                        return false;
                    }
                }
            }
        }
        return false;
    }

    if router.cluster_enabled
        && keys[1..]
            .iter()
            .any(|k| crate::router::key_slot(k) != crate::router::key_slot(&keys[0]))
    {
        out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
        return false;
    }

    // Cross-shard multi-stream execution
    match query_cross_shard_streams(router, &cmd).await {
        Ok(stream_blocks) => {
            if !stream_blocks.is_empty() {
                write_resp_array_header(out, stream_blocks.len());
                for b in stream_blocks {
                    out.extend_from_slice(&b);
                }
            } else if let Some(wait_ms) = block_ms
                && (match &cmd {
                    Command::Xread { .. } => true,
                    Command::Xreadgroup { ids, .. } => ids.iter().all(|id| id == ">"),
                    _ => false,
                })
                && !in_tx(client_id)
            {
                let _guard = BlockedClientGuard {
                    port: router.port,
                    client_id,
                };
                let resolved_ids = resolve_stream_last_ids(router, keys, ids).await;
                let (tx, rx) = flume::bounded(1);
                let start_wait = std::time::Instant::now();
                let deadline = if wait_ms > 0 {
                    Some(start_wait + std::time::Duration::from_millis(wait_ms))
                } else {
                    None
                };

                let mut unblocked_cmd = cmd.clone();
                match &mut unblocked_cmd {
                    Command::Xread {
                        block_ms: b,
                        ids: cmd_ids,
                        ..
                    }
                    | Command::Xreadgroup {
                        block_ms: b,
                        ids: cmd_ids,
                        ..
                    } => {
                        *b = None;
                        *cmd_ids = resolved_ids;
                    }
                    _ => {}
                }

                loop {
                    {
                        let hub_arc = crate::block::get_block_hub_for_port(router.port);
                        let mut hub = hub_arc.lock();
                        for k in keys {
                            hub.register_stream_waiter(
                                client_id,
                                k.clone(),
                                unblocked_cmd.clone(),
                                CURRENT_CLIENT_RESP3.get(),
                                true,
                                tx.clone(),
                            );
                        }
                    }
                    recheck_blocking_keys(router, keys.iter());

                    let remaining_ms = match deadline {
                        Some(dl) => remaining_wait_ms(dl, std::time::Instant::now()),
                        None => 0,
                    };

                    if deadline.is_some() && remaining_ms == 0 {
                        write_resp_null(out);
                        return false;
                    }

                    let raw_fd = client_registry.borrow().get(&client_id).map(|c| c.raw_fd);
                    let (wait_res, client_disconnected) =
                        wait_for_stream_result(&rx, remaining_ms, raw_fd).await;
                    if client_disconnected {
                        return true;
                    }
                    match wait_res {
                        Some(crate::block::BlockedStreamResult::Data(data)) => {
                            out.extend_from_slice(&data);
                            return false;
                        }
                        Some(crate::block::BlockedStreamResult::Error(err)) => {
                            out.extend_from_slice(&err);
                            return false;
                        }
                        Some(crate::block::BlockedStreamResult::Unblocked(unblock_type)) => {
                            match unblock_type {
                                crate::block::ClientUnblockType::Timeout => write_resp_null(out),
                                crate::block::ClientUnblockType::NoPerm => {
                                    out.extend_from_slice(BLOCKED_NOPERM_REPLY)
                                }
                                crate::block::ClientUnblockType::Error => out.extend_from_slice(
                                    b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n",
                                ),
                                crate::block::ClientUnblockType::Moved(slot) => {
                                    blocked_moved_reply(router, slot, out)
                                }
                                crate::block::ClientUnblockType::WrongType => {
                                    out.extend_from_slice(errors::WRONGTYPE_REPLY)
                                }
                            }
                            return false;
                        }
                        Some(crate::block::BlockedStreamResult::CrossShard) => {
                            match query_cross_shard_streams(router, &unblocked_cmd).await {
                                Ok(unblocked_blocks) if !unblocked_blocks.is_empty() => {
                                    write_resp_array_header(out, unblocked_blocks.len());
                                    for b in unblocked_blocks {
                                        out.extend_from_slice(&b);
                                    }
                                    return false;
                                }
                                _ => {}
                            }
                        }
                        None => {
                            write_resp_null(out);
                            return false;
                        }
                    }
                }
            } else {
                write_resp_null(out);
            }
        }
        Err(err) => {
            out.extend_from_slice(&err);
        }
    }
    false
}

pub(super) async fn exec_xinfo(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::Xinfo(crate::resp::XinfoSubcommand::Help) = cmd else {
        unreachable!()
    };
    let help_items = [
        "CONSUMERS <key> <group> -- Show consumers of <group>.",
        "GROUPS <key> -- Show consumer groups of <key>.",
        "STREAM <key> -- Show information about stream <key>.",
        "HELP -- Print this help.",
    ];
    write_resp_array_header(out, help_items.len());
    for item in help_items {
        write_resp_status(out, item);
    }
    false
}

pub(super) async fn exec_xgroup_help(out: &mut Vec<u8>) -> bool {
    let help_items = [
        "CREATE <key> <groupname> <id|$> [option]",
        "    Create a new consumer group. Options are:",
        "    * MKSTREAM",
        "      Create the empty stream if it does not exist.",
        "    * ENTRIESREAD entries_read",
        "      Set the group's entries_read counter (internal use).",
        "CREATECONSUMER <key> <groupname> <consumer>",
        "    Create a new consumer in the specified group.",
        "DELCONSUMER <key> <groupname> <consumer>",
        "    Remove the specified consumer.",
        "DESTROY <key> <groupname>",
        "    Destroy the specified consumer group.",
        "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
        "    Set the group last delivered ID to <id|$>.",
        "HELP",
        "    Print this help.",
    ];
    write_resp_array_header(out, help_items.len());
    for item in help_items {
        write_resp_status(out, item);
    }
    false
}
