//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_persist(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Persist(key) = cmd else {
        unreachable!()
    };
    let res = router.persist(key.clone()).await;
    if res {
        if HAS_WATCHED_KEYS.load(atomic::Ordering::Relaxed) {
            touch_watched_key(router.port, key.as_ref());
        }
        if HAS_TRACKING_CLIENTS.load(atomic::Ordering::Relaxed) {
            notify_key_invalidation(router.port, key.as_ref(), client_id);
        }
        notify_keyspace_event_sync(router, NOTIFY_GENERIC, "persist", key.as_ref());
        out.extend_from_slice(b":1\r\n");
    } else {
        out.extend_from_slice(b":0\r\n");
    }
    false
}

pub(super) async fn exec_trimslots(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Trimslots(ranges) = cmd else {
        unreachable!()
    };
    let cluster = crate::cluster::get_cluster_hub(router.base_port);
    match ranges
        .iter()
        .flat_map(|&(s, e)| s..=e)
        .find(|&s| cluster.owns_slot(s))
    {
        // As Redis: only slots this node doesn't serve are trimmed.
        Some(slot) => out.extend_from_slice(
            format!("-ERR the slot {slot} is served by this node\r\n").as_bytes(),
        ),
        None => {
            crate::asm::trim_slots(router, &ranges);
            out.extend_from_slice(b"+OK\r\n");
        }
    }
    false
}

pub(super) async fn exec_increx(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Increx {
        ref key,
        increment,
        lbound,
        ubound,
        saturate,
        expire,
        enx,
    } = cmd
    else {
        unreachable!()
    };
    let target = target_shard(key, router.num_shards);
    if target == router.shard_id {
        let mut db = router.local_db.borrow_mut();
        match db.increx(
            key.clone(),
            increment,
            lbound,
            ubound,
            saturate,
            expire,
            enx,
        ) {
            Ok(out_res) => {
                let rep_cmd = out_res.rep_cmd.clone();
                let events = out_res.events.clone();
                let is_float = out_res.is_float;
                let val_float = out_res.val_float;
                let delta_float = out_res.delta_float;
                let val_int = out_res.val_int;
                let delta_int = out_res.delta_int;
                drop(db);

                if let Some(rep) = rep_cmd {
                    if HAS_WATCHED_KEYS.load(atomic::Ordering::Relaxed) {
                        for_each_cmd_key(&rep, |k| {
                            touch_watched_key(router.port, k);
                        });
                    }
                    let need_aof = router.aof().is_some();
                    let need_rep = crate::replication::has_connected_replicas(router.base_port);
                    if (need_aof || need_rep)
                        && let Some(bytes) = crate::aof::command_to_resp(&rep)
                    {
                        if let Some(aof_writer) = router.aof().as_deref() {
                            aof_writer.borrow_mut().append(&bytes);
                        }
                        if need_rep {
                            crate::replication::propagate_shard_bytes(
                                router.base_port,
                                router.shard_id,
                                &bytes,
                            );
                        }
                    }
                }

                for ev in events {
                    let ev_type = match ev {
                        "incrby" | "incrbyfloat" => NOTIFY_STRING,
                        _ => NOTIFY_GENERIC,
                    };
                    notify_keyspace_event_sync(router, ev_type, ev, key);
                }

                out.extend_from_slice(b"*2\r\n");
                if is_float {
                    let s_val = val_float.to_string();
                    write_resp_bulk(out, s_val.as_bytes());
                    let s_delta = delta_float.to_string();
                    write_resp_bulk(out, s_delta.as_bytes());
                } else {
                    let s_val = val_int.to_string();
                    out.extend_from_slice(format!(":{}\r\n", s_val).as_bytes());
                    let s_delta = delta_int.to_string();
                    out.extend_from_slice(format!(":{}\r\n", s_delta).as_bytes());
                }
            }
            Err(err) => {
                if err.starts_with("ERR") || err.starts_with("WRONGTYPE") {
                    out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
                } else {
                    write_resp_err(out, err);
                }
            }
        }
    } else {
        let res = router.execute_remote(target, cmd).await;
        out.extend_from_slice(&res);
    }
    false
}

pub(super) async fn exec_sort(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Sort {
        ref key,
        desc,
        alpha,
        ref store,
        limit,
        ref by,
        ref get,
        readonly: _,
    } = cmd
    else {
        unreachable!()
    };
    // 1. Cluster checks
    if router.cluster_enabled {
        let key_slot = crate::router::key_slot(key);
        if let Some(dest) = store
            && key_slot != crate::router::key_slot(dest)
        {
            out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
            return false;
        }
        if let Some(by_pat) = by
            && by_pat.contains(&b'*')
        {
            let by_slot = crate::router::pattern_hash_slot(by_pat);
            if by_slot != Some(key_slot) {
                out.extend_from_slice(
                        b"-ERR BY option of SORT denied in Cluster mode when keys formed by the pattern may be in different slots.\r\n",
                    );
                return false;
            }
        }
        for get_pat in get {
            if get_pat.as_ref() != b"#" && get_pat.contains(&b'*') {
                let get_slot = crate::router::pattern_hash_slot(get_pat);
                if get_slot != Some(key_slot) {
                    out.extend_from_slice(
                        b"-ERR GET option of SORT denied in Cluster mode when keys formed by the pattern may be in different slots.\r\n",
                    );
                    return false;
                }
            }
        }
    }

    // 2. Fetch collection elements
    record_client_read(router.port, client_id, key.as_ref());
    if let Some(dest) = store {
        notify_key_invalidation(router.port, dest.as_ref(), client_id);
    }
    let (key_type, mut items) = match router.get_collection_for_sort(key).await {
        Ok(res) => res,
        Err(err) => {
            write_resp_err(out, err);
            return false;
        }
    };

    // 3. Determine sorting mode
    let mut by_pattern = by.clone();
    let mut sort_alpha = alpha;
    let mut dontsort = match &by_pattern {
        Some(p) => !p.contains(&b'*'),
        None => false,
    };

    if dontsort && key_type == "set" {
        dontsort = false;
        sort_alpha = true;
        by_pattern = None;
    }

    // 4. Perform sorting if not dontsort
    if !dontsort {
        let mut sort_items = Vec::with_capacity(items.len());
        let mut int_conversion_error = false;

        for item in items {
            let by_val: Option<Bytes> = if let Some(ref pat) = by_pattern {
                let (lookup_key, field_opt) = pattern_subst_and_field(pat, &item);
                if let Some(field) = field_opt {
                    router.hget(lookup_key, field).await
                } else {
                    router.get(lookup_key).await
                }
            } else {
                Some(item.clone())
            };

            if sort_alpha {
                sort_items.push((0.0f64, by_val, item));
            } else {
                let score = match by_val {
                    Some(ref s_bytes) => {
                        match std::str::from_utf8(s_bytes.as_ref())
                            .ok()
                            .and_then(|s| s.parse::<f64>().ok())
                        {
                            Some(val) if !val.is_nan() => val,
                            _ => {
                                int_conversion_error = true;
                                0.0
                            }
                        }
                    }
                    None => 0.0,
                };
                sort_items.push((score, None, item));
            }
        }

        if int_conversion_error {
            write_resp_err(out, "One or more scores can't be converted into double");
            return false;
        }

        if sort_alpha {
            sort_items.sort_by(|a, b| {
                let cmp = match (&a.1, &b.1) {
                    (Some(v1), Some(v2)) => v1.cmp(v2),
                    (None, Some(_)) => std::cmp::Ordering::Less,
                    (Some(_), None) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                };
                let cmp = if cmp == std::cmp::Ordering::Equal {
                    a.2.cmp(&b.2)
                } else {
                    cmp
                };
                if desc { cmp.reverse() } else { cmp }
            });
        } else {
            sort_items.sort_by(|a, b| {
                let cmp = a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal);
                let cmp = if cmp == std::cmp::Ordering::Equal {
                    a.2.cmp(&b.2)
                } else {
                    cmp
                };
                if desc { cmp.reverse() } else { cmp }
            });
        }

        items = sort_items.into_iter().map(|(_, _, item)| item).collect();
    } else if desc {
        items.reverse();
    }

    // 5. Apply LIMIT
    let (start, count) = match limit {
        Some((offset, count)) => {
            let start = offset.max(0) as usize;
            let count = if count < 0 {
                items.len()
            } else {
                count as usize
            };
            (start, count)
        }
        None => (0, items.len()),
    };

    let sliced_items: Vec<Bytes> = if start >= items.len() {
        Vec::new()
    } else {
        items.into_iter().skip(start).take(count).collect()
    };

    // 6. Perform GET operations
    let mut results: Vec<Option<Bytes>> = Vec::new();
    if get.is_empty() {
        for item in sliced_items {
            results.push(Some(item));
        }
    } else {
        for item in sliced_items {
            for get_pat in get {
                if get_pat.as_ref() == b"#" {
                    results.push(Some(item.clone()));
                } else {
                    let (lookup_key, field_opt) = pattern_subst_and_field(get_pat, &item);
                    let val = if let Some(field) = field_opt {
                        router.hget(lookup_key, field).await
                    } else {
                        router.get(lookup_key).await
                    };
                    results.push(val);
                }
            }
        }
    }

    // 7. STORE or deliver to client
    if let Some(dest) = store {
        let prev_kind = fetch_key_type(router, dest).await;
        if results.is_empty() {
            router.del(dest.clone()).await;
            if prev_kind != "none" {
                notify_keyspace_event_sync(router, NOTIFY_GENERIC, "del", dest.as_ref());
            }
            out.extend_from_slice(b":0\r\n");
        } else {
            let count = results.len();
            let list_items: Vec<Bytes> = results
                .into_iter()
                .map(|opt| opt.unwrap_or_else(|| Bytes::from_static(b"")))
                .collect();
            router.del(dest.clone()).await;
            router.rpush(dest.clone(), list_items).await;
            notify_set_key_events(router, &prev_kind, "list", dest.as_ref());
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
    } else {
        write_resp_array_header(out, results.len());
        for res in results {
            match res {
                Some(b) => write_resp_bulk(out, &b),
                None => write_resp_null(out),
            }
        }
    }
    false
}

pub(super) async fn exec_lmovem(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Lmovem {
        ref source,
        ref destination,
        where_from,
        where_to,
        ..
    } = cmd
    else {
        unreachable!()
    };
    let s_target = router.target_shard(source);
    let d_target = router.target_shard(destination);
    if s_target != d_target {
        out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
        return false;
    }
    let start_len = out.len();
    if s_target == router.shard_id {
        execute_local_command(
            &cmd,
            &mut router.local_db.borrow_mut(),
            out,
            router.aof().as_deref(),
        );
    } else {
        let res = router.execute_remote(s_target, cmd.clone()).await;
        out.extend_from_slice(&res);
    }
    let reply = &out[start_len..];
    if !reply.starts_with(b"-") && !reply.starts_with(b"*-1") && !reply.starts_with(b"_\r\n") {
        let samekey = source == destination;
        let push_event = if where_to == crate::table::ListDirection::Left {
            "lpush"
        } else {
            "rpush"
        };
        let pop_event = if where_from == crate::table::ListDirection::Left {
            "lpop"
        } else {
            "rpop"
        };
        notify_keyspace_event_sync(router, NOTIFY_LIST, push_event, destination.as_ref());
        notify_keyspace_event_sync(router, NOTIFY_LIST, pop_event, source.as_ref());
        let source_exists = if s_target == router.shard_id {
            router.local_db.borrow_mut().exists(source.as_ref())
        } else {
            router.exists(source.clone()).await
        };
        if !samekey && !source_exists {
            notify_keyspace_event_sync(router, NOTIFY_GENERIC, "del", source.as_ref());
        }
    }
    false
}

pub(super) async fn exec_blmovem(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Blmovem {
        ref source,
        ref destination,
        where_from,
        where_to,
        timeout,
        mode,
        count,
        ordering,
    } = cmd
    else {
        unreachable!()
    };
    let s_target = router.target_shard(source);
    let d_target = router.target_shard(destination);
    if s_target != d_target {
        out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
        return false;
    }
    let start_len = out.len();
    let non_blocking_cmd = Command::Lmovem {
        source: source.clone(),
        destination: destination.clone(),
        where_from,
        where_to,
        mode,
        count,
        ordering,
        raw_tokens: None,
    };
    if s_target == router.shard_id {
        execute_local_command(
            &non_blocking_cmd,
            &mut router.local_db.borrow_mut(),
            out,
            router.aof().as_deref(),
        );
    } else {
        let res = router.execute_remote(s_target, non_blocking_cmd).await;
        out.extend_from_slice(&res);
    }

    let reply = &out[start_len..];
    if !reply.starts_with(b"*-1") && !reply.starts_with(b"_\r\n") {
        if !reply.starts_with(b"-") {
            let samekey = source == destination;
            let push_event = if where_to == crate::table::ListDirection::Left {
                "lpush"
            } else {
                "rpush"
            };
            let pop_event = if where_from == crate::table::ListDirection::Left {
                "lpop"
            } else {
                "rpop"
            };
            notify_keyspace_event_sync(router, NOTIFY_LIST, push_event, destination.as_ref());
            notify_keyspace_event_sync(router, NOTIFY_LIST, pop_event, source.as_ref());
            let source_exists = if s_target == router.shard_id {
                router.local_db.borrow_mut().exists(source.as_ref())
            } else {
                router.exists(source.clone()).await
            };
            if !samekey && !source_exists {
                notify_keyspace_event_sync(router, NOTIFY_GENERIC, "del", source.as_ref());
            }
        }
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
        hub.register_movem_waiter(
            client_id,
            source.clone(),
            from_type,
            to_type,
            destination.clone(),
            mode,
            count,
            ordering,
            tx,
        );
    }
    recheck_blocking_keys(router, std::iter::once(source));

    let raw_fd = client_registry.borrow().get(&client_id).map(|c| c.raw_fd);
    let (recv_res, client_disconnected) = wait_for_blocked_result(&rx, timeout, raw_fd).await;
    if client_disconnected {
        return true;
    }

    match recv_res {
        Some(crate::block::BlockedListResult::Popped(_, vals)) => {
            // The block hub logged and replicated the move on the
            // key's shard.
            let samekey = source == destination;
            let push_event = if where_to == crate::table::ListDirection::Left {
                "lpush"
            } else {
                "rpush"
            };
            let pop_event = if where_from == crate::table::ListDirection::Left {
                "lpop"
            } else {
                "rpop"
            };
            notify_keyspace_event_sync(router, NOTIFY_LIST, push_event, destination.as_ref());
            notify_keyspace_event_sync(router, NOTIFY_LIST, pop_event, source.as_ref());
            let source_exists = if s_target == router.shard_id {
                router.local_db.borrow_mut().exists(source.as_ref())
            } else {
                router.exists(source.clone()).await
            };
            if !samekey && !source_exists {
                notify_keyspace_event_sync(router, NOTIFY_GENERIC, "del", source.as_ref());
            }
            write_resp_array_header(out, vals.len());
            for v in &vals {
                write_resp_bulk(out, v);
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
            write_resp_null_array(out);
        }
    }
    false
}

pub(super) async fn exec_move(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Move { ref key, .. } = cmd else {
        unreachable!()
    };
    let is_cluster = router.cluster_enabled
        || crate::cluster::get_cluster_hub(router.base_port)
            .cluster_enabled
            .load(atomic::Ordering::Relaxed);
    if is_cluster {
        out.extend_from_slice(b"-ERR MOVE is not allowed in cluster mode\r\n");
        return false;
    }
    let target = router.target_shard(key);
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
    false
}

pub(super) async fn exec_touch(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Touch(keys) = cmd else {
        unreachable!()
    };
    let (local, remote) = router.group_keys_by_shard(&keys);
    let mut count = if local.is_empty() {
        0
    } else {
        router.local_db.borrow_mut().touch(&local)
    };
    let remote = remote
        .into_iter()
        .map(|(shard, ks)| (shard, Command::Touch(smallvec::SmallVec::from_vec(ks))))
        .collect();
    count += sum_remote_counts(router, remote).await;
    out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
    false
}

pub(super) async fn exec_rename(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Rename {
        ref key,
        ref newkey,
        nx,
    } = cmd
    else {
        unreachable!()
    };
    let target_src = router.target_shard(key);
    let target_dst = router.target_shard(newkey);
    if target_src != target_dst {
        if router.cluster_enabled {
            out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
        } else {
            let mode = if nx {
                CrossShardMove::RenameNx
            } else {
                CrossShardMove::Rename
            };
            out.extend_from_slice(
                &move_key_across_shards(
                    router,
                    key,
                    newkey,
                    CURRENT_DB.get(),
                    mode,
                    in_tx(client_id),
                )
                .await,
            );
        }
        return false;
    }
    if target_src == router.shard_id {
        execute_local_command(
            &cmd,
            &mut router.local_db.borrow_mut(),
            out,
            router.aof().as_deref(),
        );
    } else {
        let res = router.execute_remote(target_src, cmd).await;
        out.extend_from_slice(&res);
    }
    false
}

pub(super) async fn exec_copy(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Copy {
        ref source,
        ref destination,
        destination_db,
        replace,
    } = cmd
    else {
        unreachable!()
    };
    let is_cluster = router.cluster_enabled
        || crate::cluster::get_cluster_hub(router.base_port)
            .cluster_enabled
            .load(atomic::Ordering::Relaxed);
    if is_cluster && (CURRENT_DB.get() != 0 || destination_db.is_some_and(|d| d != 0)) {
        out.extend_from_slice(
            b"-ERR Copying to another database is not allowed in cluster mode\r\n",
        );
        return false;
    }
    if let Some(d) = destination_db
        && d as usize >= crate::config::databases_count()
    {
        out.extend_from_slice(errors::DB_INDEX_OUT_OF_RANGE_REPLY);
        return false;
    }
    let target_src = router.target_shard(source);
    let target_dst = router.target_shard(destination);
    if target_src != target_dst {
        if router.cluster_enabled {
            out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
        } else {
            let dst_db = destination_db
                .map(|d| d as usize)
                .unwrap_or_else(|| CURRENT_DB.get());
            let mode = if replace {
                CrossShardMove::CopyReplace
            } else {
                CrossShardMove::Copy
            };
            out.extend_from_slice(
                &move_key_across_shards(
                    router,
                    source,
                    destination,
                    dst_db,
                    mode,
                    in_tx(client_id),
                )
                .await,
            );
        }
        return false;
    }
    if target_src == router.shard_id {
        execute_local_command(
            &cmd,
            &mut router.local_db.borrow_mut(),
            out,
            router.aof().as_deref(),
        );
    } else {
        let res = router.execute_remote(target_src, cmd).await;
        out.extend_from_slice(&res);
    }
    false
}

pub(super) async fn exec_keys(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Keys(pattern) = cmd else {
        unreachable!()
    };
    let keys = router.keys(&pattern).await;
    write_resp_array_header(out, keys.len());
    for k in keys {
        out.extend_from_slice(format!("${}\r\n", k.len()).as_bytes());
        out.extend_from_slice(&k);
        out.extend_from_slice(b"\r\n");
    }
    false
}

pub(super) async fn exec_scan(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Scan {
        cursor,
        pattern,
        count,
        key_type,
    } = cmd
    else {
        unreachable!()
    };
    let cnt = count.unwrap_or(10);
    let (next_cursor, keys) = router
        .scan(cursor, pattern.as_deref(), cnt, key_type.as_deref())
        .await;
    let cursor_str = next_cursor.to_string();
    out.extend_from_slice(b"*2\r\n$");
    out.extend_from_slice(cursor_str.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(cursor_str.as_bytes());
    out.extend_from_slice(b"\r\n*");
    out.extend_from_slice(keys.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    for k in keys {
        out.extend_from_slice(format!("${}\r\n", k.len()).as_bytes());
        out.extend_from_slice(&k);
        out.extend_from_slice(b"\r\n");
    }
    false
}

pub(super) async fn exec_randomkey(router: &Router, out: &mut Vec<u8>) -> bool {
    match router.random_key().await {
        Some(k) => {
            out.extend_from_slice(format!("${}\r\n", k.len()).as_bytes());
            out.extend_from_slice(&k);
            out.extend_from_slice(b"\r\n");
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) async fn exec_wait(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Wait {
        numreplicas,
        timeout,
    } = cmd
    else {
        unreachable!()
    };
    // Writes pipelined before WAIT may still be held by a shard.
    crate::replication::wait_streams_flushed(router.base_port, router.num_shards).await;
    match crate::replication::wait_replicas_for(client_id, router.base_port, numreplicas, timeout)
        .await
    {
        Ok(count) => write_resp_integer(out, count as i64),
        Err(crate::replication::WaitError::Demoted) => {
            out.extend_from_slice(crate::replication::DEMOTED_UNBLOCK_REPLY);
            return true;
        }
        Err(_) => out.extend_from_slice(b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n"),
    }
    false
}

pub(super) async fn exec_wait_aof(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::WaitAof {
        numlocal,
        numreplicas,
        timeout,
    } = cmd
    else {
        unreachable!()
    };
    if crate::replication::cached_hub(router.base_port).is_slave() {
        out.extend_from_slice(b"-ERR WAITAOF cannot be used with replica instances. Please also note that writes to replicas are just local and are not propagated.\r\n");
        return false;
    }
    if numlocal > 0 && router.aof().is_none() {
        out.extend_from_slice(
            b"-ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.\r\n",
        );
        return false;
    }
    // The local copy counts once the AOF bytes appended so far are
    // fsynced (at once under appendfsync always, by the next
    // everysec fsync, or never under appendfsync no).
    let local = router
        .aof()
        .is_some()
        .then(|| crate::replication::LocalAofTarget::now(router.base_port, router.num_shards));
    crate::replication::wait_streams_flushed(router.base_port, router.num_shards).await;
    match crate::replication::wait_aof(
        client_id,
        router.base_port,
        local,
        numlocal,
        numreplicas,
        timeout,
        || crate::aof::aof_on(router.base_port),
    )
    .await
    {
        Ok((local_ok, count)) => out.extend_from_slice(
            format!("*2\r\n:{}\r\n:{}\r\n", u8::from(local_ok), count).as_bytes(),
        ),
        Err(crate::replication::WaitError::Unblocked) => {
            out.extend_from_slice(b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n")
        }
        Err(crate::replication::WaitError::AofOff) => out.extend_from_slice(
            b"-ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.\r\n",
        ),
        Err(crate::replication::WaitError::Demoted) => {
            out.extend_from_slice(crate::replication::DEMOTED_UNBLOCK_REPLY);
            return true;
        }
    }
    false
}

pub(super) async fn exec_object(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::Object(crate::resp::ObjectSubcommand::Help) = cmd else {
        unreachable!()
    };
    let help_items = [
        "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "ENCODING <key> -- Return the kind of internal representation used in the object stored at <key>.",
        "FREQ <key> -- Return the logarithmic access frequency counter of the object stored at <key>.",
        "IDLETIME <key> -- Return the idle time of the object stored at <key>, in seconds.",
        "REFCOUNT <key> -- Return the number of references of the value at <key>.",
        "HELP -- Print this help.",
    ];
    write_resp_array_header(out, help_items.len());
    for item in help_items {
        write_resp_status(out, item);
    }
    false
}
