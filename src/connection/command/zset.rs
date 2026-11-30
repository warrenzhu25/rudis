//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_bzpopmax(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Bzpopmax { keys, timeout } = cmd else {
        unreachable!()
    };
    handle_bzpop(
        router,
        client_id,
        client_registry,
        out,
        keys,
        timeout,
        false,
    )
    .await
}

pub(super) async fn exec_zmpop(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Zmpop {
        keys,
        is_min,
        count,
    } = cmd
    else {
        unreachable!()
    };
    let popped = match zmpop_first_nonempty(router, &keys, is_min, count, out).await {
        Ok(p) => p,
        Err(()) => return false,
    };
    if let Some((k, items)) = popped {
        format_zmpop_response(out, &k, &items);
    } else {
        write_resp_null_array(out);
    }
    false
}

pub(super) async fn exec_bzmpop(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Bzmpop {
        timeout,
        keys,
        is_min,
        count,
    } = cmd
    else {
        unreachable!()
    };
    let popped = match zmpop_first_nonempty(router, &keys, is_min, count, out).await {
        Ok(p) => p,
        Err(()) => return false,
    };
    if let Some((k, items)) = popped {
        format_zmpop_response(out, &k, &items);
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
    let pop_type = if is_min {
        crate::block::ZSetPopType::Min
    } else {
        crate::block::ZSetPopType::Max
    };
    {
        let hub_arc = crate::block::get_block_hub_for_port(router.port);
        let mut hub = hub_arc.lock();
        hub.register_blocked_zset_client(client_id, tx.clone());
        for k in &keys {
            hub.register_zset_waiter(client_id, k.clone(), pop_type, count, true, tx.clone());
        }
    }
    recheck_blocking_keys(router, keys.iter());

    let raw_fd = client_registry.borrow().get(&client_id).map(|c| c.raw_fd);
    let (recv_res, client_disconnected) = wait_for_blocked_result(&rx, timeout, raw_fd).await;
    if client_disconnected {
        return true;
    }

    match recv_res {
        Some(crate::block::BlockedZSetResult::Popped { key, items, .. }) => {
            // The block hub logged and replicated the pop on the
            // key's shard.
            format_zmpop_response(out, &key, &items);
        }
        Some(crate::block::BlockedZSetResult::Unblocked(
            crate::block::ClientUnblockType::NoPerm,
        )) => {
            out.extend_from_slice(BLOCKED_NOPERM_REPLY);
        }
        Some(crate::block::BlockedZSetResult::Unblocked(
            crate::block::ClientUnblockType::Error,
        )) => {
            out.extend_from_slice(b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n");
        }
        Some(crate::block::BlockedZSetResult::Unblocked(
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

pub(super) async fn exec_zrangestore(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Zrangestore {
        ref dst,
        ref src,
        ref opts,
    } = cmd
    else {
        unreachable!()
    };
    let src_target = router.target_shard(src);
    let dst_target = router.target_shard(dst);
    if src_target == dst_target {
        if src_target == router.shard_id {
            execute_local_command(
                &cmd,
                &mut router.local_db.borrow_mut(),
                out,
                router.aof().as_deref(),
            );
        } else {
            let res = router.execute_remote(src_target, cmd).await;
            out.extend_from_slice(&res);
        }
        return false;
    }
    if router.cluster_enabled && crate::router::key_slot(src) != crate::router::key_slot(dst) {
        out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
        return false;
    }
    let mut zrange_opts = opts.clone();
    zrange_opts.with_scores = true;
    let zrange_cmd = Command::Zrange {
        key: src.clone(),
        opts: *zrange_opts,
    };
    let raw = if src_target == router.shard_id {
        let mut tmp = Vec::new();
        execute_local_command(
            &zrange_cmd,
            &mut router.local_db.borrow_mut(),
            &mut tmp,
            None,
        );
        tmp
    } else {
        router.execute_remote(src_target, zrange_cmd).await
    };
    if raw.starts_with(b"-") {
        out.extend_from_slice(&raw);
        return false;
    }
    let mut items = Vec::new();
    let mut pos = 0usize;
    if pos < raw.len()
        && raw[pos] == b'*'
        && let Some(nl) = raw[pos..].iter().position(|&b| b == b'\n')
    {
        pos += nl + 1;
        while pos < raw.len() {
            if raw[pos] != b'$' {
                break;
            }
            let Some(len_nl) = raw[pos..].iter().position(|&b| b == b'\n') else {
                break;
            };
            let len_str = std::str::from_utf8(&raw[pos + 1..pos + len_nl - 1]).unwrap_or("0");
            let bulk_len: usize = len_str.parse().unwrap_or(0);
            pos += len_nl + 1;
            if pos + bulk_len + 2 > raw.len() {
                break;
            }
            let val = bytes::Bytes::copy_from_slice(&raw[pos..pos + bulk_len]);
            pos += bulk_len + 2;
            items.push(val);
        }
    }
    let del_cmd = Command::Del(smallvec::smallvec![dst.clone()]);
    if dst_target == router.shard_id {
        let mut tmp = Vec::new();
        execute_local_command(
            &del_cmd,
            &mut router.local_db.borrow_mut(),
            &mut tmp,
            router.aof().as_deref(),
        );
    } else {
        let _ = router.execute_remote(dst_target, del_cmd).await;
    }
    let count = items.len() / 2;
    if count > 0 {
        let mut elements = Vec::with_capacity(count);
        for pair in items.as_chunks::<2>().0 {
            let score: f64 = std::str::from_utf8(&pair[1])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            elements.push((score, pair[0].clone()));
        }
        let zadd_cmd = Command::Zadd {
            key: dst.clone(),
            elements: elements.into(),
            flags: crate::table::ZAddFlags::default(),
        };
        if dst_target == router.shard_id {
            let mut tmp = Vec::new();
            execute_local_command(
                &zadd_cmd,
                &mut router.local_db.borrow_mut(),
                &mut tmp,
                router.aof().as_deref(),
            );
        } else {
            let _ = router.execute_remote(dst_target, zadd_cmd).await;
        }
    }
    write_resp_integer(out, count as i64);
    false
}

pub(super) async fn exec_zdiff(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let (Command::Zdiff {
        ref keys,
        with_scores,
    }
    | Command::Zinter {
        ref keys,
        with_scores,
        ..
    }
    | Command::Zunion {
        ref keys,
        with_scores,
        ..
    }) = cmd
    else {
        unreachable!()
    };
    if keys.is_empty() {
        out.extend_from_slice(b"*0\r\n");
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
        out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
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
    let mut results: Vec<(Bytes, f64)> = match &cmd {
        Command::Zdiff { .. } => {
            let first = maps.remove(0);
            first
                .into_iter()
                .filter(|(m, _)| !maps.iter().any(|other| other.contains_key(m)))
                .collect()
        }
        Command::Zinter {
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
                acc.into_iter().collect()
            }
        }
        Command::Zunion {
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
                                crate::table::Aggregate::Sum | crate::table::Aggregate::Count => {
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
            acc.into_iter().collect()
        }
        _ => Vec::new(),
    };
    results.sort_by(|(m1, s1), (m2, s2)| {
        s1.partial_cmp(s2)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| m1.cmp(m2))
    });
    if with_scores && CURRENT_CLIENT_RESP3.get() {
        // RESP3: [member, score] pairs, as ZRANGE WITHSCORES.
        write_resp_array_header(out, results.len());
        for (m, s) in results {
            out.extend_from_slice(b"*2\r\n");
            write_resp_bulk(out, &m);
            write_resp_score(out, s);
        }
    } else if with_scores {
        write_resp_array_header(out, results.len() * 2);
        for (m, s) in results {
            write_resp_bulk(out, &m);
            write_resp_score(out, s);
        }
    } else {
        write_resp_array_header(out, results.len());
        for (m, _) in results {
            write_resp_bulk(out, &m);
        }
    }
    false
}
