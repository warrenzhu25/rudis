//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_smove(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Smove {
        ref source,
        ref destination,
        ref member,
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
            let op = CrossShardElementMove::Set {
                member: member.clone(),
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

pub(super) async fn exec_sintercard(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let (Command::Sintercard { ref keys, limit } | Command::Zintercard { ref keys, limit }) = cmd
    else {
        unreachable!()
    };
    if keys.is_empty() {
        write_resp_integer(out, 0);
        return false;
    }
    let first_target = router.target_shard(&keys[0]);
    let all_same_shard = keys[1..]
        .iter()
        .all(|k| router.target_shard(k) == first_target);
    if all_same_shard {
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
    if matches!(cmd, Command::Zintercard { .. }) {
        let mut member_sets: Vec<hashbrown::HashSet<Bytes>> = Vec::with_capacity(keys.len());
        for k in keys {
            match fetch_remote_zset(router, k).await {
                Ok(map) => member_sets.push(map.into_keys().collect()),
                Err(e) => {
                    out.extend_from_slice(&e);
                    return false;
                }
            }
        }
        if member_sets.iter().any(|s| s.is_empty()) {
            write_resp_integer(out, 0);
            return false;
        }
        member_sets.sort_unstable_by_key(|s| s.len());
        let first = &member_sets[0];
        let rest = &member_sets[1..];
        let mut count = 0usize;
        for m in first {
            if rest.iter().all(|s| s.contains(m)) {
                count += 1;
                if limit > 0 && count >= limit {
                    count = limit;
                    break;
                }
            }
        }
        write_resp_integer(out, count as i64);
    } else {
        let mut member_sets: Vec<hashbrown::HashSet<Bytes>> = Vec::with_capacity(keys.len());
        for k in keys {
            match fetch_remote_set(router, k).await {
                Ok(s) => member_sets.push(s),
                Err(e) => {
                    out.extend_from_slice(&e);
                    return false;
                }
            }
        }
        if member_sets.iter().any(|s| s.is_empty()) {
            write_resp_integer(out, 0);
            return false;
        }
        member_sets.sort_unstable_by_key(|s| s.len());
        let first = &member_sets[0];
        let rest = &member_sets[1..];
        let mut count = 0usize;
        for m in first {
            if rest.iter().all(|s| s.contains(m)) {
                count += 1;
                if limit > 0 && count >= limit {
                    count = limit;
                    break;
                }
            }
        }
        write_resp_integer(out, count as i64);
    }
    false
}

pub(super) async fn exec_sinterstore(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let (Command::Sinterstore {
        ref destination,
        ref keys,
    }
    | Command::Sunionstore {
        ref destination,
        ref keys,
    }
    | Command::Sdiffstore {
        ref destination,
        ref keys,
    }) = cmd
    else {
        unreachable!()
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
        out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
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
    let members: Vec<Bytes> = if sets.is_empty() {
        Vec::new()
    } else {
        match cmd {
            Command::Sinterstore { .. } => {
                if sets.iter().any(|s| s.is_empty()) {
                    Vec::new()
                } else {
                    sets.sort_unstable_by_key(|s| s.len());
                    let first = &sets[0];
                    let rest = &sets[1..];
                    first
                        .iter()
                        .filter(|m| rest.iter().all(|s| s.contains(*m)))
                        .cloned()
                        .collect()
                }
            }
            Command::Sunionstore { .. } => {
                let mut union_set = hashbrown::HashSet::new();
                for s in sets {
                    for m in s {
                        union_set.insert(m);
                    }
                }
                union_set.into_iter().collect()
            }
            Command::Sdiffstore { .. } => {
                let first = sets.remove(0);
                first
                    .into_iter()
                    .filter(|m| !sets.iter().any(|s| s.contains(m)))
                    .collect()
            }
            _ => Vec::new(),
        }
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
    let count = members.len();
    if count > 0 {
        let sadd_cmd = Command::Sadd {
            key: destination.clone(),
            members: members.into(),
        };
        if dest_target == router.shard_id {
            let mut tmp = Vec::new();
            execute_local_command(
                &sadd_cmd,
                &mut router.local_db.borrow_mut(),
                &mut tmp,
                router.aof().as_deref(),
            );
        } else {
            let _ = router.execute_remote(dest_target, sadd_cmd).await;
        }
    }
    write_resp_integer(out, count as i64);
    false
}
