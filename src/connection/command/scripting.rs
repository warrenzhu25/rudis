//! `execute_command_inner` for this command group.

use super::*;

fn collect_sorted_shards(keys: &[Bytes], router: &Router) -> smallvec::SmallVec<[usize; 4]> {
    let mut shards: smallvec::SmallVec<[usize; 4]> = smallvec::SmallVec::new();
    for k in keys {
        let s = router.target_shard(k);
        if !shards.contains(&s) {
            shards.push(s);
        }
    }
    shards.sort_unstable();
    shards
}

#[inline]
fn keys_in_same_cluster_slot(keys: &[Bytes]) -> bool {
    let mut slot = None;
    for k in keys {
        let s = crate::router::key_slot(k);
        match slot {
            None => slot = Some(s),
            Some(prev) if prev != s => return false,
            _ => {}
        }
    }
    true
}

#[inline]
fn reject_cross_shard_script(keys: &[Bytes], shards: &[usize], router: &Router) -> bool {
    if router.cluster_enabled
        || !router.slot_owners.borrow().is_empty()
        || crate::cluster::has_active_cluster(router.base_port)
    {
        // In Cluster mode, keys in DIFFERENT slots must always return CROSSSLOT
        // (even if they happen to land on the same core), while keys in the SAME
        // sub-sharded hot slot execute atomically across cores via VLL.
        return !keys_in_same_cluster_slot(keys);
    }
    shards.len() > 1 && cross_shard_strict()
}

/// Picks the coordinator shard for a script touching `shards` (non-empty, sorted).
/// Always chooses a shard inside `shards` (so the coordinator holds its own VLL lock
/// during synchronous Lua execution, guaranteeing deadlock freedom):
/// - If the client's own shard is in `shards`, run locally (zero `RunScript` hop).
/// - Otherwise distribute uniformly across all involved shards.
#[inline]
fn pick_script_coordinator(shards: &[usize], local_shard: usize) -> Option<usize> {
    if shards.is_empty() {
        return None;
    }
    if shards.contains(&local_shard) {
        return Some(local_shard);
    }
    let idx = (shards[0] + shards[shards.len() - 1]) % shards.len();
    Some(shards[idx])
}

pub(super) async fn exec_eval(
    cmd: Command,
    router: &Router,
    out: &mut Vec<u8>,
    auth_user: &str,
) -> bool {
    let Command::Eval {
        script,
        keys,
        args,
        read_only,
        auth_user: cmd_auth_user,
    } = cmd
    else {
        unreachable!()
    };
    let effective_user = if !cmd_auth_user.is_empty() {
        cmd_auth_user
    } else {
        auth_user.to_string()
    };
    CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = effective_user.clone());
    let shards = collect_sorted_shards(&keys, router);
    if reject_cross_shard_script(&keys, &shards, router) {
        out.extend_from_slice(SCRIPT_CROSS_SHARD_ERR);
        return false;
    }
    if let Some(target) = pick_script_coordinator(&shards, router.shard_id)
        && target != router.shard_id
    {
        let res = router
            .run_script_remote(
                target,
                Command::Eval {
                    script,
                    keys,
                    args,
                    read_only,
                    auth_user: effective_user,
                },
            )
            .await;
        out.extend_from_slice(&res);
        return false;
    }
    if keys.len() > 1 {
        crate::router::note_slot_multikey_op(crate::router::key_slot(&keys[0]), keys.len() as u64);
    }
    let _xshard_guard = if shards.len() > 1 {
        let g = router.lock_shards_for_script(&shards).await;
        crate::scripting::set_cross_shard_remotes(router.clone(), g.remote_shards());
        Some(g)
    } else {
        None
    };
    let script_str = String::from_utf8_lossy(&script);
    crate::scripting::load_script(&script);
    if keys.is_empty() {
        crate::scripting::arm_script_redirect();
    }
    let saved_db = CURRENT_DB.get();
    let result = crate::scripting::eval_script_yielding(
        &script_str,
        &keys,
        &args,
        &router.local_db,
        router.aof(),
        read_only,
    )
    .await;
    CURRENT_DB.set(saved_db);
    router.local_db.borrow_mut().select_db(saved_db);
    if let Some(target) = crate::scripting::take_script_redirect() {
        let cmd = Command::Eval {
            script,
            keys,
            args,
            read_only,
            auth_user: effective_user,
        };
        out.extend_from_slice(&router.run_script_remote(target, cmd).await);
        return false;
    }
    match result {
        Ok(resp) => out.extend_from_slice(&resp),
        Err(e) => {
            write_resp_err(out, e);
        }
    }
    false
}

pub(super) async fn exec_evalsha(
    cmd: Command,
    router: &Router,
    out: &mut Vec<u8>,
    auth_user: &str,
) -> bool {
    let Command::Evalsha {
        sha,
        keys,
        args,
        read_only,
        auth_user: cmd_auth_user,
    } = cmd
    else {
        unreachable!()
    };
    let effective_user = if !cmd_auth_user.is_empty() {
        cmd_auth_user
    } else {
        auth_user.to_string()
    };
    CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = effective_user.clone());
    let shards = collect_sorted_shards(&keys, router);
    if reject_cross_shard_script(&keys, &shards, router) {
        out.extend_from_slice(SCRIPT_CROSS_SHARD_ERR);
        return false;
    }
    if let Some(target) = pick_script_coordinator(&shards, router.shard_id)
        && target != router.shard_id
    {
        let res = router
            .run_script_remote(
                target,
                Command::Evalsha {
                    sha,
                    keys,
                    args,
                    read_only,
                    auth_user: effective_user,
                },
            )
            .await;
        out.extend_from_slice(&res);
        return false;
    }
    let sha_str = String::from_utf8_lossy(&sha);
    if let Some(script) = crate::scripting::get_script(&sha_str) {
        if keys.len() > 1 {
            crate::router::note_slot_multikey_op(
                crate::router::key_slot(&keys[0]),
                keys.len() as u64,
            );
        }
        let _xshard_guard = if shards.len() > 1 {
            let g = router.lock_shards_for_script(&shards).await;
            crate::scripting::set_cross_shard_remotes(router.clone(), g.remote_shards());
            Some(g)
        } else {
            None
        };
        if keys.is_empty() {
            crate::scripting::arm_script_redirect();
        }
        let saved_db = CURRENT_DB.get();
        let result = crate::scripting::eval_script_yielding(
            &script,
            &keys,
            &args,
            &router.local_db,
            router.aof(),
            read_only,
        )
        .await;
        CURRENT_DB.set(saved_db);
        router.local_db.borrow_mut().select_db(saved_db);
        if let Some(target) = crate::scripting::take_script_redirect() {
            let cmd = Command::Evalsha {
                sha,
                keys,
                args,
                read_only,
                auth_user: effective_user,
            };
            out.extend_from_slice(&router.run_script_remote(target, cmd).await);
            return false;
        }
        match result {
            Ok(resp) => out.extend_from_slice(&resp),
            Err(e) => {
                write_resp_err(out, e);
            }
        }
    } else {
        out.extend_from_slice(b"-NOSCRIPT No matching script. Please use EVAL.\r\n");
    }
    false
}

pub(super) async fn exec_script_exists(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::ScriptExists(shas) = cmd else {
        unreachable!()
    };
    let exists = crate::scripting::script_exists(&shas);
    write_resp_array_header(out, exists.len());
    for b in exists {
        if b {
            out.extend_from_slice(b":1\r\n");
        } else {
            out.extend_from_slice(b":0\r\n");
        }
    }
    false
}

pub(super) async fn exec_function_load(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::FunctionLoad { replace, code } = cmd else {
        unreachable!()
    };
    let code_str = String::from_utf8_lossy(&code);
    match crate::scripting::load_function(&code_str, replace) {
        Ok(lib_name) => {
            router.log_mutation(|| Command::FunctionLoad {
                replace,
                code: code.clone(),
            });
            write_resp_bulk(out, lib_name.as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) async fn exec_fcall(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
    auth_user: &str,
) -> bool {
    let Command::Fcall {
        function,
        keys,
        args,
        read_only,
        auth_user: cmd_auth_user,
    } = cmd
    else {
        unreachable!()
    };
    let effective_user = if !cmd_auth_user.is_empty() {
        cmd_auth_user
    } else {
        auth_user.to_string()
    };
    CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = effective_user.clone());
    let shards = collect_sorted_shards(&keys, router);
    if reject_cross_shard_script(&keys, &shards, router) {
        out.extend_from_slice(SCRIPT_CROSS_SHARD_ERR);
        return false;
    }
    if let Some(target) = pick_script_coordinator(&shards, router.shard_id)
        && target != router.shard_id
    {
        let res = router
            .run_script_remote(
                target,
                Command::Fcall {
                    function,
                    keys,
                    args,
                    read_only,
                    auth_user: effective_user,
                },
            )
            .await;
        out.extend_from_slice(&res);
        return false;
    }
    if keys.len() > 1 {
        crate::router::note_slot_multikey_op(crate::router::key_slot(&keys[0]), keys.len() as u64);
    }
    let _xshard_guard = if shards.len() > 1 {
        let g = router.lock_shards_for_script(&shards).await;
        crate::scripting::set_cross_shard_remotes(router.clone(), g.remote_shards());
        Some(g)
    } else {
        None
    };
    if keys.is_empty() {
        crate::scripting::arm_script_redirect();
    }
    let saved_db = CURRENT_DB.get();
    let result = crate::scripting::call_function_yielding(
        &function,
        &keys,
        &args,
        &router.local_db,
        router.aof(),
        read_only,
    )
    .await;
    CURRENT_DB.set(saved_db);
    router.local_db.borrow_mut().select_db(saved_db);
    if let Some(target) = crate::scripting::take_script_redirect() {
        let cmd = Command::Fcall {
            function,
            keys,
            args,
            read_only,
            auth_user: effective_user,
        };
        out.extend_from_slice(&router.run_script_remote(target, cmd).await);
        return false;
    }
    match result {
        Ok(res) => {
            for k in &keys {
                notify_key_invalidation(router.port, k.as_ref(), client_id);
            }
            out.extend_from_slice(&res);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) async fn exec_function_list(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::FunctionList {
        library_name_pattern,
        with_code,
    } = cmd
    else {
        unreachable!()
    };
    let mut libs = crate::scripting::list_functions();
    if let Some(pat) = library_name_pattern {
        libs.retain(|lib| crate::pubsub::glob_match(pat.as_bytes(), lib.name.as_bytes()));
    }
    write_resp_array_header(out, libs.len());
    for lib in libs {
        if with_code {
            out.extend_from_slice(b"*8\r\n");
        } else {
            out.extend_from_slice(b"*6\r\n");
        }
        write_resp_bulk(out, b"library_name");
        write_resp_bulk(out, lib.name.as_bytes());
        write_resp_bulk(out, b"engine");
        write_resp_bulk(out, lib.engine.as_bytes());
        write_resp_bulk(out, b"functions");
        write_resp_array_header(out, lib.functions.len());
        for f in &lib.functions {
            out.extend_from_slice(b"*6\r\n");
            write_resp_bulk(out, b"name");
            write_resp_bulk(out, f.name.as_bytes());
            write_resp_bulk(out, b"description");
            // Null when the function has none, as Redis.
            if f.description.is_empty() {
                write_resp_null(out);
            } else {
                write_resp_bulk(out, f.description.as_bytes());
            }
            write_resp_bulk(out, b"flags");
            write_resp_array_header(out, f.flags.len());
            for flag in &f.flags {
                write_resp_bulk(out, flag.as_bytes());
            }
        }
        if with_code {
            write_resp_bulk(out, b"library_code");
            write_resp_bulk(out, lib.original_code.as_bytes());
        }
    }
    false
}

pub(super) async fn exec_function_restore(
    cmd: Command,
    router: &Router,
    out: &mut Vec<u8>,
) -> bool {
    let Command::FunctionRestore { payload, policy } = cmd else {
        unreachable!()
    };
    match crate::scripting::restore_functions(&payload, &policy) {
        Ok(()) => {
            router.log_mutation(|| Command::FunctionRestore {
                payload: payload.clone(),
                policy: policy.clone(),
            });
            out.extend_from_slice(b"+OK\r\n")
        }
        Err(e) => write_resp_err(out, e),
    }
    false
}

pub(super) async fn exec_function_stats(router: &Router, out: &mut Vec<u8>) -> bool {
    crate::connection::local_command::scripting::write_function_stats(router.port, out)
}
