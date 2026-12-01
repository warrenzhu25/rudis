//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_replconf(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Replconf(args) = cmd else {
        unreachable!()
    };
    if args.is_empty() {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'replconf' command\r\n");
    } else if args[0].eq_ignore_ascii_case(b"listening-port") {
        if args.len() >= 2
            && let Ok(s) = std::str::from_utf8(&args[1])
            && let Ok(rport) = s.parse::<u16>()
        {
            let hub = crate::replication::cached_hub(router.base_port);
            hub.set_replica_port(client_id, rport);
        }
        out.extend_from_slice(b"+OK\r\n");
    } else if args[0].eq_ignore_ascii_case(b"ip-address") {
        if args.len() >= 2
            && let Ok(s) = std::str::from_utf8(&args[1])
        {
            let hub = crate::replication::cached_hub(router.base_port);
            hub.set_replica_announced_ip(client_id, s);
        }
        out.extend_from_slice(b"+OK\r\n");
    } else if args[0].eq_ignore_ascii_case(b"capa") {
        if args.iter().any(|a| a.eq_ignore_ascii_case(b"eof")) {
            crate::replication::cached_hub(router.base_port).note_replica_capa_eof(client_id);
        }
        if args.iter().any(|a| a.eq_ignore_ascii_case(b"dual-channel")) {
            crate::replication::cached_hub(router.base_port).note_replica_capa_dual(client_id);
        }
        if args.iter().any(|a| a.eq_ignore_ascii_case(b"dragonfly")) {
            let hub = crate::replication::cached_hub(router.base_port);
            let replid = &hub.replid();
            let num_shards = router.num_shards;
            out.extend_from_slice(
                format!(
                    "*5\r\n${}\r\n{}\r\n$5\r\nSYNC1\r\n:{}\r\n:1\r\n:0\r\n",
                    replid.len(),
                    replid,
                    num_shards
                )
                .as_bytes(),
            );
        } else {
            out.extend_from_slice(b"+OK\r\n");
        }
    } else if args[0].eq_ignore_ascii_case(b"rdb-channel") {
        // Dual-channel replication: this connection's PSYNC asks
        // for the RDB only (see `run_master_replica_stream`).
        let hub = crate::replication::cached_hub(router.base_port);
        hub.note_rdb_channel(client_id, args.get(1).is_some_and(|a| a.as_ref() == b"1"));
        out.extend_from_slice(b"+OK\r\n");
    } else if args[0].eq_ignore_ascii_case(b"rdb-client-id") {
        // ... and this one's takes that RDB channel's stream.
        match args
            .get(1)
            .and_then(|a| std::str::from_utf8(a).ok())
            .and_then(|s| s.parse::<u64>().ok())
        {
            Some(id) => {
                crate::replication::cached_hub(router.base_port).note_rdb_client_id(client_id, id);
                out.extend_from_slice(b"+OK\r\n");
            }
            None => out.extend_from_slice(b"-ERR invalid rdb-client-id\r\n"),
        }
    } else if args[0].eq_ignore_ascii_case(b"ack") {
        if args.len() >= 2
            && let Some(off) = parse_ack_offset(&args[1])
        {
            let hub = crate::replication::cached_hub(router.base_port);
            hub.update_replica_ack(client_id, off, parse_fack(&args));
        }
    } else if args[0].eq_ignore_ascii_case(b"getack") {
        let hub = crate::replication::cached_hub(router.base_port);
        let off = hub
            .master_repl_offset
            .load(atomic::Ordering::SeqCst)
            .to_string();
        out.extend_from_slice(
            format!(
                "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n",
                off.len(),
                off
            )
            .as_bytes(),
        );
    } else {
        out.extend_from_slice(b"+OK\r\n");
    }
    false
}

pub(super) async fn exec_failover(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Failover { abort, request } = cmd else {
        unreachable!()
    };
    let hub = crate::replication::get_replication_hub(router.base_port);
    if router.cluster_enabled {
        out.extend_from_slice(b"-ERR FAILOVER not allowed in cluster mode.\r\n");
    } else if abort {
        if hub.abort_failover("Failover manually aborted") {
            out.extend_from_slice(b"+OK\r\n");
        } else {
            out.extend_from_slice(b"-ERR No failover in progress.\r\n");
        }
    } else {
        match hub.start_failover(request, router.clone()) {
            Ok(()) => out.extend_from_slice(b"+OK\r\n"),
            Err(e) => out.extend_from_slice(format!("-ERR {e}\r\n").as_bytes()),
        }
    }
    false
}

pub(super) async fn exec_replicaof(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Replicaof { host, port } = cmd else {
        unreachable!()
    };
    let hub = crate::replication::cached_hub(router.base_port);
    if host.eq_ignore_ascii_case(b"no") && port.eq_ignore_ascii_case(b"one") {
        if hub.is_slave() {
            hub.stop_sync_and_wait().await;
            hub.make_master();
            crate::log_notice!("MASTER MODE enabled (user request from 'id={}')", client_id);
        }
        out.extend_from_slice(b"+OK\r\n");
    } else {
        let host_str = String::from_utf8_lossy(&host).to_string();
        let port_str = String::from_utf8_lossy(&port);
        if let Ok(mport) = port_str.parse::<u16>() {
            if hub.is_replicating_from(&host_str, mport) {
                crate::log_notice!(
                    "REPLICAOF would result into synchronization with the master we are already connected with. No operation performed."
                );
                out.extend_from_slice(b"+OK Already connected to specified master\r\n");
            } else {
                crate::log_notice!(
                    "REPLICAOF {}:{} enabled (user request from 'id={}')",
                    host_str,
                    mport,
                    client_id
                );
                // Inside MULTI, the link starts after EXEC (as in Redis), so
                // the transaction still sees it down.
                crate::replication::start_replica_sync_then(
                    router.base_port,
                    host_str,
                    mport,
                    router.clone(),
                    |start| crate::connection::after_exec(client_id, start),
                );
                out.extend_from_slice(b"+OK\r\n");
            }
        } else {
            out.extend_from_slice(b"-ERR invalid port\r\n");
        }
    }
    false
}

pub(super) async fn exec_tier(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Tier(sub) = cmd else {
        unreachable!()
    };
    match sub {
        crate::resp::TierSubcommand::Spill(key) => {
            let ok = router.spill_key(&key).await;
            out.extend_from_slice(if ok { b":1\r\n" } else { b":0\r\n" });
        }
        crate::resp::TierSubcommand::Cool(key) => {
            let ok = router.cool_key(&key).await;
            out.extend_from_slice(if ok { b":1\r\n" } else { b":0\r\n" });
        }
        crate::resp::TierSubcommand::Decommit(key) => {
            let count = router.decommit(key.as_deref()).await;
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
        crate::resp::TierSubcommand::Load(key) => {
            let ok = router.ensure_loaded(&key).await;
            out.extend_from_slice(if ok { b":1\r\n" } else { b":0\r\n" });
        }
        crate::resp::TierSubcommand::SpillAll => {
            let mut total = 0;
            for s in 0..router.num_shards {
                if s == router.shard_id {
                    total += router.spill_all().await;
                } else {
                    let (tx, rx) = flume::bounded(1);
                    if router.senders[s]
                        .send(crate::shard::ShardMessage::TierSpillAll { responder: tx })
                        .is_ok()
                    {
                        total += rx.recv_async().await.unwrap_or(0);
                    }
                }
            }
            out.extend_from_slice(format!(":{}\r\n", total).as_bytes());
        }
        crate::resp::TierSubcommand::Gc => {
            let reclaimed = router.gc_all().await;
            out.extend_from_slice(format!(":{}\r\n", reclaimed).as_bytes());
        }
        crate::resp::TierSubcommand::Info => {
            let stats = crate::tiering::get_tier_stats(router.base_port);
            let max_mem = crate::tiering::get_max_memory(router.base_port);
            let used_mem = router.get_total_used_memory().await;
            let info = format!(
                "# Tiered Storage (io_uring NVMe)\r\ntier_enabled:{}\r\ntier_shards_open:{}\r\nmaxmemory:{}\r\nmaxmemory_human:{}\r\nused_memory:{}\r\nused_memory_human:{}\r\ncooled_keys:{}\r\ntiered_keys:{}\r\ntiered_bytes:{}\r\nram_saved_bytes:{}\r\ndisk_reads:{}\r\ndisk_writes:{}\r\ndead_bytes:{}\r\ngc_reclaimed_bytes:{}\r\ngc_cycles:{}\r\ndecommit_count:{}\r\ncoalesced_reads:{}\r\nbin_pages:{}\r\ntotal_stashes:{}\r\ntotal_fetches:{}\r\ntotal_deletes:{}\r\nram_hits:{}\r\nram_misses:{}\r\nstreaming_reads:{}\r\noffload_threshold_pct:{}\r\nupload_threshold_pct:{}\r\n",
                stats.tier_enabled(router.num_shards).0,
                stats.tier_enabled(router.num_shards).1,
                max_mem,
                crate::tiering::format_bytes_human(max_mem),
                used_mem,
                crate::tiering::format_bytes_human(used_mem as u64),
                stats.cooled_keys.load(atomic::Ordering::Relaxed),
                stats.tiered_keys.load(atomic::Ordering::Relaxed),
                stats.tiered_bytes.load(atomic::Ordering::Relaxed),
                stats.ram_saved_bytes.load(atomic::Ordering::Relaxed),
                stats.disk_reads.load(atomic::Ordering::Relaxed),
                stats.disk_writes.load(atomic::Ordering::Relaxed),
                stats.dead_bytes.load(atomic::Ordering::Relaxed),
                stats.gc_reclaimed_bytes.load(atomic::Ordering::Relaxed),
                stats.gc_cycles.load(atomic::Ordering::Relaxed),
                stats.decommit_count.load(atomic::Ordering::Relaxed),
                stats.coalesced_reads.load(atomic::Ordering::Relaxed),
                stats.bin_pages.load(atomic::Ordering::Relaxed),
                stats.total_stashes.load(atomic::Ordering::Relaxed),
                stats.total_fetches.load(atomic::Ordering::Relaxed),
                stats.total_deletes.load(atomic::Ordering::Relaxed),
                stats.ram_hits.load(atomic::Ordering::Relaxed),
                stats.ram_misses.load(atomic::Ordering::Relaxed),
                stats.streaming_reads.load(atomic::Ordering::Relaxed),
                stats.offload_threshold_pct.load(atomic::Ordering::Relaxed),
                stats.upload_threshold_pct.load(atomic::Ordering::Relaxed),
            );
            write_resp_bulk(out, info.as_bytes());
        }
    }
    false
}

pub(super) async fn exec_acl(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
    auth_user: &mut String,
) -> bool {
    let Command::Acl(subcmd) = cmd else {
        unreachable!()
    };
    let acl = crate::acl::get_acl_for_port(router.port);
    let mut close_conn = false;
    match subcmd {
        crate::resp::AclSubcommand::WhoAmI => {
            write_resp_bulk(out, auth_user.as_bytes());
        }
        crate::resp::AclSubcommand::Users => {
            let users = acl.read().users();
            write_resp_array_header(out, users.len());
            for u in users {
                write_resp_bulk(out, u.as_bytes());
            }
        }
        crate::resp::AclSubcommand::List => {
            let list = acl.read().list();
            write_resp_array_header(out, list.len());
            for line in list {
                write_resp_bulk(out, line.as_bytes());
            }
        }
        crate::resp::AclSubcommand::GetUser(username) => {
            if let Some(user) = acl.read().get_user(&username) {
                // As Redis 7: a map (flat array in RESP2), flags as a
                // set, without Redis 6's allkeys/allchannels/allcommands
                // (the rules below say that), and no selectors.
                write_resp_map_len(out, 6);
                out.extend_from_slice(b"$5\r\nflags\r\n");
                let flags: Vec<String> = user
                    .flags()
                    .into_iter()
                    .filter(|f| !matches!(f.as_str(), "allkeys" | "allchannels" | "allcommands"))
                    .collect();
                write_resp_set_len(out, flags.len());
                for f in flags {
                    write_resp_bulk(out, f.as_bytes());
                }
                out.extend_from_slice(b"$9\r\npasswords\r\n");
                // Redis reports SHA-256 hex digests, never plaintext.
                write_resp_array_header(out, user.password_hashes.len());
                for h in &user.password_hashes {
                    let p = h.strip_prefix('#').unwrap_or(h);
                    write_resp_bulk(out, p.as_bytes());
                }
                out.extend_from_slice(b"$8\r\ncommands\r\n");
                let cmd_str = user.commands_rule_string();
                write_resp_bulk(out, cmd_str.as_bytes());
                out.extend_from_slice(b"$4\r\nkeys\r\n");
                let key_str = user.keys_rule_string();
                write_resp_bulk(out, key_str.as_bytes());
                out.extend_from_slice(b"$8\r\nchannels\r\n");
                let chan_str = user.channels_rule_string();
                write_resp_bulk(out, chan_str.as_bytes());
                out.extend_from_slice(b"$9\r\nselectors\r\n*0\r\n");
            } else {
                write_resp_null(out);
            }
        }
        crate::resp::AclSubcommand::SetUser { username, rules } => {
            flush_pending_bcast(router.port);
            let res = acl.write().set_user(&username, &rules);
            match res {
                Ok(()) => {
                    out.extend_from_slice(b"+OK\r\n");
                    if router.kill_revoked_subscribers(client_id).await {
                        close_conn = true;
                    }
                }
                Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
            }
        }
        crate::resp::AclSubcommand::DelUser(usernames) => {
            if usernames.iter().any(|u| u.is_empty()) {
                out.extend_from_slice(b"-ERR Username cannot be empty\r\n");
            } else if usernames.iter().any(|u| u == "default") {
                out.extend_from_slice(b"-ERR The 'default' user cannot be removed\r\n");
            } else {
                let count = acl.write().del_user(&usernames);
                let map = GLOBAL_CLIENTS.read();
                for (&(p, cid), entry) in map.iter() {
                    if is_server_client_port(router, p)
                        && usernames.iter().any(|u| u == &entry.auth_user)
                    {
                        if cid == client_id {
                            close_conn = true;
                        } else {
                            kill_registered_client(router.port, cid, entry);
                        }
                    }
                }
                write_resp_integer(out, count as i64);
            }
        }
        crate::resp::AclSubcommand::Cat(cat_opt) => {
            if let Some(cat) = cat_opt {
                match crate::acl::commands_in_category(&cat) {
                    Some(cmds) => {
                        write_resp_array_header(out, cmds.len());
                        for c in cmds {
                            write_resp_bulk(out, c.as_bytes());
                        }
                    }
                    None => {
                        out.extend_from_slice(
                            format!("-ERR Unknown category '{}'\r\n", err_arg(&cat)).as_bytes(),
                        );
                    }
                }
            } else {
                let cats = crate::acl_categories::CATEGORIES;
                write_resp_array_header(out, cats.len());
                for cat in cats {
                    write_resp_bulk(out, cat.as_bytes());
                }
            }
        }
        crate::resp::AclSubcommand::GenPass(bits) => match crate::acl::genpass_hex(bits) {
            Ok(s) => write_resp_bulk(out, s.as_bytes()),
            Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
        },
        crate::resp::AclSubcommand::DryRun { username, cmd_args } => {
            let user_opt = acl.read().get_user(&username);
            let Some(user) = user_opt else {
                out.extend_from_slice(
                    format!("-ERR User '{}' not found\r\n", err_arg(&username)).as_bytes(),
                );
                return false;
            };
            let raw_name = String::from_utf8_lossy(&cmd_args[0]).to_ascii_lowercase();
            match crate::resp::build_command(cmd_args.clone()) {
                Ok(Some(Command::Unknown(_))) | Ok(None) => {
                    out.extend_from_slice(
                        format!("-ERR Command '{}' not found\r\n", err_arg(&raw_name)).as_bytes(),
                    );
                }
                Ok(Some(parsed_cmd)) => {
                    if let Some(err) = acl_check_user_cmd(&user, &parsed_cmd) {
                        let msg = String::from_utf8_lossy(&err);
                        let msg = msg
                            .trim_start_matches("-NOPERM ")
                            .trim_start_matches('-')
                            .trim_end_matches("\r\n");
                        let full = format!("This user {}", msg.trim_start_matches("this user "));
                        write_resp_bulk(out, full.as_bytes());
                    } else {
                        out.extend_from_slice(b"+OK\r\n");
                    }
                }
                Err(_) => {
                    // Even when arguments fail syntax validation, Redis
                    // DRYRUN checks command permission first.
                    let cand = if cmd_args.len() >= 2 {
                        let sub = format!(
                            "{}|{}",
                            raw_name,
                            String::from_utf8_lossy(&cmd_args[1]).to_ascii_lowercase()
                        );
                        if crate::acl::command_index(&sub).is_some() {
                            sub
                        } else {
                            raw_name.clone()
                        }
                    } else {
                        raw_name.clone()
                    };
                    if crate::acl::command_index(&cand).is_none() {
                        out.extend_from_slice(
                            format!("-ERR Command '{}' not found\r\n", err_arg(&raw_name))
                                .as_bytes(),
                        );
                    } else if !user.can_execute_command_with_first_arg(
                        &cand,
                        cmd_args.get(1).map(|b| b.as_ref()),
                    ) {
                        let full =
                            format!("This user has no permissions to run the '{}' command", cand);
                        write_resp_bulk(out, full.as_bytes());
                    } else {
                        out.extend_from_slice(b"+OK\r\n");
                    }
                }
            }
        }
        crate::resp::AclSubcommand::Log(count_opt) => {
            let guard = acl.read();
            let limit = count_opt.unwrap_or(guard.acl_log.len());
            let entries: Vec<_> = guard.acl_log.iter().take(limit).collect();
            write_resp_array_header(out, entries.len());
            for e in entries {
                if CURRENT_CLIENT_RESP3.get() {
                    out.extend_from_slice(b"%10\r\n");
                } else {
                    write_resp_array_header(out, 20);
                }
                write_resp_bulk(out, b"count");
                write_resp_integer(out, e.count as i64);
                write_resp_bulk(out, b"reason");
                write_resp_bulk(out, e.reason.as_str().as_bytes());
                write_resp_bulk(out, b"context");
                write_resp_bulk(out, e.context.as_bytes());
                write_resp_bulk(out, b"object");
                write_resp_bulk(out, e.object.as_bytes());
                write_resp_bulk(out, b"username");
                write_resp_bulk(out, e.username.as_bytes());
                write_resp_bulk(out, b"age-seconds");
                let age_s = format!("{:.3}", e.age_created.elapsed().as_secs_f64());
                write_resp_bulk(out, age_s.as_bytes());
                write_resp_bulk(out, b"client-info");
                write_resp_bulk(out, e.client_info.as_bytes());
                write_resp_bulk(out, b"entry-id");
                write_resp_integer(out, e.entry_id as i64);
                write_resp_bulk(out, b"timestamp-created");
                let ts_c = (e.timestamp_created * 1000.0) as i64;
                write_resp_integer(out, ts_c);
                write_resp_bulk(out, b"timestamp-last-updated");
                let ts_u = (e.timestamp_last_updated * 1000.0) as i64;
                write_resp_integer(out, ts_u);
            }
        }
        crate::resp::AclSubcommand::LogReset => {
            acl.write().acl_log.clear();
            out.extend_from_slice(b"+OK\r\n");
        }
        crate::resp::AclSubcommand::Save => match acl.read().save_to_aclfile() {
            Ok(()) => out.extend_from_slice(b"+OK\r\n"),
            Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
        },
        crate::resp::AclSubcommand::Load => {
            let res = acl.write().load_from_aclfile();
            match res {
                Ok(()) => {
                    {
                        let guard = acl.read();
                        let map = GLOBAL_CLIENTS.read();
                        for (&(p, cid), entry) in map.iter() {
                            let keep = guard.users.get(&entry.auth_user).is_some_and(|u| u.enabled);
                            if is_server_client_port(router, p) && !keep {
                                if cid == client_id {
                                    close_conn = true;
                                } else {
                                    kill_registered_client(router.port, cid, entry);
                                }
                            }
                        }
                    }
                    out.extend_from_slice(b"+OK\r\n");
                    if router.kill_revoked_subscribers(client_id).await {
                        close_conn = true;
                    }
                }
                Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
            }
        }
        crate::resp::AclSubcommand::Help => {
            const HELP: &[&str] = &[
                "ACL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "LOAD",
                "    Reload users from the ACL file.",
                "SAVE",
                "    Save the current ACL rules to the ACL file.",
                "LIST",
                "    Show user details in config file format.",
                "USERS",
                "    List all the registered usernames.",
                "GETUSER <username>",
                "    Get the user details.",
                "SETUSER <username> [attribs ...]",
                "    Create or modify a user with the specified attributes.",
                "DELUSER <username> [<username> ...]",
                "    Delete a list of users.",
                "CAT [<category>]",
                "    List available categories, or commands inside a category.",
                "GENPASS [<bits>]",
                "    Generate a secure 256-bit user password.",
                "WHOAMI",
                "    Return the current connection username.",
                "LOG [<count> | RESET]",
                "    List latest events denied because of ACLs.",
                "DRYRUN <username> <command> [<arg> ...]",
                "    Returns whether the user can execute the given command without executing the command.",
                "HELP",
                "    Print this help.",
            ];
            write_resp_array_header(out, HELP.len());
            for line in HELP {
                write_resp_status(out, line);
            }
        }
    }
    close_conn
}

pub(super) async fn exec_time(out: &mut Vec<u8>) -> bool {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs();
    let micros = now.subsec_micros();
    out.extend_from_slice(
        format!(
            "*2\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
            secs.to_string().len(),
            secs,
            micros.to_string().len(),
            micros
        )
        .as_bytes(),
    );
    false
}

pub(super) async fn exec_slowlog(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::Slowlog(args) = cmd else {
        unreachable!()
    };
    let sub = if !args.is_empty() {
        args[0].to_ascii_lowercase()
    } else {
        b"get".to_vec()
    };
    if sub == b"reset" {
        crate::slowlog::slowlog_reset();
        out.extend_from_slice(b"+OK\r\n");
    } else if sub == b"len" {
        let len = crate::slowlog::slowlog_len();
        out.extend_from_slice(format!(":{}\r\n", len).as_bytes());
    } else if sub == b"help" {
        let help_lines = [
            "SLOWLOG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "GET [<count>]",
            "    Return top <count> entries from the slowlog (default: 10, -1 for all).",
            "LEN",
            "    Return the length of the slowlog.",
            "RESET",
            "    Reset the slowlog, clearing all entries.",
            "HELP",
            "    Return top-level help about SLOWLOG subcommands.",
        ];
        write_resp_array_header(out, help_lines.len());
        for line in help_lines {
            write_resp_bulk(out, line.as_bytes());
        }
    } else {
        let count = if args.len() > 1 {
            match std::str::from_utf8(&args[1])
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
            {
                Some(c) if c < -1 => {
                    out.extend_from_slice(b"-ERR count should be greater than or equal to -1\r\n");
                    return false;
                }
                Some(c) => Some(c),
                None => None,
            }
        } else {
            None
        };
        let entries = crate::slowlog::slowlog_get(count);
        crate::slowlog::write_slowlog_entries_resp(&entries, out);
    }
    false
}

pub(super) async fn exec_swapdb(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Swapdb { db1, db2 } = cmd else {
        unreachable!()
    };
    let is_cluster = router.cluster_enabled
        || crate::cluster::get_cluster_hub(router.base_port)
            .cluster_enabled
            .load(atomic::Ordering::Relaxed);
    let max_db = crate::config::databases_count();
    if is_cluster {
        out.extend_from_slice(b"-ERR SWAPDB is not allowed in cluster mode\r\n");
    } else if db1 < 0 || db2 < 0 || db1 as usize >= max_db || db2 as usize >= max_db {
        out.extend_from_slice(errors::DB_INDEX_OUT_OF_RANGE_REPLY);
    } else {
        let (d1, d2) = (db1 as usize, db2 as usize);
        touch_live_watched_keys_on_swapdb(router, d1, d2).await;
        router.swapdb(d1, d2).await;
        notify_flush_invalidation(router.port, client_id);
        out.extend_from_slice(b"+OK\r\n");
    }
    false
}

pub(super) async fn exec_save(router: &Router, out: &mut Vec<u8>) -> bool {
    match router.save_rdb().await {
        Ok(_) => out.extend_from_slice(b"+OK\r\n"),
        Err(e) => {
            let err = format!("-ERR {}\r\n", e);
            out.extend_from_slice(err.as_bytes());
        }
    }
    false
}

pub(super) async fn exec_bgsave(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Bgsave { schedule } = cmd else {
        unreachable!()
    };
    if RDB_KEY_SAVE_DELAY.load(atomic::Ordering::Relaxed) > 0 {
        RDB_BGSAVE_IN_PROGRESS.store(true, atomic::Ordering::Relaxed);
    }
    match router.bgsave_command(schedule).await {
        Ok(status) => {
            out.push(b'+');
            out.extend_from_slice(status.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        Err(e) => {
            let err = format!("-ERR {}\r\n", e);
            out.extend_from_slice(err.as_bytes());
        }
    }
    false
}

pub(super) async fn exec_bgrewriteaof(router: &Router, out: &mut Vec<u8>) -> bool {
    match router.bgrewriteaof().await {
        Ok(status) => {
            out.extend_from_slice(format!("+{status}\r\n").as_bytes());
        }
        Err(e) => {
            let err = format!("-ERR {}\r\n", e);
            out.extend_from_slice(err.as_bytes());
        }
    }
    false
}

pub(super) async fn exec_dfly_cluster(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::DflyCluster(sub) = cmd else {
        unreachable!()
    };
    match sub {
        crate::resp::DflyClusterSubcommand::MyId => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            let id = hub.my_id();
            write_resp_bulk(out, id.as_bytes());
        }
        crate::resp::DflyClusterSubcommand::Config(json) => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            match hub.dfly_cluster_config(&json) {
                Ok(()) => out.extend_from_slice(b"+OK\r\n"),
                Err(e) => out.extend_from_slice(format!("-{}\r\n", e).as_bytes()),
            }
        }
        crate::resp::DflyClusterSubcommand::GetSlotInfo(slots) => {
            write_resp_array_header(out, slots.len());
            for s in slots {
                let key_count = router.count_keys_in_slot(s).await;
                let mem_bytes = key_count * 128;
                out.extend_from_slice(b"*3\r\n");
                write_resp_integer(out, s as i64);
                write_resp_integer(out, key_count as i64);
                write_resp_integer(out, mem_bytes as i64);
            }
        }
        crate::resp::DflyClusterSubcommand::FlushSlots(ranges) => {
            let _ = router.flush_slots(&ranges).await;
            out.extend_from_slice(b"+OK\r\n");
        }
        crate::resp::DflyClusterSubcommand::SlotMigrationStatus => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            hub.dfly_slot_migration_status(out);
        }
    }
    false
}

pub(super) async fn exec_dfly_migrate(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::DflyMigrate(sub) = cmd else {
        unreachable!()
    };
    let hub = crate::cluster::get_cluster_hub(router.base_port);
    match sub {
        crate::resp::DflyMigrateSubcommand::Init {
            source_id,
            num_shards,
            slots,
        } => {
            hub.dfly_migrate_init(&source_id, num_shards, &slots);
            out.extend_from_slice(b"+OK\r\n");
        }
        crate::resp::DflyMigrateSubcommand::Flow { source_id, flow_id } => {
            hub.dfly_migrate_flow(&source_id, flow_id);
            out.extend_from_slice(b"+OK\r\n");
        }
        crate::resp::DflyMigrateSubcommand::Ack { flow_id } => {
            hub.dfly_migrate_ack(flow_id);
            out.extend_from_slice(b"+OK\r\n");
        }
    }
    false
}

pub(super) async fn exec_shutdown(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Shutdown {
        save, now, force, ..
    } = cmd
    else {
        unreachable!()
    };
    crate::log_warning!("User requested shutdown...");
    if crate::shutdown::loading_before_serving() {
        // Like Redis: no save while loading (it would overwrite the
        // files being loaded with part of them), and nothing to
        // flush, since every write was refused.
        crate::log_warning!("Shutting down during loading, exiting now without saving.");
        std::process::exit(0);
    }
    let _running = crate::shutdown::ShutdownCommand::begin();
    if !now
        && !crate::replication::wait_replicas_before_shutdown(router.base_port, router.num_shards)
            .await
    {
        // SHUTDOWN ABORT (already logged).
        out.extend_from_slice(b"-ERR Errors trying to SHUTDOWN. Check logs.\r\n");
        return false;
    }
    if crate::aof::aof_enabling(router.base_port) && !force {
        // Its AOF files don't hold the dataset yet (Redis too).
        crate::log_warning!("Writing initial AOF, can't exit.");
        crate::log_warning!(
            "Errors trying to shut down the server. Check the logs for more information."
        );
        out.extend_from_slice(b"-ERR Errors trying to SHUTDOWN. Check logs.\r\n");
        return false;
    }
    let saved = router.save_before_shutdown(save, 1).await;
    if let Err(e) = &saved {
        if force {
            crate::log_warning!("Error trying to save the DB, exiting anyway (FORCE): {}", e);
        } else {
            crate::log_warning!("Error trying to save the DB, can't exit: {}", e);
        }
    }
    if saved.is_err() && !force {
        crate::log_warning!(
            "Errors trying to shut down the server. Check the logs for more information."
        );
        out.extend_from_slice(b"-ERR Errors trying to SHUTDOWN. Check logs.\r\n");
        false
    } else {
        crate::shutdown::request_shutdown();
        crate::shutdown::stop_listening();
        out.extend_from_slice(b"+OK\r\n");
        true
    }
}

pub(super) async fn exec_memory(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Memory(sub) = cmd else {
        unreachable!()
    };
    match sub {
        MemorySubcommand::Usage { key } => {
            out.extend_from_slice(&memory_usage_reply(router, key).await);
        }
        MemorySubcommand::Stats | MemorySubcommand::Doctor => {
            let report = crate::allocator::MemoryReport {
                breakdown: router.memory_breakdown().await,
                used: router.get_total_used_memory().await,
                maxmemory: crate::tiering::get_max_memory(router.base_port),
                alloc: crate::allocator::get_allocator_stats(),
            };
            if matches!(sub, MemorySubcommand::Stats) {
                crate::allocator::format_memory_stats(&report, out);
            } else {
                write_resp_bulk(out, crate::allocator::memory_doctor(&report).as_bytes());
            }
        }
        MemorySubcommand::Purge | MemorySubcommand::Defrag => {
            let _ = router.active_defrag().await;
            out.extend_from_slice(b"+OK\r\n");
        }
        MemorySubcommand::MallocStats => {
            write_resp_bulk(out, crate::allocator::malloc_stats().as_bytes());
        }
    }
    false
}
