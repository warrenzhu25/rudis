//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_config_get(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let (Command::ConfigGet(_) | Command::ConfigSet(_)) = cmd else {
        unreachable!()
    };
    match cmd {
        Command::ConfigGet(patterns) => {
            write_config_get_reply(router, &patterns, out);
            false
        }
        Command::ConfigSet(pairs) => {
            if pairs.len() == 1 {
                let p0 = String::from_utf8_lossy(&pairs[0].0).to_lowercase();
                if p0 == "resetstat" {
                    router.reset_command_stats().await;
                    crate::slot_stats::reset(None);
                    reset_error_stats();
                    crate::slowlog::reset_slowlog_stats();
                    crate::table::reset_expired_keys();
                    crate::server_stats::reset();
                    router
                        .tier_stats
                        .reset_peak(router.real_used_total() as u64);
                    out.extend_from_slice(b"+OK\r\n");
                    return false;
                } else if p0 == "rewrite" {
                    match crate::config::rewrite_config_file(router.port) {
                        Ok(()) => out.extend_from_slice(b"+OK\r\n"),
                        Err(e) => {
                            crate::log_warning!("CONFIG REWRITE failed: {}", e);
                            out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes())
                        }
                    }
                    return false;
                }
            }

            let appendonly = pairs
                .iter()
                .find(|(p, _)| p.eq_ignore_ascii_case(b"appendonly"))
                .map(|(_, v)| v.eq_ignore_ascii_case(b"yes"));
            let start = out.len();
            apply_config_set_pairs(router, &pairs, out);
            // A limit (or policy) that leaves the server over
            // maxmemory evicts now, as in Redis, not only when the
            // next command arrives: an idle server got no memory
            // back, and `evicted` events came late.
            if pairs.iter().any(|(p, _)| {
                p.eq_ignore_ascii_case(b"maxmemory") || p.eq_ignore_ascii_case(b"maxmemory-policy")
            }) && out[start..].starts_with(b"+OK")
            {
                let max_mem = crate::tiering::get_max_memory(router.base_port) as usize;
                let policy = get_max_memory_policy();
                // A replica leaves maxmemory to its master (by
                // default), as the per-command gate does.
                if max_mem > 0
                    && policy != "noeviction"
                    && !maxmemory_ignored_as_replica(router.base_port)
                {
                    let mut track = Vec::new();
                    router
                        .evict_until_under_maxmemory(max_mem, &policy, client_id, &mut track)
                        .await;
                    // Tracking invalidations go ahead of the reply.
                    out.splice(start..start, track);
                }
            }
            // AOF on or off at runtime, once the rest applied.
            if let Some(on) = appendonly
                && out[start..].starts_with(b"+OK")
            {
                let res = if on {
                    router.enable_aof().await
                } else {
                    router.disable_aof().await
                };
                if let Err(e) = res {
                    out.truncate(start);
                    out.extend_from_slice(
                        format!(
                            "-ERR CONFIG SET failed (possibly related to argument 'appendonly') - {}\r\n",
                            e.replace(['\r', '\n'], " ")
                        )
                        .as_bytes(),
                    );
                }
            }
            false
        }
        _ => unreachable!(),
    }
}

pub(super) async fn exec_pubsub_channels(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::PubsubChannels(pattern) = cmd else {
        unreachable!()
    };
    let channels = router.pubsub_channels(pattern).await;
    write_resp_array_header(out, channels.len());
    for ch in channels {
        out.extend_from_slice(format!("${}\r\n", ch.len()).as_bytes());
        out.extend_from_slice(&ch);
        out.extend_from_slice(b"\r\n");
    }
    false
}

pub(super) async fn exec_pubsub_shardchannels(
    cmd: Command,
    router: &Router,
    out: &mut Vec<u8>,
) -> bool {
    let Command::PubsubShardchannels(pattern) = cmd else {
        unreachable!()
    };
    let channels = router.pubsub_shardchannels(pattern).await;
    write_resp_array_header(out, channels.len());
    for ch in channels {
        out.extend_from_slice(format!("${}\r\n", ch.len()).as_bytes());
        out.extend_from_slice(&ch);
        out.extend_from_slice(b"\r\n");
    }
    false
}

pub(super) async fn exec_pubsub_numsub(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::PubsubNumsub(channels) = cmd else {
        unreachable!()
    };
    let counts = router.pubsub_numsub(channels).await;
    write_resp_array_header(out, counts.len() * 2);
    for (ch, cnt) in counts {
        out.extend_from_slice(format!("${}\r\n", ch.len()).as_bytes());
        out.extend_from_slice(&ch);
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(format!(":{}\r\n", cnt).as_bytes());
    }
    false
}

pub(super) async fn exec_pubsub_shardnumsub(
    cmd: Command,
    router: &Router,
    out: &mut Vec<u8>,
) -> bool {
    let Command::PubsubShardnumsub(channels) = cmd else {
        unreachable!()
    };
    let counts = router.pubsub_shardnumsub(channels).await;
    write_resp_array_header(out, counts.len() * 2);
    for (ch, cnt) in counts {
        out.extend_from_slice(format!("${}\r\n", ch.len()).as_bytes());
        out.extend_from_slice(&ch);
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(format!(":{}\r\n", cnt).as_bytes());
    }
    false
}

pub(super) async fn exec_pubsub_help(out: &mut Vec<u8>) -> bool {
    let help_lines = [
        "PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CHANNELS [<pattern>]",
        "    Return the currently active channels matching a <pattern> (default: '*').",
        "NUMPAT",
        "    Return number of subscriptions to patterns (that are performed using",
        "    the PSUBSCRIBE command).",
        "NUMSUB [<channel> ...]",
        "    Return the number of subscribers for the specified channels, excluding",
        "    pattern subscriptions(default: no channels).",
        "SHARDCHANNELS [<pattern>]",
        "    Return the currently active shard level channels matching a <pattern> (default: '*').",
        "SHARDNUMSUB [<shardchannel> ...]",
        "    Return the number of subscribers for the specified shard level channels.",
        "HELP",
        "    Print this help.",
    ];
    write_resp_array_header(out, help_lines.len());
    for line in help_lines {
        write_resp_status(out, line);
    }
    false
}

pub(super) async fn exec_unknown(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::Unknown(cmd_name) = cmd else {
        unreachable!()
    };
    // No modules can be loaded: the list is always empty.
    if cmd_name == "MODULE LIST" {
        write_resp_array_header(out, 0);
        return false;
    }
    if let Some(cmd_prefix) = cmd_name.strip_suffix(" HELP") {
        let first_line = format!(
            "{} <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            cmd_prefix
        );
        let help_lines = [first_line.as_str(), "HELP -- Print this help."];
        write_resp_array_header(out, help_lines.len());
        for line in help_lines {
            write_resp_status(out, line);
        }
        return false;
    }
    let resp = format!("-ERR unknown command '{}'\r\n", err_arg(&cmd_name));
    out.extend_from_slice(resp.as_bytes());
    false
}
