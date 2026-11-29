use crate::resp::*;

pub(in crate::resp) fn parse_acl(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "acl")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "LIST" => {
            arity_exact(&args, 2, "acl|list")?;
            Ok(Some(Command::Acl(AclSubcommand::List)))
        }
        "USERS" => {
            arity_exact(&args, 2, "acl|users")?;
            Ok(Some(Command::Acl(AclSubcommand::Users)))
        }
        "WHOAMI" => {
            arity_exact(&args, 2, "acl|whoami")?;
            Ok(Some(Command::Acl(AclSubcommand::WhoAmI)))
        }
        "CAT" => {
            if args.len() == 2 {
                Ok(Some(Command::Acl(AclSubcommand::Cat(None))))
            } else if args.len() == 3 {
                let cat = String::from_utf8_lossy(&args[2]).to_string();
                Ok(Some(Command::Acl(AclSubcommand::Cat(Some(cat)))))
            } else {
                Err(
                    "unknown subcommand or wrong number of arguments for 'CAT'. Try ACL HELP."
                        .to_string(),
                )
            }
        }
        "GENPASS" => {
            if args.len() == 2 {
                Ok(Some(Command::Acl(AclSubcommand::GenPass(None))))
            } else if args.len() == 3 {
                let bits_s = String::from_utf8_lossy(&args[2]);
                let bits = bits_s.parse::<i64>().unwrap_or(-1);
                Ok(Some(Command::Acl(AclSubcommand::GenPass(Some(bits)))))
            } else {
                Err(
                    "unknown subcommand or wrong number of arguments for 'GENPASS'. Try ACL HELP."
                        .to_string(),
                )
            }
        }
        "DRYRUN" => {
            arity_min(&args, 4, "acl|dryrun")?;
            let username = String::from_utf8_lossy(&args[2]).to_string();
            let cmd_args = args[3..].to_vec();
            Ok(Some(Command::Acl(AclSubcommand::DryRun {
                username,
                cmd_args,
            })))
        }
        "LOG" => {
            if args.len() == 2 {
                Ok(Some(Command::Acl(AclSubcommand::Log(None))))
            } else if args.len() == 3 {
                let arg_s = String::from_utf8_lossy(&args[2]);
                if arg_s.eq_ignore_ascii_case("RESET") {
                    Ok(Some(Command::Acl(AclSubcommand::LogReset)))
                } else if let Ok(n) = arg_s.parse::<i64>()
                    && n >= 0
                {
                    Ok(Some(Command::Acl(AclSubcommand::Log(Some(n as usize)))))
                } else {
                    Err("ACL LOG requires an integer argument or 'RESET'".to_string())
                }
            } else {
                Err(
                    "unknown subcommand or wrong number of arguments for 'LOG'. Try ACL HELP."
                        .to_string(),
                )
            }
        }
        "SAVE" => {
            arity_exact(&args, 2, "acl|save")?;
            Ok(Some(Command::Acl(AclSubcommand::Save)))
        }
        "LOAD" => {
            arity_exact(&args, 2, "acl|load")?;
            Ok(Some(Command::Acl(AclSubcommand::Load)))
        }
        "HELP" => {
            arity_exact(&args, 2, "acl|help")?;
            Ok(Some(Command::Acl(AclSubcommand::Help)))
        }
        "GETUSER" => {
            arity_exact(&args, 3, "acl|getuser")?;
            let username = String::from_utf8_lossy(&args[2]).to_string();
            Ok(Some(Command::Acl(AclSubcommand::GetUser(username))))
        }
        "SETUSER" => {
            arity_min(&args, 3, "acl|setuser")?;
            let username = String::from_utf8_lossy(&args[2]).to_string();
            let rules = args[3..]
                .iter()
                .map(|a| String::from_utf8_lossy(a).to_string())
                .collect();
            Ok(Some(Command::Acl(AclSubcommand::SetUser {
                username,
                rules,
            })))
        }
        "DELUSER" => {
            arity_min(&args, 3, "acl|deluser")?;
            let usernames = args[2..]
                .iter()
                .map(|a| String::from_utf8_lossy(a).to_string())
                .collect();
            Ok(Some(Command::Acl(AclSubcommand::DelUser(usernames))))
        }
        _ => Err(format!(
            "unknown subcommand or wrong number of arguments for '{}'. Try ACL HELP.",
            String::from_utf8_lossy(&args[1])
        )),
    }
}

pub(in crate::resp) fn parse_memory(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "memory")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "USAGE" => {
            arity_min(&args, 3, "memory|usage")?;
            Ok(Some(Command::Memory(MemorySubcommand::Usage {
                key: args[2].clone(),
            })))
        }
        "STATS" => Ok(Some(Command::Memory(MemorySubcommand::Stats))),
        "PURGE" => Ok(Some(Command::Memory(MemorySubcommand::Purge))),
        "DOCTOR" => Ok(Some(Command::Memory(MemorySubcommand::Doctor))),
        "DEFRAG" => Ok(Some(Command::Memory(MemorySubcommand::Defrag))),
        "MALLOC-STATS" => Ok(Some(Command::Memory(MemorySubcommand::MallocStats))),
        "HELP" => Ok(Some(Command::Unknown("MEMORY HELP".to_string()))),
        _ => Err(format!("unknown subcommand '{}' for 'memory'", sub)),
    }
}

pub(in crate::resp) fn parse_swapdb(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 3, "swapdb")?;
    let db1: i64 = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "invalid first DB index".to_string())?;
    let db2: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "invalid second DB index".to_string())?;
    Ok(Some(Command::Swapdb { db1, db2 }))
}

pub(in crate::resp) fn parse_latency(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "latency")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "LATEST" => Ok(Some(Command::Latency(LatencySubcommand::Latest))),
        "HISTORY" => {
            let ev = if args.len() > 2 {
                String::from_utf8_lossy(&args[2]).to_string()
            } else {
                String::new()
            };
            Ok(Some(Command::Latency(LatencySubcommand::History(ev))))
        }
        "DOCTOR" => Ok(Some(Command::Latency(LatencySubcommand::Doctor))),
        "RESET" => {
            let events = args[2..]
                .iter()
                .map(|b| String::from_utf8_lossy(b).to_string())
                .collect();
            Ok(Some(Command::Latency(LatencySubcommand::Reset(events))))
        }
        "GRAPH" => {
            let ev = if args.len() > 2 {
                String::from_utf8_lossy(&args[2]).to_string()
            } else {
                String::new()
            };
            Ok(Some(Command::Latency(LatencySubcommand::Graph(ev))))
        }
        "HISTOGRAM" => {
            let cmds = args[2..]
                .iter()
                .map(|b| String::from_utf8_lossy(b).to_string())
                .collect();
            Ok(Some(Command::Latency(LatencySubcommand::Histogram(cmds))))
        }
        "HELP" => {
            if args.len() > 2 {
                return Err(arity_error("latency|help"));
            }
            Ok(Some(Command::Latency(LatencySubcommand::Help)))
        }
        _ => Ok(Some(Command::Unknown(format!("LATENCY {}", sub)))),
    }
}

pub(in crate::resp) fn parse_command(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() == 1 {
        // COMMAND is COMMAND INFO for every command.
        Ok(Some(Command::CommandInfo(Vec::new())))
    } else {
        let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
        match sub.as_str() {
            "COUNT" => {
                arity_exact(&args, 2, "command|count")?;
                Ok(Some(Command::CommandCount))
            }
            "LIST" => {
                if args.len() == 2 {
                    Ok(Some(Command::CommandList))
                } else if args.len() == 5 && args[2].eq_ignore_ascii_case(b"FILTERBY") {
                    let ftype = String::from_utf8_lossy(&args[3]).to_uppercase();
                    if ftype != "MODULE" && ftype != "ACLCAT" && ftype != "PATTERN" {
                        return Err(errors::SYNTAX.to_string());
                    }
                    let fval = String::from_utf8_lossy(&args[4]).to_string();
                    Ok(Some(Command::CommandListFiltered {
                        filter_type: ftype,
                        filter_val: fval,
                    }))
                } else {
                    Err(errors::SYNTAX.to_string())
                }
            }
            "GETKEYS" => {
                if args.len() < 3 {
                    return Err(
                        "wrong number of arguments for 'command|getkeys' command".to_string()
                    );
                }
                Ok(Some(Command::CommandGetkeys(args[2..].to_vec())))
            }
            "GETKEYSANDFLAGS" => {
                if args.len() < 3 {
                    return Err(
                        "wrong number of arguments for 'command|getkeysandflags' command"
                            .to_string(),
                    );
                }
                Ok(Some(Command::CommandGetkeysAndFlags(args[2..].to_vec())))
            }
            "INFO" => {
                let cmds = args[2..]
                    .iter()
                    .map(|b| String::from_utf8_lossy(b).to_lowercase())
                    .collect();
                Ok(Some(Command::CommandInfo(cmds)))
            }
            "DOCS" => {
                let cmds = args[2..]
                    .iter()
                    .map(|b| String::from_utf8_lossy(b).to_lowercase())
                    .collect();
                Ok(Some(Command::CommandDocs(cmds)))
            }
            "HELP" => Ok(Some(Command::Unknown("COMMAND HELP".to_string()))),
            _ => Err(format!(
                "unknown subcommand '{}'. Try COMMAND HELP.",
                String::from_utf8_lossy(&args[1])
            )),
        }
    }
}

pub(in crate::resp) fn parse_info(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    let section = if args.len() == 2 {
        Some(args[1].clone())
    } else if args.len() > 2 {
        let mut joined = Vec::new();
        for (i, a) in args[1..].iter().enumerate() {
            if i > 0 {
                joined.push(b' ');
            }
            joined.extend_from_slice(a);
        }
        Some(Bytes::from(joined))
    } else {
        None
    };
    Ok(Some(Command::Info(section)))
}

pub(in crate::resp) fn parse_psync(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    let failover = args.len() == 4 && args[3].eq_ignore_ascii_case(b"failover");
    if args.len() != 3 && !failover {
        return Err(arity_error("psync"));
    }
    let replid = args[1].clone();
    let offset = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
    {
        Some(o) => o,
        None => {
            crate::log_warning!("Replica client asks for synchronization but with a wrong offset");
            return Err("ERR value is not an integer or out of range".to_string());
        }
    };
    Ok(Some(Command::Psync {
        replid,
        offset,
        failover,
    }))
}

pub(in crate::resp) fn parse_tier(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "tier")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "SPILL" => {
            arity_exact(&args, 3, "tier|spill")?;
            Ok(Some(Command::Tier(TierSubcommand::Spill(args[2].clone()))))
        }
        "LOAD" | "PROMOTE" => {
            arity_exact(&args, 3, "tier|load")?;
            Ok(Some(Command::Tier(TierSubcommand::Load(args[2].clone()))))
        }
        "COOL" => {
            arity_exact(&args, 3, "tier|cool")?;
            Ok(Some(Command::Tier(TierSubcommand::Cool(args[2].clone()))))
        }
        "DECOMMIT" => {
            if args.len() == 2 {
                Ok(Some(Command::Tier(TierSubcommand::Decommit(None))))
            } else if args.len() == 3 {
                Ok(Some(Command::Tier(TierSubcommand::Decommit(Some(
                    args[2].clone(),
                )))))
            } else {
                Err(arity_error("tier|decommit"))
            }
        }
        "INFO" => Ok(Some(Command::Tier(TierSubcommand::Info))),
        "SPILLALL" => Ok(Some(Command::Tier(TierSubcommand::SpillAll))),
        "GC" => Ok(Some(Command::Tier(TierSubcommand::Gc))),
        _ => Err(format!(
            "ERR unknown subcommand '{}'. Try TIER SPILL, TIER COOL, TIER DECOMMIT, TIER LOAD, TIER INFO, TIER SPILLALL, TIER GC.",
            sub
        )),
    }
}

pub(in crate::resp) fn parse_config(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "config")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "GET" => {
            arity_min(&args, 3, "config|get")?;
            Ok(Some(Command::ConfigGet(args[2..].to_vec())))
        }
        "SET" => {
            if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
                return Err(arity_error("config|set"));
            }
            let mut pairs = Vec::with_capacity((args.len() - 2) / 2);
            let mut i = 2;
            while i < args.len() {
                let mut v = args[i + 1].clone();
                if v.len() >= 2
                    && ((v.starts_with(b"\"") && v.ends_with(b"\""))
                        || (v.starts_with(b"'") && v.ends_with(b"'")))
                {
                    v = v.slice(1..v.len() - 1);
                }
                pairs.push((args[i].clone(), v));
                i += 2;
            }
            Ok(Some(Command::ConfigSet(pairs)))
        }
        "RESETSTAT" => Ok(Some(Command::ConfigSet(vec![(
            Bytes::from_static(b"resetstat"),
            Bytes::new(),
        )]))),
        "REWRITE" => Ok(Some(Command::ConfigSet(vec![(
            Bytes::from_static(b"rewrite"),
            Bytes::new(),
        )]))),
        "HELP" => Ok(Some(Command::Unknown("CONFIG HELP".to_string()))),
        _ => Err(format!("ERR unknown subcommand '{}' for CONFIG", sub)),
    }
}

pub(in crate::resp) fn parse_shutdown(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    // As Redis: each flag at most once, SAVE and NOSAVE exclusive,
    // ABORT alone, anything else a syntax error.
    let (mut save, mut now, mut force, mut abort) = (None, false, false, false);
    let mut flags = 0;
    for a in &args[1..] {
        let a = String::from_utf8_lossy(a).to_ascii_uppercase();
        match a.as_str() {
            "SAVE" if save.is_none() => save = Some(true),
            "NOSAVE" if save.is_none() => save = Some(false),
            "NOW" => now = true,
            "FORCE" => force = true,
            "ABORT" => abort = true,
            _ => return Err(errors::SYNTAX.to_string()),
        }
        flags += 1;
    }
    if abort && flags > 1 {
        return Err(errors::SYNTAX.to_string());
    }
    Ok(Some(Command::Shutdown {
        save,
        now,
        force,
        abort,
    }))
}

pub(in crate::resp) fn parse_xdp_rule(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "xdp.rule")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "ADD" => {
            arity_min(&args, 4, "xdp.rule add")?;
            let action_str = String::from_utf8_lossy(&args[2]).to_uppercase();
            let action = match action_str.as_str() {
                "DROP" => crate::xdp::XdpAction::Drop,
                "PASS" => crate::xdp::XdpAction::Pass,
                "REDIRECT" => crate::xdp::XdpAction::Redirect,
                "TX" => crate::xdp::XdpAction::Tx,
                _ => return Err(format!("Unknown XDP action: {}", action_str)),
            };
            let cidr = String::from_utf8_lossy(&args[3]).to_string();
            Ok(Some(Command::XdpRuleAdd { action, cidr }))
        }
        "DEL" => {
            arity_exact(&args, 3, "xdp.rule del")?;
            let id: u32 = String::from_utf8_lossy(&args[2])
                .parse()
                .map_err(|_| "Invalid rule ID".to_string())?;
            Ok(Some(Command::XdpRuleDel(id)))
        }
        "LIST" => Ok(Some(Command::XdpRuleList)),
        _ => Err(format!("Unknown xdp.rule subcommand: {}", sub)),
    }
}
