use crate::resp::*;

pub(in crate::resp) fn parse_auth(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() == 2 {
        let password = String::from_utf8_lossy(&args[1]).to_string();
        Ok(Some(Command::Auth {
            username: None,
            password,
        }))
    } else if args.len() == 3 {
        let username = String::from_utf8_lossy(&args[1]).to_string();
        let password = String::from_utf8_lossy(&args[2]).to_string();
        Ok(Some(Command::Auth {
            username: Some(username),
            password,
        }))
    } else {
        Err(arity_error("auth"))
    }
}

pub(in crate::resp) fn parse_ping(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() > 2 {
        return Err(arity_error("ping"));
    }
    let msg = if args.len() == 2 {
        Some(args[1].clone())
    } else {
        None
    };
    Ok(Some(Command::Ping(msg)))
}

pub(in crate::resp) fn parse_client(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "client")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "LIST" => {
            let mut ids = Vec::new();
            let mut ty = None;
            let mut i = 2;
            while i < args.len() {
                let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
                if opt == "ID" {
                    // Like Redis, every argument after ID is an id.
                    i += 1;
                    while i < args.len() {
                        match std::str::from_utf8(&args[i]).unwrap_or("").parse::<u64>() {
                            Ok(id) if id > 0 => ids.push(id),
                            _ => return Err("Invalid client ID".to_string()),
                        }
                        i += 1;
                    }
                } else if opt == "TYPE" && i + 1 < args.len() {
                    let v = String::from_utf8_lossy(&args[i + 1]).to_lowercase();
                    if !matches!(
                        v.as_str(),
                        "normal" | "master" | "replica" | "slave" | "pubsub"
                    ) {
                        return Err(format!("Unknown client type '{}'", v));
                    }
                    ty = Some(v);
                    i += 2;
                } else {
                    return Err(errors::SYNTAX.to_string());
                }
            }
            Ok(Some(Command::Client(ClientSubcommand::List(ids, ty))))
        }
        "INFO" => Ok(Some(Command::Client(ClientSubcommand::Info))),
        "SETNAME" => {
            arity_exact(&args, 3, "client|setname")?;
            let name = String::from_utf8_lossy(&args[2]).to_string();
            Ok(Some(Command::Client(ClientSubcommand::SetName(name))))
        }
        "SETINFO" => {
            arity_exact(&args, 4, "client|setinfo")?;
            let attr = String::from_utf8_lossy(&args[2]).to_string();
            let val = String::from_utf8_lossy(&args[3]).to_string();
            Ok(Some(Command::Client(ClientSubcommand::SetInfo {
                attr,
                val,
            })))
        }
        "GETNAME" => Ok(Some(Command::Client(ClientSubcommand::GetName))),
        "ID" => Ok(Some(Command::Client(ClientSubcommand::Id))),
        "KILL" => Ok(Some(Command::Client(ClientSubcommand::Kill(
            args[2..].to_vec(),
        )))),
        "TRACKING" => {
            arity_min(&args, 3, "client|tracking")?;
            let state = String::from_utf8_lossy(&args[2]).to_uppercase();
            let enabled = match state.as_str() {
                "ON" => true,
                "OFF" => false,
                _ => return Err(errors::SYNTAX.to_string()),
            };
            let mut redirect = None;
            let mut bcast = false;
            let mut prefixes = Vec::new();
            let mut optin = false;
            let mut optout = false;
            let mut noloop = false;
            let mut i = 3;
            while i < args.len() {
                let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
                match opt.as_str() {
                    "REDIRECT" if i + 1 < args.len() => {
                        let id_str = String::from_utf8_lossy(&args[i + 1]);
                        let id = id_str
                            .parse::<i64>()
                            .map_err(|_| errors::NOT_INTEGER.to_string())?;
                        redirect = Some(id);
                        i += 2;
                    }
                    "BCAST" => {
                        bcast = true;
                        i += 1;
                    }
                    "PREFIX" if i + 1 < args.len() => {
                        prefixes.push(args[i + 1].clone());
                        i += 2;
                    }
                    "OPTIN" => {
                        optin = true;
                        i += 1;
                    }
                    "OPTOUT" => {
                        optout = true;
                        i += 1;
                    }
                    "NOLOOP" => {
                        noloop = true;
                        i += 1;
                    }
                    _ => {
                        return Err(errors::SYNTAX.to_string());
                    }
                }
            }
            if !bcast && !prefixes.is_empty() {
                return Err("PREFIX option requires BCAST mode to be enabled".to_string());
            }
            if bcast && (optin || optout) {
                return Err(
                    "OPTIN and OPTOUT are not compatible with BCAST mode to be enabled".to_string(),
                );
            }
            if optin && optout {
                return Err("You can't provide both OPTIN and OPTOUT options".to_string());
            }
            Ok(Some(Command::Client(ClientSubcommand::Tracking {
                enabled,
                redirect,
                bcast,
                prefixes,
                optin,
                optout,
                noloop,
            })))
        }
        "CACHING" => {
            arity_exact(&args, 3, "client|caching")?;
            let state = String::from_utf8_lossy(&args[2]).to_uppercase();
            let flag = match state.as_str() {
                "YES" => Some(true),
                "NO" => Some(false),
                _ => None,
            };
            Ok(Some(Command::Client(ClientSubcommand::Caching(flag))))
        }
        "GETREDIR" => {
            arity_exact(&args, 2, "client|getredir")?;
            Ok(Some(Command::Client(ClientSubcommand::GetRedir)))
        }
        "TRACKINGINFO" => {
            if args.len() != 2 {
                return Err(
                    "wrong number of arguments for 'client|trackinginfo' command".to_string(),
                );
            }
            Ok(Some(Command::Client(ClientSubcommand::TrackingInfo)))
        }
        "UNBLOCK" => {
            if args.len() < 3 || args.len() > 4 {
                return Err(arity_error("client|unblock"));
            }
            let client_id: u64 = std::str::from_utf8(&args[2])
                .map_err(|_| errors::NOT_INTEGER.to_string())?
                .parse()
                .map_err(|_| errors::NOT_INTEGER.to_string())?;
            let unblock_type = if args.len() == 4 {
                let opt = String::from_utf8_lossy(&args[3]).to_uppercase();
                match opt.as_str() {
                    "TIMEOUT" => crate::block::ClientUnblockType::Timeout,
                    "ERROR" => crate::block::ClientUnblockType::Error,
                    _ => return Err(errors::SYNTAX.to_string()),
                }
            } else {
                crate::block::ClientUnblockType::Timeout
            };
            Ok(Some(Command::Client(ClientSubcommand::Unblock {
                client_id,
                unblock_type,
            })))
        }
        "PAUSE" => {
            if args.len() < 3 || args.len() > 4 {
                return Err(arity_error("client|pause"));
            }
            let timeout_i64: i64 = std::str::from_utf8(&args[2])
                .map_err(|_| "timeout is not an integer or out of range".to_string())?
                .parse()
                .map_err(|_| "timeout is not an integer or out of range".to_string())?;
            if timeout_i64 < 0 {
                return Err("timeout is negative".to_string());
            }
            let timeout = timeout_i64 as u64;
            let write_only = if args.len() == 4 {
                let mode = String::from_utf8_lossy(&args[3]).to_uppercase();
                if mode == "WRITE" {
                    true
                } else if mode == "ALL" {
                    false
                } else {
                    return Err("CLIENT PAUSE mode must be WRITE or ALL".to_string());
                }
            } else {
                false
            };
            Ok(Some(Command::Client(ClientSubcommand::Pause(
                timeout, write_only,
            ))))
        }
        "UNPAUSE" => Ok(Some(Command::Client(ClientSubcommand::Unpause))),
        "NO-TOUCH" => {
            arity_exact(&args, 3, "client|no-touch")?;
            let opt = String::from_utf8_lossy(&args[2]).to_uppercase();
            let enabled = match opt.as_str() {
                "ON" | "YES" | "1" => true,
                "OFF" | "NO" | "0" => false,
                _ => return Err(errors::SYNTAX.to_string()),
            };
            Ok(Some(Command::Client(ClientSubcommand::NoTouch(enabled))))
        }
        "NO-EVICT" => {
            arity_exact(&args, 3, "client|no-evict")?;
            let opt = String::from_utf8_lossy(&args[2]).to_uppercase();
            let enabled = match opt.as_str() {
                "ON" => true,
                "OFF" => false,
                _ => return Err(errors::SYNTAX.to_string()),
            };
            Ok(Some(Command::Client(ClientSubcommand::NoEvict(enabled))))
        }
        "REPLY" => {
            arity_min(&args, 3, "client|reply")?;
            let mode_str = String::from_utf8_lossy(&args[2]).to_uppercase();
            let mode = match mode_str.as_str() {
                "ON" => ClientReplyMode::On,
                "OFF" => ClientReplyMode::Off,
                "SKIP" => ClientReplyMode::Skip,
                _ => return Err("syntax error, try CLIENT REPLY ON|OFF|SKIP".to_string()),
            };
            Ok(Some(Command::Client(ClientSubcommand::Reply(mode))))
        }
        _ => Ok(Some(Command::Unknown(format!("CLIENT {}", sub)))),
    }
}

pub(in crate::resp) fn parse_select(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 2, "select")?;
    let idx_i64: i64 = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    if idx_i64 < 0 {
        return Err(errors::DB_INDEX_OUT_OF_RANGE.to_string());
    }
    let idx = u32::try_from(idx_i64).map_err(|_| errors::DB_INDEX_OUT_OF_RANGE.to_string())?;
    Ok(Some(Command::Select(idx)))
}

pub(in crate::resp) fn parse_hello(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    let mut proto = None;
    let mut auth = None;
    let mut setname = None;
    let mut i = 1;
    if i < args.len() {
        let first_arg = String::from_utf8_lossy(&args[i]);
        if let Ok(p) = first_arg.parse::<i64>() {
            proto = Some(p);
            i += 1;
        } else if !["AUTH", "SETNAME"].contains(&first_arg.to_uppercase().as_str()) {
            proto = Some(-1);
            i += 1;
        }
    }
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "AUTH" => {
                if i + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let u = String::from_utf8_lossy(&args[i + 1]).to_string();
                let p = String::from_utf8_lossy(&args[i + 2]).to_string();
                auth = Some((u, p));
                i += 3;
            }
            "SETNAME" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let name = String::from_utf8_lossy(&args[i + 1]).to_string();
                setname = Some(name);
                i += 2;
            }
            _ => {
                i += 1;
            }
        }
    }
    Ok(Some(Command::Hello {
        proto,
        auth,
        setname,
    }))
}
