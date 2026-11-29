use crate::resp::*;

#[inline]
pub(in crate::resp) fn parse_del(
    cmd_name: &str,
    mut args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    if args.len() < 2 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    if cmd_name == "DELETE" {
        let noreply = args.len() > 2 && args[2].eq_ignore_ascii_case(b"noreply");
        Ok(Some(Command::MemcachedDelete {
            key: args[1].clone(),
            noreply,
        }))
    } else if cmd_name == "UNLINK" {
        args.remove(0);
        Ok(Some(Command::Unlink(SmallVec::from_vec(args))))
    } else {
        args.remove(0);
        Ok(Some(Command::Del(SmallVec::from_vec(args))))
    }
}

pub(in crate::resp) fn parse_wait(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "wait")?;
    let numreplicas: usize = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let timeout = parse_wait_timeout(&args[2])?;
    Ok(Some(Command::Wait {
        numreplicas,
        timeout,
    }))
}

pub(in crate::resp) fn parse_waitaof(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "waitaof")?;
    let numlocal: usize = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let numreplicas: usize = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let timeout = parse_wait_timeout(&args[3])?;
    Ok(Some(Command::WaitAof {
        numlocal,
        numreplicas,
        timeout,
    }))
}

pub(in crate::resp) fn parse_object(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "object")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "ENCODING" => {
            arity_min(&args, 3, "object|encoding")?;
            Ok(Some(Command::Object(ObjectSubcommand::Encoding(
                args[2].clone(),
            ))))
        }
        "FREQ" => {
            arity_min(&args, 3, "object|freq")?;
            Ok(Some(Command::Object(ObjectSubcommand::Freq(
                args[2].clone(),
            ))))
        }
        "IDLETIME" => {
            arity_min(&args, 3, "object|idletime")?;
            Ok(Some(Command::Object(ObjectSubcommand::Idletime(
                args[2].clone(),
            ))))
        }
        "REFCOUNT" => {
            arity_min(&args, 3, "object|refcount")?;
            Ok(Some(Command::Object(ObjectSubcommand::Refcount(
                args[2].clone(),
            ))))
        }
        "HELP" => Ok(Some(Command::Object(ObjectSubcommand::Help))),
        _ => Ok(Some(Command::Unknown(format!("OBJECT {}", sub)))),
    }
}

pub(in crate::resp) fn parse_expire(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "expire")?;
    let secs: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    if !((i64::MIN / 1000)..=(i64::MAX / 1000)).contains(&secs)
        || (secs > 0 && (secs as i128 * 1000) > (i64::MAX - now_ms) as i128)
    {
        return Err("invalid expire time in 'expire' command".to_string());
    }
    let opts = parse_expire_options(&args[3..])?;
    let dur = if secs <= 0 {
        Duration::ZERO
    } else {
        Duration::from_secs(secs as u64)
    };
    Ok(Some(Command::Expire {
        key: args[1].clone(),
        duration: dur,
        opts,
    }))
}

pub(in crate::resp) fn parse_pexpire(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "pexpire")?;
    let ms: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    if ms > 0 && ms > i64::MAX - now_ms {
        return Err("invalid expire time in 'pexpire' command".to_string());
    }
    let opts = parse_expire_options(&args[3..])?;
    let dur = if ms <= 0 {
        Duration::ZERO
    } else {
        Duration::from_millis(ms as u64)
    };
    Ok(Some(Command::Expire {
        key: args[1].clone(),
        duration: dur,
        opts,
    }))
}

pub(in crate::resp) fn parse_migrate(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 6, "migrate")?;
    let host = String::from_utf8_lossy(&args[1]).to_string();
    let port: u16 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let key = if args[3].is_empty() {
        None
    } else {
        Some(args[3].clone())
    };
    let destination_db: u32 = std::str::from_utf8(&args[4])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let timeout_ms: u64 = std::str::from_utf8(&args[5])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;

    let mut copy = false;
    let mut replace = false;
    let mut auth = None;
    let mut keys = Vec::new();
    let mut i = 6;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "COPY" => {
                copy = true;
                i += 1;
            }
            "REPLACE" => {
                replace = true;
                i += 1;
            }
            "AUTH" => {
                let Some(pass) = args.get(i + 1) else {
                    return Err(errors::SYNTAX.to_string());
                };
                auth = Some((None, pass.clone()));
                i += 2;
            }
            "AUTH2" => {
                let (Some(user), Some(pass)) = (args.get(i + 1), args.get(i + 2)) else {
                    return Err(errors::SYNTAX.to_string());
                };
                auth = Some((Some(user.clone()), pass.clone()));
                i += 3;
            }
            "KEYS" => {
                if key.is_some() {
                    return Err("When using MIGRATE KEYS option, the key argument must be set to the empty string".to_string());
                }
                i += 1;
                while i < args.len() {
                    keys.push(args[i].clone());
                    i += 1;
                }
            }
            // Unknown options were skipped: a typo (e.g. REPLCE)
            // silently changed what MIGRATE did.
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Migrate {
        host,
        port,
        key,
        keys,
        destination_db,
        timeout_ms,
        copy,
        replace,
        auth,
    }))
}

pub(in crate::resp) fn parse_expireat(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "expireat")?;
    let ts: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    if !((i64::MIN / 1000)..=(i64::MAX / 1000)).contains(&ts) {
        return Err("invalid expire time in 'expireat' command".to_string());
    }
    let opts = parse_expire_options(&args[3..])?;
    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let dur = if ts <= now_unix {
        Duration::ZERO
    } else {
        until_unix_ms(ts as i128 * 1000)
    };
    Ok(Some(Command::Expire {
        key: args[1].clone(),
        duration: dur,
        opts,
    }))
}

pub(in crate::resp) fn parse_pexpireat(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "pexpireat")?;
    let ts_ms: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let opts = parse_expire_options(&args[3..])?;
    let now_unix_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let dur = if ts_ms <= now_unix_ms {
        Duration::ZERO
    } else {
        until_unix_ms(ts_ms as i128)
    };
    Ok(Some(Command::Expire {
        key: args[1].clone(),
        duration: dur,
        opts,
    }))
}

pub(in crate::resp) fn parse_move(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 3, "move")?;
    let db: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::Move {
        key: args[1].clone(),
        db,
    }))
}

pub(in crate::resp) fn parse_copy(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "copy")?;
    let source = args[1].clone();
    let destination = args[2].clone();
    let mut replace = false;
    let mut destination_db = None;
    let mut i = 3;
    while i < args.len() {
        let opt = std::str::from_utf8(&args[i])
            .map_err(|_| errors::SYNTAX.to_string())?
            .to_uppercase();
        match opt.as_str() {
            "REPLACE" => {
                replace = true;
                i += 1;
            }
            "DB" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let db_id: i64 = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
                if db_id < 0 || db_id as usize >= crate::config::databases_count() {
                    return Err(errors::DB_INDEX_OUT_OF_RANGE.to_string());
                }
                let db_u32 =
                    u32::try_from(db_id).map_err(|_| errors::DB_INDEX_OUT_OF_RANGE.to_string())?;
                destination_db = Some(db_u32);
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Copy {
        source,
        destination,
        destination_db,
        replace,
    }))
}

pub(in crate::resp) fn parse_delex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() != 2 && args.len() != 4 {
        return Err(arity_error("delex"));
    }
    let key = args[1].clone();
    let condition = if args.len() == 4 {
        let op = String::from_utf8_lossy(&args[2]).to_uppercase();
        match op.as_str() {
            "IFEQ" | "IFNE" | "IFDEQ" | "IFDNE" | "IFGT" | "IFLT" => {
                let expected = args[3].clone();
                Some((op, expected))
            }
            _ => return Err("Invalid condition for 'delex' command".to_string()),
        }
    } else {
        None
    };
    Ok(Some(Command::Delex { key, condition }))
}

pub(in crate::resp) fn parse_scan(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "scan")?;
    let cursor: u64 = std::str::from_utf8(&args[1])
        .map_err(|_| errors::NOT_INTEGER)?
        .parse()
        .map_err(|_| errors::NOT_INTEGER)?;
    let mut pattern = None;
    let mut count = None;
    let mut key_type = None;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "MATCH" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                pattern = Some(args[i + 1].clone());
                i += 2;
            }
            "COUNT" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let cnt: usize = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                count = Some(cnt);
                i += 2;
            }
            "TYPE" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                key_type = Some(args[i + 1].clone());
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Scan {
        cursor,
        pattern,
        count,
        key_type,
    }))
}

pub(in crate::resp) fn parse_restore(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    if args.len() < 4 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let key = args[1].clone();
    let ttl_ms: u64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER)?
        .parse()
        .map_err(|_| errors::NOT_INTEGER)?;
    let serialized = args[3].clone();
    let mut replace = false;
    let mut absttl = false;
    let mut asking = cmd_name == "RESTORE-ASKING";
    let mut idletime = None;
    let mut freq = None;
    let mut i = 4;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "REPLACE" => {
                replace = true;
                i += 1;
            }
            "ABSTTL" => {
                absttl = true;
                i += 1;
            }
            "ASKING" => {
                asking = true;
                i += 1;
            }
            // As in Redis, IDLETIME and FREQ exclude each other.
            "IDLETIME" if i + 1 < args.len() && freq.is_none() => {
                let v: i64 = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or(errors::NOT_INTEGER)?;
                if v < 0 {
                    return Err("Invalid IDLETIME value, must be >= 0".to_string());
                }
                idletime = Some(v as u64);
                i += 2;
            }
            "FREQ" if i + 1 < args.len() && idletime.is_none() => {
                let v: i64 = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or(errors::NOT_INTEGER)?;
                if !(0..=255).contains(&v) {
                    return Err("Invalid FREQ value, must be >= 0 and <= 255".to_string());
                }
                freq = Some(v as u8);
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Restore {
        key,
        ttl_ms,
        serialized,
        replace,
        absttl,
        asking,
        idletime,
        freq,
    }))
}

pub(in crate::resp) fn parse_xcfgset(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "xcfgset")?;
    if args.len() == 2 {
        return Err("ERR At least one parameter must be specified for XCFGSET".to_string());
    }
    let key = args[1].clone();
    let mut duration = None;
    let mut maxsize = None;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "IDMP-DURATION" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let s = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| "ERR value is not an integer or out of range")?;
                if s.starts_with("00") || s.contains('.') {
                    return Err("ERR value is not an integer or out of range".to_string());
                }
                let val: i64 = s
                    .parse()
                    .map_err(|_| "ERR value is not an integer or out of range")?;
                if !(1..=86400).contains(&val) {
                    return Err("ERR IDMP-DURATION must be between 1 and 86400".to_string());
                }
                duration = Some(val as u64);
                i += 2;
            }
            "IDMP-MAXSIZE" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let s = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| "ERR value is not an integer or out of range")?;
                if s.starts_with("00") || s.contains('.') {
                    return Err("ERR value is not an integer or out of range".to_string());
                }
                let val: i64 = s
                    .parse()
                    .map_err(|_| "ERR value is not an integer or out of range")?;
                if !(1..=10000).contains(&val) {
                    return Err("ERR IDMP-MAXSIZE must be between 1 and 10000".to_string());
                }
                maxsize = Some(val as usize);
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Xcfgset {
        key,
        duration,
        maxsize,
    }))
}

pub(in crate::resp) fn parse_xdelex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "xdelex")?;
    let key = args[1].clone();
    let mut strategy = crate::table::StreamTrimStrategy::KeepRef;
    let mut strategy_seen = false;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "KEEPREF" => {
                if strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                strategy = crate::table::StreamTrimStrategy::KeepRef;
                strategy_seen = true;
                i += 1;
            }
            "DELREF" => {
                if strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                strategy = crate::table::StreamTrimStrategy::DelRef;
                strategy_seen = true;
                i += 1;
            }
            "ACKED" => {
                if strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                strategy = crate::table::StreamTrimStrategy::Acked;
                strategy_seen = true;
                i += 1;
            }
            "IDS" => {
                i += 1;
                break;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    if i >= args.len() {
        return Err(errors::SYNTAX.to_string());
    }
    let numids_i: i64 = std::str::from_utf8(&args[i])
        .map_err(|_| "ERR Number of IDs must be a positive integer")?
        .parse()
        .map_err(|_| "ERR Number of IDs must be a positive integer")?;
    if numids_i <= 0 {
        return Err("ERR Number of IDs must be a positive integer".to_string());
    }
    let numids = numids_i as usize;
    i += 1;
    let remaining = args.len() - i;
    if numids > remaining {
        return Err("ERR The `numids` parameter must match the number of arguments".to_string());
    }
    if numids < remaining {
        return Err(errors::SYNTAX.to_string());
    }
    let mut ids = Vec::with_capacity(numids);
    for arg in &args[i..] {
        let s = std::str::from_utf8(arg)
            .map_err(|_| "Invalid stream ID specified as stream command argument")?;
        let id = crate::table::StreamId::parse_exact(s).map_err(|e| e.to_string())?;
        ids.push(id);
    }
    Ok(Some(Command::Xdelex { key, strategy, ids }))
}

pub(in crate::resp) fn parse_xackdel(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "xackdel")?;
    let key = args[1].clone();
    let group = args[2].clone();
    let mut strategy = crate::table::StreamTrimStrategy::KeepRef;
    let mut strategy_seen = false;
    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "KEEPREF" => {
                if strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                strategy = crate::table::StreamTrimStrategy::KeepRef;
                strategy_seen = true;
                i += 1;
            }
            "DELREF" => {
                if strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                strategy = crate::table::StreamTrimStrategy::DelRef;
                strategy_seen = true;
                i += 1;
            }
            "ACKED" => {
                if strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                strategy = crate::table::StreamTrimStrategy::Acked;
                strategy_seen = true;
                i += 1;
            }
            "IDS" => {
                i += 1;
                break;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    if i >= args.len() {
        return Err(errors::SYNTAX.to_string());
    }
    let numids_i: i64 = std::str::from_utf8(&args[i])
        .map_err(|_| "ERR Number of IDs must be a positive integer")?
        .parse()
        .map_err(|_| "ERR Number of IDs must be a positive integer")?;
    if numids_i <= 0 {
        return Err("ERR Number of IDs must be a positive integer".to_string());
    }
    let numids = numids_i as usize;
    i += 1;
    let remaining = args.len() - i;
    if numids > remaining {
        return Err("ERR The `numids` parameter must match the number of arguments".to_string());
    }
    if numids < remaining {
        return Err(errors::SYNTAX.to_string());
    }
    let mut ids = Vec::with_capacity(numids);
    for arg in &args[i..] {
        let s = std::str::from_utf8(arg)
            .map_err(|_| "Invalid stream ID specified as stream command argument")?;
        let id = crate::table::StreamId::parse_exact(s).map_err(|e| e.to_string())?;
        ids.push(id);
    }
    Ok(Some(Command::Xackdel {
        key,
        group,
        strategy,
        ids,
    }))
}

pub(in crate::resp) fn parse_xidmprecord(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 5, "xidmprecord")?;
    let key = args[1].clone();
    let pid = args[2].clone();
    let iid = args[3].clone();
    let id_raw = args[4].clone();
    Ok(Some(Command::Xidmprecord {
        key,
        pid,
        iid,
        id_raw,
    }))
}

pub(in crate::resp) fn parse_xnack(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 7, "xnack")?;
    let key = args[1].clone();
    let group = args[2].clone();
    let mut mode = None;
    let mut ids = None;
    let mut retrycount = None;
    let mut force = false;

    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "SILENT" => {
                if mode.is_some() {
                    return Err(format!("ERR Unrecognized XNACK option '{}'", opt));
                }
                mode = Some(XnackMode::Silent);
                i += 1;
            }
            "FAIL" => {
                if mode.is_some() {
                    return Err(format!("ERR Unrecognized XNACK option '{}'", opt));
                }
                mode = Some(XnackMode::Fail);
                i += 1;
            }
            "FATAL" => {
                if mode.is_some() {
                    return Err(format!("ERR Unrecognized XNACK option '{}'", opt));
                }
                mode = Some(XnackMode::Fatal);
                i += 1;
            }
            "FORCE" => {
                force = true;
                i += 1;
            }
            "RETRYCOUNT" => {
                if i + 1 >= args.len() {
                    if ids.is_none() {
                        return Err(arity_error("xnack"));
                    }
                    return Err("ERR Unrecognized XNACK option 'RETRYCOUNT'".to_string());
                }
                let s = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| "ERR value is not an integer or out of range")?;
                if s.starts_with('-') {
                    if let Ok(rc_i) = s.parse::<i64>()
                        && rc_i < 0
                    {
                        return Err("ERR Invalid RETRYCOUNT value, must be >= 0".to_string());
                    }
                    return Err("ERR value is not an integer or out of range".to_string());
                }
                match s.parse::<usize>() {
                    Ok(rc) => {
                        retrycount = Some(rc);
                        i += 2;
                    }
                    Err(_) => {
                        return Err("ERR value is not an integer or out of range".to_string());
                    }
                }
            }
            "IDS" => {
                if i + 1 >= args.len() {
                    return Err(arity_error("xnack"));
                }
                let numids_i: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| "ERR numids must be a positive integer")?
                    .parse()
                    .map_err(|_| "ERR numids must be a positive integer")?;
                if numids_i <= 0 {
                    return Err("ERR numids must be a positive integer".to_string());
                }
                let numids = numids_i as usize;
                i += 2;
                let remaining = args.len() - i;
                if remaining < numids {
                    return Err("ERR number of IDs doesn't match numids".to_string());
                }
                let mut parsed_ids = Vec::with_capacity(numids);
                for id_arg in &args[i..i + numids] {
                    let s = std::str::from_utf8(id_arg).map_err(
                        |_| "ERR Invalid stream ID specified as stream command argument",
                    )?;
                    let id = crate::table::StreamId::parse_exact(s).map_err(
                        |_| "ERR Invalid stream ID specified as stream command argument",
                    )?;
                    parsed_ids.push(id);
                }
                ids = Some(parsed_ids);
                i += numids;
            }
            _ => {
                if mode.is_none() && i == 3 {
                    return Err("ERR mode must be SILENT, FAIL, or FATAL".to_string());
                }
                return Err(format!(
                    "ERR Unrecognized XNACK option '{}'",
                    String::from_utf8_lossy(&args[i])
                ));
            }
        }
    }

    let mode = match mode {
        Some(m) => m,
        None => return Err("ERR mode must be SILENT, FAIL, or FATAL".to_string()),
    };
    let ids = match ids {
        Some(id_list) => id_list,
        None => return Err("ERR syntax error, expected IDS keyword".to_string()),
    };

    Ok(Some(Command::Xnack {
        key,
        group,
        mode,
        ids,
        retrycount,
        force,
    }))
}

pub(in crate::resp) fn parse_lmovem(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "lmovem")?;
    if args.len() != 5 && args.len() != 8 {
        return Err(errors::SYNTAX.to_string());
    }
    let from_str = String::from_utf8_lossy(&args[3]).to_uppercase();
    let where_from = match from_str.as_str() {
        "LEFT" => crate::table::ListDirection::Left,
        "RIGHT" => crate::table::ListDirection::Right,
        _ => return Err(errors::SYNTAX.to_string()),
    };
    let to_str = String::from_utf8_lossy(&args[4]).to_uppercase();
    let where_to = match to_str.as_str() {
        "LEFT" => crate::table::ListDirection::Left,
        "RIGHT" => crate::table::ListDirection::Right,
        _ => return Err(errors::SYNTAX.to_string()),
    };
    let (mode, count, ordering) = parse_lmovem_trailer(&args[5..])?;
    let raw_tokens = if args.len() == 8 {
        Some([
            args[3].clone(),
            args[4].clone(),
            args[5].clone(),
            args[7].clone(),
        ])
    } else {
        Some([
            args[3].clone(),
            args[4].clone(),
            Bytes::from_static(b"count"),
            Bytes::from_static(b"bulk"),
        ])
    };
    Ok(Some(Command::Lmovem {
        source: args[1].clone(),
        destination: args[2].clone(),
        where_from,
        where_to,
        mode,
        count,
        ordering,
        raw_tokens: raw_tokens.map(Box::new),
    }))
}

pub(in crate::resp) fn parse_blmovem(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 6, "blmovem")?;
    if args.len() != 6 && args.len() != 9 {
        return Err(errors::SYNTAX.to_string());
    }
    let from_str = String::from_utf8_lossy(&args[3]).to_uppercase();
    let where_from = match from_str.as_str() {
        "LEFT" => crate::table::ListDirection::Left,
        "RIGHT" => crate::table::ListDirection::Right,
        _ => return Err(errors::SYNTAX.to_string()),
    };
    let to_str = String::from_utf8_lossy(&args[4]).to_uppercase();
    let where_to = match to_str.as_str() {
        "LEFT" => crate::table::ListDirection::Left,
        "RIGHT" => crate::table::ListDirection::Right,
        _ => return Err(errors::SYNTAX.to_string()),
    };
    let timeout: f64 = std::str::from_utf8(&args[5])
        .map_err(|_| "timeout is not a float or out of range".to_string())?
        .parse()
        .map_err(|_| "timeout is not a float or out of range".to_string())?;
    if timeout < 0.0 || timeout.is_nan() {
        return Err("timeout is negative".to_string());
    }
    if timeout > (i64::MAX / 1000) as f64 {
        return Err("timeout is out of range".to_string());
    }
    let (mode, count, ordering) = parse_lmovem_trailer(&args[6..])?;
    Ok(Some(Command::Blmovem {
        source: args[1].clone(),
        destination: args[2].clone(),
        where_from,
        where_to,
        timeout,
        mode,
        count,
        ordering,
    }))
}

pub(in crate::resp) fn parse_sort(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    if args.len() < 2 {
        return Err(arity_error(&cmd_name.to_ascii_lowercase()));
    }
    let readonly = cmd_name == "SORT_RO";
    let key = args[1].clone();
    let mut desc = false;
    let mut alpha = false;
    let mut store = None;
    let mut limit = None;
    let mut by = None;
    let mut get = Vec::new();
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "ASC" => {
                desc = false;
                i += 1;
            }
            "DESC" => {
                desc = true;
                i += 1;
            }
            "ALPHA" => {
                alpha = true;
                i += 1;
            }
            "LIMIT" => {
                if i + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let offset: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                let count: i64 = std::str::from_utf8(&args[i + 2])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                limit = Some((offset, count));
                i += 3;
            }
            "STORE" => {
                if readonly {
                    return Err(errors::SYNTAX.to_string());
                }
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                store = Some(args[i + 1].clone());
                i += 2;
            }
            "BY" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                by = Some(args[i + 1].clone());
                i += 2;
            }
            "GET" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                get.push(args[i + 1].clone());
                i += 2;
            }
            _ => {
                return Err(errors::SYNTAX.to_string());
            }
        }
    }
    Ok(Some(Command::Sort {
        key,
        desc,
        alpha,
        store,
        limit,
        by,
        get,
        readonly,
    }))
}

pub(in crate::resp) fn parse_increx(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "increx")?;
    let key = args[1].clone();
    let mut seen_byint = false;
    let mut seen_byfloat = false;
    let mut seen_lbound = false;
    let mut seen_ubound = false;
    let mut seen_saturate = false;
    let mut seen_expire = false;
    let mut seen_persist = false;
    let mut seen_enx = false;

    let mut byint_val: Option<i64> = None;
    let mut byfloat_val: Option<f64> = None;
    let mut lbound_raw: Option<Bytes> = None;
    let mut ubound_raw: Option<Bytes> = None;
    let mut expire_opt: Option<IncrexExpire> = None;

    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "BYINT" => {
                if seen_byint || seen_byfloat {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_byint = true;
                i += 1;
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let s = std::str::from_utf8(&args[i])
                    .map_err(|_| "Increment is not an integer or out of range".to_string())?;
                let val = s
                    .parse::<i64>()
                    .map_err(|_| "Increment is not an integer or out of range".to_string())?;
                byint_val = Some(val);
            }
            "BYFLOAT" => {
                if seen_byint || seen_byfloat {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_byfloat = true;
                i += 1;
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let s = std::str::from_utf8(&args[i])
                    .map_err(|_| "Increment is not a valid float".to_string())?;
                if s.eq_ignore_ascii_case("inf")
                    || s.eq_ignore_ascii_case("+inf")
                    || s.eq_ignore_ascii_case("-inf")
                {
                    return Err("ERR BYFLOAT increment cannot be Infinity".to_string());
                }
                let val = parse_redis_f64(s)
                    .ok_or_else(|| "Increment is not a valid float".to_string())?;
                if val.is_nan() || val.is_infinite() {
                    return Err("Increment is not a valid float".to_string());
                }
                byfloat_val = Some(val);
            }
            "LBOUND" => {
                if seen_lbound {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_lbound = true;
                i += 1;
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                lbound_raw = Some(args[i].clone());
            }
            "UBOUND" => {
                if seen_ubound {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_ubound = true;
                i += 1;
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                ubound_raw = Some(args[i].clone());
            }
            "SATURATE" => {
                if seen_saturate {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_saturate = true;
            }
            "EX" => {
                if seen_expire || seen_persist {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_expire = true;
                i += 1;
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let s =
                    std::str::from_utf8(&args[i]).map_err(|_| errors::NOT_INTEGER.to_string())?;
                let val = s
                    .parse::<i64>()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                if val <= 0 {
                    return Err("invalid expire time in 'increx' command".to_string());
                }
                expire_opt = Some(IncrexExpire::Ex(val as u64));
            }
            "PX" => {
                if seen_expire || seen_persist {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_expire = true;
                i += 1;
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let s =
                    std::str::from_utf8(&args[i]).map_err(|_| errors::NOT_INTEGER.to_string())?;
                let val = s
                    .parse::<i64>()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                if val <= 0 {
                    return Err("invalid expire time in 'increx' command".to_string());
                }
                expire_opt = Some(IncrexExpire::Px(val as u64));
            }
            "EXAT" => {
                if seen_expire || seen_persist {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_expire = true;
                i += 1;
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let s =
                    std::str::from_utf8(&args[i]).map_err(|_| errors::NOT_INTEGER.to_string())?;
                let val = s
                    .parse::<i64>()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                if val <= 0 {
                    return Err("invalid expire time in 'increx' command".to_string());
                }
                expire_opt = Some(IncrexExpire::Exat(val as u64));
            }
            "PXAT" => {
                if seen_expire || seen_persist {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_expire = true;
                i += 1;
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let s =
                    std::str::from_utf8(&args[i]).map_err(|_| errors::NOT_INTEGER.to_string())?;
                let val = s
                    .parse::<i64>()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                if val <= 0 {
                    return Err("invalid expire time in 'increx' command".to_string());
                }
                expire_opt = Some(IncrexExpire::Pxat(val as u64));
            }
            "PERSIST" => {
                if seen_expire || seen_persist || seen_enx {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_persist = true;
                expire_opt = Some(IncrexExpire::Persist);
            }
            "ENX" => {
                if seen_enx || seen_persist {
                    return Err(errors::SYNTAX.to_string());
                }
                seen_enx = true;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
        i += 1;
    }

    if seen_enx && !seen_expire {
        return Err("ENX flag requires an expiration".to_string());
    }

    if seen_byfloat {
        let increment = IncrexIncrement::Float(byfloat_val.unwrap());
        let lbound = if let Some(raw) = lbound_raw {
            let s = std::str::from_utf8(&raw)
                .map_err(|_| "Increment is not a valid float".to_string())?;
            let val =
                parse_redis_f64(s).ok_or_else(|| "Increment is not a valid float".to_string())?;
            if val.is_nan() || val.is_infinite() {
                return Err("Increment is not a valid float".to_string());
            }
            Some(IncrexBound::Float(val))
        } else {
            None
        };
        let ubound = if let Some(raw) = ubound_raw {
            let s = std::str::from_utf8(&raw)
                .map_err(|_| "Increment is not a valid float".to_string())?;
            let val =
                parse_redis_f64(s).ok_or_else(|| "Increment is not a valid float".to_string())?;
            if val.is_nan() || val.is_infinite() {
                return Err("Increment is not a valid float".to_string());
            }
            Some(IncrexBound::Float(val))
        } else {
            None
        };
        if let (Some(IncrexBound::Float(lb)), Some(IncrexBound::Float(ub))) = (lbound, ubound)
            && lb > ub
        {
            return Err("LBOUND can't be greater than UBOUND".to_string());
        }
        Ok(Some(Command::Increx {
            key,
            increment,
            lbound,
            ubound,
            saturate: seen_saturate,
            expire: expire_opt,
            enx: seen_enx,
        }))
    } else {
        let delta = byint_val.unwrap_or(1);
        let increment = IncrexIncrement::Int(delta);
        let lbound = if let Some(raw) = lbound_raw {
            let s = std::str::from_utf8(&raw).map_err(|_| errors::NOT_INTEGER.to_string())?;
            let val = s
                .parse::<i64>()
                .map_err(|_| errors::NOT_INTEGER.to_string())?;
            Some(IncrexBound::Int(val))
        } else {
            None
        };
        let ubound = if let Some(raw) = ubound_raw {
            let s = std::str::from_utf8(&raw).map_err(|_| errors::NOT_INTEGER.to_string())?;
            let val = s
                .parse::<i64>()
                .map_err(|_| errors::NOT_INTEGER.to_string())?;
            Some(IncrexBound::Int(val))
        } else {
            None
        };
        if let (Some(IncrexBound::Int(lb)), Some(IncrexBound::Int(ub))) = (lbound, ubound)
            && lb > ub
        {
            return Err("LBOUND can't be greater than UBOUND".to_string());
        }
        Ok(Some(Command::Increx {
            key,
            increment,
            lbound,
            ubound,
            saturate: seen_saturate,
            expire: expire_opt,
            enx: seen_enx,
        }))
    }
}

pub(in crate::resp) fn parse_vadd(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "vadd")?;
    let key = args[1].clone();
    let second_upper = String::from_utf8_lossy(&args[2]).to_ascii_uppercase();
    if second_upper == "REDUCE" || second_upper == "FP32" || second_upper == "VALUES" {
        let mut i = 2;
        let mut reduce = None;
        if String::from_utf8_lossy(&args[i]).eq_ignore_ascii_case("REDUCE") {
            if i + 1 >= args.len() {
                return Err(errors::SYNTAX.to_string());
            }
            let d: usize = std::str::from_utf8(&args[i + 1])
                .map_err(|_| errors::NOT_INTEGER)?
                .parse()
                .map_err(|_| errors::NOT_INTEGER)?;
            if d == 0 {
                return Err("Projection dimension must be > 0".to_string());
            }
            reduce = Some(d);
            i += 2;
        }
        if i >= args.len() {
            return Err(errors::SYNTAX.to_string());
        }
        let fmt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
        let vector = if fmt == "FP32" {
            if i + 1 >= args.len() {
                return Err(errors::SYNTAX.to_string());
            }
            let blob = &args[i + 1];
            if blob.is_empty() || !blob.len().is_multiple_of(4) {
                return Err("Invalid FP32 vector blob length".to_string());
            }
            let mut v = Vec::with_capacity(blob.len() / 4);
            for chunk in blob.as_chunks::<4>().0 {
                let f = f32::from_le_bytes(*chunk);
                if !f.is_finite() {
                    return Err("Vector contains NaN or Inf".to_string());
                }
                v.push(f);
            }
            i += 2;
            v
        } else if fmt == "VALUES" {
            if i + 1 >= args.len() {
                return Err(errors::SYNTAX.to_string());
            }
            let num: usize = std::str::from_utf8(&args[i + 1])
                .map_err(|_| errors::NOT_INTEGER)?
                .parse()
                .map_err(|_| errors::NOT_INTEGER)?;
            if num == 0 || num > args.len() - (i + 2) {
                return Err(errors::SYNTAX.to_string());
            }
            let mut v = Vec::with_capacity(num);
            for a in &args[i + 2..i + 2 + num] {
                let f: f32 = std::str::from_utf8(a)
                    .map_err(|_| "not a valid float")?
                    .parse()
                    .map_err(|_| "not a valid float")?;
                if !f.is_finite() {
                    return Err("Vector contains NaN or Inf".to_string());
                }
                v.push(f);
            }
            i += 2 + num;
            v
        } else {
            return Err(errors::SYNTAX.to_string());
        };
        // Same limits as Redis vector sets; REDUCE also bounds the projection
        // matrix, which is input dim x reduced dim floats.
        if vector.len() > crate::vector::MAX_VECTOR_DIM || reduce.is_some_and(|r| r > vector.len())
        {
            return Err("invalid vector specification".to_string());
        }
        if reduce.is_some_and(|r| r * vector.len() > crate::vector::MAX_PROJECTION_ENTRIES) {
            return Err(format!(
                "REDUCE projection too large: input dim x reduced dim must be <= {}",
                crate::vector::MAX_PROJECTION_ENTRIES
            ));
        }
        if i >= args.len() {
            return Err(arity_error("vadd"));
        }
        let element = args[i].clone();
        i += 1;
        let mut cas = false;
        let mut quant = None;
        let mut ef = None;
        let mut setattr = None;
        let mut m = None;
        let mut tiered = false;
        while i < args.len() {
            let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
            match opt.as_str() {
                "CAS" => {
                    cas = true;
                    i += 1;
                }
                "TIERED" => {
                    tiered = true;
                    i += 1;
                }
                "NOQUANT" => {
                    quant = Some(crate::vector::VQuant::NoQuant);
                    i += 1;
                }
                "Q8" => {
                    quant = Some(crate::vector::VQuant::Q8);
                    i += 1;
                }
                "BIN" => {
                    quant = Some(crate::vector::VQuant::Bin);
                    i += 1;
                }
                "EF" => {
                    if i + 1 >= args.len() {
                        return Err(errors::SYNTAX.to_string());
                    }
                    let val: usize = std::str::from_utf8(&args[i + 1])
                        .map_err(|_| errors::NOT_INTEGER)?
                        .parse()
                        .map_err(|_| errors::NOT_INTEGER)?;
                    if val > crate::vector::MAX_VSET_EF {
                        return Err("invalid EF".to_string());
                    }
                    ef = Some(val.max(1));
                    i += 2;
                }
                "SETATTR" => {
                    if i + 1 >= args.len() {
                        return Err(errors::SYNTAX.to_string());
                    }
                    let s = std::str::from_utf8(&args[i + 1])
                        .map_err(|_| "Invalid JSON attributes")?
                        .to_string();
                    if !s.trim().is_empty()
                        && serde_json::from_str::<serde_json::Value>(&s).is_err()
                    {
                        return Err("Invalid JSON in SETATTR".to_string());
                    }
                    setattr = Some(s);
                    i += 2;
                }
                "M" => {
                    if i + 1 >= args.len() {
                        return Err(errors::SYNTAX.to_string());
                    }
                    let val: usize = std::str::from_utf8(&args[i + 1])
                        .map_err(|_| errors::NOT_INTEGER)?
                        .parse()
                        .map_err(|_| errors::NOT_INTEGER)?;
                    if val < 2 {
                        return Err("M must be >= 2".to_string());
                    }
                    if val > crate::vector::MAX_HNSW_M {
                        return Err("invalid M".to_string());
                    }
                    m = Some(val);
                    i += 2;
                }
                _ => return Err(errors::SYNTAX.to_string()),
            }
        }
        let quantize = quant.unwrap_or(crate::vector::VQuant::Q8) == crate::vector::VQuant::Q8;
        Ok(Some(Command::Vadd {
            key,
            element,
            vector,
            metric: None,
            quantize,
            pq: false,
            tiered,
            reduce,
            quant,
            ef,
            setattr,
            m,
            cas,
            is_redis_vset: true,
        }))
    } else {
        let element = args[2].clone();
        let mut vector = Vec::with_capacity(args.len() - 3);
        let mut metric = None;
        let mut quantize = false;
        let mut pq = false;
        let mut tiered = false;
        for a in &args[3..] {
            let s = String::from_utf8_lossy(a).to_uppercase();
            if s == "QUANTIZE" || s == "SQ8" {
                quantize = true;
            } else if s == "PQ" {
                pq = true;
            } else if s == "TIERED" {
                tiered = true;
            } else if let Ok(m) = s.parse::<crate::vector::VectorMetric>() {
                metric = Some(m);
            } else {
                let val: f32 = s.parse().map_err(|_| "not a valid float")?;
                vector.push(val);
            }
        }
        Ok(Some(Command::Vadd {
            key,
            element,
            vector,
            metric,
            quantize,
            pq,
            tiered,
            reduce: None,
            quant: None,
            ef: None,
            setattr: None,
            m: None,
            cas: false,
            is_redis_vset: false,
        }))
    }
}

pub(in crate::resp) fn parse_vquery(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "vquery")?;
    let key = args[1].clone();
    let k: usize = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER)?
        .parse()
        .map_err(|_| errors::NOT_INTEGER)?;
    let mut query = Vec::with_capacity(args.len() - 3);
    let mut rerank = false;
    for a in &args[3..] {
        let s = String::from_utf8_lossy(a).to_uppercase();
        if s == "RERANK" {
            rerank = true;
        } else {
            let val: f32 = s.parse().map_err(|_| "not a valid float")?;
            query.push(val);
        }
    }
    Ok(Some(Command::Vquery {
        key,
        k,
        query,
        rerank,
    }))
}

pub(in crate::resp) fn parse_vsim(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "vsim")?;
    let key = args[1].clone();
    let mode = String::from_utf8_lossy(&args[2]).to_ascii_uppercase();
    if mode == "ELE" || mode == "FP32" || mode == "VALUES" {
        let mut i = 2;
        let target = if mode == "ELE" {
            let elem = args[3].clone();
            i += 2;
            VsimTarget::Element(elem)
        } else if mode == "FP32" {
            let blob = &args[3];
            if blob.is_empty() || !blob.len().is_multiple_of(4) {
                return Err("Invalid FP32 vector blob length".to_string());
            }
            let mut v = Vec::with_capacity(blob.len() / 4);
            for chunk in blob.as_chunks::<4>().0 {
                let f = f32::from_le_bytes(*chunk);
                if !f.is_finite() {
                    return Err("Vector contains NaN or Inf".to_string());
                }
                v.push(f);
            }
            i += 2;
            VsimTarget::Vector(v)
        } else {
            let num: usize = std::str::from_utf8(&args[3])
                .map_err(|_| errors::NOT_INTEGER)?
                .parse()
                .map_err(|_| errors::NOT_INTEGER)?;
            if num == 0 || num > args.len() - (i + 2) {
                return Err(errors::SYNTAX.to_string());
            }
            let mut v = Vec::with_capacity(num);
            for a in &args[i + 2..i + 2 + num] {
                let f: f32 = std::str::from_utf8(a)
                    .map_err(|_| "not a valid float")?
                    .parse()
                    .map_err(|_| "not a valid float")?;
                if !f.is_finite() {
                    return Err("Vector contains NaN or Inf".to_string());
                }
                v.push(f);
            }
            i += 2 + num;
            VsimTarget::Vector(v)
        };
        let mut with_scores = false;
        let mut with_attribs = false;
        let mut count = 10usize;
        let mut epsilon = None;
        let mut ef = None;
        let mut filter = None;
        let mut filter_ef = None;
        let mut truth = false;
        let mut no_thread = false;
        while i < args.len() {
            let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
            match opt.as_str() {
                "WITHSCORES" => {
                    with_scores = true;
                    i += 1;
                }
                "WITHATTRIBS" => {
                    with_attribs = true;
                    i += 1;
                }
                "COUNT" => {
                    if i + 1 >= args.len() {
                        return Err(errors::SYNTAX.to_string());
                    }
                    let c: usize = std::str::from_utf8(&args[i + 1])
                        .map_err(|_| errors::NOT_INTEGER)?
                        .parse()
                        .map_err(|_| errors::NOT_INTEGER)?;
                    if c == 0 {
                        return Err("COUNT must be > 0".to_string());
                    }
                    count = c;
                    i += 2;
                }
                "EPSILON" => {
                    if i + 1 >= args.len() {
                        return Err(errors::SYNTAX.to_string());
                    }
                    let ep: f32 = std::str::from_utf8(&args[i + 1])
                        .map_err(|_| "not a valid float")?
                        .parse()
                        .map_err(|_| "not a valid float")?;
                    if !(0.0..=1.0).contains(&ep) {
                        return Err("EPSILON must be between 0 and 1".to_string());
                    }
                    epsilon = Some(ep);
                    i += 2;
                }
                "EF" => {
                    if i + 1 >= args.len() {
                        return Err(errors::SYNTAX.to_string());
                    }
                    let val: usize = std::str::from_utf8(&args[i + 1])
                        .map_err(|_| errors::NOT_INTEGER)?
                        .parse()
                        .map_err(|_| errors::NOT_INTEGER)?;
                    if val > crate::vector::MAX_VSET_EF {
                        return Err("invalid EF".to_string());
                    }
                    ef = Some(val.max(1));
                    i += 2;
                }
                "FILTER" => {
                    if i + 1 >= args.len() {
                        return Err(errors::SYNTAX.to_string());
                    }
                    let expr = std::str::from_utf8(&args[i + 1])
                        .map_err(|_| "Invalid FILTER expression")?
                        .to_string();
                    crate::vector::validate_vset_filter(&expr)?;
                    filter = Some(expr);
                    i += 2;
                }
                "FILTER-EF" => {
                    if i + 1 >= args.len() {
                        return Err(errors::SYNTAX.to_string());
                    }
                    let val: usize = std::str::from_utf8(&args[i + 1])
                        .map_err(|_| errors::NOT_INTEGER)?
                        .parse()
                        .map_err(|_| errors::NOT_INTEGER)?;
                    filter_ef = Some(val.max(1));
                    i += 2;
                }
                "TRUTH" => {
                    truth = true;
                    i += 1;
                }
                "NOTHREAD" => {
                    no_thread = true;
                    i += 1;
                }
                _ => return Err(errors::SYNTAX.to_string()),
            }
        }
        Ok(Some(Command::Vsim {
            key,
            target,
            with_scores,
            with_attribs,
            count,
            epsilon,
            ef,
            filter,
            filter_ef,
            truth,
            no_thread,
        }))
    } else {
        let k1 = args[2].clone();
        let k2 = args[3].clone();
        let metric = if args.len() > 4 {
            let s = String::from_utf8_lossy(&args[4]);
            s.parse::<crate::vector::VectorMetric>().ok()
        } else {
            None
        };
        Ok(Some(Command::Vdist {
            key,
            k1,
            k2,
            metric,
        }))
    }
}

pub(in crate::resp) fn parse_vemb(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() != 3 && args.len() != 4 {
        return Err(arity_error("vemb"));
    }
    let raw = if args.len() == 4 {
        if !String::from_utf8_lossy(&args[3]).eq_ignore_ascii_case("RAW") {
            return Err(errors::SYNTAX.to_string());
        }
        true
    } else {
        false
    };
    Ok(Some(Command::Vemb {
        key: args[1].clone(),
        element: args[2].clone(),
        raw,
    }))
}

pub(in crate::resp) fn parse_vlinks(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() != 3 && args.len() != 4 {
        return Err(arity_error("vlinks"));
    }
    let with_scores = if args.len() == 4 {
        if !String::from_utf8_lossy(&args[3]).eq_ignore_ascii_case("WITHSCORES") {
            return Err(errors::SYNTAX.to_string());
        }
        true
    } else {
        false
    };
    Ok(Some(Command::Vlinks {
        key: args[1].clone(),
        element: args[2].clone(),
        with_scores,
    }))
}

pub(in crate::resp) fn parse_vrandmember(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() != 2 && args.len() != 3 {
        return Err(arity_error("vrandmember"));
    }
    let count = if args.len() == 3 {
        Some(parse_random_count(&args[2])?)
    } else {
        None
    };
    Ok(Some(Command::Vrandmember {
        key: args[1].clone(),
        count,
    }))
}

pub(in crate::resp) fn parse_vsetattr(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "vsetattr")?;
    let attr = std::str::from_utf8(&args[3])
        .map_err(|_| "Invalid JSON attributes")?
        .to_string();
    if !attr.trim().is_empty() && serde_json::from_str::<serde_json::Value>(&attr).is_err() {
        return Err("Invalid JSON in VSETATTR".to_string());
    }
    Ok(Some(Command::Vsetattr {
        key: args[1].clone(),
        element: args[2].clone(),
        attr,
    }))
}
