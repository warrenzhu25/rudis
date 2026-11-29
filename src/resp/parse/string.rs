use crate::resp::*;

pub(in crate::resp) fn parse_getex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "getex")?;
    let key = args[1].clone();
    let mut expire_in = None;
    let mut persist = false;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "EX" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let sec: i64 = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                if !((i64::MIN / 1000)..=(i64::MAX / 1000)).contains(&sec)
                    || (sec > 0 && (sec as i128 * 1000) > (i64::MAX - now_ms) as i128)
                {
                    return Err("invalid expire time in 'getex' command".to_string());
                }
                expire_in = Some(if sec <= 0 {
                    Duration::ZERO
                } else {
                    Duration::from_secs(sec as u64)
                });
                i += 2;
            }
            "PX" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ms: i64 = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                if ms > 0 && ms > i64::MAX - now_ms {
                    return Err("invalid expire time in 'getex' command".to_string());
                }
                expire_in = Some(if ms <= 0 {
                    Duration::ZERO
                } else {
                    Duration::from_millis(ms as u64)
                });
                i += 2;
            }
            "EXAT" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ts: i64 = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
                if !((i64::MIN / 1000)..=(i64::MAX / 1000)).contains(&ts) {
                    return Err("invalid expire time in 'getex' command".to_string());
                }
                let now_unix = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs() as i64)
                    .unwrap_or(0);
                let dur = if ts <= now_unix {
                    Duration::ZERO
                } else {
                    until_unix_ms(ts as i128 * 1000)
                };
                expire_in = Some(dur);
                i += 2;
            }
            "PXAT" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ts_ms: i64 = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
                let now_unix_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                let dur = if ts_ms <= now_unix_ms {
                    Duration::ZERO
                } else {
                    until_unix_ms(ts_ms as i128)
                };
                expire_in = Some(dur);
                i += 2;
            }
            "PERSIST" => {
                persist = true;
                i += 1;
            }
            _ => {
                return Err(errors::SYNTAX.to_string());
            }
        }
    }
    Ok(Some(Command::Getex {
        key,
        expire_in,
        persist,
    }))
}

#[inline]
pub(in crate::resp) fn parse_set(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "set")?;
    let mut expire_in = None;
    let mut condition = SetCondition::None;
    let mut get = false;
    let mut keepttl = false;
    let mut past_expired = false;
    let mut has_expiry = false;

    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "NX" => {
                if condition != SetCondition::None {
                    return Err(errors::SYNTAX.to_string());
                }
                condition = SetCondition::Nx;
                i += 1;
            }
            "XX" => {
                if condition != SetCondition::None {
                    return Err(errors::SYNTAX.to_string());
                }
                condition = SetCondition::Xx;
                i += 1;
            }
            "IFEQ" => {
                if condition != SetCondition::None || i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                condition = SetCondition::Ifeq(args[i + 1].clone());
                i += 2;
            }
            "IFNE" => {
                if condition != SetCondition::None || i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                condition = SetCondition::Ifne(args[i + 1].clone());
                i += 2;
            }
            "IFDEQ" => {
                if condition != SetCondition::None || i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                condition = SetCondition::Ifdeq(args[i + 1].clone());
                i += 2;
            }
            "IFDNE" => {
                if condition != SetCondition::None || i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                condition = SetCondition::Ifdne(args[i + 1].clone());
                i += 2;
            }
            "GET" => {
                get = true;
                i += 1;
            }
            "KEEPTTL" => {
                if has_expiry || keepttl {
                    return Err(errors::SYNTAX.to_string());
                }
                keepttl = true;
                i += 1;
            }
            "EX" => {
                if has_expiry || keepttl || i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let secs_str = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                let secs: i64 = secs_str
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                if secs <= 0
                    || secs > (i64::MAX / 1000)
                    || (secs as i128 * 1000) > (i64::MAX - now_ms) as i128
                {
                    return Err("invalid expire time in 'set' command".to_string());
                }
                expire_in = Some(Duration::from_secs(secs as u64));
                has_expiry = true;
                i += 2;
            }
            "PX" => {
                if has_expiry || keepttl || i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ms_str = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                let ms: i64 = ms_str
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                if ms <= 0 {
                    return Err("invalid expire time in 'set' command".to_string());
                }
                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                if ms.checked_add(now_ms).is_none() {
                    return Err("invalid expire time in 'set' command".to_string());
                }
                expire_in = Some(Duration::from_millis(ms as u64));
                has_expiry = true;
                i += 2;
            }
            "EXAT" => {
                if has_expiry || keepttl || i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ts_str = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                let ts: i64 = ts_str
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                if ts <= 0 || ts > (i64::MAX / 1000) {
                    return Err("invalid expire time in 'set' command".to_string());
                }
                let now_sec = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i64;
                if ts > now_sec {
                    expire_in = Some(until_unix_ms(ts as i128 * 1000));
                } else {
                    past_expired = true;
                }
                has_expiry = true;
                i += 2;
            }
            "PXAT" => {
                if has_expiry || keepttl || i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ts_str = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                let ts: i128 = ts_str
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                if ts <= 0 || ts > (i64::MAX as i128) {
                    return Err("invalid expire time in 'set' command".to_string());
                }
                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i128;
                if ts > now_ms {
                    expire_in = Some(until_unix_ms(ts as i128));
                } else {
                    past_expired = true;
                }
                has_expiry = true;
                i += 2;
            }
            _ => {
                return Err(errors::SYNTAX.to_string());
            }
        }
    }
    Ok(Some(Command::Set {
        key: args[1].clone(),
        value: args[2].clone(),
        expire_in,
        condition,
        get,
        keepttl,
        past_expired,
    }))
}

#[inline]
pub(in crate::resp) fn parse_mset(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
        return Err(arity_error("mset"));
    }
    let mut pairs = Vec::with_capacity((args.len() - 1) / 2);
    let mut i = 1;
    while i < args.len() {
        pairs.push((args[i].clone(), args[i + 1].clone()));
        i += 2;
    }
    Ok(Some(Command::Mset(pairs)))
}

pub(in crate::resp) fn parse_msetex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "msetex")?;
    let numkeys_str =
        std::str::from_utf8(&args[1]).map_err(|_| "invalid numkeys value".to_string())?;
    let numkeys: i64 = numkeys_str
        .parse()
        .map_err(|_| "invalid numkeys value".to_string())?;
    if numkeys < 0 || numkeys > i32::MAX as i64 {
        return Err("invalid numkeys value".to_string());
    }
    let numkeys = numkeys as usize;

    let mut pairs = Vec::with_capacity(numkeys.min(args.len() / 2));
    let mut condition = MsetexCondition::None;
    let mut expiry = MsetexExpiry::None;
    let mut idx = 2;
    let mut keys_found = 0;

    while idx < args.len() {
        let opt = std::str::from_utf8(&args[idx]).unwrap_or("").to_uppercase();
        match opt.as_str() {
            "NX" => {
                if condition != MsetexCondition::None {
                    return Err(errors::SYNTAX.to_string());
                }
                condition = MsetexCondition::Nx;
                idx += 1;
            }
            "XX" => {
                if condition != MsetexCondition::None {
                    return Err(errors::SYNTAX.to_string());
                }
                condition = MsetexCondition::Xx;
                idx += 1;
            }
            "KEEPTTL" => {
                if expiry != MsetexExpiry::None {
                    return Err(errors::SYNTAX.to_string());
                }
                expiry = MsetexExpiry::KeepTtl;
                idx += 1;
            }
            "EX" => {
                if expiry != MsetexExpiry::None || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let sec_str =
                    std::str::from_utf8(&args[idx + 1]).map_err(|_| errors::SYNTAX.to_string())?;
                let sec: u64 = sec_str.parse().map_err(|_| errors::SYNTAX.to_string())?;
                expiry = MsetexExpiry::ExpireIn(Duration::from_secs(sec));
                idx += 2;
            }
            "PX" => {
                if expiry != MsetexExpiry::None || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ms_str =
                    std::str::from_utf8(&args[idx + 1]).map_err(|_| errors::SYNTAX.to_string())?;
                let ms: u64 = ms_str.parse().map_err(|_| errors::SYNTAX.to_string())?;
                expiry = MsetexExpiry::ExpireIn(Duration::from_millis(ms));
                idx += 2;
            }
            "EXAT" => {
                if expiry != MsetexExpiry::None || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ts_str =
                    std::str::from_utf8(&args[idx + 1]).map_err(|_| errors::SYNTAX.to_string())?;
                let ts: u64 = ts_str.parse().map_err(|_| errors::SYNTAX.to_string())?;
                let now_epoch = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let dur = if ts > now_epoch {
                    Duration::from_secs(ts - now_epoch)
                } else {
                    Duration::from_millis(1)
                };
                expiry = MsetexExpiry::ExpireIn(dur);
                idx += 2;
            }
            "PXAT" => {
                if expiry != MsetexExpiry::None || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ts_str =
                    std::str::from_utf8(&args[idx + 1]).map_err(|_| errors::SYNTAX.to_string())?;
                let ts: u128 = ts_str.parse().map_err(|_| errors::SYNTAX.to_string())?;
                let now_epoch = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis();
                let dur = if ts > now_epoch {
                    until_unix_ms(ts as i128)
                } else {
                    Duration::from_millis(1)
                };
                expiry = MsetexExpiry::ExpireIn(dur);
                idx += 2;
            }
            _ => {
                if keys_found < numkeys {
                    if idx + 1 >= args.len() {
                        return Err("wrong number of key-value pairs".to_string());
                    }
                    pairs.push((args[idx].clone(), args[idx + 1].clone()));
                    keys_found += 1;
                    idx += 2;
                } else {
                    return Err(errors::SYNTAX.to_string());
                }
            }
        }
    }

    if keys_found != numkeys {
        return Err("wrong number of key-value pairs".to_string());
    }

    Ok(Some(Command::Msetex {
        pairs,
        condition,
        expiry,
    }))
}

pub(in crate::resp) fn parse_lcs(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "lcs")?;
    let key1 = args[1].clone();
    let key2 = args[2].clone();
    let mut len_only = false;
    let mut idx = false;
    let mut min_match_len = 0;
    let mut with_match_len = false;

    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "LEN" => {
                len_only = true;
                i += 1;
            }
            "IDX" => {
                idx = true;
                i += 1;
            }
            "WITHMATCHLEN" => {
                with_match_len = true;
                i += 1;
            }
            "MINMATCHLEN" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let m_str = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                let m: i64 = m_str.parse().map_err(|_| errors::NOT_INTEGER.to_string())?;
                if m < 0 {
                    return Err(errors::NOT_INTEGER.to_string());
                }
                min_match_len = m as usize;
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }

    if len_only && idx {
        return Err("If you want both the length and indexes, please just use IDX.".to_string());
    }

    Ok(Some(Command::Lcs {
        key1,
        key2,
        len_only,
        idx,
        min_match_len,
        with_match_len,
    }))
}

#[inline]
pub(in crate::resp) fn parse_incr(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() == 2 {
        return Ok(Some(Command::IncrBy(args[1].clone(), 1, IncrName::Incr)));
    }
    if (args.len() == 3 || args.len() == 4)
        && let Some(val) = std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
    {
        let noreply = args.len() > 3 && args[3].eq_ignore_ascii_case(b"noreply");
        return Ok(Some(Command::MemcachedIncr {
            key: args[1].clone(),
            value: val,
            noreply,
        }));
    }
    Err(arity_error("incr"))
}

pub(in crate::resp) fn parse_decr(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() == 2 {
        return Ok(Some(Command::IncrBy(args[1].clone(), -1, IncrName::Decr)));
    }
    if (args.len() == 3 || args.len() == 4)
        && let Some(val) = std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
    {
        let noreply = args.len() > 3 && args[3].eq_ignore_ascii_case(b"noreply");
        return Ok(Some(Command::MemcachedDecr {
            key: args[1].clone(),
            value: val,
            noreply,
        }));
    }
    Err(arity_error("decr"))
}

pub(in crate::resp) fn parse_incrby(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 3, "incrby")?;
    let delta = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::IncrBy(
        args[1].clone(),
        delta,
        IncrName::IncrBy,
    )))
}

pub(in crate::resp) fn parse_decrby(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 3, "decrby")?;
    let delta = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    if delta == i64::MIN {
        return Err("increment or decrement would overflow".to_string());
    }
    Ok(Some(Command::IncrBy(
        args[1].clone(),
        -delta,
        IncrName::DecrBy,
    )))
}

pub(in crate::resp) fn parse_setex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "setex")?;
    let secs: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    if secs <= 0 || secs > (i64::MAX / 1000) || (secs as i128 * 1000) > (i64::MAX - now_ms) as i128
    {
        return Err("invalid expire time in 'setex' command".to_string());
    }
    Ok(Some(Command::Set {
        key: args[1].clone(),
        value: args[3].clone(),
        expire_in: Some(Duration::from_secs(secs as u64)),
        condition: SetCondition::None,
        get: false,
        keepttl: false,
        past_expired: false,
    }))
}

pub(in crate::resp) fn parse_psetex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "psetex")?;
    let ms: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    if ms <= 0 || ms > i64::MAX - now_ms {
        return Err("invalid expire time in 'psetex' command".to_string());
    }
    Ok(Some(Command::Set {
        key: args[1].clone(),
        value: args[3].clone(),
        expire_in: Some(Duration::from_millis(ms as u64)),
        condition: SetCondition::None,
        get: false,
        keepttl: false,
        past_expired: false,
    }))
}

pub(in crate::resp) fn parse_msetnx(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
        return Err(arity_error("msetnx"));
    }
    let mut pairs = Vec::with_capacity((args.len() - 1) / 2);
    let mut i = 1;
    while i < args.len() {
        pairs.push((args[i].clone(), args[i + 1].clone()));
        i += 2;
    }
    Ok(Some(Command::Msetnx(pairs)))
}

pub(in crate::resp) fn parse_incrbyfloat(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 3, "incrbyfloat")?;
    let s = std::str::from_utf8(&args[2]).map_err(|_| errors::NOT_FLOAT.to_string())?;
    let increment: f64 = parse_redis_f64(s).ok_or_else(|| errors::NOT_FLOAT.to_string())?;
    if increment.is_nan() || increment.is_infinite() {
        return Err("increment would produce NaN or Infinity".to_string());
    }
    Ok(Some(Command::Incrbyfloat {
        key: args[1].clone(),
        increment,
    }))
}

pub(in crate::resp) fn parse_setrange(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "setrange")?;
    let offset: usize = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::Setrange {
        key: args[1].clone(),
        offset,
        value: args[3].clone(),
    }))
}

pub(in crate::resp) fn parse_getrange(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    if args.len() != 4 {
        let name = if cmd_name == "SUBSTR" {
            "substr"
        } else {
            "getrange"
        };
        return Err(arity_error(name));
    }
    let start: i64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    let end: i64 = std::str::from_utf8(&args[3])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::Getrange {
        key: args[1].clone(),
        start,
        end,
    }))
}
