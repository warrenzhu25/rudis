use crate::resp::*;

pub(in crate::resp) fn parse_lpop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 2 || args.len() > 3 {
        return Err(arity_error("lpop"));
    }
    let count = if args.len() > 2 {
        let c = std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
        Some(c)
    } else {
        None
    };
    Ok(Some(Command::Lpop {
        key: args[1].clone(),
        count,
    }))
}

pub(in crate::resp) fn parse_rpop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 2 || args.len() > 3 {
        return Err(arity_error("rpop"));
    }
    let count = if args.len() > 2 {
        let c = std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
        Some(c)
    } else {
        None
    };
    Ok(Some(Command::Rpop {
        key: args[1].clone(),
        count,
    }))
}

pub(in crate::resp) fn parse_lrange(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "lrange")?;
    let start: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    let stop: i64 = std::str::from_utf8(&args[3])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::Lrange {
        key: args[1].clone(),
        start,
        stop,
    }))
}

pub(in crate::resp) fn parse_lindex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 3, "lindex")?;
    let index: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::Lindex {
        key: args[1].clone(),
        index,
    }))
}

pub(in crate::resp) fn parse_blpop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "blpop")?;
    let s = std::str::from_utf8(args.last().unwrap())
        .map_err(|_| "timeout is not a float or out of range".to_string())?;
    let timeout: f64 = if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        match u128::from_str_radix(hex, 16) {
            Ok(v) => {
                if v > (i64::MAX / 1000) as u128 {
                    return Err("timeout is out of range".to_string());
                }
                v as f64
            }
            Err(_) => return Err("timeout is out of range".to_string()),
        }
    } else {
        s.parse::<f64>()
            .map_err(|_| "timeout is not a float or out of range".to_string())?
    };
    if timeout < 0.0 || timeout.is_nan() {
        return Err("timeout is negative".to_string());
    }
    if timeout > (i64::MAX / 1000) as f64 {
        return Err("timeout is out of range".to_string());
    }
    let keys = args[1..args.len() - 1].to_vec();
    Ok(Some(Command::Blpop { keys, timeout }))
}

pub(in crate::resp) fn parse_brpop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "brpop")?;
    let s = std::str::from_utf8(args.last().unwrap())
        .map_err(|_| "timeout is not a float or out of range".to_string())?;
    let timeout: f64 = if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        match u128::from_str_radix(hex, 16) {
            Ok(v) => {
                if v > (i64::MAX / 1000) as u128 {
                    return Err("timeout is out of range".to_string());
                }
                v as f64
            }
            Err(_) => return Err("timeout is out of range".to_string()),
        }
    } else {
        s.parse::<f64>()
            .map_err(|_| "timeout is not a float or out of range".to_string())?
    };
    if timeout < 0.0 || timeout.is_nan() {
        return Err("timeout is negative".to_string());
    }
    if timeout > (i64::MAX / 1000) as f64 {
        return Err("timeout is out of range".to_string());
    }
    let keys = args[1..args.len() - 1].to_vec();
    Ok(Some(Command::Brpop { keys, timeout }))
}

pub(in crate::resp) fn parse_lmpop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "lmpop")?;
    let numkeys: i64 = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "numkeys should be greater than 0".to_string())?;
    if numkeys <= 0 {
        return Err("numkeys should be greater than 0".to_string());
    }
    let numkeys = numkeys as usize;
    if args.len() < 2 + numkeys + 1 {
        return Err(errors::SYNTAX.to_string());
    }
    let keys = args[2..2 + numkeys].to_vec();
    let dir_str = String::from_utf8_lossy(&args[2 + numkeys]).to_uppercase();
    let where_from = match dir_str.as_str() {
        "LEFT" => crate::table::ListDirection::Left,
        "RIGHT" => crate::table::ListDirection::Right,
        _ => return Err(errors::SYNTAX.to_string()),
    };
    let mut count = 1;
    let idx = 2 + numkeys + 1;
    if idx < args.len() {
        if idx + 2 != args.len() {
            return Err(errors::SYNTAX.to_string());
        }
        if !String::from_utf8_lossy(&args[idx]).eq_ignore_ascii_case("COUNT") {
            return Err(errors::SYNTAX.to_string());
        }
        let c: i64 = std::str::from_utf8(&args[idx + 1])
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| "count should be greater than 0".to_string())?;
        if c <= 0 {
            return Err("count should be greater than 0".to_string());
        }
        count = c as usize;
    }
    Ok(Some(Command::Lmpop {
        keys,
        where_from,
        count,
    }))
}

pub(in crate::resp) fn parse_blmpop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "blmpop")?;
    let timeout: f64 = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "timeout is not a float or out of range".to_string())?;
    if timeout < 0.0 || timeout.is_nan() {
        return Err("timeout is negative".to_string());
    }
    if timeout > (i64::MAX / 1000) as f64 {
        return Err("timeout is out of range".to_string());
    }
    let numkeys: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "numkeys should be greater than 0".to_string())?;
    if numkeys <= 0 {
        return Err("numkeys should be greater than 0".to_string());
    }
    let numkeys = numkeys as usize;
    if args.len() < 3 + numkeys + 1 {
        return Err(errors::SYNTAX.to_string());
    }
    let keys = args[3..3 + numkeys].to_vec();
    let dir_str = String::from_utf8_lossy(&args[3 + numkeys]).to_uppercase();
    let where_from = match dir_str.as_str() {
        "LEFT" => crate::table::ListDirection::Left,
        "RIGHT" => crate::table::ListDirection::Right,
        _ => return Err(errors::SYNTAX.to_string()),
    };
    let mut count = 1;
    let idx = 3 + numkeys + 1;
    if idx < args.len() {
        if idx + 2 != args.len() {
            return Err(errors::SYNTAX.to_string());
        }
        if !String::from_utf8_lossy(&args[idx]).eq_ignore_ascii_case("COUNT") {
            return Err(errors::SYNTAX.to_string());
        }
        let c: i64 = std::str::from_utf8(&args[idx + 1])
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| "count should be greater than 0".to_string())?;
        if c <= 0 {
            return Err("count should be greater than 0".to_string());
        }
        count = c as usize;
    }
    Ok(Some(Command::Blmpop {
        timeout,
        keys,
        where_from,
        count,
    }))
}

pub(in crate::resp) fn parse_ltrim(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "ltrim")?;
    let start: i64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    let stop: i64 = std::str::from_utf8(&args[3])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::Ltrim {
        key: args[1].clone(),
        start,
        stop,
    }))
}

pub(in crate::resp) fn parse_lset(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "lset")?;
    let index: i64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::Lset {
        key: args[1].clone(),
        index,
        element: args[3].clone(),
    }))
}

pub(in crate::resp) fn parse_lrem(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "lrem")?;
    let count: i64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::Lrem {
        key: args[1].clone(),
        count,
        element: args[3].clone(),
    }))
}

pub(in crate::resp) fn parse_lpos(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "lpos")?;
    let mut rank = None;
    let mut count = None;
    let mut maxlen = None;
    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "RANK" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let r: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                if r == i64::MIN {
                    return Err("value is out of range".to_string());
                }
                if r == 0 {
                    return Err("RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list".to_string());
                }
                rank = Some(r);
                i += 2;
            }
            "COUNT" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let c: usize = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                count = Some(c);
                i += 2;
            }
            "MAXLEN" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let m: usize = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                maxlen = Some(m);
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Lpos {
        key: args[1].clone(),
        element: args[2].clone(),
        rank,
        count,
        maxlen,
    }))
}

pub(in crate::resp) fn parse_linsert(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 5, "linsert")?;
    let dir_str = String::from_utf8_lossy(&args[2]).to_uppercase();
    let before = match dir_str.as_str() {
        "BEFORE" => true,
        "AFTER" => false,
        _ => return Err(errors::SYNTAX.to_string()),
    };
    Ok(Some(Command::Linsert {
        key: args[1].clone(),
        before,
        pivot: args[3].clone(),
        element: args[4].clone(),
    }))
}

pub(in crate::resp) fn parse_lmove(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 5, "lmove")?;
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
    Ok(Some(Command::Lmove {
        source: args[1].clone(),
        destination: args[2].clone(),
        where_from,
        where_to,
        is_rpoplpush: false,
    }))
}

pub(in crate::resp) fn parse_blmove(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 6, "blmove")?;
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
    Ok(Some(Command::Blmove {
        source: args[1].clone(),
        destination: args[2].clone(),
        where_from,
        where_to,
        timeout,
        is_rpoplpush: false,
    }))
}

pub(in crate::resp) fn parse_rpoplpush(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 3, "rpoplpush")?;
    Ok(Some(Command::Lmove {
        source: args[1].clone(),
        destination: args[2].clone(),
        where_from: crate::table::ListDirection::Right,
        where_to: crate::table::ListDirection::Left,
        is_rpoplpush: true,
    }))
}

pub(in crate::resp) fn parse_brpoplpush(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "brpoplpush")?;
    let timeout: f64 = std::str::from_utf8(&args[3])
        .map_err(|_| "timeout is not a float or out of range".to_string())?
        .parse()
        .map_err(|_| "timeout is not a float or out of range".to_string())?;
    if timeout < 0.0 || timeout.is_nan() {
        return Err("timeout is negative".to_string());
    }
    if timeout > (i64::MAX / 1000) as f64 {
        return Err("timeout is out of range".to_string());
    }
    Ok(Some(Command::Blmove {
        source: args[1].clone(),
        destination: args[2].clone(),
        where_from: crate::table::ListDirection::Right,
        where_to: crate::table::ListDirection::Left,
        timeout,
        is_rpoplpush: true,
    }))
}
