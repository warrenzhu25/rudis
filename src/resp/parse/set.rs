use crate::resp::*;

pub(in crate::resp) fn parse_spop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "spop")?;
    let count = if args.len() > 2 {
        let c = std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
        Some(c)
    } else {
        None
    };
    Ok(Some(Command::Spop {
        key: args[1].clone(),
        count,
    }))
}

pub(in crate::resp) fn parse_sintercard(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    if args.len() < 3 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let numkeys: i64 = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "numkeys must be greater than 0".to_string())?;
    if numkeys <= 0 {
        return Err("numkeys must be greater than 0".to_string());
    }
    let numkeys = numkeys as usize;
    if args.len() < 2 + numkeys {
        return Err("Number of keys can't be greater than number of args".to_string());
    }
    let keys = args[2..2 + numkeys].to_vec();
    let mut limit = 0;
    let mut i = 2 + numkeys;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        if opt == "LIMIT" {
            if i + 1 >= args.len() {
                return Err(errors::SYNTAX.to_string());
            }
            let lim: i64 = std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| "LIMIT can't be negative".to_string())?;
            if lim < 0 {
                return Err("LIMIT can't be negative".to_string());
            }
            limit = lim as usize;
            i += 2;
        } else if cmd_name == "SUNIONCARD" && opt == "APPROX" {
            i += 1;
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    match cmd_name {
        "SINTERCARD" => Ok(Some(Command::Sintercard { keys, limit })),
        "SUNIONCARD" => Ok(Some(Command::Sunioncard { keys, limit })),
        _ => Ok(Some(Command::Sdiffcard { keys, limit })),
    }
}

pub(in crate::resp) fn parse_srandmember(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 2 || args.len() > 3 {
        return Err(arity_error("srandmember"));
    }
    let count = if args.len() == 3 {
        Some(parse_random_count(&args[2])?)
    } else {
        None
    };
    Ok(Some(Command::Srandmember {
        key: args[1].clone(),
        count,
    }))
}

pub(in crate::resp) fn parse_sscan(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "sscan")?;
    let cursor: u64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    let mut pattern = None;
    let mut count = None;
    let mut i = 3;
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
                let c: usize = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                count = Some(c);
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Sscan {
        key: args[1].clone(),
        cursor,
        pattern,
        count,
    }))
}
