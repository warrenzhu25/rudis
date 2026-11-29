use crate::resp::*;

pub(in crate::resp) fn parse_xadd(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "xadd")?;
    let key = args[1].clone();
    let mut nomkstream = false;
    let mut maxlen = None;
    let mut minid = None;
    let mut approx = false;
    let mut limit = None;
    let mut limit_seen = false;
    let mut trim_strategy = crate::table::StreamTrimStrategy::KeepRef;
    let mut trim_strategy_seen = false;
    let mut idmp = None;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "NOMKSTREAM" => {
                nomkstream = true;
                i += 1;
            }
            "MAXLEN" => {
                i += 1;
                if i < args.len() {
                    if args[i].as_ref() == b"=" {
                        i += 1;
                    } else if args[i].as_ref() == b"~" {
                        approx = true;
                        i += 1;
                    }
                }
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let len: usize = std::str::from_utf8(&args[i])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                maxlen = Some(len);
                i += 1;
            }
            "MINID" => {
                i += 1;
                if i < args.len() {
                    if args[i].as_ref() == b"=" {
                        i += 1;
                    } else if args[i].as_ref() == b"~" {
                        approx = true;
                        i += 1;
                    }
                }
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let id_str = std::str::from_utf8(&args[i])
                    .map_err(|_| "Invalid stream ID specified as stream command argument")?;
                let parsed_id =
                    crate::table::StreamId::parse_exact(id_str).map_err(|e| e.to_string())?;
                minid = Some(parsed_id);
                i += 1;
            }
            "LIMIT" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let l_str = std::str::from_utf8(&args[i + 1]).map_err(|_| errors::NOT_INTEGER)?;
                let l: i64 = l_str.parse().map_err(|_| errors::NOT_INTEGER)?;
                if l < 0 {
                    return Err("ERR The LIMIT argument must be >= 0.".to_string());
                }
                limit = Some(l as usize);
                limit_seen = true;
                i += 2;
            }
            "ACKED" => {
                if trim_strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                trim_strategy = crate::table::StreamTrimStrategy::Acked;
                trim_strategy_seen = true;
                i += 1;
            }
            "DELREF" => {
                if trim_strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                trim_strategy = crate::table::StreamTrimStrategy::DelRef;
                trim_strategy_seen = true;
                i += 1;
            }
            "KEEPREF" => {
                if trim_strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                trim_strategy = crate::table::StreamTrimStrategy::KeepRef;
                trim_strategy_seen = true;
                i += 1;
            }
            "IDMP" => {
                if idmp.is_some() {
                    return Err("ERR IDMP/IDMPAUTO specified multiple times".to_string());
                }
                if i + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let producer = args[i + 1].clone();
                if producer.is_empty() {
                    return Err("ERR IDMP requires a non-empty producer ID".to_string());
                }
                let iid = args[i + 2].clone();
                if iid.is_empty() {
                    return Err("ERR IDMP requires a non-empty idempotent ID".to_string());
                }
                idmp = Some(crate::table::StreamIdmpOption::Manual { producer, iid });
                i += 3;
            }
            "IDMPAUTO" => {
                if idmp.is_some() {
                    return Err("ERR IDMP/IDMPAUTO specified multiple times".to_string());
                }
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let producer = args[i + 1].clone();
                if producer.is_empty() {
                    return Err("ERR IDMPAUTO requires a non-empty producer ID".to_string());
                }
                idmp = Some(crate::table::StreamIdmpOption::Auto { producer });
                i += 2;
            }
            _ => break,
        }
    }
    if limit_seen && maxlen.is_none() && minid.is_none() {
        return Err(
            "syntax error, LIMIT cannot be used without specifying a trimming strategy".to_string(),
        );
    }
    if limit_seen && !approx {
        return Err("syntax error, LIMIT cannot be used without the special ~ option".to_string());
    }
    if i >= args.len() {
        return Err(arity_error("xadd"));
    }
    let id_str = std::str::from_utf8(&args[i])
        .map_err(|_| "Invalid stream ID specified as stream command argument")?;
    let id = crate::table::StreamAddId::parse(id_str).map_err(|e| e.to_string())?;
    if idmp.is_some() && !matches!(id, crate::table::StreamAddId::Auto) {
        return Err("ERR IDMP/IDMPAUTO can be used only with auto-generated IDs".to_string());
    }
    i += 1;
    let rem = args.len() - i;
    if rem == 0 || !rem.is_multiple_of(2) {
        return Err(arity_error("xadd"));
    }
    let mut fields = Vec::with_capacity(rem / 2);
    while i < args.len() {
        fields.push((args[i].clone(), args[i + 1].clone()));
        i += 2;
    }
    Ok(Some(Command::Xadd {
        key,
        nomkstream,
        maxlen,
        minid,
        approx,
        trim_strategy,
        idmp: idmp.map(Box::new),
        id,
        fields,
        limit,
    }))
}

pub(in crate::resp) fn parse_xrange(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 4 || args.len() > 6 {
        return Err(arity_error("xrange"));
    }
    let key = args[1].clone();
    let start = String::from_utf8_lossy(&args[2]).to_string();
    let end = String::from_utf8_lossy(&args[3]).to_string();
    let mut count = None;
    if args.len() == 6 {
        let opt = String::from_utf8_lossy(&args[4]).to_uppercase();
        if opt != "COUNT" {
            return Err(errors::SYNTAX.to_string());
        }
        let cnt: usize = std::str::from_utf8(&args[5])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        count = Some(cnt);
    } else if args.len() == 5 {
        return Err(errors::SYNTAX.to_string());
    }
    Ok(Some(Command::Xrange {
        key,
        start,
        end,
        count,
    }))
}

pub(in crate::resp) fn parse_xrevrange(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 4 || args.len() > 6 {
        return Err(arity_error("xrevrange"));
    }
    let key = args[1].clone();
    let end = String::from_utf8_lossy(&args[2]).to_string();
    let start = String::from_utf8_lossy(&args[3]).to_string();
    let mut count = None;
    if args.len() == 6 {
        let opt = String::from_utf8_lossy(&args[4]).to_uppercase();
        if opt != "COUNT" {
            return Err(errors::SYNTAX.to_string());
        }
        let cnt: usize = std::str::from_utf8(&args[5])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        count = Some(cnt);
    } else if args.len() == 5 {
        return Err(errors::SYNTAX.to_string());
    }
    Ok(Some(Command::Xrevrange {
        key,
        end,
        start,
        count,
    }))
}

pub(in crate::resp) fn parse_xread(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "xread")?;
    let mut count = None;
    let mut maxcount = None;
    let mut maxsize = None;
    let mut block_ms = None;
    let mut i = 1;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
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
            "MAXCOUNT" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let mc: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                if mc <= 0 {
                    return Err("ERR MAXCOUNT must be a positive integer".to_string());
                }
                maxcount = Some(mc as usize);
                i += 2;
            }
            "MAXSIZE" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ms: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                if ms <= 0 {
                    return Err("ERR MAXSIZE must be a positive integer".to_string());
                }
                maxsize = Some(ms as usize);
                i += 2;
            }
            "BLOCK" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let b: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                block_ms = Some(b);
                i += 2;
            }
            "STREAMS" => {
                i += 1;
                break;
            }
            "CLAIM" => {
                return Err("ERR The CLAIM option is only supported with XREADGROUP".to_string());
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    if let (Some(c), Some(mc)) = (count, maxcount)
        && mc < c
    {
        return Err("ERR MAXCOUNT must be greater than or equal to COUNT".to_string());
    }
    let rem = args.len() - i;
    if rem < 2 || !rem.is_multiple_of(2) {
        return Err("ERR Unbalanced 'xread' list of streams: for each stream key an ID, '+', or '$' must be specified.".to_string());
    }
    let n = rem / 2;
    let keys: Vec<Bytes> = args[i..i + n].to_vec();
    let ids: Vec<String> = args[i + n..]
        .iter()
        .map(|b| String::from_utf8_lossy(b).to_string())
        .collect();
    Ok(Some(Command::Xread {
        count,
        maxcount,
        maxsize,
        block_ms,
        keys,
        ids,
    }))
}

pub(in crate::resp) fn parse_xdel(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "xdel")?;
    let key = args[1].clone();
    let mut ids = Vec::with_capacity(args.len() - 2);
    for arg in &args[2..] {
        let s = std::str::from_utf8(arg)
            .map_err(|_| "Invalid stream ID specified as stream command argument")?;
        let id = crate::table::StreamId::parse_exact(s).map_err(|e| e.to_string())?;
        ids.push(id);
    }
    Ok(Some(Command::Xdel { key, ids }))
}

pub(in crate::resp) fn parse_xtrim(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "xtrim")?;
    let key = args[1].clone();
    let mut maxlen = None;
    let mut minid = None;
    let mut approx = false;
    let mut limit = None;
    let mut limit_seen = false;
    let mut trim_strategy = crate::table::StreamTrimStrategy::KeepRef;
    let mut trim_strategy_seen = false;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "MAXLEN" => {
                i += 1;
                if i < args.len() {
                    if args[i].as_ref() == b"=" {
                        i += 1;
                    } else if args[i].as_ref() == b"~" {
                        approx = true;
                        i += 1;
                    }
                }
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let len: usize = std::str::from_utf8(&args[i])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                maxlen = Some(len);
                i += 1;
            }
            "MINID" => {
                i += 1;
                if i < args.len() {
                    if args[i].as_ref() == b"=" {
                        i += 1;
                    } else if args[i].as_ref() == b"~" {
                        approx = true;
                        i += 1;
                    }
                }
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let id_str = std::str::from_utf8(&args[i])
                    .map_err(|_| "Invalid stream ID specified as stream command argument")?;
                let parsed_id =
                    crate::table::StreamId::parse_exact(id_str).map_err(|e| e.to_string())?;
                minid = Some(parsed_id);
                i += 1;
            }
            "LIMIT" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let l_str = std::str::from_utf8(&args[i + 1]).map_err(|_| errors::NOT_INTEGER)?;
                let l: i64 = l_str.parse().map_err(|_| errors::NOT_INTEGER)?;
                if l < 0 {
                    return Err("ERR The LIMIT argument must be >= 0.".to_string());
                }
                limit = Some(l as usize);
                limit_seen = true;
                i += 2;
            }
            "ACKED" => {
                if trim_strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                trim_strategy = crate::table::StreamTrimStrategy::Acked;
                trim_strategy_seen = true;
                i += 1;
            }
            "DELREF" => {
                if trim_strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                trim_strategy = crate::table::StreamTrimStrategy::DelRef;
                trim_strategy_seen = true;
                i += 1;
            }
            "KEEPREF" => {
                if trim_strategy_seen {
                    return Err(errors::SYNTAX.to_string());
                }
                trim_strategy = crate::table::StreamTrimStrategy::KeepRef;
                trim_strategy_seen = true;
                i += 1;
            }
            _ => {
                i += 1;
            }
        }
    }
    if limit_seen && maxlen.is_none() && minid.is_none() {
        return Err(
            "syntax error, LIMIT cannot be used without specifying a trimming strategy".to_string(),
        );
    }
    if limit_seen && !approx {
        return Err("syntax error, LIMIT cannot be used without the special ~ option".to_string());
    }
    Ok(Some(Command::Xtrim {
        key,
        maxlen,
        minid,
        approx,
        trim_strategy,
        limit,
    }))
}

pub(in crate::resp) fn parse_xsetid(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "xsetid")?;
    let key = args[1].clone();
    let last_id_str = std::str::from_utf8(&args[2])
        .map_err(|_| "Invalid stream ID specified as stream command argument")?;
    let last_id = crate::table::StreamId::parse_exact(last_id_str).map_err(|e| e.to_string())?;

    let mut entries_added = None;
    let mut max_deleted_id = None;
    let mut i = 3;
    while i < args.len() {
        let moreargs = (args.len() - 1) - i;
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        if opt == "ENTRIESADDED" && moreargs > 0 {
            let ea_str = std::str::from_utf8(&args[i + 1]).map_err(|_| errors::NOT_INTEGER)?;
            let ea_i: i64 = ea_str.parse().map_err(|_| errors::NOT_INTEGER)?;
            if ea_i < 0 {
                return Err("ERR entries_added must be positive".to_string());
            }
            entries_added = Some(ea_i as u64);
            i += 2;
        } else if opt == "MAXDELETEDID" && moreargs > 0 {
            let md_str = std::str::from_utf8(&args[i + 1])
                .map_err(|_| "Invalid stream ID specified as stream command argument")?;
            let md = crate::table::StreamId::parse_exact(md_str).map_err(|e| e.to_string())?;
            if last_id < md {
                return Err("ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id".to_string());
            }
            max_deleted_id = Some(md);
            i += 2;
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    Ok(Some(Command::Xsetid {
        key,
        last_id,
        entries_added,
        max_deleted_id,
    }))
}

pub(in crate::resp) fn parse_xgroup(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "xgroup")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "CREATE" => {
            arity_min(&args, 5, "xgroup|create")?;
            let key = args[2].clone();
            let group = args[3].clone();
            let id = String::from_utf8_lossy(&args[4]).to_string();
            let mut mkstream = false;
            let mut entries_read = None;
            let mut i = 5;
            while i < args.len() {
                let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
                match opt.as_str() {
                    "MKSTREAM" => {
                        mkstream = true;
                        i += 1;
                    }
                    "ENTRIESREAD" => {
                        if i + 1 >= args.len() {
                            return Err(errors::SYNTAX.to_string());
                        }
                        let s = std::str::from_utf8(&args[i + 1])
                            .map_err(|_| errors::NOT_INTEGER.to_string())?;
                        let er: i64 = s.parse().map_err(|_| errors::NOT_INTEGER.to_string())?;
                        if er < -1 {
                            return Err(
                                "ERR value for ENTRIESREAD must be positive or -1".to_string()
                            );
                        }
                        if er >= 0 {
                            entries_read = Some(er as u64);
                        }
                        i += 2;
                    }
                    _ => return Err(errors::SYNTAX.to_string()),
                }
            }
            Ok(Some(Command::XgroupCreate {
                key,
                group,
                id,
                mkstream,
                entries_read,
            }))
        }
        "DESTROY" => {
            arity_min(&args, 4, "xgroup|destroy")?;
            let key = args[2].clone();
            let group = args[3].clone();
            Ok(Some(Command::XgroupDestroy { key, group }))
        }
        "CREATECONSUMER" => {
            if args.len() < 5 {
                return Err(
                    "wrong number of arguments for 'xgroup|createconsumer' command".to_string(),
                );
            }
            let key = args[2].clone();
            let group = args[3].clone();
            let consumer = args[4].clone();
            Ok(Some(Command::XgroupCreateConsumer {
                key,
                group,
                consumer,
            }))
        }
        "DELCONSUMER" => {
            if args.len() < 5 {
                return Err(
                    "wrong number of arguments for 'xgroup|delconsumer' command".to_string()
                );
            }
            let key = args[2].clone();
            let group = args[3].clone();
            let consumer = args[4].clone();
            Ok(Some(Command::XgroupDelConsumer {
                key,
                group,
                consumer,
            }))
        }
        "SETID" => {
            arity_min(&args, 5, "xgroup|setid")?;
            let key = args[2].clone();
            let group = args[3].clone();
            let id = String::from_utf8_lossy(&args[4]).to_string();
            let mut entries_read = None;
            let mut i = 5;
            while i < args.len() {
                if args[i].eq_ignore_ascii_case(b"ENTRIESREAD") && i + 1 < args.len() {
                    let s = std::str::from_utf8(&args[i + 1])
                        .map_err(|_| errors::NOT_INTEGER.to_string())?;
                    let er: i64 = s.parse().map_err(|_| errors::NOT_INTEGER.to_string())?;
                    if er < -1 {
                        return Err("ERR value for ENTRIESREAD must be positive or -1".to_string());
                    }
                    if er >= 0 {
                        entries_read = Some(er as u64);
                    }
                    i += 2;
                } else {
                    return Err(errors::SYNTAX.to_string());
                }
            }
            Ok(Some(Command::XgroupSetId {
                key,
                group,
                id,
                entries_read,
            }))
        }
        "HELP" => {
            arity_exact(&args, 2, "xgroup|help")?;
            Ok(Some(Command::XgroupHelp))
        }
        _ => Ok(Some(Command::Unknown(format!("XGROUP {}", sub)))),
    }
}

pub(in crate::resp) fn parse_xreadgroup(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 7, "xreadgroup")?;
    let mut group = None;
    let mut consumer = None;
    let mut count = None;
    let mut maxcount = None;
    let mut maxsize = None;
    let mut block_ms = None;
    let mut noack = false;
    let mut claim = None;
    let mut i = 1;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "GROUP" => {
                if i + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                group = Some(args[i + 1].clone());
                consumer = Some(args[i + 2].clone());
                i += 3;
            }
            "CLAIM" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let s = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| "ERR min-idle-time is not an integer")?;
                let min_idle = parse_min_idle_time(s)?;
                claim = Some(min_idle);
                i += 2;
            }
            "COUNT" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let c: usize = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                count = Some(c);
                i += 2;
            }
            "MAXCOUNT" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let mc: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                if mc <= 0 {
                    return Err("ERR MAXCOUNT must be a positive integer".to_string());
                }
                maxcount = Some(mc as usize);
                i += 2;
            }
            "MAXSIZE" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let ms: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                if ms <= 0 {
                    return Err("ERR MAXSIZE must be a positive integer".to_string());
                }
                maxsize = Some(ms as usize);
                i += 2;
            }
            "BLOCK" => {
                if i + 1 >= args.len() || args[i + 1].eq_ignore_ascii_case(b"STREAMS") {
                    return Err("ERR timeout is not an integer or out of range".to_string());
                }
                let b_i: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| "ERR timeout is not an integer or out of range".to_string())?
                    .parse()
                    .map_err(|_| "ERR timeout is not an integer or out of range".to_string())?;
                if b_i < 0 {
                    return Err("ERR timeout is negative".to_string());
                }
                block_ms = Some(b_i as u64);
                i += 2;
            }
            "NOACK" => {
                noack = true;
                i += 1;
            }
            "STREAMS" => {
                i += 1;
                break;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    let (group, consumer) = match (group, consumer) {
        (Some(g), Some(c)) => (g, c),
        _ => return Err(errors::SYNTAX.to_string()),
    };
    if let (Some(c), Some(mc)) = (count, maxcount)
        && mc < c
    {
        return Err("ERR MAXCOUNT must be greater than or equal to COUNT".to_string());
    }
    let rem = args.len() - i;
    if rem < 2 || !rem.is_multiple_of(2) {
        return Err("ERR Unbalanced 'xreadgroup' list of streams: for each stream key an ID or '>' must be specified.".to_string());
    }
    let n = rem / 2;
    let keys: Vec<Bytes> = args[i..i + n].to_vec();
    let ids: Vec<String> = args[i + n..]
        .iter()
        .map(|b| String::from_utf8_lossy(b).to_string())
        .collect();
    Ok(Some(Command::Xreadgroup {
        group,
        consumer,
        count,
        maxcount,
        maxsize: maxsize.map(Box::new),
        block_ms,
        noack,
        claim: claim.map(Box::new),
        keys,
        ids,
    }))
}

pub(in crate::resp) fn parse_xack(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "xack")?;
    let key = args[1].clone();
    let group = args[2].clone();
    let mut ids = Vec::with_capacity(args.len() - 3);
    for arg in &args[3..] {
        let s = std::str::from_utf8(arg)
            .map_err(|_| "Invalid stream ID specified as stream command argument")?;
        let id = crate::table::StreamId::parse_exact(s).map_err(|e| e.to_string())?;
        ids.push(id);
    }
    Ok(Some(Command::Xack { key, group, ids }))
}

pub(in crate::resp) fn parse_xpending(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "xpending")?;
    let key = args[1].clone();
    let group = args[2].clone();
    if args.len() == 3 {
        Ok(Some(Command::Xpending {
            key,
            group,
            range: None,
        }))
    } else {
        let mut start_idx = 3;
        let mut min_idle = None;
        if args[start_idx].eq_ignore_ascii_case(b"IDLE") {
            if args.len() < start_idx + 2 {
                return Err(errors::SYNTAX.to_string());
            }
            let idle_ms: u64 = std::str::from_utf8(&args[start_idx + 1])
                .map_err(|_| errors::NOT_INTEGER)?
                .parse()
                .map_err(|_| errors::NOT_INTEGER)?;
            min_idle = Some(idle_ms);
            start_idx += 2;
        }
        if args.len() < start_idx + 3 {
            return Err(errors::SYNTAX.to_string());
        }
        let start_s = std::str::from_utf8(&args[start_idx]).map_err(|_| errors::SYNTAX)?;
        let start = crate::table::parse_range_bound(start_s, true)?;
        let end_s = std::str::from_utf8(&args[start_idx + 1]).map_err(|_| errors::SYNTAX)?;
        let end = crate::table::parse_range_bound(end_s, false)?;
        let count: usize = std::str::from_utf8(&args[start_idx + 2])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        let consumer = if args.len() > start_idx + 3 {
            Some(args[start_idx + 3].clone())
        } else {
            None
        };
        Ok(Some(Command::Xpending {
            key,
            group,
            range: Some((start, end, count, consumer, min_idle)),
        }))
    }
}

pub(in crate::resp) fn parse_xclaim(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 6, "xclaim")?;
    let key = args[1].clone();
    let group = args[2].clone();
    let consumer = args[3].clone();
    let parse_i64 = |raw: &[u8], err: &str| -> Result<i64, String> {
        std::str::from_utf8(raw)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| err.to_string())
    };
    // Like Redis, a negative min-idle-time means 0.
    let min_idle_time =
        parse_i64(&args[4], "Invalid min-idle-time argument for XCLAIM")?.max(0) as u64;

    // As in Redis, the IDs run up to the first argument that is not a
    // valid ID; everything after it is an option.
    let mut ids = Vec::new();
    let mut i = 5;
    while i < args.len() {
        let is_id = std::str::from_utf8(&args[i])
            .ok()
            .is_some_and(|s| crate::table::StreamId::parse_exact(s).is_ok());
        if !is_id {
            break;
        }
        ids.push(args[i].clone());
        i += 1;
    }

    let mut idle = None;
    let mut time = None;
    let mut retrycount = None;
    let mut force = false;
    let mut justid = false;
    let mut lastid = None;
    while i < args.len() {
        let more = i + 1 < args.len();
        let tok = String::from_utf8_lossy(&args[i]).to_uppercase();
        match tok.as_str() {
            "FORCE" => force = true,
            "JUSTID" => justid = true,
            // IDLE and TIME both set the delivery time: the last one
            // given wins. Negative values (or a time in the future)
            // mean "now", which `xclaim` applies.
            "IDLE" if more => {
                i += 1;
                let v = parse_i64(&args[i], "Invalid IDLE option argument for XCLAIM")?;
                idle = Some(v.max(0) as u64);
                time = None;
            }
            "TIME" if more => {
                i += 1;
                let v = parse_i64(&args[i], "Invalid TIME option argument for XCLAIM")?;
                if v < 0 {
                    idle = Some(0);
                    time = None;
                } else {
                    time = Some(v as u64);
                    idle = None;
                }
            }
            "RETRYCOUNT" if more => {
                i += 1;
                let v = parse_i64(&args[i], "Invalid RETRYCOUNT option argument for XCLAIM")?;
                // A negative count is the same as no RETRYCOUNT.
                retrycount = (v >= 0).then_some(v as usize);
            }
            "LASTID" if more => {
                i += 1;
                let s = std::str::from_utf8(&args[i]).map_err(|_| {
                    "Invalid stream ID specified as stream command argument".to_string()
                })?;
                lastid = Some(crate::table::StreamId::parse_exact(s)?);
            }
            _ => {
                return Err(format!(
                    "Unrecognized XCLAIM option '{}'",
                    String::from_utf8_lossy(&args[i])
                ));
            }
        }
        i += 1;
    }
    Ok(Some(Command::Xclaim {
        key,
        group,
        consumer,
        min_idle_time,
        ids: Box::new(ids),
        idle,
        time,
        retrycount,
        force,
        justid,
        lastid: lastid.map(Box::new),
    }))
}

pub(in crate::resp) fn parse_xautoclaim(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 6, "xautoclaim")?;
    let key = args[1].clone();
    let group = args[2].clone();
    let consumer = args[3].clone();
    let min_idle_time: u64 = std::str::from_utf8(&args[4])
        .map_err(|_| errors::NOT_INTEGER)?
        .parse()
        .map_err(|_| errors::NOT_INTEGER)?;
    let start = args[5].clone();
    let mut count: usize = 100;
    let mut justid = false;
    let mut i = 6;
    while i < args.len() {
        let tok = String::from_utf8_lossy(&args[i]).to_uppercase();
        match tok.as_str() {
            "COUNT" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let s = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| "ERR COUNT must be > 0".to_string())?;
                let val: i64 = s.parse().map_err(|_| "ERR COUNT must be > 0".to_string())?;
                if val <= 0 || val > i32::MAX as i64 {
                    return Err("ERR COUNT must be > 0".to_string());
                }
                count = val as usize;
                i += 2;
            }
            "JUSTID" => {
                justid = true;
                i += 1;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Xautoclaim {
        key,
        group,
        consumer,
        min_idle_time,
        start,
        count,
        justid,
    }))
}

pub(in crate::resp) fn parse_xinfo(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "xinfo")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "STREAM" => {
            arity_min(&args, 3, "xinfo|stream")?;
            let key = args[2].clone();
            if args.len() == 3 {
                Ok(Some(Command::Xinfo(XinfoSubcommand::Stream(key))))
            } else if args.len() == 4 && args[3].eq_ignore_ascii_case(b"FULL") {
                Ok(Some(Command::Xinfo(XinfoSubcommand::StreamFull {
                    key,
                    count: None,
                })))
            } else if args.len() == 6
                && args[3].eq_ignore_ascii_case(b"FULL")
                && args[4].eq_ignore_ascii_case(b"COUNT")
            {
                let count_str =
                    std::str::from_utf8(&args[5]).map_err(|_| errors::NOT_INTEGER.to_string())?;
                let count: i64 = count_str
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                let count = if count < 0 { 10 } else { count as usize };
                Ok(Some(Command::Xinfo(XinfoSubcommand::StreamFull {
                    key,
                    count: Some(count),
                })))
            } else {
                Err("ERR syntax error".to_string())
            }
        }
        "GROUPS" => {
            arity_min(&args, 3, "xinfo|groups")?;
            let key = args[2].clone();
            Ok(Some(Command::Xinfo(XinfoSubcommand::Groups(key))))
        }
        "CONSUMERS" => {
            arity_min(&args, 4, "xinfo|consumers")?;
            let key = args[2].clone();
            let group = args[3].clone();
            Ok(Some(Command::Xinfo(XinfoSubcommand::Consumers {
                key,
                group,
            })))
        }
        "HELP" => {
            arity_exact(&args, 2, "xinfo|help")?;
            Ok(Some(Command::Xinfo(XinfoSubcommand::Help)))
        }
        _ => Ok(Some(Command::Unknown(format!("XINFO {}", sub)))),
    }
}
