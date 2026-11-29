use crate::resp::*;

#[inline]
pub(in crate::resp) fn parse_zadd(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "zadd")?;
    let mut i = 2;
    let mut flags = crate::table::ZAddFlags::default();
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "NX" => {
                flags.nx = true;
                i += 1;
            }
            "XX" => {
                flags.xx = true;
                i += 1;
            }
            "GT" => {
                flags.gt = true;
                i += 1;
            }
            "LT" => {
                flags.lt = true;
                i += 1;
            }
            "CH" => {
                flags.ch = true;
                i += 1;
            }
            "INCR" => {
                flags.incr = true;
                i += 1;
            }
            _ => break,
        }
    }
    if flags.nx && flags.xx {
        return Err("XX and NX options at the same time are not compatible".to_string());
    }
    if flags.gt && flags.lt {
        return Err("GT and LT options at the same time are not compatible".to_string());
    }
    if flags.nx && (flags.gt || flags.lt) {
        return Err("NX and GT, LT options are not compatible".to_string());
    }
    let remaining = &args[i..];
    if remaining.is_empty() || !remaining.len().is_multiple_of(2) {
        return Err(errors::SYNTAX.to_string());
    }
    if flags.incr && remaining.len() != 2 {
        return Err("INCR option supports a single increment-element pair".to_string());
    }
    let mut elements = SmallVec::with_capacity(remaining.len() / 2);
    let mut j = 0;
    while j < remaining.len() {
        let score_str = std::str::from_utf8(&remaining[j]).map_err(|_| errors::NOT_FLOAT)?;
        let score = parse_redis_f64(score_str).ok_or_else(|| errors::NOT_FLOAT.to_string())?;
        let member = remaining[j + 1].clone();
        elements.push((score, member));
        j += 2;
    }
    Ok(Some(Command::Zadd {
        key: args[1].clone(),
        elements,
        flags,
    }))
}

pub(in crate::resp) fn parse_zrank(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() != 3 && args.len() != 4 {
        return Err(arity_error("zrank"));
    }
    let with_score = if args.len() == 4 {
        if !args[3].eq_ignore_ascii_case(b"WITHSCORE") {
            return Err(errors::SYNTAX.to_string());
        }
        true
    } else {
        false
    };
    Ok(Some(Command::Zrank {
        key: args[1].clone(),
        member: args[2].clone(),
        with_score,
    }))
}

pub(in crate::resp) fn parse_zrevrank(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() != 3 && args.len() != 4 {
        return Err(arity_error("zrevrank"));
    }
    let with_score = if args.len() == 4 {
        if !args[3].eq_ignore_ascii_case(b"WITHSCORE") {
            return Err(errors::SYNTAX.to_string());
        }
        true
    } else {
        false
    };
    Ok(Some(Command::Zrevrank {
        key: args[1].clone(),
        member: args[2].clone(),
        with_score,
    }))
}

pub(in crate::resp) fn parse_zcount(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "zcount")?;
    let (min, min_inc) = parse_score_bound(&args[2])?;
    let (max, max_inc) = parse_score_bound(&args[3])?;
    Ok(Some(Command::Zcount {
        key: args[1].clone(),
        min,
        min_inc,
        max,
        max_inc,
    }))
}

pub(in crate::resp) fn parse_zincrby(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "zincrby")?;
    let delta_str = std::str::from_utf8(&args[2]).map_err(|_| errors::NOT_FLOAT)?;
    let delta = parse_redis_f64(delta_str).ok_or_else(|| errors::NOT_FLOAT.to_string())?;
    Ok(Some(Command::Zincrby {
        key: args[1].clone(),
        delta,
        member: args[3].clone(),
    }))
}

pub(in crate::resp) fn parse_zrange(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "zrange")?;
    let mut by_score = false;
    let mut by_lex = false;
    let mut rev = false;
    let mut with_scores = false;
    let mut has_limit = false;
    let mut offset = 0;
    let mut count = None;

    let mut i = 4;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "BYSCORE" => {
                by_score = true;
                i += 1;
            }
            "BYLEX" => {
                by_lex = true;
                i += 1;
            }
            "REV" => {
                rev = true;
                i += 1;
            }
            "WITHSCORES" => {
                with_scores = true;
                i += 1;
            }
            "LIMIT" => {
                has_limit = true;
                if i + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let off_str = std::str::from_utf8(&args[i + 1]).map_err(|_| errors::NOT_INTEGER)?;
                let cnt_str = std::str::from_utf8(&args[i + 2]).map_err(|_| errors::NOT_INTEGER)?;
                let off: i64 = off_str.parse().map_err(|_| errors::NOT_INTEGER)?;
                offset = if off < 0 { usize::MAX } else { off as usize };
                let c = cnt_str.parse::<i64>().map_err(|_| errors::NOT_INTEGER)?;
                count = if c < 0 { None } else { Some(c as usize) };
                i += 3;
            }
            _ => {
                return Err(errors::SYNTAX.to_string());
            }
        }
    }

    if by_score && by_lex {
        return Err(errors::SYNTAX.to_string());
    }
    if has_limit && !by_score && !by_lex {
        return Err(
            "syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX"
                .to_string(),
        );
    }
    if with_scores && by_lex {
        return Err("syntax error, WITHSCORES not supported in combination with BYLEX".to_string());
    }

    let mut opts = crate::table::ZRangeOpts {
        by_score,
        by_lex,
        rev,
        with_scores,
        offset,
        count,
        ..Default::default()
    };

    if by_score {
        let (min_idx, max_idx) = if rev { (3, 2) } else { (2, 3) };
        let (min, min_i) = parse_score_bound(&args[min_idx])?;
        let (max, max_i) = parse_score_bound(&args[max_idx])?;
        opts.min_score = min;
        opts.min_inc = min_i;
        opts.max_score = max;
        opts.max_inc = max_i;
    } else if by_lex {
        let (min_idx, max_idx) = if rev { (3, 2) } else { (2, 3) };
        let min = crate::table::parse_lex_bound(&args[min_idx]).map_err(|e| e.to_string())?;
        let max = crate::table::parse_lex_bound(&args[max_idx]).map_err(|e| e.to_string())?;
        opts.min_lex = min;
        opts.max_lex = max;
    } else {
        let start: i64 = std::str::from_utf8(&args[2])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        let stop: i64 = std::str::from_utf8(&args[3])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        opts.start = start;
        opts.stop = stop;
    }

    Ok(Some(Command::Zrange {
        key: args[1].clone(),
        opts,
    }))
}

pub(in crate::resp) fn parse_zrevrange(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "zrevrange")?;
    let start: i64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER)?
        .parse()
        .map_err(|_| errors::NOT_INTEGER)?;
    let stop: i64 = std::str::from_utf8(&args[3])
        .map_err(|_| errors::NOT_INTEGER)?
        .parse()
        .map_err(|_| errors::NOT_INTEGER)?;
    let mut with_scores = false;
    if args.len() == 5 {
        if args[4].eq_ignore_ascii_case(b"WITHSCORES") {
            with_scores = true;
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    } else if args.len() > 5 {
        return Err(errors::SYNTAX.to_string());
    }
    Ok(Some(Command::Zrange {
        key: args[1].clone(),
        opts: crate::table::ZRangeOpts {
            start,
            stop,
            rev: true,
            with_scores,
            ..Default::default()
        },
    }))
}

pub(in crate::resp) fn parse_zrangebyscore(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "zrangebyscore")?;
    let (min, min_inc) = parse_score_bound(&args[2])?;
    let (max, max_inc) = parse_score_bound(&args[3])?;
    let mut with_scores = false;
    let mut offset = 0;
    let mut count = None;
    let mut i = 4;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "WITHSCORES" => {
                with_scores = true;
                i += 1;
            }
            "LIMIT" => {
                if i + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let off: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                offset = if off < 0 { usize::MAX } else { off as usize };
                let c: i64 = std::str::from_utf8(&args[i + 2])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                count = if c < 0 { None } else { Some(c as usize) };
                i += 3;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Zrange {
        key: args[1].clone(),
        opts: crate::table::ZRangeOpts {
            min_score: min,
            min_inc,
            max_score: max,
            max_inc,
            by_score: true,
            rev: false,
            with_scores,
            offset,
            count,
            ..Default::default()
        },
    }))
}

pub(in crate::resp) fn parse_zrevrangebyscore(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "zrevrangebyscore")?;
    let (max, max_inc) = parse_score_bound(&args[2])?;
    let (min, min_inc) = parse_score_bound(&args[3])?;
    let mut with_scores = false;
    let mut offset = 0;
    let mut count = None;
    let mut i = 4;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "WITHSCORES" => {
                with_scores = true;
                i += 1;
            }
            "LIMIT" => {
                if i + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let off: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                offset = if off < 0 { usize::MAX } else { off as usize };
                let c: i64 = std::str::from_utf8(&args[i + 2])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                count = if c < 0 { None } else { Some(c as usize) };
                i += 3;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Zrange {
        key: args[1].clone(),
        opts: crate::table::ZRangeOpts {
            min_score: min,
            min_inc,
            max_score: max,
            max_inc,
            by_score: true,
            rev: true,
            with_scores,
            offset,
            count,
            ..Default::default()
        },
    }))
}

pub(in crate::resp) fn parse_zrangebylex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() != 4 && args.len() != 7 {
        return Err(arity_error("zrangebylex"));
    }
    let min = crate::table::parse_lex_bound(&args[2]).map_err(|e| e.to_string())?;
    let max = crate::table::parse_lex_bound(&args[3]).map_err(|e| e.to_string())?;
    let mut offset = 0;
    let mut count = None;
    if args.len() == 7 {
        let opt = String::from_utf8_lossy(&args[4]).to_uppercase();
        if opt != "LIMIT" {
            return Err(errors::SYNTAX.to_string());
        }
        let off: i64 = std::str::from_utf8(&args[5])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        offset = if off < 0 { usize::MAX } else { off as usize };
        let c: i64 = std::str::from_utf8(&args[6])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        count = if c < 0 { None } else { Some(c as usize) };
    }
    Ok(Some(Command::Zrange {
        key: args[1].clone(),
        opts: crate::table::ZRangeOpts {
            by_lex: true,
            min_lex: min,
            max_lex: max,
            offset,
            count,
            ..Default::default()
        },
    }))
}

pub(in crate::resp) fn parse_zrevrangebylex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() != 4 && args.len() != 7 {
        return Err(arity_error("zrevrangebylex"));
    }
    let max = crate::table::parse_lex_bound(&args[2]).map_err(|e| e.to_string())?;
    let min = crate::table::parse_lex_bound(&args[3]).map_err(|e| e.to_string())?;
    let mut offset = 0;
    let mut count = None;
    if args.len() == 7 {
        let opt = String::from_utf8_lossy(&args[4]).to_uppercase();
        if opt != "LIMIT" {
            return Err(errors::SYNTAX.to_string());
        }
        let off: i64 = std::str::from_utf8(&args[5])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        offset = if off < 0 { usize::MAX } else { off as usize };
        let c: i64 = std::str::from_utf8(&args[6])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        count = if c < 0 { None } else { Some(c as usize) };
    }
    Ok(Some(Command::Zrange {
        key: args[1].clone(),
        opts: crate::table::ZRangeOpts {
            by_lex: true,
            min_lex: min,
            max_lex: max,
            rev: true,
            offset,
            count,
            ..Default::default()
        },
    }))
}

pub(in crate::resp) fn parse_zrangestore(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "zrangestore")?;
    let mut by_score = false;
    let mut by_lex = false;
    let mut rev = false;
    let mut has_limit = false;
    let mut offset = 0;
    let mut count = None;

    let mut i = 5;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "BYSCORE" => {
                by_score = true;
                i += 1;
            }
            "BYLEX" => {
                by_lex = true;
                i += 1;
            }
            "REV" => {
                rev = true;
                i += 1;
            }
            "LIMIT" => {
                has_limit = true;
                if i + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let off: i64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                offset = if off < 0 { usize::MAX } else { off as usize };
                let c: i64 = std::str::from_utf8(&args[i + 2])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                count = if c < 0 { None } else { Some(c as usize) };
                i += 3;
            }
            _ => {
                return Err(errors::SYNTAX.to_string());
            }
        }
    }

    if by_score && by_lex {
        return Err(errors::SYNTAX.to_string());
    }
    if has_limit && !by_score && !by_lex {
        return Err(errors::SYNTAX.to_string());
    }

    let mut opts = crate::table::ZRangeOpts {
        by_score,
        by_lex,
        rev,
        with_scores: false,
        offset,
        count,
        ..Default::default()
    };

    if by_score {
        let (min_idx, max_idx) = if rev { (4, 3) } else { (3, 4) };
        let (min, min_i) = parse_score_bound(&args[min_idx])?;
        let (max, max_i) = parse_score_bound(&args[max_idx])?;
        opts.min_score = min;
        opts.min_inc = min_i;
        opts.max_score = max;
        opts.max_inc = max_i;
    } else if by_lex {
        let (min_idx, max_idx) = if rev { (4, 3) } else { (3, 4) };
        let min = crate::table::parse_lex_bound(&args[min_idx]).map_err(|e| e.to_string())?;
        let max = crate::table::parse_lex_bound(&args[max_idx]).map_err(|e| e.to_string())?;
        opts.min_lex = min;
        opts.max_lex = max;
    } else {
        let start: i64 = std::str::from_utf8(&args[3])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        let stop: i64 = std::str::from_utf8(&args[4])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse()
            .map_err(|_| errors::NOT_INTEGER)?;
        opts.start = start;
        opts.stop = stop;
    }

    Ok(Some(Command::Zrangestore {
        dst: args[1].clone(),
        src: args[2].clone(),
        opts: Box::new(opts),
    }))
}

pub(in crate::resp) fn parse_zpopmin(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    let is_min = cmd_name == "ZPOPMIN";
    if args.len() < 2 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let count = if args.len() > 2 {
        let val = std::str::from_utf8(&args[2])
            .map_err(|_| errors::NOT_INTEGER)?
            .parse::<i64>()
            .map_err(|_| errors::NOT_INTEGER)?;
        if val < 0 {
            return Err("value is out of range, must be positive".to_string());
        }
        Some(val as usize)
    } else {
        None
    };
    if is_min {
        Ok(Some(Command::Zpopmin {
            key: args[1].clone(),
            count,
        }))
    } else {
        Ok(Some(Command::Zpopmax {
            key: args[1].clone(),
            count,
        }))
    }
}

pub(in crate::resp) fn parse_bzpopmin(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    let is_min = cmd_name == "BZPOPMIN";
    if args.len() < 3 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let timeout: f64 = std::str::from_utf8(&args[args.len() - 1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "timeout is not a float or out of range".to_string())?;
    if timeout < 0.0 || timeout.is_nan() {
        return Err("timeout is negative".to_string());
    }
    if timeout > (i64::MAX / 1000) as f64 {
        return Err("timeout is out of range".to_string());
    }
    let keys = args[1..args.len() - 1].to_vec();
    if is_min {
        Ok(Some(Command::Bzpopmin { keys, timeout }))
    } else {
        Ok(Some(Command::Bzpopmax { keys, timeout }))
    }
}

pub(in crate::resp) fn parse_zmpop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "zmpop")?;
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
    let where_str = String::from_utf8_lossy(&args[2 + numkeys]).to_uppercase();
    let is_min = match where_str.as_str() {
        "MIN" => true,
        "MAX" => false,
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
    Ok(Some(Command::Zmpop {
        keys,
        is_min,
        count,
    }))
}

pub(in crate::resp) fn parse_bzmpop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "bzmpop")?;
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
    let where_str = String::from_utf8_lossy(&args[3 + numkeys]).to_uppercase();
    let is_min = match where_str.as_str() {
        "MIN" => true,
        "MAX" => false,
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
    Ok(Some(Command::Bzmpop {
        timeout,
        keys,
        is_min,
        count,
    }))
}

pub(in crate::resp) fn parse_zunionstore(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    let is_union = cmd_name == "ZUNIONSTORE";
    if args.len() < 4 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let destination = args[1].clone();
    let numkeys: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    if numkeys <= 0 {
        return Err(format!(
            "at least 1 input key is needed for '{}' command",
            cmd_name.to_lowercase()
        ));
    }
    let numkeys = numkeys as usize;
    if args.len() < 3 + numkeys {
        return Err(errors::SYNTAX.to_string());
    }
    let keys = args[3..3 + numkeys].to_vec();
    let mut weights = Vec::new();
    let mut aggregate = crate::table::Aggregate::Sum;
    let mut i = 3 + numkeys;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        if opt == "WEIGHTS" {
            i += 1;
            for _ in 0..numkeys {
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let w: f64 = std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(parse_redis_f64)
                    .ok_or_else(|| "weight value is not a float".to_string())?;
                weights.push(w);
                i += 1;
            }
        } else if opt == "AGGREGATE" {
            if i + 1 >= args.len() {
                return Err(errors::SYNTAX.to_string());
            }
            let agg_str = String::from_utf8_lossy(&args[i + 1]).to_uppercase();
            aggregate = match agg_str.as_str() {
                "SUM" => crate::table::Aggregate::Sum,
                "MIN" => crate::table::Aggregate::Min,
                "MAX" => crate::table::Aggregate::Max,
                "COUNT" => crate::table::Aggregate::Count,
                _ => return Err(errors::SYNTAX.to_string()),
            };
            i += 2;
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    if is_union {
        Ok(Some(Command::Zunionstore {
            destination,
            keys,
            weights,
            aggregate,
        }))
    } else {
        Ok(Some(Command::Zinterstore {
            destination,
            keys,
            weights,
            aggregate,
        }))
    }
}

pub(in crate::resp) fn parse_zdiffstore(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "zdiffstore")?;
    let destination = args[1].clone();
    let numkeys: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    if numkeys <= 0 {
        return Err("at least 1 input key is needed for 'zdiffstore' command".to_string());
    }
    let numkeys = numkeys as usize;
    if args.len() != 3 + numkeys {
        return Err(errors::SYNTAX.to_string());
    }
    let keys = args[3..3 + numkeys].to_vec();
    Ok(Some(Command::Zdiffstore { destination, keys }))
}

pub(in crate::resp) fn parse_zdiff(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "zdiff")?;
    let numkeys: i64 = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    if numkeys <= 0 {
        return Err("at least 1 input key is needed for 'zdiff' command".to_string());
    }
    let numkeys = numkeys as usize;
    if args.len() < 2 + numkeys {
        return Err(errors::SYNTAX.to_string());
    }
    let keys = args[2..2 + numkeys].to_vec();
    let mut with_scores = false;
    if args.len() > 2 + numkeys {
        let opt = String::from_utf8_lossy(&args[2 + numkeys]).to_uppercase();
        if opt == "WITHSCORES" {
            with_scores = true;
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    Ok(Some(Command::Zdiff { keys, with_scores }))
}

pub(in crate::resp) fn parse_zunion(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    let is_union = cmd_name == "ZUNION";
    if args.len() < 3 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let numkeys: i64 = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    if numkeys <= 0 {
        return Err(format!(
            "at least 1 input key is needed for '{}' command",
            cmd_name.to_lowercase()
        ));
    }
    let numkeys = numkeys as usize;
    if args.len() < 2 + numkeys {
        return Err(errors::SYNTAX.to_string());
    }
    let keys = args[2..2 + numkeys].to_vec();
    let mut weights = Vec::new();
    let mut aggregate = crate::table::Aggregate::Sum;
    let mut with_scores = false;
    let mut i = 2 + numkeys;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        if opt == "WEIGHTS" {
            i += 1;
            for _ in 0..numkeys {
                if i >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let w: f64 = std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(parse_redis_f64)
                    .ok_or_else(|| "weight value is not a float".to_string())?;
                weights.push(w);
                i += 1;
            }
        } else if opt == "AGGREGATE" {
            if i + 1 >= args.len() {
                return Err(errors::SYNTAX.to_string());
            }
            let agg_str = String::from_utf8_lossy(&args[i + 1]).to_uppercase();
            aggregate = match agg_str.as_str() {
                "SUM" => crate::table::Aggregate::Sum,
                "MIN" => crate::table::Aggregate::Min,
                "MAX" => crate::table::Aggregate::Max,
                "COUNT" => crate::table::Aggregate::Count,
                _ => return Err(errors::SYNTAX.to_string()),
            };
            i += 2;
        } else if opt == "WITHSCORES" {
            with_scores = true;
            i += 1;
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    if is_union {
        Ok(Some(Command::Zunion {
            keys,
            weights,
            aggregate,
            with_scores,
        }))
    } else {
        Ok(Some(Command::Zinter {
            keys,
            weights,
            aggregate,
            with_scores,
        }))
    }
}

pub(in crate::resp) fn parse_zintercard(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "zintercard")?;
    let numkeys: i64 = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    if numkeys <= 0 {
        return Err("at least 1 input key is needed for 'zintercard' command".to_string());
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
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    Ok(Some(Command::Zintercard { keys, limit }))
}

pub(in crate::resp) fn parse_zrandmember(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 2 || args.len() > 4 {
        return Err(arity_error("zrandmember"));
    }
    let count = if args.len() >= 3 {
        Some(parse_random_count(&args[2])?)
    } else {
        None
    };
    let mut with_scores = false;
    if args.len() == 4 {
        if String::from_utf8_lossy(&args[3]).eq_ignore_ascii_case("WITHSCORES") {
            with_scores = true;
            if let Some(c) = count
                && c.checked_mul(2).is_none()
            {
                return Err("value is out of range".to_string());
            }
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    Ok(Some(Command::Zrandmember {
        key: args[1].clone(),
        count,
        with_scores,
    }))
}

pub(in crate::resp) fn parse_zremrangebyrank(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "zremrangebyrank")?;
    let start: i64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    let stop: i64 = std::str::from_utf8(&args[3])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::Zremrangebyrank {
        key: args[1].clone(),
        start,
        stop,
    }))
}

pub(in crate::resp) fn parse_zremrangebyscore(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "zremrangebyscore")?;
    let (min_score, min_inc) = parse_score_bound(&args[2])?;
    let (max_score, max_inc) = parse_score_bound(&args[3])?;
    Ok(Some(Command::Zremrangebyscore {
        key: args[1].clone(),
        min_score,
        min_inc,
        max_score,
        max_inc,
    }))
}

pub(in crate::resp) fn parse_zremrangebylex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "zremrangebylex")?;
    let min = crate::table::parse_lex_bound(&args[2]).map_err(|e| e.to_string())?;
    let max = crate::table::parse_lex_bound(&args[3]).map_err(|e| e.to_string())?;
    Ok(Some(Command::Zremrangebylex {
        key: args[1].clone(),
        min,
        max,
    }))
}

pub(in crate::resp) fn parse_zlexcount(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "zlexcount")?;
    let min = crate::table::parse_lex_bound(&args[2]).map_err(|e| e.to_string())?;
    let max = crate::table::parse_lex_bound(&args[3]).map_err(|e| e.to_string())?;
    Ok(Some(Command::Zlexcount {
        key: args[1].clone(),
        min,
        max,
    }))
}

pub(in crate::resp) fn parse_zscan(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "zscan")?;
    let cursor: usize = std::str::from_utf8(&args[2])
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
    Ok(Some(Command::Zscan {
        key: args[1].clone(),
        cursor,
        pattern,
        count,
    }))
}
