use crate::resp::*;

#[inline]
pub(in crate::resp) fn parse_hset(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
        return Err(arity_error("hset"));
    }
    let key = args[1].clone();
    let mut fields = SmallVec::with_capacity((args.len() - 2) / 2);
    let mut i = 2;
    while i < args.len() {
        fields.push((args[i].clone(), args[i + 1].clone()));
        i += 2;
    }
    Ok(Some(Command::Hset { key, fields }))
}

pub(in crate::resp) fn parse_hmset(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
        return Err(arity_error("hmset"));
    }
    let key = args[1].clone();
    let mut fields = SmallVec::with_capacity((args.len() - 2) / 2);
    let mut i = 2;
    while i < args.len() {
        fields.push((args[i].clone(), args[i + 1].clone()));
        i += 2;
    }
    Ok(Some(Command::Hmset { key, fields }))
}

pub(in crate::resp) fn parse_hgetdel(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "hgetdel")?;
    if !args[2].eq_ignore_ascii_case(b"FIELDS") {
        return Err("ERR argument FIELDS is missing or invalid".to_string());
    }
    let s = std::str::from_utf8(&args[3])
        .map_err(|_| "ERR Number of fields must be a positive integer".to_string())?;
    let numfields = s
        .parse::<i64>()
        .map_err(|_| "ERR Number of fields must be a positive integer".to_string())?;
    if numfields <= 0 {
        return Err("ERR Number of fields must be a positive integer".to_string());
    }
    let fields = args[4..].to_vec();
    if fields.len() != numfields as usize {
        return Err("ERR numfields parameter must match the number of arguments".to_string());
    }
    Ok(Some(Command::Hgetdel {
        key: args[1].clone(),
        fields,
    }))
}

pub(in crate::resp) fn parse_hexpire(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    if args.len() < 6 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let key = args[1].clone();
    let raw_time: i64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER)?
        .parse()
        .map_err(|_| errors::NOT_INTEGER)?;
    // As Redis validates it: never negative, and the absolute
    // deadline at most HFE_MAX_ABS_TIME_MSEC (EB_EXPIRE_TIME_MAX >> 2).
    const HFE_MAX_ABS_TIME_MSEC: i64 = ((1i64 << 48) - 1) >> 2;
    if raw_time < 0 {
        return Err("ERR invalid expire time, must be >= 0".to_string());
    }
    let bad_time = || {
        format!(
            "ERR invalid expire time in '{}' command",
            cmd_name.to_lowercase()
        )
    };
    let seconds = matches!(cmd_name, "HEXPIRE" | "HEXPIREAT");
    if seconds && raw_time > HFE_MAX_ABS_TIME_MSEC / 1000 {
        return Err(bad_time());
    }
    let expire_ms = if seconds { raw_time * 1000 } else { raw_time };
    let is_at = matches!(cmd_name, "HEXPIREAT" | "HPEXPIREAT");
    let base_ms = if is_at {
        0
    } else {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64
    };
    if expire_ms > HFE_MAX_ABS_TIME_MSEC - base_ms {
        return Err(bad_time());
    }

    let mut idx = 3;
    let mut condition = HexpireCondition::None;
    let mut has_cond = false;
    while idx < args.len() {
        if args[idx].eq_ignore_ascii_case(b"FIELDS") {
            break;
        }
        let tok = String::from_utf8_lossy(&args[idx]).to_uppercase();
        match tok.as_str() {
            "NX" => {
                if has_cond {
                    return Err("ERR Multiple condition flags specified".to_string());
                }
                condition = HexpireCondition::Nx;
                has_cond = true;
                idx += 1;
            }
            "XX" => {
                if has_cond {
                    return Err("ERR Multiple condition flags specified".to_string());
                }
                condition = HexpireCondition::Xx;
                has_cond = true;
                idx += 1;
            }
            "GT" => {
                if has_cond {
                    return Err("ERR Multiple condition flags specified".to_string());
                }
                condition = HexpireCondition::Gt;
                has_cond = true;
                idx += 1;
            }
            "LT" => {
                if has_cond {
                    return Err("ERR Multiple condition flags specified".to_string());
                }
                condition = HexpireCondition::Lt;
                has_cond = true;
                idx += 1;
            }
            _ => {
                return Err("ERR unknown argument".to_string());
            }
        }
    }
    if idx >= args.len() || !args[idx].eq_ignore_ascii_case(b"FIELDS") {
        return Err("ERR unknown argument".to_string());
    }
    if idx + 1 >= args.len() {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let numfields = parse_integer(&args[idx + 1]).map_err(|_| errors::NOT_INTEGER)?;
    if numfields <= 0 {
        return Err("ERR Parameter `numFields` should be greater than 0".to_string());
    }
    let numfields = numfields as usize;
    let expected_len = idx + 2 + numfields;
    if args.len() < expected_len {
        return Err(arity_error(&cmd_name.to_lowercase()));
    } else if args.len() > expected_len {
        let remaining = &args[expected_len..];
        if remaining.iter().any(|a| a.eq_ignore_ascii_case(b"FIELDS")) {
            return Err("ERR FIELDS keyword specified multiple times".to_string());
        }
        if remaining.iter().any(|a| {
            let s = String::from_utf8_lossy(a).to_uppercase();
            matches!(s.as_str(), "NX" | "XX" | "GT" | "LT")
        }) {
            return Err("ERR Multiple condition flags specified".to_string());
        }
        return Err("ERR unknown argument".to_string());
    }
    let fields = args[idx + 2..expected_len].to_vec();
    Ok(Some(Command::Hexpire {
        key,
        expire_ms,
        is_at,
        condition,
        fields,
    }))
}

pub(in crate::resp) fn parse_httl(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    if args.len() < 5 || !args[2].eq_ignore_ascii_case(b"FIELDS") {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let key = args[1].clone();
    let numfields = parse_integer(&args[3]).map_err(|_| errors::NOT_INTEGER)?;
    if numfields <= 0 {
        return Err("ERR Parameter `numFields` should be greater than 0".to_string());
    }
    let numfields = numfields as usize;
    if args.len() != 4 + numfields {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let is_ms = matches!(cmd_name, "HPTTL" | "HPEXPIRETIME");
    let is_expiretime = matches!(cmd_name, "HEXPIRETIME" | "HPEXPIRETIME");
    let fields = args[4..].to_vec();
    Ok(Some(Command::Httl {
        key,
        is_ms,
        is_expiretime,
        fields,
    }))
}

pub(in crate::resp) fn parse_hpersist(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 5 || !args[2].eq_ignore_ascii_case(b"FIELDS") {
        return Err(arity_error("hpersist"));
    }
    let key = args[1].clone();
    let numfields = parse_integer(&args[3]).map_err(|_| errors::NOT_INTEGER)?;
    if numfields <= 0 {
        return Err("ERR Parameter `numFields` should be greater than 0".to_string());
    }
    let numfields = numfields as usize;
    if args.len() != 4 + numfields {
        return Err(arity_error("hpersist"));
    }
    let fields = args[4..].to_vec();
    Ok(Some(Command::Hpersist { key, fields }))
}

pub(in crate::resp) fn parse_hgetex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "hgetex")?;
    let key = args[1].clone();
    let mut fields_idx = None;
    let mut i = 2;
    while i < args.len() {
        if args[i].eq_ignore_ascii_case(b"FIELDS") {
            if fields_idx.is_some() {
                return Err("ERR FIELDS keyword specified multiple times".to_string());
            }
            fields_idx = Some(i);
            if i + 1 < args.len()
                && let Ok(n) = parse_integer(&args[i + 1])
                && n > 0
            {
                i += 2 + n as usize;
                continue;
            }
            i += 1;
        } else {
            i += 1;
        }
    }

    let fields_idx = match fields_idx {
        Some(idx) => idx,
        None => return Err("ERR unknown argument".to_string()),
    };

    if fields_idx + 1 >= args.len() {
        return Err("ERR wrong number of arguments for 'hgetex' command".to_string());
    }

    let numfields = parse_integer(&args[fields_idx + 1])
        .map_err(|_| "ERR value is not an integer or out of range".to_string())?;
    if numfields <= 0 {
        return Err("ERR invalid number of fields".to_string());
    }
    let numfields = numfields as usize;
    let fields_start = fields_idx + 2;
    let fields_end = fields_start + numfields;

    if fields_end > args.len() {
        return Err("ERR wrong number of arguments for 'hgetex' command".to_string());
    }

    let fields = args[fields_start..fields_end].to_vec();

    let mut expire = HFieldExpireOpt::None;
    let mut has_exp_opt = false;

    let mut parse_opt = |idx: &mut usize| -> Result<(), String> {
        let opt = String::from_utf8_lossy(&args[*idx]).to_uppercase();
        match opt.as_str() {
            "PERSIST" => {
                if has_exp_opt {
                    return Err("ERR syntax error".to_string());
                }
                expire = HFieldExpireOpt::Persist;
                has_exp_opt = true;
                *idx += 1;
            }
            "EX" | "PX" | "EXAT" | "PXAT" => {
                if has_exp_opt {
                    return Err("ERR syntax error".to_string());
                }
                if *idx + 1 >= args.len() || (*idx + 1 >= fields_idx && *idx < fields_end) {
                    return Err("ERR syntax error".to_string());
                }
                let val = parse_integer(&args[*idx + 1])
                    .map_err(|_| "ERR value is not an integer or out of range".to_string())?;
                // Valkey only rejects negative values; an already-expired
                // time (e.g. PX 0) returns the values and deletes the fields.
                if val < 0 {
                    return Err("ERR invalid expire time in 'hgetex' command".to_string());
                }
                expire = match opt.as_str() {
                    "EX" => HFieldExpireOpt::ExMs(val.saturating_mul(1000)),
                    "PX" => HFieldExpireOpt::ExMs(val),
                    "EXAT" => HFieldExpireOpt::ExAtMs(val.saturating_mul(1000)),
                    "PXAT" => HFieldExpireOpt::ExAtMs(val),
                    _ => unreachable!(),
                };
                has_exp_opt = true;
                *idx += 2;
            }
            "FIELDS" => {
                return Err("ERR FIELDS keyword specified multiple times".to_string());
            }
            _ => return Err("ERR unknown argument".to_string()),
        }
        Ok(())
    };

    let mut idx = 2;
    while idx < fields_idx {
        parse_opt(&mut idx)?;
    }
    idx = fields_end;
    while idx < args.len() {
        parse_opt(&mut idx)?;
    }

    Ok(Some(Command::Hgetex {
        key,
        expire,
        fields,
    }))
}

pub(in crate::resp) fn parse_hsetex(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "hsetex")?;
    let key = args[1].clone();
    let mut fields_idx = None;
    let mut i = 2;
    while i < args.len() {
        if args[i].eq_ignore_ascii_case(b"FIELDS") {
            if fields_idx.is_some() {
                return Err("ERR FIELDS keyword specified multiple times".to_string());
            }
            fields_idx = Some(i);
            if i + 1 < args.len()
                && let Ok(n) = parse_integer(&args[i + 1])
                && n > 0
            {
                i = i.saturating_add((n as usize).saturating_mul(2).saturating_add(2));
                continue;
            }
            i += 1;
        } else {
            i += 1;
        }
    }

    let fields_idx = match fields_idx {
        Some(idx) => idx,
        None => return Err("ERR unknown argument".to_string()),
    };

    if fields_idx + 1 >= args.len() {
        return Err("ERR wrong number of arguments for 'hsetex' command".to_string());
    }

    let numfields = parse_integer(&args[fields_idx + 1])
        .map_err(|_| "ERR value is not an integer or out of range".to_string())?;
    if numfields <= 0 {
        return Err("ERR invalid number of fields".to_string());
    }
    let numfields = numfields as usize;
    let fields_start = fields_idx + 2;
    if numfields > (args.len() - fields_start) / 2 {
        return Err("ERR wrong number of arguments for 'hsetex' command".to_string());
    }
    let fields_end = fields_start + numfields * 2;

    let mut pairs = Vec::with_capacity(numfields);
    for [f, v] in args[fields_start..fields_end].as_chunks::<2>().0 {
        pairs.push((f.clone(), v.clone()));
    }

    let mut condition = HsetexCondition::None;
    let mut has_cond = false;
    let mut expire = HFieldExpireOpt::None;
    let mut has_exp_opt = false;

    let mut parse_opt = |idx: &mut usize| -> Result<(), String> {
        let opt = String::from_utf8_lossy(&args[*idx]).to_uppercase();
        match opt.as_str() {
            "FNX" => {
                if has_cond {
                    return Err("ERR syntax error".to_string());
                }
                condition = HsetexCondition::Fnx;
                has_cond = true;
                *idx += 1;
            }
            "FXX" => {
                if has_cond {
                    return Err("ERR syntax error".to_string());
                }
                condition = HsetexCondition::Fxx;
                has_cond = true;
                *idx += 1;
            }
            "KEEPTTL" => {
                if has_exp_opt {
                    return Err("ERR syntax error".to_string());
                }
                expire = HFieldExpireOpt::KeepTtl;
                has_exp_opt = true;
                *idx += 1;
            }
            "EX" | "PX" | "EXAT" | "PXAT" => {
                if has_exp_opt {
                    return Err("ERR syntax error".to_string());
                }
                if *idx + 1 >= args.len() || (*idx + 1 >= fields_idx && *idx < fields_end) {
                    return Err("ERR syntax error".to_string());
                }
                let val = parse_integer(&args[*idx + 1])
                    .map_err(|_| "ERR value is not an integer or out of range".to_string())?;
                // As in Redis (and HGETEX above), only a negative time is
                // invalid: an already-passed one (PX 0, an EXAT in the
                // past) sets the fields and deletes them at once.
                if val < 0 {
                    return Err("ERR invalid expire time in 'hsetex' command".to_string());
                }
                expire = match opt.as_str() {
                    "EX" => HFieldExpireOpt::ExMs(val.saturating_mul(1000)),
                    "PX" => HFieldExpireOpt::ExMs(val),
                    "EXAT" => HFieldExpireOpt::ExAtMs(val.saturating_mul(1000)),
                    "PXAT" => HFieldExpireOpt::ExAtMs(val),
                    _ => unreachable!(),
                };
                has_exp_opt = true;
                *idx += 2;
            }
            "FIELDS" => {
                return Err("ERR FIELDS keyword specified multiple times".to_string());
            }
            _ => return Err("ERR unknown argument".to_string()),
        }
        Ok(())
    };

    let mut idx = 2;
    while idx < fields_idx {
        parse_opt(&mut idx)?;
    }
    idx = fields_end;
    while idx < args.len() {
        parse_opt(&mut idx)?;
    }

    Ok(Some(Command::Hsetex {
        key,
        condition,
        expire,
        pairs,
    }))
}

pub(in crate::resp) fn parse_hincrby(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "hincrby")?;
    let increment: i64 = std::str::from_utf8(&args[3])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    Ok(Some(Command::Hincrby {
        key: args[1].clone(),
        field: args[2].clone(),
        increment,
    }))
}

pub(in crate::resp) fn parse_hincrbyfloat(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "hincrbyfloat")?;
    let s = std::str::from_utf8(&args[3]).map_err(|_| errors::NOT_FLOAT.to_string())?;
    let increment: f64 = parse_redis_f64(s).ok_or_else(|| errors::NOT_FLOAT.to_string())?;
    if increment.is_nan() || increment.is_infinite() {
        return Err("value is NaN or Infinity".to_string());
    }
    Ok(Some(Command::Hincrbyfloat {
        key: args[1].clone(),
        field: args[2].clone(),
        increment,
    }))
}

pub(in crate::resp) fn parse_hrandfield(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 2 || args.len() > 4 {
        return Err(arity_error("hrandfield"));
    }
    let count = if args.len() >= 3 {
        Some(parse_random_count(&args[2])?)
    } else {
        None
    };
    let mut with_values = false;
    if args.len() == 4 {
        if String::from_utf8_lossy(&args[3]).eq_ignore_ascii_case("WITHVALUES") {
            with_values = true;
            if let Some(c) = count
                && c.checked_mul(2).is_none()
            {
                return Err("value is out of range".to_string());
            }
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    Ok(Some(Command::Hrandfield {
        key: args[1].clone(),
        count,
        with_values,
    }))
}

pub(in crate::resp) fn parse_hscan(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "hscan")?;
    let cursor: usize = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    let mut pattern = None;
    let mut count = None;
    let mut no_values = false;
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
            "NOVALUES" => {
                no_values = true;
                i += 1;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::Hscan {
        key: args[1].clone(),
        cursor,
        pattern,
        count,
        no_values,
    }))
}
