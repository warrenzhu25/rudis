use crate::resp::*;

pub(in crate::resp) fn parse_setbit(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "setbit")?;
    let offset_raw: u64 = std::str::from_utf8(&args[2])
        .map_err(|_| "bit offset is not an integer or out of range")?
        .parse()
        .map_err(|_| "bit offset is not an integer or out of range")?;
    if (offset_raw >> 3) >= get_proto_max_bulk_len() as u64 {
        return Err("bit offset is not an integer or out of range".to_string());
    }
    let offset = offset_raw as usize;
    let val_str =
        std::str::from_utf8(&args[3]).map_err(|_| "bit is not an integer or out of range")?;
    let val_num: i64 = val_str
        .parse()
        .map_err(|_| "bit is not an integer or out of range")?;
    if val_num != 0 && val_num != 1 {
        return Err("bit is not an integer or out of range".to_string());
    }
    let value = val_num as u8;
    Ok(Some(Command::Setbit {
        key: args[1].clone(),
        offset,
        value,
    }))
}

pub(in crate::resp) fn parse_getbit(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 3, "getbit")?;
    let offset_raw: u64 = std::str::from_utf8(&args[2])
        .map_err(|_| "bit offset is not an integer or out of range")?
        .parse()
        .map_err(|_| "bit offset is not an integer or out of range")?;
    if (offset_raw >> 3) >= get_proto_max_bulk_len() as u64 {
        return Err("bit offset is not an integer or out of range".to_string());
    }
    let offset = offset_raw as usize;
    Ok(Some(Command::Getbit {
        key: args[1].clone(),
        offset,
    }))
}

pub(in crate::resp) fn parse_bitcount(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() != 2 && args.len() != 4 && args.len() != 5 {
        arity_min(&args, 2, "bitcount")?;
        return Err(errors::SYNTAX.to_string());
    }
    let mut start = None;
    let mut end = None;
    let mut is_bit = false;
    if args.len() >= 4 {
        start = Some(
            std::str::from_utf8(&args[2])
                .map_err(|_| errors::NOT_INTEGER)?
                .parse()
                .map_err(|_| errors::NOT_INTEGER)?,
        );
        end = Some(
            std::str::from_utf8(&args[3])
                .map_err(|_| errors::NOT_INTEGER)?
                .parse()
                .map_err(|_| errors::NOT_INTEGER)?,
        );
    }
    if args.len() == 5 {
        if args[4].eq_ignore_ascii_case(b"BIT") {
            is_bit = true;
        } else if args[4].eq_ignore_ascii_case(b"BYTE") {
            is_bit = false;
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    Ok(Some(Command::Bitcount {
        key: args[1].clone(),
        start,
        end,
        is_bit,
    }))
}

pub(in crate::resp) fn parse_bitpos(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "bitpos")?;
    if args.len() > 6 {
        return Err(errors::SYNTAX.to_string());
    }
    let bit_str = std::str::from_utf8(&args[2]).map_err(|_| errors::NOT_INTEGER)?;
    let bit_val: i64 = bit_str.parse().map_err(|_| errors::NOT_INTEGER)?;
    if bit_val != 0 && bit_val != 1 {
        return Err("The bit argument must be 1 or 0.".to_string());
    }
    let bit = bit_val as u8;

    let mut is_bit = false;
    let start = if args.len() >= 4 {
        Some(
            std::str::from_utf8(&args[3])
                .map_err(|_| errors::NOT_INTEGER)?
                .parse::<i64>()
                .map_err(|_| errors::NOT_INTEGER)?,
        )
    } else {
        None
    };
    if args.len() == 6 {
        if args[5].eq_ignore_ascii_case(b"BIT") {
            is_bit = true;
        } else if args[5].eq_ignore_ascii_case(b"BYTE") {
            is_bit = false;
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    let end = if args.len() >= 5 {
        Some(
            std::str::from_utf8(&args[4])
                .map_err(|_| errors::NOT_INTEGER)?
                .parse::<i64>()
                .map_err(|_| errors::NOT_INTEGER)?,
        )
    } else {
        None
    };
    Ok(Some(Command::Bitpos {
        key: args[1].clone(),
        bit,
        start,
        end,
        is_bit,
    }))
}

pub(in crate::resp) fn parse_bitfield(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    let is_ro = cmd_name.eq_ignore_ascii_case("BITFIELD_RO");
    if args.len() < 2 {
        return Err(arity_error(if is_ro { "bitfield_ro" } else { "bitfield" }));
    }
    let key = args[1].clone();
    let mut ops = Vec::new();
    let mut cur_overflow = BitfieldOverflow::Wrap;
    let mut j = 2;

    while j < args.len() {
        let subcmd = std::str::from_utf8(&args[j]).map_err(|_| errors::SYNTAX.to_string())?;
        if subcmd.eq_ignore_ascii_case("OVERFLOW") {
            if j + 1 >= args.len() {
                return Err(errors::SYNTAX.to_string());
            }
            let ow_type =
                std::str::from_utf8(&args[j + 1]).map_err(|_| errors::SYNTAX.to_string())?;
            if ow_type.eq_ignore_ascii_case("WRAP") {
                cur_overflow = BitfieldOverflow::Wrap;
            } else if ow_type.eq_ignore_ascii_case("SAT") {
                cur_overflow = BitfieldOverflow::Sat;
            } else if ow_type.eq_ignore_ascii_case("FAIL") {
                cur_overflow = BitfieldOverflow::Fail;
            } else {
                return Err("Invalid OVERFLOW type specified".to_string());
            }
            j += 2;
            continue;
        }

        let (is_get, is_set, _is_incrby) = if subcmd.eq_ignore_ascii_case("GET") {
            (true, false, false)
        } else if subcmd.eq_ignore_ascii_case("SET") {
            (false, true, false)
        } else if subcmd.eq_ignore_ascii_case("INCRBY") {
            (false, false, true)
        } else {
            return Err(errors::SYNTAX.to_string());
        };

        if is_ro && !is_get {
            return Err("BITFIELD_RO only supports the GET subcommand".to_string());
        }

        let required_tokens = if is_get { 3 } else { 4 };
        if j + required_tokens > args.len() {
            return Err(errors::SYNTAX.to_string());
        }

        let type_bytes = &args[j + 1];
        if type_bytes.is_empty() {
            return Err("Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.".to_string());
        }
        let (sign, bits) = match type_bytes[0] {
            b'i' | b'I' => {
                let s = std::str::from_utf8(&type_bytes[1..]).map_err(|_| "Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.".to_string())?;
                let b: usize = s.parse().map_err(|_| "Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.".to_string())?;
                if !(1..=64).contains(&b) {
                    return Err("Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.".to_string());
                }
                (true, b)
            }
            b'u' | b'U' => {
                let s = std::str::from_utf8(&type_bytes[1..]).map_err(|_| "Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.".to_string())?;
                let b: usize = s.parse().map_err(|_| "Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.".to_string())?;
                if !(1..=63).contains(&b) {
                    return Err("Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.".to_string());
                }
                (false, b)
            }
            _ => return Err("Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.".to_string()),
        };

        let offset_bytes = &args[j + 2];
        let (use_hash, num_bytes) = if !offset_bytes.is_empty() && offset_bytes[0] == b'#' {
            (true, &offset_bytes[1..])
        } else {
            (false, &offset_bytes[..])
        };
        let offset_str = std::str::from_utf8(num_bytes)
            .map_err(|_| "bit offset is not an integer or out of range".to_string())?;
        let mut loffset: i64 = offset_str
            .parse()
            .map_err(|_| "bit offset is not an integer or out of range".to_string())?;
        if loffset < 0 {
            return Err("bit offset is not an integer or out of range".to_string());
        }
        if use_hash {
            if loffset > (i64::MAX / (bits as i64)) {
                return Err("bit offset is not an integer or out of range".to_string());
            }
            loffset *= bits as i64;
        }
        if (loffset as u64 >> 3) >= get_proto_max_bulk_len() as u64 {
            return Err("bit offset is not an integer or out of range".to_string());
        }
        let offset = loffset as u64;

        let op_type = if is_get {
            j += 3;
            BitfieldOpType::Get
        } else if is_set {
            let val_str =
                std::str::from_utf8(&args[j + 3]).map_err(|_| errors::NOT_INTEGER.to_string())?;
            let val: i64 = val_str
                .parse()
                .map_err(|_| errors::NOT_INTEGER.to_string())?;
            j += 4;
            BitfieldOpType::Set(val)
        } else {
            let incr_str =
                std::str::from_utf8(&args[j + 3]).map_err(|_| errors::NOT_INTEGER.to_string())?;
            let incr: i64 = incr_str
                .parse()
                .map_err(|_| errors::NOT_INTEGER.to_string())?;
            j += 4;
            BitfieldOpType::Incrby(incr)
        };

        ops.push(BitfieldSubOp {
            op_type,
            sign,
            bits,
            offset,
            overflow: cur_overflow,
        });
    }

    Ok(Some(Command::Bitfield {
        key,
        ops,
        readonly: is_ro,
    }))
}

pub(in crate::resp) fn parse_bitop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "bitop")?;
    let op = String::from_utf8_lossy(&args[1]).to_uppercase();
    let destkey = args[2].clone();
    let srckeys = args[3..].to_vec();
    if op == "NOT" && srckeys.len() != 1 {
        return Err("BITOP NOT must be called with a single source key.".to_string());
    }
    if (op == "DIFF" || op == "DIFF1" || op == "ANDOR") && srckeys.len() < 2 {
        return Err(format!("BITOP {} requires at least 2 source keys", op));
    }
    match op.as_str() {
        "AND" | "OR" | "XOR" | "NOT" | "DIFF" | "DIFF1" | "ANDOR" | "ONE" => {
            Ok(Some(Command::Bitop {
                op,
                destkey,
                srckeys,
            }))
        }
        _ => Err(errors::SYNTAX.to_string()),
    }
}
