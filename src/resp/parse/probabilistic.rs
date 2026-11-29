use crate::resp::*;

pub(in crate::resp) fn parse_bf_reserve(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "bf.reserve")?;
    let key = args[1].clone();
    let error_rate: f64 = std::str::from_utf8(&args[2])
        .map_err(|_| "not a valid float")?
        .parse()
        .map_err(|_| "not a valid float")?;
    // Written so NaN is refused too.
    if !(error_rate > 0.0 && error_rate < 1.0) {
        return Err("(0 < error rate range < 1)".to_string());
    }
    let capacity: usize = std::str::from_utf8(&args[3])
        .map_err(|_| "not an integer")?
        .parse()
        .map_err(|_| "not an integer")?;
    Ok(Some(Command::BfReserve {
        key,
        error_rate,
        capacity,
    }))
}

pub(in crate::resp) fn parse_cms_initbydim(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "cms.initbydim")?;
    let key = args[1].clone();
    let width: usize = std::str::from_utf8(&args[2])
        .map_err(|_| "not an integer")?
        .parse()
        .map_err(|_| "not an integer")?;
    let depth: usize = std::str::from_utf8(&args[3])
        .map_err(|_| "not an integer")?
        .parse()
        .map_err(|_| "not an integer")?;
    Ok(Some(Command::CmsInitbydim { key, width, depth }))
}

pub(in crate::resp) fn parse_cms_initbyprob(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 4, "cms.initbyprob")?;
    let key = args[1].clone();
    let error: f64 = std::str::from_utf8(&args[2])
        .map_err(|_| "not a valid float")?
        .parse()
        .map_err(|_| "not a valid float")?;
    let probability: f64 = std::str::from_utf8(&args[3])
        .map_err(|_| "not a valid float")?
        .parse()
        .map_err(|_| "not a valid float")?;
    Ok(Some(Command::CmsInitbyprob {
        key,
        error,
        probability,
    }))
}

pub(in crate::resp) fn parse_cms_incrby(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
        return Err(arity_error("cms.incrby"));
    }
    let key = args[1].clone();
    let mut pairs = Vec::new();
    let mut i = 2;
    while i < args.len() {
        let item = args[i].clone();
        let inc: u64 = std::str::from_utf8(&args[i + 1])
            .map_err(|_| "not an integer")?
            .parse()
            .map_err(|_| "not an integer")?;
        pairs.push((item, inc));
        i += 2;
    }
    Ok(Some(Command::CmsIncrby { key, pairs }))
}

pub(in crate::resp) fn parse_bf_restore(
    cmd_name: &str,
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    use crate::probabilistic::ProbKind;
    let kind = match cmd_name {
        "BF.RESTORE" => ProbKind::Bloom,
        "CF.RESTORE" => ProbKind::Cuckoo,
        "CMS.RESTORE" => ProbKind::Cms,
        _ => ProbKind::TopK,
    };
    if args.len() != 3 {
        return Err(format!(
            "wrong number of arguments for '{}' command",
            kind.restore_command().to_ascii_lowercase()
        ));
    }
    Ok(Some(Command::ProbRestore {
        kind,
        key: args[1].clone(),
        payload: args[2].clone(),
    }))
}
