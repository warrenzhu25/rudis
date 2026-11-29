use crate::resp::*;

pub(in crate::resp) fn parse_crdt_incrby(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_exact(&args, 3, "crdt.incrby")?;
    let delta: i64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER)?
        .parse()
        .map_err(|_| errors::NOT_INTEGER)?;
    Ok(Some(Command::CrdtIncrby {
        key: args[1].clone(),
        delta,
    }))
}

pub(in crate::resp) fn parse_crdt_gc(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    use crate::crdt::GcHorizon;
    let int = |arg: &Bytes| -> Result<u64, String> {
        std::str::from_utf8(arg)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| errors::NOT_INTEGER.to_string())
    };
    let horizon = if args.len() == 3 && args[1].eq_ignore_ascii_case(b"BEFORE") {
        GcHorizon::Before(int(&args[2])?)
    } else if args.len() > 1 {
        GcHorizon::Ttl(Some(int(&args[1])?))
    } else {
        GcHorizon::Ttl(None)
    };
    Ok(Some(Command::CrdtGc(horizon)))
}
