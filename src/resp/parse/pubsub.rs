use crate::resp::*;

pub(in crate::resp) fn parse_pubsub(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "pubsub")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "CHANNELS" => {
            let pat = if args.len() > 2 {
                Some(args[2].clone())
            } else {
                None
            };
            Ok(Some(Command::PubsubChannels(pat)))
        }
        "NUMSUB" => {
            let channels = if args.len() > 2 {
                args[2..].to_vec()
            } else {
                Vec::new()
            };
            Ok(Some(Command::PubsubNumsub(channels)))
        }
        "NUMPAT" => Ok(Some(Command::PubsubNumpat)),
        "SHARDCHANNELS" => {
            let pat = if args.len() > 2 {
                Some(args[2].clone())
            } else {
                None
            };
            Ok(Some(Command::PubsubShardchannels(pat)))
        }
        "SHARDNUMSUB" => {
            let channels = if args.len() > 2 {
                args[2..].to_vec()
            } else {
                Vec::new()
            };
            Ok(Some(Command::PubsubShardnumsub(channels)))
        }
        "HELP" => Ok(Some(Command::PubsubHelp)),
        _ => Ok(Some(Command::Unknown(format!("PUBSUB {}", sub)))),
    }
}
