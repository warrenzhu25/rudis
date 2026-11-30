use crate::resp::*;

pub(in crate::resp) fn parse_dflycluster(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 2 {
        return Err("ERR wrong number of arguments for 'dflycluster' command".to_string());
    }
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "MYID" => Ok(Some(Command::DflyCluster(DflyClusterSubcommand::MyId))),
        "CONFIG" => {
            if args.len() != 3 {
                return Err(
                    "ERR wrong number of arguments for 'dflycluster|config' command".to_string(),
                );
            }
            let json = String::from_utf8_lossy(&args[2]).to_string();
            Ok(Some(Command::DflyCluster(DflyClusterSubcommand::Config(
                json,
            ))))
        }
        "GETSLOTINFO" => {
            if args.len() < 4 || !args[2].eq_ignore_ascii_case(b"slots") {
                return Err(
                    "ERR syntax error, expected DFLYCLUSTER GETSLOTINFO SLOTS slot1 [slot2 ...]"
                        .to_string(),
                );
            }
            let mut slots = Vec::new();
            for a in &args[3..] {
                let s: u16 = std::str::from_utf8(a)
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| "ERR Invalid slot id".to_string())?;
                slots.push(s);
            }
            Ok(Some(Command::DflyCluster(
                DflyClusterSubcommand::GetSlotInfo(slots),
            )))
        }
        "FLUSHSLOTS" => {
            if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
                return Err(
                    "ERR syntax error, expected DFLYCLUSTER FLUSHSLOTS start end [start end ...]"
                        .to_string(),
                );
            }
            let mut ranges = Vec::new();
            for chunk in args[2..].chunks(2) {
                let s: u16 = std::str::from_utf8(&chunk[0])
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| "ERR Invalid start slot".to_string())?;
                let e: u16 = std::str::from_utf8(&chunk[1])
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| "ERR Invalid end slot".to_string())?;
                if s > e || e >= crate::router::NUM_SLOTS as u16 {
                    return Err("ERR Slot out of range".to_string());
                }
                ranges.push((s, e));
            }
            Ok(Some(Command::DflyCluster(
                DflyClusterSubcommand::FlushSlots(ranges),
            )))
        }
        "SLOT-MIGRATION-STATUS" => Ok(Some(Command::DflyCluster(
            DflyClusterSubcommand::SlotMigrationStatus,
        ))),
        _ => Err(format!("ERR unknown subcommand '{}' for DFLYCLUSTER", sub)),
    }
}

pub(in crate::resp) fn parse_dfly(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 2 {
        return Err("ERR wrong number of arguments for 'dfly' command".to_string());
    }
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    if sub == "FLOW" {
        if args.len() < 5 {
            return Err("ERR wrong number of arguments for 'dfly|flow' command".to_string());
        }
        let master_replid = String::from_utf8_lossy(&args[2]).to_string();
        let sync_id = String::from_utf8_lossy(&args[3]).to_string();
        let shard_id: usize = String::from_utf8_lossy(&args[4])
            .parse()
            .map_err(|_| "ERR invalid shard id".to_string())?;
        let lsn = if args.len() > 5 {
            String::from_utf8_lossy(&args[5]).parse::<u64>().ok()
        } else {
            None
        };
        Ok(Some(Command::DflyFlow {
            master_replid,
            sync_id,
            shard_id,
            lsn,
        }))
    } else {
        Ok(Some(Command::Unknown(format!("DFLY {}", sub))))
    }
}

pub(in crate::resp) fn parse_dflymigrate(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 2 {
        return Err("ERR wrong number of arguments for 'dflymigrate' command".to_string());
    }
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "INIT" => {
            if args.len() < 5 {
                return Err(
                    "ERR wrong number of arguments for 'dflymigrate|init' command".to_string(),
                );
            }
            let source_id = String::from_utf8_lossy(&args[2]).to_string();
            let num_shards = std::str::from_utf8(&args[3])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| "ERR Invalid num_shards".to_string())?;
            let mut slots = Vec::new();
            for chunk in args[4..].chunks(2) {
                if chunk.len() == 2 {
                    let s: u16 = std::str::from_utf8(&chunk[0])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    let e: u16 = std::str::from_utf8(&chunk[1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    slots.push((s, e));
                }
            }
            Ok(Some(Command::DflyMigrate(DflyMigrateSubcommand::Init {
                source_id,
                num_shards,
                slots,
            })))
        }
        "FLOW" => {
            if args.len() != 4 {
                return Err(
                    "ERR wrong number of arguments for 'dflymigrate|flow' command".to_string(),
                );
            }
            let source_id = String::from_utf8_lossy(&args[2]).to_string();
            let flow_id = std::str::from_utf8(&args[3])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| "ERR Invalid flow_id".to_string())?;
            Ok(Some(Command::DflyMigrate(DflyMigrateSubcommand::Flow {
                source_id,
                flow_id,
            })))
        }
        "ACK" => {
            if args.len() != 3 {
                return Err(
                    "ERR wrong number of arguments for 'dflymigrate|ack' command".to_string(),
                );
            }
            let flow_id = std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| "ERR Invalid flow_id".to_string())?;
            Ok(Some(Command::DflyMigrate(DflyMigrateSubcommand::Ack {
                flow_id,
            })))
        }
        _ => Err(format!("ERR unknown subcommand '{}' for DFLYMIGRATE", sub)),
    }
}
