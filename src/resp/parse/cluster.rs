use crate::resp::*;

pub(in crate::resp) fn parse_cluster(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "cluster")?;
    let sub = UpperArg::new(&args[1]);
    match sub.as_str() {
        "KEYSLOT" => {
            arity_min(&args, 3, "cluster|keyslot")?;
            Ok(Some(Command::Cluster(ClusterSubcommand::KeySlot(
                args[2].clone(),
            ))))
        }
        "SLOT-STATS" => Ok(Some(Command::Cluster(ClusterSubcommand::SlotStats(
            crate::slot_stats::parse_query(&args[2..])?,
        )))),
        "SYNCSLOTS" => {
            arity_min(&args, 3, "cluster|syncslots")?;
            Ok(Some(Command::SyncSlots(args[2..].to_vec())))
        }
        "MIGRATION" => Ok(Some(Command::Cluster(ClusterSubcommand::Migration(
            crate::asm::parse_migration(&args[2..])
                .map_err(|e| e.trim_start_matches("ERR ").to_string())?,
        )))),
        "COUNTKEYSINSLOT" => {
            if args.len() < 3 {
                return Err(
                    "wrong number of arguments for 'cluster|countkeysinslot' command".to_string(),
                );
            }
            let slot: u16 = std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
            Ok(Some(Command::Cluster(ClusterSubcommand::CountKeysInSlot(
                slot,
            ))))
        }
        "GETKEYSINSLOT" => {
            if args.len() < 4 {
                return Err(
                    "wrong number of arguments for 'cluster|getkeysinslot' command".to_string(),
                );
            }
            let slot: u16 = std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
            let count: usize = std::str::from_utf8(&args[3])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
            Ok(Some(Command::Cluster(ClusterSubcommand::GetKeysInSlot(
                slot, count,
            ))))
        }
        "SETSLOT" => {
            arity_min(&args, 4, "cluster|setslot")?;
            let slot: u16 = std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
            let action = UpperArg::new(&args[3]);
            match action.as_str() {
                "MIGRATING" => {
                    arity_min(&args, 5, "cluster setslot migrating")?;
                    let node = String::from_utf8_lossy(&args[4]).to_string();
                    Ok(Some(Command::Cluster(ClusterSubcommand::SetSlot(
                        slot,
                        SetSlotSubcommand::Migrating(node),
                    ))))
                }
                "IMPORTING" => {
                    arity_min(&args, 5, "cluster setslot importing")?;
                    let node = String::from_utf8_lossy(&args[4]).to_string();
                    Ok(Some(Command::Cluster(ClusterSubcommand::SetSlot(
                        slot,
                        SetSlotSubcommand::Importing(node),
                    ))))
                }
                "STABLE" => Ok(Some(Command::Cluster(ClusterSubcommand::SetSlot(
                    slot,
                    SetSlotSubcommand::Stable,
                )))),
                "NODE" => {
                    if args.len() < 5 {
                        return Err(
                            "wrong number of arguments for 'cluster setslot node' command"
                                .to_string(),
                        );
                    }
                    let node = String::from_utf8_lossy(&args[4]).to_string();
                    Ok(Some(Command::Cluster(ClusterSubcommand::SetSlot(
                        slot,
                        SetSlotSubcommand::Node(node),
                    ))))
                }
                _ => Ok(Some(Command::Unknown(format!(
                    "CLUSTER SETSLOT {}",
                    action
                )))),
            }
        }
        "SLOTS" => Ok(Some(Command::Cluster(ClusterSubcommand::Slots))),
        "SHARDS" => Ok(Some(Command::Cluster(ClusterSubcommand::Shards))),
        "LINKS" => Ok(Some(Command::Cluster(ClusterSubcommand::Links))),
        "ADDSLOTS" => {
            arity_min(&args, 3, "cluster|addslots")?;
            let mut slots = Vec::with_capacity(args.len() - 2);
            for a in &args[2..] {
                slots.push(parse_cluster_slot(a)?);
            }
            Ok(Some(Command::Cluster(ClusterSubcommand::AddSlots(slots))))
        }
        "DELSLOTS" => {
            arity_min(&args, 3, "cluster|delslots")?;
            let mut slots = Vec::with_capacity(args.len() - 2);
            for a in &args[2..] {
                slots.push(parse_cluster_slot(a)?);
            }
            Ok(Some(Command::Cluster(ClusterSubcommand::DelSlots(slots))))
        }
        "ADDSLOTSRANGE" | "ADDSLOTS-RANGE" => {
            if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
                return Err(
                    "wrong number of arguments for 'cluster|addslotsrange' command".to_string(),
                );
            }
            let mut ranges = Vec::new();
            for chunk in args[2..].chunks(2) {
                ranges.push(parse_cluster_slot_range(&chunk[0], &chunk[1])?);
            }
            Ok(Some(Command::Cluster(ClusterSubcommand::AddSlotsRange(
                ranges,
            ))))
        }
        "DELSLOTSRANGE" | "DELSLOTS-RANGE" => {
            if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
                return Err(
                    "wrong number of arguments for 'cluster|delslotsrange' command".to_string(),
                );
            }
            let mut ranges = Vec::new();
            for chunk in args[2..].chunks(2) {
                ranges.push(parse_cluster_slot_range(&chunk[0], &chunk[1])?);
            }
            Ok(Some(Command::Cluster(ClusterSubcommand::DelSlotsRange(
                ranges,
            ))))
        }
        "NODES" => Ok(Some(Command::Cluster(ClusterSubcommand::Nodes))),
        "INFO" => Ok(Some(Command::Cluster(ClusterSubcommand::Info))),
        "MYID" => Ok(Some(Command::Cluster(ClusterSubcommand::MyId))),
        "MYSHARDID" => Ok(Some(Command::Cluster(ClusterSubcommand::MyShardId))),
        "REPLICAS" | "SLAVES" | "COUNT-FAILURE-REPORTS" => {
            if args.len() != 3 {
                return Err(format!(
                    "wrong number of arguments for 'cluster|{}' command",
                    sub.to_ascii_lowercase()
                ));
            }
            let id = String::from_utf8_lossy(&args[2]).to_string();
            Ok(Some(Command::Cluster(if sub == "COUNT-FAILURE-REPORTS" {
                ClusterSubcommand::CountFailureReports(id)
            } else {
                ClusterSubcommand::Replicas(id)
            })))
        }
        "MEET" => {
            arity_min(&args, 4, "cluster|meet")?;
            let ip = String::from_utf8_lossy(&args[2]).to_string();
            let port: u16 = std::str::from_utf8(&args[3])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
            Ok(Some(Command::Cluster(ClusterSubcommand::Meet { ip, port })))
        }
        "MIGRATE-SLOT" | "MIGRATESLOT" => {
            if args.len() < 5 {
                return Err(
                    "wrong number of arguments for 'cluster|migrate-slot' command".to_string(),
                );
            }
            let slot: u16 = std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
            let host = String::from_utf8_lossy(&args[3]).to_string();
            let port: u16 = std::str::from_utf8(&args[4])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
            Ok(Some(Command::Cluster(ClusterSubcommand::MigrateSlot {
                slot,
                host,
                port,
            })))
        }
        "REBALANCE" => {
            let mut host = None;
            let mut port = None;
            let mut slots = None;
            let mut weights = Vec::new();
            let mut simulate = false;
            let mut threshold = 1.25;
            let mut pipeline = 16;

            let mut i = 2;
            while i < args.len() {
                let token = UpperArg::new(&args[i]);
                if token == "SIMULATE" {
                    simulate = true;
                    i += 1;
                } else if token == "THRESHOLD" && i + 1 < args.len() {
                    threshold = String::from_utf8_lossy(&args[i + 1])
                        .parse()
                        .unwrap_or(1.25);
                    i += 2;
                } else if token == "PIPELINE" && i + 1 < args.len() {
                    pipeline = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(16);
                    i += 2;
                } else if token == "WEIGHTS" {
                    i += 1;
                    while i < args.len() {
                        let w_str = String::from_utf8_lossy(&args[i]);
                        if let Some((node, w_val)) = w_str.split_once('=') {
                            if let Ok(w) = w_val.parse::<f64>() {
                                weights.push((node.to_string(), w));
                            }
                            i += 1;
                        } else {
                            break;
                        }
                    }
                } else if host.is_none() && i + 1 < args.len() && !token.starts_with('-') {
                    host = Some(String::from_utf8_lossy(&args[i]).to_string());
                    port = String::from_utf8_lossy(&args[i + 1]).parse().ok();
                    i += 2;
                    if i < args.len()
                        && let Ok(s) = String::from_utf8_lossy(&args[i]).parse::<usize>()
                    {
                        slots = Some(s);
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            Ok(Some(Command::Cluster(ClusterSubcommand::Rebalance {
                host,
                port,
                slots,
                weights,
                simulate,
                threshold,
                pipeline,
            })))
        }
        "CHECK" => Ok(Some(Command::Cluster(ClusterSubcommand::Check))),
        "RESHARD" => {
            arity_min(&args, 5, "cluster|reshard")?;
            let target_node_id = String::from_utf8_lossy(&args[2]).to_string();
            let source_node_id = String::from_utf8_lossy(&args[3]).to_string();
            let slots: usize = std::str::from_utf8(&args[4])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
            Ok(Some(Command::Cluster(ClusterSubcommand::Reshard {
                target_node_id,
                source_node_id,
                slots,
            })))
        }
        "FAILOVER" => {
            // TAKEOVER skips the master's agreement like FORCE (a manual
            // failover holds no election here anyway).
            let force = args.len() > 2
                && (args[2].eq_ignore_ascii_case(b"force")
                    || args[2].eq_ignore_ascii_case(b"takeover"));
            Ok(Some(Command::Cluster(ClusterSubcommand::Failover {
                force,
            })))
        }
        "RESET" => {
            let hard = args.len() > 2 && args[2].eq_ignore_ascii_case(b"hard");
            Ok(Some(Command::Cluster(ClusterSubcommand::Reset { hard })))
        }
        "FORGET" => {
            arity_min(&args, 3, "cluster|forget")?;
            let node_id = String::from_utf8_lossy(&args[2]).to_string();
            Ok(Some(Command::Cluster(ClusterSubcommand::Forget(node_id))))
        }
        "REPLICATE" => {
            arity_min(&args, 3, "cluster|replicate")?;
            let node_id = String::from_utf8_lossy(&args[2]).to_string();
            Ok(Some(Command::Cluster(ClusterSubcommand::Replicate(
                node_id,
            ))))
        }
        "SAVECONFIG" => Ok(Some(Command::Cluster(ClusterSubcommand::SaveConfig))),
        "BUMPEPOCH" => Ok(Some(Command::Cluster(ClusterSubcommand::BumpEpoch))),
        "FLUSHSLOTS" => Ok(Some(Command::Cluster(ClusterSubcommand::FlushSlots))),
        "SET-CONFIG-EPOCH" | "SETCONFIGEPOCH" => {
            if args.len() < 3 {
                return Err(
                    "wrong number of arguments for 'cluster|set-config-epoch' command".to_string(),
                );
            }
            let epoch: u64 = std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
            Ok(Some(Command::Cluster(ClusterSubcommand::SetConfigEpoch(
                epoch,
            ))))
        }
        _ => Ok(Some(Command::Unknown(format!("CLUSTER {}", sub)))),
    }
}
