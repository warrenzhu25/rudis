//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_cluster(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::Cluster(sub) = cmd else {
        unreachable!()
    };
    // A trim of the slot that only waited for paused clients runs
    // as soon as they resume: let it finish first.
    if let ClusterSubcommand::SetSlot(slot, _) = &sub {
        crate::asm::wait_unpaused_trim(router.base_port, *slot).await;
    }
    match sub {
        ClusterSubcommand::KeySlot(key) => {
            let slot = key_slot(&key);
            out.extend_from_slice(format!(":{}\r\n", slot).as_bytes());
        }
        ClusterSubcommand::SlotStats(query) => {
            write_cluster_slot_stats(router, &query, out).await;
        }
        ClusterSubcommand::CountKeysInSlot(slot) => {
            let count = router.count_keys_in_slot(slot).await;
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
        ClusterSubcommand::GetKeysInSlot(slot, count) => {
            let keys = router.get_keys_in_slot(slot, count).await;
            write_resp_array_header(out, keys.len());
            for k in keys {
                out.extend_from_slice(format!("${}\r\n", k.len()).as_bytes());
                out.extend_from_slice(&k);
                out.extend_from_slice(b"\r\n");
            }
        }
        ClusterSubcommand::Slots => {
            let mut slots_bytes = Vec::new();
            router.cluster_slots(&mut slots_bytes);
            out.extend_from_slice(&slots_bytes);
        }
        ClusterSubcommand::Shards => {
            let mut shards_bytes = Vec::new();
            router.cluster_shards(&mut shards_bytes);
            out.extend_from_slice(&shards_bytes);
        }
        ClusterSubcommand::Links => {
            let mut links_bytes = Vec::new();
            router.cluster_links(&mut links_bytes);
            out.extend_from_slice(&links_bytes);
        }
        ClusterSubcommand::AddSlots(slots) => match router.cluster_addslots(&slots) {
            Ok(()) => {
                router.sync_slot_tables().await;
                out.extend_from_slice(b"+OK\r\n");
            }
            Err(e) => out.extend_from_slice(format!("-{}\r\n", e).as_bytes()),
        },
        ClusterSubcommand::DelSlots(slots) => match router.cluster_delslots(&slots) {
            Ok(()) => out.extend_from_slice(b"+OK\r\n"),
            Err(e) => out.extend_from_slice(format!("-{}\r\n", e).as_bytes()),
        },
        ClusterSubcommand::AddSlotsRange(ranges) => match router.cluster_addslotsrange(&ranges) {
            Ok(()) => {
                router.sync_slot_tables().await;
                out.extend_from_slice(b"+OK\r\n");
            }
            Err(e) => out.extend_from_slice(format!("-{}\r\n", e).as_bytes()),
        },
        ClusterSubcommand::DelSlotsRange(ranges) => match router.cluster_delslotsrange(&ranges) {
            Ok(()) => out.extend_from_slice(b"+OK\r\n"),
            Err(e) => out.extend_from_slice(format!("-{}\r\n", e).as_bytes()),
        },
        ClusterSubcommand::Nodes => {
            let nodes = router.cluster_nodes();
            out.extend_from_slice(format!("${}\r\n", nodes.len()).as_bytes());
            out.extend_from_slice(nodes.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        ClusterSubcommand::Info => {
            let info = router.cluster_info();
            out.extend_from_slice(format!("${}\r\n", info.len()).as_bytes());
            out.extend_from_slice(info.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        ClusterSubcommand::Replicas(id) => {
            match crate::cluster::get_cluster_hub(router.base_port).cluster_replicas(&id) {
                Ok(lines) => {
                    write_resp_array_header(out, lines.len());
                    for l in lines {
                        write_resp_bulk(out, l.as_bytes());
                    }
                }
                Err(e) => out.extend_from_slice(format!("-ERR {e}\r\n").as_bytes()),
            }
        }
        ClusterSubcommand::CountFailureReports(id) => {
            match crate::cluster::get_cluster_hub(router.base_port).count_failure_reports(&id) {
                Ok(n) => out.extend_from_slice(format!(":{n}\r\n").as_bytes()),
                Err(e) => out.extend_from_slice(format!("-ERR {e}\r\n").as_bytes()),
            }
        }
        ClusterSubcommand::MyId => {
            let id = router.my_id();
            out.extend_from_slice(format!("${}\r\n", id.len()).as_bytes());
            out.extend_from_slice(id.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        ClusterSubcommand::MyShardId => {
            let id = router.my_shard_id();
            out.extend_from_slice(format!("${}\r\n", id.len()).as_bytes());
            out.extend_from_slice(id.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        ClusterSubcommand::Meet { ip, port } => match router.cluster_meet(ip, port) {
            Ok(_) => out.extend_from_slice(b"+OK\r\n"),
            Err(e) => {
                let resp = format!("-ERR {}\r\n", e);
                out.extend_from_slice(resp.as_bytes());
            }
        },
        ClusterSubcommand::SetSlot(slot, _)
            if crate::asm::slot_in_active_task(router.base_port, slot) =>
        {
            out.extend_from_slice(
                format!("-ERR Slot {slot} is in an active atomic slot migration\r\n").as_bytes(),
            );
        }
        ClusterSubcommand::SetSlot(slot, _)
            if crate::asm::slot_has_trim_job(router.base_port, slot) =>
        {
            out.extend_from_slice(
                format!("-ERR There is a pending trim job for slot {slot}\r\n").as_bytes(),
            );
        }
        ClusterSubcommand::SetSlot(slot, sub_cmd) => match sub_cmd {
            SetSlotSubcommand::Migrating(node) => {
                let target_addr = if node.contains(':') {
                    node.clone()
                } else {
                    let hub = crate::cluster::get_cluster_hub(router.base_port);
                    let nodes = hub.nodes.read();
                    if let Some(n) = nodes.get(&node) {
                        format!("{}:{}", n.ip, n.port)
                    } else {
                        node.clone()
                    }
                };
                router.set_slot_state(slot, crate::shard::SlotState::Migrating(target_addr));
                let hub = crate::cluster::get_cluster_hub(router.base_port);
                hub.slot_states
                    .write()
                    .insert(slot, ("migrating".to_string(), node));
                // Kept across a restart, as Redis saves its config
                // after every SETSLOT.
                let _ = hub.save_config();
                router.sync_slot_tables().await;
                out.extend_from_slice(b"+OK\r\n");
            }
            SetSlotSubcommand::Importing(node) => {
                let source_addr = if node.contains(':') {
                    node.clone()
                } else {
                    let hub = crate::cluster::get_cluster_hub(router.base_port);
                    let nodes = hub.nodes.read();
                    if let Some(n) = nodes.get(&node) {
                        format!("{}:{}", n.ip, n.port)
                    } else {
                        node.clone()
                    }
                };
                router.set_slot_state(slot, crate::shard::SlotState::Importing(source_addr));
                let hub = crate::cluster::get_cluster_hub(router.base_port);
                hub.slot_states
                    .write()
                    .insert(slot, ("importing".to_string(), node));
                // Kept across a restart, as Redis saves its config
                // after every SETSLOT.
                let _ = hub.save_config();
                router.sync_slot_tables().await;
                out.extend_from_slice(b"+OK\r\n");
            }
            SetSlotSubcommand::Stable => {
                router.set_slot_state(slot, crate::shard::SlotState::Stable);
                let hub = crate::cluster::get_cluster_hub(router.base_port);
                hub.slot_states.write().remove(&slot);
                let _ = hub.save_config();
                router.sync_slot_tables().await;
                out.extend_from_slice(b"+OK\r\n");
            }
            SetSlotSubcommand::Node(node) => {
                let my_id = router.my_id();
                let is_myself = node == "myself"
                    || node == my_id
                    || (0..router.num_shards).any(|s| node == format!("{:040x}", s + 1));
                let hub = crate::cluster::get_cluster_hub(router.base_port);
                hub.slot_states.write().remove(&slot);
                if is_myself {
                    let named_shard =
                        (0..router.num_shards).find(|&s| node == format!("{:040x}", s + 1));
                    // A shard owner only means something where keys
                    // are routed by slot. A server that isn't in a
                    // cluster routes keys by hash: recording an owner
                    // switched every key to slot routing, so keys
                    // stored before (the slot's own, just imported)
                    // were looked up on the wrong shard.
                    let slot_routed = router.cluster_enabled
                        || crate::cluster::has_active_cluster(router.base_port);
                    if slot_routed || named_shard.is_some() {
                        let shard = named_shard.unwrap_or_else(|| {
                            crate::router::slot_to_shard(slot, router.num_shards)
                        });
                        router.set_slot_owner(slot, shard);
                    }
                    router.set_slot_state(slot, crate::shard::SlotState::Stable);
                    // Also drops the slot from the previous owner in
                    // our view, so the cluster never shows it twice.
                    hub.take_slot(slot);
                } else {
                    let owner_id = {
                        let nodes = hub.nodes.read();
                        if nodes.contains_key(&node) {
                            Some(node.clone())
                        } else {
                            nodes
                                .values()
                                .find(|n| format!("{}:{}", n.ip, n.port) == node)
                                .map(|n| n.id.clone())
                        }
                    };
                    let target_addr = if node.contains(':') {
                        node
                    } else {
                        let nodes = hub.nodes.read();
                        if let Some(n) = nodes.get(&node) {
                            format!("{}:{}", n.ip, n.port)
                        } else {
                            node
                        }
                    };
                    // Giving a slot away does not bump our epoch
                    // (as in Redis): the new owner bumped its own,
                    // and peers take our smaller slot list at the
                    // same epoch. A bump here could take our epoch
                    // past the new owner's next one (ours rose to
                    // the cluster's highest, theirs only to the
                    // highest they had seen): our claim to the next
                    // slot of the reshard, still ours, then beat
                    // theirs when they took it, they gave it back,
                    // we dropped it on our SETSLOT NODE, and the
                    // slot was left without an owner.
                    match owner_id {
                        Some(id) => {
                            let was_mine = hub.owns_slot(slot);
                            hub.assign_slot(slot, &id);
                            if was_mine {
                                hub.follow_after_last_slot(&id);
                            }
                        }
                        None => crate::cluster::remove_slots(&mut hub.my_slots.write(), &[slot]),
                    }
                    router.set_slot_state(slot, crate::shard::SlotState::Moved(target_addr));
                }
                router.sync_slot_tables().await;
                // Peers learn the new owner (and its epoch) now.
                hub.broadcast_config();
                out.extend_from_slice(b"+OK\r\n");
            }
        },
        ClusterSubcommand::MigrateSlot { slot, host, port } => {
            match migrate_slot_to(router, slot, &host, port, None, 100).await {
                Ok(()) => out.extend_from_slice(b"+OK\r\n"),
                Err(e) => {
                    out.extend_from_slice(format!("-ERR migration failed: {}\r\n", e).as_bytes());
                    return false;
                }
            }
        }
        ClusterSubcommand::Rebalance {
            host,
            port,
            slots,
            weights,
            simulate,
            threshold,
            pipeline,
        } => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            let target_hp = match (host, port) {
                (Some(h), Some(p)) => Some((h, p, slots)),
                _ => None,
            };
            let pipeline_batch = pipeline;
            let opts = crate::cluster::RebalanceOptions {
                weights: weights.into_iter().collect(),
                simulate,
                threshold,
                pipeline: pipeline_batch,
                target_host_port: target_hp,
            };

            match hub.compute_rebalance_plan(&opts) {
                Ok(plans) => {
                    if simulate {
                        if plans.is_empty() {
                            out.extend_from_slice(
                                b"*1\r\n$49\r\n*** No rebalancing needed! All nodes balanced. ***\r\n",
                            );
                        } else {
                            let preview_count = plans.len().min(5);
                            write_resp_array_header(out, preview_count);
                            for p in plans.iter().take(preview_count) {
                                let desc = format!(
                                    "Moving slot {} from {} ({}) to {} ({})",
                                    p.slot,
                                    p.source_node_id,
                                    p.source_addr,
                                    p.target_node_id,
                                    p.target_addr
                                );
                                write_resp_bulk(out, desc.as_bytes());
                            }
                        }
                    } else {
                        match execute_rebalance_plans(router, &hub, &plans, pipeline_batch).await {
                            Ok(moved) => write_resp_integer(out, moved as i64),
                            Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
                        }
                    }
                }
                Err(e) => {
                    out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes());
                }
            }
        }
        ClusterSubcommand::Check => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            let report = hub.cluster_check();
            let desc = report.format_report();
            write_resp_bulk(out, desc.as_bytes());
        }
        ClusterSubcommand::Reshard {
            target_node_id,
            source_node_id,
            slots,
        } => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            match hub.compute_reshard_plan(&target_node_id, &source_node_id, slots) {
                Ok(plans) => match execute_rebalance_plans(router, &hub, &plans, 100).await {
                    Ok(moved) => write_resp_integer(out, moved as i64),
                    Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
                },
                Err(e) => {
                    out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes());
                }
            }
        }
        ClusterSubcommand::Failover { force } => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            let repl = crate::replication::cached_hub(router.base_port);
            // Without FORCE, like Redis: the master pauses its
            // writers and we take over only once we processed all it
            // acknowledged.
            let mut caught_up = Ok(());
            if !force && hub.replication_master_addr().is_some() {
                caught_up = match hub.manual_failover_start().await {
                    Ok(target) => {
                        let deadline = std::time::Instant::now()
                            + std::time::Duration::from_millis(
                                crate::cluster::MANUAL_FAILOVER_TIMEOUT_MS,
                            );
                        loop {
                            if repl.master_repl_offset.load(atomic::Ordering::SeqCst) >= target {
                                break Ok(());
                            }
                            if std::time::Instant::now() >= deadline {
                                break Err("Manual failover timed out".to_string());
                            }
                            monoio::time::sleep(std::time::Duration::from_millis(5)).await;
                        }
                    }
                    Err(e) => Err(e),
                };
            }
            if let Err(e) = caught_up {
                out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes());
                return false;
            }
            // End the link to the old master before taking over, so
            // nothing it sends lands after the promotion.
            if hub.replication_master_addr().is_some() {
                crate::replication::cached_hub(router.base_port)
                    .stop_sync_and_wait()
                    .await;
            }
            match router.cluster_failover(force) {
                Ok(_) => out.extend_from_slice(b"+OK\r\n"),
                Err(e) => {
                    let resp = format!("-ERR {}\r\n", e);
                    out.extend_from_slice(resp.as_bytes());
                }
            }
        }
        ClusterSubcommand::Reset { hard } => match router.cluster_reset(hard) {
            Ok(_) => out.extend_from_slice(b"+OK\r\n"),
            Err(e) => {
                let resp = format!("-ERR {}\r\n", e);
                out.extend_from_slice(resp.as_bytes());
            }
        },
        ClusterSubcommand::Forget(node_id) => match router.cluster_forget(&node_id) {
            Ok(_) => out.extend_from_slice(b"+OK\r\n"),
            Err(e) => {
                let resp = format!("-ERR {}\r\n", e);
                out.extend_from_slice(resp.as_bytes());
            }
        },
        ClusterSubcommand::Replicate(node_id) => match router.cluster_replicate(&node_id) {
            Ok((host, mport)) => {
                // The cluster role alone moves no data: replicate the
                // master like REPLICAOF does.
                let hub = crate::replication::cached_hub(router.base_port);
                if !hub.is_replicating_from(&host, mport) {
                    crate::log_notice!(
                        "CLUSTER REPLICATE {}: replicating {}:{}",
                        node_id,
                        host,
                        mport
                    );
                    crate::replication::start_replica_sync(
                        router.base_port,
                        host,
                        mport,
                        router.clone(),
                    );
                }
                out.extend_from_slice(b"+OK\r\n");
            }
            Err(e) => {
                let resp = format!("-ERR {}\r\n", e);
                out.extend_from_slice(resp.as_bytes());
            }
        },
        ClusterSubcommand::SaveConfig => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            match hub.save_config() {
                Ok(()) => out.extend_from_slice(b"+OK\r\n"),
                Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
            }
        }
        ClusterSubcommand::BumpEpoch => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            let new_epoch = hub.bump_config_epoch();
            out.extend_from_slice(format!("+BUMPED {}\r\n", new_epoch).as_bytes());
        }
        ClusterSubcommand::SetConfigEpoch(epoch) => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            match hub.set_config_epoch(epoch) {
                Ok(()) => out.extend_from_slice(b"+OK\r\n"),
                Err(e) => out.extend_from_slice(format!("-{}\r\n", e).as_bytes()),
            }
        }
        ClusterSubcommand::Migration(m) => {
            crate::asm::run_migration_command(router, m, out);
        }
        ClusterSubcommand::FlushSlots => {
            let hub = crate::cluster::get_cluster_hub(router.base_port);
            hub.my_slots.write().clear();
            hub.slot_states.write().clear();
            let _ = hub.save_config();
            out.extend_from_slice(b"+OK\r\n");
        }
    }
    false
}
