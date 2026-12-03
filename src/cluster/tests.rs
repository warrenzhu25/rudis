use super::*;

#[test]
fn test_nodes_conf_holds_no_pseudo_shard_nodes() {
    // A fresh cluster-mode node with 2 shards shows itself, without
    // its default slots, and saves only itself, with them.
    let hub = ClusterHub::new(7400);
    hub.cluster_enabled.store(true, Ordering::Relaxed);
    hub.num_shards.store(2, Ordering::Relaxed);
    let pseudo = format!("{:040x}", 2);
    let nodes = hub.cluster_nodes();
    assert_eq!(nodes.lines().count(), 1, "{nodes}");
    assert!(nodes.ends_with(" connected\n"), "{nodes}");
    let path = std::env::temp_dir().join(format!("nodes-pseudo-{}.conf", std::process::id()));
    hub.set_config_file(path.clone());
    hub.save_config().unwrap();
    let saved = std::fs::read_to_string(&path).unwrap();
    assert!(!saved.contains(&pseudo), "{saved}");
    assert!(
        saved.contains("myself,master - 0 0 0 connected 0-16383"),
        "{saved}"
    );

    // A file an older version wrote with the pseudo node loads without it.
    std::fs::write(
        &path,
        format!("{saved}{pseudo} 127.0.0.1:7401@17401 master - 0 0 2 connected 8192-16383\n"),
    )
    .unwrap();
    let restarted = ClusterHub::new(7400);
    assert!(restarted.load_config(&path).unwrap());
    assert!(restarted.nodes.read().is_empty());
    assert_eq!(*restarted.my_slots.read(), vec![(0, 16383)]);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn test_a_slot_taken_while_its_old_owner_still_claims_it_stays_taken() {
    // Mid-reshard: we take a slot (CLUSTER SETSLOT NODE myself) while
    // its old owner, which hasn't heard yet, keeps announcing it at its
    // epoch. Taking it bumps our epoch above that, so the slot stays
    // ours however the two interleave. The claim used to read our epoch
    // before our slots: landing between "add the slot" and "bump the
    // epoch", it saw the slot as ours at the old epoch and took it.
    let peer = |id: &str| ClusterNodeInfo {
        id: id.to_string(),
        ip: "127.0.0.1".to_string(),
        port: 7321,
        cport: 17321,
        flags: "master".to_string(),
        fail: FailState::Ok,
        shards: 0,
        master_id: "-".to_string(),
        ping_sent: 0,
        pong_recv: 0,
        config_epoch: 1000,
        link_state: "connected".to_string(),
        slots: vec![(0, 99)],
        hostname: String::new(),
        repl_offset: 0,
        human_nodename: String::new(),
    };
    let old_owner = "p".repeat(40);
    let hub = std::sync::Arc::new(ClusterHub::new(7320));
    *hub.my_id.write() = "a".repeat(40);
    hub.my_slots.write().clear();
    hub.slots_default.store(false, Ordering::SeqCst);
    hub.config_epoch.store(1, Ordering::SeqCst);
    hub.nodes
        .write()
        .insert(old_owner.clone(), peer(&old_owner));
    // The epoch the old owner announces: above ours until we take.
    let claim_epoch = std::sync::Arc::new(AtomicU64::new(1000));
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let claimer = {
        let (hub, stop, id, claim_epoch) = (
            hub.clone(),
            stop.clone(),
            old_owner.clone(),
            claim_epoch.clone(),
        );
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let e = claim_epoch.load(Ordering::SeqCst);
                hub.claim_slots(&id, Some(e), vec![(0, 99)]);
            }
        })
    };
    // Each round (epochs only grow, as in a cluster): the old owner
    // has the slot at an epoch above ours, which we know of; we take
    // the slot and must still have it.
    let mut lost = 0;
    for _ in 0..5_000 {
        hub.assign_slot(7, &old_owner);
        let e = hub.config_epoch.load(Ordering::SeqCst) + 1000;
        hub.current_epoch.fetch_max(e, Ordering::SeqCst);
        claim_epoch.store(e, Ordering::SeqCst);
        hub.take_slot(7);
        if !hub.owns_slot(7) {
            lost += 1;
        }
    }
    stop.store(true, Ordering::SeqCst);
    claimer.join().unwrap();
    assert_eq!(lost, 0, "taken slots went back to their old owner");
}

#[test]
fn test_masters_with_the_same_config_epoch_break_the_tie() {
    let peer = |id: &str, epoch: u64| ClusterNodeInfo {
        id: id.to_string(),
        ip: "127.0.0.1".to_string(),
        port: 7311,
        cport: 17311,
        flags: "master".to_string(),
        fail: FailState::Ok,
        shards: 0,
        master_id: "-".to_string(),
        ping_sent: 0,
        pong_recv: 0,
        config_epoch: epoch,
        link_state: "connected".to_string(),
        slots: Vec::new(),
        hostname: String::new(),
        repl_offset: 0,
        human_nodename: String::new(),
    };
    let (low, high) = ("a".repeat(40), "z".repeat(40));
    // Two masters both claim 0-100 at epoch 5 (a failover that picked
    // an epoch the old master had already reached).
    let hub_for = |me: &str, other: &str, port: u16| {
        let hub = ClusterHub::new(port);
        *hub.my_id.write() = me.to_string();
        *hub.my_slots.write() = vec![(0, 100)];
        hub.slots_default.store(false, Ordering::SeqCst);
        hub.config_epoch.store(5, Ordering::SeqCst);
        hub.current_epoch.store(5, Ordering::SeqCst);
        hub.nodes.write().insert(other.to_string(), peer(other, 5));
        hub
    };
    // The smaller id takes a new epoch, and with it keeps the slots.
    let hub = hub_for(&low, &high, 7310);
    hub.claim_slots(&high, Some(5), vec![(0, 100)]);
    assert_eq!(hub.config_epoch.load(Ordering::SeqCst), 6);
    assert_eq!(*hub.my_slots.read(), vec![(0, 100)]);
    // The larger id keeps its epoch, and gives the slots up once it
    // hears the new one.
    let hub = hub_for(&high, &low, 7312);
    hub.claim_slots(&low, Some(5), vec![(0, 100)]);
    assert_eq!(hub.config_epoch.load(Ordering::SeqCst), 5);
    assert_eq!(*hub.my_slots.read(), vec![(0, 100)]);
    hub.claim_slots(&low, Some(6), vec![(0, 100)]);
    assert!(hub.my_slots.read().is_empty());
    assert_eq!(*hub.role.read(), "slave");
}

#[test]
fn test_newer_claim_takes_slots_and_demotes_an_emptied_master() {
    let peer = |id: &str, port: u16, epoch: u64| ClusterNodeInfo {
        id: id.to_string(),
        ip: "127.0.0.1".to_string(),
        port,
        cport: port + 10000,
        flags: "master".to_string(),
        fail: FailState::Ok,
        shards: 0,
        master_id: "-".to_string(),
        ping_sent: 0,
        pong_recv: 0,
        config_epoch: epoch,
        link_state: "connected".to_string(),
        slots: Vec::new(),
        hostname: String::new(),
        repl_offset: 0,
        human_nodename: String::new(),
    };
    // We are the old master of 10923-16383 at epoch 0, back after a
    // failover promoted `new` at epoch 2.
    let hub = ClusterHub::new(7300);
    *hub.my_slots.write() = vec![(10923, 16383)];
    let new = "n".repeat(40);
    let other = "o".repeat(40);
    hub.nodes.write().insert(new.clone(), peer(&new, 7301, 0));
    hub.nodes
        .write()
        .insert(other.clone(), peer(&other, 7302, 0));

    // A claim no newer than ours takes nothing from us.
    hub.claim_slots(&other, Some(0), vec![(10923, 16383)]);
    assert_eq!(*hub.my_slots.read(), vec![(10923, 16383)]);
    assert!(hub.nodes.read()[&other].slots.is_empty());

    // The promoted replica's newer claim wins: we lose the slots and
    // follow it, so the slots are never served twice.
    hub.claim_slots(&new, Some(2), vec![(10923, 16383)]);
    assert!(hub.my_slots.read().is_empty());
    assert_eq!(hub.nodes.read()[&new].slots, vec![(10923, 16383)]);
    assert_eq!(*hub.role.read(), "slave");
    assert_eq!(*hub.master_id.read(), new);
    assert_eq!(hub.take_follow(), Some(("127.0.0.1".to_string(), 7301)));
    assert_eq!(hub.take_follow(), None);

    // A stale claim (another node still announcing the old epoch)
    // doesn't take the slots back from the newer owner.
    hub.claim_slots(&other, Some(1), vec![(10923, 16383)]);
    assert!(hub.nodes.read()[&other].slots.is_empty());
    assert_eq!(hub.nodes.read()[&new].slots, vec![(10923, 16383)]);
}

#[test]
fn test_bus_tick_pings_peers_in_parallel() {
    // 16 peers that accept but never answer, and one that answers.
    // Pinged one after another, the tick took one timeout per silent
    // peer (3.2 s here), delaying everyone's heartbeats (and inbound
    // PINGs queued behind it); in parallel it takes about one timeout.
    let hub = Arc::new(ClusterHub::new(7500));
    let mut silent = Vec::new();
    let add = |hub: &ClusterHub, id: String, listener: &TcpListener| {
        let port = listener.local_addr().unwrap().port();
        hub.nodes.write().insert(
            id.clone(),
            ClusterNodeInfo {
                id,
                ip: "127.0.0.1".to_string(),
                port: port - 10000,
                cport: port,
                flags: "master".to_string(),
                fail: FailState::Ok,
                shards: 0,
                master_id: "-".to_string(),
                ping_sent: 0,
                pong_recv: 0,
                config_epoch: 0,
                link_state: "connected".to_string(),
                slots: Vec::new(),
                hostname: String::new(),
                repl_offset: 0,
                human_nodename: String::new(),
            },
        );
    };
    let bind = || {
        (0..200)
            .find_map(|i| TcpListener::bind(("127.0.0.1", 47600 + i)).ok())
            .unwrap()
    };
    for i in 0..16 {
        let l = bind();
        add(&hub, format!("{:0>40}", format!("s{i}")), &l);
        silent.push(l); // accepted by the kernel, never answered
    }
    let answering = bind();
    let fast_id = "f".repeat(40);
    add(&hub, fast_id.clone(), &answering);
    let reply = format!("+PONG {fast_id} 0 master\r\n");
    std::thread::spawn(move || {
        for mut c in answering.incoming().flatten() {
            let mut buf = [0u8; 4096];
            let _ = c.read(&mut buf);
            let _ = c.write_all(reply.as_bytes());
        }
    });

    let started = std::time::Instant::now();
    cluster_bus_tick(&hub);
    let took = started.elapsed();
    assert!(took < Duration::from_millis(2000), "tick took {took:?}");
    assert!(hub.nodes.read()[&fast_id].pong_recv > 0);
    drop(silent);
}

#[test]
fn test_failover_epoch_outranks_every_epoch_seen() {
    // A replica of a master promoted at epoch 5 elsewhere: its manual
    // failover must pick an epoch above 5, or the tie leaves the slots
    // with the current owner and the replica a master of nothing.
    let hub = ClusterHub::new(7600);
    hub.my_slots.write().clear();
    let owner = "o".repeat(40);
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7601 {owner} 0"), &hub);
    handle_cluster_bus_line(&format!("PING {owner} 5 master 0-5460"), &hub);
    assert!(hub.current_epoch.load(Ordering::SeqCst) >= 5);
    hub.cluster_replicate(&owner).unwrap();
    hub.cluster_failover(false).unwrap();
    assert!(hub.config_epoch.load(Ordering::SeqCst) > 5);
    assert_eq!(*hub.my_slots.read(), vec![(0, 5460)]);
}

/// As in Redis, only a known node moves currentEpoch: a node just reset
/// (back to epoch 1) kept getting it raised by its old peers' PINGs.
#[test]
fn test_only_known_nodes_move_the_current_epoch() {
    let hub = ClusterHub::new(7610);
    let stranger = "s".repeat(40);
    handle_cluster_bus_line(&format!("PING {stranger} 9 master 0-5460"), &hub);
    assert_eq!(hub.current_epoch.load(Ordering::SeqCst), 1);
    let peer = "p".repeat(40);
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7611 {peer} 0"), &hub);
    handle_cluster_bus_line(&format!("PING {peer} 9 master 0-5460"), &hub);
    assert_eq!(hub.current_epoch.load(Ordering::SeqCst), 9);
}

/// A master that can reach fewer than a majority of the masters
/// serving slots marks the cluster down, and serves again only a
/// rejoin delay after the majority is reachable again.
#[test]
fn test_hostnames_are_gossiped_and_kept_in_nodes_conf() {
    let dir =
        std::env::temp_dir().join(format!("rudis_cluster_hostname_cfg_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("nodes-7740.conf");
    let hub = ClusterHub::new(7740);
    hub.set_config_file(path.clone());
    *hub.announce_hostname.write() = "me.example".to_string();
    let peer = "p".repeat(40);
    // A peer's PING announces its hostname.
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7741 {peer} 0"), &hub);
    handle_cluster_bus_line(
        &format!("PING {peer} 1 master 0-100 shards=1 port=7741 cport=17741 hostname=peer.example"),
        &hub,
    );
    assert_eq!(hub.nodes.read()[&peer].hostname, "peer.example");
    // And our PINGs announce ours.
    assert!(hub.ping_frame("").contains(" hostname=me.example"));
    // An invalid one is ignored.
    handle_cluster_bus_line(
        &format!("PING {peer} 1 master 0-100 hostname=bad,name"),
        &hub,
    );
    assert_eq!(hub.nodes.read()[&peer].hostname, "peer.example");
    hub.save_config().unwrap();
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(text.contains("@17741,peer.example "), "{text}");
    assert!(text.contains(",me.example "), "{text}");
    // Reloaded: the peer's hostname is back; ours comes from the
    // configuration only (none here), not from the file.
    let restarted = ClusterHub::new(7740);
    assert!(restarted.load_config(&path).unwrap());
    assert_eq!(restarted.nodes.read()[&peer].hostname, "peer.example");
    assert_eq!(restarted.my_hostname(), "");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_a_replica_follows_its_master_demoted_by_a_manual_failover() {
    // We replicate m; our sibling s gets promoted. We first hear m
    // announce itself a replica of s (before s's own slot claim
    // reaches us): we follow s.
    let hub = ClusterHub::new(7750);
    hub.my_slots.write().clear();
    hub.slots_default.store(false, Ordering::SeqCst);
    let (m, sib) = ("m".repeat(40), "s".repeat(40));
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7751 {m} 0"), &hub);
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7752 {sib} 0"), &hub);
    handle_cluster_bus_line(&format!("PING {m} 1 master 0-16383 port=7751"), &hub);
    handle_cluster_bus_line(&format!("PING {sib} 0 master port=7752"), &hub);
    hub.cluster_replicate(&m).unwrap();
    let _ = hub.take_follow();
    // s becomes a master in our view first (its PING without slots),
    // then m demotes itself to its replica.
    handle_cluster_bus_line(&format!("PING {m} 1 slave port=7751 of={sib}"), &hub);
    assert_eq!(*hub.master_id.read(), sib);
    assert_eq!(hub.take_follow(), Some(("127.0.0.1".to_string(), 7752)));
    // Already following it: nothing more.
    handle_cluster_bus_line(&format!("PING {m} 1 slave port=7751 of={sib}"), &hub);
    assert_eq!(hub.take_follow(), None);
}

/// Our live master's last slot migrates to another master: we follow
/// the slot's new owner with cluster-allow-replica-migration, else we
/// stay until our master turns replica, then follow its master (as a
/// sub-replica), as Redis.
#[test]
fn test_replica_follows_migrated_slots_only_when_allowed() {
    for allowed in [true, false] {
        let hub = ClusterHub::new(7755);
        hub.my_slots.write().clear();
        hub.slots_default.store(false, Ordering::SeqCst);
        hub.allow_replica_migration.store(allowed, Ordering::SeqCst);
        let (m, other) = ("m".repeat(40), "o".repeat(40));
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7756 {m} 0"), &hub);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7757 {other} 0"), &hub);
        handle_cluster_bus_line(&format!("PING {m} 1 master 0-0 port=7756"), &hub);
        handle_cluster_bus_line(&format!("PING {other} 2 master 1-16383 port=7757"), &hub);
        hub.cluster_replicate(&m).unwrap();
        let _ = hub.take_follow();
        // `other` takes m's only slot at a newer epoch; m lives on.
        handle_cluster_bus_line(&format!("PING {other} 3 master 0-16383 port=7757"), &hub);
        if allowed {
            assert_eq!(*hub.master_id.read(), other);
            assert_eq!(hub.take_follow(), Some(("127.0.0.1".to_string(), 7757)));
            continue;
        }
        assert_eq!(*hub.master_id.read(), m);
        assert_eq!(hub.take_follow(), None);
        // m becomes other's replica: we flatten onto other.
        handle_cluster_bus_line(&format!("PING {m} 1 slave port=7756 of={other}"), &hub);
        assert_eq!(*hub.master_id.read(), other);
        assert_eq!(hub.take_follow(), Some(("127.0.0.1".to_string(), 7757)));
    }
}

#[test]
fn test_cluster_replicas_and_count_failure_reports() {
    let hub = ClusterHub::new(7760);
    hub.my_slots.write().clear();
    hub.slots_default.store(false, Ordering::SeqCst);
    let (m, r1, r2) = ("m".repeat(40), "a".repeat(40), "b".repeat(40));
    for (id, port) in [(&m, 7761), (&r1, 7762), (&r2, 7763)] {
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 {port} {id} 0"), &hub);
    }
    handle_cluster_bus_line(&format!("PING {m} 1 master 0-16383 port=7761"), &hub);
    handle_cluster_bus_line(&format!("PING {r1} 0 slave port=7762 of={m}"), &hub);
    handle_cluster_bus_line(&format!("PING {r2} 0 slave port=7763 of={m}"), &hub);
    let replicas = hub.cluster_replicas(&m).unwrap();
    assert_eq!(replicas.len(), 2, "{replicas:?}");
    assert!(replicas.iter().all(|l| l.contains(&format!(" slave {m} "))));
    // We replicate m too: listed with the others.
    hub.cluster_replicate(&m).unwrap();
    assert_eq!(hub.cluster_replicas(&m).unwrap().len(), 3);
    assert_eq!(
        hub.cluster_replicas(&r1),
        Err("The specified node is not a master".to_string())
    );
    assert_eq!(
        hub.cluster_replicas(&"z".repeat(40)),
        Err(format!("Unknown node {}", "z".repeat(40)))
    );
    assert_eq!(hub.count_failure_reports(&m), Ok(0));
    hub.pfail_reports
        .write()
        .entry(m.clone())
        .or_default()
        .insert(r1.clone());
    assert_eq!(hub.count_failure_reports(&m), Ok(1));
    assert!(hub.count_failure_reports(&"z".repeat(40)).is_err());
}

#[test]
fn test_require_full_coverage_downs_the_cluster_while_a_slot_is_unserved() {
    let peer = |id: &str, slots: Vec<(u16, u16)>| ClusterNodeInfo {
        id: id.to_string(),
        ip: "127.0.0.1".to_string(),
        port: 7731,
        cport: 17731,
        flags: "master".to_string(),
        fail: FailState::Ok,
        shards: 0,
        master_id: "-".to_string(),
        ping_sent: 0,
        pong_recv: 0,
        config_epoch: 1,
        link_state: "connected".to_string(),
        slots,
        hostname: String::new(),
        repl_offset: 0,
        human_nodename: String::new(),
    };
    let state = |hub: &ClusterHub| {
        let info = hub.cluster_info();
        info.lines()
            .find_map(|l| l.strip_prefix("cluster_state:"))
            .unwrap_or_default()
            .trim()
            .to_string()
    };
    let hub = ClusterHub::new(7730);
    // A lone node on its default slots serves them all.
    update_coverage_state(&hub);
    assert!(!hub.is_down());
    // Joined: we serve 0-8191, a peer 8192-16382; 16383 has no owner.
    hub.slots_default.store(false, Ordering::SeqCst);
    *hub.my_slots.write() = vec![(0, 8191)];
    let other = "o".repeat(40);
    hub.nodes
        .write()
        .insert(other.clone(), peer(&other, vec![(8192, 16382)]));
    update_coverage_state(&hub);
    assert!(hub.is_down(), "a slot without an owner");
    assert_eq!(state(&hub), "fail");
    // Every slot served: up again.
    hub.nodes.write().get_mut(&other).unwrap().slots = vec![(8192, 16383)];
    update_coverage_state(&hub);
    assert!(!hub.is_down());
    assert_eq!(state(&hub), "ok");
    // The peer's master failed (no replica took over): down.
    hub.nodes.write().get_mut(&other).unwrap().fail = FailState::Fail;
    update_coverage_state(&hub);
    assert!(hub.is_down(), "slots of a failed master");
    assert_eq!(state(&hub), "fail");
    // cluster-require-full-coverage no: only the unserved slots are.
    hub.require_full_coverage.store(false, Ordering::SeqCst);
    update_coverage_state(&hub);
    assert!(!hub.is_down());
    assert_eq!(state(&hub), "ok");
}

#[test]
fn test_a_master_in_a_minority_marks_the_cluster_down() {
    let hub = ClusterHub::new(7710);
    *hub.role.write() = "master".to_string();
    *hub.my_slots.write() = vec![(0, 5460)];
    hub.node_timeout_ms.store(1000, Ordering::Relaxed);
    let node = |id: &str, slots: Vec<(u16, u16)>, fail: FailState| ClusterNodeInfo {
        id: id.to_string(),
        ip: "127.0.0.1".to_string(),
        port: 7711,
        cport: 17711,
        flags: "master".to_string(),
        fail,
        shards: 0,
        master_id: "-".to_string(),
        ping_sent: 0,
        pong_recv: 0,
        config_epoch: 0,
        link_state: "connected".to_string(),
        slots,
        hostname: String::new(),
        repl_offset: 0,
        human_nodename: String::new(),
    };
    let (a, b) = ("a".repeat(40), "b".repeat(40));
    hub.nodes
        .write()
        .insert(a.clone(), node(&a, vec![(5461, 10922)], FailState::Ok));
    hub.nodes
        .write()
        .insert(b.clone(), node(&b, vec![(10923, 16383)], FailState::PFail));
    // Two of three masters reachable (us and A): a majority.
    update_cluster_state(&hub, 10_000);
    assert!(!hub.cluster_down.load(Ordering::Relaxed));
    // Only us: a minority.
    hub.nodes.write().get_mut(&a).unwrap().fail = FailState::PFail;
    update_cluster_state(&hub, 11_000);
    assert!(hub.cluster_down.load(Ordering::Relaxed));
    assert!(hub.cluster_info().contains("cluster_state:fail"));
    // Majority back: still down for the rejoin delay (1 s), then up.
    hub.nodes.write().get_mut(&a).unwrap().fail = FailState::Ok;
    update_cluster_state(&hub, 11_500);
    assert!(hub.cluster_down.load(Ordering::Relaxed));
    update_cluster_state(&hub, 12_000);
    assert!(!hub.cluster_down.load(Ordering::Relaxed));
    // A replica, or a master without slots, is never in a minority.
    *hub.my_slots.write() = Vec::new();
    hub.nodes.write().get_mut(&a).unwrap().fail = FailState::PFail;
    update_cluster_state(&hub, 13_000);
    assert!(!hub.cluster_down.load(Ordering::Relaxed));
}

fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

#[test]
fn test_election_needs_data_and_a_majority_of_masters() {
    // We replicate M (0-5460), which failed; A and B serve the other
    // slots and vote. A always grants; B grants only when told to.
    let hub = ClusterHub::new(7700);
    hub.my_slots.write().clear();
    let m = "m".repeat(40);
    let b_grants = Arc::new(AtomicBool::new(false));
    let voter = |grants: Option<Arc<AtomicBool>>| {
        let l = (0..200)
            .find_map(|i| TcpListener::bind(("127.0.0.1", 47900 + i)).ok())
            .unwrap();
        let cport = l.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for mut c in l.incoming().flatten() {
                let mut buf = [0u8; 512];
                let _ = c.read(&mut buf);
                let yes = grants.as_ref().is_none_or(|g| g.load(Ordering::SeqCst));
                let reply: &[u8] = if yes {
                    b"+FAILOVER_AUTH_ACK x 1\r\n"
                } else {
                    b"-ERR vote rejected\r\n"
                };
                let _ = c.write_all(reply);
            }
        });
        cport
    };
    let node = |id: &str, cport: u16, slots: Vec<(u16, u16)>, fail: FailState| ClusterNodeInfo {
        id: id.to_string(),
        ip: "127.0.0.1".to_string(),
        port: cport - 10000,
        cport,
        flags: "master".to_string(),
        fail,
        shards: 0,
        master_id: "-".to_string(),
        ping_sent: 0,
        pong_recv: 0,
        config_epoch: 0,
        link_state: "connected".to_string(),
        slots,
        hostname: String::new(),
        repl_offset: 0,
        human_nodename: String::new(),
    };
    let (a_port, b_port) = (voter(None), voter(Some(b_grants.clone())));
    hub.nodes
        .write()
        .insert(m.clone(), node(&m, 17701, vec![(0, 5460)], FailState::Fail));
    let (a, b) = ("a".repeat(40), "b".repeat(40));
    hub.nodes.write().insert(
        a.clone(),
        node(&a, a_port, vec![(5461, 10922)], FailState::Ok),
    );
    hub.nodes.write().insert(
        b.clone(),
        node(&b, b_port, vec![(10923, 16383)], FailState::Ok),
    );
    *hub.role.write() = "slave".to_string();
    *hub.master_id.write() = m.clone();
    let won = |hub: &ClusterHub| *hub.role.read() == "master";

    // 1. Without the master's data, no election even if all would vote.
    b_grants.store(true, Ordering::SeqCst);
    hub.start_election();
    assert!(!won(&hub), "an empty replica took over");

    // 2. With data, one vote of three masters is not a majority (the
    // replica used to count a vote of its own).
    crate::replication::get_replication_hub(7700).pretend_synced();
    b_grants.store(false, Ordering::SeqCst);
    hub.start_election();
    assert!(!won(&hub), "promoted on one vote of three");

    // 3. Two of three would vote, but our data is too old for
    // cluster-replica-validity-factor (node timeout 15 s x 10 + 10 s
    // ping period): no election. Factor 0 lifts the bound.
    b_grants.store(true, Ordering::SeqCst);
    let repl = crate::replication::get_replication_hub(7700);
    let ago = |secs: u64| {
        repl.last_master_io_secs
            .store(unix_now_secs() - secs, Ordering::Relaxed)
    };
    ago(15 + 150 + 10 + 5);
    hub.start_election();
    assert!(!won(&hub), "a replica with stale data took over");
    hub.replica_validity_factor.store(0, Ordering::Relaxed);
    hub.start_election();
    assert!(won(&hub), "factor 0 still bounded the data age");
    assert_eq!(*hub.my_slots.read(), vec![(0, 5460)]);

    // 4. Within the bound, with the default factor: promoted too.
    let hub = ClusterHub::new(7701);
    hub.my_slots.write().clear();
    for (id, info) in [
        (&m, node(&m, 17701, vec![(0, 5460)], FailState::Fail)),
        (&a, node(&a, a_port, vec![(5461, 10922)], FailState::Ok)),
        (&b, node(&b, b_port, vec![(10923, 16383)], FailState::Ok)),
    ] {
        hub.nodes.write().insert(id.clone(), info);
    }
    *hub.role.write() = "slave".to_string();
    *hub.master_id.write() = m.clone();
    let repl = crate::replication::get_replication_hub(7701);
    repl.pretend_synced();
    repl.last_master_io_secs
        .store(unix_now_secs() - 20, Ordering::Relaxed);
    hub.start_election();
    assert!(won(&hub));
    assert_eq!(*hub.my_slots.read(), vec![(0, 5460)]);
}

#[test]
fn test_bus_tick_never_waits_on_my_slots_holding_nodes() {
    // Client commands check `my_slots`, then read `nodes` (MOVED). If
    // the tick held `nodes` while waiting for `my_slots`, a writer on
    // each (ADDSLOTS, a slot claim) could close a cycle and hang the
    // node. Hold `my_slots` for writing: a tick must block on it
    // without holding `nodes`.
    let hub = Arc::new(ClusterHub::new(7800));
    let guard = hub.my_slots.write();
    let ticking = hub.clone();
    let tick = std::thread::spawn(move || cluster_bus_tick(&ticking));
    std::thread::sleep(Duration::from_millis(100));
    let nodes_free = hub
        .nodes
        .try_write_for(Duration::from_millis(500))
        .is_some();
    drop(guard);
    tick.join().unwrap();
    assert!(
        nodes_free,
        "the tick held `nodes` while waiting for `my_slots`"
    );
}

#[test]
fn test_replicates_slot_only_for_its_masters_slots() {
    let hub = ClusterHub::new(7900);
    hub.my_slots.write().clear();
    let m = "m".repeat(40);
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7901 {m} 0"), &hub);
    handle_cluster_bus_line(&format!("PING {m} 0 master 0-5460"), &hub);
    assert!(!hub.replicates_slot(100), "a master replicates nothing");
    hub.cluster_replicate(&m).unwrap();
    assert!(hub.replicates_slot(100));
    assert!(!hub.replicates_slot(5461));
}

#[test]
fn test_pfail_follows_the_configured_node_timeout() {
    let hub = ClusterHub::new(7950);
    hub.node_timeout_ms.store(1000, Ordering::Relaxed);
    let now = now_ms();
    for (id, silent) in [("a", 1200u64), ("b", 800)] {
        let id = id.repeat(40);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7951 {id} 0"), &hub);
        hub.nodes.write().get_mut(&id).unwrap().pong_recv = now - silent;
        note_unreachable(&hub, &id, now, 99, false);
    }
    assert_eq!(hub.nodes.read()[&"a".repeat(40)].fail, FailState::PFail);
    assert_eq!(hub.nodes.read()[&"b".repeat(40)].fail, FailState::Ok);
}

#[test]
fn test_mfstart_pauses_a_masters_writers_until_it_steps_down() {
    let hub = ClusterHub::new(7960);
    hub.cluster_addslotsrange(&[(0, 16383)]).unwrap();
    hub.current_epoch.store(9, Ordering::SeqCst);
    let reply = handle_cluster_bus_line(&format!("MFSTART {}", "r".repeat(40)), &hub).unwrap();
    assert!(reply.starts_with("+MFOFFSET "), "{reply}");
    // With our current epoch, which the replica's failover epoch must
    // pass.
    assert_eq!(reply.split_whitespace().nth(2), Some("9"), "{reply}");
    // And our slots, which the replica takes over.
    assert_eq!(reply.split_whitespace().nth(3), Some("0-16383"), "{reply}");
    assert!(crate::connection::is_client_paused().is_some());
    // Stepping down (a newer claim takes all its slots) lifts the pause.
    let new = "n".repeat(40);
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7961 {new} 0"), &hub);
    hub.claim_slots(&new, Some(5), vec![(0, 16383)]);
    assert_eq!(*hub.role.read(), "slave");
    assert!(crate::connection::is_client_paused().is_none());
    // A replica can't be asked.
    let reply = handle_cluster_bus_line(&format!("MFSTART {}", "r".repeat(40)), &hub).unwrap();
    assert!(reply.starts_with("-ERR"), "{reply}");
    crate::connection::unpause_clients();
}

#[test]
fn test_peer_shards_give_single_hop_redirects() {
    // A peer announcing 2 shards serves slots 0-8191 on its port and
    // 8192-16383 on the next: CLUSTER SLOTS and MOVED say so.
    let hub = ClusterHub::new(7970);
    hub.my_slots.write().clear();
    let peer = "p".repeat(40);
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7971 {peer} 0"), &hub);
    handle_cluster_bus_line(
        &format!("PING {peer} 0 master 0-16383 shards=2 GOSSIP "),
        &hub,
    );
    let node = hub.nodes.read()[&peer].clone();
    assert_eq!(node.shards, 2);
    assert_eq!(node.port_for_slot(100), 7971);
    assert_eq!(node.port_for_slot(9000), 7972);
    let mut out = Vec::new();
    hub.cluster_slots(&mut out, 1);
    let slots = String::from_utf8_lossy(&out);
    assert!(
        slots.contains(":0\r\n:8191\r\n*3\r\n$9\r\n127.0.0.1\r\n:7971\r\n"),
        "{slots}"
    );
    assert!(
        slots.contains(":8192\r\n:16383\r\n*3\r\n$9\r\n127.0.0.1\r\n:7972\r\n"),
        "{slots}"
    );
    // A replica announces its master, so it is listed under it.
    let rep = "q".repeat(40);
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7981 {rep} 0"), &hub);
    handle_cluster_bus_line(
        &format!("PING {rep} 0 slave shards=2 of={peer} GOSSIP "),
        &hub,
    );
    assert_eq!(hub.nodes.read()[&rep].master_id, peer);
    let mut out = Vec::new();
    hub.cluster_slots(&mut out, 1);
    assert!(
        String::from_utf8_lossy(&out).contains(":7982\r\n"),
        "replica's shard-1 port listed"
    );
}

#[test]
fn test_pong_from_a_forgotten_node_changes_nothing() {
    // A gossip exchange started before CLUSTER RESET (or FORGET) can
    // answer after it: the reply is from a node we no longer know, and
    // Redis ignores messages from unknown senders. Its epoch raised our
    // current epoch (test_cluster_bus_gossip_failover_e2e saw a reset
    // node at epoch 2, not 1) and it claimed slots.
    let hub = ClusterHub::new(7203);
    hub.my_slots.write().clear();
    let peer = "p".repeat(40);
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7204 {peer} 1 0-5460"), &hub);
    hub.cluster_reset(true).unwrap();
    let epoch = hub.current_epoch.load(Ordering::SeqCst);
    assert!(hub.apply_pong(&peer, &format!("+PONG {peer} 7 master 0-5460 cepoch=7")));
    assert_eq!(hub.current_epoch.load(Ordering::SeqCst), epoch);
    assert!(hub.nodes.read().is_empty());
    assert!(!hub.owns_slot(0));
    let mut out = Vec::new();
    hub.cluster_slots(&mut out, 1);
    assert_eq!(out, b"*0\r\n", "the forgotten node's slots were claimed");
}

#[test]
fn test_gossiped_node_takes_its_slots_from_its_pongs() {
    // A node first heard of through gossip must accept its own PONGs,
    // even at epoch 0 (a fresh node), or its slots stay unknown here.
    let hub = ClusterHub::new(7200);
    hub.my_slots.write().clear();
    let sender = "s".repeat(40);
    let fresh = "f".repeat(40);
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7201 {sender} 1 0-5460"), &hub);
    handle_cluster_bus_line(
        &format!("PING {sender} 1 master 0-5460 GOSSIP {fresh},127.0.0.1,7202,17202,master,0"),
        &hub,
    );
    assert_eq!(hub.nodes.read()[&fresh].config_epoch, 0);
    assert!(hub.apply_pong(&fresh, &format!("+PONG {fresh} 0 master 10923-16383")));
    assert_eq!(hub.nodes.read()[&fresh].slots, vec![(10923, 16383)]);
}

#[test]
fn test_peers_on_other_hosts_may_share_our_port() {
    // Placeholders rather than `cluster_meet`, which flags a cluster as
    // active process-wide and so changes other tests' key routing.
    let port = 7130;
    crate::netsec::set_bind_addrs(port, crate::netsec::parse_bind_spec("127.0.0.1").unwrap());
    let hub = ClusterHub::new(port);
    assert!(hub.is_my_addr("127.0.0.1", port));
    assert!(hub.is_my_addr("localhost", port));
    assert!(!hub.is_my_addr("127.0.0.2", port));
    assert!(!hub.is_my_addr("127.0.0.1", port + 1));

    hub.add_meet_placeholder("p2", "127.0.0.2", port, port + 10000, 0);
    hub.add_meet_placeholder("p3", "127.0.0.3", port, port + 10000, 0);
    // Already known at that address: no second placeholder.
    assert!(!hub.add_meet_placeholder("p3b", "127.0.0.3", port, port + 10000, 0));
    let mut addrs: Vec<String> = hub
        .nodes
        .read()
        .values()
        .map(|n| format!("{}:{}", n.ip, n.port))
        .collect();
    addrs.sort();
    assert_eq!(
        addrs,
        [format!("127.0.0.2:{port}"), format!("127.0.0.3:{port}")]
    );

    // A wildcard bind is reached on any loopback address.
    let wild = 7131;
    crate::netsec::set_bind_addrs(wild, crate::netsec::parse_bind_spec("*").unwrap());
    let hub = ClusterHub::new(wild);
    assert!(hub.is_my_addr("127.0.0.2", wild));
    assert!(!hub.is_my_addr("10.1.2.3", wild));
}

#[test]
fn test_our_own_meet_is_not_taken_for_a_peer() {
    let hub = ClusterHub::new(7132);
    let me = hub.my_id();
    let reply = handle_cluster_bus_line(&format!("MEET 10.0.0.9 7132 {me} 3 0-16383"), &hub);
    assert!(reply.unwrap().starts_with("+PONG"));
    assert!(hub.nodes.read().is_empty());
}

#[test]
fn test_rebalance_target_is_found_by_address_not_port_alone() {
    let hub = ClusterHub::new(7133);
    for (id, ip) in [("a", "127.0.0.2"), ("b", "127.0.0.3")] {
        let id = id.repeat(40);
        hub.nodes.write().insert(
            id.clone(),
            ClusterNodeInfo {
                id,
                ip: ip.to_string(),
                port: 7000,
                cport: 17000,
                flags: "master".to_string(),
                fail: FailState::Ok,
                shards: 1,
                master_id: "-".to_string(),
                ping_sent: 0,
                pong_recv: 0,
                config_epoch: 1,
                link_state: "connected".to_string(),
                slots: Vec::new(),
                hostname: String::new(),
                repl_offset: 0,
                human_nodename: String::new(),
            },
        );
    }
    let plan = |host: &str, port: u16| {
        let opts = RebalanceOptions {
            target_host_port: Some((host.to_string(), port, Some(1))),
            ..RebalanceOptions::default()
        };
        hub.compute_rebalance_plan(&opts).unwrap()
    };
    let p = plan("127.0.0.3", 7000);
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].target_node_id, "b".repeat(40));
    assert_eq!(p[0].target_addr, "127.0.0.3:7000");
    // Port 7000 alone is ambiguous: a new target, not either master.
    let p = plan("10.9.9.9", 7000);
    assert_eq!(p[0].target_addr, "10.9.9.9:7000");
    assert!(![&"a".repeat(40), &"b".repeat(40)].contains(&&p[0].target_node_id));
}

#[test]
fn test_peer_addr_takes_ipv4_ipv6_and_hostnames() {
    assert_eq!(
        peer_addr("10.0.0.1", 17000),
        Some("10.0.0.1:17000".parse().unwrap())
    );
    // "2001:db8::1:17000" does not parse as a socket address.
    assert_eq!(
        peer_addr("2001:db8::1", 17000),
        Some("[2001:db8::1]:17000".parse().unwrap())
    );
    let local = peer_addr("localhost", 17000).expect("localhost resolves");
    assert!(local.ip().is_loopback() && local.port() == 17000, "{local}");
    assert_eq!(peer_addr("bad host\n", 17000), None);
    assert!(valid_announced_ip("redis-node-1.example.com"));
    assert!(valid_announced_ip("2001:db8::1"));
    assert!(!valid_announced_ip("redis-node\nnext"));
    assert!(!valid_announced_ip("0.0.0.0"));
}

#[test]
fn test_announced_address_is_what_peers_and_clients_see() {
    let hub = ClusterHub::new(7140);
    hub.cluster_enabled.store(true, Ordering::Relaxed);
    hub.num_shards.store(2, Ordering::Relaxed);
    // Unset: the address and ports we listen on.
    assert_eq!(
        (hub.my_ip().as_str(), hub.my_port(), hub.my_cport()),
        ("127.0.0.1", 7140, 17140)
    );
    assert!(
        hub.cluster_nodes()
            .contains(" 127.0.0.1:7140@17140 myself,master")
    );

    *hub.announce_ip.write() = Some("10.1.1.1".to_string());
    hub.announce_port.store(27000, Ordering::Relaxed);
    assert_eq!(hub.my_cport(), 37000); // announced port + 10000
    let nodes = hub.cluster_nodes();
    assert!(
        nodes.contains(" 10.1.1.1:27000@37000 myself,master"),
        "{nodes}"
    );
    let mut slots = Vec::new();
    hub.cluster_slots(&mut slots, 2);
    let slots = String::from_utf8(slots).unwrap();
    assert!(slots.contains("$8\r\n10.1.1.1\r\n:27000\r\n"), "{slots}");
    assert!(slots.contains("$8\r\n10.1.1.1\r\n:27001\r\n"), "{slots}");
    let mut shards = Vec::new();
    hub.cluster_shards(&mut shards);
    let shards = String::from_utf8(shards).unwrap();
    assert!(
        shards.contains("10.1.1.1") && !shards.contains("127.0.0.1"),
        "{shards}"
    );
    assert!(hub.is_my_addr("10.1.1.1", 27000));
    assert!(
        hub.announce_tokens()
            .contains("ip=10.1.1.1 port=27000 cport=37000")
    );

    hub.announce_bus_port.store(27555, Ordering::Relaxed);
    assert_eq!(hub.my_cport(), 27555);
    assert!(hub.cluster_nodes().contains(" 10.1.1.1:27000@27555 myself"));
}

#[test]
fn test_peers_take_announced_addresses_from_meet_and_ping() {
    let hub = ClusterHub::new(7141);
    let peer = "e".repeat(40);
    handle_cluster_bus_line(&format!("MEET 10.2.2.2 27100 {peer} 1  cport=27555"), &hub);
    let addr = |hub: &ClusterHub| {
        let nodes = hub.nodes.read();
        let n = &nodes[&peer];
        (n.ip.clone(), n.port, n.cport)
    };
    assert_eq!(addr(&hub), ("10.2.2.2".to_string(), 27100, 27555));
    // Without the token, the bus port is the port + 10000, as before.
    let old = "f".repeat(40);
    handle_cluster_bus_line(&format!("MEET 10.2.2.3 7000 {old} 1 0-5"), &hub);
    assert_eq!(hub.nodes.read()[&old].cport, 17000);

    // A changed announcement reaches peers with the next PING.
    handle_cluster_bus_line(
        &format!("PING {peer} 1 master shards=1 ip=10.3.3.3 port=27200 cport=27600 GOSSIP "),
        &hub,
    );
    assert_eq!(addr(&hub), ("10.3.3.3".to_string(), 27200, 27600));
    // Neither an IP address nor a hostname, or zero ports: ignored.
    handle_cluster_bus_line(
        &format!("PING {peer} 1 master shards=1 ip=not_a_host port=0 cport=0 GOSSIP "),
        &hub,
    );
    assert_eq!(addr(&hub), ("10.3.3.3".to_string(), 27200, 27600));
    // A hostname is an address too (cluster-announce-ip may be one).
    handle_cluster_bus_line(
        &format!(
            "PING {peer} 1 master shards=1 ip=node-7.example.com port=27200 cport=27600 GOSSIP "
        ),
        &hub,
    );
    assert_eq!(addr(&hub), ("node-7.example.com".to_string(), 27200, 27600));
    assert!(!valid_announced_ip("0.0.0.0"));
    assert!(valid_announced_ip("::1"));
    assert!(valid_human_nodename("my-redis-node-1"));
    assert!(valid_human_nodename(""));
    for bad in ["a\nb", "a\tb", "a b", "a,b", "a=b", "a\"b", "a'b", "a\\b"] {
        assert!(!valid_human_nodename(bad), "{bad:?}");
    }
}

#[test]
fn test_meet_takes_the_peers_address_from_its_connection_when_unannounced() {
    let ip = |s: &str| s.parse::<std::net::IpAddr>().unwrap();
    // The frame's own address is kept unless it is the default/wildcard.
    assert_eq!(meet_peer_ip("10.0.0.9", Some(ip("10.0.0.5"))), "10.0.0.9");
    assert_eq!(meet_peer_ip("127.0.0.1", Some(ip("10.0.0.5"))), "10.0.0.5");
    assert_eq!(meet_peer_ip("0.0.0.0", Some(ip("10.0.0.5"))), "10.0.0.5");
    assert_eq!(meet_peer_ip("garbage", Some(ip("10.0.0.5"))), "10.0.0.5");
    assert_eq!(
        meet_peer_ip("127.0.0.1", Some(ip("::ffff:10.0.0.5"))),
        "10.0.0.5"
    );
    assert_eq!(meet_peer_ip("127.0.0.1", None), "127.0.0.1");

    let hub = ClusterHub::new(7150);
    let peer = "d".repeat(40);
    let ends = (
        "10.0.0.5:41000".parse().unwrap(),
        "10.0.0.7:17150".parse().unwrap(),
    );
    handle_cluster_bus_line_from(&format!("MEET 127.0.0.1 7150 {peer} 1"), &hub, Some(ends));
    assert_eq!(hub.nodes.read()[&peer].ip, "10.0.0.5");
    // And we learned the address it reached us at.
    assert_eq!(hub.my_ip(), "10.0.0.7");
    assert!(hub.cluster_nodes().contains(" 10.0.0.7:7150@17150 myself"));
}

#[test]
fn test_learned_address_yields_to_announced_and_keeps_off_loopback() {
    let ip = |s: &str| s.parse::<std::net::IpAddr>().unwrap();
    let hub = ClusterHub::new(7151);
    assert_eq!(hub.my_ip(), "127.0.0.1");
    hub.learn_my_ip(ip("10.0.0.7"));
    assert_eq!(hub.my_ip(), "10.0.0.7");
    assert!(hub.is_my_addr("10.0.0.7", 7151));
    // A MEET over loopback does not replace a real address...
    hub.learn_my_ip(ip("127.0.0.1"));
    assert_eq!(hub.my_ip(), "10.0.0.7");
    // ...a wildcard is never learned, another real address is.
    hub.learn_my_ip(ip("0.0.0.0"));
    hub.learn_my_ip(ip("::ffff:10.0.0.8"));
    assert_eq!(hub.my_ip(), "10.0.0.8");
    // cluster-announce-ip wins, and stops learning.
    *hub.announce_ip.write() = Some("192.0.2.1".to_string());
    hub.learn_my_ip(ip("10.0.0.9"));
    assert_eq!(hub.my_ip(), "192.0.2.1");
    *hub.announce_ip.write() = None;
    assert_eq!(hub.my_ip(), "10.0.0.8");
}

#[test]
fn test_announcements_never_pair_a_given_away_slot_with_a_newer_epoch() {
    // A node gives slots away one by one as CLUSTER SETSLOT NODE does
    // (drop the slot, then bump the epoch) while its PINGs and PONGs
    // are built: none may carry a slot together with an epoch from
    // after the slot was dropped. Slot i is dropped before the bump to
    // epoch i + 2, so a frame at epoch e must hold no slot below e - 1.
    let hub = std::sync::Arc::new(ClusterHub::new(7990));
    const N: u16 = 3000;
    *hub.my_slots.write() = vec![(0, N - 1)];
    hub.slots_default.store(false, Ordering::SeqCst);
    hub.config_epoch.store(1, Ordering::SeqCst);
    hub.current_epoch.store(1, Ordering::SeqCst);
    let giver_done = std::sync::Arc::new(AtomicBool::new(false));
    let giver = {
        let hub = hub.clone();
        std::thread::spawn(move || {
            for slot in 0..N {
                remove_slots(&mut hub.my_slots.write(), &[slot]);
                hub.bump_config_epoch();
            }
        })
    };
    fn check(frame: &str, epoch_field: usize, slots_field: usize) {
        let f: Vec<&str> = frame.trim_end().split(' ').collect();
        let epoch: u64 = f[epoch_field].parse().unwrap();
        let lowest = f[slots_field]
            .split(',')
            .filter_map(|r| r.split('-').next()?.parse::<u64>().ok())
            .min();
        if let Some(lowest) = lowest {
            assert!(
                lowest + 2 > epoch,
                "slot {lowest}, given away before epoch {}, announced at epoch {epoch}",
                lowest + 2
            );
        }
    }
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let hub = hub.clone();
            let giver_done = giver_done.clone();
            std::thread::spawn(move || {
                while !giver_done.load(Ordering::SeqCst) {
                    check(&hub.ping_frame(""), 2, 4);
                    check(&pong_reply(&hub), 2, 4);
                }
            })
        })
        .collect();
    giver.join().unwrap();
    giver_done.store(true, Ordering::SeqCst);
    for r in readers {
        r.join().unwrap();
    }
}

#[test]
fn test_default_slots_are_never_announced_and_dropped_on_meeting_a_node() {
    // A fresh node serves every slot while alone, but announces none.
    let hub = ClusterHub::new(7980);
    assert!(hub.has_default_slots());
    assert!(hub.owns_slot(0) && hub.owns_slot(16383));
    assert!(
        !pong_reply(&hub).contains("0-16383"),
        "{}",
        pong_reply(&hub)
    );
    assert!(!hub.ping_frame("").contains("0-16383"));
    // Met by a node of a cluster: it serves only assigned slots.
    let peer = "p".repeat(40);
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7981 {peer} 1 0-8191"), &hub);
    assert!(!hub.has_default_slots());
    assert!(hub.my_slots.read().is_empty());
    assert!(!hub.owns_slot(0) && !hub.owns_slot(16383));
    assert!(hub.nodes.read()[&peer].slots == vec![(0, 8191)]);

    // A PING from a node it doesn't know does the same.
    let hub = ClusterHub::new(7982);
    handle_cluster_bus_line(&format!("PING {peer} 1 master 0-8191 GOSSIP "), &hub);
    assert!(hub.my_slots.read().is_empty());

    // Slots assigned to it, all of them included, stay when it meets nodes.
    let hub = ClusterHub::new(7984);
    hub.cluster_addslotsrange(&[(0, 16383)]).unwrap();
    assert!(!hub.has_default_slots());
    assert!(pong_reply(&hub).contains(" 0-16383 "));
    handle_cluster_bus_line(&format!("MEET 127.0.0.1 7985 {peer} 0"), &hub);
    assert_eq!(*hub.my_slots.read(), vec![(0, 16383)]);

    // ADDSLOTS replaces the default slots; DELSLOTS keeps the rest.
    let hub = ClusterHub::new(7986);
    hub.cluster_addslots(&[5]).unwrap();
    assert_eq!(*hub.my_slots.read(), vec![(5, 5)]);
    let hub = ClusterHub::new(7987);
    hub.cluster_delslotsrange(&[(0, 99)]).unwrap();
    assert_eq!(*hub.my_slots.read(), vec![(100, 16383)]);
    assert!(!hub.has_default_slots());
}

#[test]
fn test_default_slots_survive_a_restart_but_assigned_ones_stay_assigned() {
    let path = std::env::temp_dir().join(format!("nodes-default-{}.conf", std::process::id()));
    let hub = ClusterHub::new(7990);
    hub.set_config_file(path.clone());
    hub.save_config().unwrap();
    let restarted = ClusterHub::new(7990);
    assert!(restarted.load_config(&path).unwrap());
    assert!(restarted.has_default_slots());
    assert_eq!(*restarted.my_slots.read(), vec![(0, 16383)]);

    hub.cluster_addslotsrange(&[(0, 16383)]).unwrap();
    let restarted = ClusterHub::new(7990);
    assert!(restarted.load_config(&path).unwrap());
    assert!(!restarted.has_default_slots());
    assert_eq!(*restarted.my_slots.read(), vec![(0, 16383)]);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn test_cluster_info_counts_slots_by_their_masters_health() {
    let hub = ClusterHub::new(7994);
    assert!(
        hub.cluster_info()
            .contains("cluster_slots_assigned:16384\r\n")
    );
    hub.cluster_addslotsrange(&[(0, 99)]).unwrap();
    let peer = |id: &str, slots: Vec<(u16, u16)>, flags: &str, fail| ClusterNodeInfo {
        id: id.to_string(),
        ip: "127.0.0.1".to_string(),
        port: 7995,
        cport: 17995,
        flags: flags.to_string(),
        fail,
        shards: 1,
        master_id: "-".to_string(),
        ping_sent: 0,
        pong_recv: 0,
        config_epoch: 1,
        link_state: "connected".to_string(),
        slots,
        hostname: String::new(),
        repl_offset: 0,
        human_nodename: String::new(),
    };
    {
        let mut nodes = hub.nodes.write();
        for n in [
            peer("a", vec![(100, 199)], "master", FailState::PFail),
            peer("b", vec![(200, 299), (300, 309)], "master", FailState::Fail),
            peer("c", vec![(400, 499)], "master", FailState::Ok),
            peer("d", Vec::new(), "slave", FailState::Ok),
            peer("e", Vec::new(), "master", FailState::Ok),
        ] {
            nodes.insert(n.id.clone(), n);
        }
    }
    let info = hub.cluster_info();
    for field in [
        "cluster_slots_assigned:410\r\n",
        "cluster_slots_ok:200\r\n",
        "cluster_slots_pfail:100\r\n",
        "cluster_slots_fail:110\r\n",
        "cluster_known_nodes:6\r\n",
        "cluster_size:4\r\n",
    ] {
        assert!(info.contains(field), "{field} in {info}");
    }
}

#[test]
fn test_slot_assignment_is_checked_as_in_redis() {
    let hub = ClusterHub::new(7996);
    hub.cluster_addslotsrange(&[(0, 99)]).unwrap();
    hub.nodes.write().insert(
        "peer".to_string(),
        ClusterNodeInfo {
            id: "peer".to_string(),
            ip: "127.0.0.1".to_string(),
            port: 7997,
            cport: 17997,
            flags: "master".to_string(),
            fail: FailState::Ok,
            shards: 1,
            master_id: "-".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: 1,
            link_state: "connected".to_string(),
            slots: vec![(200, 299)],
            hostname: String::new(),
            repl_offset: 0,
            human_nodename: String::new(),
        },
    );
    // A slot some node holds can't be added: it would have two owners.
    assert_eq!(
        hub.cluster_addslots(&[150, 50]).unwrap_err(),
        "ERR Slot 50 is already busy"
    );
    assert_eq!(
        hub.cluster_addslotsrange(&[(150, 250)]).unwrap_err(),
        "ERR Slot 200 is already busy"
    );
    assert_eq!(
        hub.cluster_addslots(&[150, 151, 150]).unwrap_err(),
        "ERR Slot 150 specified multiple times"
    );
    assert_eq!(
        hub.cluster_delslotsrange(&[(90, 99), (95, 96)])
            .unwrap_err(),
        "ERR Slot 95 specified multiple times"
    );
    assert_eq!(
        hub.cluster_delslots(&[50, 150]).unwrap_err(),
        "ERR Slot 150 is already unassigned"
    );
    // Nothing changed on an error.
    assert_eq!(*hub.my_slots.read(), vec![(0, 99)]);
    hub.cluster_addslotsrange(&[(150, 199)]).unwrap();
    hub.cluster_delslots(&[0]).unwrap();
    assert_eq!(*hub.my_slots.read(), vec![(1, 99), (150, 199)]);
}

#[test]
fn test_cluster_replicate_returns_the_master_to_sync_from() {
    let peer = |id: &str, port: u16, flags: &str| ClusterNodeInfo {
        id: id.to_string(),
        ip: "127.0.0.1".to_string(),
        port,
        cport: port + 10000,
        flags: flags.to_string(),
        fail: FailState::Ok,
        shards: 0,
        master_id: "-".to_string(),
        ping_sent: 0,
        pong_recv: 0,
        config_epoch: 1,
        link_state: "connected".to_string(),
        slots: Vec::new(),
        hostname: String::new(),
        repl_offset: 0,
        human_nodename: String::new(),
    };
    let hub = ClusterHub::new(7100);
    let master = "m".repeat(40);
    let replica = "r".repeat(40);
    hub.nodes
        .write()
        .insert(master.clone(), peer(&master, 7101, "master"));
    hub.nodes
        .write()
        .insert(replica.clone(), peer(&replica, 7102, "slave"));

    // A fresh node gives up the default slots it starts with.
    assert!(hub.has_default_slots());
    // A master serving slots would lose its keys to the sync.
    hub.cluster_addslotsrange(&[(0, 100)]).unwrap();
    assert!(
        hub.cluster_replicate(&master)
            .unwrap_err()
            .contains("without assigned slots")
    );
    hub.my_slots.write().clear();
    assert_eq!(
        hub.cluster_replicate(&hub.my_id()).unwrap_err(),
        "Can't replicate myself"
    );
    assert!(
        hub.cluster_replicate(&replica)
            .unwrap_err()
            .contains("not a replica")
    );
    assert!(
        hub.cluster_replicate(&"x".repeat(40))
            .unwrap_err()
            .starts_with("Unknown node")
    );
    assert_eq!(hub.replication_master_addr(), None);

    assert_eq!(
        hub.cluster_replicate(&master),
        Ok(("127.0.0.1".to_string(), 7101))
    );
    assert_eq!(
        hub.replication_master_addr(),
        Some(("127.0.0.1".to_string(), 7101))
    );

    // A restart (nodes.conf) knows which master to resume replicating.
    let path = std::env::temp_dir().join(format!("nodes-repl-{}.conf", std::process::id()));
    hub.set_config_file(path.clone());
    hub.save_config().unwrap();
    let restarted = ClusterHub::new(7100);
    assert!(restarted.load_config(&path).unwrap());
    assert_eq!(
        restarted.replication_master_addr(),
        Some(("127.0.0.1".to_string(), 7101))
    );
    let _ = std::fs::remove_file(&path);

    assert!(restarted.cluster_failover(false).is_ok());
    assert_eq!(restarted.replication_master_addr(), None);
    assert!(
        restarted
            .cluster_failover(false)
            .unwrap_err()
            .contains("to a replica")
    );
}

#[test]
fn test_cluster_quorum_pfail_to_fail_escalation() {
    let hub = ClusterHub::new(7000);
    let node2_id = "node2_abcdef0123456789abcdef0123456789abcd".to_string();
    let node3_id = "node3_abcdef0123456789abcdef0123456789abcd".to_string();

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    // Insert Node 2 and Node 3 as masters
    {
        let mut nodes = hub.nodes.write();
        nodes.insert(
            node2_id.clone(),
            ClusterNodeInfo {
                id: node2_id.clone(),
                ip: "127.0.0.1".to_string(),
                port: 7001,
                cport: 17001,
                flags: "master".to_string(),
                fail: FailState::Ok,
                shards: 0,
                master_id: "-".to_string(),
                ping_sent: now,
                pong_recv: now.saturating_sub(6000), // silent for 6s (>5s PFAIL threshold)
                config_epoch: 1,
                link_state: "connected".to_string(),
                slots: vec![(0, 5460)],
                hostname: String::new(),
                repl_offset: 0,
                human_nodename: String::new(),
            },
        );
        nodes.insert(
            node3_id.clone(),
            ClusterNodeInfo {
                id: node3_id.clone(),
                ip: "127.0.0.1".to_string(),
                port: 7002,
                cport: 17002,
                flags: "master".to_string(),
                fail: FailState::Ok,
                shards: 0,
                master_id: "-".to_string(),
                ping_sent: now,
                pong_recv: now,
                config_epoch: 1,
                link_state: "connected".to_string(),
                slots: vec![(5461, 10922)],
                hostname: String::new(),
                repl_offset: 0,
                human_nodename: String::new(),
            },
        );
    }

    // Masters serving slots: hub(7000) + node2 + node3 = 3, quorum 2.
    let quorum = failure_quorum(true, false, &hub.nodes.read());
    assert_eq!(quorum, 2);
    let node2_line = |hub: &ClusterHub| {
        hub.cluster_nodes()
            .lines()
            .find(|l| l.starts_with(&node2_id))
            .unwrap()
            .to_string()
    };

    // 1. Silent past the node timeout, our view alone: PFAIL, and it
    // keeps its role (and slots).
    note_unreachable(&hub, &node2_id, now, quorum, false);
    assert!(
        node2_line(&hub).contains(" master,fail? "),
        "{}",
        node2_line(&hub)
    );
    assert!(
        node2_line(&hub).ends_with(" 0-5460"),
        "{}",
        node2_line(&hub)
    );

    // 2. A replica's report does not count toward the quorum.
    let replica_id = "node4_abcdef0123456789abcdef0123456789abcd".to_string();
    let replica = ClusterNodeInfo {
        flags: "slave".to_string(),
        id: replica_id.clone(),
        port: 7003,
        cport: 17003,
        slots: Vec::new(),
        ..hub.nodes.read()[&node3_id].clone()
    };
    hub.nodes.write().insert(replica_id.clone(), replica);
    hub.pfail_reports
        .write()
        .entry(node2_id.clone())
        .or_default()
        .insert(replica_id.clone());
    note_unreachable(&hub, &node2_id, now, quorum, false);
    assert_eq!(hub.nodes.read()[&node2_id].fail, FailState::PFail);

    // 3. Node 3 (a master) gossips that it can't reach node 2 either:
    // FAIL.
    handle_cluster_bus_line(
        &format!(
            "PING {node3_id} 1 master 5461-10922 GOSSIP {node2_id},127.0.0.1,7001,17001,master|fail?,1"
        ),
        &hub,
    );
    assert!(hub.pfail_reports.read()[&node2_id].contains(&node3_id));
    note_unreachable(&hub, &node2_id, now, quorum, false);
    assert!(
        node2_line(&hub).contains(" master,fail "),
        "{}",
        node2_line(&hub)
    );

    // 4. Reading CLUSTER NODES changes nothing; hearing from the node
    // again clears it.
    let _ = hub.cluster_nodes();
    assert_eq!(hub.nodes.read()[&node2_id].fail, FailState::Fail);
    handle_cluster_bus_line(&format!("PING {} 1 master 0-5460", node2_id), &hub);
    assert_eq!(hub.nodes.read()[&node2_id].fail, FailState::Ok);
    assert!(
        node2_line(&hub).contains(" master - "),
        "{}",
        node2_line(&hub)
    );

    // 5. Test cluster_forget cleans up pfail_reports
    hub.pfail_reports
        .write()
        .entry(node2_id.clone())
        .or_default()
        .insert(node3_id.clone());
    assert!(!hub.pfail_reports.read().get(&node2_id).unwrap().is_empty());
    hub.cluster_forget(&node2_id).unwrap();
    assert!(!hub.pfail_reports.read().contains_key(&node2_id));
}

/// Nodes announce their human nodename; an invalid one is ignored, and
/// our PINGs carry ours.
#[test]
fn test_human_nodename_is_gossiped() {
    let hub = Arc::new(ClusterHub::new(7195));
    let peer = "a".repeat(40);
    handle_cluster_bus_line(
        &format!(
            "PING {} 1 master GOSSIP {peer},127.0.0.1,7001,17001,master,1",
            "z".repeat(40)
        ),
        &hub,
    );
    handle_cluster_bus_line(&format!("PING {peer} 1 master nodename=prod-1"), &hub);
    assert_eq!(hub.nodes.read()[&peer].human_nodename, "prod-1");
    handle_cluster_bus_line(&format!("PING {peer} 1 master nodename=bad\\x"), &hub);
    assert_eq!(hub.nodes.read()[&peer].human_nodename, "prod-1");
    *hub.human_nodename.write() = "me-1".to_string();
    assert!(hub.ping_frame("").contains(" nodename=me-1"));
}

/// Nodes announce their current epoch; ours rises to a known peer's
/// (not an unknown node's), and our PINGs carry ours.
#[test]
fn test_current_epoch_spreads_through_pings() {
    let hub = Arc::new(ClusterHub::new(7190));
    let known = "a".repeat(40);
    handle_cluster_bus_line(
        &format!(
            "PING {} 1 master GOSSIP {known},127.0.0.1,7001,17001,master,1",
            "z".repeat(40)
        ),
        &hub,
    );
    let before = hub.current_epoch.load(Ordering::SeqCst);
    handle_cluster_bus_line(&format!("PING {} 1 master cepoch=50", "u".repeat(40)), &hub);
    assert_eq!(hub.current_epoch.load(Ordering::SeqCst), before);
    handle_cluster_bus_line(&format!("PING {known} 1 master cepoch=9"), &hub);
    assert_eq!(hub.current_epoch.load(Ordering::SeqCst), before.max(9));
    assert!(
        hub.ping_frame("")
            .contains(&format!(" cepoch={}", before.max(9)))
    );
}

/// A master votes only for an epoch that beats both its current epoch
/// and the failed master's config epoch (a claim at the master's epoch
/// ties it, and the master keeps the slots on a tie); a refusal names
/// the epoch to beat.
#[test]
fn test_vote_needs_an_epoch_above_the_failed_masters() {
    let hub = Arc::new(ClusterHub::new(7180));
    let m = "a".repeat(40);
    let r = "b".repeat(40);
    handle_cluster_bus_line(
        &format!(
            "PING {} 1 master GOSSIP {m},127.0.0.1,7001,17001,master,1",
            "z".repeat(40)
        ),
        &hub,
    );
    handle_cluster_bus_line(&format!("PING {m} 5 master 0-100"), &hub);
    hub.nodes.write().get_mut(&m).unwrap().fail = FailState::Fail;
    assert_eq!(hub.nodes.read()[&m].config_epoch, 5);
    // We serve slots, so we vote.
    *hub.my_slots.write() = vec![(101, 16383)];
    let ask = |epoch: u64| {
        handle_cluster_bus_line(&format!("FAILOVER_AUTH_REQUEST {r} {epoch} {m}"), &hub)
            .unwrap_or_default()
    };
    // The master's own epoch: refused, told to beat 5.
    let no = ask(5);
    assert!(
        no.starts_with("-ERR vote rejected") && no.contains("epoch=5"),
        "{no}"
    );
    assert!(ask(6).starts_with("+FAILOVER_AUTH_ACK"));
    // And not twice for one epoch.
    assert!(ask(6).starts_with("-ERR"));
}

/// `cluster-replica-votes`: every node is a voter, but only while fewer
/// than 3 masters serve slots; the failure quorum then counts them all.
#[test]
fn test_replicas_vote_only_with_the_setting_and_fewer_than_3_masters() {
    let hub = Arc::new(ClusterHub::new(7182));
    *hub.role.write() = "slave".to_string();
    hub.my_slots.write().clear();
    let (m, r) = ("a".repeat(40), "b".repeat(40));
    handle_cluster_bus_line(
        &format!(
            "PING {} 1 master GOSSIP {m},127.0.0.1,7001,17001,master,1;{r},127.0.0.1,7002,17002,slave,1",
            "z".repeat(40)
        ),
        &hub,
    );
    handle_cluster_bus_line(&format!("PING {m} 1 master 0-16383"), &hub);
    let nodes = || hub.nodes.read().clone();
    let z = "z".repeat(40);
    hub.nodes.write().remove(&z);
    assert!(!hub.replicas_vote(false, &nodes()), "off by default");
    assert_eq!(failure_quorum(false, false, &nodes()), 1);
    hub.replica_votes.store(true, Ordering::Relaxed);
    assert!(hub.replicas_vote(false, &nodes()));
    // The master, the other replica and us: 2 of 3.
    assert_eq!(failure_quorum(false, true, &nodes()), 2);
    // Three masters serving slots: Redis's rule again.
    for (id, port, slots) in [("c", 7003, "0-1"), ("d", 7004, "2-3")] {
        let id = id.repeat(40);
        handle_cluster_bus_line(
            &format!("PING {z} 1 master GOSSIP {id},127.0.0.1,{port},1{port},master,1"),
            &hub,
        );
        handle_cluster_bus_line(&format!("PING {id} 2 master {slots}"), &hub);
    }
    hub.nodes.write().remove(&z);
    assert!(!hub.replicas_vote(false, &nodes()));
}

/// With `cluster-replica-votes` a replica grants votes like a master
/// (one per epoch, for a failed master), but only to a candidate that
/// says how much of the master's data it holds, at least as much as
/// this replica.
#[test]
fn test_replica_votes_for_a_candidate_holding_as_much_data() {
    let hub = Arc::new(ClusterHub::new(7183));
    *hub.role.write() = "slave".to_string();
    hub.my_slots.write().clear();
    let (m, c) = ("a".repeat(40), "b".repeat(40));
    handle_cluster_bus_line(
        &format!(
            "PING {} 1 master GOSSIP {m},127.0.0.1,7001,17001,master,1;{c},127.0.0.1,7002,17002,slave,1",
            "z".repeat(40)
        ),
        &hub,
    );
    handle_cluster_bus_line(&format!("PING {m} 1 master 0-16383"), &hub);
    hub.nodes.write().remove(&"z".repeat(40));
    hub.nodes.write().get_mut(&m).unwrap().fail = FailState::Fail;
    let ask = |req: &str| handle_cluster_bus_line(req, &hub).unwrap_or_default();
    let offset = hub.my_repl_offset();
    // Off: a replica has no vote.
    assert!(ask(&format!("FAILOVER_AUTH_REQUEST {c} 2 {m} {offset}")).starts_with("-ERR"));
    hub.replica_votes.store(true, Ordering::Relaxed);
    // A candidate that doesn't say its offset: no vote.
    assert!(ask(&format!("FAILOVER_AUTH_REQUEST {c} 2 {m}")).starts_with("-ERR"));
    assert!(
        ask(&format!("FAILOVER_AUTH_REQUEST {c} 2 {m} {offset}")).starts_with("+FAILOVER_AUTH_ACK")
    );
    // One vote per epoch.
    assert!(ask(&format!("FAILOVER_AUTH_REQUEST {c} 2 {m} {offset}")).starts_with("-ERR"));
}

/// CLUSTER SLOTS leaves failed replicas out, as Redis.
#[test]
fn test_cluster_slots_omits_failed_replicas() {
    let hub = Arc::new(ClusterHub::new(7170));
    let m = "a".repeat(40);
    let (ok, dead) = ("b".repeat(40), "c".repeat(40));
    // A peer gossips them all in; then each announces itself.
    handle_cluster_bus_line(
        &format!(
            "PING {} 1 master GOSSIP {m},127.0.0.1,7001,17001,master,1;\
             {ok},127.0.0.1,7002,17002,slave,1;{dead},127.0.0.1,7003,17003,slave,1",
            "z".repeat(40)
        ),
        &hub,
    );
    handle_cluster_bus_line(&format!("PING {m} 1 master 0-16383"), &hub);
    for id in [&ok, &dead] {
        handle_cluster_bus_line(&format!("PING {id} 1 slave of={m}"), &hub);
    }
    hub.nodes.write().get_mut(&dead).unwrap().fail = FailState::Fail;
    let mut out = Vec::new();
    hub.cluster_slots(&mut out, 1);
    let out = String::from_utf8_lossy(&out);
    assert!(out.contains(&ok), "{out}");
    assert!(!out.contains(&dead), "{out}");
}

/// Replicas announce their replication offset; a candidate ranks below
/// each live sibling replica of the same master holding more data.
#[test]
fn test_election_rank_follows_announced_offsets() {
    let hub = Arc::new(ClusterHub::new(7160));
    let m = "a".repeat(40);
    let (r1, r2, r3, other) = (
        "b".repeat(40),
        "c".repeat(40),
        "d".repeat(40),
        "e".repeat(40),
    );
    handle_cluster_bus_line(&format!("PING {m} 1 master 0-100"), &hub);
    // Each sibling gossips itself in, then PINGs its own announcement.
    for (id, of, offset) in [
        (&r1, &m, 900),
        (&r2, &m, 100),
        (&r3, &m, 500),
        (&other, &r1, 5000),
    ] {
        handle_cluster_bus_line(
            &format!("PING {m} 1 master 0-100 GOSSIP {id},127.0.0.1,7002,17002,slave,1"),
            &hub,
        );
        handle_cluster_bus_line(&format!("PING {id} 1 slave of={of} offset={offset}"), &hub);
    }
    assert_eq!(hub.nodes.read()[&r1].repl_offset, 900);
    // At 500: r1 (900) is ahead; r2 is behind; `other` replicates
    // someone else.
    assert_eq!(hub.election_rank(&m, 500), 1);
    assert_eq!(hub.election_rank(&m, 1000), 0);
    assert_eq!(hub.election_rank(&m, 0), 3);
    // A failed sibling doesn't count.
    hub.nodes.write().get_mut(&r1).unwrap().fail = FailState::Fail;
    assert_eq!(hub.election_rank(&m, 500), 0);
    // A master announces no offset.
    handle_cluster_bus_line(&format!("PING {r3} 2 master offset=7"), &hub);
    assert_eq!(hub.nodes.read()[&r3].repl_offset, 0);
}

/// CLUSTER FORGET refuses unknown nodes and ourselves, keeps the node
/// out of gossip for the ban, and a peer's FORGET does the same here.
#[test]
fn test_cluster_forget_bans_node_from_gossip() {
    let hub = Arc::new(ClusterHub::new(7150));
    let peer = "a".repeat(40);
    let x = "b".repeat(40);
    let y = "c".repeat(40);
    let gossip = |id: &str| {
        handle_cluster_bus_line(
            &format!("PING {peer} 1 master 0-100 GOSSIP {id},127.0.0.1,7002,17002,master,1"),
            &hub,
        );
    };
    gossip(&x);
    gossip(&y);
    assert!(hub.nodes.read().contains_key(&x));
    assert!(hub.nodes.read().contains_key(&y));

    assert!(
        hub.cluster_forget(&hub.my_id())
            .unwrap_err()
            .contains("myself")
    );
    assert!(
        hub.cluster_forget(&"d".repeat(40))
            .unwrap_err()
            .starts_with("Unknown node")
    );
    hub.cluster_forget(&x).unwrap();
    assert!(!hub.nodes.read().contains_key(&x));
    // Still gossiped by others: not added back during the ban.
    gossip(&x);
    assert!(!hub.nodes.read().contains_key(&x));

    // A peer forgot y.
    handle_cluster_bus_line(&format!("FORGET {y}"), &hub);
    assert!(!hub.nodes.read().contains_key(&y));
    gossip(&y);
    assert!(!hub.nodes.read().contains_key(&y));

    // Once the ban ends, gossip may add it again.
    hub.forgotten.write().insert(x.clone(), 0);
    gossip(&x);
    assert!(hub.nodes.read().contains_key(&x));
}

#[test]
fn test_cluster_setslot_migrating_importing_formatting() {
    let hub = Arc::new(ClusterHub::new(7100));
    let target_node_id = "0123456789abcdef0123456789abcdef01234567";

    // Initial state: no migrating slots
    let initial_nodes = hub.cluster_nodes();
    assert!(!initial_nodes.contains("->-"));
    assert!(!initial_nodes.contains("-<-"));

    // Set slot 500 to migrating
    hub.slot_states
        .write()
        .insert(500, ("migrating".to_string(), target_node_id.to_string()));
    let migrating_nodes = hub.cluster_nodes();
    assert!(migrating_nodes.contains(&format!("[500->-{}]", target_node_id)));

    // Set slot 600 to importing
    hub.slot_states
        .write()
        .insert(600, ("importing".to_string(), target_node_id.to_string()));
    let dual_nodes = hub.cluster_nodes();
    assert!(dual_nodes.contains(&format!("[500->-{}]", target_node_id)));
    assert!(dual_nodes.contains(&format!("[600-<-{}]", target_node_id)));

    // Reset to stable
    hub.slot_states.write().remove(&500);
    hub.slot_states.write().remove(&600);
    let stable_nodes = hub.cluster_nodes();
    assert!(!stable_nodes.contains("->-"));
    assert!(!stable_nodes.contains("-<-"));
}

#[test]
fn test_cluster_check_and_auto_rebalance_planner() {
    let hub = Arc::new(ClusterHub::new(7200));

    // 1. Cluster check on standalone initial master
    let report = hub.cluster_check();
    assert!(report.ok);
    assert_eq!(report.masters, 1);
    assert_eq!(report.total_slots_assigned, 16384);
    assert!(report.open_slots.is_empty());
    assert!(report.duplicate_slots.is_empty());
    assert!(
        report
            .format_report()
            .contains("[OK] All 16384 slots covered")
    );

    // 2. Add peer master node with 0 slots initially
    let peer_id = "1111111111111111111111111111111111111111".to_string();
    hub.nodes.write().insert(
        peer_id.clone(),
        ClusterNodeInfo {
            id: peer_id.clone(),
            ip: "127.0.0.1".to_string(),
            port: 7201,
            cport: 17201,
            flags: "master".to_string(),
            fail: FailState::Ok,
            shards: 0,
            master_id: "-".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: 2,
            link_state: "connected".to_string(),
            slots: Vec::new(),
            hostname: String::new(),
            repl_offset: 0,
            human_nodename: String::new(),
        },
    );

    // 3. Compute auto-rebalance plan between the 2 masters
    let opts = RebalanceOptions::default();
    let plan = hub.compute_rebalance_plan(&opts).expect("Plan computed");
    // Each master should have 8192 slots, so exactly 8192 slots should be planned to move from hub to peer
    assert_eq!(plan.len(), 8192);
    assert_eq!(plan[0].source_node_id, hub.my_id());
    assert_eq!(plan[0].target_node_id, peer_id);

    // 4. Test programmatic reshard plan: move exactly 50 slots
    let reshard_plan = hub
        .compute_reshard_plan(&peer_id, &hub.my_id(), 50)
        .expect("Reshard plan computed");
    assert_eq!(reshard_plan.len(), 50);

    // 5. Update peer slots to simulate balanced cluster (each has 8192 slots)
    let peer_slots = vec![(8192, 16383)];
    hub.nodes.write().get_mut(&peer_id).unwrap().slots = peer_slots;
    *hub.my_slots.write() = vec![(0, 8191)];

    // Re-check: cluster is fully covered with 2 masters
    let report2 = hub.cluster_check();
    assert!(report2.ok);
    assert_eq!(report2.masters, 2);
    assert_eq!(report2.total_slots_assigned, 16384);
    assert!(report2.open_slots.is_empty());

    // Auto-rebalance on already balanced cluster should generate 0 migration plans
    let plan_balanced = hub.compute_rebalance_plan(&opts).expect("Plan computed");
    assert_eq!(plan_balanced.len(), 0);
}

fn assert_sane(hub: &ClusterHub) {
    let nodes = hub.nodes.read();
    assert!(nodes.len() <= MAX_CLUSTER_NODES);
    for n in nodes.values() {
        let mut total = 0usize;
        for &(s, e) in &n.slots {
            assert!(s <= e && e < 16384, "{:?}", n.slots);
            total += (e - s) as usize + 1;
        }
        assert!(total <= 16384, "{total}");
    }
    for id in hub.pfail_reports.read().keys() {
        assert!(
            nodes.contains_key(id),
            "failure report for unknown node {id}"
        );
    }
}

#[test]
fn test_parse_slot_ranges_keeps_only_real_slots() {
    assert_eq!(
        parse_slot_ranges("0-100,50-200,300-300"),
        vec![(0, 200), (300, 300)]
    );
    assert_eq!(
        parse_slot_ranges("0-65535,10-5,16384-16384,x-1,,-,7"),
        vec![]
    );
    assert_eq!(parse_slot_ranges("16383-16383"), vec![(16383, 16383)]);
    let many = vec!["0-16383"; 10_000].join(",");
    assert_eq!(parse_slot_ranges(&many), vec![(0, 16383)]);
}

/// Peer frames used to panic while holding the node-table lock (MEET with a
/// port above 55535 overflowed `port + 10000`), poisoning it for every later
/// CLUSTER command, or to store slot ranges past 16383 that later loops
/// walked slot by slot.
#[test]
fn test_cluster_bus_rejects_hostile_frames() {
    let hub = ClusterHub::new(7300);
    for port in ["65535", "55536", "0", "-1", "x"] {
        assert_eq!(
            handle_cluster_bus_line(&format!("MEET 1.2.3.4 {port} badnode 1 0-1"), &hub),
            Some("-ERR invalid port\r\n".to_string())
        );
    }
    assert!(hub.nodes.read().is_empty());
    assert!(
        handle_cluster_bus_line("MEET 1.2.3.4 7301 peer 1 0-65535,9-3,10-20", &hub)
            .unwrap()
            .starts_with("+PONG ")
    );
    assert_eq!(hub.nodes.read()["peer"].slots, vec![(10, 20)]);
    assert_eq!(hub.nodes.read()["peer"].cport, 17301);

    // Failure reports about unknown nodes are not kept.
    handle_cluster_bus_line("PING peer 1 master 0-1 GOSSIP ghost,1.1.1.1,0,0,fail", &hub);
    assert!(hub.pfail_reports.read().is_empty());

    // Gossip and MEET stop adding nodes at the cap.
    let gossip: Vec<String> = (0..MAX_CLUSTER_NODES + 50)
        .map(|i| format!("g{i},10.0.0.1,{},{},master", 1000 + i, 11000 + i))
        .collect();
    handle_cluster_bus_line(
        &format!("PING peer 1 master 0-1 GOSSIP {}", gossip.join(";")),
        &hub,
    );
    assert_eq!(hub.nodes.read().len(), MAX_CLUSTER_NODES);
    assert_eq!(
        handle_cluster_bus_line("MEET 1.2.3.4 7302 another 1", &hub),
        Some("-ERR too many cluster nodes\r\n".to_string())
    );
    // A known node may still re-MEET.
    assert!(handle_cluster_bus_line("MEET 1.2.3.4 7301 peer 2", &hub).is_some());

    let ranges = vec!["0-65535"; 5000].join(",");
    handle_cluster_bus_line(&format!("FAILOVER_ANNOUNCE peer 3 {ranges}"), &hub);
    handle_cluster_bus_line(&format!("FAILOVER peer 4 {ranges},1-2"), &hub);
    assert_eq!(hub.nodes.read()["peer"].slots, vec![(1, 2)]);
    assert_sane(&hub);
    assert!(hub.nodes.try_write().is_some(), "node table lock left held");
    assert!(hub.cluster_check().masters > 0);
}

/// Cheap deterministic fuzz: random frames built from bus keywords and
/// hostile numbers never panic and leave the node table within bounds.
#[test]
fn test_cluster_bus_frames_fuzz() {
    const WORDS: &[&str] = &[
        "MEET",
        "PING",
        "FAIL",
        "FAILOVER",
        "FAILOVER_AUTH_REQUEST",
        "FAILOVER_ANNOUNCE",
        "GOSSIP",
        "peer",
        "n1",
        "master",
        "slave",
        "fail",
        "fail?",
        "127.0.0.1",
        "0",
        "1",
        "65535",
        "55535",
        "55536",
        "16383",
        "16384",
        "18446744073709551615",
        "-1",
        "0-16383",
        "0-65535",
        "5-1",
        "1-2,3-4",
        "a,b,c,d,e",
        "n1,1.2.3.4,7000,17000,fail",
        "n2,1.2.3.4,65535,0,master,1;n3,::1,1,1,fail",
        ",,,,;;;",
        "\u{fffd}",
        "",
    ];
    let hub = ClusterHub::new(7400);
    *hub.role.write() = "master".to_string();
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    for _ in 0..20_000 {
        let n = (next() % 8) as usize;
        let line: Vec<&str> = (0..n)
            .map(|_| WORDS[(next() % WORDS.len() as u64) as usize])
            .collect();
        let _ = handle_cluster_bus_line(&line.join(" "), &hub);
    }
    assert_sane(&hub);
    let _ = hub.cluster_check();
    let _ = hub.cluster_nodes();
}

/// Frames are whole lines: one split across reads is reassembled, and a
/// line longer than `MAX_BUS_LINE` drops the connection.
#[test]
fn test_cluster_bus_framing() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let hub = Arc::new(ClusterHub::new(7500));
    let server_hub = hub.clone();
    let server = std::thread::spawn(move || {
        for _ in 0..2 {
            let (s, _) = listener.accept().unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            handle_cluster_bus_conn(s, &server_hub);
        }
    });

    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c.write_all(b"MEET 1.2.3.4 7501 split").unwrap();
    c.flush().unwrap();
    std::thread::sleep(Duration::from_millis(50));
    c.write_all(b" 1 0-5\r\n").unwrap();
    let mut buf = [0u8; 256];
    let n = c.read(&mut buf).unwrap();
    assert!(buf[..n].starts_with(b"+PONG "));
    assert_eq!(hub.nodes.read()["split"].slots, vec![(0, 5)]);
    drop(c);

    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let huge = vec![b'A'; MAX_BUS_LINE + 10];
    let _ = c.write_all(&huge);
    let mut rest = Vec::new();
    // The server hangs up without replying.
    assert!(matches!(c.read_to_end(&mut rest), Ok(0) | Err(_)));
    server.join().unwrap();
}

#[test]
fn test_cluster_save_and_load_nodes_conf() {
    let dir = std::env::temp_dir().join(format!(
        "rudis_cluster_cfg_test_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg_path = dir.join("nodes-7600.conf");

    let hub = ClusterHub::new(7600);
    hub.set_config_file(cfg_path.clone());
    assert_eq!(hub.config_file_name(), "nodes-7600.conf");
    *hub.my_id.write() = "1111111111111111111111111111111111111111".to_string();
    hub.current_epoch.store(12, Ordering::SeqCst);
    hub.config_epoch.store(7, Ordering::SeqCst);
    hub.last_vote_epoch.store(5, Ordering::SeqCst);
    *hub.my_slots.write() = vec![(0, 5460), (10000, 10000)];
    hub.slot_states.write().insert(
        5460,
        (
            "migrating".to_string(),
            "2222222222222222222222222222222222222222".to_string(),
        ),
    );
    hub.slot_states.write().insert(
        5461,
        (
            "importing".to_string(),
            "2222222222222222222222222222222222222222".to_string(),
        ),
    );
    hub.nodes.write().insert(
        "2222222222222222222222222222222222222222".to_string(),
        ClusterNodeInfo {
            id: "2222222222222222222222222222222222222222".to_string(),
            ip: "127.0.0.1".to_string(),
            port: 7601,
            cport: 17601,
            flags: "master".to_string(),
            fail: FailState::Ok,
            shards: 0,
            master_id: "-".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: 9,
            link_state: "connected".to_string(),
            slots: vec![(5461, 9999), (10001, 16383)],
            hostname: String::new(),
            repl_offset: 0,
            human_nodename: String::new(),
        },
    );
    hub.has_nodes.store(true, Ordering::Release);
    hub.save_config().unwrap();

    let loaded = ClusterHub::new(7600);
    assert!(loaded.load_config(&cfg_path).unwrap());
    assert_eq!(loaded.my_id(), "1111111111111111111111111111111111111111");
    assert_eq!(loaded.current_epoch.load(Ordering::Relaxed), 12);
    assert_eq!(loaded.config_epoch.load(Ordering::Relaxed), 7);
    assert_eq!(loaded.last_vote_epoch.load(Ordering::Relaxed), 5);
    assert_eq!(*loaded.my_slots.read(), vec![(0, 5460), (10000, 10000)]);
    assert_eq!(
        loaded.slot_states.read().get(&5460),
        Some(&(
            "migrating".to_string(),
            "2222222222222222222222222222222222222222".to_string()
        ))
    );
    assert_eq!(
        loaded.slot_states.read().get(&5461),
        Some(&(
            "importing".to_string(),
            "2222222222222222222222222222222222222222".to_string()
        ))
    );
    let peers = loaded.nodes.read();
    let peer = peers
        .get("2222222222222222222222222222222222222222")
        .unwrap();
    assert_eq!(peer.port, 7601);
    assert_eq!(peer.cport, 17601);
    assert_eq!(peer.config_epoch, 9);
    assert_eq!(peer.slots, vec![(5461, 9999), (10001, 16383)]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Malformed bus lines from a peer are ignored (no reply, no node added)
/// rather than panicking.
#[test]
fn test_malformed_bus_lines_are_ignored() {
    let hub = ClusterHub::new(17002);
    for line in [
        "",
        "MEET",
        "MEET 1.2.3.4 notaport",
        "MEET 1.2.3.4 65535 short",
        "PING",
        "PING id notanepoch master",
        "PING id 1 master 99999-1",
        "PONG \u{0}\u{ff}",
        "FAIL",
        "BOGUS 1 2 3",
    ] {
        let _ = handle_cluster_bus_line(line, &hub);
    }
    assert!(!hub.cluster_nodes().contains("notaport"));
}

#[test]
fn test_builtin_sentinel_discovery_and_switch_master() {
    let hub = ClusterHub::new(7700);
    let mut out = Vec::new();
    // Disabled by default (cluster_enabled=false / replica_votes=false).
    assert!(!hub.handle_sentinel_discovery(&[bytes::Bytes::from_static(b"MASTERS")], &mut out));

    // Enable 1M+2R HA mode.
    hub.cluster_enabled.store(true, Ordering::Relaxed);
    hub.replica_votes.store(true, Ordering::Relaxed);
    *hub.my_id.write() = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string();
    *hub.role.write() = "master".to_string();
    *hub.my_slots.write() = vec![(0, 16383)];
    hub.config_epoch.store(3, Ordering::Relaxed);

    hub.nodes.write().insert(
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(),
        ClusterNodeInfo {
            id: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(),
            ip: "10.0.0.2".to_string(),
            port: 7701,
            cport: 17701,
            flags: "slave".to_string(),
            fail: FailState::Ok,
            shards: 0,
            master_id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: 1,
            link_state: "connected".to_string(),
            slots: Vec::new(),
            hostname: String::new(),
            repl_offset: 1234,
            human_nodename: String::new(),
        },
    );
    hub.nodes.write().insert(
        "cccccccccccccccccccccccccccccccccccccccc".to_string(),
        ClusterNodeInfo {
            id: "cccccccccccccccccccccccccccccccccccccccc".to_string(),
            ip: "10.0.0.3".to_string(),
            port: 7702,
            cport: 17702,
            flags: "slave".to_string(),
            fail: FailState::Ok,
            shards: 0,
            master_id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: 1,
            link_state: "connected".to_string(),
            slots: Vec::new(),
            hostname: String::new(),
            repl_offset: 1230,
            human_nodename: String::new(),
        },
    );

    // 1. GET-MASTER-ADDR-BY-NAME
    out.clear();
    assert!(hub.handle_sentinel_discovery(
        &[
            bytes::Bytes::from_static(b"GET-MASTER-ADDR-BY-NAME"),
            bytes::Bytes::from_static(b"mymaster"),
        ],
        &mut out,
    ));
    let s = String::from_utf8(out.clone()).unwrap();
    assert!(s.starts_with("*2\r\n") && s.contains("7700"), "{s}");

    out.clear();
    assert!(hub.handle_sentinel_discovery(
        &[
            bytes::Bytes::from_static(b"GET-MASTER-ADDR-BY-NAME"),
            bytes::Bytes::from_static(b"other"),
        ],
        &mut out,
    ));
    assert_eq!(out, b"*-1\r\n");

    // 2. MASTERS & REPLICAS & SENTINELS & CKQUORUM
    out.clear();
    assert!(hub.handle_sentinel_discovery(&[bytes::Bytes::from_static(b"MASTERS")], &mut out));
    let s = String::from_utf8(out.clone()).unwrap();
    assert!(
        s.contains("mymaster") && s.contains("num-slaves\r\n$1\r\n2\r\n"),
        "{s}"
    );

    out.clear();
    assert!(hub.handle_sentinel_discovery(
        &[
            bytes::Bytes::from_static(b"REPLICAS"),
            bytes::Bytes::from_static(b"mymaster"),
        ],
        &mut out,
    ));
    let s = String::from_utf8(out.clone()).unwrap();
    assert!(
        s.starts_with("*2\r\n") && s.contains("10.0.0.2") && s.contains("10.0.0.3"),
        "{s}"
    );

    out.clear();
    assert!(hub.handle_sentinel_discovery(
        &[
            bytes::Bytes::from_static(b"SENTINELS"),
            bytes::Bytes::from_static(b"mymaster"),
        ],
        &mut out,
    ));
    let s = String::from_utf8(out.clone()).unwrap();
    assert!(s.starts_with("*2\r\n") && s.contains("sentinel"), "{s}");

    out.clear();
    assert!(hub.handle_sentinel_discovery(
        &[
            bytes::Bytes::from_static(b"CKQUORUM"),
            bytes::Bytes::from_static(b"mymaster"),
        ],
        &mut out,
    ));
    let s = String::from_utf8(out.clone()).unwrap();
    assert!(s.starts_with("+OK 3 usable Sentinels."), "{s}");

    // 3. +switch-master event queue
    hub.record_switch_master("10.0.0.1", 7700, "10.0.0.2", 7701);
    assert_eq!(
        hub.take_switch_master_events(),
        vec!["mymaster 10.0.0.1 7700 10.0.0.2 7701".to_string()]
    );
    assert!(hub.take_switch_master_events().is_empty());
}
