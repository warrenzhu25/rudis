use super::*;

/// A cross-shard read is consistent only if no cross-shard write ran
/// at its start and none started or ended before its end.
#[test]
fn test_xshard_read_sees_overlapping_writes() {
    // Other tests' writes may move the counters: retry until a quiet
    // window, then check each case.
    let quiet_epoch = || loop {
        if let Some(e) = xshard_read_begin() {
            return e;
        }
        std::thread::yield_now();
    };
    let e = quiet_epoch();
    let w = XShardWriteGuard::locked();
    assert!(!xshard_read_is_consistent(e), "a write started meanwhile");
    assert_eq!(xshard_read_begin(), None, "a write is running");
    drop(w);
    // (Another test may hold a locked reader: retry.)
    let e = loop {
        let e = quiet_epoch();
        if let Some(w) = XShardWriteGuard::lock_free() {
            drop(w);
            break e;
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    assert!(!xshard_read_is_consistent(e), "a write ran meanwhile");
    assert_ne!(next_tx_id(), next_tx_id());
}

#[test]
fn test_keys_differing_in_last_bytes_spread_over_shards() {
    // Short keys and fixed-width keys used to all land on one shard.
    let families: [Vec<String>; 3] = [
        (0..64).map(|i| format!("sk:{}", i % 10)).collect(),
        (0..1000).map(|i| format!("key:{i:04}")).collect(),
        (0..1000).map(|i| format!("user:{i:08}")).collect(),
    ];
    for keys in &families {
        let distinct: std::collections::HashSet<&String> = keys.iter().collect();
        for n in [2usize, 4, 8] {
            let mut counts = vec![0usize; n];
            for k in &distinct {
                counts[target_shard(k.as_bytes(), n)] += 1;
            }
            let fair = distinct.len() / n;
            let min = *counts.iter().min().unwrap();
            let used = counts.iter().filter(|&&c| c > 0).count();
            let balanced = if distinct.len() < 100 {
                used * 2 >= n
            } else {
                min * 2 > fair
            };
            assert!(balanced, "{n} shards, keys like {:?}: {counts:?}", keys[0]);
        }
    }
    // Hash tags still pin keys to one shard.
    assert_eq!(target_shard(b"{u1}:a", 4), target_shard(b"{u1}:b", 4));
    assert_eq!(
        target_shard_and_hash(b"{u1}:a", 4).0,
        target_shard(b"u1", 4)
    );
}

/// A replicated command whose keys one shard owns is applied by that
/// shard: master shards log `UNLINK` batches of their own keys, which
/// the shard reading the stream does not own.
#[test]
fn test_sole_key_owner_routes_replicated_multi_key_commands() {
    let (senders_mesh, _rx) = crate::mailbox::create_shard_mesh(4);
    let router = Router::new(
        0,
        4,
        9978,
        Rc::new(RefCell::new(ShardDb::new(9978))),
        senders_mesh[0].clone(),
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );
    let keys_on = |shard: usize, n: usize| -> Vec<Bytes> {
        (0..)
            .map(|i| Bytes::from(format!("k{}", i)))
            .filter(|k| target_shard(k, 4) == shard)
            .take(n)
            .collect()
    };
    let on2 = keys_on(2, 3);
    let unlink = Command::Unlink(SmallVec::from_vec(on2.clone()));
    assert_eq!(router.sole_key_owner(&unlink), Some(2));
    let mut mixed = on2;
    mixed.extend(keys_on(3, 1));
    let unlink = Command::Unlink(SmallVec::from_vec(mixed));
    assert_eq!(router.sole_key_owner(&unlink), None);
    assert_eq!(router.sole_key_owner(&Command::Flushall), None);
}

fn single_shard_router(port: u16) -> (Router, Rc<RefCell<ShardDb>>) {
    let db = Rc::new(RefCell::new(ShardDb::new(port)));
    let (senders_mesh, _rx) = crate::mailbox::create_shard_mesh(1);
    let router = Router::new(
        0,
        1,
        port,
        db.clone(),
        senders_mesh[0].clone(),
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );
    (router, db)
}

fn fill_and_limit(router: &Router, db: &Rc<RefCell<ShardDb>>, port: u16) -> usize {
    let pairs = (0..64)
        .map(|i| {
            (
                Bytes::from(format!("tier_k{}", i)),
                Bytes::from(vec![b'v'; 4096]),
            )
        })
        .collect();
    monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap()
        .block_on(router.mset(pairs));
    let used = db.borrow().table.used_memory();
    // Limit below current usage but above what remains once values are offloaded.
    let limit = used - 64 * 2048;
    crate::tiering::set_max_memory(port, limit as u64);
    limit
}

#[test]
fn test_check_auto_tier_terminates_when_nothing_can_spill() {
    // A port of its own: tiering stats are per port, and another test's
    // router on a shared port published its own (tiny) usage over ours.
    let port = 19881;
    // The used-memory total subtracts the process-wide full-sync image
    // bytes: a test building an image meanwhile made this one see itself
    // under the limit.
    let _sync_images = crate::shard::SYNC_IMAGE_TEST_LOCK.lock();
    // The spill path runs only under `noeviction`; pin it.
    let _policy_guard = crate::connection::MAX_MEMORY_POLICY_TEST_LOCK.lock();
    crate::connection::set_max_memory_policy("noeviction");
    let (router, db) = single_shard_router(port);
    fill_and_limit(&router, &db, port);
    // Far below usage, not 128 KB below it: the total subtracts the
    // process-wide replication buffer bytes, which replication tests
    // running in parallel hold without the lock above (replicas'
    // output buffers), and a few hundred KB of them made this test see
    // itself under the limit. With nothing able to spill, any limit
    // below usage must make it give up.
    crate::tiering::set_max_memory(port, 1);
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    // No tier manager: every spill fails, so this must give up, not spin.
    assert!(!rt.block_on(router.check_auto_tier()));
    assert!(!router.is_auto_tiering.get());
    crate::tiering::set_max_memory(port, 0);
}

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

#[test]
fn test_del_if_unchanged_only_deletes_the_dumped_value() {
    let (router, db) = single_shard_router(19874);
    let key = Bytes::from_static(b"migrating");
    block_on(router.set(key.clone(), Bytes::from_static(b"v1"), None));
    let stale = Bytes::from(db.borrow_mut().dump(&key).unwrap());
    // Written again after the dump: the migrated copy is out of date.
    block_on(router.set(key.clone(), Bytes::from_static(b"v2"), None));
    assert!(!router.del_if_unchanged_local(key.clone(), &stale));
    assert!(db.borrow_mut().dump(&key).is_some());

    let current = Bytes::from(db.borrow_mut().dump(&key).unwrap());
    assert!(block_on(
        router.del_if_unchanged(key.clone(), current.clone())
    ));
    assert!(db.borrow_mut().dump(&key).is_none());
    // A key that is gone is not "unchanged".
    assert!(!router.del_if_unchanged_local(key, &current));
}

#[test]
fn test_spill_loses_to_a_write_or_delete_made_during_its_io() {
    use crate::tiering::run_during_first_wait;
    let port = 19876;
    let (router, db) = single_shard_router(port);
    let dir = std::env::temp_dir().join(format!("rudis-spillrace-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    block_on(async {
        let tm = Rc::new(
            crate::tiering::ShardTierManager::open(0, port, &dir)
                .await
                .unwrap(),
        );
        db.borrow_mut().tier_manager = Some(tm.clone());
        // Large values: their stash waits on a write before committing.
        let old = Bytes::from(vec![b'1'; 5000]);
        let new = Bytes::from(vec![b'2'; 5000]);

        db.borrow_mut().set(Bytes::from("k"), old.clone(), None);
        let (spilled, _) = run_during_first_wait(router.spill_local(b"k"), async {
            db.borrow_mut().set(Bytes::from("k"), new.clone(), None)
        })
        .await;
        assert!(!spilled);
        assert_eq!(db.borrow_mut().get_checked(b"k"), Ok(Some(new)));
        // The stale copy was freed, not leaked.
        assert_eq!(tm.free_extents.borrow().len(), 1);

        db.borrow_mut().set(Bytes::from("j"), old, None);
        let (spilled, _) = run_during_first_wait(router.spill_local(b"j"), async {
            db.borrow_mut().del(b"j")
        })
        .await;
        assert!(!spilled);
        assert_eq!(db.borrow_mut().get_checked(b"j"), Ok(None));
        assert_eq!(
            tm.free_extents.borrow().len(),
            1,
            "extent reused, then freed"
        );
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_rename_and_copy_of_tiered_and_cooled_keys() {
    let port = 19877;
    let (router, db) = single_shard_router(port);
    let dir = std::env::temp_dir().join(format!("rudis-tiercopy-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    block_on(async {
        let tm = Rc::new(
            crate::tiering::ShardTierManager::open(0, port, &dir)
                .await
                .unwrap(),
        );
        db.borrow_mut().tier_manager = Some(tm.clone());
        let v1 = Bytes::from(vec![b'a'; 5000]);
        let v2 = Bytes::from(vec![b'b'; 5000]);

        // A renamed tiered key loads back under its new name, not the
        // old name recorded in the disk header.
        db.borrow_mut().set(Bytes::from("old"), v1.clone(), None);
        assert!(router.spill_local(b"old").await);
        assert_eq!(
            db.borrow_mut().rename(b"old", Bytes::from("new"), false),
            Ok(true)
        );
        assert_eq!(router.get(Bytes::from("old")).await, None);
        assert_eq!(router.get(Bytes::from("new")).await, Some(v1.clone()));
        assert!(db.borrow_mut().del(b"new"));

        // COPY of a tiered key hydrates the copy and frees an overwritten
        // destination's extent; deleting both keys frees each extent once.
        tm.free_extents.borrow_mut().clear();
        db.borrow_mut().set(Bytes::from("src"), v1.clone(), None);
        db.borrow_mut().set(Bytes::from("dst"), v2, None);
        assert!(router.spill_local(b"src").await);
        assert!(router.spill_local(b"dst").await);
        assert_eq!(
            db.borrow_mut().copy(b"src", Bytes::from("dst"), true),
            Ok(true)
        );
        assert_eq!(tm.free_extents.borrow().len(), 1, "overwritten dst freed");
        assert_eq!(router.get(Bytes::from("dst")).await, Some(v1.clone()));
        assert!(db.borrow_mut().del(b"src"));
        assert!(db.borrow_mut().del(b"dst"));
        assert_eq!(tm.free_extents.borrow().len(), 2, "src freed once");

        // COPY of a cooled key does not share its disk pointer with the copy.
        tm.free_extents.borrow_mut().clear();
        db.borrow_mut().set(Bytes::from("cool"), v1.clone(), None);
        assert!(router.cool_local(b"cool").await);
        assert_eq!(
            db.borrow_mut()
                .copy(b"cool", Bytes::from("cool_copy"), false),
            Ok(true)
        );
        assert!(db.borrow_mut().del(b"cool"));
        assert!(db.borrow_mut().del(b"cool_copy"));
        assert_eq!(
            tm.free_extents.borrow().len(),
            1,
            "cooled extent freed once"
        );
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_failed_save_clears_in_progress_flag_and_temp_file() {
    let (mut router, db) = single_shard_router(19873);
    db.borrow_mut()
        .set(Bytes::from("k"), Bytes::from("v"), None);
    let dir = std::env::temp_dir().join(format!("rudis-savefail-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    router.db_dir = dir.clone();
    // dump.rdb is a directory, so the final rename fails.
    std::fs::create_dir_all(dir.join("dump.rdb")).unwrap();
    let err = block_on(router.save_rdb()).unwrap_err();
    assert!(!err.contains("in progress"), "{err}");
    // The flag was cleared: a retry fails for the real reason again.
    let err2 = block_on(router.save_rdb()).unwrap_err();
    assert!(!err2.contains("in progress"), "{err2}");
    assert_eq!(
        std::fs::read_dir(&dir).unwrap().count(),
        1,
        "temp file left"
    );
    std::fs::remove_dir(dir.join("dump.rdb")).unwrap();
    block_on(router.save_rdb()).unwrap();
    assert!(dir.join("dump.rdb").is_file());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_is_saving_flag_is_shared_across_shards_of_same_server() {
    let port0 = 19882;
    let port1 = 19883;
    let base_port = 19882;
    let (mut router0, _db0) = single_shard_router(port0);
    router0.set_base_port(base_port);
    let (mut router1, _db1) = single_shard_router(port1);
    router1.set_base_port(base_port);

    assert!(!router0.is_saving.load(Ordering::SeqCst));
    assert!(!router1.is_saving.load(Ordering::SeqCst));

    // When Shard 0 marks a save in progress, Shard 1 immediately sees it
    assert!(
        router0
            .is_saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    );
    assert!(router1.is_saving.load(Ordering::SeqCst));
    assert!(
        router1
            .is_saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
    );

    router0.is_saving.store(false, Ordering::SeqCst);
    assert!(!router1.is_saving.load(Ordering::SeqCst));
}

#[test]
fn test_bg_save_and_rewrite_in_progress_from_reply_until_next_accepted() {
    let (mut router, db) = single_shard_router(19875);
    db.borrow_mut()
        .set(Bytes::from("k"), Bytes::from("v"), None);
    let dir = std::env::temp_dir().join(format!("rudis-bgstate-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    router.db_dir = dir.clone();
    let rewrite = crate::snapshot::aof_rewrite_state(router.base_port);
    let save = crate::snapshot::state(router.base_port);
    block_on(async {
        for _ in 0..2 {
            router.bgrewriteaof().await.unwrap();
            // Before the spawned rewrite has run at all.
            assert!(rewrite.in_progress());
            while rewrite.in_progress() {
                monoio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            assert!(!router.is_saving.load(Ordering::SeqCst));
            assert!(rewrite.last_ok());

            router.bgsave().await.unwrap();
            assert!(save.in_progress());
            while save.in_progress() {
                monoio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            assert!(!router.is_saving.load(Ordering::SeqCst));
            assert!(save.last_save_ok());
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_failed_rewrite_clears_flag_and_temp_file() {
    let port = 19871;
    let (mut router, db) = single_shard_router(port);
    db.borrow_mut()
        .set(Bytes::from("k"), Bytes::from("v"), None);
    let dir = std::env::temp_dir().join(format!("rudis-rewritefail-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    router.db_dir = dir.clone();
    let status = crate::snapshot::aof_rewrite_state(router.base_port);
    // The target is a directory, so publishing the rewrite fails.
    std::fs::create_dir_all(dir.join("appendonly-0.aof")).unwrap();
    for _ in 0..2 {
        // As BGREWRITEAOF does before spawning the rewrite.
        router.is_saving.store(true, Ordering::SeqCst);
        assert!(block_on(router.perform_rewrite_aof()).is_err());
        assert!(!router.is_saving.load(Ordering::SeqCst), "flag left set");
        assert!(!status.last_ok());
        assert!(!status.in_progress());
    }
    assert_eq!(
        std::fs::read_dir(&dir).unwrap().count(),
        1,
        "temp file left"
    );
    std::fs::remove_dir(dir.join("appendonly-0.aof")).unwrap();
    router.is_saving.store(true, Ordering::SeqCst);
    assert_eq!(block_on(router.perform_rewrite_aof()), Ok(1));
    assert!(status.last_ok());
    assert!(dir.join("appendonly-0.aof").is_file());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_check_auto_tier_spills_under_limit() {
    let port = 19872;
    // See test_check_auto_tier_terminates_when_nothing_can_spill.
    let _sync_images = crate::shard::SYNC_IMAGE_TEST_LOCK.lock();
    // Auto-tier spilling only runs under `noeviction`; pin it.
    let _policy_guard = crate::connection::MAX_MEMORY_POLICY_TEST_LOCK.lock();
    crate::connection::set_max_memory_policy("noeviction");
    let (router, db) = single_shard_router(port);
    let limit = fill_and_limit(&router, &db, port);
    let dir = std::env::temp_dir().join(format!("rudis-autotier-{}", std::process::id()));
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let tm = crate::tiering::ShardTierManager::open(0, port, &dir)
            .await
            .unwrap();
        db.borrow_mut().tier_manager = Some(Rc::new(tm));
        // "Within the limit" is judged by the allocator's count (as the
        // server judges maxmemory), not the table's estimate the limit
        // was derived from: in a test process, where threads free each
        // other's allocations, the two can disagree. Assert what
        // check_auto_tier promises, and that spilling made room when
        // the allocator saw us over the limit.
        let before = db.borrow().table.used_memory();
        let was_over = router.over_maxmemory();
        assert!(router.check_auto_tier().await);
        assert!(!router.over_maxmemory());
        if was_over {
            assert!(db.borrow().table.used_memory() < before, "nothing spilled");
        }
        let _ = limit;
        assert_eq!(
            router.get(Bytes::from_static(b"tier_k0")).await,
            Some(Bytes::from(vec![b'v'; 4096]))
        );
    });
    crate::tiering::set_max_memory(port, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A shard's size for splitting eviction is its table structure plus the
/// per-segment dataset estimate: corrupting the legacy `data_bytes`
/// counter (as unmaintained write paths did) doesn't change it, and a
/// shard of hashes is not "empty".
#[test]
fn test_water_level_ignores_empty_shards() {
    // Two of four shards hold data: each may keep half, not a quarter.
    assert_eq!(water_level(&mut [0, 600, 0, 600], 600), 300);
    // A small shard keeps all it has; the rest split what is left.
    assert_eq!(water_level(&mut [100, 1000, 1000, 0], 900), 400);
    // Even data: the plain split.
    assert_eq!(water_level(&mut [500; 4], 1000), 250);
    // Everything fits: nobody needs to go below its size.
    assert_eq!(water_level(&mut [10, 20, 30], 1000), 30);
    assert_eq!(water_level(&mut [], 1000), 1);
}

#[test]
fn test_shard_size_for_eviction_uses_dataset_estimate() {
    let stats = crate::tiering::TieringStats::default();
    let mut db = crate::shard::ShardDb::new(6409);
    let empty = shard_size_for_eviction(&stats, &db);
    for i in 0..2000 {
        let fields = vec![(Bytes::from("f1"), Bytes::from("x".repeat(40)))];
        db.table.hset(Bytes::from(format!("h{i}")), fields).unwrap();
    }
    let full = shard_size_for_eviction(&stats, &db);
    assert_eq!(full, db.table.eviction_size());
    // 2000 hashes of ~44 payload bytes plus overhead: clearly not empty.
    assert!(full > empty + 2000 * 40, "empty {empty} full {full}");
    db.table.data_bytes = 0;
    assert_eq!(shard_size_for_eviction(&stats, &db), full);
}

#[test]
fn test_router_mget_mset_fanout() {
    let num_shards = 2;
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(num_shards);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);

    let db0 = Rc::new(RefCell::new(ShardDb::new(9999)));

    let router = Router::new(
        0,
        num_shards,
        9999,
        db0.clone(),
        senders.clone(),
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut k_shard0 = Bytes::from("k0");
    let mut k_shard1 = Bytes::from("k1");
    for i in 0..1000 {
        let candidate = Bytes::from(format!("key_{}", i));
        if target_shard(&candidate, num_shards) == 0 && k_shard0 == "k0" {
            k_shard0 = candidate.clone();
        }
        if target_shard(&candidate, num_shards) == 1 && k_shard1 == "k1" {
            k_shard1 = candidate;
        }
    }
    assert_eq!(target_shard(&k_shard0, num_shards), 0);
    assert_eq!(target_shard(&k_shard1, num_shards), 1);

    let rx1 = receivers.remove(1);
    let k_shard1_verify = k_shard1.clone();
    let (done_tx, done_rx) = flume::bounded(1);
    let h = std::thread::spawn(move || {
        let mut db = ShardDb::new(9999);
        while let Ok(msg) = rx1.recv() {
            match msg {
                ShardMessage::ScatterMset {
                    shard_id,
                    mut pairs,
                    descriptor,
                } => {
                    for (k, v) in &pairs {
                        db.set(k.clone(), v.clone(), None);
                    }
                    pairs.clear();
                    descriptor.recycle_pairs(shard_id, pairs);
                    descriptor.finish_shard();
                }
                ShardMessage::ScatterMget {
                    shard_id,
                    mut keys,
                    descriptor,
                    ..
                } => {
                    for (idx, key) in &keys {
                        let val = db.get(key);
                        descriptor.write_result(*idx, val);
                    }
                    keys.clear();
                    descriptor.recycle_keys(shard_id, keys);
                    descriptor.finish_shard();
                }
                ShardMessage::Mset {
                    pairs, responder, ..
                } => {
                    for (k, v) in &pairs {
                        db.set(k.clone(), v.clone(), None);
                    }
                    let _ = responder.send(pairs);
                }
                ShardMessage::Mget {
                    mut keys,
                    responder,
                    ..
                } => {
                    for item in &mut keys {
                        let val = db.get(item.1.as_ref().unwrap());
                        item.1 = val;
                    }
                    let _ = responder.send(keys);
                }
                _ => break,
            }
        }
        let _ = done_tx.send(db.get(&k_shard1_verify));
    });

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        // MSET across both shards simultaneously
        let pairs = vec![
            (k_shard0.clone(), Bytes::from("val0")),
            (k_shard1.clone(), Bytes::from("val1")),
        ];
        router.mset(pairs).await;

        // Shard 0 local_db should have k_shard0
        assert_eq!(db0.borrow_mut().get(&k_shard0), Some(Bytes::from("val0")));

        // MGET across both shards including nonexistent and duplicate keys
        let missing_key = Bytes::from("missing_key_xyz");
        let keys = vec![
            k_shard1.clone(),
            missing_key.clone(),
            k_shard0.clone(),
            k_shard1.clone(),
        ];
        let values = router.mget(keys).await;
        assert_eq!(values.len(), 4);
        assert_eq!(values[0], Some(Bytes::from("val1")));
        assert_eq!(values[1], None);
        assert_eq!(values[2], Some(Bytes::from("val0")));
        assert_eq!(values[3], Some(Bytes::from("val1")));
    });

    drop(senders);
    let _ = h.join();
    assert_eq!(done_rx.recv().unwrap(), Some(Bytes::from("val1")));
}

#[test]
fn test_router_mget_all_local_fast_path() {
    let db0 = Rc::new(RefCell::new(ShardDb::new(9999)));
    let (senders_mesh, _rx) = crate::mailbox::create_shard_mesh(1);
    let router = Router::new(
        0,
        1,
        9999,
        db0.clone(),
        senders_mesh[0].clone(),
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        let pairs = vec![
            (Bytes::from("local_k1"), Bytes::from("val1")),
            (Bytes::from("local_k2"), Bytes::from("val2")),
        ];
        router.mset(pairs).await;

        let keys = vec![
            Bytes::from("local_k1"),
            Bytes::from("local_missing"),
            Bytes::from("local_k2"),
        ];
        let values = router.mget(keys).await;
        assert_eq!(values.len(), 3);
        assert_eq!(values[0], Some(Bytes::from("val1")));
        assert_eq!(values[1], None);
        assert_eq!(values[2], Some(Bytes::from("val2")));
    });
}

#[test]
fn test_mget_single_pass_and_bitmask_fanout() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);
    let db0 = Rc::new(RefCell::new(ShardDb::new(9999)));
    let router = Router::new(
        0,
        2,
        9999,
        db0.clone(),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut k_shard0 = None;
    let mut k_shard1 = None;
    for i in 0..1000 {
        let k = Bytes::from(format!("key_{}", i));
        let target = router.target_shard(&k);
        if target == 0 && k_shard0.is_none() {
            k_shard0 = Some(k);
        } else if target == 1 && k_shard1.is_none() {
            k_shard1 = Some(k);
        }
        if k_shard0.is_some() && k_shard1.is_some() {
            break;
        }
    }
    let k0 = k_shard0.unwrap();
    let k1 = k_shard1.unwrap();

    let rx1_clone = rx1;
    std::thread::spawn(move || {
        let mut remote_db = ShardDb::new(9999);
        while let Ok(msg) = rx1_clone.recv() {
            match msg {
                ShardMessage::ScatterMset {
                    shard_id,
                    mut pairs,
                    descriptor,
                } => {
                    for (k, v) in &pairs {
                        remote_db.set(k.clone(), v.clone(), None);
                    }
                    pairs.clear();
                    descriptor.recycle_pairs(shard_id, pairs);
                    descriptor.finish_shard();
                }
                ShardMessage::ScatterMget {
                    shard_id,
                    mut keys,
                    descriptor,
                    ..
                } => {
                    for (idx, key) in &keys {
                        let val = remote_db.get(key);
                        descriptor.write_result(*idx, val);
                    }
                    keys.clear();
                    descriptor.recycle_keys(shard_id, keys);
                    descriptor.finish_shard();
                }
                ShardMessage::Mset {
                    pairs, responder, ..
                } => {
                    for (k, v) in &pairs {
                        remote_db.set(k.clone(), v.clone(), None);
                    }
                    let _ = responder.send(pairs);
                }
                ShardMessage::Mget {
                    mut keys,
                    responder,
                    ..
                } => {
                    for item in &mut keys {
                        let val = remote_db.get(item.1.as_ref().unwrap());
                        item.1 = val;
                    }
                    let _ = responder.send(keys);
                }
                _ => break,
            }
        }
    });

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        let pairs = vec![
            (k0.clone(), Bytes::from("v0")),
            (k1.clone(), Bytes::from("v1")),
        ];
        router.mset(pairs).await;

        let keys = vec![k0.clone(), Bytes::from("nonexistent"), k1.clone()];
        let values = router.mget(keys).await;
        assert_eq!(values.len(), 3);
        assert_eq!(values[0], Some(Bytes::from("v0")));
        assert_eq!(values[1], None);
        assert_eq!(values[2], Some(Bytes::from("v1")));
    });
}

#[test]
fn test_mget_user_space_fast_harvest_try_recv() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);
    let db0 = Rc::new(RefCell::new(ShardDb::new(9998)));
    let router = Router::new(
        0,
        2,
        9998,
        db0.clone(),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut k_shard0 = None;
    let mut k_shard1 = None;
    for i in 0..1000 {
        let k = Bytes::from(format!("h_{}", i));
        let target = router.target_shard(&k);
        if target == 0 && k_shard0.is_none() {
            k_shard0 = Some(k);
        } else if target == 1 && k_shard1.is_none() {
            k_shard1 = Some(k);
        }
        if k_shard0.is_some() && k_shard1.is_some() {
            break;
        }
    }
    let k0 = k_shard0.unwrap();
    let k1 = k_shard1.unwrap();

    let rx1_clone = rx1;
    let k1_remote = k1.clone();
    std::thread::spawn(move || {
        let mut remote_db = ShardDb::new(9998);
        remote_db.set(k1_remote, Bytes::from("remote_harvest_val"), None);
        while let Ok(msg) = rx1_clone.recv() {
            match msg {
                ShardMessage::ScatterMget {
                    shard_id,
                    mut keys,
                    descriptor,
                    ..
                } => {
                    for (idx, key) in &keys {
                        let val = remote_db.get(key);
                        descriptor.write_result(*idx, val);
                    }
                    keys.clear();
                    descriptor.recycle_keys(shard_id, keys);
                    descriptor.finish_shard();
                }
                ShardMessage::Mget {
                    mut keys,
                    responder,
                    ..
                } => {
                    for item in &mut keys {
                        let val = remote_db.get(item.1.as_ref().unwrap());
                        item.1 = val;
                    }
                    let _ = responder.send(keys);
                }
                _ => break,
            }
        }
    });

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        db0.borrow_mut()
            .set(k0.clone(), Bytes::from("local_harvest_val"), None);
        let keys = vec![k0.clone(), k1.clone()];
        let values = router.mget(keys).await;
        assert_eq!(values.len(), 2);
        assert!(values[0].is_some());
        assert!(values[1].is_some());
    });
}

#[test]
fn test_router_channel_pool_reuse() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);

    let db0 = Rc::new(RefCell::new(ShardDb::new(9997)));
    let router = Router::new(
        0,
        2,
        9997,
        db0.clone(),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut k_shard1 = None;
    for i in 0..1000 {
        let k = Bytes::from(format!("key_pool_{}", i));
        if target_shard(&k, 2) == 1 {
            k_shard1 = Some(k);
            break;
        }
    }
    let k1 = k_shard1.unwrap();
    let rx1_clone = rx1;
    let k1_remote = k1.clone();

    std::thread::spawn(move || {
        let mut remote_db = ShardDb::new(9997);
        remote_db.set(k1_remote.clone(), Bytes::from("pool_val"), None);
        while let Ok(msg) = rx1_clone.recv() {
            match msg {
                ShardMessage::FastGet { descriptor } => {
                    let val = remote_db.get(&descriptor.key);
                    descriptor.finish(val);
                }
                ShardMessage::Batch {
                    mut items,
                    responder,
                    ..
                } => {
                    for (idx, _h, _cmd) in items.drain(..) {
                        responder
                            .write_slot(idx, crate::shard::CompactResp::from_slice(b"+PONG\r\n"));
                    }
                    responder.finish(items);
                }
                _ => break,
            }
        }
    });

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        // Remote GETs signal through the descriptor's own doorbell and
        // no longer take a channel from the pool.
        assert_eq!(router.notify_channel_pool.borrow().len(), 0);
        let val1 = router.get(k1.clone()).await;
        assert_eq!(val1, Some(Bytes::from("pool_val")));
        assert_eq!(router.notify_channel_pool.borrow().len(), 0);

        let val2 = router.get(k1.clone()).await;
        assert_eq!(val2, Some(Bytes::from("pool_val")));
        assert_eq!(router.notify_channel_pool.borrow().len(), 0);

        assert_eq!(router.remote_responder_pool.borrow().len(), 0);
        let resp1 = router.execute_remote(1, Command::Ping(None)).await;
        assert_eq!(resp1, b"+PONG\r\n");
        assert_eq!(router.remote_responder_pool.borrow().len(), 1);

        let resp2 = router.execute_remote(1, Command::Ping(None)).await;
        assert_eq!(resp2, b"+PONG\r\n");
        assert_eq!(router.remote_responder_pool.borrow().len(), 1);
    });
}

#[test]
fn test_router_mget_mset_batch_pool_reuse() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);

    let db0 = Rc::new(RefCell::new(ShardDb::new(9996)));
    let router = Router::new(
        0,
        2,
        9996,
        db0.clone(),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut k_shard0 = None;
    let mut k_shard1 = None;
    for i in 0..1000 {
        let k = Bytes::from(format!("batch_pool_k_{}", i));
        if target_shard(&k, 2) == 0 && k_shard0.is_none() {
            k_shard0 = Some(k);
        } else if target_shard(&k, 2) == 1 && k_shard1.is_none() {
            k_shard1 = Some(k);
        }
        if k_shard0.is_some() && k_shard1.is_some() {
            break;
        }
    }
    let k0 = k_shard0.unwrap();
    let k1 = k_shard1.unwrap();
    let rx1_clone = rx1;

    std::thread::spawn(move || {
        let mut remote_db = ShardDb::new(9996);
        while let Ok(msg) = rx1_clone.recv() {
            match msg {
                ShardMessage::ScatterMset {
                    shard_id,
                    mut pairs,
                    descriptor,
                } => {
                    for (k, v) in &pairs {
                        remote_db.set(k.clone(), v.clone(), None);
                    }
                    pairs.clear();
                    descriptor.recycle_pairs(shard_id, pairs);
                    descriptor.finish_shard();
                }
                ShardMessage::ScatterMget {
                    shard_id,
                    mut keys,
                    descriptor,
                    ..
                } => {
                    for (idx, key) in &keys {
                        let val = remote_db.get(key);
                        descriptor.write_result(*idx, val);
                    }
                    keys.clear();
                    descriptor.recycle_keys(shard_id, keys);
                    descriptor.finish_shard();
                }
                ShardMessage::Mget {
                    mut keys,
                    responder,
                    ..
                } => {
                    for item in &mut keys {
                        let val = remote_db.get(item.1.as_ref().unwrap());
                        item.1 = val;
                    }
                    let _ = responder.send(keys);
                }
                ShardMessage::Mset {
                    pairs, responder, ..
                } => {
                    for (k, v) in &pairs {
                        remote_db.set(k.clone(), v.clone(), None);
                    }
                    let _ = responder.send(pairs);
                }
                _ => break,
            }
        }
    });

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        assert_eq!(router.mset_batch_pool.borrow().len(), 0);
        assert_eq!(router.mget_batch_pool.borrow().len(), 0);

        // MSET scattered
        router
            .mset(vec![
                (k0.clone(), Bytes::from("v0")),
                (k1.clone(), Bytes::from("v1")),
            ])
            .await;
        assert_eq!(router.mset_batch_pool.borrow().len(), 1);

        router
            .mset(vec![
                (k0.clone(), Bytes::from("v0_new")),
                (k1.clone(), Bytes::from("v1_new")),
            ])
            .await;
        assert_eq!(router.mset_batch_pool.borrow().len(), 1);

        // MGET scattered
        let res1 = router.mget(vec![k0.clone(), k1.clone()]).await;
        assert_eq!(
            res1,
            vec![Some(Bytes::from("v0_new")), Some(Bytes::from("v1_new"))]
        );
        assert_eq!(router.mget_batch_pool.borrow().len(), 1);

        let res2 = router.mget(vec![k0.clone(), k1.clone()]).await;
        assert_eq!(
            res2,
            vec![Some(Bytes::from("v0_new")), Some(Bytes::from("v1_new"))]
        );
        assert_eq!(router.mget_batch_pool.borrow().len(), 1);
        assert!(router.mset_batch_pool.borrow()[0][1].capacity() > 0);
        assert!(router.mget_batch_pool.borrow()[0][1].capacity() > 0);
    });
}

#[test]
fn test_router_mget_mset_in_place_recycling_zero_alloc() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);

    let db0 = Rc::new(RefCell::new(ShardDb::new(9994)));
    let router = Router::new(
        0,
        2,
        9994,
        db0.clone(),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut k_shard0 = None;
    let mut k_shard1 = None;
    for i in 0..1000 {
        let k = Bytes::from(format!("zero_alloc_k_{}", i));
        if target_shard(&k, 2) == 0 && k_shard0.is_none() {
            k_shard0 = Some(k);
        } else if target_shard(&k, 2) == 1 && k_shard1.is_none() {
            k_shard1 = Some(k);
        }
        if k_shard0.is_some() && k_shard1.is_some() {
            break;
        }
    }
    let k0 = k_shard0.unwrap();
    let k1 = k_shard1.unwrap();
    let rx1_clone = rx1;

    std::thread::spawn(move || {
        let mut remote_db = ShardDb::new(9994);
        while let Ok(msg) = rx1_clone.recv() {
            match msg {
                ShardMessage::ScatterMset {
                    shard_id,
                    mut pairs,
                    descriptor,
                } => {
                    for (k, v) in &pairs {
                        remote_db.set(k.clone(), v.clone(), None);
                    }
                    pairs.clear();
                    descriptor.recycle_pairs(shard_id, pairs);
                    descriptor.finish_shard();
                }
                ShardMessage::ScatterMget {
                    shard_id,
                    mut keys,
                    descriptor,
                    ..
                } => {
                    for (idx, key) in &keys {
                        let val = remote_db.get(key);
                        descriptor.write_result(*idx, val);
                    }
                    keys.clear();
                    descriptor.recycle_keys(shard_id, keys);
                    descriptor.finish_shard();
                }
                ShardMessage::Mget {
                    mut keys,
                    responder,
                    ..
                } => {
                    for item in &mut keys {
                        let val = remote_db.get(item.1.as_ref().unwrap());
                        item.1 = val;
                    }
                    let _ = responder.send(keys);
                }
                ShardMessage::Mset {
                    pairs, responder, ..
                } => {
                    for (k, v) in &pairs {
                        remote_db.set(k.clone(), v.clone(), None);
                    }
                    let _ = responder.send(pairs);
                }
                _ => break,
            }
        }
    });

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        for round in 0..10 {
            let v0 = Bytes::from(format!("val0_{}", round));
            let v1 = Bytes::from(format!("val1_{}", round));
            router
                .mset(vec![(k0.clone(), v0.clone()), (k1.clone(), v1.clone())])
                .await;
            let res = router.mget(vec![k0.clone(), k1.clone()]).await;
            assert_eq!(res, vec![Some(v0), Some(v1)]);
            assert!(router.mset_batch_pool.borrow()[0][1].capacity() >= 1);
            assert!(router.mget_batch_pool.borrow()[0][1].capacity() >= 1);
        }
    });
}

#[test]
fn test_router_mget_mset_reactive_await_clean_harvest() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);

    let db0 = Rc::new(RefCell::new(ShardDb::new(9995)));
    let router = Router::new(
        0,
        2,
        9995,
        db0.clone(),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut k_shard0 = None;
    let mut k_shard1 = None;
    for i in 0..1000 {
        let k = Bytes::from(format!("react_k_{}", i));
        if target_shard(&k, 2) == 0 && k_shard0.is_none() {
            k_shard0 = Some(k);
        } else if target_shard(&k, 2) == 1 && k_shard1.is_none() {
            k_shard1 = Some(k);
        }
        if k_shard0.is_some() && k_shard1.is_some() {
            break;
        }
    }
    let k0 = k_shard0.unwrap();
    let k1 = k_shard1.unwrap();
    let rx1_clone = rx1;

    std::thread::spawn(move || {
        let mut remote_db = ShardDb::new(9995);
        while let Ok(msg) = rx1_clone.recv() {
            match msg {
                ShardMessage::ScatterMset {
                    shard_id,
                    mut pairs,
                    descriptor,
                } => {
                    for (k, v) in &pairs {
                        remote_db.set(k.clone(), v.clone(), None);
                    }
                    pairs.clear();
                    descriptor.recycle_pairs(shard_id, pairs);
                    descriptor.finish_shard();
                }
                ShardMessage::ScatterMget {
                    shard_id,
                    mut keys,
                    descriptor,
                    ..
                } => {
                    for (idx, key) in &keys {
                        let val = remote_db.get(key);
                        descriptor.write_result(*idx, val);
                    }
                    keys.clear();
                    descriptor.recycle_keys(shard_id, keys);
                    descriptor.finish_shard();
                }
                ShardMessage::Mget {
                    mut keys,
                    responder,
                    ..
                } => {
                    for item in &mut keys {
                        let val = remote_db.get(item.1.as_ref().unwrap());
                        item.1 = val;
                    }
                    let _ = responder.send(keys);
                }
                ShardMessage::Mset {
                    pairs, responder, ..
                } => {
                    for (k, v) in &pairs {
                        remote_db.set(k.clone(), v.clone(), None);
                    }
                    let _ = responder.send(pairs);
                }
                _ => break,
            }
        }
    });

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        // MSET scattered
        router
            .mset(vec![
                (k0.clone(), Bytes::from("val_k0")),
                (k1.clone(), Bytes::from("val_k1")),
            ])
            .await;

        // MGET scattered
        let res = router.mget(vec![k0.clone(), k1.clone()]).await;
        assert_eq!(res.len(), 2);
        assert_eq!(res[0], Some(Bytes::from("val_k0")));
        assert_eq!(res[1], Some(Bytes::from("val_k1")));
    });
}

#[test]
fn test_router_json_mget_cross_shard_fanout() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);

    let db0 = Rc::new(RefCell::new(ShardDb::new(9996)));
    let router = Router::new(
        0,
        2,
        9996,
        db0.clone(),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut k_shard0 = None;
    let mut k_shard1 = None;
    for i in 0..1000 {
        let k = Bytes::from(format!("jmget_k_{}", i));
        if target_shard(&k, 2) == 0 && k_shard0.is_none() {
            k_shard0 = Some(k);
        } else if target_shard(&k, 2) == 1 && k_shard1.is_none() {
            k_shard1 = Some(k);
        }
        if k_shard0.is_some() && k_shard1.is_some() {
            break;
        }
    }
    let k0 = k_shard0.unwrap();
    let k1 = k_shard1.unwrap();
    let rx1_clone = rx1;

    std::thread::spawn(move || {
        let remote_db = ShardDb::new(9996);
        while let Ok(msg) = rx1_clone.recv() {
            match msg {
                ShardMessage::JsonMget {
                    keys,
                    path,
                    responder,
                } => {
                    let path_ref = path.as_str();
                    let mut results = Vec::with_capacity(keys.len());
                    for (idx, key) in keys {
                        let val = remote_db.json_store.json_get(&key, &[path_ref]);
                        results.push((idx, val));
                    }
                    let _ = responder.send(results);
                }
                _ => break,
            }
        }
    });

    // Populate local shard key
    db0.borrow_mut()
        .json_store
        .json_set(&k0, "$", r#"{"score":100}"#, false, false)
        .unwrap();

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        let res = router
            .json_mget(
                vec![k0.clone(), k1.clone(), Bytes::from("nonexistent")],
                "$.score",
            )
            .await;
        assert_eq!(res.len(), 3);
        assert_eq!(res[0], Some("100".to_string()));
        assert_eq!(res[1], None);
        assert_eq!(res[2], None);
    });
}

#[test]
fn test_router_del_keys_cross_shard_fanout() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);

    let db0 = Rc::new(RefCell::new(ShardDb::new(9997)));
    let router = Router::new(
        0,
        2,
        9997,
        db0.clone(),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut k_shard0 = None;
    let mut k_shard1 = None;
    for i in 0..1000 {
        let k = Bytes::from(format!("del_k_{}", i));
        if target_shard(&k, 2) == 0 && k_shard0.is_none() {
            k_shard0 = Some(k);
        } else if target_shard(&k, 2) == 1 && k_shard1.is_none() {
            k_shard1 = Some(k);
        }
        if k_shard0.is_some() && k_shard1.is_some() {
            break;
        }
    }
    let k0 = k_shard0.unwrap();
    let k1 = k_shard1.unwrap();
    let rx1_clone = rx1;

    std::thread::spawn(move || {
        let mut remote_db = ShardDb::new(9997);
        while let Ok(msg) = rx1_clone.recv() {
            match msg {
                ShardMessage::FastSet { descriptor } => {
                    remote_db.set(
                        descriptor.key.clone(),
                        descriptor.value.clone(),
                        descriptor.expire_in,
                    );
                    descriptor.finish();
                }
                ShardMessage::DelKeys {
                    keys, responder, ..
                } => {
                    let mut count = 0;
                    for k in keys {
                        if remote_db.del(&k) {
                            count += 1;
                        }
                    }
                    let _ = responder.send(count);
                }
                ShardMessage::Exists { key, responder, .. } => {
                    let ex = remote_db.exists(&key);
                    let _ = responder.send(ex);
                }
                _ => break,
            }
        }
    });

    // Set local key
    db0.borrow_mut().set(k0.clone(), Bytes::from("val0"), None);

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        // Set remote key via router
        router.set(k1.clone(), Bytes::from("val1"), None).await;

        assert!(router.exists(k0.clone()).await);
        assert!(router.exists(k1.clone()).await);

        // Delete both keys in parallel plus a non-existent key
        let deleted = router
            .del_keys(vec![k0.clone(), k1.clone(), Bytes::from("missing")])
            .await;
        assert_eq!(deleted, 2);

        assert!(!router.exists(k0).await);
        assert!(!router.exists(k1).await);
    });
}

#[test]
fn test_router_del_keys_publishes_del_events() {
    let _flags = crate::connection::NOTIFY_FLAGS_TEST_LOCK.lock();
    let (mut senders_mesh, _receivers) = crate::mailbox::create_shard_mesh(1);
    let db0 = Rc::new(RefCell::new(ShardDb::new(9996)));
    let pubsub = Rc::new(RefCell::new(crate::pubsub::PubSubHub::new()));
    let router = Router::new(
        0,
        1,
        9996,
        db0.clone(),
        senders_mesh.remove(0),
        None,
        pubsub.clone(),
        std::env::temp_dir(),
    );
    let (tx, rx) = flume::unbounded();
    pubsub.borrow_mut().psubscribe(
        1,
        Bytes::from_static(b"__keyevent@0__:del"),
        crate::pubsub::SubscriberTx::new(tx, 0, 0),
        false,
    );
    db0.borrow_mut()
        .set(Bytes::from("d1"), Bytes::from("v"), None);
    db0.borrow_mut()
        .set(Bytes::from("d2"), Bytes::from("v"), None);
    let prev = crate::connection::get_notify_keyspace_events_str();
    crate::connection::set_notify_keyspace_events_str("KEA");

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    let deleted = rt.block_on(router.del_keys(vec![
        Bytes::from("d1"),
        Bytes::from("missing"),
        Bytes::from("d2"),
    ]));
    crate::connection::set_notify_keyspace_events_str(&prev);

    assert_eq!(deleted, 2);
    let frames: Vec<String> = rx
        .try_iter()
        .map(|f| String::from_utf8_lossy(&f).to_string())
        .collect();
    assert_eq!(frames.len(), 2, "{frames:?}");
    assert!(frames[0].ends_with("\r\nd1\r\n"), "{frames:?}");
    assert!(frames[1].ends_with("\r\nd2\r\n"), "{frames:?}");
}

#[test]
fn test_descriptor_pool_retention() {
    let num_shards = 4;
    let (mut senders_mesh, _receivers) = crate::mailbox::create_shard_mesh(num_shards);
    let senders = senders_mesh.remove(0);
    let db0 = Rc::new(RefCell::new(crate::shard::ShardDb::new(9999)));
    let router = Router::new(
        0,
        num_shards,
        9999,
        db0,
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );
    let (notify_tx, _notify_rx) = router.acquire_notify_channel();

    // Acquire and release mget descriptors multiple times
    let desc1 = router.acquire_mget_descriptor(8, 2, notify_tx.clone());
    router.release_mget_descriptor(desc1);
    let desc2 = router.acquire_mget_descriptor(8, 2, notify_tx.clone());
    router.release_mget_descriptor(desc2);
    assert_eq!(router.mget_desc_pool.borrow().len(), 1);

    // Acquire and release mset descriptors multiple times
    let desc_mset1 = router.acquire_mset_descriptor(2, notify_tx.clone());
    router.release_mset_descriptor(desc_mset1);
    let desc_mset2 = router.acquire_mset_descriptor(2, notify_tx);
    router.release_mset_descriptor(desc_mset2);
    assert_eq!(router.mset_desc_pool.borrow().len(), 1);
}

#[test]
fn test_begin_mget_mset_dispatch_without_blocking() {
    let num_shards = 4;
    let (mut senders_mesh, _receivers) = crate::mailbox::create_shard_mesh(num_shards);
    let senders = senders_mesh.remove(0);
    let db0 = Rc::new(RefCell::new(crate::shard::ShardDb::new(9997)));
    let router = Router::new(
        0,
        num_shards,
        9997,
        db0,
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    // Pick one key owned by this shard and one owned by a peer shard.
    let mut local_key = None;
    let mut remote_key = None;
    for i in 0..1000 {
        let k = Bytes::from(format!("split_k_{i}"));
        if router.target_shard(&k) == 0 {
            if local_key.is_none() {
                local_key = Some(k);
            }
        } else if remote_key.is_none() {
            remote_key = Some(k);
        }
        if local_key.is_some() && remote_key.is_some() {
            break;
        }
    }
    let local_key = local_key.expect("no key hashed to shard 0");
    let remote_key = remote_key.expect("no key hashed to a peer shard");

    router
        .local_db
        .borrow_mut()
        .set(local_key.clone(), Bytes::from_static(b"v1"), None);

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        // All keys local: served inline, no in-flight handle, reply already written.
        let mut out = Vec::new();
        let inflight = router
            .begin_mget_resp(vec![local_key.clone()], &mut out)
            .await;
        assert!(inflight.is_none());
        assert_eq!(out, b"*1\r\n$2\r\nv1\r\n".to_vec());

        // Cross-shard: dispatch returns immediately with a pending shard and
        // writes nothing, leaving serialization to the gather phase.
        let mut out = Vec::new();
        let inflight = router
            .begin_mget_resp(vec![local_key, remote_key.clone()], &mut out)
            .await
            .expect("cross-shard mget must yield an in-flight handle");
        assert!(out.is_empty());
        assert_eq!(inflight.descriptor.pending.load(Ordering::Acquire), 1);
        assert_eq!(inflight.total_keys, 2);
        drop(inflight);

        // MSET dispatches the same way.
        let inflight = router
            .begin_mset(vec![(remote_key, Bytes::from_static(b"v2"))])
            .expect("cross-shard mset must yield an in-flight handle");
        assert_eq!(inflight.descriptor.pending.load(Ordering::Acquire), 1);
    });
}

#[test]
fn test_dynamic_slot_routing_and_presence_table_multi_word() {
    let num_shards = 4;
    let (mut senders_mesh, _receivers) = crate::mailbox::create_shard_mesh(num_shards);
    let senders = senders_mesh.remove(0);
    let db0 = Rc::new(RefCell::new(crate::shard::ShardDb::new(9995)));
    let mut router = Router::new(
        0,
        num_shards,
        9995,
        db0,
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );
    router.cluster_enabled = true;

    let key = b"my_cluster_key";
    let slot = key_slot(key);
    let default_target = router.target_shard(key);
    assert_eq!(default_target, router.target_shard_for_slot(slot));

    // Reassign slot owner dynamically (as in cluster migration)
    let new_owner = (default_target + 1) % num_shards;
    router.set_slot_owner(slot, new_owner);
    assert_eq!(router.target_shard(key), new_owner);
    assert_eq!(router.target_shard_for_slot(slot), new_owner);
    let (dyn_target, _) = router.target_shard_and_hash(key);
    assert_eq!(dyn_target, new_owner);

    // Multi-word presence table (>64 shards)
    let presence = crate::pubsub::ShardedPresenceTable::new();
    presence.add_subscriber(100, b"news");
    assert!(presence.is_shard_interested(100, b"news"));
    assert!(!presence.is_shard_interested(101, b"news"));
    presence.remove_subscriber(100, b"news");
    assert!(!presence.is_shard_interested(100, b"news"));
}

#[test]
fn test_group_keys_by_shard_keeps_duplicates_and_owner() {
    let (mut senders_mesh, _receivers) = crate::mailbox::create_shard_mesh(3);
    let router = Router::new(
        0,
        3,
        9986,
        Rc::new(RefCell::new(ShardDb::new(9986))),
        senders_mesh.remove(0),
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );
    let mut keys: Vec<Bytes> = (0..30).map(|i| Bytes::from(format!("g{i}"))).collect();
    keys.push(keys[0].clone());
    let (local, remote) = router.group_keys_by_shard(&keys);
    assert!(local.iter().all(|k| router.target_shard(k) == 0));
    for (shard, ks) in &remote {
        assert_ne!(*shard, 0);
        assert!(!ks.is_empty());
        assert!(ks.iter().all(|k| router.target_shard(k) == *shard));
    }
    let total = local.len() + remote.iter().map(|(_, ks)| ks.len()).sum::<usize>();
    assert_eq!(total, keys.len());
}

#[test]
fn test_execute_remote_many_sends_to_all_shards_before_waiting() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(3);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx2 = receivers.remove(2);
    let rx1 = receivers.remove(1);
    let shard2_got_msg = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // Fake shards reply with an integer. Shard 1 only answers 1 if shard 2
    // already holds its request, i.e. both were sent before any wait.
    let seen = shard2_got_msg.clone();
    let t1 = std::thread::spawn(move || {
        if let Ok(ShardMessage::Batch {
            items, responder, ..
        }) = rx1.recv()
        {
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while !seen.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
                std::thread::yield_now();
            }
            let n = i32::from(seen.load(Ordering::Acquire));
            responder.write_slot(
                0,
                crate::shard::CompactResp::from_slice(format!(":{n}\r\n").as_bytes()),
            );
            responder.finish(items);
        }
    });
    let seen = shard2_got_msg.clone();
    let t2 = std::thread::spawn(move || {
        if let Ok(ShardMessage::Batch {
            items, responder, ..
        }) = rx2.recv()
        {
            seen.store(true, Ordering::Release);
            responder.write_slot(0, crate::shard::CompactResp::from_slice(b":7\r\n"));
            responder.finish(items);
        }
    });

    let router = Router::new(
        0,
        3,
        9985,
        Rc::new(RefCell::new(ShardDb::new(9985))),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    let replies = rt.block_on(async {
        router
            .execute_remote_many(vec![
                (1, Command::Exists(smallvec![Bytes::from("a")])),
                (2, Command::Exists(smallvec![Bytes::from("b")])),
            ])
            .await
    });
    assert_eq!(replies, vec![b":1\r\n".to_vec(), b":7\r\n".to_vec()]);
    assert_eq!(router.remote_responder_pool.borrow().len(), 2);
    t1.join().unwrap();
    t2.join().unwrap();
}

#[test]
fn test_pause_cross_shard_writes_holds_back_both_kinds_of_writer() {
    let (mut senders_mesh, _receivers) = crate::mailbox::create_shard_mesh(1);
    let router = Rc::new(Router::new(
        0,
        1,
        9978,
        Rc::new(RefCell::new(ShardDb::new(9978))),
        senders_mesh.remove(0),
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    ));
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        // A lock-free writer already running: the pause waits for it.
        // (Another test may briefly read under the locks: retry.)
        let writer = loop {
            if let Some(w) = XShardWriteGuard::lock_free() {
                break w;
            }
            monoio::time::sleep(Duration::from_millis(1)).await;
        };
        let done = Rc::new(std::cell::Cell::new(false));
        let pauser = {
            let (router, done) = (router.clone(), done.clone());
            monoio::spawn(async move {
                let paused = router.pause_cross_shard_writes().await;
                done.set(true);
                // Paused: a new MSET can't go lock-free, an EXEC or a
                // key move can't take a shard's lock.
                assert!(XShardWriteGuard::lock_free().is_none());
                let tx = next_tx_id();
                let locked = monoio::time::timeout(
                    Duration::from_millis(50),
                    router.acquire_tx_locks(&[0], tx),
                )
                .await;
                assert!(locked.is_err(), "took a lock the pause holds");
                drop(paused);
                // The timed-out waiter was dropped: the lock is free.
                let tx = next_tx_id();
                monoio::time::timeout(Duration::from_secs(2), router.acquire_tx_locks(&[0], tx))
                    .await
                    .expect("lock free after the pause");
                router.release_tx_locks_now(&[0], tx);
            })
        };
        monoio::time::sleep(Duration::from_millis(30)).await;
        assert!(!done.get(), "paused while a lock-free write ran");
        drop(writer);
        pauser.await;
        assert!(done.get());
    });
}

#[test]
fn test_replica_batch_in_flight_completes_once_every_shard_answered() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(3);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let (rx2, rx1) = (receivers.remove(2), receivers.remove(1));
    let router = Router::new(
        0,
        3,
        9976,
        Rc::new(RefCell::new(ShardDb::new(9976))),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );
    let set = |k: &'static str| Command::Exists(smallvec![Bytes::from(k)]);
    let mut batch = vec![Vec::new(), vec![set("a")], vec![set("b")]];
    let mut in_flight = router.send_replica_batch(&mut batch);
    assert!(batch.iter().all(|b| b.is_empty()));
    assert!(!in_flight.is_done());
    let answer = |rx: &crate::mailbox::ShardReceiver| match rx.try_recv() {
        Ok(ShardMessage::ExecuteReplicaCmds { responder, .. }) => responder.send(()).unwrap(),
        _ => panic!("no batch"),
    };
    answer(&rx1);
    assert!(!in_flight.is_done(), "shard 2 hasn't applied yet");
    answer(&rx2);
    assert!(in_flight.is_done());
    // Nothing to send: done at once.
    let mut empty = vec![Vec::new(); 3];
    assert!(router.send_replica_batch(&mut empty).is_done());
}

#[test]
fn test_sync_slot_tables_waits_for_earlier_slot_updates() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(3);
    let senders = senders_mesh.remove(0);
    let _rx0 = receivers.remove(0);
    let rx1 = receivers.remove(0);
    let rx2 = receivers.remove(0);

    let applied = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let spawn_worker = |rx: crate::mailbox::ShardReceiver,
                        applied: Arc<std::sync::atomic::AtomicUsize>| {
        std::thread::spawn(move || {
            while let Ok(msg) = rx.recv() {
                match msg {
                    ShardMessage::SetSlotState { .. } | ShardMessage::SetSlotOwner { .. } => {
                        std::thread::sleep(Duration::from_millis(5));
                        applied.fetch_add(1, Ordering::Release);
                    }
                    ShardMessage::SlotBarrier { responder } => {
                        let _ = responder.send(());
                        break;
                    }
                    _ => {}
                }
            }
        })
    };
    let t1 = spawn_worker(rx1, applied.clone());
    let t2 = spawn_worker(rx2, applied.clone());

    let router = Router::new(
        0,
        3,
        9984,
        Rc::new(RefCell::new(ShardDb::new(9984))),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        router.set_slot_owner(42, 1);
        router.set_slot_state(42, crate::shard::SlotState::Stable);
        router.sync_slot_tables().await;
    });
    assert_eq!(applied.load(Ordering::Acquire), 4);
    assert_eq!(router.notify_channel_pool.borrow().len(), 2);
    t1.join().unwrap();
    t2.join().unwrap();
}

#[test]
fn test_router_single_key_descriptor_and_responder_pool_reuse() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);

    let db0 = Rc::new(RefCell::new(ShardDb::new(9983)));
    let router = Router::new(
        0,
        2,
        9983,
        db0,
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut k1 = None;
    for i in 0..1000 {
        let k = Bytes::from(format!("pool_single_k_{}", i));
        if target_shard(&k, 2) == 1 {
            k1 = Some(k);
            break;
        }
    }
    let k1 = k1.unwrap();

    let worker = std::thread::spawn(move || {
        let mut remote_db = ShardDb::new(9983);
        while let Ok(msg) = rx1.recv() {
            match msg {
                ShardMessage::FastSet { descriptor } => {
                    remote_db.set(
                        descriptor.key.clone(),
                        descriptor.value.clone(),
                        descriptor.expire_in,
                    );
                    descriptor.finish();
                }
                ShardMessage::FastGet { descriptor } => {
                    match remote_db.get_checked(&descriptor.key) {
                        Ok(v) => descriptor.finish(v),
                        Err(_) => descriptor.finish_wrong_type(),
                    }
                }
                ShardMessage::Exists { key, responder, .. } => {
                    let _ = responder.send(remote_db.exists(&key));
                }
                ShardMessage::IncrBy {
                    key,
                    delta,
                    responder,
                    ..
                } => {
                    let _ = responder.send(remote_db.incr_by(key, delta));
                }
                ShardMessage::Expire {
                    key,
                    duration,
                    opts,
                    responder,
                    ..
                } => {
                    let _ = responder.send(remote_db.expire(&key, duration, opts));
                }
                ShardMessage::Ttl {
                    key,
                    in_millis,
                    responder,
                    ..
                } => {
                    let _ = responder.send(remote_db.ttl(&key, in_millis));
                }
                ShardMessage::Persist { key, responder, .. } => {
                    let _ = responder.send(remote_db.persist(&key));
                }
                ShardMessage::ExpireTime {
                    key,
                    in_millis,
                    responder,
                    ..
                } => {
                    let _ = responder.send(remote_db.expiretime(&key, in_millis));
                }
                ShardMessage::Del { key, responder, .. } => {
                    let _ = responder.send(remote_db.del(&key));
                }
                _ => break,
            }
        }
    });

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        for round in 0..4 {
            router.set(k1.clone(), Bytes::from("10"), None).await;
            assert_eq!(router.fast_set_desc_pool.borrow().len(), 1);

            let v = router.get_checked(k1.clone()).await.unwrap();
            assert_eq!(v, Some(Bytes::from("10")));
            assert_eq!(router.fast_get_desc_pool.borrow().len(), 1);

            let n = router
                .incr_by(k1.clone(), 5, crate::resp::IncrName::IncrBy)
                .await
                .unwrap();
            assert_eq!(n, 15);
            assert_eq!(router.incr_responder_pool.borrow().len(), 1);

            assert!(router.exists(k1.clone()).await);
            assert!(
                router
                    .expire(
                        k1.clone(),
                        Duration::from_secs(60),
                        crate::resp::ExpireOptions::default()
                    )
                    .await
            );
            assert!(router.ttl(k1.clone(), false).await > 0);
            assert!(router.expiretime(k1.clone(), false).await > 0);
            assert_eq!(router.i64_responder_pool.borrow().len(), 1);
            assert!(router.persist(k1.clone()).await);
            assert_eq!(router.ttl(k1.clone(), false).await, -1);
            assert!(router.del(k1.clone()).await);
            assert_eq!(router.bool_responder_pool.borrow().len(), 1);
            let _ = round;
        }
    });
    drop(router);
    worker.join().unwrap();
}

#[test]
fn test_router_dynamic_slot_owners_del_and_exists() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);

    let db0 = Rc::new(RefCell::new(ShardDb::new(9997)));
    let router = Router::new(
        0,
        2,
        9997,
        db0.clone(),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    // Pick a key that statically hashes to shard 0, then dynamically reassign its slot to shard 1.
    let mut k0 = Bytes::from_static(b"dyn_k_0");
    for i in 0..1000 {
        let candidate = Bytes::from(format!("dyn_k_{}", i));
        if target_shard(&candidate, 2) == 0 {
            k0 = candidate;
            break;
        }
    }
    let slot = crate::router::key_slot(&k0);
    let mut owners = vec![0usize; NUM_SLOTS];
    owners[slot as usize] = 1;
    *router.slot_owners.borrow_mut() = owners;

    let worker = std::thread::spawn(move || {
        let mut remote_db = ShardDb::new(9997);
        while let Ok(msg) = rx1.recv() {
            match msg {
                ShardMessage::FastSet { descriptor } => {
                    remote_db.set(
                        descriptor.key.clone(),
                        descriptor.value.clone(),
                        descriptor.expire_in,
                    );
                    descriptor.finish();
                }
                ShardMessage::Exists { db, key, responder } => {
                    remote_db.select_db(db);
                    let _ = responder.send(remote_db.exists(&key));
                }
                ShardMessage::Del { db, key, responder } => {
                    remote_db.select_db(db);
                    let _ = responder.send(remote_db.del(&key));
                }
                _ => break,
            }
        }
    });

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        router.set(k0.clone(), Bytes::from("v"), None).await;
        assert!(!router.local_db.borrow_mut().exists(&k0));
        assert!(router.exists(k0.clone()).await);
        assert!(router.del(k0.clone()).await);
        assert!(!router.exists(k0.clone()).await);
    });
    drop(router);
    worker.join().unwrap();
}

#[test]
fn test_router_notify_and_pubsub_channel_pools_and_dynamic_spublish() {
    let (mut senders_mesh, mut receivers) = crate::mailbox::create_shard_mesh(2);
    let senders = senders_mesh.remove(0);
    drop(senders_mesh);
    let rx1 = receivers.remove(1);

    let db0 = Rc::new(RefCell::new(ShardDb::new(9996)));
    let router = Router::new(
        0,
        2,
        9996,
        db0.clone(),
        senders,
        None,
        Rc::new(RefCell::new(crate::pubsub::PubSubHub::new())),
        std::env::temp_dir(),
    );

    let mut ch0 = Bytes::from_static(b"spub_0");
    for i in 0..1000 {
        let candidate = Bytes::from(format!("spub_{}", i));
        if target_shard(&candidate, 2) == 0 {
            ch0 = candidate;
            break;
        }
    }
    let slot = crate::router::key_slot(&ch0);
    let mut owners = vec![0usize; NUM_SLOTS];
    owners[slot as usize] = 1;
    *router.slot_owners.borrow_mut() = owners;

    let worker = std::thread::spawn(move || {
        let mut remote_pubsub = crate::pubsub::PubSubHub::new();
        while let Ok(msg) = rx1.recv() {
            match msg {
                ShardMessage::Spublish {
                    channel,
                    message,
                    responder,
                } => {
                    let _ = responder.send(remote_pubsub.spublish(&channel, &message));
                }
                ShardMessage::Ssubscribe {
                    client_id,
                    channel,
                    sender,
                    is_resp3,
                    responder,
                } => {
                    remote_pubsub.ssubscribe(client_id, channel, sender, is_resp3);
                    let _ = responder.send(());
                }
                ShardMessage::Sunsubscribe {
                    client_id,
                    channel,
                    responder,
                } => {
                    remote_pubsub.sunsubscribe(client_id, &channel);
                    let _ = responder.send(());
                }
                ShardMessage::AcquireTxLock { responder, .. } => {
                    let _ = responder.send(());
                }
                ShardMessage::ReleaseTxLock { .. } => {}
                ShardMessage::FlushDb { responder, .. } => {
                    let _ = responder.send(());
                }
                _ => break,
            }
        }
    });

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (sub_tx, sub_rx) = flume::unbounded();
        let count = router
            .ssubscribe(
                42,
                ch0.clone(),
                crate::pubsub::SubscriberTx::new(sub_tx, 0, 42),
                false,
            )
            .await;
        assert_eq!(count, 1);
        assert_eq!(router.notify_channel_pool.borrow().len(), 1);

        let delivered = router
            .spublish(ch0.clone(), Bytes::from_static(b"hello"))
            .await;
        assert_eq!(delivered, 1);
        assert_eq!(router.pubsub_responder_pool.borrow().len(), 1);
        let pushed = sub_rx.try_recv().expect("expected sharded pubsub message");
        assert!(
            String::from_utf8_lossy(&pushed).contains("hello"),
            "unexpected push payload: {:?}",
            pushed
        );

        let rem = router.sunsubscribe(42, ch0.clone()).await;
        assert_eq!(rem, 0);
        assert_eq!(router.notify_channel_pool.borrow().len(), 1);

        for tx_id in 1..=4 {
            router.acquire_tx_locks(&[0, 1], tx_id).await;
            router.release_tx_locks(&[0, 1], tx_id).await;
        }
        assert_eq!(router.notify_channel_pool.borrow().len(), 1);

        router.flushdb().await;
        assert_eq!(router.notify_channel_pool.borrow().len(), 1);
    });
    drop(router);
    worker.join().unwrap();
}

#[test]
fn test_shard_port_router_shares_the_nodes_memory_budget() {
    // maxmemory and the shards' published usage are the node's: a
    // router on another shard's port must see the limit set for the
    // node and publish where the other shards read.
    let base = 41880;
    crate::tiering::set_max_memory(base, 20 << 20);
    let (mut router, _db) = single_shard_router(base + 1);
    router.set_base_port(base);
    assert_eq!(
        router.tier_stats.max_memory.load(Ordering::Relaxed),
        20 << 20
    );
    assert!(Arc::ptr_eq(
        &router.tier_stats,
        &crate::tiering::get_tier_stats(base)
    ));
}

#[test]
fn test_shard_port_router_shares_the_nodes_subscriber_presence() {
    let base = 41884;
    let (mut router, _db) = single_shard_router(base + 1);
    router.set_base_port(base);
    assert!(Arc::ptr_eq(
        &router.presence_table,
        &crate::pubsub::get_presence_table(base)
    ));
}

#[test]
fn test_shard_port_router_uses_the_nodes_cluster_and_replication_state() {
    // In cluster mode each shard listens on its own port, but the node
    // has one cluster identity and one replication stream, kept under
    // the base port. A router on another shard's port must use them,
    // not a fresh hub of its own (which claimed every slot and had no
    // replicas, so writes there skipped the replicas).
    let base = 41870;
    let (mut router, _db) = single_shard_router(base + 1);
    router.set_base_port(base);
    let node = crate::cluster::get_cluster_hub(base);
    assert_eq!(router.my_id(), node.my_id());
    assert!(
        router
            .cluster_nodes()
            .lines()
            .any(|l| l.contains("myself") && l.starts_with(&node.my_id())),
        "{}",
        router.cluster_nodes()
    );
}

#[test]
fn test_sync_image_steps_publish_the_shards_memory() {
    let _sync_images = crate::shard::SYNC_IMAGE_TEST_LOCK.lock();
    // Eviction sums the shards' published allocator counts minus
    // SYNC_IMAGE_BYTES, which an image's buffers leave at once when it
    // finishes (or move in and out of as pieces are handed back). Each
    // step must publish the shard's count with it, or the total reads
    // the freed buffers as data until the next publish: ~1.25 MB per
    // shard, enough to evict near maxmemory.
    let port = 41890;
    let (router, db) = single_shard_router(port);
    router
        .tier_stats
        .real_accounting
        .store(true, atomic::Ordering::Relaxed);
    for i in 0..20_000 {
        db.borrow_mut()
            .rpush(
                Bytes::from(format!("l{i}")),
                vec![Bytes::from(vec![b'x'; 300])],
            )
            .unwrap();
    }
    router.publish_memory_state();
    crate::shard::start_sync_image(&db.borrow(), 0, 91).unwrap();
    router.publish_memory_state();
    let mut recycle = None;
    loop {
        let (piece, done, _held) =
            crate::shard::sync_image_step_published(&router, 91, recycle.take()).unwrap();
        let published = router.tier_stats.real_used_total(None);
        router.publish_memory_state();
        let fresh = router.tier_stats.real_used_total(None);
        assert!(
            (published - fresh).abs() < 256 << 10,
            "published {published}, actual {fresh} (done: {done})"
        );
        if done {
            break;
        }
        if !piece.is_empty() {
            recycle = Some(piece);
        }
    }
}
