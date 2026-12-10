//! Per-shard cross-shard mailbox worker extracted from `src/server.rs::run_shard_worker`.
//!
//! Keeps `run_shard_worker` concise, shrinks its async state machine, and isolates
//! all `ShardMessage` dispatch paths into a dedicated compilation unit.

use smallvec::{SmallVec, smallvec};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::Ordering;

use super::{
    ADOPTED_CLIENT_SEQ, aof_write_after_mailbox, catch_unwind_async, runs_while_script_suspended,
    set_shard_appendonly,
};
use crate::connection::{execute_local_command, handle_connection};
use crate::resp::Command;
use crate::router::Router;
use crate::shard::{ShardDb, ShardMessage};

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_mailbox_worker(
    shard_id: usize,
    num_shards: usize,
    port: u16,
    base_port: u16,
    rx: crate::mailbox::ShardReceiver,
    local_db: Rc<RefCell<ShardDb>>,
    router: Rc<Router>,
    client_registry: Rc<RefCell<hashbrown::HashMap<u64, crate::connection::ClientInfo>>>,
    aof_slot: crate::aof::AofSlot,
    pubsub: Rc<RefCell<crate::pubsub::PubSubHub>>,
) {
    let cross_shard_db = local_db;
    let cross_shard_router = router.clone();
    let cross_shard_clients = client_registry;
    let cross_shard_slot_states = router.slot_states.clone();
    let cross_shard_slot_owners = router.slot_owners.clone();
    let cross_shard_aof_slot = aof_slot;
    let cross_shard_pubsub = pubsub;
    let cross_shard_port = router.port;
    let cross_shard_tx_lock = router.tx_lock.clone();
    let cross_shard_tx_waiters = router.tx_waiters.clone();
    monoio::spawn(async move {
        while let Ok(mut msg) = rx.recv_async().await {
            let mut burst = 0;
            // Replication bytes are held for the burst and streamed
            // once (see `replication::begin_stream_batch`).
            crate::replication::begin_stream_batch(port, shard_id);
            loop {
                // Messages that touch the data wait while a script on
                // this shard is suspended past its time limit: it must
                // look atomic. The rest (a connection handed to this
                // shard, pub/sub, stats, slot updates) go on, or new
                // connections would hang until the script ended.
                if crate::scripting::script_suspended() && !runs_while_script_suspended(&msg) {
                    crate::scripting::wait_script_done().await;
                }
                // Per message: AOF can be turned on or off meanwhile.
                let cross_shard_aof = cross_shard_aof_slot.get();
                // Held bytes go out before any message but the plain
                // data ones, so what such a message does (a flush, a
                // full-sync cut, a cross-shard step) follows them.
                if !matches!(
                    msg,
                    ShardMessage::FastGet { .. }
                        | ShardMessage::FastSet { .. }
                        | ShardMessage::Batch { .. }
                        | ShardMessage::Mget { .. }
                        | ShardMessage::Mset { .. }
                        | ShardMessage::ScatterMget { .. }
                        | ShardMessage::ScatterMset { .. }
                ) {
                    crate::replication::flush_stream_batch();
                }
                match msg {
                    ShardMessage::AdoptConnection { fd, peer } => {
                        // Take ownership of a connection handed over by an
                        // overloaded shard. Safe: the sending shard released the
                        // fd via into_raw_fd without closing it, and we are in
                        // the same process, so the fd is valid in our table.
                        // SAFETY: The sending shard gave up `fd` with into_raw_fd and never uses it
                        // again, and each AdoptConnection is received once, so we become its sole
                        // owner.
                        let std_stream = unsafe {
                            <std::net::TcpStream as std::os::unix::io::FromRawFd>::from_raw_fd(fd)
                        };
                        match monoio::net::TcpStream::from_std(std_stream) {
                            Ok(stream) => {
                                // Deliberately no register_conn here: the
                                // handing-off shard already reserved our census
                                // slot before sending. Registering on arrival
                                // would leave us looking idle for the whole
                                // in-flight window, and every other shard
                                // accepting concurrently would pile onto us.
                                let r = cross_shard_router.clone();
                                let reg = cross_shard_clients.clone();
                                let client_id = ADOPTED_CLIENT_SEQ.with(|s| {
                                    let id = s.get();
                                    s.set(id + 1);
                                    id
                                });
                                monoio::spawn(async move {
                                    let res = catch_unwind_async(async move {
                                        handle_connection(stream, peer, client_id, reg, r).await;
                                    })
                                    .await;
                                    crate::conn_balance::unregister_conn(shard_id);
                                    if let Err(e) = res {
                                        crate::connection::inc_isolated_panics();
                                        crate::log_warning!(
                                            "Panic isolated in adopted connection id={}: {}",
                                            client_id,
                                            crate::log::panic_message(&*e)
                                        );
                                    }
                                });
                            }
                            Err(e) => {
                                // The connection never starts, so release the
                                // slot the sender reserved for it.
                                crate::conn_balance::unregister_conn(shard_id);
                                crate::log_warning!(
                                    "[Shard {}] Failed to adopt handed-off connection: {}",
                                    shard_id,
                                    e
                                );
                            }
                        }
                    }
                    #[cfg(unix)]
                    ShardMessage::AdoptUnixConnection { fd } => {
                        // SAFETY: The sending shard released `fd` via `into_raw_fd` and never
                        // uses it again; each AdoptUnixConnection is received once.
                        let std_stream = unsafe {
                            <std::os::unix::net::UnixStream as std::os::unix::io::FromRawFd>::from_raw_fd(fd)
                        };
                        match monoio::net::UnixStream::from_std(std_stream) {
                            Ok(stream) => {
                                let r = cross_shard_router.clone();
                                let reg = cross_shard_clients.clone();
                                let client_id = ADOPTED_CLIENT_SEQ.with(|s| {
                                    let id = s.get();
                                    s.set(id + 1);
                                    id
                                });
                                monoio::spawn(async move {
                                    let res = catch_unwind_async(async move {
                                        crate::connection::handle_unix_connection(
                                            stream, client_id, reg, r,
                                        )
                                        .await;
                                    })
                                    .await;
                                    crate::conn_balance::unregister_conn(shard_id);
                                    if let Err(e) = res {
                                        crate::connection::inc_isolated_panics();
                                        crate::log_warning!(
                                            "Panic isolated in adopted unix connection id={}: {}",
                                            client_id,
                                            crate::log::panic_message(&*e)
                                        );
                                    }
                                });
                            }
                            Err(e) => {
                                crate::conn_balance::unregister_conn(shard_id);
                                crate::log_warning!(
                                    "[Shard {}] Failed to adopt unix connection: {}",
                                    shard_id,
                                    e
                                );
                            }
                        }
                    }
                    ShardMessage::FastGet { descriptor } => {
                        crate::connection::CURRENT_DB.set(descriptor.db);
                        let prev_no_touch =
                            crate::connection::CLIENT_NO_TOUCH.replace(descriptor.no_touch);
                        let mut db = cross_shard_db.borrow_mut();
                        db.select_db(descriptor.db);
                        let val = db.get_checked(&descriptor.key);
                        crate::connection::CLIENT_NO_TOUCH.set(prev_no_touch);
                        if let Ok(Some(v)) = val {
                            drop(db);
                            descriptor.finish(Some(v));
                        } else if val.is_err() {
                            drop(db);
                            descriptor.finish_wrong_type();
                        } else if db.table.is_tiered(&descriptor.key).is_some() {
                            drop(db);
                            let r = cross_shard_router.clone();
                            monoio::spawn(async move {
                                let val = r.read_cold_key_local(&descriptor.key).await;
                                descriptor.finish(val);
                            });
                        } else {
                            drop(db);
                            descriptor.finish(None);
                        }
                    }
                    ShardMessage::FastSet { descriptor } => {
                        crate::connection::CURRENT_DB.set(descriptor.db);
                        cross_shard_db.borrow_mut().select_db(descriptor.db);
                        crate::shard::before_write(&cross_shard_db.borrow(), &descriptor.key);
                        crate::replication::log_shard_mutation(
                            port,
                            shard_id,
                            cross_shard_aof.as_deref(),
                            || crate::resp::Command::Set {
                                key: descriptor.key.clone(),
                                value: descriptor.value.clone(),
                                expire_in: descriptor.expire_in,
                                condition: crate::resp::SetCondition::None,
                                get: false,
                                keepttl: false,
                                past_expired: false,
                            },
                        );
                        cross_shard_db.borrow_mut().set(
                            descriptor.key.clone(),
                            descriptor.value.clone(),
                            descriptor.expire_in,
                        );
                        crate::connection::notify_keyspace_event_sync(
                            &cross_shard_router,
                            crate::connection::NOTIFY_STRING,
                            "set",
                            &descriptor.key,
                        );
                        crate::connection::notify_stream_or_defer(
                            &mut cross_shard_db.borrow_mut(),
                            &descriptor.key,
                        );
                        if descriptor.expire_in.is_some() {
                            crate::connection::notify_keyspace_event_sync(
                                &cross_shard_router,
                                crate::connection::NOTIFY_GENERIC,
                                "expire",
                                &descriptor.key,
                            );
                        }
                        cross_shard_router.check_auto_tier_after_write();
                        descriptor.finish();
                    }
                    ShardMessage::Del { db, key, responder } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        crate::shard::before_write(&sdb, &key);
                        let deleted = sdb.del(&key);
                        if deleted {
                            sdb.delete_document_local(&String::from_utf8_lossy(&key));
                            crate::connection::notify_keyspace_event_sync(
                                &cross_shard_router,
                                crate::connection::NOTIFY_GENERIC,
                                "del",
                                &key,
                            );
                            crate::connection::notify_stream_or_defer(&mut sdb, &key);
                            crate::replication::log_shard_mutation(
                                port,
                                shard_id,
                                cross_shard_aof.as_deref(),
                                || crate::resp::Command::Del(smallvec![key,]),
                            );
                        }
                        let _ = responder.send(deleted);
                    }
                    ShardMessage::DelIfUnchanged {
                        db,
                        key,
                        payload,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(db);
                        cross_shard_db.borrow_mut().select_db(db);
                        let _ = responder
                            .send(cross_shard_router.del_if_unchanged_local(key, &payload));
                    }
                    ShardMessage::KafkaProduce {
                        key,
                        records,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(0);
                        let res = crate::kafka::produce_and_seal_async(
                            &cross_shard_db,
                            &key,
                            records,
                            base_port,
                        )
                        .await;
                        let _ = responder.send(res);
                    }
                    ShardMessage::KafkaProduceRaw {
                        key,
                        raw_batch,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(0);
                        let res = crate::kafka::produce_raw_and_seal_async(
                            &cross_shard_db,
                            shard_id,
                            &key,
                            raw_batch,
                            base_port,
                        )
                        .await;
                        let _ = responder.send(res);
                    }
                    ShardMessage::KafkaFetch {
                        key,
                        fetch_offset,
                        max_bytes,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(0);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(0);
                        let res =
                            crate::kafka::fetch_on_shard(&mut sdb, &key, fetch_offset, max_bytes);
                        let _ = responder.send(res);
                    }
                    ShardMessage::KafkaFetchRaw {
                        key,
                        fetch_offset,
                        max_bytes,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(0);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(0);
                        let res = crate::kafka::fetch_raw_or_stream_on_shard(
                            &mut sdb,
                            &key,
                            fetch_offset,
                            max_bytes,
                        );
                        let _ = responder.send(res);
                    }
                    #[cfg(unix)]
                    ShardMessage::AdoptKafkaConnection {
                        fd,
                        peer,
                        kafka_port,
                    } => {
                        // SAFETY: The handing-off shard relinquished ownership via `into_raw_fd()`
                        // and never touches `fd` again; this shard becomes sole owner.
                        let std_stream = unsafe {
                            <std::net::TcpStream as std::os::unix::io::FromRawFd>::from_raw_fd(fd)
                        };
                        if let Ok(stream) = monoio::net::TcpStream::from_std(std_stream) {
                            let r = cross_shard_router.clone();
                            monoio::spawn(async move {
                                let _ = catch_unwind_async(crate::kafka::handle_kafka_connection(
                                    stream, r, peer, kafka_port,
                                ))
                                .await;
                            });
                        }
                    }
                    ShardMessage::KafkaListOffsets {
                        key,
                        timestamp_ms,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(0);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(0);
                        let res = crate::kafka::list_offsets_on_shard(&mut sdb, &key, timestamp_ms);
                        let _ = responder.send(res);
                    }
                    ShardMessage::KafkaApplyReplicated {
                        key,
                        base_offset,
                        raw_batch,
                        responder,
                    } => {
                        crate::kafka::log::apply_replicated_raw_batch_on_shard(
                            base_port,
                            shard_id,
                            &key,
                            base_offset,
                            raw_batch,
                        );
                        let _ = responder.send(());
                    }
                    ShardMessage::DelKeys {
                        db,
                        keys,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut count = 0usize;
                        let mut deleted_keys = Vec::with_capacity(keys.len());
                        {
                            let mut sdb = cross_shard_db.borrow_mut();
                            sdb.select_db(db);
                            for k in keys {
                                crate::shard::before_write(&sdb, &k);
                                if sdb.del(&k) {
                                    count += 1;
                                    sdb.delete_document_local(&String::from_utf8_lossy(&k));
                                    crate::connection::notify_keyspace_event_sync(
                                        &cross_shard_router,
                                        crate::connection::NOTIFY_GENERIC,
                                        "del",
                                        &k,
                                    );
                                    deleted_keys.push(k);
                                }
                            }
                        }
                        if count > 0 {
                            crate::replication::log_shard_mutation(
                                port,
                                shard_id,
                                cross_shard_aof.as_deref(),
                                || crate::resp::Command::Del(SmallVec::from_vec(deleted_keys)),
                            );
                        }
                        let _ = responder.send(count);
                    }
                    ShardMessage::ActiveDefrag { responder } => {
                        let freed = cross_shard_db.borrow_mut().active_defrag();
                        let _ = responder.send(freed);
                    }
                    ShardMessage::Exists { db, key, responder } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        let exists = sdb.exists(&key);
                        let _ = responder.send(exists);
                    }
                    ShardMessage::IncrBy {
                        db,
                        key,
                        delta,
                        name,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        crate::shard::before_write(&sdb, &key);
                        let res = sdb.incr_by(key.clone(), delta);
                        if res.is_ok() {
                            crate::replication::log_shard_mutation(
                                port,
                                shard_id,
                                cross_shard_aof.as_deref(),
                                || crate::resp::Command::IncrBy(key, delta, name),
                            );
                        }
                        let _ = responder.send(res);
                    }
                    ShardMessage::Expire {
                        db,
                        key,
                        duration,
                        opts,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        crate::shard::before_write(&sdb, &key);
                        let res = sdb.expire(&key, duration, opts);
                        drop(sdb);
                        if res {
                            if crate::connection::HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                crate::connection::touch_watched_key(
                                    cross_shard_router.port,
                                    key.as_ref(),
                                );
                            }
                            if crate::connection::HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                crate::connection::notify_key_invalidation(
                                    cross_shard_router.port,
                                    key.as_ref(),
                                    0,
                                );
                            }
                            crate::replication::log_shard_mutation(
                                port,
                                shard_id,
                                cross_shard_aof.as_deref(),
                                || crate::resp::Command::Expire {
                                    key,
                                    duration,
                                    opts,
                                },
                            );
                        }
                        let _ = responder.send(res);
                    }
                    ShardMessage::Persist { db, key, responder } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        crate::shard::before_write(&sdb, &key);
                        let res = sdb.persist(&key);
                        drop(sdb);
                        if res {
                            if crate::connection::HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                crate::connection::touch_watched_key(
                                    cross_shard_router.port,
                                    key.as_ref(),
                                );
                            }
                            if crate::connection::HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                crate::connection::notify_key_invalidation(
                                    cross_shard_router.port,
                                    key.as_ref(),
                                    0,
                                );
                            }
                            crate::replication::log_shard_mutation(
                                port,
                                shard_id,
                                cross_shard_aof.as_deref(),
                                || crate::resp::Command::Persist(key),
                            );
                        }
                        let _ = responder.send(res);
                    }
                    ShardMessage::Ttl {
                        db,
                        key,
                        in_millis,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        let res = sdb.ttl(&key, in_millis);
                        let _ = responder.send(res);
                    }
                    ShardMessage::CountKeysInSlot { slot, responder } => {
                        let count = cross_shard_db.borrow_mut().count_keys_in_slot(slot);
                        let _ = responder.send(count);
                    }
                    ShardMessage::GetKeysInSlot {
                        slot,
                        count,
                        responder,
                    } => {
                        let keys = cross_shard_db.borrow_mut().get_keys_in_slot(slot, count);
                        let _ = responder.send(keys);
                    }
                    ShardMessage::ClientList {
                        filter_ids,
                        responder,
                    } => {
                        let mut out = String::new();
                        let reg = cross_shard_clients.borrow();
                        let now = std::time::Instant::now();
                        for client in reg.values() {
                            if client.stats.killed.load(Ordering::Relaxed) {
                                continue;
                            }
                            if !filter_ids.is_empty() && !filter_ids.contains(&client.id) {
                                continue;
                            }
                            out.push_str(&crate::connection::format_client_line(
                                client,
                                port,
                                &cross_shard_router.pubsub.borrow(),
                                now,
                            ));
                        }
                        let _ = responder.send(out);
                    }
                    ShardMessage::Batch {
                        db: batch_db,
                        items,
                        responder,
                        is_resp3,
                        client_id,
                        no_touch,
                        defer_bcast,
                        replicate_as,
                    } => {
                        // A cross-shard move's push its source withdrew (it
                        // gave up waiting and undid its pop) must not run:
                        // run nothing and replicate nothing.
                        let (items, replicate_as) = if replicate_as.is_some() {
                            let delay = crate::connection::CROSS_SHARD_PUSH_DELAY_US
                                .load(Ordering::Relaxed);
                            if delay > 0 {
                                std::thread::sleep(std::time::Duration::from_micros(delay));
                            }
                            if responder.claim() {
                                (items, replicate_as)
                            } else {
                                (Vec::new(), None)
                            }
                        } else {
                            (items, replicate_as)
                        };
                        let has_tier_manager = cross_shard_db.borrow().tier_manager.is_some();
                        {
                            let no_repl = replicate_as
                                .as_ref()
                                .map(|_| crate::replication::SuppressPropagation::new());
                            crate::connection::CURRENT_CLIENT_RESP3.set(is_resp3);
                            crate::connection::CURRENT_DB.set(batch_db);
                            let prev_no_touch =
                                crate::connection::CLIENT_NO_TOUCH.replace(no_touch);
                            let prev_defer =
                                crate::connection::DEFER_BCAST_FLUSH.replace(defer_bcast);
                            let has_tracking =
                                crate::connection::HAS_TRACKING_CLIENTS.load(Ordering::Relaxed);
                            // Run as the requesting client (tracked reads, NOLOOP,
                            // script stats).
                            let prev_cid = crate::connection::CURRENT_CLIENT_ID.replace(client_id);
                            let mut db = cross_shard_db.borrow_mut();
                            db.select_db(batch_db);
                            let aof_ref = cross_shard_aof.as_deref();
                            let mut temp_buf = Vec::new();
                            let mut has_writes = false;
                            let mut cold_gets: smallvec::SmallVec<[(usize, bytes::Bytes); 8]> =
                                smallvec::SmallVec::new();
                            let slow_threshold = crate::connection::batch_slow_threshold();
                            let writer = responder.writer();
                            for item in &items {
                                // Iterated in place: the owner drops the commands when it takes the
                                // batch back, so their keys' refcounts (shared with its read buffer)
                                // never bounce to this core.
                                let (idx, key_hash, cmd) = (item.0, item.1, &item.2);
                                let slow_t0 = slow_threshold.map(|_| crate::cycleclock::now());
                                'item: {
                                    temp_buf.clear();
                                    db.hydrate_cmd_keys(cmd);
                                    // The fast paths below write straight to the table:
                                    // a snapshot image being built takes the keys'
                                    // current state first.
                                    if crate::shard::aof_image_active() {
                                        crate::connection::images_before_command(&db, cmd);
                                    }
                                    if let Command::Publish {
                                        ref channel,
                                        ref message,
                                    } = *cmd
                                    {
                                        let count =
                                            cross_shard_pubsub.borrow().publish(channel, message);
                                        writer.write_slot(
                                            idx,
                                            crate::shard::CompactResp::from_integer(count as i64),
                                        );
                                        break 'item;
                                    }
                                    if let Command::Spublish {
                                        ref channel,
                                        ref message,
                                    } = *cmd
                                    {
                                        let count =
                                            cross_shard_pubsub.borrow().spublish(channel, message);
                                        writer.write_slot(
                                            idx,
                                            crate::shard::CompactResp::from_integer(count as i64),
                                        );
                                        break 'item;
                                    }
                                    if !has_tracking && let Command::Get(ref key) = *cmd {
                                        match db.table.get_compact_with_hash(key.as_ref(), key_hash)
                                        {
                                            Ok(Some(resp)) => {
                                                writer.write_slot(idx, resp);
                                                break 'item;
                                            }
                                            Ok(None) => {
                                                if has_tier_manager
                                                    && db.table.is_tiered(key).is_some()
                                                {
                                                    cold_gets.push((idx, key.clone()));
                                                } else {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::null(is_resp3),
                                                    );
                                                }
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && let Command::Set {
                                            ref key,
                                            ref value,
                                            expire_in,
                                            condition: crate::resp::SetCondition::None,
                                            get: false,
                                            keepttl: false,
                                            past_expired: false,
                                        } = *cmd
                                    {
                                        has_writes = true;
                                        if crate::connection::HAS_WATCHED_KEYS
                                            .load(Ordering::Relaxed)
                                        {
                                            crate::connection::touch_watched_key(
                                                cross_shard_router.port,
                                                key.as_ref(),
                                            );
                                        }
                                        // Borrowed, not moved: the command stays whole for
                                        // the slowlog check after the item, and small values
                                        // (< 32 KB) never touch the client's Bytes refcount.
                                        db.table.set_ref_with_hash(
                                            key.as_ref(),
                                            key_hash,
                                            value,
                                            expire_in,
                                        );
                                        writer.write_slot(idx, crate::shard::CompactResp::OK);
                                        break 'item;
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && let Command::IncrBy(ref key, delta, _) = *cmd
                                    {
                                        has_writes = true;
                                        match db.table.incr_by_slice_with_hash(key, key_hash, delta)
                                        {
                                            Ok(val) => {
                                                if crate::connection::HAS_WATCHED_KEYS
                                                    .load(Ordering::Relaxed)
                                                {
                                                    crate::connection::touch_watched_key(
                                                        cross_shard_router.port,
                                                        key.as_ref(),
                                                    );
                                                }
                                                if val == 1 {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::INT_1,
                                                    );
                                                } else if val == 0 {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::INT_0,
                                                    );
                                                } else {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::from_integer(
                                                            val,
                                                        ),
                                                    );
                                                }
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && let Command::Exists(ref keys) = *cmd
                                        && keys.len() == 1
                                    {
                                        let exists =
                                            db.table.exists_with_hash(keys[0].as_ref(), key_hash);
                                        crate::server_stats::note_key_lookup(exists);
                                        writer.write_slot(
                                            idx,
                                            if exists {
                                                crate::shard::CompactResp::INT_1
                                            } else {
                                                crate::shard::CompactResp::INT_0
                                            },
                                        );
                                        break 'item;
                                    } else if !has_tracking
                                        && let Command::Touch(ref keys) = *cmd
                                        && keys.len() == 1
                                    {
                                        let touched =
                                            db.table.touch_with_hash(keys[0].as_ref(), key_hash);
                                        writer.write_slot(
                                            idx,
                                            if touched {
                                                crate::shard::CompactResp::INT_1
                                            } else {
                                                crate::shard::CompactResp::INT_0
                                            },
                                        );
                                        break 'item;
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && !crate::search::has_active_search_indices()
                                        && let Command::Del(ref keys) | Command::Unlink(ref keys) =
                                            *cmd
                                        && keys.len() == 1
                                    {
                                        let is_unlink = matches!(cmd, Command::Unlink(_));
                                        let lazy = is_unlink
                                            && db.table.is_lazyfree_worthy(keys[0].as_ref());
                                        let deleted = db.del_with_hash(keys[0].as_ref(), key_hash);
                                        if deleted {
                                            if lazy {
                                                crate::table::add_lazyfreed_objects(1);
                                                crate::allocator::flush_thread_cache();
                                            }
                                            has_writes = true;
                                            if crate::connection::HAS_WATCHED_KEYS
                                                .load(Ordering::Relaxed)
                                            {
                                                crate::connection::touch_watched_key(
                                                    cross_shard_router.port,
                                                    keys[0].as_ref(),
                                                );
                                            }
                                            writer
                                                .write_slot(idx, crate::shard::CompactResp::INT_1);
                                        } else {
                                            writer
                                                .write_slot(idx, crate::shard::CompactResp::INT_0);
                                        }
                                        break 'item;
                                    } else if !has_tracking
                                        && let Command::Hget { ref key, ref field } = *cmd
                                    {
                                        match db.table.hget_compact_with_hash(
                                            key.as_ref(),
                                            key_hash,
                                            field.as_ref(),
                                        ) {
                                            Ok(resp) => {
                                                writer.write_slot(idx, resp.for_proto(is_resp3));
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && let Command::Hmget {
                                            ref key,
                                            ref fields,
                                        } = *cmd
                                    {
                                        match db.table.hmget_compact_with_hash(
                                            key.as_ref(),
                                            key_hash,
                                            fields,
                                            &mut temp_buf,
                                        ) {
                                            Ok(resp) => {
                                                writer.write_slot(idx, resp.for_proto(is_resp3));
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && !crate::search::has_active_search_indices()
                                        && let Command::Hset {
                                            ref key,
                                            ref fields,
                                        } = *cmd
                                    {
                                        has_writes = true;
                                        let res = if fields.len() == 1 {
                                            let (ref f, ref v) = fields[0];
                                            db.table
                                                .hset_single_field_with_hash(key, key_hash, f, v)
                                        } else {
                                            db.table.hset_slice_with_hash(key, key_hash, fields)
                                        };
                                        match res {
                                            Ok(count) => {
                                                if crate::connection::HAS_WATCHED_KEYS
                                                    .load(Ordering::Relaxed)
                                                {
                                                    crate::connection::touch_watched_key(
                                                        cross_shard_router.port,
                                                        key.as_ref(),
                                                    );
                                                }
                                                if count == 1 {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::INT_1,
                                                    );
                                                } else if count == 0 {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::INT_0,
                                                    );
                                                } else {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::from_integer(
                                                            count as i64,
                                                        ),
                                                    );
                                                }
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && let Command::Sismember {
                                            ref key,
                                            ref member,
                                        } = *cmd
                                    {
                                        match db.table.sismember_compact_with_hash(
                                            key.as_ref(),
                                            key_hash,
                                            member.as_ref(),
                                        ) {
                                            Ok(resp) => {
                                                writer.write_slot(idx, resp.for_proto(is_resp3));
                                                break 'item;
                                            }
                                            Err(err) => crate::connection::write_resp_err(
                                                &mut temp_buf,
                                                err,
                                            ),
                                        }
                                    } else if !has_tracking
                                        && let Command::Smismember {
                                            ref key,
                                            ref members,
                                        } = *cmd
                                    {
                                        match db.table.smismember_compact_with_hash(
                                            key.as_ref(),
                                            key_hash,
                                            members,
                                            &mut temp_buf,
                                        ) {
                                            Ok(resp) => {
                                                writer.write_slot(idx, resp.for_proto(is_resp3));
                                                break 'item;
                                            }
                                            Err(err) => crate::connection::write_resp_err(
                                                &mut temp_buf,
                                                err,
                                            ),
                                        }
                                    } else if !has_tracking
                                        && let Command::Zmscore {
                                            ref key,
                                            ref members,
                                        } = *cmd
                                    {
                                        match db.table.zmscore_compact_with_hash(
                                            key.as_ref(),
                                            key_hash,
                                            members,
                                            &mut temp_buf,
                                        ) {
                                            Ok(resp) => {
                                                writer.write_slot(idx, resp.for_proto(is_resp3));
                                                break 'item;
                                            }
                                            Err(err) => crate::connection::write_resp_err(
                                                &mut temp_buf,
                                                err,
                                            ),
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && let Command::Sadd {
                                            ref key,
                                            ref members,
                                        } = *cmd
                                    {
                                        has_writes = true;
                                        let res = if members.len() == 1 {
                                            db.table.sadd_single_member_with_hash(
                                                key,
                                                key_hash,
                                                &members[0],
                                            )
                                        } else {
                                            db.table.sadd_slice_with_hash(key, key_hash, members)
                                        };
                                        match res {
                                            Ok(count) => {
                                                if crate::connection::HAS_WATCHED_KEYS
                                                    .load(Ordering::Relaxed)
                                                {
                                                    crate::connection::touch_watched_key(
                                                        cross_shard_router.port,
                                                        key.as_ref(),
                                                    );
                                                }
                                                if count == 1 {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::INT_1,
                                                    );
                                                } else if count == 0 {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::INT_0,
                                                    );
                                                } else {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::from_integer(
                                                            count as i64,
                                                        ),
                                                    );
                                                }
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && !crate::block::has_blocked_waiters(
                                            cross_shard_router.port,
                                        )
                                        && let Command::Lpush {
                                            ref key,
                                            ref values,
                                        } = *cmd
                                    {
                                        has_writes = true;
                                        match db.table.lpush_slice_with_hash(key, key_hash, values)
                                        {
                                            Ok(len) => {
                                                if crate::connection::HAS_WATCHED_KEYS
                                                    .load(Ordering::Relaxed)
                                                {
                                                    crate::connection::touch_watched_key(
                                                        cross_shard_router.port,
                                                        key.as_ref(),
                                                    );
                                                }
                                                if len == 1 {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::INT_1,
                                                    );
                                                } else if len == 0 {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::INT_0,
                                                    );
                                                } else {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::from_integer(
                                                            len as i64,
                                                        ),
                                                    );
                                                }
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && let Some((key, items, kind)) = match cmd {
                                            Command::Hdel { key, fields }
                                                if !crate::search::has_active_search_indices() =>
                                            {
                                                Some((
                                                    key,
                                                    fields,
                                                    crate::connection::RemKind::Hash,
                                                ))
                                            }
                                            Command::Srem { key, members } => Some((
                                                key,
                                                members,
                                                crate::connection::RemKind::Set,
                                            )),
                                            Command::Zrem { key, members } => Some((
                                                key,
                                                members,
                                                crate::connection::RemKind::ZSet,
                                            )),
                                            _ => None,
                                        }
                                    {
                                        let res = match kind {
                                            crate::connection::RemKind::Hash => {
                                                db.table.hdel_with_hash(key, key_hash, items)
                                            }
                                            crate::connection::RemKind::Set => {
                                                db.table.srem_with_hash(key, key_hash, items)
                                            }
                                            crate::connection::RemKind::ZSet => {
                                                db.table.zrem_with_hash(key, key_hash, items)
                                            }
                                        };
                                        match res {
                                            Ok(count) => {
                                                if count > 0 {
                                                    has_writes = true;
                                                    if crate::connection::HAS_WATCHED_KEYS
                                                        .load(Ordering::Relaxed)
                                                    {
                                                        crate::connection::touch_watched_key(
                                                            cross_shard_router.port,
                                                            key.as_ref(),
                                                        );
                                                    }
                                                }
                                                writer.write_slot(
                                                    idx,
                                                    crate::shard::CompactResp::from_integer(
                                                        count as i64,
                                                    ),
                                                );
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && !crate::block::has_blocked_waiters(
                                            cross_shard_router.port,
                                        )
                                        && let Command::Rpush {
                                            ref key,
                                            ref values,
                                        } = *cmd
                                    {
                                        has_writes = true;
                                        match db.table.rpush_slice_with_hash(key, key_hash, values)
                                        {
                                            Ok(len) => {
                                                if crate::connection::HAS_WATCHED_KEYS
                                                    .load(Ordering::Relaxed)
                                                {
                                                    crate::connection::touch_watched_key(
                                                        cross_shard_router.port,
                                                        key.as_ref(),
                                                    );
                                                }
                                                writer.write_slot(
                                                    idx,
                                                    crate::shard::CompactResp::from_integer(
                                                        len as i64,
                                                    ),
                                                );
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && let Command::Spop {
                                            ref key,
                                            count: None,
                                        } = *cmd
                                    {
                                        match db.table.spop_one_with_hash(key.as_ref(), key_hash) {
                                            Ok(Some(v)) => {
                                                has_writes = true;
                                                if crate::connection::HAS_WATCHED_KEYS
                                                    .load(Ordering::Relaxed)
                                                {
                                                    crate::connection::touch_watched_key(
                                                        cross_shard_router.port,
                                                        key.as_ref(),
                                                    );
                                                }
                                                writer.write_slot(
                                                    idx,
                                                    crate::shard::CompactResp::from_owned_bulk(v),
                                                );
                                                break 'item;
                                            }
                                            Ok(None) => {
                                                writer.write_slot(
                                                    idx,
                                                    crate::shard::CompactResp::null(is_resp3),
                                                );
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && let Command::Zpopmin {
                                            ref key,
                                            count: None,
                                        } = *cmd
                                    {
                                        match db.table.zpopmin_with_hash(key.as_ref(), key_hash, 1)
                                        {
                                            Ok(popped) => {
                                                if let Some((m, s)) = popped.into_iter().next() {
                                                    has_writes = true;
                                                    if crate::connection::HAS_WATCHED_KEYS
                                                        .load(Ordering::Relaxed)
                                                    {
                                                        crate::connection::touch_watched_key(
                                                            cross_shard_router.port,
                                                            key.as_ref(),
                                                        );
                                                    }
                                                    temp_buf.extend_from_slice(b"*2\r\n");
                                                    crate::connection::write_resp_bulk(
                                                        &mut temp_buf,
                                                        &m,
                                                    );
                                                    crate::connection::write_resp_score(
                                                        &mut temp_buf,
                                                        s,
                                                    );
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::from_slice(
                                                            &temp_buf,
                                                        ),
                                                    );
                                                } else {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::EMPTY_ARRAY,
                                                    );
                                                }
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && let Command::Lpop { ref key, count } = *cmd
                                    {
                                        if count.is_none() {
                                            match db
                                                .table
                                                .lpop_one_with_hash(key.as_ref(), key_hash)
                                            {
                                                Ok(Some(v)) => {
                                                    has_writes = true;
                                                    if crate::connection::HAS_WATCHED_KEYS
                                                        .load(Ordering::Relaxed)
                                                    {
                                                        crate::connection::touch_watched_key(
                                                            cross_shard_router.port,
                                                            key.as_ref(),
                                                        );
                                                    }
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::from_owned_bulk(
                                                            v,
                                                        ),
                                                    );
                                                    break 'item;
                                                }
                                                Ok(None) => {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::null(is_resp3),
                                                    );
                                                    break 'item;
                                                }
                                                Err(err) => {
                                                    crate::connection::write_resp_err(
                                                        &mut temp_buf,
                                                        err,
                                                    );
                                                }
                                            }
                                        } else {
                                            match db.table.write_lpop_resp_with_hash(
                                                key.as_ref(),
                                                key_hash,
                                                count,
                                                &mut temp_buf,
                                            ) {
                                                Ok(has_pop) => {
                                                    if has_pop {
                                                        has_writes = true;
                                                        if crate::connection::HAS_WATCHED_KEYS
                                                            .load(Ordering::Relaxed)
                                                        {
                                                            crate::connection::touch_watched_key(
                                                                cross_shard_router.port,
                                                                key.as_ref(),
                                                            );
                                                        }
                                                    }
                                                }
                                                Err(err) => {
                                                    crate::connection::write_resp_err(
                                                        &mut temp_buf,
                                                        err,
                                                    );
                                                }
                                            }
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && let Command::Rpop { ref key, count } = *cmd
                                    {
                                        if count.is_none() {
                                            match db
                                                .table
                                                .rpop_one_with_hash(key.as_ref(), key_hash)
                                            {
                                                Ok(Some(v)) => {
                                                    has_writes = true;
                                                    if crate::connection::HAS_WATCHED_KEYS
                                                        .load(Ordering::Relaxed)
                                                    {
                                                        crate::connection::touch_watched_key(
                                                            cross_shard_router.port,
                                                            key.as_ref(),
                                                        );
                                                    }
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::from_owned_bulk(
                                                            v,
                                                        ),
                                                    );
                                                    break 'item;
                                                }
                                                Ok(None) => {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::null(is_resp3),
                                                    );
                                                    break 'item;
                                                }
                                                Err(err) => {
                                                    crate::connection::write_resp_err(
                                                        &mut temp_buf,
                                                        err,
                                                    );
                                                }
                                            }
                                        } else {
                                            match db.table.write_rpop_resp_with_hash(
                                                key.as_ref(),
                                                key_hash,
                                                count,
                                                &mut temp_buf,
                                            ) {
                                                Ok(has_pop) => {
                                                    if has_pop {
                                                        has_writes = true;
                                                        if crate::connection::HAS_WATCHED_KEYS
                                                            .load(Ordering::Relaxed)
                                                        {
                                                            crate::connection::touch_watched_key(
                                                                cross_shard_router.port,
                                                                key.as_ref(),
                                                            );
                                                        }
                                                    }
                                                }
                                                Err(err) => {
                                                    crate::connection::write_resp_err(
                                                        &mut temp_buf,
                                                        err,
                                                    );
                                                }
                                            }
                                        }
                                    } else if !has_tracking
                                        && let Command::Lrange {
                                            ref key,
                                            start,
                                            stop,
                                        } = *cmd
                                    {
                                        match db.table.lrange_compact_with_hash(
                                            key.as_ref(),
                                            key_hash,
                                            start,
                                            stop,
                                            &mut temp_buf,
                                        ) {
                                            Ok(resp) => {
                                                writer.write_slot(idx, resp.for_proto(is_resp3));
                                                break 'item;
                                            }
                                            Err(err) => crate::connection::write_resp_err(
                                                &mut temp_buf,
                                                err,
                                            ),
                                        }
                                    } else if !has_tracking
                                        && let Command::Zrange { ref key, ref opts } = *cmd
                                    {
                                        match db.table.zrange_compact_with_hash(
                                            key.as_ref(),
                                            key_hash,
                                            opts,
                                            is_resp3,
                                            &mut temp_buf,
                                        ) {
                                            Ok(resp) => {
                                                writer.write_slot(idx, resp.for_proto(is_resp3));
                                                break 'item;
                                            }
                                            Err(err) => crate::connection::write_resp_err(
                                                &mut temp_buf,
                                                err,
                                            ),
                                        }
                                    } else if !has_tracking
                                        && aof_ref.is_none()
                                        && !crate::replication::has_connected_replicas(
                                            cross_shard_router.port,
                                        )
                                        && crate::connection::NOTIFY_KEYSPACE_FLAGS
                                            .load(Ordering::Relaxed)
                                            == 0
                                        && !crate::block::has_blocked_waiters(
                                            cross_shard_router.port,
                                        )
                                        && let Command::Zadd {
                                            ref key,
                                            ref elements,
                                            flags,
                                        } = *cmd
                                    {
                                        has_writes = true;
                                        match db
                                            .table
                                            .zadd_slice_with_hash(key, key_hash, elements, flags)
                                        {
                                            Ok((count, incr_score)) => {
                                                if crate::connection::HAS_WATCHED_KEYS
                                                    .load(Ordering::Relaxed)
                                                {
                                                    crate::connection::touch_watched_key(
                                                        cross_shard_router.port,
                                                        key.as_ref(),
                                                    );
                                                }
                                                if flags.incr {
                                                    temp_buf.clear();
                                                    if let Some(score) = incr_score {
                                                        crate::connection::write_resp_score(
                                                            &mut temp_buf,
                                                            score,
                                                        );
                                                    } else {
                                                        crate::connection::write_resp_null(
                                                            &mut temp_buf,
                                                        );
                                                    }
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::from_slice(
                                                            &temp_buf,
                                                        ),
                                                    );
                                                } else if count == 1 {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::INT_1,
                                                    );
                                                } else if count == 0 {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::INT_0,
                                                    );
                                                } else {
                                                    writer.write_slot(
                                                        idx,
                                                        crate::shard::CompactResp::from_integer(
                                                            count as i64,
                                                        ),
                                                    );
                                                }
                                                break 'item;
                                            }
                                            Err(err) => {
                                                crate::connection::write_resp_err(
                                                    &mut temp_buf,
                                                    err,
                                                );
                                            }
                                        }
                                    } else if let Command::Eval {
                                        script,
                                        keys,
                                        args,
                                        read_only,
                                        auth_user,
                                    } = cmd
                                    {
                                        crate::connection::CURRENT_AUTH_USER
                                            .with(|u| *u.borrow_mut() = auth_user.clone());
                                        let saved_db = crate::connection::CURRENT_DB.get();
                                        drop(db);
                                        let script_str = String::from_utf8_lossy(script);
                                        crate::scripting::load_script(script);
                                        match crate::scripting::eval_script(
                                            &script_str,
                                            keys,
                                            args,
                                            &cross_shard_db,
                                            cross_shard_aof.clone(),
                                            *read_only,
                                        ) {
                                            Ok(resp) => temp_buf.extend_from_slice(&resp),
                                            Err(e) => {
                                                crate::connection::write_resp_err(&mut temp_buf, e);
                                            }
                                        }
                                        crate::connection::CURRENT_DB.set(saved_db);
                                        db = cross_shard_db.borrow_mut();
                                        db.select_db(saved_db);
                                    } else if let Command::Evalsha {
                                        sha,
                                        keys,
                                        args,
                                        read_only,
                                        auth_user,
                                    } = cmd
                                    {
                                        crate::connection::CURRENT_AUTH_USER
                                            .with(|u| *u.borrow_mut() = auth_user.clone());
                                        let saved_db = crate::connection::CURRENT_DB.get();
                                        drop(db);
                                        let sha_str = String::from_utf8_lossy(sha);
                                        if let Some(script) = crate::scripting::get_script(&sha_str)
                                        {
                                            match crate::scripting::eval_script(
                                                &script,
                                                keys,
                                                args,
                                                &cross_shard_db,
                                                cross_shard_aof.clone(),
                                                *read_only,
                                            ) {
                                                Ok(resp) => temp_buf.extend_from_slice(&resp),
                                                Err(e) => {
                                                    crate::connection::write_resp_err(
                                                        &mut temp_buf,
                                                        e,
                                                    );
                                                }
                                            }
                                        } else {
                                            temp_buf.extend_from_slice(b"-NOSCRIPT No matching script. Please use EVAL.\r\n");
                                        }
                                        crate::connection::CURRENT_DB.set(saved_db);
                                        db = cross_shard_db.borrow_mut();
                                        db.select_db(saved_db);
                                    } else if let Command::Fcall {
                                        function,
                                        keys,
                                        args,
                                        read_only,
                                        auth_user,
                                    } = cmd
                                    {
                                        crate::connection::CURRENT_AUTH_USER
                                            .with(|u| *u.borrow_mut() = auth_user.clone());
                                        let saved_db = crate::connection::CURRENT_DB.get();
                                        drop(db);
                                        match crate::scripting::call_function(
                                            function,
                                            keys,
                                            args,
                                            &cross_shard_db,
                                            cross_shard_aof.clone(),
                                            *read_only,
                                        ) {
                                            Ok(res) => temp_buf.extend_from_slice(&res),
                                            Err(err) => crate::connection::write_resp_err(
                                                &mut temp_buf,
                                                err,
                                            ),
                                        }
                                        crate::connection::CURRENT_DB.set(saved_db);
                                        db = cross_shard_db.borrow_mut();
                                        db.select_db(saved_db);
                                    } else {
                                        if cmd.is_write_command() {
                                            has_writes = true;
                                        }
                                        let _ = execute_local_command(
                                            cmd,
                                            &mut db,
                                            &mut temp_buf,
                                            aof_ref,
                                        );
                                    }
                                    writer.write_slot(
                                        idx,
                                        crate::shard::CompactResp::from_slice(&temp_buf),
                                    );
                                }
                                // Timed like the owner's local commands; it logs the report with
                                // its client's address and name.
                                if let (Some(t0), Some(thr)) = (slow_t0, slow_threshold) {
                                    let us = crate::cycleclock::micros_since(t0);
                                    if us >= thr {
                                        responder.report_slow(idx, us, cmd.clone());
                                    }
                                }
                            }
                            db.drain_dropped_tier();
                            drop(db);
                            drop(no_repl);
                            if let Some(bytes) = replicate_as.filter(|b| !b.is_empty()) {
                                crate::connection::CURRENT_DB.set(batch_db);
                                crate::replication::propagate_shard_bytes(port, shard_id, &bytes);
                                // In the stream before the requester hears back:
                                // a move's source shard resumes only then.
                                crate::replication::flush_stream_batch();
                            }
                            crate::connection::CURRENT_CLIENT_ID.set(prev_cid);
                            crate::connection::CLIENT_NO_TOUCH.set(prev_no_touch);
                            crate::connection::DEFER_BCAST_FLUSH.set(prev_defer);
                            if has_writes {
                                cross_shard_router.check_auto_tier_after_write();
                            }
                            if cold_gets.is_empty() {
                                responder.finish(items);
                            } else {
                                let r = cross_shard_router.clone();
                                monoio::spawn(async move {
                                    for (idx, key) in cold_gets {
                                        if let Some(v) = r.stream_cold_read_local(&key).await {
                                            writer.write_slot(
                                                idx,
                                                crate::shard::CompactResp::Bulk(v),
                                            );
                                        } else {
                                            responder.write_slot(
                                                idx,
                                                crate::shard::CompactResp::null(is_resp3),
                                            );
                                        }
                                    }
                                    responder.finish(items);
                                });
                            }
                        }
                    }
                    ShardMessage::Mget {
                        db: mget_db,
                        mut keys,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(mget_db);
                        let mut db = cross_shard_db.borrow_mut();
                        db.select_db(mget_db);
                        let mut cold_idx = None;
                        for (i, item) in keys.iter_mut().enumerate() {
                            let Some(key) = item.1.as_ref() else {
                                continue;
                            };
                            let val = db.get(key);
                            if val.is_none() && db.table.is_tiered(key).is_some() {
                                cold_idx = Some(i);
                                break;
                            }
                            item.1 = val;
                        }

                        if let Some(start_idx) = cold_idx {
                            let mut results = Vec::with_capacity(keys.len());
                            for (idx, val) in keys.drain(..start_idx) {
                                results.push((idx, val));
                            }
                            drop(db);
                            let r = cross_shard_router.clone();
                            monoio::spawn(async move {
                                for (idx, key_opt) in keys.into_iter() {
                                    let Some(key) = key_opt else {
                                        results.push((idx, None));
                                        continue;
                                    };
                                    let val = r.local_db.borrow_mut().get(&key);
                                    if let Some(v) = val {
                                        results.push((idx, Some(v)));
                                    } else if r
                                        .local_db
                                        .borrow_mut()
                                        .table
                                        .is_tiered(&key)
                                        .is_some()
                                    {
                                        let val = r.read_cold_key_local(&key).await;
                                        results.push((idx, val));
                                    } else {
                                        results.push((idx, None));
                                    }
                                }
                                let _ = responder.send(results);
                            });
                        } else {
                            let _ = responder.send(keys);
                        }
                    }
                    ShardMessage::Mset {
                        db: mset_db,
                        mut pairs,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(mset_db);
                        {
                            let mut db = cross_shard_db.borrow_mut();
                            db.select_db(mset_db);
                            for (k, _) in &pairs {
                                crate::shard::before_write(&db, k);
                            }
                            if cross_shard_aof.is_some() {
                                for (k, v) in &pairs {
                                    db.set(k.clone(), v.clone(), None);
                                }
                            } else {
                                for (k, v) in pairs.drain(..) {
                                    db.set(k, v, None);
                                }
                            }
                        }
                        crate::replication::log_shard_mutation(
                            port,
                            shard_id,
                            cross_shard_aof.as_deref(),
                            || crate::resp::Command::Mset(pairs.clone()),
                        );
                        cross_shard_router.check_auto_tier_after_write();
                        pairs.clear();
                        let _ = responder.send(pairs);
                    }
                    ShardMessage::ScatterMget {
                        shard_id,
                        mut keys,
                        descriptor,
                        no_touch,
                    } => {
                        let req_db = descriptor.db.load(Ordering::Relaxed);
                        crate::connection::CURRENT_DB.set(req_db);
                        let prev_no_touch = crate::connection::CLIENT_NO_TOUCH.replace(no_touch);
                        let mut db = cross_shard_db.borrow_mut();
                        db.select_db(req_db);
                        let has_tiering = db.tier_manager.is_some();
                        let mut cold_keys = None;

                        if keys.len() == 1 {
                            let (idx, ref key) = keys[0];
                            let val = db.get(key);
                            if val.is_none() && has_tiering && db.table.is_tiered(key).is_some() {
                                cold_keys = Some(vec![(idx, key.clone())]);
                            } else {
                                descriptor.write_result(idx, val);
                            }
                        } else {
                            for (idx, key) in &keys {
                                let val = db.get(key);
                                if val.is_none() && has_tiering && db.table.is_tiered(key).is_some()
                                {
                                    cold_keys
                                        .get_or_insert_with(Vec::new)
                                        .push((*idx, key.clone()));
                                } else {
                                    descriptor.write_result(*idx, val);
                                }
                            }
                        }
                        crate::connection::CLIENT_NO_TOUCH.set(prev_no_touch);

                        if let Some(cold_keys) = cold_keys {
                            drop(db);
                            let r = cross_shard_router.clone();
                            monoio::spawn(async move {
                                if r.is_memory_constrained() {
                                    for (idx, key) in cold_keys {
                                        let val = r.stream_cold_read_local(&key).await;
                                        if val.is_some() {
                                            r.tier_stats
                                                .streaming_reads
                                                .fetch_add(1, Ordering::Relaxed);
                                            r.tier_stats.ram_misses.fetch_add(1, Ordering::Relaxed);
                                        }
                                        descriptor.write_result(idx, val);
                                    }
                                } else {
                                    for (idx, key) in cold_keys {
                                        r.load_local(&key).await;
                                        let val = r.local_db.borrow_mut().get(&key);
                                        descriptor.write_result(idx, val);
                                    }
                                }
                                keys.clear();
                                descriptor.recycle_keys(shard_id, keys);
                                descriptor.finish_shard();
                                drop(descriptor);
                            });
                        } else {
                            keys.clear();
                            descriptor.recycle_keys(shard_id, keys);
                            descriptor.finish_shard();
                            drop(descriptor);
                        }
                    }
                    ShardMessage::ScatterMset {
                        shard_id,
                        mut pairs,
                        descriptor,
                    } => {
                        let req_db = descriptor.db.load(Ordering::Relaxed);
                        crate::connection::CURRENT_DB.set(req_db);
                        cross_shard_db.borrow_mut().select_db(req_db);
                        crate::replication::log_shard_mutation(
                            port,
                            shard_id,
                            cross_shard_aof.as_deref(),
                            || crate::resp::Command::Mset(pairs.clone()),
                        );
                        {
                            let mut db = cross_shard_db.borrow_mut();
                            for (k, _) in &pairs {
                                crate::shard::before_write(&db, k);
                            }
                            for (k, v) in pairs.drain(..) {
                                db.set(k, v, None);
                            }
                        }
                        cross_shard_router.check_auto_tier_after_write();
                        descriptor.recycle_pairs(shard_id, pairs);
                        descriptor.finish_shard();
                        drop(descriptor);
                    }
                    ShardMessage::JsonMget {
                        keys,
                        path,
                        responder,
                    } => {
                        let db = cross_shard_db.borrow();
                        let path_ref = path.as_str();
                        let mut results = Vec::with_capacity(keys.len());
                        for (idx, key) in keys {
                            let val = db.json_store.json_get(&key, &[path_ref]);
                            results.push((idx, val));
                        }
                        let _ = responder.send(results);
                    }
                    ShardMessage::RewriteAof {
                        dir,
                        shard_id,
                        responder,
                    } => {
                        // Built between this shard's other work (see
                        // `aof::rewrite_shard_aof_live`).
                        let db = cross_shard_db.clone();
                        let aof = cross_shard_aof.clone();
                        monoio::spawn(async move {
                            let res = crate::aof::rewrite_shard_aof_live(
                                &db,
                                &dir,
                                shard_id,
                                aof.as_ref(),
                                crate::aof::appendfsync_is_always(base_port),
                            )
                            .await
                            .map_err(|e| e.to_string());
                            let _ = responder.send(res);
                        });
                    }
                    ShardMessage::SetAppendonly { on, dir, responder } => {
                        let slot = cross_shard_aof_slot.clone();
                        monoio::spawn(async move {
                            let res =
                                set_shard_appendonly(&slot, &dir, shard_id, base_port, on).await;
                            let _ = responder.send(res);
                        });
                    }
                    ShardMessage::SetSlotState { slot, state } => {
                        if state == crate::shard::SlotState::Stable {
                            cross_shard_slot_states.borrow_mut().remove(&slot);
                        } else {
                            cross_shard_slot_states.borrow_mut().insert(slot, state);
                        }
                    }
                    ShardMessage::SetSlotOwner { slot, owner } => {
                        cross_shard_slot_states.borrow_mut().remove(&slot);
                        let mut owners = cross_shard_slot_owners.borrow_mut();
                        if owners.is_empty() {
                            owners.reserve_exact(crate::router::NUM_SLOTS);
                            for s in 0..crate::router::NUM_SLOTS {
                                owners.push(crate::router::slot_to_shard(s as u16, num_shards));
                            }
                        }
                        owners[slot as usize] = owner;
                    }
                    ShardMessage::SlotBarrier { responder } => {
                        let _ = responder.send(());
                    }
                    ShardMessage::WriteAof { responder } => {
                        // Like SyncAof, in a task so the write does not hold
                        // up this shard's mailbox.
                        let aof = cross_shard_aof.clone();
                        monoio::spawn(async move {
                            if let Some(aof) = aof {
                                let _ = crate::aof::AofWriter::write_through(&aof).await;
                            }
                            let _ = responder.send(());
                        });
                    }
                    ShardMessage::SyncAof { responder } => {
                        // In a task: the fsync must not hold up this shard's
                        // mailbox (appendfsync always sends one per batch).
                        let aof = cross_shard_aof.clone();
                        monoio::spawn(async move {
                            if let Some(aof) = aof {
                                let _ = crate::aof::AofWriter::sync_durable(&aof).await;
                            }
                            let _ = responder.send(());
                        });
                    }
                    ShardMessage::SaveRdbChunk {
                        responder,
                        arm_replica,
                    } => {
                        // Full syncs and shard flows arm their stream right
                        // around this, so the shard must not change between.
                        let mut buf = Vec::new();
                        let res = cross_shard_db.borrow_mut().save_rdb_chunk(&mut buf);
                        if let Some(id) = arm_replica
                            && res.is_ok()
                        {
                            crate::replication::get_replication_hub(port)
                                .arm_full_sync(id, shard_id);
                        }
                        let _ = responder.send(res.map(|()| buf));
                    }
                    ShardMessage::StartSyncImage { replica, responder } => {
                        let res = crate::shard::start_sync_image(
                            &cross_shard_db.borrow(),
                            shard_id,
                            replica,
                        );
                        let _ = responder.send(res);
                    }
                    ShardMessage::SyncImageStep {
                        replica,
                        recycle,
                        responder,
                    } => {
                        let res = crate::shard::sync_image_step_published(
                            &cross_shard_router,
                            replica,
                            recycle,
                        );
                        let _ = responder.send(res);
                    }
                    ShardMessage::DropSyncImage { replica } => {
                        crate::shard::take_image(crate::shard::ImageOwner::FullSync(replica));
                        crate::shard::publish_after_image_change(&cross_shard_router);
                    }
                    ShardMessage::StartSaveImage { responder } => {
                        let _ = responder
                            .send(crate::shard::start_save_image(&cross_shard_db.borrow()));
                    }
                    ShardMessage::SaveImageStep { responder } => {
                        let _ = responder.send(crate::shard::save_image_step(&cross_shard_router));
                    }
                    ShardMessage::DropSaveImage => {
                        crate::shard::take_image(crate::shard::ImageOwner::Save);
                        crate::shard::publish_after_image_change(&cross_shard_router);
                    }
                    ShardMessage::Publish {
                        channel,
                        message,
                        responder,
                    } => {
                        let count = cross_shard_pubsub.borrow().publish(&channel, &message);
                        let _ = responder.send(count);
                    }
                    ShardMessage::Spublish {
                        channel,
                        message,
                        responder,
                    } => {
                        let count = cross_shard_pubsub.borrow().spublish(&channel, &message);
                        let _ = responder.send(count);
                    }
                    ShardMessage::Ssubscribe {
                        client_id,
                        channel,
                        sender,
                        is_resp3,
                        responder,
                    } => {
                        cross_shard_pubsub
                            .borrow_mut()
                            .ssubscribe(client_id, channel, sender, is_resp3);
                        let _ = responder.send(());
                    }
                    ShardMessage::Sunsubscribe {
                        client_id,
                        channel,
                        responder,
                    } => {
                        cross_shard_pubsub
                            .borrow_mut()
                            .sunsubscribe(client_id, &channel);
                        let _ = responder.send(());
                    }
                    ShardMessage::PubsubChannels { pattern, responder } => {
                        let channels = cross_shard_pubsub.borrow().channels(pattern.as_deref());
                        let _ = responder.send(channels);
                    }
                    ShardMessage::PubsubShardchannels { pattern, responder } => {
                        let channels = cross_shard_pubsub
                            .borrow()
                            .shard_channels(pattern.as_deref());
                        let _ = responder.send(channels);
                    }
                    ShardMessage::PubsubNumsub {
                        channels,
                        responder,
                    } => {
                        let hub = cross_shard_pubsub.borrow();
                        let counts = channels
                            .into_iter()
                            .map(|ch| {
                                let cnt = hub.numsub(&ch);
                                (ch, cnt)
                            })
                            .collect();
                        let _ = responder.send(counts);
                    }
                    ShardMessage::PubsubShardnumsub {
                        channels,
                        responder,
                    } => {
                        let hub = cross_shard_pubsub.borrow();
                        let counts = channels
                            .into_iter()
                            .map(|ch| {
                                let cnt = hub.shard_numsub(&ch);
                                (ch, cnt)
                            })
                            .collect();
                        let _ = responder.send(counts);
                    }
                    ShardMessage::PubsubNumpat { responder } => {
                        let pats = cross_shard_pubsub
                            .borrow()
                            .patterns
                            .keys()
                            .cloned()
                            .collect();
                        let _ = responder.send(pats);
                    }
                    ShardMessage::PubsubClientIds { responder } => {
                        let _ = responder.send(cross_shard_pubsub.borrow().subscribed_client_ids());
                    }
                    ShardMessage::RunScript {
                        db,
                        cmd,
                        is_resp3,
                        client_id,
                        responder,
                    } => {
                        let r = cross_shard_router.clone();
                        monoio::spawn(async move {
                            crate::connection::CURRENT_ROUTER
                                .with(|cur| *cur.borrow_mut() = Some(r.clone()));
                            crate::connection::CURRENT_DB.set(db);
                            r.local_db.borrow_mut().select_db(db);
                            crate::connection::CURRENT_CLIENT_RESP3.set(is_resp3);
                            crate::connection::CURRENT_CLIENT_ID.set(client_id);
                            let res = crate::scripting::run_script_command(&r, *cmd).await;
                            let _ = responder.send(res);
                        });
                    }
                    ShardMessage::ScriptExec {
                        db,
                        cmd,
                        is_resp3,
                        auth_user,
                        reply_tx,
                    } => {
                        let saved_db = crate::connection::CURRENT_DB.get();
                        let saved_resp3 = crate::connection::CURRENT_CLIENT_RESP3.get();
                        let saved_user =
                            crate::connection::CURRENT_AUTH_USER.with(|u| u.borrow().clone());
                        crate::connection::CURRENT_DB.set(db);
                        crate::connection::CURRENT_CLIENT_RESP3.set(is_resp3);
                        crate::connection::CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = auth_user);
                        let mut out = Vec::new();
                        {
                            let mut db_mut = cross_shard_db.borrow_mut();
                            db_mut.select_db(db);
                            crate::connection::execute_local_command(
                                &cmd,
                                &mut db_mut,
                                &mut out,
                                cross_shard_aof.as_deref(),
                            );
                        }
                        crate::connection::CURRENT_DB.set(saved_db);
                        cross_shard_db.borrow_mut().select_db(saved_db);
                        crate::connection::CURRENT_CLIENT_RESP3.set(saved_resp3);
                        crate::connection::CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = saved_user);
                        let _ = reply_tx.send(out);
                    }
                    ShardMessage::DrainSlotKeys { slot, responder } => {
                        let entries = cross_shard_db.borrow_mut().drain_slot_keys(slot);
                        crate::router::log_slot_keys_moved(
                            cross_shard_aof.as_deref(),
                            &entries,
                            false,
                        );
                        // On disk before the mover records the new owner.
                        if let Some(aof) = cross_shard_aof.as_deref() {
                            let _ = aof.borrow_mut().write_pending_sync();
                        }
                        let _ = responder.send(entries);
                    }
                    ShardMessage::ImportSlotKeys { entries, responder } => {
                        crate::router::log_slot_keys_moved(
                            cross_shard_aof.as_deref(),
                            &entries,
                            true,
                        );
                        if let Some(aof) = cross_shard_aof.as_deref() {
                            let _ = aof.borrow_mut().write_pending_sync();
                        }
                        cross_shard_db.borrow_mut().import_slot_keys(entries);
                        let _ = responder.send(());
                    }
                    ShardMessage::RemoveClientPubSub { client_id } => {
                        cross_shard_pubsub
                            .borrow_mut()
                            .remove_client_with_presence(client_id, None);
                    }
                    ShardMessage::InitSearchIndex {
                        schema,
                        aof_record,
                        responder,
                    } => {
                        cross_shard_db.borrow_mut().init_search_index(*schema);
                        if let (Some(aof), Some(rec)) = (cross_shard_aof.as_deref(), aof_record) {
                            aof.borrow_mut().append(&rec);
                        }
                        let _ = responder.send(());
                    }
                    ShardMessage::DropSearchIndex {
                        name,
                        aof_record,
                        responder,
                    } => {
                        let dropped = cross_shard_db.borrow_mut().drop_search_index(&name);
                        if dropped
                            && let (Some(aof), Some(rec)) = (cross_shard_aof.as_deref(), aof_record)
                        {
                            aof.borrow_mut().append(&rec);
                        }
                        let _ = responder.send(dropped);
                    }
                    ShardMessage::SearchQuery {
                        index,
                        ast,
                        options,
                        responder,
                    } => {
                        let db = cross_shard_db.borrow();
                        let res = if let Some(idx) = db.search_indices.get(&index) {
                            crate::search::execute_search(idx, &ast, &options)
                        } else {
                            (0, Vec::new())
                        };
                        let _ = responder.send(res);
                    }
                    ShardMessage::SearchInfo { index, responder } => {
                        let db = cross_shard_db.borrow();
                        let res = db.search_indices.get(&index).map(|idx| idx.stats());
                        let _ = responder.send(res);
                    }
                    ShardMessage::SearchAddDoc {
                        index,
                        doc_id,
                        fields,
                        responder,
                    } => {
                        let mut db = cross_shard_db.borrow_mut();
                        let res = if let Some(idx) = db.search_indices.get_mut(&index) {
                            let map: std::collections::HashMap<String, String> =
                                fields.into_iter().collect();
                            idx.add_document(&doc_id, map, None);
                            Ok(())
                        } else {
                            Err(format!("Unknown Index name: {}", index))
                        };
                        let _ = responder.send(res);
                    }
                    ShardMessage::FlushDb { db, responder } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut db_ref = cross_shard_db.borrow_mut();
                        db_ref.select_db(db);
                        db_ref.flushdb();
                        crate::block::get_block_hub_for_port(db_ref.port)
                            .lock()
                            .notify_all_streams(&mut db_ref);
                        drop(db_ref);
                        crate::allocator::flush_thread_cache();
                        if let Some(aof) = cross_shard_aof.as_deref()
                            && let Some(bytes) =
                                crate::aof::command_to_resp(&crate::resp::Command::Flushdb)
                        {
                            aof.borrow_mut().append(&bytes);
                        }
                        cross_shard_router.publish_memory_state();
                        let _ = responder.send(());
                    }
                    ShardMessage::FlushAll { responder } => {
                        let mut db_ref = cross_shard_db.borrow_mut();
                        db_ref.flushall();
                        crate::block::get_block_hub_for_port(db_ref.port)
                            .lock()
                            .notify_all_streams(&mut db_ref);
                        drop(db_ref);
                        crate::allocator::flush_thread_cache();
                        if let Some(aof) = cross_shard_aof.as_deref()
                            && let Some(bytes) =
                                crate::aof::command_to_resp(&crate::resp::Command::Flushall)
                        {
                            aof.borrow_mut().append(&bytes);
                        }
                        cross_shard_router.publish_memory_state();
                        let _ = responder.send(());
                    }
                    ShardMessage::SwapDb {
                        db1,
                        db2,
                        responder,
                    } => {
                        cross_shard_db.borrow_mut().swap_dbs(db1, db2);
                        if let Some(aof) = cross_shard_aof.as_deref()
                            && let Some(bytes) =
                                crate::aof::command_to_resp(&crate::resp::Command::Swapdb {
                                    db1: db1 as i64,
                                    db2: db2 as i64,
                                })
                        {
                            aof.borrow_mut().append(&bytes);
                        }
                        let _ = responder.send(());
                    }
                    ShardMessage::KeyspaceStats { responder } => {
                        let stats = cross_shard_db.borrow().keyspace_stats_by_db();
                        let _ = responder.send(stats);
                    }
                    ShardMessage::Keys {
                        db,
                        pattern,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        let keys = sdb.keys(&pattern);
                        let _ = responder.send(keys);
                    }
                    ShardMessage::Scan {
                        db,
                        params,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        let res = sdb.scan(
                            params.slot,
                            params.pattern.as_deref(),
                            params.count,
                            params.key_type.as_deref(),
                        );
                        let _ = responder.send(res);
                    }
                    ShardMessage::RandomKey { db, responder } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        let key = sdb.random_key();
                        let _ = responder.send(key);
                    }
                    ShardMessage::ExpireTime {
                        db,
                        key,
                        in_millis,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        let res = sdb.expiretime(&key, in_millis);
                        let _ = responder.send(res);
                    }
                    ShardMessage::MoveElement(m) => {
                        let crate::shard::MoveElement {
                            db,
                            pop,
                            dst_shard,
                            push,
                            logical,
                            client_id,
                            is_resp3,
                            responder,
                        } = *m;
                        crate::connection::CURRENT_CLIENT_RESP3.set(is_resp3);
                        let reply = crate::connection::move_element_from_source(
                            &cross_shard_router,
                            db,
                            &pop,
                            dst_shard,
                            push,
                            logical,
                            client_id,
                        );
                        let _ = responder.send(reply);
                    }
                    ShardMessage::AcquireTxLock { tx_id, responder } => {
                        let mut lock = cross_shard_tx_lock.borrow_mut();
                        if lock.is_none() {
                            *lock = Some(tx_id);
                            let _ = responder.send(());
                        } else {
                            cross_shard_tx_waiters
                                .borrow_mut()
                                .push_back((tx_id, responder));
                        }
                    }
                    ShardMessage::RememberReplicaKeys { db, keys } => {
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.replica_local_keys
                            .extend(keys.into_iter().map(|k| (db, k)));
                    }
                    ShardMessage::ReleaseTxLock { tx_id } => {
                        let mut lock = cross_shard_tx_lock.borrow_mut();
                        if *lock == Some(tx_id) {
                            *lock = crate::router::grant_next_tx_lock(
                                &mut cross_shard_tx_waiters.borrow_mut(),
                            );
                        }
                    }
                    ShardMessage::RestoreRdbChunk {
                        data,
                        aof_dir,
                        crc_verified,
                        responder,
                    } => {
                        let mut db = cross_shard_db.borrow_mut();
                        let aof = aof_dir.as_deref().zip(cross_shard_aof.as_ref());
                        let _ = responder.send(db.load_full_sync_rdb(
                            &data,
                            shard_id,
                            num_shards,
                            aof,
                            crc_verified,
                        ));
                    }
                    ShardMessage::AsmDumpStart {
                        task,
                        ranges,
                        responder,
                    } => {
                        crate::shard::start_migration_image(
                            &cross_shard_db.borrow(),
                            shard_id,
                            task,
                            &ranges,
                        );
                        let _ = responder.send(());
                    }
                    ShardMessage::AsmDumpStep {
                        task,
                        one_key,
                        responder,
                    } => {
                        let step = crate::shard::migration_image_step(
                            &cross_shard_db.borrow(),
                            task,
                            one_key,
                        );
                        let _ = responder.send(step);
                    }
                    ShardMessage::AsmDumpAbort { task } => {
                        crate::shard::abort_migration_image(task);
                    }
                    ShardMessage::AsmLoadExt {
                        records,
                        command,
                        responder,
                    } => {
                        crate::asm::load_ext_local(
                            &mut cross_shard_db.borrow_mut(),
                            cross_shard_aof_slot.get().as_deref(),
                            shard_id,
                            num_shards,
                            &records,
                            &command,
                        );
                        let _ = responder.send(());
                    }
                    ShardMessage::FlushForFullSync { responder } => {
                        let db = cross_shard_db.clone();
                        monoio::spawn(async move {
                            crate::router::flush_shard_for_full_sync(&db).await;
                            let _ = responder.send(());
                        });
                    }
                    ShardMessage::AsmTrim(job) => {
                        monoio::spawn(crate::asm::run_trim_shard(
                            cross_shard_db.clone(),
                            cross_shard_aof_slot.clone(),
                            port,
                            shard_id,
                            num_shards,
                            job,
                        ));
                    }
                    ShardMessage::AsyncLoadRdb(job) => {
                        // Loads between this shard's other work.
                        let db = cross_shard_db.clone();
                        let slot = cross_shard_aof_slot.clone();
                        monoio::spawn(async move {
                            crate::shard::run_async_load(&db, &slot, shard_id, num_shards, *job)
                                .await;
                        });
                    }
                    ShardMessage::StreamLoadRdb(job) => {
                        let db = cross_shard_db.clone();
                        let slot = cross_shard_aof_slot.clone();
                        monoio::spawn(async move {
                            crate::shard::run_stream_load(&db, &slot, shard_id, *job).await;
                        });
                    }
                    ShardMessage::RunDflyFlow(job) => {
                        let db = cross_shard_db.clone();
                        let slot = cross_shard_aof_slot.clone();
                        monoio::spawn(async move {
                            crate::replication::run_shard_dfly_flow(&db, &slot, shard_id, *job)
                                .await;
                        });
                    }
                    ShardMessage::ExecuteReplicaCmd { db, cmd, responder } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        let mut dummy_out = Vec::new();
                        let aof_ref = cross_shard_aof.as_deref();
                        crate::connection::apply_replicated_command(
                            &cmd,
                            &mut sdb,
                            &mut dummy_out,
                            aof_ref,
                        );
                        let _ = responder.send(());
                    }
                    ShardMessage::ExecuteReplicaCmds {
                        db,
                        cmds,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        let mut dummy_out = Vec::new();
                        let aof_ref = cross_shard_aof.as_deref();
                        for cmd in &cmds {
                            crate::connection::apply_replicated_command(
                                cmd,
                                &mut sdb,
                                &mut dummy_out,
                                aof_ref,
                            );
                        }
                        crate::replication::cached_hub(port)
                            .replica_batches_in_flight
                            .fetch_sub(1, Ordering::AcqRel);
                        let _ = responder.send(());
                    }
                    ShardMessage::FlushCommandStats { responder } => {
                        crate::connection::flush_local_cmd_stats();
                        let _ = responder.send(());
                    }
                    ShardMessage::ResetCommandStats { responder } => {
                        crate::connection::reset_local_cmd_stats();
                        let _ = responder.send(());
                    }
                    ShardMessage::KillRevokedSubscribers { responder } => {
                        // The ACL command ran on another shard: no client
                        // here is the one that ran it.
                        crate::connection::kill_revoked_subscribers(
                            cross_shard_port,
                            &mut cross_shard_pubsub.borrow_mut(),
                            Some((
                                cross_shard_router.shard_id,
                                &cross_shard_router.presence_table,
                            )),
                            0,
                        );
                        let _ = responder.send(());
                    }
                    ShardMessage::NotifyList {
                        db: target_db,
                        keys,
                    } => {
                        crate::connection::CURRENT_DB.set(target_db);
                        let mut db = cross_shard_db.borrow_mut();
                        db.select_db(target_db);
                        let hub_arc = crate::block::get_block_hub_for_port(db.port);
                        let mut hub = hub_arc.lock();
                        for k in keys {
                            hub.notify_stream(&mut db, &k);
                            hub.notify_list(&mut db.table, &k);
                            hub.notify_zset(&mut db.table, &k);
                        }
                    }
                    ShardMessage::TierSpill { key, responder } => {
                        let r = cross_shard_router.clone();
                        monoio::spawn(async move {
                            let ok = r.spill_local(&key).await;
                            let _ = responder.send(ok);
                        });
                    }
                    ShardMessage::TierLoad { key, responder } => {
                        let r = cross_shard_router.clone();
                        monoio::spawn(async move {
                            let ok = r.load_local(&key).await;
                            let _ = responder.send(ok);
                        });
                    }
                    ShardMessage::TierSpillAll { responder } => {
                        let r = cross_shard_router.clone();
                        monoio::spawn(async move {
                            let count = r.spill_all().await;
                            let _ = responder.send(count);
                        });
                    }
                    ShardMessage::TierCool { key, responder } => {
                        let r = cross_shard_router.clone();
                        monoio::spawn(async move {
                            let ok = r.cool_local(&key).await;
                            let _ = responder.send(ok);
                        });
                    }
                    ShardMessage::TierDecommit { key, responder } => {
                        let count = cross_shard_router.decommit_local(key.as_deref());
                        let _ = responder.send(count);
                    }
                    ShardMessage::TierAutoSpill { responder } => {
                        let r = cross_shard_router.clone();
                        monoio::spawn(async move {
                            r.check_auto_tier_local().await;
                            let used = r.local_db.borrow().total_used_memory();
                            let _ = responder.send(used);
                        });
                    }
                    ShardMessage::MemoryBreakdown { responder } => {
                        let _ = responder.send(cross_shard_db.borrow().memory_breakdown());
                    }
                    ShardMessage::GetUsedMemory { responder } => {
                        // Also republishes this shard's allocator count.
                        cross_shard_router.publish_memory_state();
                        let used = crate::router::shard_size_for_eviction(
                            &cross_shard_router.tier_stats,
                            &cross_shard_db.borrow(),
                        );
                        let _ = responder.send(used);
                    }
                    ShardMessage::EvictUntilUnder {
                        policy,
                        floor,
                        client_id,
                        responder,
                    } => {
                        // Invalidations owed to the requesting client ride
                        // back in the reply, ahead of its command response.
                        let ((), track) = crate::connection::with_evict_capture(client_id, || {
                            cross_shard_router.evict_local_until_under(&policy, floor);
                        });
                        let used = crate::router::shard_size_for_eviction(
                            &cross_shard_router.tier_stats,
                            &cross_shard_db.borrow(),
                        );
                        let _ = responder.send((used, track));
                    }
                    ShardMessage::TryEvictOneKey { policy, responder } => {
                        let freed = cross_shard_db
                            .borrow_mut()
                            .try_evict_one_key(&policy, cross_shard_router.aof().as_deref());
                        let _ = responder.send(freed);
                    }
                    ShardMessage::StreamColdRead { key, responder } => {
                        let r = cross_shard_router.clone();
                        monoio::spawn(async move {
                            let val = r.stream_cold_read_local(&key).await;
                            let _ = responder.send(val);
                        });
                    }
                    ShardMessage::TierGc { responder } => {
                        let reclaimed = cross_shard_router.gc_local();
                        let _ = responder.send(reclaimed);
                    }
                    ShardMessage::FlushSlots { ranges, responder } => {
                        let count = cross_shard_db.borrow_mut().flush_slots(&ranges);
                        let _ = responder.send(count);
                    }
                    ShardMessage::Stick { keys, responder } => {
                        let mut db = cross_shard_db.borrow_mut();
                        let mut count = 0;
                        for k in keys {
                            if db.stick(k) {
                                count += 1;
                            }
                        }
                        let _ = responder.send(count);
                    }
                    ShardMessage::Unstick { keys, responder } => {
                        let mut db = cross_shard_db.borrow_mut();
                        let mut count = 0;
                        for k in &keys {
                            if db.unstick(k) {
                                count += 1;
                            }
                        }
                        let _ = responder.send(count);
                    }
                    ShardMessage::IsSticky { key, responder } => {
                        let sticky = cross_shard_db.borrow().is_sticky(&key);
                        let _ = responder.send(sticky);
                    }
                    ShardMessage::Delex {
                        db,
                        key,
                        condition,
                        responder,
                    } => {
                        crate::connection::CURRENT_DB.set(db);
                        let mut sdb = cross_shard_db.borrow_mut();
                        sdb.select_db(db);
                        crate::shard::before_write(&sdb, &key);
                        let should_del = match condition {
                            None => true,
                            Some(cond) => {
                                let (op, expected) = &*cond;
                                if let Some(val) = sdb.get(&key) {
                                    match op.to_uppercase().as_str() {
                                        "IFEQ" => val == expected,
                                        "IFNE" => val != expected,
                                        "IFGT" => val > expected,
                                        "IFLT" => val < expected,
                                        _ => false,
                                    }
                                } else {
                                    false
                                }
                            }
                        };
                        if should_del {
                            let deleted = sdb.del(&key);
                            let _ = responder.send(deleted);
                        } else {
                            let _ = responder.send(false);
                        }
                    }
                }
                burst += 1;
                if burst >= 64 {
                    // recv_async is Ready while messages are queued, so
                    // without a yield a steady stream from other shards
                    // would keep this task running and starve the local
                    // connections on this thread.
                    crate::replication::end_stream_batch();
                    aof_write_after_mailbox(&cross_shard_aof, base_port);
                    crate::mailbox::yield_now().await;
                    break;
                }
                match rx.try_recv() {
                    Ok(next) => msg = next,
                    Err(_) => {
                        crate::replication::end_stream_batch();
                        aof_write_after_mailbox(&cross_shard_aof, base_port);
                        break;
                    }
                }
            }
        }
    });
}
