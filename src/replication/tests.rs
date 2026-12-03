use super::*;

#[test]
fn test_shutdown_in_milliseconds_counts_down_to_the_deadline() {
    assert_eq!(shutdown_in_milliseconds(), 0);
    SHUTDOWN_DEADLINE_MS.store(unix_ms() + 5000, Ordering::Relaxed);
    let left = shutdown_in_milliseconds();
    assert!((1..=5000).contains(&left), "{left}");
    SHUTDOWN_DEADLINE_MS.store(unix_ms().saturating_sub(10), Ordering::Relaxed);
    assert_eq!(
        shutdown_in_milliseconds(),
        1,
        "past the deadline but still waiting"
    );
    SHUTDOWN_DEADLINE_MS.store(0, Ordering::Relaxed);
}

/// Without replicas a master doesn't wait (nor pause writes).
#[monoio::test(timer_enabled = true)]
async fn test_shutdown_without_replicas_does_not_wait() {
    let start = std::time::Instant::now();
    wait_replicas_before_shutdown(64521, 1).await;
    assert!(start.elapsed() < std::time::Duration::from_millis(500));
    assert!(crate::connection::is_client_paused().is_none());
}
use bytes::BytesMut;

#[monoio::test(timer_enabled = true)]
async fn test_supervisor_restarts_a_panicked_worker_until_it_returns() {
    let runs = std::cell::Cell::new(0);
    let mut panics = Vec::new();
    supervise_replica_worker(
        || {
            runs.set(runs.get() + 1);
            let run = runs.get();
            async move {
                if run == 1 {
                    panic!("boom");
                }
            }
        },
        |msg| {
            panics.push(msg.to_string());
            true
        },
        std::time::Duration::from_millis(1),
    )
    .await;
    assert_eq!(runs.get(), 2);
    assert_eq!(panics, ["boom"]);
}

#[monoio::test(timer_enabled = true)]
async fn test_supervisor_stops_when_told_not_to_restart() {
    let runs = std::cell::Cell::new(0);
    supervise_replica_worker(
        || {
            runs.set(runs.get() + 1);
            async { panic!("{}", String::from("owned boom")) }
        },
        |msg| {
            assert_eq!(msg, "owned boom");
            false
        },
        std::time::Duration::from_millis(1),
    )
    .await;
    assert_eq!(runs.get(), 1);
}

#[test]
fn test_wait_asks_replicas_for_an_ack() {
    let port = 65_004;
    let hub = get_replication_hub(port);
    let (tx, rx) = flume::unbounded();
    let rep = hub.register_replica(77, tx);
    hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let waiter = monoio::spawn(wait_replicas(port, 1, 5000));
        // WAIT must request an ack rather than sit out the replica's
        // once-a-second report.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let mut stream = Vec::new();
        while !stream.windows(6).any(|w| w == b"GETACK") {
            assert!(std::time::Instant::now() < deadline, "no GETACK sent");
            while let Ok(chunk) = rx.try_recv() {
                stream.extend_from_slice(&chunk);
            }
            stream.extend_from_slice(&rep.take_pending());
            monoio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        // The replica acks everything up to the GETACK: WAIT returns.
        let t = std::time::Instant::now();
        rep.ack_offset.store(
            hub.master_repl_offset.load(Ordering::SeqCst),
            Ordering::SeqCst,
        );
        assert_eq!(waiter.await, 1);
        assert!(t.elapsed() < std::time::Duration::from_millis(500));
    });
    hub.unregister_replica(rep.id);
}

#[test]
fn test_backlog_append_and_diff() {
    let mut backlog = ReplicationBacklog::new(20);
    assert_eq!(backlog.first_byte_offset, 1);
    assert!(backlog.can_partial_sync(1, 0));
    assert!(!backlog.can_partial_sync(2, 0));
    assert_eq!(backlog.get_diff(1, 0), Some(Vec::new()));

    // Append 10 bytes: "0123456789"
    backlog.append(b"0123456789", 10);
    assert_eq!(backlog.len(), 10);
    assert_eq!(backlog.first_byte_offset, 1);
    assert!(backlog.can_partial_sync(1, 10));
    assert!(backlog.can_partial_sync(6, 10));
    assert!(backlog.can_partial_sync(11, 10));
    assert!(!backlog.can_partial_sync(12, 10));

    // Diff from offset 1 (target 1, index 0): all 10 bytes
    assert_eq!(backlog.get_diff(1, 10), Some(b"0123456789".to_vec()));
    // Diff from offset 6 (target 6, index 5): "56789"
    assert_eq!(backlog.get_diff(6, 10), Some(b"56789".to_vec()));
    // Diff from offset 11 (target 11, up-to-date): empty
    assert_eq!(backlog.get_diff(11, 10), Some(Vec::new()));

    // Overflow backlog (max_size is 20, append 15 bytes -> total 25 bytes, drain 5)
    backlog.append(b"abcdefghijklmno", 25);
    assert_eq!(backlog.len(), 20);
    // first_byte_offset = 25 - 20 + 1 = 6
    assert_eq!(backlog.first_byte_offset, 6);
    // target < 6 cannot partial sync
    assert!(!backlog.can_partial_sync(5, 25));
    assert_eq!(backlog.get_diff(5, 25), None);
    // target 6 can partial sync (index 0)
    assert!(backlog.can_partial_sync(6, 25));
    assert_eq!(backlog.get_diff(6, 25).unwrap().len(), 20);
}

#[test]
fn test_try_partial_resync() {
    let hub = ReplicationHub::new(19999);
    let (tx, _rx) = flume::unbounded();

    // Initially offset is 0, empty backlog
    let replid = hub.replid();

    // Unknown replid fails
    assert!(
        hub.try_partial_resync(1, tx.clone(), "unknown_replid", 0)
            .is_none()
    );

    // Negative offset fails
    assert!(hub.try_partial_resync(1, tx.clone(), &replid, -1).is_none());

    // Offset 0 succeeds with empty diff
    let res = hub.try_partial_resync(1, tx.clone(), &replid, 1);
    assert!(res.is_some());
    let (out_id, diff, rep) = res.unwrap();
    assert_eq!(out_id, replid);
    assert!(diff.is_empty());
    assert_eq!(rep.id, 1);
    hub.unregister_replica(1);

    // Propagate mutation
    hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n");
    let current_offset = hub.master_repl_offset.load(Ordering::SeqCst);
    assert!(current_offset > 0);

    // Can partial resync from offset 0 (wants diff from byte 1)
    let res2 = hub.try_partial_resync(2, tx.clone(), &replid, 1);
    assert!(res2.is_some());
    let (_, diff2, _) = res2.unwrap();
    assert_eq!(diff2, b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n");
    hub.unregister_replica(2);

    // Replay from current offset (up to date)
    let res3 = hub.try_partial_resync(3, tx.clone(), &replid, current_offset as i64 + 1);
    assert!(res3.is_some());
    let (_, diff3, _) = res3.unwrap();
    assert!(diff3.is_empty());
    hub.unregister_replica(3);

    // Offset beyond master fails
    assert!(
        hub.try_partial_resync(4, tx.clone(), &replid, (current_offset + 11) as i64)
            .is_none()
    );
}

#[test]
fn test_backlog_resize_keeps_newest_bytes() {
    let mut backlog = ReplicationBacklog::new(8);
    backlog.append(b"abcdef", 6);
    backlog.append(b"ghij", 10); // wraps: holds "cdefghij", first byte 3
    assert_eq!(backlog.first_byte_offset, 3);

    backlog.resize(4);
    assert_eq!(backlog.len(), 4);
    assert_eq!(backlog.first_byte_offset, 7);
    assert_eq!(backlog.get_diff(7, 10), Some(b"ghij".to_vec()));
    assert_eq!(backlog.get_diff(6, 10), None);
    backlog.append(b"kl", 12);
    assert_eq!(backlog.get_diff(9, 12), Some(b"ijkl".to_vec()));

    backlog.resize(16);
    assert_eq!(backlog.first_byte_offset, 9);
    assert_eq!(backlog.get_diff(9, 12), Some(b"ijkl".to_vec()));
    backlog.append(b"mnop", 16);
    assert_eq!(backlog.get_diff(9, 16), Some(b"ijklmnop".to_vec()));
}

#[test]
fn test_full_sync_cut_skips_buffers_then_streams() {
    let hub = ReplicationHub::new(19997);
    hub.propagate_shard(0, b"old");
    let (tx, rx) = flume::unbounded();
    let rep = hub.register_full_sync_replica(7, tx, 2).unwrap();

    // Neither shard has serialized yet: the snapshot will contain it.
    hub.propagate_shard(1, b"in-snap");
    assert!(rx.try_recv().is_err());

    // Shard 0 serialized: its later changes are not in the snapshot.
    hub.arm_full_sync(7, 0);
    hub.propagate_shard(0, b"after0");
    hub.propagate_shard(1, b"in-snap2");
    assert!(rx.try_recv().is_err());
    hub.arm_full_sync(7, 1);
    hub.propagate_shard(1, b"after1");
    assert!(rx.try_recv().is_err());
    assert!(rep.take_pending().is_empty());

    let offset = hub.master_repl_offset.load(Ordering::SeqCst);
    let (_, start, pre) = hub.finish_full_sync(7);
    assert_eq!(pre, b"after0after1");
    assert_eq!(start, offset - pre.len() as u64);

    hub.propagate_shard(1, b"live");
    assert!(rx.try_recv().is_ok());
    assert_eq!(rep.take_pending(), b"live");

    // The replica's stream diverges from the backlog in [start, offset),
    // so a partial resync from inside it must be refused.
    let replid = hub.replid();
    let (tx2, _rx2) = flume::unbounded();
    assert!(!hub.can_partial_resync(&replid, start as i64 + 1));
    assert!(
        hub.try_partial_resync(8, tx2.clone(), &replid, (start + 2) as i64)
            .is_none()
    );
    let now = hub.master_repl_offset.load(Ordering::SeqCst);
    assert!(
        hub.try_partial_resync(8, tx2, &replid, now as i64 + 1)
            .is_some()
    );
}

#[test]
fn test_commands_wait_out_a_short_load_but_not_a_long_one() {
    let port = 19992;
    let hub = get_replication_hub(port);
    let rt = || {
        monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
            .enable_all()
            .build()
            .unwrap()
    };
    // Not loading: no wait.
    assert!(rt().block_on(wait_out_short_load(port)));
    // A load that ends within the wait: the command runs.
    std::thread::scope(|scope| {
        let guard = LoadingGuard::new(&hub);
        assert!(is_loading(port));
        scope.spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(20));
            drop(guard);
        });
        assert!(rt().block_on(wait_out_short_load(port)));
    });
    // One that outlasts it: -LOADING, after about SHORT_LOAD_WAIT.
    let guard = LoadingGuard::new(&hub);
    let start = std::time::Instant::now();
    assert!(!rt().block_on(wait_out_short_load(port)));
    assert!(start.elapsed() >= SHORT_LOAD_WAIT);
    drop(guard);
    assert!(!is_loading(port));
}

#[test]
fn test_replica_congestion_holds_writes_back_until_it_drains() {
    // The threshold is process-wide: restored (to off) however this ends.
    struct Off;
    impl Drop for Off {
        fn drop(&mut self) {
            REPL_BACKPRESSURE_THRESHOLD.store(0, Ordering::Relaxed);
            REPL_BACKPRESSURE_MAX_DELAY_MS.store(100, Ordering::Relaxed);
        }
    }
    let _off = Off;
    let hub = ReplicationHub::new(19993);
    let replid = hub.replid();
    let (tx, _rx) = flume::unbounded();
    let (_, _, rep) = hub.try_partial_resync(1, tx, &replid, 1).unwrap();
    let congested = || rep.congested.load(Ordering::Relaxed);

    // Off (threshold 0): never congested.
    rep.note_congestion(1 << 30);
    assert!(!congested());

    REPL_BACKPRESSURE_THRESHOLD.store(1000, Ordering::Relaxed);
    rep.note_congestion(999);
    assert!(!congested());
    rep.note_congestion(1000);
    assert!(congested());
    assert!(backpressure_active());
    // Stays congested until it drains to half the threshold.
    rep.note_congestion(600);
    assert!(congested());
    rep.note_congestion(500);
    assert!(!congested());

    // A congested replica that overflowed its output limit (and so is
    // dropped) no longer holds writes back.
    rep.note_congestion(5000);
    assert!(congested());
    rep.overflowed.store(true, Ordering::Relaxed);
    rep.note_congestion(5000);
    assert!(!congested());
    rep.overflowed.store(false, Ordering::Relaxed);

    // A replica whose link ended holds writes back no more.
    rep.detach_fd();
    assert!(!congested());
    rep.note_congestion(500);

    // A write waits at most repl-backpressure-max-delay.
    rep.note_congestion(5000);
    REPL_BACKPRESSURE_MAX_DELAY_MS.store(30, Ordering::Relaxed);
    let start = std::time::Instant::now();
    let waited = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap()
        .block_on(backpressure_delay());
    assert!(waited);
    let took = start.elapsed();
    assert!(took >= std::time::Duration::from_millis(30), "{took:?}");
    assert!(took < std::time::Duration::from_secs(2), "{took:?}");
    // Turning it off releases writers even while still congested.
    REPL_BACKPRESSURE_THRESHOLD.store(0, Ordering::Relaxed);
    assert!(!backpressure_active());
}

#[test]
fn test_replica_output_limit_hard_and_soft() {
    use crate::connection::BufferLimit;
    let hub = ReplicationHub::new(19995);
    let replid = hub.replid();
    let (tx, _rx) = flume::unbounded();
    let (_, _, rep) = hub.try_partial_resync(1, tx, &replid, 1).unwrap();
    let limit = BufferLimit::new(1000, 500, 1);
    assert!(!rep.over_limit(499, limit));
    // Above the soft limit: allowed for soft_seconds, then not.
    assert!(!rep.over_limit(600, limit));
    assert!(!rep.over_limit(700, limit));
    std::thread::sleep(std::time::Duration::from_millis(1050));
    assert!(rep.over_limit(700, limit));
    assert!(rep.is_overflowed());

    let (tx, _rx) = flume::unbounded();
    let (_, _, rep) = hub.try_partial_resync(2, tx, &replid, 1).unwrap();
    // Dropping below the soft limit restarts the soft timer.
    assert!(!rep.over_limit(600, limit));
    assert!(!rep.over_limit(100, limit));
    assert_eq!(rep.soft_since_ms.load(Ordering::Relaxed), 0);
    assert!(rep.over_limit(1000, limit));
    // 0 disables a limit.
    let (tx, _rx) = flume::unbounded();
    let (_, _, rep) = hub.try_partial_resync(3, tx, &replid, 1).unwrap();
    assert!(!rep.over_limit(usize::MAX / 2, BufferLimit::new(0, 0, 0)));
    // soft_seconds 0: over the soft limit at all is too much.
    assert!(rep.over_limit(600, BufferLimit::new(0, 500, 0)));
}

#[test]
fn test_replica_over_output_limit_stops_buffering() {
    let hub = ReplicationHub::new(19994);
    let replid = hub.replid();
    let (tx, rx) = flume::unbounded();
    let (_, _, rep) = hub.try_partial_resync(1, tx, &replid, 1).unwrap();
    TEST_REPLICA_LIMIT.with(|l| l.set(Some(crate::connection::BufferLimit::new(4 << 20, 0, 0))));
    // The writer is stuck, so the stream piles up past the hard limit.
    let chunk = vec![b'x'; 1 << 20];
    for _ in 0..5 {
        hub.propagate(&chunk);
    }
    assert!(rep.is_overflowed());
    assert!(rep.pending.lock().capacity() < (1 << 20));
    // The writer was woken to drop the link.
    assert!(rx.try_iter().count() >= 2);
    hub.propagate(b"more");
    assert!(rep.take_pending().is_empty());
    assert!(rx.try_recv().is_err());
}

#[test]
fn test_sockets_never_send_zero_copy() {
    // With monoio's "zero-copy" feature, sends of 10 MB or more used
    // MSG_ZEROCOPY: the kernel kept reading the buffer after the send
    // returned, and rudis reuses it at once, so full-sync images reached
    // replicas with bytes overwritten by later writes. Sockets must not
    // be set up for zero-copy sends.
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = monoio::net::TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        for s in [&client, &server] {
            let fd = std::os::unix::io::AsRawFd::as_raw_fd(s);
            let mut v: libc::c_int = -1;
            let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
            // SAFETY: getsockopt writes at most `len` bytes into `v`, a
            // live local of that size; `fd` is an open socket.
            let r = unsafe {
                libc::getsockopt(
                    fd,
                    libc::SOL_SOCKET,
                    libc::SO_ZEROCOPY,
                    &mut v as *mut _ as *mut libc::c_void,
                    &mut len,
                )
            };
            assert_eq!(r, 0);
            assert_eq!(
                v, 0,
                "SO_ZEROCOPY is on: monoio's zero-copy feature is enabled"
            );
        }
    });
}

#[test]
fn test_migration_snapshot_is_left_out_of_the_output_limit() {
    let hub = ReplicationHub::new(19972);
    let replid = hub.replid();
    let (tx, _rx) = flume::unbounded();
    let (_, _, rep) = hub.try_partial_resync(1, tx, &replid, 1).unwrap();
    TEST_REPLICA_LIMIT.with(|l| l.set(Some(crate::connection::BufferLimit::new(4 << 20, 0, 0))));
    // A snapshot twice the limit, queued and then being written.
    rep.send_bytes_unlimited(&vec![b's'; 8 << 20]);
    let chunk = vec![b'x'; 1 << 20];
    rep.send_bytes(&chunk);
    assert!(!rep.is_overflowed());
    let taken = rep.take_pending();
    assert_eq!(taken.len(), (8 << 20) + (1 << 20));
    // Writes queued while the snapshot is in flight still count, and
    // only they do: 1 MB in flight with it, 2 MB queued.
    for _ in 0..2 {
        rep.send_bytes(&chunk);
    }
    assert!(!rep.is_overflowed());
    rep.finish_write();
    // 3 MB queued, then 4 MB: the limit.
    rep.send_bytes(&chunk);
    assert!(!rep.is_overflowed());
    rep.send_bytes(&chunk);
    assert!(rep.is_overflowed());
}

#[test]
fn test_full_sync_buffer_counts_against_output_limit() {
    let hub = ReplicationHub::new(19993);
    let (tx, rx) = flume::unbounded();
    let rep = hub.register_full_sync_replica(9, tx, 1).unwrap();
    hub.arm_full_sync(9, 0);
    TEST_REPLICA_LIMIT.with(|l| l.set(Some(crate::connection::BufferLimit::new(4 << 20, 0, 0))));
    let chunk = vec![b'x'; 1 << 20];
    for _ in 0..5 {
        hub.propagate_shard(0, &chunk);
    }
    assert!(rep.is_overflowed());
    assert!(rx.try_recv().is_ok());
    let (_, _, pre) = hub.finish_full_sync(9);
    assert!(pre.is_empty());
}

#[test]
fn test_partial_resync_registers_before_next_change() {
    let hub = ReplicationHub::new(19996);
    hub.propagate(b"a");
    let replid = hub.replid();
    let (tx, rx) = flume::unbounded();
    let (_, diff, rep) = hub.try_partial_resync(1, tx, &replid, 1).unwrap();
    assert_eq!(diff, b"a");
    hub.propagate(b"b");
    hub.propagate(b"c");
    // One wakeup for both changes, which arrive in order in one batch.
    assert!(rx.try_recv().is_ok());
    assert!(rx.try_recv().is_err());
    assert_eq!(rep.take_pending(), b"bc");
    hub.propagate(b"d");
    assert!(rx.try_recv().is_ok());
    assert_eq!(rep.take_pending(), b"d");
}

#[test]
fn test_replication_atomic_bypass_and_lock_elimination() {
    let hub = ReplicationHub::new(19998);
    assert!(hub.is_master());
    assert!(!hub.is_slave());
    assert!(!hub.has_replicas.load(Ordering::Relaxed));
    assert!(hub.backlog_active.load(Ordering::Relaxed));

    // When backlog is active, propagate records mutation and increments offset
    hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
    assert!(hub.master_repl_offset.load(Ordering::Relaxed) > 0);

    // Register replica attaches connected replica
    let (tx, _rx) = flume::unbounded();
    let rep = hub.register_replica(10, tx);
    assert!(hub.has_replicas.load(Ordering::Relaxed));
    assert!(hub.backlog_active.load(Ordering::Relaxed));
    assert!(HAS_ACTIVE_REPLICATION.load(Ordering::Relaxed));

    // Now propagate mutates backlog and increments offset
    hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
    assert!(hub.master_repl_offset.load(Ordering::Relaxed) > 0);

    hub.unregister_replica(rep.id);
    assert!(!hub.has_replicas.load(Ordering::Relaxed));

    // Make master clears is_slave
    hub.is_slave_atomic.store(true, Ordering::Release);
    assert!(hub.is_slave());
    hub.make_master();
    assert!(hub.is_master());
    assert!(!hub.is_slave());
}

/// `hide_expired_keys` follows the shard's server as it is now: hidden
/// on a read-only replica, not from the moment it is promoted (the
/// first write after `REPLICAOF NO ONE` must delete what it finds), and
/// never on a thread that isn't a shard.
#[test]
fn test_hide_expired_keys_follows_the_role_at_once() {
    std::thread::spawn(|| {
        assert!(!hide_expired_keys(), "not a shard thread");
        let port = 19993;
        let hub = get_replication_hub(port);
        set_shard_log_context(port, 0, crate::aof::AofSlot::default());
        assert!(!hide_expired_keys(), "a master");
        HAS_SLAVE_INSTANCE.store(true, Ordering::Release);
        hub.is_slave_atomic.store(true, Ordering::Release);
        // replica-read-only is yes by default.
        assert!(hide_expired_keys(), "a read-only replica");
        hub.make_master();
        assert!(!hide_expired_keys(), "promoted");
    })
    .join()
    .unwrap();
}

#[test]
fn test_loading_flag_covers_only_its_server_and_clears_on_drop() {
    let hub = get_replication_hub(19991);
    assert!(!is_loading(19991));
    {
        let _loading = LoadingGuard::new(&hub);
        assert!(is_loading(19991));
        assert!(!is_loading(19990));
    }
    assert!(!is_loading(19991));
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _loading = LoadingGuard::new(&hub);
        panic!("load failed");
    }));
    assert!(panicked.is_err());
    assert!(!is_loading(19991));
}

#[test]
fn test_replica_ack_beyond_master_offset_is_ignored() {
    let hub = ReplicationHub::new(19992);
    let (tx, _rx) = flume::unbounded();
    let rep = hub.register_replica(11, tx);
    hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
    let offset = hub.master_repl_offset.load(Ordering::SeqCst);
    // Registration starts the clock; zero it to see that bad acks
    // do not touch it.
    rep.last_ack_time.store(0, Ordering::SeqCst);

    hub.update_replica_ack(rep.id, offset + 1, None);
    hub.update_replica_ack(rep.id, u64::MAX, None);
    assert_eq!(rep.ack_offset.load(Ordering::SeqCst), 0);
    assert_eq!(rep.last_ack_time.load(Ordering::SeqCst), 0);

    hub.update_replica_ack(rep.id, offset, None);
    assert_eq!(rep.ack_offset.load(Ordering::SeqCst), offset);
    hub.unregister_replica(rep.id);
}

#[test]
fn test_failover_state_names_and_abort_without_one() {
    let hub = ReplicationHub::new(19985);
    assert_eq!(hub.failover_state_name(), "no-failover");
    assert!(!hub.abort_failover("test"), "nothing to abort");
    hub.failover.lock().phase = FailoverPhase::WaitForSync;
    assert_eq!(hub.failover_state_name(), "waiting-for-sync");
    assert!(
        hub.format_info_replication()
            .contains("master_failover_state:waiting-for-sync")
    );
    hub.failover.lock().phase = FailoverPhase::InProgress;
    assert_eq!(hub.failover_state_name(), "failover-in-progress");
    hub.failover.lock().phase = FailoverPhase::WaitForSync;
    assert!(hub.abort_failover("test"));
    assert_eq!(hub.failover_phase(), FailoverPhase::None);
}

#[test]
fn test_role_names_link_phases_like_redis() {
    assert_eq!(link_state_name(true, LINK_SYNC), "connected");
    assert_eq!(link_state_name(false, LINK_CONNECTING), "connecting");
    assert_eq!(link_state_name(false, LINK_HANDSHAKE), "handshake");
    assert_eq!(link_state_name(false, LINK_SYNC), "sync");
}

/// `repl-timeout` on the master: an online replica silent for longer
/// is dropped; one that never acked (old SYNC) is not.
#[test]
fn test_master_drops_replicas_silent_past_repl_timeout() {
    let hub = ReplicationHub::new(19984);
    let (tx, _rx) = flume::unbounded();
    let silent = hub.register_replica(41, tx.clone());
    let fresh = hub.register_replica(42, tx.clone());
    let never_acked = hub.register_replica(43, tx);
    hub.update_replica_ack(silent.id, 0, None);
    hub.update_replica_ack(fresh.id, 0, None);
    silent
        .last_ack_time
        .store(unix_secs() - 61, Ordering::SeqCst);
    never_acked
        .last_ack_time
        .store(unix_secs() - 61, Ordering::SeqCst);
    hub.drop_timed_out_replicas(60);
    assert!(silent.is_disconnected());
    assert!(!fresh.is_disconnected());
    assert!(!never_acked.is_disconnected());
    for id in [41, 42, 43] {
        hub.unregister_replica(id);
    }
}

/// A replica's read from a master that went silent gives up after the
/// timeout instead of waiting forever.
#[monoio::test(timer_enabled = true)]
async fn test_read_from_a_silent_master_times_out() {
    let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let accept = monoio::spawn(async move { listener.accept().await.unwrap() });
    let mut stream = monoio::net::TcpStream::connect(addr).await.unwrap();
    let (mut peer, _) = accept.await;
    let mut buf = vec![0u8; 64];
    let t = std::time::Instant::now();
    let res = read_within(&mut stream, &mut buf, std::time::Duration::from_millis(100)).await;
    assert!(is_timeout(&res), "{res:?}");
    assert!(t.elapsed() >= std::time::Duration::from_millis(100));
    // Data within the timeout is read as usual.
    use monoio::io::AsyncWriteRentExt;
    peer.write_all(b"+PONG\r\n").await.0.unwrap();
    let mut buf = vec![0u8; 64];
    let n = read_within(&mut stream, &mut buf, std::time::Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(&buf[..n], b"+PONG\r\n");
}

/// WAITAOF counts a replica only by its FACK (the offset it fsynced to
/// its AOF), and not at all if its acks carry none (no AOF).
#[test]
fn test_waitaof_counts_replicas_by_fack() {
    let hub = ReplicationHub::new(19981);
    let (tx, _rx) = flume::unbounded();
    let with_aof = hub.register_replica(21, tx.clone());
    let without = hub.register_replica(22, tx);
    hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
    let off = hub.master_repl_offset.load(Ordering::SeqCst);
    hub.update_replica_ack(with_aof.id, off, Some(off - 1));
    hub.update_replica_ack(without.id, off, None);
    assert_eq!(hub.count_acks(off, false), 2);
    assert_eq!(hub.count_acks(off, true), 0, "not fsynced up to off yet");
    assert_eq!(hub.count_acks(off - 1, true), 1);
    hub.update_replica_ack(with_aof.id, off, Some(off));
    assert_eq!(hub.count_acks(off, true), 1);
    // A FACK beyond the acked offset is capped at it.
    hub.update_replica_ack(with_aof.id, off - 1, Some(off));
    assert_eq!(hub.count_acks(off, true), 0);
    hub.unregister_replica(with_aof.id);
    hub.unregister_replica(without.id);
}

#[test]
fn test_replconf_ack_carries_fack_only_with_aof() {
    assert_eq!(
        replconf_ack(12, None),
        "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$2\r\n12\r\n"
    );
    assert_eq!(
        replconf_ack(12, Some(7)),
        "*5\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$2\r\n12\r\n$4\r\nFACK\r\n$1\r\n7\r\n"
    );
}

/// The local target is met once every shard fsynced what it had
/// appended when WAITAOF ran; later appends do not matter.
#[test]
fn test_local_aof_target_waits_for_every_shard() {
    let port = 19982;
    let p = crate::aof::aof_progress_all(port, 2);
    p[0].appended.store(10, Ordering::SeqCst);
    p[1].appended.store(4, Ordering::SeqCst);
    let t = LocalAofTarget::now(port, 2);
    assert!(!t.fsynced());
    p[0].fsynced.store(10, Ordering::SeqCst);
    assert!(!t.fsynced(), "shard 1 not fsynced");
    p[1].appended.store(9, Ordering::SeqCst);
    p[1].fsynced.store(4, Ordering::SeqCst);
    assert!(t.fsynced());
}

/// CLIENT UNBLOCK ends a WAIT: TIMEOUT with what it has, ERROR with
/// an error; a client not waiting isn't unblocked.
#[monoio::test(timer_enabled = true)]
async fn test_client_unblock_ends_a_wait() {
    let port = 19988;
    assert!(!unblock_waiter(9001, false));
    let waiter = monoio::spawn(wait_replicas_for(9001, port, 1, 0));
    monoio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(unblock_waiter(9001, false));
    assert_eq!(waiter.await, Ok(0));
    let waiter = monoio::spawn(wait_replicas_for(9001, port, 1, 0));
    monoio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(unblock_waiter(9001, true));
    assert_eq!(waiter.await, Err(WaitError::Unblocked));
    assert!(!unblock_waiter(9001, true), "still registered");
}

/// A master turning into a replica ends its WAIT / WAITAOF waits with
/// an error, as Redis does: writes there will never reach replicas.
#[monoio::test(timer_enabled = true)]
async fn test_demotion_ends_waits() {
    let port = 19979;
    let hub = get_replication_hub(port);
    let waiter = monoio::spawn(wait_replicas_for(9002, port, 1, 0));
    let aof_waiter = monoio::spawn(wait_aof(9003, port, None, 0, 1, 0, || true));
    monoio::time::sleep(std::time::Duration::from_millis(50)).await;
    hub.is_slave_atomic.store(true, Ordering::Release);
    assert_eq!(waiter.await, Err(WaitError::Demoted));
    assert_eq!(aof_waiter.await, Err(WaitError::Demoted));
    hub.make_master();
}

/// WAIT with no timeout (0) blocks until enough replicas ack, counted
/// as a blocked client meanwhile.
#[monoio::test(timer_enabled = true)]
async fn test_wait_without_timeout_blocks_until_acked() {
    let port = 19983;
    let hub = get_replication_hub(port);
    let (tx, _rx) = flume::unbounded();
    let rep = hub.register_replica(31, tx);
    hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
    let off = hub.master_repl_offset.load(Ordering::SeqCst);
    let done = std::rc::Rc::new(std::cell::Cell::new(false));
    let d = done.clone();
    let waiter = monoio::spawn(async move {
        let n = wait_replicas(port, 1, 0).await;
        d.set(true);
        n
    });
    monoio::time::sleep(std::time::Duration::from_millis(150)).await;
    // Still blocked (WAIT_BLOCKED_CLIENTS is shared with concurrent
    // tests, so it can only be checked to be non-zero).
    assert!(!done.get(), "WAIT 0 returned without an ack");
    assert!(WAIT_BLOCKED_CLIENTS.load(Ordering::SeqCst) > 0);
    hub.update_replica_ack(rep.id, off, None);
    assert_eq!(waiter.await, 1);
    hub.unregister_replica(rep.id);
}

#[test]
fn test_good_replicas_counts_recent_online_acks() {
    let hub = ReplicationHub::new(19993);
    let (tx, _rx) = flume::unbounded();
    let fresh = hub.register_replica(21, tx.clone());
    let stale = hub.register_replica(22, tx.clone());
    let syncing = hub.register_full_sync_replica(23, tx, 2).unwrap();
    assert!(fresh.is_online() && !syncing.is_online());
    assert_eq!(hub.good_replicas(10), 2);
    stale
        .last_ack_time
        .store(unix_secs() - 11, Ordering::SeqCst);
    assert_eq!(hub.good_replicas(10), 1);
    assert_eq!(hub.good_replicas(20), 2);
    let _ = hub.finish_full_sync(23);
    assert!(syncing.is_online());
    assert_eq!(hub.good_replicas(10), 2);
    for id in [21, 22, 23] {
        hub.unregister_replica(id);
    }
    assert_eq!(hub.good_replicas(10), 0);
}

#[test]
fn test_replica_address_reported_before_psync_shows_in_info_and_role() {
    let hub = ReplicationHub::new(19994);
    // REPLCONF listening-port arrives before PSYNC registers it.
    hub.set_replica_port(31, 6380);
    hub.note_replica_ip(31, "10.1.2.3".parse().unwrap());
    let (tx, _rx) = flume::unbounded();
    let rep = hub.register_replica(31, tx);
    assert_eq!(rep.listening_port.load(Ordering::SeqCst), 6380);
    assert!(hub.pending_peers.lock().is_empty());
    let info = hub.format_info_replication();
    assert!(
        info.contains(
            "connected_slaves:1\r\nslave0:ip=10.1.2.3,port=6380,state=online,offset=0,lag=0\r\n"
        ),
        "{info}"
    );
    let role = hub.format_role_resp();
    assert!(
        role.windows(b"$8\r\n10.1.2.3\r\n$4\r\n6380\r\n".len())
            .any(|w| w == b"$8\r\n10.1.2.3\r\n$4\r\n6380\r\n")
    );
    hub.unregister_replica(31);
}

/// A hub that is a replica of `master_replid`, synced at `offset`, with
/// its master link `up` or not.
fn replica_hub(port: u16, master_replid: &str, offset: u64, up: bool) -> ReplicationHub {
    let hub = ReplicationHub::new(port);
    *hub.role.write() = ReplicationRole::Slave {
        master_host: "127.0.0.1".to_string(),
        master_port: 6379,
        link_status: if up { "up" } else { "down" }.to_string(),
        sync_in_progress: !up,
    };
    hub.is_slave_atomic.store(true, Ordering::Release);
    hub.finish_full_resync(master_replid, offset);
    hub
}

#[test]
fn test_replica_partial_resync_and_psync2_failover() {
    let master_replid = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2".to_string();
    let hub = replica_hub(19997, &master_replid, 120, true);

    // A replica shows its master's history as its own.
    let info = hub.format_info_replication();
    assert!(info.contains("role:slave"));
    assert!(info.contains(&format!("master_replid:{}\r\n", master_replid)));
    assert!(info.contains("slave_repl_offset:120"));
    assert!(info.contains("master_repl_offset:120\r\n"));
    assert!(info.contains("repl_backlog_first_byte_offset:121\r\n"));
    assert_eq!(hub.psync_request(), Some((master_replid.clone(), 120)));

    // Promote slave to master via make_master
    hub.make_master();
    assert!(hub.is_master());
    assert!(!hub.is_slave());
    assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 120);

    // Like Redis's shiftReplicationId: the master's id is replid2, valid
    // up to offset 120 (second_repl_offset 121), with a new replid.
    let ids = hub.ids();
    assert_ne!(ids.replid, master_replid);
    assert_eq!(ids.replid2, master_replid);
    assert_eq!(ids.second_offset, 121);
    let info = hub.format_info_replication();
    assert!(info.contains(&format!("master_replid2:{}\r\n", master_replid)));
    assert!(info.contains("second_repl_offset:121\r\n"));

    // Test that try_partial_resync succeeds for a client asking for replid2 at offset <= second_offset
    let (tx, _rx) = flume::unbounded();
    let (id, diff, _) = hub
        .try_partial_resync(100, tx.clone(), &master_replid, 121)
        .unwrap();
    // +CONTINUE carries the new id, so the replica learns it.
    assert_eq!(id, ids.replid);
    assert!(diff.is_empty());
    hub.unregister_replica(100);

    // Asking for replid2 at offset > second_offset fails
    assert!(
        hub.try_partial_resync(101, tx, &master_replid, 122)
            .is_none()
    );

    // Promoting a master again changes nothing.
    hub.make_master();
    assert_eq!(hub.ids(), ids);
}

#[test]
fn test_replica_feeds_master_stream_to_backlog_and_subreplicas() {
    let master_replid = "b".repeat(40);
    let hub = replica_hub(19989, &master_replid, 100, true);
    // A sub-replica continues with us using the master's history.
    let (tx, rx) = flume::unbounded();
    let (id, diff, sub) = hub.try_partial_resync(1, tx, &master_replid, 101).unwrap();
    assert_eq!(id, master_replid);
    assert!(diff.is_empty());

    hub.feed_from_master(b"*1\r\n$4\r\nPING\r\n");
    hub.feed_from_master(b"abc");
    assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 117);
    assert!(rx.try_recv().is_ok());
    assert_eq!(sub.take_pending(), b"*1\r\n$4\r\nPING\r\nabc");
    assert_eq!(hub.backlog.read().get_diff(115, 117), Some(b"abc".to_vec()));

    // Local writes on a (writable) replica are not ours to replicate.
    hub.propagate(b"local");
    hub.propagate_shard(0, b"local");
    assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 117);
    assert!(sub.take_pending().is_empty());

    // Another sub-replica resumes from our backlog at the master's offsets.
    let (tx2, _rx2) = flume::unbounded();
    let (_, diff, _) = hub.try_partial_resync(2, tx2, &master_replid, 115).unwrap();
    assert_eq!(diff, b"abc");

    // A promoted replica no longer takes bytes from a stale worker.
    hub.make_master();
    hub.feed_from_master(b"late");
    assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 117);
}

#[test]
fn test_replica_without_master_link_refuses_sync() {
    let master_replid = "c".repeat(40);
    let hub = replica_hub(19988, &master_replid, 10, false);
    assert!(!hub.can_serve_replicas());
    let (tx, _rx) = flume::unbounded();
    assert!(
        hub.try_partial_resync(1, tx.clone(), &master_replid, 11)
            .is_none()
    );
    assert!(hub.register_full_sync_replica(2, tx, 1).is_none());
    assert!(hub.replicas.read().is_empty());
}

#[test]
fn test_master_replid_change_shifts_ids_and_drops_subreplicas() {
    let old = "d".repeat(40);
    let new = "e".repeat(40);
    let hub = replica_hub(19987, &old, 50, true);
    let (tx, _rx) = flume::unbounded();
    let (_, _, sub) = hub.try_partial_resync(1, tx, &old, 51).unwrap();

    // Same id: nothing changes.
    hub.continue_with_master(&old);
    assert!(!sub.is_disconnected());
    assert_eq!(hub.ids().replid, old);

    // The master was promoted: +CONTINUE <new id>.
    hub.continue_with_master(&new);
    let ids = hub.ids();
    assert_eq!(ids.replid, new);
    assert_eq!(ids.replid2, old);
    assert_eq!(ids.second_offset, 51);
    assert!(sub.is_disconnected());
    assert!(hub.replicas.read().is_empty());
    // The sub-replica comes back with the old id and learns the new one.
    let (tx, _rx) = flume::unbounded();
    let (id, _, _) = hub.try_partial_resync(2, tx, &old, 51).unwrap();
    assert_eq!(id, new);
}

#[test]
fn test_full_resync_from_new_master_replaces_history() {
    let old = "f".repeat(40);
    let hub = replica_hub(19986, &old, 70, true);
    hub.feed_from_master(b"xyz");
    let (tx, _rx) = flume::unbounded();
    let (_, _, sub) = hub.try_partial_resync(1, tx, &old, 74).unwrap();

    hub.attach_to_new_master();
    assert!(sub.is_disconnected());
    assert_eq!(hub.psync_request(), None);
    assert_eq!(hub.saved_history(), None);
    assert!(hub.backlog.read().is_empty());

    let new = "1".repeat(40);
    hub.finish_full_resync(&new, 5000);
    let ids = hub.ids();
    assert_eq!(ids.replid, new);
    assert_eq!(ids.replid2, NULL_REPLID);
    assert_eq!(ids.second_offset, -1);
    assert_eq!(hub.psync_request(), Some((new.clone(), 5000)));
    assert_eq!(hub.backlog.read().first_byte_offset, 5001);
    // The old history is gone for sub-replicas.
    let (tx, _rx) = flume::unbounded();
    assert!(hub.try_partial_resync(2, tx, &old, 74).is_none());
}

#[test]
fn test_restore_saved_history() {
    let saved = "2".repeat(40);
    // A master continues the saved history under a new id.
    let hub = ReplicationHub::new(19985);
    hub.restore_saved_history(&saved, 300, 0, false);
    let ids = hub.ids();
    assert_ne!(ids.replid, saved);
    assert_eq!(ids.replid2, saved);
    assert_eq!(ids.second_offset, 301);
    assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 300);
    assert_eq!(hub.backlog.read().first_byte_offset, 301);
    assert!(hub.can_partial_resync(&saved, 301));
    assert!(!hub.can_partial_resync(&saved, 300));
    // A replica asks its master to continue it.
    let hub = ReplicationHub::new(19984);
    hub.restore_saved_history(&saved, 300, 9, true);
    assert_eq!(hub.psync_request(), Some((saved.clone(), 300)));
    assert_eq!(hub.saved_history(), Some((saved.clone(), 300, 0)));
    assert_eq!(hub.replica_selected_db.load(Ordering::Relaxed), 9);
    // Garbage is ignored.
    let hub = ReplicationHub::new(19983);
    hub.restore_saved_history("short", 300, 0, true);
    assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 0);
}

/// A master restarted from its RDB SELECTs before its first write,
/// even to DB 0: the replicas resuming from it have the database of
/// the last SELECT before the save selected (the expired-on-load DELs
/// went to it). Each such DEL goes to its key's database.
#[test]
fn test_restored_master_selects_before_its_first_write() {
    let saved = "5".repeat(40);
    let hub = get_replication_hub(19970);
    hub.restore_saved_history(&saved, 300, 5, false);
    crate::connection::CURRENT_DB.set(0);
    propagate_expired_on_load(19970, &[(0, b"a".to_vec()), (5, b"b".to_vec())]);
    let (tx, _rx) = flume::unbounded();
    let (_, diff, _) = hub.try_partial_resync(1, tx, &saved, 301).unwrap();
    assert_eq!(
        diff,
        b"*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n*2\r\n$3\r\nDEL\r\n$1\r\na\r\n\
          *2\r\n$6\r\nSELECT\r\n$1\r\n5\r\n*2\r\n$3\r\nDEL\r\n$1\r\nb\r\n"
    );
    assert_eq!(crate::connection::CURRENT_DB.get(), 0, "restored");
}

/// A master restarted from its RDB keeps the backlog only for the
/// restart grace; then (no replica back) it is released: replication
/// off, a new id and no replid2, so a later replica full-syncs.
#[test]
fn test_restarted_master_releases_an_unused_backlog() {
    let saved = "4".repeat(40);
    let hub = ReplicationHub::new(19986);
    hub.restore_saved_history(&saved, 300, 0, false);
    assert!(hub.replication_active.load(Ordering::SeqCst));
    hub.release_idle_backlog();
    assert!(
        hub.replication_active.load(Ordering::SeqCst),
        "released at once"
    );
    // The grace has passed with no replica.
    hub.no_replicas_since
        .store(unix_secs() - RESTART_BACKLOG_GRACE_SECS, Ordering::SeqCst);
    hub.release_idle_backlog();
    assert!(!hub.replication_active.load(Ordering::SeqCst));
    let ids = hub.ids();
    assert_eq!(ids.replid2, NULL_REPLID);
    assert_ne!(ids.replid, saved);
    assert!(!hub.can_partial_resync(&saved, 301));
    // A replica back within the grace keeps it (repl-backlog-ttl then).
    let hub = ReplicationHub::new(19987);
    hub.restore_saved_history(&saved, 300, 0, false);
    let (tx, _rx) = flume::unbounded();
    let rep = hub.register_replica(5, tx);
    hub.unregister_replica(rep.id);
    hub.no_replicas_since
        .store(unix_secs() - RESTART_BACKLOG_GRACE_SECS, Ordering::SeqCst);
    hub.release_idle_backlog();
    assert!(hub.replication_active.load(Ordering::SeqCst));
}

#[test]
fn test_failed_sync_forgets_history() {
    let id = "3".repeat(40);
    let hub = replica_hub(19982, &id, 10, true);
    let (tx, _rx) = flume::unbounded();
    let (_, _, sub) = hub.try_partial_resync(1, tx, &id, 11).unwrap();
    hub.forget_master_history();
    assert!(sub.is_disconnected());
    assert_eq!(hub.psync_request(), None);
    assert_ne!(hub.ids().replid, id);
    assert!(!hub.can_partial_resync(&id, 11));
}

#[test]
fn test_per_shard_parallel_replication_flows() {
    let hub = ReplicationHub::new(19996);
    let (tx0, rx0) = flume::bounded(16);
    let (tx1, rx1) = flume::bounded(16);

    // Register flows for Shard 0 and Shard 1
    let flow0 = hub.register_shard_flow(0, 100, tx0, None);
    let flow1 = hub.register_shard_flow(1, 101, tx1, None);

    assert!(hub.has_shard_flows.load(Ordering::Relaxed));
    assert_eq!(flow0.shard_id, 0);
    assert_eq!(flow1.shard_id, 1);

    // Mutation on Shard 0
    let cmd0 = b"*3\r\n$3\r\nSET\r\n$4\r\nkey0\r\n$4\r\nval0\r\n";
    hub.propagate_shard(0, cmd0);

    // Shard 0 flow receives mutation, Shard 1 receives nothing
    assert_eq!(rx0.try_recv().unwrap(), cmd0.to_vec());
    assert!(rx1.try_recv().is_err());
    assert_eq!(flow0.lsn.load(Ordering::Relaxed), cmd0.len() as u64);
    assert_eq!(flow1.lsn.load(Ordering::Relaxed), 0);

    // Mutation on Shard 1
    let cmd1 = b"*3\r\n$3\r\nSET\r\n$4\r\nkey1\r\n$4\r\nval1\r\n";
    hub.propagate_shard(1, cmd1);

    // Shard 1 flow receives mutation, Shard 0 receives nothing
    assert_eq!(rx1.try_recv().unwrap(), cmd1.to_vec());
    assert!(rx0.try_recv().is_err());
    assert_eq!(flow1.lsn.load(Ordering::Relaxed), cmd1.len() as u64);

    // Test ACK tracking
    hub.update_shard_flow_ack(0, 100, 42);
    assert_eq!(flow0.ack_lsn.load(Ordering::Relaxed), 42);

    // Unregister flows
    hub.unregister_shard_flow(0, 100);
    hub.unregister_shard_flow(1, 101);
    assert!(!hub.has_shard_flows.load(Ordering::Relaxed));
}

#[test]
fn test_take_repl_line_bounds_lines() {
    let mut buf = BytesMut::from(&b"+PONG\r\n+OK"[..]);
    assert_eq!(
        &take_repl_line(&mut buf).unwrap().unwrap()[..],
        b"+PONG\r\n"
    );
    assert_eq!(take_repl_line(&mut buf), Ok(None));
    assert_eq!(&buf[..], b"+OK");

    let mut buf = BytesMut::from(&vec![b'a'; MAX_REPL_LINE + 1][..]);
    assert_eq!(take_repl_line(&mut buf), Err(()));
    let mut line = vec![b'a'; MAX_REPL_LINE + 1];
    line.extend_from_slice(b"\r\n");
    assert_eq!(take_repl_line(&mut BytesMut::from(&line[..])), Err(()));
    let mut line = vec![b'a'; MAX_REPL_LINE];
    line.extend_from_slice(b"\r\n");
    let mut buf = BytesMut::from(&line[..]);
    assert_eq!(
        take_repl_line(&mut buf).unwrap().unwrap().len(),
        MAX_REPL_LINE + 2
    );
}

/// A diskless `$EOF:<mark>` transfer: the RDB ends where the 40-byte
/// mark comes, even when the mark arrives split across reads and the
/// stream follows it in the same read. Such transfers were refused, so
/// a replica could not take a streamed full sync.
#[test]
fn test_rdb_eof_mark_transfer() {
    let mark = *b"0123456789abcdefghij0123456789ABCDEFGHIJ";
    let mut buf = BytesMut::from(&b"\n$EOF:0123456789abcdefghij0123456789ABCDEFGHIJ\r\nREDIS"[..]);
    assert_eq!(take_rdb_header(&mut buf), Ok(Some(RdbLen::Mark(mark))));
    assert_eq!(&buf[..], b"REDIS");
    let mut data = b"REDIS0011-payload-".to_vec();
    let rdb_len = data.len();
    data.extend_from_slice(&mark);
    data.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
    // Fed in reads that cut the mark at every position.
    for cut in 0..data.len() {
        let (mut seen, mut searched, mut found) = (Vec::new(), 0, None);
        for part in [&data[..cut], &data[cut..]] {
            seen.extend_from_slice(part);
            if found.is_none() {
                found = find_rdb_eof_mark(&seen, &mark, searched);
                searched = seen.len();
            }
        }
        assert_eq!(found, Some(rdb_len), "cut at {cut}");
    }
    assert_eq!(find_rdb_eof_mark(b"REDIS no mark here", &mark, 0), None);
}

/// A full sync's RDB goes to a spool file, not memory: fed in reads
/// split at every point, the file holds exactly the RDB (for both
/// `$<len>` and `$EOF:` transfers), the stream after it stays in the
/// buffer, and the mapped result equals the RDB with the file already
/// gone from the directory.
#[test]
fn test_rdb_spool_writes_the_rdb_to_a_file() {
    let dir = std::env::temp_dir().join(format!("rudis-spool-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mark = *b"0123456789abcdefghij0123456789ABCDEFGHIJ";
    let rdb: Vec<u8> = (0..5000u32).map(|i| (i * 7 % 251) as u8).collect();
    let stream = b"*1\r\n$4\r\nPING\r\n";
    for with_mark in [false, true] {
        let mut wire = rdb.clone();
        if with_mark {
            wire.extend_from_slice(&mark);
        }
        wire.extend_from_slice(stream);
        let around_end = rdb.len() - 40..(rdb.len() + 41).min(wire.len() + 1);
        for cut in (0..wire.len()).step_by(7).chain(around_end) {
            let header = if with_mark {
                RdbLen::Mark(mark)
            } else {
                RdbLen::Bytes(rdb.len())
            };
            let mut spool = RdbSpool::create(&dir, 1, header).unwrap();
            let mut buf = BytesMut::new();
            let mut done = false;
            for part in [&wire[..cut], &wire[cut..]] {
                buf.extend_from_slice(part);
                if !done {
                    done = spool.feed(&mut buf).unwrap();
                }
            }
            assert!(done, "mark={with_mark} cut={cut}");
            assert_eq!(&buf[..], stream, "mark={with_mark} cut={cut}");
            assert_eq!(
                std::fs::read(spool.file_path().unwrap()).unwrap(),
                rdb,
                "mark={with_mark} cut={cut}"
            );
            let (loaded, _crc_ok) = spool.finish().unwrap();
            assert_eq!(&loaded[..], &rdb[..]);
            assert_eq!(
                std::fs::read_dir(&dir).unwrap().count(),
                0,
                "file left behind"
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_rdb_spool_in_memory_diskless_and_crc() {
    let mut rdb = Vec::new();
    crate::redis_rdb::write_file_header(&mut rdb, 0);
    rdb.push(crate::redis_rdb::OP_EOF);
    let crc = crate::table::crc64(&rdb);
    rdb.extend_from_slice(&crc.to_le_bytes());

    let mark = *b"0123456789abcdef0123456789abcdef01234567";
    let mut wire = rdb.clone();
    wire.extend_from_slice(&mark);
    wire.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");

    let mut spool = RdbSpool::in_memory(RdbLen::Mark(mark));
    assert!(spool.file_path().is_none());
    let mut tail = Vec::new();
    let mut done = false;
    for chunk in wire.chunks(17) {
        if done {
            tail.extend_from_slice(chunk);
        } else if let Some(rest) = spool.feed_slice(chunk).unwrap() {
            tail.extend_from_slice(rest);
            done = true;
        }
    }
    assert!(done);
    assert_eq!(tail, b"*1\r\n$4\r\nPING\r\n");
    let (loaded, crc_ok) = spool.finish().unwrap();
    assert!(crc_ok, "valid RDB v5+ CRC64 must be verified incrementally");
    assert_eq!(&loaded[..], &rdb[..]);

    // Corrupt byte must NOT be marked crc_verified.
    let mut bad = rdb.clone();
    bad[10] ^= 0xff;
    let mut spool_bad = RdbSpool::in_memory(RdbLen::Bytes(bad.len()));
    assert!(spool_bad.feed_slice(&bad).unwrap().is_some());
    let (_, bad_crc_ok) = spool_bad.finish().unwrap();
    assert!(!bad_crc_ok);
}

#[test]
fn test_take_rdb_header_rejects_bad_lengths() {
    let mut buf = BytesMut::from(&b"\n\n\n$5\r\nREDIS"[..]);
    assert_eq!(take_rdb_header(&mut buf), Ok(Some(RdbLen::Bytes(5))));
    assert_eq!(&buf[..], b"REDIS");
    let mut buf = BytesMut::from(&b"\n\n$12"[..]);
    assert_eq!(take_rdb_header(&mut buf), Ok(None));
    for bad in [
        &b"$abc\r\n"[..],
        b"$\r\n",
        b"$-1\r\n",
        b"$+5\r\n",
        b"$ 5\r\n",
        b"$EOF:012345678901234567890123456789012345678\r\n",
        b"$EOF:01234567890123456789012345678901234567890\r\n",
        b"$99999999999999999999999\r\n",
    ] {
        assert_eq!(
            take_rdb_header(&mut BytesMut::from(bad)),
            Err(()),
            "{:?}",
            bad
        );
    }
    let mut huge = b"$".to_vec();
    huge.extend(std::iter::repeat_n(b'1', MAX_REPL_LINE + 8));
    assert_eq!(take_rdb_header(&mut BytesMut::from(&huge[..])), Err(()));
}

#[test]
fn test_parse_psync_reply_validates_fields() {
    let id = "a".repeat(40);
    let full = format!("+FULLRESYNC {} 42\r\n", id);
    assert_eq!(
        parse_psync_reply(full.as_bytes(), "", 0),
        Some((false, id.clone(), 42))
    );
    assert_eq!(
        parse_psync_reply(b"+CONTINUE\r\n", &id, 7),
        Some((true, id.clone(), 7))
    );
    let cont = format!("+CONTINUE {}\r\n", "b".repeat(40));
    assert_eq!(
        parse_psync_reply(cont.as_bytes(), &id, 7),
        Some((true, "b".repeat(40), 7))
    );
    for bad in [
        format!("+FULLRESYNC {} -5\r\n", id),
        format!("+FULLRESYNC {} x\r\n", id),
        format!("+FULLRESYNC {}\r\n", id),
        format!("+FULLRESYNC {} 1 2\r\n", id),
        "+FULLRESYNC short 1\r\n".to_string(),
        format!("+FULLRESYNC {}! 1\r\n", "a".repeat(39)),
        format!("+CONTINUE {}\r\n", "c".repeat(41)),
        "-ERR no\r\n".to_string(),
        "+FULLRESYNCX\r\n".to_string(),
    ] {
        assert_eq!(parse_psync_reply(bad.as_bytes(), &id, 0), None, "{}", bad);
    }
    assert_eq!(parse_psync_reply(b"+CONTINUE \xff\r\n", &id, 0), None);
}

/// Cheap deterministic fuzz of the replica's handshake decoders: they
/// must never panic and never accept more than they bound.
#[test]
fn test_replica_handshake_decoders_fuzz() {
    let alphabet = b"$+-:\r\n0123456789aZ FULLRESYNCONTIE";
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for _ in 0..20_000 {
        let len = (next() % 96) as usize;
        let mut input: Vec<u8> = (0..len)
            .map(|_| alphabet[(next() % alphabet.len() as u64) as usize])
            .collect();
        if next() % 8 == 0 {
            input.splice(0..0, b"+FULLRESYNC ".iter().copied());
        }
        let mut buf = BytesMut::from(&input[..]);
        while let Ok(Some(line)) = take_repl_line(&mut buf) {
            assert!(line.ends_with(b"\r\n") && line.len() <= MAX_REPL_LINE + 2);
            if let Some((_, id, _)) = parse_psync_reply(&line, "", 0) {
                assert!(valid_replid(&id));
            }
        }
        let mut buf = BytesMut::from(&input[..]);
        let _ = take_rdb_header(&mut buf);
    }
}

#[test]
fn test_full_shard_flow_is_dropped_not_waited_on() {
    let hub = ReplicationHub::new(19995);
    let (tx, rx) = flume::bounded(1);
    let (ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
    let fd = std::os::unix::io::AsRawFd::as_raw_fd(&ours);
    hub.register_shard_flow(0, 100, tx, Some(fd));

    hub.propagate_shard(0, b"first");
    assert!(hub.has_shard_flows.load(Ordering::Relaxed));
    // The queue is full: the shard must not block, the flow is dropped
    // and its socket shut down so the replica resyncs.
    hub.propagate_shard(0, b"second");
    assert!(!hub.has_shard_flows.load(Ordering::Relaxed));
    assert_eq!(rx.try_recv().unwrap(), b"first".to_vec());
    let mut byte = [0u8; 1];
    assert_eq!(std::io::Read::read(&mut &theirs, &mut byte).unwrap(), 0);
}

#[test]
fn test_detached_shard_flow_leaves_socket_alone() {
    let hub = ReplicationHub::new(19994);
    let (tx, _rx) = flume::bounded(1);
    let (ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
    let fd = std::os::unix::io::AsRawFd::as_raw_fd(&ours);
    let flow = hub.register_shard_flow(0, 100, tx, Some(fd));
    flow.detach_fd();
    hub.propagate_shard(0, b"first");
    hub.propagate_shard(0, b"second");
    assert!(!hub.has_shard_flows.load(Ordering::Relaxed));
    std::io::Write::write_all(&mut &ours, b"x").unwrap();
    let mut byte = [0u8; 1];
    assert_eq!(std::io::Read::read(&mut &theirs, &mut byte).unwrap(), 1);
}

#[test]
fn test_announced_ip_port_priority_and_master_last_io() {
    let hub = ReplicationHub::new(19993);
    hub.note_replica_ip(42, "127.0.0.1".parse().unwrap());
    hub.set_replica_port(42, 26379);
    hub.set_replica_announced_ip(42, "10.20.30.40");
    assert_eq!(hub.replica_name(42), "10.20.30.40:26379");

    let (tx, _rx) = flume::unbounded();
    let _rep = hub.register_replica(42, tx);
    let info_master = hub.format_info_replication();
    assert!(
        info_master.contains("slave0:ip=10.20.30.40,port=26379,state=online"),
        "{info_master}"
    );
    let role_resp = String::from_utf8(hub.format_role_resp()).unwrap();
    assert!(
        role_resp.contains("$11\r\n10.20.30.40\r\n$5\r\n26379\r\n"),
        "{role_resp}"
    );

    // Update announced IP after registration
    hub.set_replica_announced_ip(42, "replica.internal.local");
    assert_eq!(hub.replica_name(42), "replica.internal.local:26379");

    // Switch hub to Slave and verify master_last_io_seconds_ago and slave_priority
    *hub.role.write() = ReplicationRole::Slave {
        master_host: "127.0.0.1".to_string(),
        master_port: 6379,
        link_status: "up".to_string(),
        sync_in_progress: false,
    };
    let info_before_io = hub.format_info_replication();
    assert!(
        info_before_io.contains("master_last_io_seconds_ago:-1\r\n"),
        "{info_before_io}"
    );
    assert!(
        info_before_io.contains("slave_priority:100\r\n"),
        "{info_before_io}"
    );

    hub.replica_priority.store(45, Ordering::Relaxed);
    hub.last_master_io_secs
        .store(unix_secs().saturating_sub(2), Ordering::Relaxed);
    let info_after_io = hub.format_info_replication();
    assert!(
        info_after_io.contains("slave_priority:45\r\n"),
        "{info_after_io}"
    );
    assert!(
        info_after_io.contains("master_last_io_seconds_ago:2\r\n")
            || info_after_io.contains("master_last_io_seconds_ago:3\r\n"),
        "{info_after_io}"
    );
}

#[test]
fn test_stream_batch_holds_bytes_until_flush_in_order() {
    let port = 19961;
    let hub = get_replication_hub(port);
    let (tx, _rx) = flume::unbounded();
    let rep = hub.register_replica(61, tx);
    let progress = stream_progress(port, 0);
    crate::connection::CURRENT_DB.set(0);

    begin_stream_batch(port, 0);
    propagate_shard_bytes(port, 0, b"*1\r\n$3\r\none\r\n");
    propagate_shard_bytes(port, 0, b"*1\r\n$3\r\ntwo\r\n");
    // Held: nothing streamed, and the shard counts as unflushed.
    assert!(rep.take_pending().is_empty());
    assert!(progress.flushed.load(Ordering::Acquire) < progress.appended.load(Ordering::Acquire));

    // Another shard's bytes are not this burst's: they go out at once.
    propagate_shard_bytes(port, 1, b"*1\r\n$5\r\nother\r\n");
    assert_eq!(rep.take_pending(), b"*1\r\n$5\r\nother\r\n");

    // A DB change streams the held bytes first, in the old DB.
    crate::connection::CURRENT_DB.set(1);
    propagate_shard_bytes(port, 0, b"*1\r\n$5\r\nthree\r\n");
    let out = rep.take_pending();
    let pos = |needle: &[u8]| out.windows(needle.len()).position(|w| w == needle);
    assert!(
        pos(b"one\r\n*1\r\n$3\r\ntwo\r\n").is_some(),
        "{:?}",
        String::from_utf8_lossy(&out)
    );
    assert!(pos(b"*1\r\n$5\r\nthree\r\n").is_none());

    end_stream_batch();
    let out = rep.take_pending();
    let s = String::from_utf8_lossy(&out);
    // Streamed in DB 1, after a SELECT.
    assert!(s.contains("SELECT") && s.ends_with("three\r\n"), "{s}");
    assert_eq!(
        progress.flushed.load(Ordering::Acquire),
        progress.appended.load(Ordering::Acquire)
    );
    assert!(streams_flushed(port, 2));

    // Outside a burst nothing is held.
    propagate_shard_bytes(port, 0, b"*1\r\n$4\r\nfour\r\n");
    assert!(rep.take_pending().ends_with(b"*1\r\n$4\r\nfour\r\n"));
    crate::connection::CURRENT_DB.set(0);
    hub.unregister_replica(rep.id);
}

#[test]
fn test_wait_streams_flushed_waits_for_other_shard() {
    let port = 19962;
    let hub = get_replication_hub(port);
    let (tx, _rx) = flume::unbounded();
    let rep = hub.register_replica(62, tx);
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let shard = std::thread::spawn(move || {
        begin_stream_batch(port, 1);
        propagate_shard_bytes(port, 1, b"held");
        held_tx.send(()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(100));
        end_stream_batch();
    });
    held_rx.recv().unwrap();
    assert!(!streams_flushed(port, 2));
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(wait_streams_flushed(port, 2));
    // Returned only once the other shard streamed what it held.
    assert!(rep.take_pending().ends_with(b"held"));
    assert!(streams_flushed(port, 2));
    shard.join().unwrap();
    hub.unregister_replica(rep.id);
}

#[test]
fn test_wait_writes_streamed_blocking_waits_for_held_bytes() {
    let port = 19965;
    let hub = get_replication_hub(port);
    let (tx, _rx) = flume::unbounded();
    let rep = hub.register_replica(65, tx);
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    let shard = std::thread::spawn(move || {
        begin_stream_batch(port, 2);
        propagate_shard_bytes(port, 2, b"*1\r\n$4\r\nheld\r\n");
        held_tx.send(()).unwrap();
        go_rx.recv().unwrap();
        end_stream_batch();
    });
    held_rx.recv().unwrap();
    // Held: times out rather than report an offset missing them.
    assert!(!wait_writes_streamed_blocking(
        port,
        3,
        std::time::Duration::from_millis(30)
    ));
    go_tx.send(()).unwrap();
    assert!(wait_writes_streamed_blocking(
        port,
        3,
        std::time::Duration::from_secs(5)
    ));
    assert!(rep.take_pending().ends_with(b"held\r\n"));
    shard.join().unwrap();
    hub.unregister_replica(rep.id);
}

#[test]
fn test_take_tx_block_waits_for_the_whole_block() {
    let cmd = |args: &[&str]| {
        let mut out = format!("*{}\r\n", args.len());
        for a in args {
            out.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
        }
        out
    };
    let block = [
        cmd(&["MULTI"]),
        cmd(&["SET", "a", "1"]),
        cmd(&["REPLCONF", "GETACK", "*"]),
        cmd(&["PING"]),
        cmd(&["SET", "b", "2"]),
        cmd(&["EXEC"]),
    ]
    .concat();
    let tail = cmd(&["SET", "after", "3"]);
    assert!(starts_with_multi(block.as_bytes()));
    assert!(starts_with_multi(b"*1\r\n$5\r\nmulti\r\n"));
    assert!(!starts_with_multi(tail.as_bytes()));

    // Every prefix short of EXEC: nothing taken, the bytes stay.
    for cut in [3, 20, block.len() - 1] {
        let mut buf = bytes::BytesMut::from(&block.as_bytes()[..cut]);
        assert!(take_tx_block(&mut buf).unwrap().is_none(), "cut {cut}");
        assert_eq!(buf.len(), cut);
    }

    let mut buf = bytes::BytesMut::from(format!("{block}{tail}").as_bytes());
    let taken = take_tx_block(&mut buf).unwrap().expect("complete");
    assert_eq!(taken.len, block.len());
    assert!(taken.getack);
    assert_eq!(taken.cmds.len(), 2, "{:?}", taken.cmds);
    assert_eq!(&buf[..], tail.as_bytes());

    let mut bad = bytes::BytesMut::from(&b"*1\r\n$5\r\nMULTI\r\n*x\r\n"[..]);
    assert!(take_tx_block(&mut bad).is_err());
}

#[test]
fn test_parse_endoff() {
    let id = "a".repeat(40);
    assert_eq!(
        parse_endoff(format!("$ENDOFF:42 {id} 7").as_bytes()),
        Some((42, id.clone(), 7))
    );
    for bad in [
        format!("$ENDOFF:x {id} 7"),
        "$ENDOFF:42 short 7".to_string(),
        format!("$ENDOFF:42 {id}"),
        format!("$ENDOFF:42 {id} 7 8"),
        format!("+FULLRESYNC {id} 42"),
    ] {
        assert_eq!(parse_endoff(bad.as_bytes()), None, "{bad}");
    }
}

/// The side reader takes what arrives while it runs, in blocking mode
/// too, and stops when asked even while the peer keeps writing.
#[test]
fn test_side_reader_reads_until_stopped() {
    use std::io::Write;
    let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
    let fd = std::os::unix::io::AsRawFd::as_raw_fd(&rx);
    let side = SideReader::start(fd, None).unwrap();
    tx.write_all(b"hello ").unwrap();
    tx.write_all(b"world").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let writer = std::thread::spawn(move || {
        // A peer that never stops: finish must return anyway.
        let chunk = [b'x'; 4096];
        while tx.write_all(&chunk).is_ok() {}
    });
    let (got, err) = side.finish();
    assert!(err.is_none(), "{err:?}");
    assert!(got.starts_with(b"hello world"));
    drop(rx);
    writer.join().unwrap();

    // A budget stops the reading there (about: whole reads).
    let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
    let side = SideReader::start(std::os::unix::io::AsRawFd::as_raw_fd(&rx), Some(10)).unwrap();
    tx.write_all(b"0123456789").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    tx.write_all(b"more").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let (got, err) = side.finish();
    assert!(err.is_none());
    assert_eq!(got, b"0123456789", "stopped at the budget");
    let mut left = [0u8; 4];
    std::io::Read::read_exact(&mut &rx, &mut left).unwrap();
    assert_eq!(&left, b"more", "the rest stays in the socket");

    // A peer that closes ends it with the bytes read so far.
    let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
    let side = SideReader::start(std::os::unix::io::AsRawFd::as_raw_fd(&rx), None).unwrap();
    tx.write_all(b"bye").unwrap();
    drop(tx);
    std::thread::sleep(std::time::Duration::from_millis(100));
    let (got, err) = side.finish();
    assert_eq!(got, b"bye");
    assert_eq!(err.unwrap().kind(), std::io::ErrorKind::UnexpectedEof);
}

/// A dual-channel sync's stream waits under its RDB channel's id for
/// the main connection that names it, once.
#[test]
fn test_rdb_claims_and_dual_channel_peers() {
    let hub = ReplicationHub::new(0);
    hub.note_replica_capa_eof(1);
    hub.note_replica_capa_dual(1);
    set_dual_channel_replication(false);
    assert!(!hub.replica_takes_dual_channel(1), "off by default");
    set_dual_channel_replication(true);
    assert!(hub.replica_takes_dual_channel(1));
    hub.note_replica_capa_dual(2);
    assert!(!hub.replica_takes_dual_channel(2), "needs capa eof too");
    set_dual_channel_replication(false);

    hub.note_rdb_channel(3, true);
    assert!(hub.is_rdb_channel(3) && !hub.is_rdb_channel(4));
    hub.note_rdb_client_id(4, 3);
    assert_eq!(hub.rdb_client_id_of(4), Some(3));

    let (tx, rx) = flume::unbounded();
    let rep = hub.register_replica(3, tx);
    hub.offer_rdb_claim(
        3,
        RdbChannelClaim {
            rep,
            wakeups: rx,
            replid: "r".into(),
            pre: b"pre".to_vec(),
        },
    );
    assert!(hub.rdb_claim_pending(3));
    let claim = hub.take_rdb_claim(3).unwrap();
    assert_eq!((claim.rep.id, &claim.pre[..]), (3, &b"pre"[..]));
    assert!(hub.take_rdb_claim(3).is_none());
    assert!(!hub.withdraw_rdb_claim(3), "already taken");
}

#[test]
fn test_replica_batches_ack_in_order_and_while_idle() {
    use crate::router::ReplicaBatchInFlight;
    let mut rt = monoio::RuntimeBuilder::<monoio::LegacyDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async {
        let batches = std::rc::Rc::new(ReplicaBatches::default());
        let applied = std::rc::Rc::new(std::cell::Cell::new(0u64));
        let (tx1, rx1) = flume::unbounded();
        let (tx2, rx2) = flume::unbounded();
        batches.push(ReplicaBatchInFlight::new_for_test(rx1, 1), 10);
        batches.push(ReplicaBatchInFlight::new_for_test(rx2, 1), 20);
        // The later batch finishing first acks nothing.
        tx2.send(()).unwrap();
        batches.reap(&applied);
        assert_eq!(applied.get(), 0);
        // Once the first finishes, a reap (the periodic ack's, with no
        // read coming) acks both.
        tx1.send(()).unwrap();
        batches.reap(&applied);
        assert_eq!((applied.get(), batches.len()), (20, 0));

        // While the stream loop waits for a batch it took off the queue,
        // a reap doesn't ack the finished ones behind it.
        let (tx3, rx3) = flume::unbounded();
        let (tx4, rx4) = flume::unbounded();
        batches.push(ReplicaBatchInFlight::new_for_test(rx3, 1), 30);
        batches.push(ReplicaBatchInFlight::new_for_test(rx4, 1), 40);
        tx4.send(()).unwrap();
        let (b, a) = (batches.clone(), applied.clone());
        let waiter = monoio::spawn(async move { b.wait_until(1, &a).await });
        monoio::time::sleep(std::time::Duration::from_millis(5)).await;
        batches.reap(&applied);
        assert_eq!(applied.get(), 20);
        tx3.send(()).unwrap();
        waiter.await;
        assert_eq!(applied.get(), 30);
        batches.reap(&applied);
        assert_eq!(applied.get(), 40);
    });
}

#[test]
fn test_complete_stream_prefix_stops_at_partial_commands_and_blocks() {
    let cmd = |args: &[&str]| {
        let mut out = format!("*{}\r\n", args.len());
        for a in args {
            out.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
        }
        out
    };
    let set = cmd(&["SET", "k", "v"]);
    let block = [cmd(&["MULTI"]), cmd(&["INCR", "a"]), cmd(&["exec"])].concat();
    assert_eq!(complete_stream_prefix(b""), Some(0));
    assert_eq!(complete_stream_prefix(set.as_bytes()), Some(set.len()));
    // Every cut inside a command stops before it.
    let two = format!("{set}{set}");
    for cut in set.len() + 1..two.len() {
        assert_eq!(
            complete_stream_prefix(&two.as_bytes()[..cut]),
            Some(set.len()),
            "{cut}"
        );
    }
    // A block counts only once its EXEC is there.
    let s = format!("{set}{block}{set}");
    assert_eq!(complete_stream_prefix(s.as_bytes()), Some(s.len()));
    for cut in set.len() + 1..set.len() + block.len() {
        assert_eq!(
            complete_stream_prefix(&s.as_bytes()[..cut]),
            Some(set.len()),
            "{cut}"
        );
    }
    // Something else than arrays of bulk strings: the slow way.
    assert_eq!(complete_stream_prefix(b"+OK\r\n"), None);
    assert_eq!(complete_stream_prefix(b"*1\r\n:5\r\n"), None);
    assert_eq!(complete_stream_prefix(b"*1\r\n$1\r\nab\r\n"), None);
}

#[test]
fn test_tx_block_sends_multi_lazily_and_nothing_when_empty() {
    let hub = get_replication_hub(19966);
    let (tx, _rx) = flume::unbounded();
    let rep = hub.register_replica(66, tx);
    // Nothing streamed inside: no block at all.
    hub.tx_block_begin();
    hub.tx_block_end();
    assert!(rep.take_pending().is_empty());
    // MULTI goes out with the first write, ahead of its SELECT.
    crate::connection::CURRENT_DB.set(3);
    hub.tx_block_begin();
    hub.propagate_shard(0, b"*2\r\n$4\r\nINCR\r\n$1\r\na\r\n");
    hub.propagate_shard(1, b"*2\r\n$4\r\nINCR\r\n$1\r\nb\r\n");
    hub.tx_block_end();
    crate::connection::CURRENT_DB.set(0);
    let out = String::from_utf8(rep.take_pending()).unwrap();
    let words: Vec<&str> = out
        .split("\r\n")
        .filter(|w| !w.is_empty() && !w.starts_with(['*', '$']))
        .collect();
    assert_eq!(
        words,
        ["MULTI", "SELECT", "3", "INCR", "a", "INCR", "b", "EXEC"],
        "{out:?}"
    );
    hub.unregister_replica(rep.id);
}

#[test]
fn test_script_writes_go_as_one_block_and_a_single_one_alone() {
    // A port of its own: tests run in parallel and share the hubs.
    let port = 19971;
    let hub = get_replication_hub(port);
    let (tx, _rx) = flume::unbounded();
    let rep = hub.register_replica(71, tx);
    let words = |b: Vec<u8>| -> Vec<String> {
        String::from_utf8(b)
            .unwrap()
            .split("\r\n")
            .filter(|w| !w.is_empty() && !w.starts_with(['*', '$']))
            .map(String::from)
            .collect()
    };
    script_capture_begin();
    propagate_shard_bytes(port, 0, b"*2\r\n$4\r\nINCR\r\n$1\r\na\r\n");
    // Nothing goes out while the script runs.
    assert!(rep.take_pending().is_empty());
    propagate_shard_bytes(port, 0, b"*2\r\n$4\r\nINCR\r\n$1\r\nb\r\n");
    script_capture_end();
    assert_eq!(
        words(rep.take_pending()),
        ["MULTI", "INCR", "a", "INCR", "b", "EXEC"]
    );
    script_capture_begin();
    propagate_shard_bytes(port, 0, b"*2\r\n$4\r\nINCR\r\n$1\r\nc\r\n");
    script_capture_end();
    assert_eq!(words(rep.take_pending()), ["INCR", "c"]);
    // A script that writes nothing streams nothing.
    script_capture_begin();
    script_capture_end();
    assert!(rep.take_pending().is_empty());
    hub.unregister_replica(rep.id);
}

#[monoio::test(timer_enabled = true)]
async fn test_lock_apply_waits_for_replicated_batches_in_flight() {
    let hub = get_replication_hub(19967);
    hub.replica_batches_in_flight.store(1, Ordering::Release);
    let done = std::rc::Rc::new(std::cell::Cell::new(false));
    let waiter = {
        let (hub, done) = (hub.clone(), done.clone());
        monoio::spawn(async move {
            let _g = hub.lock_apply().await;
            done.set(true);
        })
    };
    monoio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(!done.get(), "a snapshot started while a batch was applying");
    // The stream loop's own lock doesn't wait.
    drop(waiter);
    hub.replica_batches_in_flight.store(0, Ordering::Release);
    let _g = hub.lock_apply().await;
}

#[test]
fn test_cached_hub_is_the_registered_hub() {
    let hub = get_replication_hub(19963);
    assert!(std::ptr::eq(cached_hub(19963), &*hub));
    assert!(std::ptr::eq(
        cached_hub(19964),
        &*get_replication_hub(19964)
    ));
    assert!(std::ptr::eq(cached_hub(19963), &*hub));
    assert!(std::ptr::eq(
        stream_progress(19963, 3),
        stream_progress(19963, 3)
    ));
    assert!(!std::ptr::eq(
        stream_progress(19963, 2),
        stream_progress(19963, 3)
    ));
}
