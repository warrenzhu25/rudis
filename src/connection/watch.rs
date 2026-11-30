//! WATCH.

use super::*;

pub fn watch_keys(port: u16, client_id: u64, keys: &[Bytes]) {
    if keys.is_empty() {
        return;
    }
    // The node's keyspace is watched, whichever shard port a client (or a
    // FLUSHALL) came in on.
    let port = node_port(port);
    let db = CURRENT_DB.get();
    let mut map = WATCHED_KEYS.write();
    let port_map = map.entry(port).or_default();
    for k in keys {
        port_map
            .entry((db, k.clone()))
            .or_default()
            .insert(client_id);
    }
    CLIENT_WATCH_TAINTED
        .write()
        .entry((port, client_id))
        .or_insert(false);
    // Set under the WATCHED_KEYS lock, after the insert: `unwatch_keys`
    // clears the flag under the same lock when the map is empty, so setting
    // it before taking the lock let a concurrent UNWATCH clear it while this
    // key was watched, and later writes then skipped the WATCH taint check.
    HAS_WATCHED_KEYS.store(true, Ordering::Relaxed);
}

pub fn unwatch_keys(port: u16, client_id: u64) {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return;
    }
    let port = node_port(port);
    let mut map = WATCHED_KEYS.write();
    if let Some(port_map) = map.get_mut(&port) {
        // Drop keys nobody watches any more; they used to stay forever.
        port_map.retain(|_, set| {
            set.remove(&client_id);
            !set.is_empty()
        });
        if port_map.is_empty() {
            map.remove(&port);
        }
    }
    CLIENT_WATCH_TAINTED.write().remove(&(port, client_id));
    if map.values().all(|pm| pm.values().all(|s| s.is_empty())) {
        HAS_WATCHED_KEYS.store(false, Ordering::Relaxed);
    }
}

pub fn is_watch_tainted(port: u16, client_id: u64) -> bool {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return false;
    }
    let port = node_port(port);
    CLIENT_WATCH_TAINTED
        .read()
        .get(&(port, client_id))
        .copied()
        .unwrap_or(false)
}

#[inline(always)]
pub fn touch_watched_key(port: u16, key: &[u8]) {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return;
    }
    touch_watched_key_in_db(port, CURRENT_DB.get(), key);
}

pub fn touch_watched_key_in_db(port: u16, db: usize, key: &[u8]) {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return;
    }
    let port = node_port(port);
    let map = WATCHED_KEYS.read();
    if let Some(port_map) = map.get(&port) {
        let mut tainted = None;
        for ((w_db, w_key), clients) in port_map {
            if *w_db == db && w_key.as_ref() == key {
                let t = tainted.get_or_insert_with(|| CLIENT_WATCH_TAINTED.write());
                for &cid in clients {
                    t.insert((port, cid), true);
                }
            }
        }
    }
}

/// The keys `client_id` watches, with their database.
pub fn watched_keys_of(port: u16, client_id: u64) -> Vec<(usize, Bytes)> {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return Vec::new();
    }
    let port = node_port(port);
    WATCHED_KEYS.read().get(&port).map_or_else(Vec::new, |pm| {
        pm.iter()
            .filter(|(_, clients)| clients.contains(&client_id))
            .map(|(k, _)| k.clone())
            .collect()
    })
}

/// Lazily expires `key` in database `db`, as any access does (EXISTS): a
/// key past its TTL is deleted now, which touches its watchers.
pub(crate) async fn expire_if_needed(router: &Router, db: usize, key: &Bytes) {
    let prev = CURRENT_DB.replace(db);
    if router.target_shard(key) == router.shard_id {
        let mut sdb = router.local_db.borrow_mut();
        let selected = sdb.current_db;
        sdb.select_db(db);
        sdb.exists(key);
        sdb.select_db(selected);
    } else {
        router.exists(key.clone()).await;
    }
    CURRENT_DB.set(prev);
}

/// SWAPDB `db1` `db2`, before it runs: as in Redis (and as FLUSHDB does),
/// a watched key of either database is touched only if one of the two
/// has it live, since swapping keys that don't exist or have expired
/// changes nothing the client watched. Checking expires stale keys.
pub(crate) async fn touch_live_watched_keys_on_swapdb(router: &Router, db1: usize, db2: usize) {
    if db1 == db2 || !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return;
    }
    let keys: Vec<(usize, Bytes)> = WATCHED_KEYS
        .read()
        .get(&node_port(router.port))
        .map(|m| {
            m.keys()
                .filter(|(w_db, _)| *w_db == db1 || *w_db == db2)
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    for (w_db, key) in keys {
        let mut live = false;
        for d in [db1, db2] {
            let prev = CURRENT_DB.replace(d);
            if router.target_shard(&key) == router.shard_id {
                let mut sdb = router.local_db.borrow_mut();
                let selected = sdb.current_db;
                sdb.select_db(d);
                live |= sdb.exists(&key);
                sdb.select_db(selected);
            } else {
                live |= router.exists(key.clone()).await;
            }
            CURRENT_DB.set(prev);
        }
        if live {
            touch_watched_key_in_db(router.port, w_db, &key);
        }
    }
}

/// Whether `cmd`, a write that may grow memory, is refused for being over
/// `maxmemory` (evicting first under an eviction policy), as `execute_command`
/// checks it. For MULTI, which checks when queueing, as Redis does.
pub(crate) async fn oom_refuses(
    router: &Router,
    cmd: &Command,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let max_mem = router.tier_stats.max_memory.load(Ordering::Relaxed);
    if max_mem == 0
        || maxmemory_ignored_as_replica(router.base_port)
        || !cmd.is_write_command()
        || cmd.allows_oom()
    {
        return false;
    }
    let policy = get_max_memory_policy();
    if policy != "noeviction" {
        !router
            .evict_until_under_maxmemory(max_mem as usize, &policy, client_id, out)
            .await
    } else {
        router.over_maxmemory_checked().await && {
            router.check_auto_tier().await;
            router.over_maxmemory()
        }
    }
}

/// WATCH: like Redis, a key already past its TTL counts as not existing:
/// it is expired first (so deleting or emptying it later changes nothing
/// the client watched), then watched.
pub(crate) async fn watch_command(router: &Router, client_id: u64, keys: &[Bytes]) {
    let db = CURRENT_DB.get();
    for k in keys {
        expire_if_needed(router, db, k).await;
    }
    watch_keys(router.port, client_id, keys);
}

/// Whether EXEC must fail for its WATCH: a watched key changed. A watched
/// key that expired since the WATCH (still there, past its TTL) is expired
/// first, which counts as a change, as in Redis.
pub(crate) async fn watch_failed(router: &Router, client_id: u64) -> bool {
    for (db, key) in watched_keys_of(router.port, client_id) {
        expire_if_needed(router, db, &key).await;
    }
    is_watch_tainted(router.port, client_id)
}

pub fn touch_watched_keys_on_swapdb(port: u16, db1: usize, db2: usize) {
    if db1 == db2 || !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return;
    }
    let port = node_port(port);
    let map = WATCHED_KEYS.read();
    if let Some(port_map) = map.get(&port) {
        let mut tainted = CLIENT_WATCH_TAINTED.write();
        for ((w_db, _), clients) in port_map {
            if *w_db == db1 || *w_db == db2 {
                for &cid in clients {
                    tainted.insert((port, cid), true);
                }
            }
        }
    }
}

pub fn touch_watched_keys_on_flushdb(port: u16, db: usize) {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return;
    }
    let port = node_port(port);
    let map = WATCHED_KEYS.read();
    if let Some(port_map) = map.get(&port) {
        let mut tainted = CLIENT_WATCH_TAINTED.write();
        for ((w_db, _), clients) in port_map {
            if *w_db == db {
                for &cid in clients {
                    tainted.insert((port, cid), true);
                }
            }
        }
    }
}

pub fn touch_watched_keys_on_flushall(port: u16) {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return;
    }
    let port = node_port(port);
    let map = WATCHED_KEYS.read();
    if let Some(port_map) = map.get(&port) {
        let mut tainted = CLIENT_WATCH_TAINTED.write();
        for (_, clients) in port_map {
            for &cid in clients {
                tainted.insert((port, cid), true);
            }
        }
    }
}

#[inline(always)]
pub fn touch_watched_key_any_port(key: &[u8]) {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return;
    }
    let cur_db = CURRENT_DB.get();
    let map = WATCHED_KEYS.read();
    let mut tainted = CLIENT_WATCH_TAINTED.write();
    for (&port, port_map) in map.iter() {
        for ((w_db, w_key), clients) in port_map {
            if *w_db == cur_db && w_key.as_ref() == key {
                for &cid in clients {
                    tainted.insert((port, cid), true);
                }
            }
        }
    }
}
