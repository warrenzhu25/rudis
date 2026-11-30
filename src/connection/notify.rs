//! Keyspace notifications and PUBLISH fan-out.

use super::*;

pub fn notify_keyspace_flags_to_string(flags: u32) -> String {
    let mut res = String::new();
    if (flags & NOTIFY_ALL) == NOTIFY_ALL {
        res.push('A');
    } else {
        if flags & NOTIFY_GENERIC != 0 {
            res.push('g');
        }
        if flags & NOTIFY_STRING != 0 {
            res.push('$');
        }
        if flags & NOTIFY_LIST != 0 {
            res.push('l');
        }
        if flags & NOTIFY_SET != 0 {
            res.push('s');
        }
        if flags & NOTIFY_HASH != 0 {
            res.push('h');
        }
        if flags & NOTIFY_ZSET != 0 {
            res.push('z');
        }
        if flags & NOTIFY_EXPIRED != 0 {
            res.push('x');
        }
        if flags & NOTIFY_EVICTED != 0 {
            res.push('e');
        }
        if flags & NOTIFY_STREAM != 0 {
            res.push('t');
        }
        if flags & NOTIFY_MODULE != 0 {
            res.push('d');
        }
        if flags & NOTIFY_NEW != 0 {
            res.push('n');
        }
    }
    if flags & NOTIFY_OVERWRITTEN != 0 {
        res.push('o');
    }
    if flags & NOTIFY_TYPE_CHANGED != 0 {
        res.push('c');
    }
    if flags & NOTIFY_KEYSPACE != 0 {
        res.push('K');
    }
    if flags & NOTIFY_KEYEVENT != 0 {
        res.push('E');
    }
    if flags & NOTIFY_SUBKEYSPACE != 0 {
        res.push('S');
    }
    if flags & NOTIFY_SUBKEYEVENT != 0 {
        res.push('T');
    }
    if flags & NOTIFY_SUBKEYSPACEITEM != 0 {
        res.push('I');
    }
    if flags & NOTIFY_SUBKEYSPACEEVENT != 0 {
        res.push('V');
    }
    if flags & NOTIFY_KEY_MISS != 0 {
        res.push('m');
    }
    res
}

pub fn get_notify_keyspace_events_str() -> String {
    NOTIFY_KEYSPACE_STR.read().clone()
}

pub fn set_notify_keyspace_events_str(s: &str) {
    let mut flags = 0u32;
    for c in s.chars() {
        match c {
            'K' => flags |= NOTIFY_KEYSPACE,
            'E' => flags |= NOTIFY_KEYEVENT,
            'g' => flags |= NOTIFY_GENERIC,
            '$' => flags |= NOTIFY_STRING,
            'l' => flags |= NOTIFY_LIST,
            's' => flags |= NOTIFY_SET,
            'h' => flags |= NOTIFY_HASH,
            'z' => flags |= NOTIFY_ZSET,
            'x' => flags |= NOTIFY_EXPIRED,
            'e' => flags |= NOTIFY_EVICTED,
            't' => flags |= NOTIFY_STREAM,
            'm' => flags |= NOTIFY_KEY_MISS,
            'd' => flags |= NOTIFY_MODULE,
            'n' => flags |= NOTIFY_NEW,
            'o' => flags |= NOTIFY_OVERWRITTEN,
            'c' => flags |= NOTIFY_TYPE_CHANGED,
            'S' => flags |= NOTIFY_SUBKEYSPACE,
            'T' => flags |= NOTIFY_SUBKEYEVENT,
            'I' => flags |= NOTIFY_SUBKEYSPACEITEM,
            'V' => flags |= NOTIFY_SUBKEYSPACEEVENT,
            'A' => flags |= NOTIFY_ALL,
            _ => {}
        }
    }
    NOTIFY_KEYSPACE_FLAGS.store(flags, Ordering::Relaxed);
    {
        let mut lock = NOTIFY_KEYSPACE_STR.write();
        *lock = notify_keyspace_flags_to_string(flags);
    }
}

pub fn notify_keyspace_event_sync(router: &Router, event_type: u32, event: &str, key: &[u8]) {
    notify_keyspace_event_sync_in_db(router, CURRENT_DB.get(), event_type, event, key);
}

pub fn notify_keyspace_event_sync_in_db(
    router: &Router,
    db_id: usize,
    event_type: u32,
    event: &str,
    key: &[u8],
) {
    let flags = NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed);
    if flags == 0 || (flags & event_type == 0) {
        return;
    }
    if flags & NOTIFY_KEYSPACE != 0 {
        let channel = format!("__keyspace@{}__:{}", db_id, String::from_utf8_lossy(key));
        let _ = router
            .pubsub
            .borrow()
            .publish(channel.as_bytes(), event.as_bytes());
        for (sid, sender) in router.senders.iter().enumerate() {
            if sid != router.shard_id
                && router
                    .presence_table
                    .is_shard_interested(sid, channel.as_bytes())
            {
                let (tx, _rx) = flume::bounded(1);
                let _ = sender.send(ShardMessage::Publish {
                    channel: Bytes::from(channel.clone().into_bytes()),
                    message: Bytes::from(event.as_bytes().to_vec()),
                    responder: tx,
                });
            }
        }
    }
    if flags & NOTIFY_KEYEVENT != 0 {
        let channel = format!("__keyevent@{}__:{}", db_id, event);
        let _ = router.pubsub.borrow().publish(channel.as_bytes(), key);
        for (sid, sender) in router.senders.iter().enumerate() {
            if sid != router.shard_id
                && router
                    .presence_table
                    .is_shard_interested(sid, channel.as_bytes())
            {
                let (tx, _rx) = flume::bounded(1);
                let _ = sender.send(ShardMessage::Publish {
                    channel: Bytes::from(channel.clone().into_bytes()),
                    message: Bytes::copy_from_slice(key),
                    responder: tx,
                });
            }
        }
    }
}

/// Whether events of `event_type` go to any subkey channel (`S`, `T`, `I`,
/// `V`). One relaxed load: callers check it before collecting the fields a
/// command touched, so with subkey notifications off nothing is collected.
#[inline(always)]
pub fn subkey_notify_enabled(event_type: u32) -> bool {
    let flags = NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed);
    flags & NOTIFY_SUBKEY_CHANNELS != 0 && flags & event_type != 0
}

/// Publishes `message` on `channel` here and on every other shard that has
/// a subscriber (or pattern) for it, as keyspace events do.
pub(crate) fn publish_notification(router: &Router, channel: &[u8], message: &[u8]) {
    let _ = router.pubsub.borrow().publish(channel, message);
    for (sid, sender) in router.senders.iter().enumerate() {
        if sid != router.shard_id && router.presence_table.is_shard_interested(sid, channel) {
            let (tx, _rx) = flume::bounded(1);
            let _ = sender.send(ShardMessage::Publish {
                channel: Bytes::copy_from_slice(channel),
                message: Bytes::copy_from_slice(message),
                responder: tx,
            });
        }
    }
}

/// Appends `<len>:<bytes>`, the length-prefixed form subkey payloads use so
/// that names holding `,` or `|` still parse.
pub(crate) fn push_len_prefixed(buf: &mut Vec<u8>, s: &[u8]) {
    use std::io::Write as _;
    let _ = write!(buf, "{}:", s.len());
    buf.extend_from_slice(s);
}

/// Subkey events for this thread's current db: see
/// [`notify_subkey_event_sync_in_db`].
pub fn notify_subkey_event<F: AsRef<[u8]>>(event_type: u32, event: &str, key: &[u8], fields: &[F]) {
    if fields.is_empty() || !subkey_notify_enabled(event_type) {
        return;
    }
    CURRENT_ROUTER.with(|cr| {
        if let Some(router) = cr.borrow().as_ref() {
            notify_subkey_event_sync_in_db(
                router,
                CURRENT_DB.get(),
                event_type,
                event,
                key,
                fields,
            );
        }
    });
}

/// Subkey events (Redis 8.8): `event` changed `fields` of `key`. Each
/// enabled channel class gets one message, listing every field once in
/// first-seen order as `<len>:<field>` joined by `,`:
/// - `S`: `__subkeyspace@<db>__:<key>` <- `<event>|<fields>`
/// - `T`: `__subkeyevent@<db>__:<event>` <- `<keylen>:<key>|<fields>`
/// - `V`: `__subkeyspaceevent@<db>__:<event>|<key>` <- `<fields>`
/// - `I`: `__subkeyspaceitem@<db>__:<key>\n<field>` <- `<event>`, one per
///   field; skipped for keys holding a newline, which would make the channel
///   name ambiguous.
///
/// Nothing is published without fields.
#[inline(never)]
pub fn notify_subkey_event_sync_in_db<F: AsRef<[u8]>>(
    router: &Router,
    db_id: usize,
    event_type: u32,
    event: &str,
    key: &[u8],
    fields: &[F],
) {
    let flags = NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed);
    if flags & NOTIFY_SUBKEY_CHANNELS == 0 || flags & event_type == 0 || fields.is_empty() {
        return;
    }
    // Each field once (HDEL f f, HSET f a f b), keeping first-seen order.
    let mut uniq: smallvec::SmallVec<[&[u8]; 16]> = smallvec::SmallVec::with_capacity(fields.len());
    if fields.len() <= 16 {
        for f in fields {
            let f = f.as_ref();
            if !uniq.contains(&f) {
                uniq.push(f);
            }
        }
    } else {
        let mut seen: hashbrown::HashSet<&[u8]> = hashbrown::HashSet::with_capacity(fields.len());
        for f in fields {
            let f = f.as_ref();
            if seen.insert(f) {
                uniq.push(f);
            }
        }
    }
    let mut list = Vec::with_capacity(uniq.iter().map(|f| f.len() + 4).sum());
    for (i, f) in uniq.iter().enumerate() {
        if i > 0 {
            list.push(b',');
        }
        push_len_prefixed(&mut list, f);
    }
    let db = db_id.to_string();
    if flags & NOTIFY_SUBKEYSPACE != 0 {
        let mut channel = Vec::with_capacity(20 + key.len());
        channel.extend_from_slice(b"__subkeyspace@");
        channel.extend_from_slice(db.as_bytes());
        channel.extend_from_slice(b"__:");
        channel.extend_from_slice(key);
        let mut msg = Vec::with_capacity(event.len() + 1 + list.len());
        msg.extend_from_slice(event.as_bytes());
        msg.push(b'|');
        msg.extend_from_slice(&list);
        publish_notification(router, &channel, &msg);
    }
    if flags & NOTIFY_SUBKEYEVENT != 0 {
        let mut channel = Vec::with_capacity(20 + event.len());
        channel.extend_from_slice(b"__subkeyevent@");
        channel.extend_from_slice(db.as_bytes());
        channel.extend_from_slice(b"__:");
        channel.extend_from_slice(event.as_bytes());
        let mut msg = Vec::with_capacity(key.len() + 8 + list.len());
        push_len_prefixed(&mut msg, key);
        msg.push(b'|');
        msg.extend_from_slice(&list);
        publish_notification(router, &channel, &msg);
    }
    if flags & NOTIFY_SUBKEYSPACEEVENT != 0 {
        let mut channel = Vec::with_capacity(26 + event.len() + key.len());
        channel.extend_from_slice(b"__subkeyspaceevent@");
        channel.extend_from_slice(db.as_bytes());
        channel.extend_from_slice(b"__:");
        channel.extend_from_slice(event.as_bytes());
        channel.push(b'|');
        channel.extend_from_slice(key);
        publish_notification(router, &channel, &list);
    }
    if flags & NOTIFY_SUBKEYSPACEITEM != 0 && !key.contains(&b'\n') {
        let mut channel = Vec::with_capacity(26 + key.len());
        channel.extend_from_slice(b"__subkeyspaceitem@");
        channel.extend_from_slice(db.as_bytes());
        channel.extend_from_slice(b"__:");
        channel.extend_from_slice(key);
        channel.push(b'\n');
        let prefix = channel.len();
        for f in &uniq {
            channel.truncate(prefix);
            channel.extend_from_slice(f);
            publish_notification(router, &channel, event.as_bytes());
        }
    }
}

/// `event` on hash `key` that touched `fields`: the keyspace event, then
/// the subkey events. Callers pass no fields when
/// [`subkey_notify_enabled`] is off.
#[inline(never)]
pub fn notify_hash_fields_event<F: AsRef<[u8]>>(event: &str, key: &[u8], fields: &[F]) {
    notify_keyspace_event(NOTIFY_HASH, event, key);
    notify_subkey_event(NOTIFY_HASH, event, key, fields);
}

pub fn notify_set_key_events(router: &Router, prev_kind: &str, new_kind: &str, key: &[u8]) {
    if prev_kind == "none" {
        notify_keyspace_event_sync(router, NOTIFY_NEW, "new", key);
    } else {
        notify_keyspace_event_sync(router, NOTIFY_OVERWRITTEN, "overwritten", key);
        if prev_kind != new_kind {
            notify_keyspace_event_sync(router, NOTIFY_TYPE_CHANGED, "type_changed", key);
        }
    }
}

pub fn notify_set_key_events_local(prev_kind: &str, new_kind: &str, key: &[u8]) {
    if prev_kind == "none" {
        notify_keyspace_event(NOTIFY_NEW, "new", key);
    } else {
        notify_keyspace_event(NOTIFY_OVERWRITTEN, "overwritten", key);
        if prev_kind != new_kind {
            notify_keyspace_event(NOTIFY_TYPE_CHANGED, "type_changed", key);
        }
    }
}

/// How long `publish_sync` / `spublish_sync` wait for other shards to report
/// their receiver counts. They run inside synchronous code (Lua scripts,
/// batched commands) that holds the shard thread, so they must not block on
/// another shard indefinitely: two shards publishing to each other from
/// scripts at the same time used to deadlock the whole server. Delivery does
/// not depend on the wait (the message is already in the remote mailbox);
/// only the returned count can come up short when a receiving shard is
/// itself stuck in synchronous code for longer than this.
pub(crate) const SYNC_PUBLISH_COUNT_WAIT: std::time::Duration = std::time::Duration::from_millis(1);

/// Sums the receiver counts that arrive within [`SYNC_PUBLISH_COUNT_WAIT`].
pub(crate) fn collect_publish_counts(mut pending: Vec<flume::Receiver<usize>>) -> usize {
    let deadline = std::time::Instant::now() + SYNC_PUBLISH_COUNT_WAIT;
    let mut count = 0;
    while !pending.is_empty() {
        pending.retain(|rx| match rx.try_recv() {
            Ok(c) => {
                count += c;
                false
            }
            Err(flume::TryRecvError::Empty) => true,
            Err(flume::TryRecvError::Disconnected) => false,
        });
        if pending.is_empty() || std::time::Instant::now() >= deadline {
            break;
        }
        // The replying shard may share this core when threads > cores.
        std::thread::yield_now();
    }
    count
}

/// Error for a command issued by a script that touches a key this shard does
/// not own. Scripts run synchronously against the local shard's data only,
/// so such a command would silently read or write the wrong shard (a key
/// written there is invisible to normal commands). Like Redis Cluster, reject
/// it instead.
pub const SCRIPT_NON_LOCAL_KEY_ERR: &str = "ERR Script attempted to access a non local key: \
     pass every key the script uses in KEYS, and use hash tags so they all map to one shard";

pub fn script_touches_non_local_key(cmd: &Command) -> bool {
    CURRENT_ROUTER.with(|cr| {
        let Some(router) = cr.borrow().as_ref().cloned() else {
            return false;
        };
        if router.num_shards <= 1 {
            return false;
        }
        let mut non_local = false;
        for_each_cmd_key(cmd, |k| {
            non_local |= router.target_shard(k) != router.shard_id;
        });
        non_local
    })
}

/// The shard of the first key `cmd` touches that this shard does not own.
pub fn script_non_local_target(cmd: &Command) -> Option<usize> {
    CURRENT_ROUTER.with(|cr| {
        let router = cr.borrow().as_ref().cloned()?;
        if router.num_shards <= 1 {
            return None;
        }
        let mut target = None;
        for_each_cmd_key(cmd, |k| {
            let shard = router.target_shard(k);
            if target.is_none() && shard != router.shard_id {
                target = Some(shard);
            }
        });
        target
    })
}

/// Sends a PUBLISH / SPUBLISH (`name`) to this server's replicas, as Redis
/// does, so their subscribers get the message too. Not to the AOF: a
/// message is not data. A replica applying it from its master passes it on
/// to its own replicas the same way.
pub(crate) fn propagate_publish(name: &[u8], channel: &[u8], message: &[u8]) {
    CURRENT_ROUTER.with(|cr| {
        if let Some(router) = cr.borrow().as_ref()
            && crate::replication::has_connected_replicas(router.base_port)
        {
            let mut bytes = Vec::with_capacity(channel.len() + message.len() + 32);
            write_resp_command(&mut bytes, &[name, channel, message]);
            crate::replication::propagate_shard_bytes(router.base_port, router.shard_id, &bytes);
        }
    });
}

pub fn publish_sync(channel: &[u8], message: &[u8]) -> usize {
    CURRENT_ROUTER.with(|cr| {
        if let Some(router) = cr.borrow().as_ref() {
            let count = router.pubsub.borrow().publish(channel, message);
            let mut pending = Vec::new();
            for (sid, sender) in router.senders.iter().enumerate() {
                if sid != router.shard_id && router.presence_table.is_shard_interested(sid, channel)
                {
                    let (tx, rx) = flume::bounded(1);
                    if sender
                        .send(ShardMessage::Publish {
                            channel: Bytes::copy_from_slice(channel),
                            message: Bytes::copy_from_slice(message),
                            responder: tx,
                        })
                        .is_ok()
                    {
                        pending.push(rx);
                    }
                }
            }
            count + collect_publish_counts(pending)
        } else {
            0
        }
    })
}

pub fn spublish_sync(channel: &[u8], message: &[u8]) -> usize {
    CURRENT_ROUTER.with(|cr| {
        if let Some(router) = cr.borrow().as_ref() {
            let target_shard = router.target_shard(channel);
            if target_shard == router.shard_id {
                router.pubsub.borrow().spublish(channel, message)
            } else {
                let (tx, rx) = flume::bounded(1);
                if router.senders[target_shard]
                    .send(ShardMessage::Spublish {
                        channel: Bytes::copy_from_slice(channel),
                        message: Bytes::copy_from_slice(message),
                        responder: tx,
                    })
                    .is_ok()
                {
                    collect_publish_counts(vec![rx])
                } else {
                    0
                }
            }
        } else {
            0
        }
    })
}

/// HEXPIRE & co: one event, `hdel` if a past time deleted fields (then
/// `del` if the hash went), else `hexpire` if any deadline was set (Redis).
/// The subkey events list the fields with that result.
#[inline(never)]
pub(crate) fn notify_hexpire_result(db: &mut ShardDb, key: &[u8], fields: &[Bytes], res: &[i64]) {
    let subkeys = subkey_notify_enabled(NOTIFY_HASH);
    let with_code = |code: i64| -> smallvec::SmallVec<[&[u8]; 16]> {
        if !subkeys {
            return smallvec::SmallVec::new();
        }
        fields
            .iter()
            .zip(res)
            .filter(|(_, c)| **c == code)
            .map(|(f, _)| f.as_ref())
            .collect()
    };
    if res.contains(&2) {
        notify_hash_event_then_del(db, key, "hdel", &with_code(2));
    } else if res.contains(&1) {
        notify_hash_fields_event("hexpire", key, &with_code(1));
    }
}

/// `event` on hash `key` (subkey events for `fields`), then `del` if it
/// was an `hdel` or `hexpired` that emptied it.
#[inline(never)]
pub(crate) fn notify_hash_event_then_del<F: AsRef<[u8]>>(
    db: &mut ShardDb,
    key: &[u8],
    event: &str,
    fields: &[F],
) {
    notify_hash_fields_event(event, key, fields);
    if event == "hdel" || event == "hexpired" {
        notify_del_if_gone(db, key);
    }
}

/// What the HDEL of `fields` about to run reports: its event, and with
/// subkey notifications on, the fields it deletes. A read-only replica
/// reports `hexpired` for its master's HDEL of fields already past their
/// deadline: that is how their expiry reaches it.
#[inline(never)]
pub(crate) fn hdel_event_and_fields(
    db: &mut ShardDb,
    key: &[u8],
    fields: &[Bytes],
) -> (&'static str, Vec<Bytes>) {
    if NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed) == 0 {
        return ("hdel", Vec::new());
    }
    let event = if !db.table.hash_field_expires.is_empty()
        && crate::replication::hide_expired_keys()
        && db.table.hash_fields_all_past_deadline(key, fields)
    {
        "hexpired"
    } else {
        "hdel"
    };
    let present = if subkey_notify_enabled(NOTIFY_HASH) {
        db.table.hash_fields_present(key, fields)
    } else {
        Vec::new()
    };
    (event, present)
}

/// `del` for `key` if it no longer exists.
#[inline(never)]
pub(crate) fn notify_del_if_gone(db: &mut ShardDb, key: &[u8]) {
    if !db.exists(key) {
        notify_keyspace_event(NOTIFY_GENERIC, "del", key);
    }
}

/// HSETEX that set its fields: `hset`, then the deadline's event, `hexpire`,
/// or for a time already passed `hdel` (+ `del`): the fields are gone. The
/// subkey events list all the fields set.
#[inline(never)]
pub(crate) fn notify_hsetex_applied(
    db: &mut ShardDb,
    key: &[u8],
    expire: &crate::resp::HFieldExpireOpt,
    pairs: &[(Bytes, Bytes)],
) {
    let fields: smallvec::SmallVec<[&[u8]; 16]> = if subkey_notify_enabled(NOTIFY_HASH) {
        pairs.iter().map(|(f, _)| f.as_ref()).collect()
    } else {
        smallvec::SmallVec::new()
    };
    notify_hash_fields_event("hset", key, &fields);
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    let past = match expire {
        crate::resp::HFieldExpireOpt::ExMs(ms) => Some(*ms <= 0),
        crate::resp::HFieldExpireOpt::ExAtMs(ms) => Some(*ms <= now_ms),
        _ => None,
    };
    match past {
        Some(true) => notify_hash_event_then_del(db, key, "hdel", &fields),
        Some(false) => notify_hash_fields_event("hexpire", key, &fields),
        None => {}
    }
}

/// HPERSIST that removed deadlines: `hpersist`, the subkey events listing
/// the fields that lost theirs.
#[inline(never)]
pub(crate) fn notify_hpersist_result(key: &[u8], fields: &[Bytes], res: &[i64]) {
    let persisted: smallvec::SmallVec<[&[u8]; 16]> = if subkey_notify_enabled(NOTIFY_HASH) {
        fields
            .iter()
            .zip(res)
            .filter(|(_, c)| **c == 1)
            .map(|(f, _)| f.as_ref())
            .collect()
    } else {
        smallvec::SmallVec::new()
    };
    notify_hash_fields_event("hpersist", key, &persisted);
}

/// HSET / HMSET: `hset`, the subkey events listing every field given.
#[inline(never)]
pub(crate) fn notify_hset_fields(key: &[u8], pairs: &[(Bytes, Bytes)]) {
    if subkey_notify_enabled(NOTIFY_HASH) {
        let fields: smallvec::SmallVec<[&[u8]; 16]> =
            pairs.iter().map(|(f, _)| f.as_ref()).collect();
        notify_hash_fields_event("hset", key, &fields);
    } else {
        notify_keyspace_event(NOTIFY_HASH, "hset", key);
    }
}

/// How a deletion the server makes on its own (SET with a past expiry,
/// RESTORE of an expired key, SPOP of a whole set) is replicated: DEL, or
/// UNLINK under `lazyfree-lazy-server-del`, as in Redis.
pub(crate) fn server_del_cmd(key: &Bytes) -> Command {
    let keys = smallvec![key.clone()];
    if crate::table::LAZYFREE_LAZY_SERVER_DEL.load(Ordering::Relaxed) {
        Command::Unlink(keys)
    } else {
        Command::Del(keys)
    }
}
