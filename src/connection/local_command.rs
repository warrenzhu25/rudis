use super::*;
use crate::errors;
use std::sync::atomic::Ordering;

mod agent;
mod bitmap;
mod connection;
mod crdt;
mod geo;
mod hash;
mod hyperloglog;
mod json;
pub(super) mod keys;
mod list;
pub(super) mod other;
mod probabilistic;
pub(super) mod scripting;
mod search;
pub(super) mod server;
mod set;
pub(super) mod stream;
pub(super) mod string;
mod vector;
mod zset;

pub fn execute_local_command(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    aof: Option<&RefCell<crate::aof::AofWriter>>,
) -> bool {
    db.select_db(CURRENT_DB.get());
    db.hydrate_cmd_keys(cmd);
    if crate::shard::aof_image_active() {
        aof_image_before_command(db, cmd, |_| true);
    }
    // The client this command runs for, 0 for internal work (replication,
    // expiry, eviction); the connection path and shard batches set it.
    let cid = CURRENT_CLIENT_ID.get();
    let changelog = ChangeLog {
        aof,
        port: db.port,
        shard_id: db.shard_id,
        cid,
    };
    struct ReadTrackGuard<'a> {
        port: u16,
        cid: u64,
        cmd: &'a Command,
    }
    impl<'a> Drop for ReadTrackGuard<'a> {
        fn drop(&mut self) {
            if self.cid != 0 && HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                for_each_read_key(self.cmd, |k| record_client_read(self.port, self.cid, k));
            }
        }
    }
    let _read_track_guard = ReadTrackGuard {
        port: db.port,
        cid,
        cmd,
    };
    // Tiered values dropped by the command are reclaimed after it, on every
    // exit path; the body is a closure so its early `return`s land here
    // (this used to be a drop guard holding a raw pointer to `db`).
    #[allow(clippy::redundant_closure_call)]
    let ret = (|| -> bool {
        // GET and MGET read through counting table accessors; probe the keys of
        // the other read commands for INFO keyspace_hits / keyspace_misses.
        if !matches!(cmd, Command::Get(_) | Command::Mget(_)) {
            for_each_read_key(cmd, |k| {
                crate::server_stats::note_key_lookup(db.table.key_is_live(k))
            });
        }
        match cmd {
            Command::Get(key) => {
                match db.get_checked(key) {
                    Ok(Some(v)) => {
                        write_resp_bulk(out, &v);
                    }
                    Ok(None) => {
                        write_resp_null(out);
                    }
                    Err(err) => write_resp_err(out, err),
                }
                false
            }
            Command::Getex {
                key,
                expire_in,
                persist,
            } => {
                let val = match db.get_checked(key.as_ref()) {
                    Ok(val) => val,
                    Err(err) => {
                        write_resp_err(out, err);
                        return false;
                    }
                };
                match val {
                    Some(v) => {
                        let ttl_change = if *persist {
                            db.persist(key.as_ref())
                                .then(|| ("persist", Command::Persist(key.clone())))
                        } else if let Some(exp) = expire_in {
                            let opts = crate::resp::ExpireOptions::default();
                            db.expire(key.as_ref(), *exp, opts).then(|| {
                                let cmd = Command::Expire {
                                    key: key.clone(),
                                    duration: *exp,
                                    opts,
                                };
                                ("expire", cmd)
                            })
                        } else {
                            None
                        };
                        if let Some((event, change)) = ttl_change {
                            changelog.record(&change);
                            if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                touch_watched_key(db.port, key.as_ref());
                            }
                            if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                notify_key_invalidation(db.port, key.as_ref(), 0);
                            }
                            notify_keyspace_event(NOTIFY_GENERIC, event, key);
                        }
                        write_resp_bulk(out, &v);
                    }
                    None => {
                        write_resp_null(out);
                    }
                }
                false
            }
            Command::Mget(keys) => {
                write_resp_array_header(out, keys.len());
                for k in keys {
                    match db.get(k) {
                        Some(v) => write_resp_bulk(out, &v),
                        None => write_resp_null(out),
                    }
                }
                false
            }
            Command::Set {
                key,
                value,
                expire_in,
                condition,
                get,
                keepttl,
                past_expired,
            } => {
                // While re-applying writes (AOF load, from the master) nothing
                // expires, like Redis: a past EXAT/PXAT (as a rewritten AOF
                // stores TTLs) keeps the key with its passed deadline instead
                // of deleting it, so later writes to it (PERSIST, APPEND...)
                // apply as they did originally.
                let replay_past = *past_expired && access_expired_allowed();
                let past_expired = &(*past_expired && !replay_past);
                let passed_deadline = Some(std::time::Duration::ZERO);
                let expire_in = if replay_past {
                    &passed_deadline
                } else {
                    expire_in
                };
                // The old value only for GET and the IF* conditions: a plain
                // SET read it too (unpacking it, and counting a keyspace hit
                // or miss as GET does).
                let needs_current = *get
                    || matches!(
                        condition,
                        crate::resp::SetCondition::Ifeq(_)
                            | crate::resp::SetCondition::Ifne(_)
                            | crate::resp::SetCondition::Ifdeq(_)
                            | crate::resp::SetCondition::Ifdne(_)
                    );
                let current_val = if needs_current {
                    match db.table.get(key) {
                        Ok(val) => val,
                        Err(err) => {
                            write_resp_err(out, err);
                            return false;
                        }
                    }
                } else {
                    None
                };

                let exists = db.exists(key);
                let condition_met = match condition {
                    crate::resp::SetCondition::None => true,
                    crate::resp::SetCondition::Nx => !exists,
                    crate::resp::SetCondition::Xx => exists,
                    crate::resp::SetCondition::Ifeq(expected) => {
                        current_val.as_deref() == Some(expected.as_ref())
                    }
                    crate::resp::SetCondition::Ifne(expected) => match &current_val {
                        None => true,
                        Some(val) => val != expected.as_ref(),
                    },
                    crate::resp::SetCondition::Ifdeq(expected_digest) => match &current_val {
                        None => false,
                        Some(val) => {
                            if expected_digest.len() != 16
                                || !expected_digest.iter().all(|b| b.is_ascii_hexdigit())
                            {
                                write_resp_err(
                                    out,
                                    "ERR digest must be exactly 16 hexadecimal characters",
                                );
                                return false;
                            }
                            let d = crate::table::compute_digest(val);
                            d.eq_ignore_ascii_case(&String::from_utf8_lossy(expected_digest))
                        }
                    },
                    crate::resp::SetCondition::Ifdne(expected_digest) => match &current_val {
                        None => true,
                        Some(val) => {
                            if expected_digest.len() != 16
                                || !expected_digest.iter().all(|b| b.is_ascii_hexdigit())
                            {
                                write_resp_err(
                                    out,
                                    "ERR digest must be exactly 16 hexadecimal characters",
                                );
                                return false;
                            }
                            let d = crate::table::compute_digest(val);
                            !d.eq_ignore_ascii_case(&String::from_utf8_lossy(expected_digest))
                        }
                    },
                };

                if !condition_met {
                    if *get {
                        if let Some(v) = current_val {
                            out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                            out.extend_from_slice(&v);
                            out.extend_from_slice(b"\r\n");
                        } else {
                            write_resp_null(out);
                        }
                    } else {
                        write_resp_null(out);
                    }
                    return false;
                }

                if *past_expired {
                    crate::table::inc_expired_keys();
                    if exists {
                        db.del(key);
                        // Logged as the deletion: the SET itself would be
                        // encoded without its (past) expiry, and replicas
                        // and AOF reloads would keep the key for good.
                        changelog.record(&server_del_cmd(key));
                    }
                    if *get {
                        if let Some(v) = current_val {
                            out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                            out.extend_from_slice(&v);
                            out.extend_from_slice(b"\r\n");
                        } else {
                            write_resp_null(out);
                        }
                    } else {
                        out.extend_from_slice(b"+OK\r\n");
                    }
                    return false;
                }

                let prev_kind = db.type_of(key.as_ref());
                db.set_extended(key.clone(), value.clone(), *expire_in, *keepttl);
                if replay_past {
                    // `now + 0` rounds to the nearest stored millisecond, so
                    // it can sit just in the future; pin it clearly passed.
                    db.table
                        .expire(key.as_ref(), std::time::Duration::ZERO, Default::default());
                }
                changelog.record(cmd);
                notify_set_key_events_local(prev_kind, "string", key);
                notify_keyspace_event(NOTIFY_STRING, "set", key);
                notify_stream_or_defer(db, key);
                if expire_in.is_some() {
                    notify_keyspace_event(NOTIFY_GENERIC, "expire", key);
                }

                if *get {
                    if let Some(v) = current_val {
                        out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                        out.extend_from_slice(&v);
                        out.extend_from_slice(b"\r\n");
                    } else {
                        write_resp_null(out);
                    }
                } else {
                    out.extend_from_slice(b"+OK\r\n");
                }
                false
            }
            Command::Mset(pairs) => {
                for (k, v) in pairs {
                    db.set(k.clone(), v.clone(), None);
                }
                changelog.record(cmd);
                for (k, _) in pairs {
                    notify_keyspace_event(NOTIFY_STRING, "set", k);
                }
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::Msetex { .. } => string::exec_msetex(cmd, db, out, changelog),
            Command::Lcs { .. } => string::exec_lcs(cmd, db, out),
            Command::Del(keys) | Command::Unlink(keys) => {
                let is_unlink = matches!(cmd, Command::Unlink(_));
                if keys.len() == 1 {
                    let lazy = is_unlink && db.table.is_lazyfree_worthy(&keys[0]);
                    let deleted = db.del(&keys[0]);
                    if deleted {
                        if lazy {
                            crate::table::add_lazyfreed_objects(1);
                            crate::allocator::flush_thread_cache();
                        }
                        db.delete_document_local(&String::from_utf8_lossy(&keys[0]));
                        crate::search::delete_document_hook(&String::from_utf8_lossy(&keys[0]));
                        changelog.record(cmd);
                        notify_keyspace_event(NOTIFY_GENERIC, "del", &keys[0]);
                        notify_stream_or_defer(db, &keys[0]);
                        out.extend_from_slice(b":1\r\n");
                    } else {
                        out.extend_from_slice(b":0\r\n");
                    }
                    return false;
                }
                let mut count = 0usize;
                let mut any_lazy = false;
                for k in keys {
                    let lazy = is_unlink && db.table.is_lazyfree_worthy(k);
                    if db.del(k) {
                        count += 1;
                        if lazy {
                            crate::table::add_lazyfreed_objects(1);
                            any_lazy = true;
                        }
                        db.delete_document_local(&String::from_utf8_lossy(k));
                        crate::search::delete_document_hook(&String::from_utf8_lossy(k));
                        notify_keyspace_event(NOTIFY_GENERIC, "del", k);
                        notify_stream_or_defer(db, k);
                    }
                }
                if any_lazy {
                    crate::allocator::flush_thread_cache();
                }
                if count > 0 {
                    changelog.record(cmd);
                }
                write_resp_integer(out, count as i64);
                false
            }
            Command::Exists(keys) => {
                if keys.len() == 1 {
                    let exists = db.exists(&keys[0]);
                    out.extend_from_slice(if exists { b":1\r\n" } else { b":0\r\n" });
                    return false;
                }
                let mut count = 0usize;
                for k in keys {
                    if db.exists(k) {
                        count += 1;
                    }
                }
                write_resp_integer(out, count as i64);
                false
            }
            Command::IncrBy(key, delta, _) => {
                match db.incr_by_slice(key.as_ref(), *delta) {
                    Ok(val) => {
                        changelog.record(cmd);
                        notify_keyspace_event(NOTIFY_STRING, "incrby", key);
                        write_resp_integer(out, val);
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Expire {
                key,
                duration,
                opts,
            } => {
                let res = db.expire(key, *duration, *opts);
                if res {
                    changelog.record(cmd);
                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                        touch_watched_key(db.port, key.as_ref());
                    }
                    if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                        notify_key_invalidation(db.port, key.as_ref(), 0);
                    }
                    notify_keyspace_event(NOTIFY_GENERIC, "expire", key);
                    out.extend_from_slice(b":1\r\n");
                } else {
                    out.extend_from_slice(b":0\r\n");
                }
                false
            }
            Command::Persist(..) => keys::exec_persist(cmd, db, out, changelog),
            Command::Ttl(key, in_millis) => {
                let res = db.ttl(key, *in_millis);
                write_resp_integer(out, res);
                false
            }
            Command::Hset { key, fields } => {
                match db.hset_slice_fast(key, fields) {
                    Ok(count) => {
                        changelog.record(cmd);
                        notify_hset_fields(key, fields);
                        if db.has_search_indices() || crate::search::has_active_search_indices() {
                            reindex_hash_for_search(db, key);
                        }
                        write_resp_integer(out, count as i64);
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Himport(sub) => {
                // From a script (connections resolve fieldsets first).
                let set = SCRIPT_FIELDSETS.with(|f| himport_session(&mut f.borrow_mut(), sub, out));
                if let Some(set) = set {
                    execute_local_command(&set, db, out, aof);
                }
                false
            }
            Command::HimportSet { .. } => hash::exec_himport_set(cmd, db, out, changelog),
            Command::Hsetnx { .. } => hash::exec_hsetnx(cmd, db, out, changelog),
            Command::Hmset { .. } => hash::exec_hmset(cmd, db, out, changelog),
            Command::Hget { key, field } => {
                match db.hget(key, field) {
                    Ok(Some(v)) => {
                        out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                        out.extend_from_slice(&v);
                        out.extend_from_slice(b"\r\n");
                    }
                    Ok(None) => {
                        write_resp_null(out);
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Hmget { key, fields } => {
                match db.hmget(key, fields) {
                    Ok(vals) => {
                        write_resp_array_header(out, vals.len());
                        for v in vals {
                            match v {
                                Some(val) => {
                                    out.extend_from_slice(format!("${}\r\n", val.len()).as_bytes());
                                    out.extend_from_slice(&val);
                                    out.extend_from_slice(b"\r\n");
                                }
                                None => {
                                    write_resp_null(out);
                                }
                            }
                        }
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Hdel { .. } => hash::exec_hdel(cmd, db, out, changelog),
            Command::Hexists { .. } => hash::exec_hexists(cmd, db, out),
            Command::Hlen(..) => hash::exec_hlen(cmd, db, out),
            Command::Hgetall(key) => {
                match db.hgetall(key) {
                    Ok(pairs) => {
                        write_resp_map_len(out, pairs.len());
                        for (k, v) in pairs {
                            out.extend_from_slice(format!("${}\r\n", k.len()).as_bytes());
                            out.extend_from_slice(&k);
                            out.extend_from_slice(b"\r\n");
                            out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                            out.extend_from_slice(&v);
                            out.extend_from_slice(b"\r\n");
                        }
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Hkeys(..) => hash::exec_hkeys(cmd, db, out),
            Command::Hvals(..) => hash::exec_hvals(cmd, db, out),
            Command::Hstrlen { .. } => hash::exec_hstrlen(cmd, db, out),
            Command::Hgetdel { .. } => hash::exec_hgetdel(cmd, db, out, changelog),
            // LIST COMMANDS
            Command::Lpush { key, values } => {
                match db.lpush_slice(key.as_ref(), values) {
                    Ok(len) => {
                        changelog.record(cmd);
                        notify_keyspace_event(NOTIFY_LIST, "lpush", key);
                        notify_list_or_defer(db, key);
                        write_resp_integer(out, len as i64);
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Rpush { key, values } => {
                match db.rpush_slice_fast(key, values) {
                    Ok(len) => {
                        changelog.record(cmd);
                        notify_keyspace_event(NOTIFY_LIST, "rpush", key);
                        notify_list_or_defer(db, key);
                        write_resp_integer(out, len as i64);
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Lpushx { .. } => list::exec_lpushx(cmd, db, out, changelog),
            Command::Rpushx { .. } => list::exec_rpushx(cmd, db, out, changelog),
            Command::Lpop { key, count } => {
                if count.is_none() {
                    match db.lpop_one(key.as_ref()) {
                        Ok(Some(v)) => {
                            changelog.record(cmd);
                            notify_keyspace_event(NOTIFY_LIST, "lpop", key);
                            if !db.exists(key) {
                                notify_keyspace_event(NOTIFY_GENERIC, "del", key);
                            }
                            write_resp_bulk(out, &v);
                        }
                        Ok(None) => {
                            write_resp_null(out);
                        }
                        Err(err) => {
                            write_resp_err(out, err);
                        }
                    }
                    return false;
                }
                let n = count.unwrap_or(1);
                match db.lpop(key, n) {
                    Ok(popped) => {
                        if !popped.is_empty() {
                            changelog.record(cmd);
                            notify_keyspace_event(NOTIFY_LIST, "lpop", key);
                            if !db.exists(key) {
                                notify_keyspace_event(NOTIFY_GENERIC, "del", key);
                            }
                        }
                        if !popped.is_empty() {
                            write_resp_array_header(out, popped.len());
                            for v in popped {
                                write_resp_bulk(out, &v);
                            }
                        } else if *count == Some(0) && db.exists(key) {
                            out.extend_from_slice(b"*0\r\n");
                        } else {
                            write_resp_null_array(out);
                        }
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Rpop { key, count } => {
                if count.is_none() {
                    match db.rpop_one(key.as_ref()) {
                        Ok(Some(v)) => {
                            changelog.record(cmd);
                            notify_keyspace_event(NOTIFY_LIST, "rpop", key);
                            if !db.exists(key) {
                                notify_keyspace_event(NOTIFY_GENERIC, "del", key);
                            }
                            write_resp_bulk(out, &v);
                        }
                        Ok(None) => {
                            write_resp_null(out);
                        }
                        Err(err) => {
                            write_resp_err(out, err);
                        }
                    }
                    return false;
                }
                let n = count.unwrap_or(1);
                match db.rpop(key, n) {
                    Ok(popped) => {
                        if !popped.is_empty() {
                            changelog.record(cmd);
                            notify_keyspace_event(NOTIFY_LIST, "rpop", key);
                            if !db.exists(key) {
                                notify_keyspace_event(NOTIFY_GENERIC, "del", key);
                            }
                        }
                        if !popped.is_empty() {
                            write_resp_array_header(out, popped.len());
                            for v in popped {
                                write_resp_bulk(out, &v);
                            }
                        } else if *count == Some(0) && db.exists(key) {
                            out.extend_from_slice(b"*0\r\n");
                        } else {
                            write_resp_null_array(out);
                        }
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Lmpop { .. } => list::exec_lmpop(cmd, db, out, changelog),
            Command::Blmpop { .. } => false,
            Command::Llen(..) => list::exec_llen(cmd, db, out),
            Command::Lindex { .. } => list::exec_lindex(cmd, db, out),
            Command::Lrange { key, start, stop } => {
                if let Err(err) = db.write_lrange_resp(key.as_ref(), *start, *stop, out) {
                    write_resp_err(out, err);
                }
                false
            }
            // SET COMMANDS
            Command::Sadd { key, members } => {
                match db.sadd_slice(key.as_ref(), members) {
                    Ok(added) => {
                        if added > 0 {
                            changelog.record(cmd);
                            notify_keyspace_event(NOTIFY_SET, "sadd", key);
                        }
                        out.extend_from_slice(format!(":{}\r\n", added).as_bytes());
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Srem { key, members } => {
                match db.srem(key, members) {
                    Ok(count) => {
                        if count > 0 {
                            changelog.record(cmd);
                            notify_keyspace_event(NOTIFY_SET, "srem", key);
                            if !db.exists(key) {
                                notify_keyspace_event(NOTIFY_GENERIC, "del", key);
                            }
                        }
                        out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Smembers(key) => {
                match db.smembers(key) {
                    Ok(members) => {
                        write_resp_set_len(out, members.len());
                        for m in members {
                            out.extend_from_slice(format!("${}\r\n", m.len()).as_bytes());
                            out.extend_from_slice(&m);
                            out.extend_from_slice(b"\r\n");
                        }
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Sismember { .. } => set::exec_sismember(cmd, db, out),
            Command::Scard(..) => set::exec_scard(cmd, db, out),
            Command::Spop { .. } => set::exec_spop(cmd, db, out, changelog),
            Command::Sinter(..) => set::exec_sinter(cmd, db, out),
            Command::Sunion(..) => set::exec_sunion(cmd, db, out),
            Command::Sdiff(..) => set::exec_sdiff(cmd, db, out),
            Command::Sinterstore { .. } => set::exec_sinterstore(cmd, db, out, changelog),
            Command::Sunionstore { .. } => set::exec_sunionstore(cmd, db, out, changelog),
            Command::Sdiffstore { .. } => set::exec_sdiffstore(cmd, db, out, changelog),
            Command::Sintercard { keys, limit } => {
                match db.sintercard(keys, *limit) {
                    Ok(card) => write_resp_integer(out, card as i64),
                    Err(err) => write_resp_err(out, err),
                }
                false
            }
            Command::Sunioncard { keys, limit } => {
                match db.sunioncard(keys, *limit) {
                    Ok(card) => write_resp_integer(out, card as i64),
                    Err(err) => write_resp_err(out, err),
                }
                false
            }
            Command::Sdiffcard { keys, limit } => {
                match db.sdiffcard(keys, *limit) {
                    Ok(card) => write_resp_integer(out, card as i64),
                    Err(err) => write_resp_err(out, err),
                }
                false
            }
            // ZSET COMMANDS
            Command::Zadd {
                key,
                elements,
                flags,
            } => {
                match db.zadd_slice_changes(key.as_ref(), elements, *flags) {
                    Ok((count, changed, incr_score)) => {
                        if flags.incr {
                            if incr_score.is_some() {
                                changelog.record(cmd);
                                notify_zset_or_defer(db, key);
                                notify_keyspace_event(NOTIFY_ZSET, "zadd", key);
                            }
                        } else if changed > 0 {
                            // Not `count`: without CH it only counts new
                            // members, and a score update must replicate too.
                            changelog.record(cmd);
                            notify_zset_or_defer(db, key);
                            notify_keyspace_event(NOTIFY_ZSET, "zadd", key);
                        }
                        if flags.incr {
                            if let Some(score) = incr_score {
                                write_resp_score(out, score);
                            } else {
                                write_resp_null(out);
                            }
                        } else {
                            write_resp_integer(out, count as i64);
                        }
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Zrem { key, members } => {
                match db.zrem(key, members) {
                    Ok(count) => {
                        if count > 0 {
                            changelog.record(cmd);
                            notify_keyspace_event(NOTIFY_ZSET, "zrem", key);
                            if !db.exists(key) {
                                notify_keyspace_event(NOTIFY_GENERIC, "del", key);
                            }
                        }
                        out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Zscore { key, member } => {
                match db.zscore(key, member) {
                    Ok(Some(score)) => {
                        write_resp_score(out, score);
                    }
                    Ok(None) => {
                        write_resp_null(out);
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Zcard(..) => zset::exec_zcard(cmd, db, out),
            Command::Zrank { .. } => zset::exec_zrank(cmd, db, out),
            Command::Zrevrank { .. } => zset::exec_zrevrank(cmd, db, out),
            Command::Zcount { .. } => zset::exec_zcount(cmd, db, out),
            Command::Zincrby { .. } => zset::exec_zincrby(cmd, db, out, changelog),
            Command::Zrange { key, opts } => {
                let is_resp3 = CURRENT_CLIENT_RESP3.get();
                if let Err(err) = db.write_zrange_resp(key.as_ref(), opts, is_resp3, out) {
                    write_resp_err(out, err);
                }
                false
            }
            Command::Zrangestore { .. } => zset::exec_zrangestore(cmd, db, out, changelog),
            Command::Zpopmin { .. } => zset::exec_zpopmin(cmd, db, out, changelog),
            Command::Zpopmax { .. } => zset::exec_zpopmax(cmd, db, out, changelog),
            Command::Zmpop { .. } => zset::exec_zmpop(cmd, db, out, changelog),
            Command::Zunionstore { .. } => zset::exec_zunionstore(cmd, db, out, changelog),
            Command::Zinterstore { .. } => zset::exec_zinterstore(cmd, db, out, changelog),
            Command::Zdiffstore { .. } => zset::exec_zdiffstore(cmd, db, out, changelog),
            Command::Zdiff { .. } => zset::exec_zdiff(cmd, db, out),
            Command::Zinter { .. } => zset::exec_zinter(cmd, db, out),
            Command::Zunion { .. } => zset::exec_zunion(cmd, db, out),
            Command::Zintercard { keys, limit } => {
                match db.zintercard(keys, *limit) {
                    Ok(card) => write_resp_integer(out, card as i64),
                    Err(err) => write_resp_err(out, err),
                }
                false
            }
            // GENERIC & DATABASE COMMANDS
            Command::Type(key) => {
                let t = db.type_of(key);
                out.extend_from_slice(format!("+{}\r\n", t).as_bytes());
                false
            }
            Command::Object(..) => keys::exec_object(cmd, db, out),
            Command::Readonly | Command::Readwrite => {
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::Xinfo(..) => stream::exec_xinfo(cmd, db, out),
            Command::XgroupHelp => stream::exec_xgroup_help(out),
            Command::CommandCount => {
                crate::command_info::write_count(out);
                false
            }
            Command::CommandList => {
                crate::command_info::write_list(out, None);
                false
            }
            Command::CommandListFiltered {
                filter_type,
                filter_val,
            } => {
                crate::command_info::write_list(
                    out,
                    Some((filter_type.as_str(), filter_val.as_str())),
                );
                false
            }
            Command::CommandGetkeys(cmd_args) => {
                write_command_getkeys(out, cmd_args);
                false
            }
            Command::CommandGetkeysAndFlags(cmd_args) => {
                write_command_getkeys_and_flags(out, cmd_args);
                false
            }
            Command::CommandInfo(cmds) => {
                crate::command_info::write_info(out, cmds, CURRENT_CLIENT_RESP3.get());
                false
            }
            Command::Dbsize => {
                let n = db.visible_dbsize();
                out.extend_from_slice(format!(":{}\r\n", n).as_bytes());
                false
            }
            Command::KeyspaceStats => {
                let keys = db.dbsize();
                let expires = db.table.num_expires.min(keys);
                out.extend_from_slice(format!("*2\r\n:{}\r\n:{}\r\n", keys, expires).as_bytes());
                false
            }
            Command::Select(..) => connection::exec_select(cmd, db, out),
            Command::Slowlog(..) => server::exec_slowlog(cmd, out),
            Command::Commandlog(args) => {
                crate::slowlog::handle_commandlog(args, out);
                false
            }
            Command::Lolwut(args) => {
                crate::slowlog::handle_lolwut(args, out);
                false
            }
            Command::Sentinel(args) => {
                if !crate::cluster::get_cluster_hub(db.port).handle_sentinel_discovery(args, out) {
                    crate::slowlog::handle_sentinel(args, out);
                }
                false
            }
            Command::Flushdb | Command::Flushall => server::exec_flushdb(cmd, db, out, changelog),
            Command::Swapdb { .. } => server::exec_swapdb(cmd, db, out, changelog),
            Command::Move { .. } => keys::exec_move(cmd, db, out, changelog),
            Command::Touch(keys) => {
                let n = db.touch(keys);
                out.extend_from_slice(format!(":{}\r\n", n).as_bytes());
                false
            }
            Command::Rename { .. } => keys::exec_rename(cmd, db, out, changelog),
            Command::Copy { .. } => keys::exec_copy(cmd, db, out, changelog),
            Command::Setnx { .. } => string::exec_setnx(cmd, db, out, changelog),
            Command::Getset { .. } => string::exec_getset(cmd, db, out, changelog),
            Command::Getdel(..) => string::exec_getdel(cmd, db, out, changelog),
            Command::Append { key, value } => {
                match db.append(key.clone(), value) {
                    Ok(new_len) => {
                        changelog.record(cmd);
                        notify_keyspace_event(NOTIFY_STRING, "append", key);
                        out.extend_from_slice(format!(":{}\r\n", new_len).as_bytes());
                    }
                    Err(err) => {
                        write_resp_err(out, err);
                    }
                }
                false
            }
            Command::Strlen(..) => string::exec_strlen(cmd, db, out),
            Command::Msetnx(..) => string::exec_msetnx(cmd, db, out, changelog),
            Command::Ping(..) => connection::exec_ping(cmd, out),
            Command::Monitor => {
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::CommandDocs(cmds) => {
                crate::command_info::write_docs(out, cmds, CURRENT_CLIENT_RESP3.get());
                false
            }
            Command::Keys(..) => keys::exec_keys(cmd, db, out),
            Command::Scan { .. } => keys::exec_scan(cmd, db, out),
            Command::Randomkey => keys::exec_randomkey(db, out),
            Command::Expiretime(key, in_millis) => {
                let ts = db.expiretime(key, *in_millis);
                write_resp_integer(out, ts);
                false
            }
            Command::Multi => {
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::Exec => {
                out.extend_from_slice(b"-ERR EXEC without MULTI\r\n");
                false
            }
            Command::Discard => {
                out.extend_from_slice(b"-ERR DISCARD without MULTI\r\n");
                false
            }
            Command::Watch(_) | Command::Unwatch => {
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::Setbit { .. } => bitmap::exec_setbit(cmd, db, out, changelog),
            Command::Getbit { .. } => bitmap::exec_getbit(cmd, db, out),
            Command::Bitcount { .. } => bitmap::exec_bitcount(cmd, db, out),
            Command::Bitpos { .. } => bitmap::exec_bitpos(cmd, db, out),
            Command::Bitfield { .. } => bitmap::exec_bitfield(cmd, db, out, changelog),
            Command::Bitop { .. } => bitmap::exec_bitop(cmd, db, out, changelog),
            Command::Pfadd { .. } => hyperloglog::exec_pfadd(cmd, db, out, changelog),
            Command::Pfcount { .. } => hyperloglog::exec_pfcount(cmd, db, out),
            Command::Pfmerge { .. } => hyperloglog::exec_pfmerge(cmd, db, out, changelog),
            Command::PfdebugGetreg(..) => hyperloglog::exec_pfdebug_getreg(cmd, db, out),
            Command::PfdebugEncoding(..) => hyperloglog::exec_pfdebug_encoding(cmd, db, out),
            Command::PfdebugTodense(..) => {
                hyperloglog::exec_pfdebug_todense(cmd, db, out, changelog)
            }
            Command::PfdebugSimd(_) => {
                out.extend_from_slice(b"+enabled\r\n");
                false
            }
            Command::Pfselftest => {
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::Dump(..) => keys::exec_dump(cmd, db, out),
            Command::Restore { .. } => keys::exec_restore(cmd, db, out, changelog),
            Command::Xadd { .. } => stream::exec_xadd(cmd, db, out, changelog),
            Command::Xlen(..) => stream::exec_xlen(cmd, db, out),
            Command::Xrange { .. } => stream::exec_xrange(cmd, db, out),
            Command::Xrevrange { .. } => stream::exec_xrevrange(cmd, db, out),
            Command::Xread { .. } => stream::exec_xread(cmd, db, out),
            Command::Xdel { .. } => stream::exec_xdel(cmd, db, out, changelog),
            Command::Xtrim { .. } => stream::exec_xtrim(cmd, db, out, changelog),
            Command::Xcfgset { .. } => keys::exec_xcfgset(cmd, db, out, changelog),
            Command::Xsetid { .. } => stream::exec_xsetid(cmd, db, out, changelog),
            Command::Xdelex { .. } => keys::exec_xdelex(cmd, db, out, changelog),
            Command::Xidmprecord { .. } => keys::exec_xidmprecord(cmd, db, out, changelog),
            Command::XgroupCreate { .. } => stream::exec_xgroup_create(cmd, db, out, changelog),
            Command::XgroupDestroy { .. } => stream::exec_xgroup_destroy(cmd, db, out, changelog),
            Command::XgroupCreateConsumer { .. } => {
                stream::exec_xgroup_create_consumer(cmd, db, out, changelog)
            }
            Command::XgroupDelConsumer { .. } => {
                stream::exec_xgroup_del_consumer(cmd, db, out, changelog)
            }
            Command::XgroupSetId { .. } => stream::exec_xgroup_set_id(cmd, db, out, changelog),
            Command::Xreadgroup { .. } => stream::exec_xreadgroup(cmd, db, out, changelog),
            Command::Xack { .. } => stream::exec_xack(cmd, db, out, changelog),
            Command::Xackdel { .. } => keys::exec_xackdel(cmd, db, out, changelog),
            Command::Xnack { .. } => keys::exec_xnack(cmd, db, out, changelog),
            Command::Xpending { .. } => stream::exec_xpending(cmd, db, out),
            Command::Hincrby { .. } => hash::exec_hincrby(cmd, db, out, changelog),
            Command::Hincrbyfloat { .. } => hash::exec_hincrbyfloat(cmd, db, out, changelog),
            Command::Hrandfield { .. } => hash::exec_hrandfield(cmd, db, out),
            Command::Hscan { .. } => hash::exec_hscan(cmd, db, out),
            Command::Smismember { .. } => set::exec_smismember(cmd, db, out),
            Command::Srandmember { .. } => set::exec_srandmember(cmd, db, out),
            Command::Smove { .. } => set::exec_smove(cmd, db, out, changelog),
            Command::Sscan { .. } => set::exec_sscan(cmd, db, out),
            Command::Zmscore { .. } => zset::exec_zmscore(cmd, db, out),
            Command::Zrandmember { .. } => zset::exec_zrandmember(cmd, db, out),
            Command::Zremrangebyrank { .. } => zset::exec_zremrangebyrank(cmd, db, out, changelog),
            Command::Zremrangebyscore { .. } => {
                zset::exec_zremrangebyscore(cmd, db, out, changelog)
            }
            Command::Zremrangebylex { .. } => zset::exec_zremrangebylex(cmd, db, out, changelog),
            Command::Zlexcount { .. } => zset::exec_zlexcount(cmd, db, out),
            Command::Zscan { .. } => zset::exec_zscan(cmd, db, out),
            Command::Ltrim { .. } => list::exec_ltrim(cmd, db, out, changelog),
            Command::Lset { .. } => list::exec_lset(cmd, db, out, changelog),
            Command::Lrem { .. } => list::exec_lrem(cmd, db, out, changelog),
            Command::Lpos { .. } => list::exec_lpos(cmd, db, out),
            Command::Linsert { .. } => list::exec_linsert(cmd, db, out, changelog),
            Command::Sort { .. } => keys::exec_sort(cmd, db, out, changelog),
            Command::Lmove { .. } => list::exec_lmove(cmd, db, out, changelog),
            Command::Lmovem { .. } => keys::exec_lmovem(cmd, db, out, changelog),
            Command::Incrbyfloat { key, increment } => {
                match db.incrbyfloat(key.clone(), *increment) {
                    Ok(val) => {
                        // Replicated as SET of the result, as Redis does: a
                        // replica re-adding the float could round differently.
                        let value = Bytes::from(val.to_string());
                        changelog.record(&Command::Set {
                            key: key.clone(),
                            value: value.clone(),
                            expire_in: None,
                            condition: crate::resp::SetCondition::None,
                            get: false,
                            keepttl: true,
                            past_expired: false,
                        });
                        notify_keyspace_event(NOTIFY_STRING, "incrbyfloat", key);
                        write_resp_bulk(out, &value);
                    }
                    Err(err) => {
                        if err.starts_with("ERR") || err.starts_with("WRONGTYPE") {
                            out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
                        } else {
                            write_resp_err(out, err);
                        }
                    }
                }
                false
            }
            Command::Increx { .. } => keys::exec_increx(cmd, db, out, changelog),
            Command::Setrange { .. } => string::exec_setrange(cmd, db, out, changelog),
            Command::Getrange { .. } => string::exec_getrange(cmd, db, out),
            Command::Time => server::exec_time(out),
            Command::Echo(msg) => {
                write_resp_bulk(out, msg);
                false
            }
            Command::JsonSet { .. } => json::exec_json_set(cmd, db, out, changelog),
            Command::JsonGet { .. } => json::exec_json_get(cmd, db, out),
            Command::JsonDel { .. } => json::exec_json_del(cmd, db, out, changelog),
            Command::JsonType { .. } => json::exec_json_type(cmd, db, out),
            Command::JsonNumIncrBy { .. } => json::exec_json_num_incr_by(cmd, db, out, changelog),
            Command::JsonNumMultBy { .. } => json::exec_json_num_mult_by(cmd, db, out, changelog),
            Command::JsonStrAppend { .. } => json::exec_json_str_append(cmd, db, out, changelog),
            Command::JsonStrLen { .. } => json::exec_json_str_len(cmd, db, out),
            Command::JsonArrAppend { .. } => json::exec_json_arr_append(cmd, db, out, changelog),
            Command::JsonArrLen { .. } => json::exec_json_arr_len(cmd, db, out),
            Command::JsonArrPop { .. } => json::exec_json_arr_pop(cmd, db, out, changelog),
            Command::JsonObjKeys { .. } => json::exec_json_obj_keys(cmd, db, out),
            Command::JsonObjLen { .. } => json::exec_json_obj_len(cmd, db, out),
            Command::JsonToggle { .. } => json::exec_json_toggle(cmd, db, out, changelog),
            Command::JsonClear { .. } => json::exec_json_clear(cmd, db, out, changelog),
            Command::Geoadd { .. } => geo::exec_geoadd(cmd, db, out, changelog),
            Command::Geodist { .. } => geo::exec_geodist(cmd, db, out),
            Command::Geopos { .. } => geo::exec_geopos(cmd, db, out),
            Command::Geohash { .. } => geo::exec_geohash(cmd, db, out),
            Command::Georadius { .. } => geo::exec_georadius(cmd, db, out, changelog),
            Command::Georadiusbymember { .. } => {
                geo::exec_georadiusbymember(cmd, db, out, changelog)
            }
            Command::Geosearch { .. } => geo::exec_geosearch(cmd, db, out),
            Command::Geosearchstore { .. } => geo::exec_geosearchstore(cmd, db, out, changelog),
            Command::BfReserve { .. } => probabilistic::exec_bf_reserve(cmd, db, out, changelog),
            Command::BfAdd { .. } => probabilistic::exec_bf_add(cmd, db, out, changelog),
            Command::BfMadd { .. } => probabilistic::exec_bf_madd(cmd, db, out, changelog),
            Command::BfExists { .. } => probabilistic::exec_bf_exists(cmd, db, out),
            Command::BfMexists { .. } => probabilistic::exec_bf_mexists(cmd, db, out),
            Command::BfInfo(..) => probabilistic::exec_bf_info(cmd, db, out),
            Command::CfReserve { .. } => probabilistic::exec_cf_reserve(cmd, db, out, changelog),
            Command::CfAdd { .. } => probabilistic::exec_cf_add(cmd, db, out, changelog),
            Command::CfAddnx { .. } => probabilistic::exec_cf_addnx(cmd, db, out, changelog),
            Command::CfExists { .. } => probabilistic::exec_cf_exists(cmd, db, out),
            Command::CfDel { .. } => probabilistic::exec_cf_del(cmd, db, out, changelog),
            Command::CfInfo(..) => probabilistic::exec_cf_info(cmd, db, out),
            Command::CmsInitbydim { .. } => {
                probabilistic::exec_cms_initbydim(cmd, db, out, changelog)
            }
            Command::CmsInitbyprob {
                key,
                error,
                probability,
            } => {
                db.probabilistic_store.cms_sketches.insert(
                    key.clone(),
                    crate::probabilistic::CountMinSketch::from_prob(*error, *probability),
                );
                changelog.record(cmd);
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::CmsIncrby { .. } => probabilistic::exec_cms_incrby(cmd, db, out, changelog),
            Command::CmsQuery { .. } => probabilistic::exec_cms_query(cmd, db, out),
            Command::CmsInfo(..) => probabilistic::exec_cms_info(cmd, db, out),
            Command::TopkReserve { key, topk } => {
                db.probabilistic_store
                    .topk_trackers
                    .insert(key.clone(), crate::probabilistic::TopK::new(*topk));
                changelog.record(cmd);
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::TopkAdd { .. } => probabilistic::exec_topk_add(cmd, db, out, changelog),
            Command::TopkQuery { .. } => probabilistic::exec_topk_query(cmd, db, out),
            Command::TopkList(..) => probabilistic::exec_topk_list(cmd, db, out),
            Command::TopkInfo(..) => probabilistic::exec_topk_info(cmd, db, out),
            Command::ProbRestore { .. } => {
                probabilistic::exec_prob_restore(cmd, db, out, changelog)
            }
            Command::Memory(..) => server::exec_memory(cmd, db, out),
            Command::Debug(..) => server::exec_debug(cmd, db, out, changelog),
            Command::Digest(..) => keys::exec_digest(cmd, db, out),
            Command::Delex { .. } => keys::exec_delex(cmd, db, out, changelog),
            Command::CrdtSet { key, val } => {
                let ts = db.crdt_set(key.clone(), val.clone());
                changelog.crdt_effect(cmd, || db.crdt_store.register_payload(key));
                let s = format!("+OK {}:{}:{}\r\n", ts.physical_ms, ts.logical, ts.node_id);
                out.extend_from_slice(s.as_bytes());
                false
            }
            Command::CrdtGet(key) => {
                if let Some(v) = db.crdt_get(key) {
                    write_resp_bulk(out, &v);
                } else {
                    write_resp_null(out);
                }
                false
            }
            Command::CrdtDel(..) => crdt::exec_crdt_del(cmd, db, out, changelog),
            Command::CrdtIncrby { .. } => crdt::exec_crdt_incrby(cmd, db, out, changelog),
            Command::CrdtSadd { key, member } => {
                // Even a re-add changes the set: it adds another tag.
                let added = db.crdt_sadd(key.clone(), member.clone());
                changelog.crdt_effect(cmd, || db.crdt_store.set_member_payload(key, member));
                write_resp_integer(out, i64::from(added));
                false
            }
            Command::CrdtSmembers(key) => {
                let members = db.crdt_smembers(key);
                write_resp_array_header(out, members.len());
                for m in members {
                    write_resp_bulk(out, &m);
                }
                false
            }
            Command::CrdtSrem { .. } => crdt::exec_crdt_srem(cmd, db, out, changelog),
            Command::CrdtDump => {
                let payload = db.crdt_dump();
                write_resp_bulk(out, &payload);
                false
            }
            Command::CrdtMerge(..) => crdt::exec_crdt_merge(cmd, db, out, changelog),
            Command::CrdtGc(..) => crdt::exec_crdt_gc(cmd, db, out, changelog),
            Command::SemanticSet { .. } => agent::exec_semantic_set(cmd, db, out, changelog),
            Command::SemanticGet { .. } => agent::exec_semantic_get(cmd, db, out),
            Command::SemanticDel { namespace, ids } => {
                let removed = db.semantic_del(namespace, ids);
                if removed > 0 {
                    changelog.record(cmd);
                }
                write_resp_integer(out, removed as i64);
                false
            }
            Command::SemanticFlush(namespace) => {
                db.semantic_flush(namespace);
                changelog.record(cmd);
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::SemanticInfo(..) => agent::exec_semantic_info(cmd, db, out),
            Command::AgentMemAdd { .. } => agent::exec_agent_mem_add(cmd, db, out, changelog),
            Command::AgentMemContext { .. } => agent::exec_agent_mem_context(cmd, db, out),
            Command::AgentMemCompact { .. } => {
                agent::exec_agent_mem_compact(cmd, db, out, changelog)
            }
            Command::AgentMemInfo(..) => agent::exec_agent_mem_info(cmd, db, out),
            Command::AgentMemClear(session) => {
                let cleared = db.agent_mem_clear(session);
                if cleared {
                    changelog.record(cmd);
                }
                write_resp_integer(out, i64::from(cleared));
                false
            }
            Command::LlmQuotaReserve { .. } => agent::exec_llm_quota_reserve(cmd, db, out),
            Command::LlmQuotaSettle {
                key,
                reservation_id,
                actual_tokens,
            } => {
                let (found, delta) = db.llm_quota_settle(key, *reservation_id, *actual_tokens);
                write_resp_array_header(out, 2);
                write_resp_integer(out, i64::from(found));
                write_resp_integer(out, delta);
                false
            }
            Command::LlmQuotaInfo(..) => agent::exec_llm_quota_info(cmd, db, out),
            Command::AgentCheckpointPut { .. } => {
                agent::exec_agent_checkpoint_put(cmd, db, out, changelog)
            }
            Command::AgentCheckpointGet { .. } => agent::exec_agent_checkpoint_get(cmd, db, out),
            Command::AgentCheckpointHistory { .. } => {
                agent::exec_agent_checkpoint_history(cmd, db, out)
            }
            Command::AgentToolClaim { .. } => agent::exec_agent_tool_claim(cmd, db, out, changelog),
            Command::AgentToolComplete {
                key,
                call_id,
                output,
                ttl_ms,
            } => {
                let created =
                    db.agent_tool_complete(key.clone(), call_id.clone(), output.clone(), *ttl_ms);
                changelog.record(cmd);
                write_resp_integer(out, i64::from(created));
                false
            }
            Command::Vadd { .. } => vector::exec_vadd(cmd, db, out, changelog),
            Command::Vquery { .. } => vector::exec_vquery(cmd, db, out),
            Command::Vdist { .. } => vector::exec_vdist(cmd, db, out),
            Command::Vsim { .. } => vector::exec_vsim(cmd, db, out),
            Command::Vdel { .. } => vector::exec_vdel(cmd, db, out, changelog),
            Command::Vinfo(..) => vector::exec_vinfo(cmd, db, out),
            Command::Vcard(..) => vector::exec_vcard(cmd, db, out),
            Command::Vdim(..) => vector::exec_vdim(cmd, db, out),
            Command::Vemb { .. } => vector::exec_vemb(cmd, db, out),
            Command::Vlinks { .. } => vector::exec_vlinks(cmd, db, out),
            Command::Vrandmember { .. } => vector::exec_vrandmember(cmd, db, out),
            Command::Vsetattr { .. } => vector::exec_vsetattr(cmd, db, out, changelog),
            Command::Vgetattr { .. } => vector::exec_vgetattr(cmd, db, out),
            Command::Vismember { .. } => vector::exec_vismember(cmd, db, out),
            Command::Latency(sub) => {
                write_latency_response(sub, out);
                false
            }
            Command::PubsubHelp => other::exec_pubsub_help(out),
            Command::FunctionStats => scripting::exec_function_stats(db, out),
            Command::Hexpire { .. } => hash::exec_hexpire(cmd, db, out, changelog),
            Command::Httl { .. } => hash::exec_httl(cmd, db, out),
            Command::Hpersist { .. } => hash::exec_hpersist(cmd, db, out, changelog),
            Command::Hgetex { .. } => hash::exec_hgetex(cmd, db, out, changelog),
            Command::Hsetex { .. } => hash::exec_hsetex(cmd, db, out, changelog),
            Command::Xclaim { .. } => stream::exec_xclaim(cmd, db, out, changelog),
            Command::Xautoclaim { .. } => stream::exec_xautoclaim(cmd, db, out, changelog),
            Command::FunctionLoad { .. } => scripting::exec_function_load(cmd, out, changelog),
            Command::FunctionDelete(lib) => {
                if crate::scripting::delete_function(lib) {
                    changelog.record(cmd);
                    out.extend_from_slice(b"+OK\r\n");
                } else {
                    write_resp_err(out, "ERR Library not found");
                }
                false
            }
            Command::FunctionFlush => {
                crate::scripting::flush_functions();
                changelog.record(cmd);
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            Command::FunctionRestore { .. } => {
                scripting::exec_function_restore(cmd, out, changelog)
            }
            Command::FtCreate { .. } => search::exec_ft_create(cmd, db, out, changelog),
            Command::FtAlter { .. } => search::exec_ft_alter(cmd, db, out, changelog),
            Command::FtDropIndex { .. } => search::exec_ft_drop_index(cmd, db, out, changelog),
            Command::FunctionKill => {
                out.extend_from_slice(b"+OK\r\n");
                false
            }
            // From a script, or a replica applying its master's stream.
            Command::Publish { channel, message } => {
                propagate_publish(b"PUBLISH", channel, message);
                let count = publish_sync(channel.as_ref(), message.as_ref());
                write_resp_integer(out, count as i64);
                false
            }
            Command::Spublish { channel, message } => {
                propagate_publish(b"SPUBLISH", channel, message);
                let count = spublish_sync(channel.as_ref(), message.as_ref());
                write_resp_integer(out, count as i64);
                false
            }
            Command::Unknown(..) => other::exec_unknown(cmd, out),
            Command::Wait { .. } => {
                out.extend_from_slice(b":0\r\n");
                false
            }
            Command::WaitAof { .. } => {
                out.extend_from_slice(b"*2\r\n:0\r\n:0\r\n");
                false
            }
            Command::Quit => {
                out.extend_from_slice(b"+OK\r\n");
                true
            }
            _ => false,
        }
    })();
    db.drain_dropped_tier();
    ret
}

/// Where `execute_local_command` reports a change: the AOF, the replicas and
/// the clients watching or tracking the changed keys.
#[derive(Clone, Copy)]
pub(super) struct ChangeLog<'a> {
    pub(super) aof: Option<&'a RefCell<crate::aof::AofWriter>>,
    pub(super) port: u16,
    pub(super) shard_id: usize,
    /// The client the command runs for (0 for internal work), which its
    /// own tracking invalidations skip.
    pub(super) cid: u64,
}

impl ChangeLog<'_> {
    /// Records `changed`: invalidates its keys for WATCH and client
    /// tracking, and logs it to the AOF and the replicas (reporting a change
    /// `command_to_resp` cannot encode, which would never reach them).
    #[inline]
    pub(super) fn record(self, changed: &Command) {
        self.record_with(changed, true);
    }

    #[inline]
    fn record_with(self, changed: &Command, warn: bool) {
        if HAS_WATCHED_KEYS.load(Ordering::Relaxed) || HAS_TRACKING_CLIENTS.load(Ordering::Relaxed)
        {
            for_each_cmd_key(changed, |k| {
                notify_key_invalidation(self.port, k, self.cid);
            });
        }
        log_change(changed, self.aof, self.port, self.shard_id, warn);
    }

    /// CRDT writes are logged as their effect, a CRDT.MERGE of the changed
    /// state: their HLC timestamps (and the counter's node id) would differ
    /// if the command itself were replayed. `cmd`'s keys are still
    /// invalidated; `cmd` itself is not logged.
    #[inline]
    pub(super) fn crdt_effect<P: Into<bytes::Bytes>>(
        self,
        cmd: &Command,
        payload: impl FnOnce() -> P,
    ) {
        self.record_with(cmd, false);
        crate::replication::log_shard_mutation(self.port, self.shard_id, self.aof, || {
            Command::CrdtMerge(payload().into())
        });
    }
}
