//! `execute_local_command` for this command group.

use super::*;
use std::sync::atomic;

pub(super) fn exec_persist(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Persist(key) = cmd else {
        unreachable!()
    };
    let res = db.persist(key);
    if res {
        changelog.record(cmd);
        if HAS_WATCHED_KEYS.load(atomic::Ordering::Relaxed) {
            touch_watched_key(db.port, key.as_ref());
        }
        if HAS_TRACKING_CLIENTS.load(atomic::Ordering::Relaxed) {
            notify_key_invalidation(db.port, key.as_ref(), 0);
        }
        notify_keyspace_event(NOTIFY_GENERIC, "persist", key);
        out.extend_from_slice(b":1\r\n");
    } else {
        out.extend_from_slice(b":0\r\n");
    }
    false
}

pub(super) fn exec_object(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Object(sub) = cmd else {
        unreachable!()
    };
    match sub {
        crate::resp::ObjectSubcommand::Encoding(key) => {
            if let Some(enc) = db.object_encoding(key) {
                write_resp_bulk(out, enc.as_bytes());
            } else {
                write_resp_null(out);
            }
        }
        crate::resp::ObjectSubcommand::Freq(key) => {
            if !crate::table::LFU_ACTIVE.load(atomic::Ordering::Relaxed) {
                out.extend_from_slice(b"-ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.\r\n");
            } else if let Some(freq) = db.lfu_freq(key) {
                write_resp_integer(out, freq as i64);
            } else {
                write_resp_null(out);
            }
        }
        crate::resp::ObjectSubcommand::Idletime(_)
            if crate::table::LFU_ACTIVE.load(atomic::Ordering::Relaxed) =>
        {
            out.extend_from_slice(b"-ERR An LFU maxmemory policy is selected, idle time not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.\r\n");
        }
        crate::resp::ObjectSubcommand::Idletime(key) => {
            if let Some(idle) = db.idletime(key) {
                write_resp_integer(out, idle as i64);
            } else {
                write_resp_null(out);
            }
        }
        crate::resp::ObjectSubcommand::Refcount(key) => {
            if db.exists(key) {
                out.extend_from_slice(b":1\r\n");
            } else {
                write_resp_null(out);
            }
        }
        crate::resp::ObjectSubcommand::Help => {
            let help_items = [
                "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "ENCODING <key> -- Return the kind of internal representation used in the object stored at <key>.",
                "FREQ <key> -- Return the logarithmic access frequency counter of the object stored at <key>.",
                "IDLETIME <key> -- Return the idle time of the object stored at <key>, in seconds.",
                "REFCOUNT <key> -- Return the number of references of the value at <key>.",
                "HELP -- Print this help.",
            ];
            write_resp_array_header(out, help_items.len());
            for item in help_items {
                write_resp_status(out, item);
            }
        }
    }
    false
}

pub(super) fn exec_move(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Move { key, db: dst_db } = cmd else {
        unreachable!()
    };
    let cid = changelog.cid;
    let num_dbs = crate::config::databases_count();
    if *dst_db < 0 || (*dst_db as usize) >= num_dbs {
        out.extend_from_slice(errors::DB_INDEX_OUT_OF_RANGE_REPLY);
        return false;
    }
    let src_db = db.current_db;
    let dst = *dst_db as usize;
    if db.move_key(src_db, dst, key) {
        changelog.record(cmd);
        touch_watched_key_in_db(db.port, src_db, key.as_ref());
        db.select_db(dst);
        CURRENT_DB.set(dst);
        match db.type_of(key) {
            "list" => notify_list_or_defer(db, key),
            "zset" => notify_zset_or_defer(db, key),
            "stream" => notify_stream_or_defer(db, key),
            _ => touch_watched_key_in_db(db.port, dst, key.as_ref()),
        }
        CURRENT_DB.set(src_db);
        db.select_db(src_db);
        notify_key_invalidation_in_db(db.port, src_db, key.as_ref(), cid);
        notify_key_invalidation_in_db(db.port, dst, key.as_ref(), cid);
        notify_keyspace_event_in_db(src_db, NOTIFY_GENERIC, "move_from", key.as_ref());
        notify_keyspace_event_in_db(dst, NOTIFY_GENERIC, "move_to", key.as_ref());
        out.extend_from_slice(b":1\r\n");
    } else {
        out.extend_from_slice(b":0\r\n");
    }
    false
}

pub(super) fn exec_rename(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Rename { key, newkey, nx } = cmd else {
        unreachable!()
    };
    let prev_kind = db.type_of(newkey.as_ref());
    let src_kind = db.type_of(key.as_ref());
    match db.rename(key, newkey.clone(), *nx) {
        Ok(success) => {
            if success {
                changelog.record(cmd);
                notify_stream_or_defer(db, key);
                notify_stream_or_defer(db, newkey);
                if db.type_of(newkey) == "list" {
                    notify_list_or_defer(db, newkey);
                }
                if prev_kind != "none" {
                    notify_set_key_events_local(prev_kind, src_kind, newkey.as_ref());
                }
                notify_keyspace_event(NOTIFY_GENERIC, "rename_from", key.as_ref());
                notify_keyspace_event(NOTIFY_GENERIC, "rename_to", newkey.as_ref());
                if *nx {
                    out.extend_from_slice(b":1\r\n");
                } else {
                    out.extend_from_slice(b"+OK\r\n");
                }
            } else {
                out.extend_from_slice(b":0\r\n");
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_copy(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Copy {
        source,
        destination,
        destination_db,
        replace,
    } = cmd
    else {
        unreachable!()
    };
    let cid = changelog.cid;
    let src_db = db.current_db;
    let dst_db = destination_db.map(|d| d as usize).unwrap_or(src_db);
    if dst_db >= crate::config::databases_count() {
        out.extend_from_slice(errors::DB_INDEX_OUT_OF_RANGE_REPLY);
        return false;
    }
    let src_kind = db.type_of(source.as_ref());
    db.select_db(dst_db);
    let prev_kind = db.type_of(destination.as_ref());
    db.select_db(src_db);
    match db.copy_to_db(src_db, dst_db, source, destination.clone(), *replace) {
        Ok(success) => {
            if success {
                changelog.record(cmd);
                db.select_db(dst_db);
                CURRENT_DB.set(dst_db);
                match db.type_of(destination) {
                    "list" => notify_list_or_defer(db, destination),
                    "zset" => notify_zset_or_defer(db, destination),
                    "stream" => notify_stream_or_defer(db, destination),
                    _ => touch_watched_key_in_db(db.port, dst_db, destination.as_ref()),
                }
                notify_key_invalidation_in_db(db.port, dst_db, destination.as_ref(), cid);
                if prev_kind != "none" {
                    notify_set_key_events_local(prev_kind, src_kind, destination.as_ref());
                }
                notify_keyspace_event_in_db(
                    dst_db,
                    NOTIFY_GENERIC,
                    "copy_to",
                    destination.as_ref(),
                );
                CURRENT_DB.set(src_db);
                db.select_db(src_db);
                out.extend_from_slice(b":1\r\n");
            } else {
                out.extend_from_slice(b":0\r\n");
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_keys(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Keys(pattern) = cmd else {
        unreachable!()
    };
    let keys = db.keys(pattern);
    write_resp_array_header(out, keys.len());
    for k in keys {
        out.extend_from_slice(format!("${}\r\n", k.len()).as_bytes());
        out.extend_from_slice(&k);
        out.extend_from_slice(b"\r\n");
    }
    false
}

pub(super) fn exec_scan(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Scan {
        cursor,
        pattern,
        count,
        key_type,
    } = cmd
    else {
        unreachable!()
    };
    let cnt = count.unwrap_or(10);
    let (next_cursor, keys) = db.scan(
        *cursor as usize,
        pattern.as_deref(),
        cnt,
        key_type.as_deref(),
    );
    let cursor_str = next_cursor.to_string();
    out.extend_from_slice(b"*2\r\n$");
    out.extend_from_slice(cursor_str.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(cursor_str.as_bytes());
    out.extend_from_slice(b"\r\n*");
    out.extend_from_slice(keys.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    for k in keys {
        out.extend_from_slice(format!("${}\r\n", k.len()).as_bytes());
        out.extend_from_slice(&k);
        out.extend_from_slice(b"\r\n");
    }
    false
}

pub(super) fn exec_randomkey(db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    match db.random_key() {
        Some(k) => {
            out.extend_from_slice(format!("${}\r\n", k.len()).as_bytes());
            out.extend_from_slice(&k);
            out.extend_from_slice(b"\r\n");
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) fn exec_dump(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Dump(key) = cmd else {
        unreachable!()
    };
    match db.dump(key) {
        Some(bytes) => {
            out.extend_from_slice(format!("${}\r\n", bytes.len()).as_bytes());
            out.extend_from_slice(&bytes);
            out.extend_from_slice(b"\r\n");
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) fn exec_restore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Restore {
        key,
        ttl_ms,
        serialized,
        replace,
        absttl,
        idletime,
        freq,
        ..
    } = cmd
    else {
        unreachable!()
    };
    let prev_type = if *replace {
        Some(db.type_of(key.as_ref()))
    } else {
        None
    };
    match db.restore(key.clone(), *ttl_ms, serialized, *replace, *absttl) {
        Ok(crate::table::RestoreOutcome::Expired { replaced }) => {
            // Already expired, so not stored: like Redis, the
            // replicas and the AOF see the deletion of the key it
            // replaced (if any), never the RESTORE.
            if replaced {
                changelog.record(&server_del_cmd(key));
                notify_keyspace_event(NOTIFY_GENERIC, "del", key);
            }
            out.extend_from_slice(b"+OK\r\n");
        }
        Ok(crate::table::RestoreOutcome::Stored) => {
            db.table.set_lru_or_lfu(key, *freq, *idletime);
            changelog.record(cmd);
            notify_keyspace_event(NOTIFY_GENERIC, "restore", key);
            if let Some(prev) = prev_type
                && prev != "none"
            {
                notify_keyspace_event(NOTIFY_OVERWRITTEN, "overwritten", key);
                let new_type = db.type_of(key.as_ref());
                if prev != new_type {
                    notify_keyspace_event(NOTIFY_TYPE_CHANGED, "type_changed", key);
                }
            }
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(err) => {
            if err.starts_with("BUSYKEY") || err.starts_with("ERR") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(super) fn exec_xcfgset(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xcfgset {
        key,
        duration,
        maxsize,
    } = cmd
    else {
        unreachable!()
    };
    match db.xcfgset(key, *duration, *maxsize) {
        Ok(()) => {
            changelog.record(cmd);
            out.extend_from_slice(b"+OK\r\n");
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

pub(super) fn exec_xdelex(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xdelex { key, strategy, ids } = cmd else {
        unreachable!()
    };
    let (res, dirty_count) = db.xdelex(key, *strategy, ids);
    if dirty_count > 0 {
        crate::snapshot::note_changes(dirty_count as u64);
        changelog.record(cmd);
    }
    write_resp_array_header(out, res.len());
    for code in res {
        write_resp_integer(out, code);
    }
    false
}

pub(super) fn exec_xidmprecord(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xidmprecord {
        key,
        pid,
        iid,
        id_raw,
    } = cmd
    else {
        unreachable!()
    };
    match db.xidmprecord(key, pid.clone(), iid.clone(), id_raw) {
        Ok(()) => {
            changelog.record(cmd);
            out.extend_from_slice(b"+OK\r\n");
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

pub(super) fn exec_xackdel(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xackdel {
        key,
        group,
        strategy,
        ids,
    } = cmd
    else {
        unreachable!()
    };
    let (res, dirty_count) = db.xackdel(key, group, *strategy, ids);
    if dirty_count > 0 {
        changelog.record(cmd);
    }
    write_resp_array_header(out, res.len());
    for code in res {
        write_resp_integer(out, code);
    }
    false
}

pub(super) fn exec_xnack(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xnack {
        key,
        group,
        mode,
        ids,
        retrycount,
        force,
    } = cmd
    else {
        unreachable!()
    };
    match db.xnack(key, group, *mode, ids, *retrycount, *force) {
        Ok(count) => {
            if count > 0 {
                changelog.record(cmd);
                notify_stream_or_defer(db, key);
            }
            write_resp_integer(out, count as i64);
        }
        Err(err) => {
            if err.starts_with("ERR") || err.starts_with("NOGROUP") || err.starts_with("WRONGTYPE")
            {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(in crate::connection) fn sort_by_pairs(
    by_pairs: Vec<(Option<Bytes>, Bytes)>,
    sort_alpha: bool,
    desc: bool,
) -> Result<Vec<Bytes>, &'static str> {
    let mut sort_items: Vec<(f64, Option<Bytes>, Bytes)> = Vec::with_capacity(by_pairs.len());
    for (by_val, item) in by_pairs {
        if sort_alpha {
            sort_items.push((0.0f64, by_val, item));
        } else {
            let score = match by_val {
                Some(ref s_bytes) => {
                    match std::str::from_utf8(s_bytes.as_ref())
                        .ok()
                        .and_then(|s| s.parse::<f64>().ok())
                    {
                        Some(val) if !val.is_nan() => val,
                        _ => return Err("One or more scores can't be converted into double"),
                    }
                }
                None => 0.0,
            };
            sort_items.push((score, None, item));
        }
    }

    if sort_alpha {
        sort_items.sort_by(|a, b| {
            let cmp = match (&a.1, &b.1) {
                (Some(v1), Some(v2)) => v1.cmp(v2),
                (None, Some(_)) => std::cmp::Ordering::Less,
                (Some(_), None) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };
            let cmp = if cmp == std::cmp::Ordering::Equal {
                a.2.cmp(&b.2)
            } else {
                cmp
            };
            if desc { cmp.reverse() } else { cmp }
        });
    } else {
        sort_items.sort_by(|a, b| {
            let cmp = a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal);
            let cmp = if cmp == std::cmp::Ordering::Equal {
                a.2.cmp(&b.2)
            } else {
                cmp
            };
            if desc { cmp.reverse() } else { cmp }
        });
    }

    Ok(sort_items.into_iter().map(|(_, _, item)| item).collect())
}

pub(in crate::connection) fn apply_sort_limit(
    items: Vec<Bytes>,
    limit: Option<(i64, i64)>,
) -> Vec<Bytes> {
    let (start, count) = match limit {
        Some((offset, count)) => {
            let start = offset.max(0) as usize;
            let count = if count < 0 {
                items.len()
            } else {
                count as usize
            };
            (start, count)
        }
        None => (0, items.len()),
    };
    if start >= items.len() {
        Vec::new()
    } else {
        items.into_iter().skip(start).take(count).collect()
    }
}

pub(super) fn exec_sort(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Sort {
        key,
        desc,
        alpha,
        store,
        limit,
        by,
        get,
        readonly: _,
    } = cmd
    else {
        unreachable!()
    };
    let t = db.type_of(key);
    let mut items: Vec<Bytes> = match t {
        "none" => Vec::new(),
        "list" => db.lrange(key, 0, -1).unwrap_or_default(),
        "set" => db.smembers(key).unwrap_or_default(),
        "zset" => db
            .zrange(
                key,
                &crate::table::ZRangeOpts {
                    start: 0,
                    stop: -1,
                    ..Default::default()
                },
            )
            .map(|pairs| pairs.into_iter().map(|(m, _)| m).collect())
            .unwrap_or_default(),
        _ => {
            write_resp_err(out, errors::WRONGTYPE);
            return false;
        }
    };

    let mut by_pattern = by.clone();
    let mut sort_alpha = *alpha;
    let mut dontsort = match &by_pattern {
        Some(p) => !p.contains(&b'*'),
        None => false,
    };

    if dontsort && t == "set" {
        dontsort = false;
        sort_alpha = true;
        by_pattern = None;
    }

    if !dontsort {
        let mut by_pairs = Vec::with_capacity(items.len());
        for item in items {
            let by_val: Option<Bytes> = if let Some(ref pat) = by_pattern {
                let (lookup_key, field_opt) = pattern_subst_and_field(pat, &item);
                if let Some(field) = field_opt {
                    db.hget(&lookup_key, &field).ok().flatten()
                } else {
                    db.get(&lookup_key)
                }
            } else {
                Some(item.clone())
            };
            by_pairs.push((by_val, item));
        }
        match sort_by_pairs(by_pairs, sort_alpha, *desc) {
            Ok(sorted) => items = sorted,
            Err(err) => {
                write_resp_err(out, err);
                return false;
            }
        }
    } else if *desc {
        items.reverse();
    }

    let sliced_items = apply_sort_limit(items, *limit);

    let mut results: Vec<Option<Bytes>> = Vec::new();
    if get.is_empty() {
        for item in sliced_items {
            results.push(Some(item));
        }
    } else {
        for item in sliced_items {
            for get_pat in get {
                if get_pat.as_ref() == b"#" {
                    results.push(Some(item.clone()));
                } else {
                    let (lookup_key, field_opt) = pattern_subst_and_field(get_pat, &item);
                    let val = if let Some(field) = field_opt {
                        db.hget(&lookup_key, &field).ok().flatten()
                    } else {
                        db.get(&lookup_key)
                    };
                    results.push(val);
                }
            }
        }
    }

    if let Some(dest) = store.as_deref() {
        // Propagated as its effect (DEL, then RPUSH of the
        // result), which replays the same on a replica or from
        // the AOF whatever the BY/GET keys hold there.
        let prev_kind = db.type_of(dest);
        if results.is_empty() {
            if db.del(dest) {
                changelog.record(&Command::Del(smallvec::smallvec![dest.clone()]));
            }
            if prev_kind != "none" {
                notify_keyspace_event(NOTIFY_GENERIC, "del", dest.as_ref());
            }
            out.extend_from_slice(b":0\r\n");
        } else {
            let count = results.len();
            let list_items: Vec<Bytes> = results
                .into_iter()
                .map(|opt| opt.unwrap_or_else(|| Bytes::from_static(b"")))
                .collect();
            if db.del(dest) {
                changelog.record(&Command::Del(smallvec::smallvec![dest.clone()]));
            }
            let rpush = Command::Rpush {
                key: dest.clone(),
                values: list_items.clone().into(),
            };
            let _ = db.rpush(dest.clone(), list_items);
            changelog.record(&rpush);
            notify_list_or_defer(db, dest);
            notify_set_key_events_local(prev_kind, "list", dest.as_ref());
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
    } else {
        write_resp_array_header(out, results.len());
        for res in results {
            match res {
                Some(b) => write_resp_bulk(out, &b),
                None => write_resp_null(out),
            }
        }
    }
    false
}

pub(super) fn exec_lmovem(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Lmovem {
        source,
        destination,
        where_from,
        where_to,
        mode,
        count,
        ordering,
        ..
    } = cmd
    else {
        unreachable!()
    };
    match db.lmovem(
        source,
        destination.clone(),
        *where_from,
        *where_to,
        *mode,
        *count,
        *ordering,
    ) {
        Ok(Some(vals)) => {
            changelog.record(cmd);
            notify_list_or_defer(db, destination);
            write_resp_array_header(out, vals.len());
            for v in &vals {
                write_resp_bulk(out, v);
            }
        }
        Ok(None) => {
            write_resp_null_array(out);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_increx(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Increx {
        key,
        increment,
        lbound,
        ubound,
        saturate,
        expire,
        enx,
    } = cmd
    else {
        unreachable!()
    };
    match db.increx(
        key.clone(),
        *increment,
        *lbound,
        *ubound,
        *saturate,
        *expire,
        *enx,
    ) {
        Ok(out_res) => {
            if let Some(rep) = out_res.rep_cmd {
                changelog.record(&rep);
            }
            for ev in out_res.events {
                let ev_type = match ev {
                    "incrby" | "incrbyfloat" => NOTIFY_STRING,
                    _ => NOTIFY_GENERIC,
                };
                notify_keyspace_event(ev_type, ev, key);
            }
            out.extend_from_slice(b"*2\r\n");
            if out_res.is_float {
                let s_val = out_res.val_float.to_string();
                write_resp_bulk(out, s_val.as_bytes());
                let s_delta = out_res.delta_float.to_string();
                write_resp_bulk(out, s_delta.as_bytes());
            } else {
                let s_val = out_res.val_int.to_string();
                out.extend_from_slice(format!(":{}\r\n", s_val).as_bytes());
                let s_delta = out_res.delta_int.to_string();
                out.extend_from_slice(format!(":{}\r\n", s_delta).as_bytes());
            }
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

pub(super) fn exec_digest(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Digest(key) = cmd else {
        unreachable!()
    };
    match db.table.get(key) {
        Ok(Some(bytes)) => {
            let digest = crate::table::compute_digest(&bytes);
            write_resp_bulk(out, digest.as_bytes());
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

pub(super) fn exec_delex(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Delex { key, condition } = cmd else {
        unreachable!()
    };
    let should_del = match condition {
        None => db.exists(key),
        Some((op, expected)) => match db.table.get(key) {
            Ok(Some(val)) => match op.to_uppercase().as_str() {
                "IFEQ" => val == *expected,
                "IFNE" => val != *expected,
                "IFDEQ" => {
                    if expected.len() != 16 || !expected.iter().all(|b| b.is_ascii_hexdigit()) {
                        write_resp_err(out, "ERR digest must be exactly 16 hexadecimal characters");
                        return false;
                    }
                    let d = crate::table::compute_digest(&val);
                    d.eq_ignore_ascii_case(&String::from_utf8_lossy(expected))
                }
                "IFDNE" => {
                    if expected.len() != 16 || !expected.iter().all(|b| b.is_ascii_hexdigit()) {
                        write_resp_err(out, "ERR digest must be exactly 16 hexadecimal characters");
                        return false;
                    }
                    let d = crate::table::compute_digest(&val);
                    !d.eq_ignore_ascii_case(&String::from_utf8_lossy(expected))
                }
                "IFGT" => val > *expected,
                "IFLT" => val < *expected,
                _ => false,
            },
            Ok(None) => false,
            Err(_) => {
                write_resp_err(
                    out,
                    "ERR WRONGTYPE Operation against a key holding the wrong kind of value",
                );
                return false;
            }
        },
    };
    if should_del {
        if db.del(key) {
            changelog.record(cmd);
            out.extend_from_slice(b":1\r\n");
        } else {
            out.extend_from_slice(b":0\r\n");
        }
    } else {
        out.extend_from_slice(b":0\r\n");
    }
    false
}
