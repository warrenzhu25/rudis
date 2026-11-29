//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_sismember(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Sismember { key, member } = cmd else {
        unreachable!()
    };
    match db.sismember(key, member) {
        Ok(is_mem) => {
            if is_mem {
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

pub(super) fn exec_scard(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Scard(key) = cmd else {
        unreachable!()
    };
    match db.scard(key) {
        Ok(card) => {
            out.extend_from_slice(format!(":{}\r\n", card).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_spop(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Spop { key, count } = cmd else {
        unreachable!()
    };
    let n = count.unwrap_or(1);
    match db.spop(key, n) {
        Ok(popped) => {
            if !popped.is_empty() {
                if count.is_some() && !db.exists(key) {
                    // A count covering the whole set: like Redis,
                    // replicate the set's deletion, DEL (UNLINK
                    // under lazyfree-lazy-server-del), not every
                    // member.
                    changelog.record(&server_del_cmd(key));
                } else {
                    // Like Redis, replicate as SREMs of at most
                    // 1024 members each, so no single propagated
                    // command grows with the count.
                    for chunk in popped.chunks(1024) {
                        let srem_cmd = Command::Srem {
                            key: key.clone(),
                            members: chunk.iter().cloned().collect(),
                        };
                        changelog.record(&srem_cmd);
                    }
                }
                notify_keyspace_event(NOTIFY_SET, "spop", key);
                notify_del_if_emptied(db, key);
            }
            if count.is_some() {
                write_resp_set_len(out, popped.len());
                for m in popped {
                    out.extend_from_slice(format!("${}\r\n", m.len()).as_bytes());
                    out.extend_from_slice(&m);
                    out.extend_from_slice(b"\r\n");
                }
            } else if let Some(first) = popped.into_iter().next() {
                out.extend_from_slice(format!("${}\r\n", first.len()).as_bytes());
                out.extend_from_slice(&first);
                out.extend_from_slice(b"\r\n");
            } else {
                write_resp_null(out);
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_sinter(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Sinter(keys) = cmd else {
        unreachable!()
    };
    match db.sinter(keys) {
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

pub(super) fn exec_sunion(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Sunion(keys) = cmd else {
        unreachable!()
    };
    match db.sunion(keys) {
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

pub(super) fn exec_sdiff(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Sdiff(keys) = cmd else {
        unreachable!()
    };
    match db.sdiff(keys) {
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

pub(super) fn exec_sinterstore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Sinterstore { destination, keys } = cmd else {
        unreachable!()
    };
    let prev_kind = db.type_of(destination.as_ref());
    match db.sinterstore(destination.clone(), keys) {
        Ok(count) => {
            changelog.record(cmd);
            if count > 0 {
                notify_set_key_events_local(prev_kind, "set", destination.as_ref());
            } else if prev_kind != "none" {
                notify_keyspace_event(NOTIFY_GENERIC, "del", destination.as_ref());
            }
            write_resp_integer(out, count as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_sunionstore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Sunionstore { destination, keys } = cmd else {
        unreachable!()
    };
    let prev_kind = db.type_of(destination.as_ref());
    match db.sunionstore(destination.clone(), keys) {
        Ok(count) => {
            changelog.record(cmd);
            if count > 0 {
                notify_set_key_events_local(prev_kind, "set", destination.as_ref());
            } else if prev_kind != "none" {
                notify_keyspace_event(NOTIFY_GENERIC, "del", destination.as_ref());
            }
            write_resp_integer(out, count as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_sdiffstore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Sdiffstore { destination, keys } = cmd else {
        unreachable!()
    };
    let prev_kind = db.type_of(destination.as_ref());
    match db.sdiffstore(destination.clone(), keys) {
        Ok(count) => {
            changelog.record(cmd);
            if count > 0 {
                notify_set_key_events_local(prev_kind, "set", destination.as_ref());
            } else if prev_kind != "none" {
                notify_keyspace_event(NOTIFY_GENERIC, "del", destination.as_ref());
            }
            write_resp_integer(out, count as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_smismember(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Smismember { key, members } = cmd else {
        unreachable!()
    };
    match db.smismember(key, members) {
        Ok(bools) => {
            out.extend_from_slice(format!("*{}\r\n", bools.len()).as_bytes());
            for b in bools {
                write_resp_integer(out, i64::from(b));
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

pub(super) fn exec_srandmember(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Srandmember { key, count } = cmd else {
        unreachable!()
    };
    match db.srandmember(key, *count) {
        Ok(items) => {
            if count.is_none() {
                if let Some(item) = items.first() {
                    write_resp_bulk(out, item);
                } else {
                    write_resp_null(out);
                }
            } else {
                out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                for item in items {
                    write_resp_bulk(out, &item);
                }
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

pub(super) fn exec_smove(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Smove {
        source,
        destination,
        member,
    } = cmd
    else {
        unreachable!()
    };
    let aof = changelog.aof;
    match db.smove(source, destination.clone(), member.clone()) {
        Ok(res) => {
            if res.moved {
                touch_watched_key(db.port, source.as_ref());
                if res.dst_added {
                    touch_watched_key(db.port, destination.as_ref());
                }
                let need_aof = aof.is_some();
                let need_rep = crate::replication::has_connected_replicas(db.port);
                if (need_aof || need_rep)
                    && let Some(bytes) = crate::aof::command_to_resp(cmd)
                {
                    if let Some(aof_w) = aof {
                        aof_w.borrow_mut().append(&bytes);
                    }
                    if need_rep {
                        crate::replication::propagate_shard_bytes(db.port, db.shard_id, &bytes);
                    }
                }
            }
            write_resp_integer(out, i64::from(res.moved));
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_sscan(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Sscan {
        key,
        cursor,
        pattern,
        count,
    } = cmd
    else {
        unreachable!()
    };
    match db.sscan(key, *cursor, pattern.as_deref(), count.unwrap_or(10)) {
        Ok((next_cursor, entries)) => {
            out.extend_from_slice(b"*2\r\n");
            let cur_str = next_cursor.to_string();
            write_resp_bulk(out, cur_str.as_bytes());
            out.extend_from_slice(format!("*{}\r\n", entries.len()).as_bytes());
            for item in entries {
                write_resp_bulk(out, &item);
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
