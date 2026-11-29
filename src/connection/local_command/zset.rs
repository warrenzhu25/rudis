//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_zcard(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zcard(key) = cmd else {
        unreachable!()
    };
    match db.zcard(key) {
        Ok(card) => {
            out.extend_from_slice(format!(":{}\r\n", card).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_zrank(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zrank {
        key,
        member,
        with_score,
    } = cmd
    else {
        unreachable!()
    };
    match db.zrank(key, member, false, *with_score) {
        Ok(Some((rank, score))) => {
            if *with_score {
                out.extend_from_slice(format!("*2\r\n:{}\r\n", rank).as_bytes());
                write_resp_score(out, score.unwrap_or(0.0));
            } else {
                out.extend_from_slice(format!(":{}\r\n", rank).as_bytes());
            }
        }
        Ok(None) => {
            if *with_score {
                write_resp_null_array(out);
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

pub(super) fn exec_zrevrank(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zrevrank {
        key,
        member,
        with_score,
    } = cmd
    else {
        unreachable!()
    };
    match db.zrank(key, member, true, *with_score) {
        Ok(Some((rank, score))) => {
            if *with_score {
                out.extend_from_slice(format!("*2\r\n:{}\r\n", rank).as_bytes());
                write_resp_score(out, score.unwrap_or(0.0));
            } else {
                out.extend_from_slice(format!(":{}\r\n", rank).as_bytes());
            }
        }
        Ok(None) => {
            if *with_score {
                write_resp_null_array(out);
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

pub(super) fn exec_zcount(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zcount {
        key,
        min,
        min_inc,
        max,
        max_inc,
    } = cmd
    else {
        unreachable!()
    };
    match db.zcount(key, *min, *min_inc, *max, *max_inc) {
        Ok(count) => {
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_zincrby(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zincrby { key, delta, member } = cmd else {
        unreachable!()
    };
    match db.zincrby(key.clone(), *delta, member.clone()) {
        Ok(score) => {
            changelog.record(cmd);
            notify_zset_or_defer(db, key);
            write_resp_score(out, score);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_zrangestore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zrangestore { dst, src, opts } = cmd else {
        unreachable!()
    };
    let prev_kind = db.type_of(dst.as_ref());
    match db.zrangestore(dst, src, opts) {
        Ok(count) => {
            changelog.record(cmd);
            if count > 0 {
                notify_set_key_events_local(prev_kind, "zset", dst.as_ref());
            } else if prev_kind != "none" {
                notify_keyspace_event(NOTIFY_GENERIC, "del", dst.as_ref());
            }
            write_resp_integer(out, count as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_zpopmin(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zpopmin { key, count } = cmd else {
        unreachable!()
    };
    let n = count.unwrap_or(1);
    match db.zpopmin(key, n) {
        Ok(popped) => {
            if !popped.is_empty() {
                let zrem_cmd = Command::Zrem {
                    key: key.clone(),
                    members: popped.iter().map(|(m, _)| m.clone()).collect(),
                };
                changelog.record(&zrem_cmd);
                notify_keyspace_event(NOTIFY_ZSET, "zpopmin", key);
                notify_del_if_emptied(db, key);
            }
            if count.is_none() {
                if popped.is_empty() {
                    out.extend_from_slice(b"*0\r\n");
                } else {
                    out.extend_from_slice(b"*2\r\n");
                    let (m, s) = &popped[0];
                    write_resp_bulk(out, m);
                    write_resp_score(out, *s);
                }
            } else if CURRENT_CLIENT_RESP3.get() {
                out.extend_from_slice(format!("*{}\r\n", popped.len()).as_bytes());
                for (m, s) in &popped {
                    out.extend_from_slice(b"*2\r\n");
                    write_resp_bulk(out, m);
                    write_resp_score(out, *s);
                }
            } else {
                out.extend_from_slice(format!("*{}\r\n", popped.len() * 2).as_bytes());
                for (m, s) in &popped {
                    write_resp_bulk(out, m);
                    write_resp_score(out, *s);
                }
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_zpopmax(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zpopmax { key, count } = cmd else {
        unreachable!()
    };
    let n = count.unwrap_or(1);
    match db.zpopmax(key, n) {
        Ok(popped) => {
            if !popped.is_empty() {
                let zrem_cmd = Command::Zrem {
                    key: key.clone(),
                    members: popped.iter().map(|(m, _)| m.clone()).collect(),
                };
                changelog.record(&zrem_cmd);
                notify_keyspace_event(NOTIFY_ZSET, "zpopmax", key);
                notify_del_if_emptied(db, key);
            }
            if count.is_none() {
                if popped.is_empty() {
                    out.extend_from_slice(b"*0\r\n");
                } else {
                    out.extend_from_slice(b"*2\r\n");
                    let (m, s) = &popped[0];
                    write_resp_bulk(out, m);
                    write_resp_score(out, *s);
                }
            } else if CURRENT_CLIENT_RESP3.get() {
                out.extend_from_slice(format!("*{}\r\n", popped.len()).as_bytes());
                for (m, s) in &popped {
                    out.extend_from_slice(b"*2\r\n");
                    write_resp_bulk(out, m);
                    write_resp_score(out, *s);
                }
            } else {
                out.extend_from_slice(format!("*{}\r\n", popped.len() * 2).as_bytes());
                for (m, s) in &popped {
                    write_resp_bulk(out, m);
                    write_resp_score(out, *s);
                }
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_zmpop(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zmpop {
        keys,
        is_min,
        count,
    } = cmd
    else {
        unreachable!()
    };
    let mut popped: Option<(Bytes, Vec<(Bytes, f64)>)> = None;
    for k in keys {
        if !db.exists(k) {
            continue;
        }
        let res = if *is_min {
            db.zpopmin(k, *count)
        } else {
            db.zpopmax(k, *count)
        };
        match res {
            Ok(items) => {
                if !items.is_empty() {
                    let rep_cmd = if *is_min {
                        Command::Zpopmin {
                            key: k.clone(),
                            count: Some(items.len()),
                        }
                    } else {
                        Command::Zpopmax {
                            key: k.clone(),
                            count: Some(items.len()),
                        }
                    };
                    changelog.record(&rep_cmd);
                    popped = Some((k.clone(), items));
                    break;
                }
            }
            Err(err) => {
                write_resp_err(out, err);
                return false;
            }
        }
    }
    if let Some((k, items)) = popped {
        format_zmpop_response(out, &k, &items);
    } else {
        write_resp_null_array(out);
    }
    false
}

pub(super) fn exec_zunionstore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zunionstore {
        destination,
        keys,
        weights,
        aggregate,
    } = cmd
    else {
        unreachable!()
    };
    let prev_kind = db.type_of(destination.as_ref());
    match db.zunionstore(destination.clone(), keys, weights, *aggregate) {
        Ok(count) => {
            changelog.record(cmd);
            if count > 0 {
                notify_set_key_events_local(prev_kind, "zset", destination.as_ref());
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

pub(super) fn exec_zinterstore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zinterstore {
        destination,
        keys,
        weights,
        aggregate,
    } = cmd
    else {
        unreachable!()
    };
    let prev_kind = db.type_of(destination.as_ref());
    match db.zinterstore(destination.clone(), keys, weights, *aggregate) {
        Ok(count) => {
            changelog.record(cmd);
            if count > 0 {
                notify_set_key_events_local(prev_kind, "zset", destination.as_ref());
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

pub(super) fn exec_zdiffstore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zdiffstore { destination, keys } = cmd else {
        unreachable!()
    };
    let prev_kind = db.type_of(destination.as_ref());
    match db.zdiffstore(destination.clone(), keys) {
        Ok(count) => {
            changelog.record(cmd);
            if count > 0 {
                notify_set_key_events_local(prev_kind, "zset", destination.as_ref());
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

pub(super) fn exec_zdiff(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zdiff { keys, with_scores } = cmd else {
        unreachable!()
    };
    match db.zdiff(keys, *with_scores) {
        Ok(items) => {
            if *with_scores {
                if CURRENT_CLIENT_RESP3.get() {
                    out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                    for (m, s) in items {
                        out.extend_from_slice(b"*2\r\n");
                        write_resp_bulk(out, &m);
                        write_resp_score(out, s);
                    }
                } else {
                    out.extend_from_slice(format!("*{}\r\n", items.len() * 2).as_bytes());
                    for (m, s) in items {
                        write_resp_bulk(out, &m);
                        write_resp_score(out, s);
                    }
                }
            } else {
                out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                for (m, _) in items {
                    out.extend_from_slice(format!("${}\r\n", m.len()).as_bytes());
                    out.extend_from_slice(&m);
                    out.extend_from_slice(b"\r\n");
                }
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_zinter(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zinter {
        keys,
        weights,
        aggregate,
        with_scores,
    } = cmd
    else {
        unreachable!()
    };
    match db.zinter(keys, weights, *aggregate, *with_scores) {
        Ok(items) => {
            if *with_scores {
                if CURRENT_CLIENT_RESP3.get() {
                    out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                    for (m, s) in items {
                        out.extend_from_slice(b"*2\r\n");
                        write_resp_bulk(out, &m);
                        write_resp_score(out, s);
                    }
                } else {
                    out.extend_from_slice(format!("*{}\r\n", items.len() * 2).as_bytes());
                    for (m, s) in items {
                        write_resp_bulk(out, &m);
                        write_resp_score(out, s);
                    }
                }
            } else {
                out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                for (m, _) in items {
                    out.extend_from_slice(format!("${}\r\n", m.len()).as_bytes());
                    out.extend_from_slice(&m);
                    out.extend_from_slice(b"\r\n");
                }
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_zunion(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zunion {
        keys,
        weights,
        aggregate,
        with_scores,
    } = cmd
    else {
        unreachable!()
    };
    match db.zunion(keys, weights, *aggregate, *with_scores) {
        Ok(items) => {
            if *with_scores {
                if CURRENT_CLIENT_RESP3.get() {
                    out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                    for (m, s) in items {
                        out.extend_from_slice(b"*2\r\n");
                        write_resp_bulk(out, &m);
                        write_resp_score(out, s);
                    }
                } else {
                    out.extend_from_slice(format!("*{}\r\n", items.len() * 2).as_bytes());
                    for (m, s) in items {
                        write_resp_bulk(out, &m);
                        write_resp_score(out, s);
                    }
                }
            } else {
                out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                for (m, _) in items {
                    out.extend_from_slice(format!("${}\r\n", m.len()).as_bytes());
                    out.extend_from_slice(&m);
                    out.extend_from_slice(b"\r\n");
                }
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_zmscore(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zmscore { key, members } = cmd else {
        unreachable!()
    };
    match db.zmscore(key, members) {
        Ok(scores) => {
            out.extend_from_slice(format!("*{}\r\n", scores.len()).as_bytes());
            for s in scores {
                match s {
                    Some(val) => write_resp_score(out, val),
                    None => write_resp_null(out),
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

pub(super) fn exec_zrandmember(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zrandmember {
        key,
        count,
        with_scores,
    } = cmd
    else {
        unreachable!()
    };
    match db.zrandmember(key, *count, *with_scores) {
        Ok(items) => {
            if count.is_none() {
                if let Some((m, _)) = items.first() {
                    write_resp_bulk(out, m);
                } else {
                    write_resp_null(out);
                }
            } else if *with_scores {
                if CURRENT_CLIENT_RESP3.get() {
                    out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                    for (m, s) in items {
                        out.extend_from_slice(b"*2\r\n");
                        write_resp_bulk(out, &m);
                        write_resp_score(out, s);
                    }
                } else {
                    out.extend_from_slice(format!("*{}\r\n", items.len() * 2).as_bytes());
                    for (m, s) in items {
                        write_resp_bulk(out, &m);
                        let formatted = format_score(s);
                        write_resp_bulk(out, formatted.as_bytes());
                    }
                }
            } else {
                out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                for (m, _) in items {
                    write_resp_bulk(out, &m);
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

pub(super) fn exec_zremrangebyrank(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zremrangebyrank { key, start, stop } = cmd else {
        unreachable!()
    };
    match db.zremrangebyrank(key, *start, *stop) {
        Ok(removed) => {
            if removed > 0 {
                changelog.record(cmd);
            }
            write_resp_integer(out, removed as i64);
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

pub(super) fn exec_zremrangebyscore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zremrangebyscore {
        key,
        min_score,
        min_inc,
        max_score,
        max_inc,
    } = cmd
    else {
        unreachable!()
    };
    match db.zremrangebyscore(key, *min_score, *min_inc, *max_score, *max_inc) {
        Ok(removed) => {
            if removed > 0 {
                changelog.record(cmd);
            }
            write_resp_integer(out, removed as i64);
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

pub(super) fn exec_zremrangebylex(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Zremrangebylex { key, min, max } = cmd else {
        unreachable!()
    };
    match db.zremrangebylex(key, min, max) {
        Ok(removed) => {
            if removed > 0 {
                changelog.record(cmd);
            }
            write_resp_integer(out, removed as i64);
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

pub(super) fn exec_zlexcount(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zlexcount { key, min, max } = cmd else {
        unreachable!()
    };
    match db.zlexcount(key, min, max) {
        Ok(count) => {
            write_resp_integer(out, count as i64);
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

pub(super) fn exec_zscan(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Zscan {
        key,
        cursor,
        pattern,
        count,
    } = cmd
    else {
        unreachable!()
    };
    match db.zscan(key, *cursor, pattern.as_deref(), count.unwrap_or(10)) {
        Ok((next_cursor, entries)) => {
            out.extend_from_slice(b"*2\r\n");
            let cur_str = next_cursor.to_string();
            write_resp_bulk(out, cur_str.as_bytes());
            out.extend_from_slice(format!("*{}\r\n", entries.len() * 2).as_bytes());
            for (m, s) in entries {
                write_resp_bulk(out, &m);
                let formatted = format_score(s);
                write_resp_bulk(out, formatted.as_bytes());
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
