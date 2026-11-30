//! `execute_local_command` for this command group.

use super::*;
use std::sync::atomic::Ordering;

pub(super) fn exec_lpushx(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Lpushx { key, values } = cmd else {
        unreachable!()
    };
    match db.lpushx_slice(key.as_ref(), values) {
        Ok(len) => {
            if len > 0 {
                changelog.record(cmd);
                notify_list_or_defer(db, key);
            }
            write_resp_integer(out, len as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_rpushx(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Rpushx { key, values } = cmd else {
        unreachable!()
    };
    match db.rpushx_slice(key.as_ref(), values) {
        Ok(len) => {
            if len > 0 {
                changelog.record(cmd);
                notify_list_or_defer(db, key);
            }
            write_resp_integer(out, len as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_lmpop(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Lmpop {
        keys,
        where_from,
        count,
    } = cmd
    else {
        unreachable!()
    };
    let mut popped: Option<(Bytes, Vec<Bytes>)> = None;
    for k in keys {
        if !db.exists(k) {
            continue;
        }
        let res = match where_from {
            crate::table::ListDirection::Left => db.lpop(k, *count),
            crate::table::ListDirection::Right => db.rpop(k, *count),
        };
        match res {
            Ok(vals) => {
                if !vals.is_empty() {
                    changelog.record(cmd);
                    popped = Some((k.clone(), vals));
                    break;
                }
            }
            Err(err) => {
                write_resp_err(out, err);
                return false;
            }
        }
    }
    if let Some((k, vals)) = popped {
        out.extend_from_slice(b"*2\r\n$");
        out.extend_from_slice(k.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(&k);
        out.extend_from_slice(b"\r\n*");
        out.extend_from_slice(vals.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
        for v in &vals {
            out.extend_from_slice(b"$");
            out.extend_from_slice(v.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            out.extend_from_slice(v);
            out.extend_from_slice(b"\r\n");
        }
    } else {
        write_resp_null_array(out);
    }
    false
}

pub(super) fn exec_llen(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Llen(key) = cmd else {
        unreachable!()
    };
    match db.llen(key) {
        Ok(len) => {
            out.extend_from_slice(format!(":{}\r\n", len).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_lindex(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Lindex { key, index } = cmd else {
        unreachable!()
    };
    match db.lindex(key, *index) {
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

pub(super) fn exec_ltrim(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Ltrim { key, start, stop } = cmd else {
        unreachable!()
    };
    let existed = NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed) != 0 && db.exists(key);
    match db.ltrim(key, *start, *stop) {
        Ok(()) => {
            changelog.record(cmd);
            if existed {
                notify_keyspace_event(NOTIFY_LIST, "ltrim", key);
                notify_del_if_emptied(db, key);
            }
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

pub(super) fn exec_lset(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Lset {
        key,
        index,
        element,
    } = cmd
    else {
        unreachable!()
    };
    match db.lset(key, *index, element.clone()) {
        Ok(()) => {
            changelog.record(cmd);
            notify_keyspace_event(NOTIFY_LIST, "lset", key);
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

pub(super) fn exec_lrem(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Lrem {
        key,
        count,
        element,
    } = cmd
    else {
        unreachable!()
    };
    match db.lrem(key, *count, element) {
        Ok(removed) => {
            if removed > 0 {
                changelog.record(cmd);
                notify_keyspace_event(NOTIFY_LIST, "lrem", key);
                notify_del_if_emptied(db, key);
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

pub(super) fn exec_lpos(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Lpos {
        key,
        element,
        rank,
        count,
        maxlen,
    } = cmd
    else {
        unreachable!()
    };
    match db.lpos(key, element, rank.unwrap_or(1), *count, *maxlen) {
        Ok(indices) => {
            if count.is_none() {
                if let Some(idx) = indices.first() {
                    write_resp_integer(out, *idx as i64);
                } else {
                    write_resp_null(out);
                }
            } else {
                out.extend_from_slice(format!("*{}\r\n", indices.len()).as_bytes());
                for idx in indices {
                    write_resp_integer(out, idx as i64);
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

pub(super) fn exec_linsert(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Linsert {
        key,
        before,
        pivot,
        element,
    } = cmd
    else {
        unreachable!()
    };
    match db.linsert(key.clone(), *before, pivot, element.clone()) {
        Ok(len) => {
            if len > 0 {
                changelog.record(cmd);
                notify_list_or_defer(db, key);
                notify_keyspace_event(NOTIFY_LIST, "linsert", key);
            }
            write_resp_integer(out, len);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_lmove(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Lmove {
        source,
        destination,
        where_from,
        where_to,
        ..
    } = cmd
    else {
        unreachable!()
    };
    match db.lmove(source, destination.clone(), *where_from, *where_to) {
        Ok(Some(val)) => {
            changelog.record(cmd);
            notify_list_or_defer(db, destination);
            write_resp_bulk(out, &val);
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
