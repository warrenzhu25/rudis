//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_himport_set(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::HimportSet { key, fields } = cmd else {
        unreachable!()
    };
    let ty = db.type_of(key);
    if ty != "none" && ty != "hash" {
        out.extend_from_slice(errors::WRONGTYPE_REPLY);
        return false;
    }
    // Replaces the key, so it goes to the AOF and replicas as
    // DEL + HSET (the fieldset is the client's, not theirs).
    if db.del(key) {
        changelog.record(&Command::Del(smallvec::smallvec![key.clone()]));
    }
    match db.hset_slice_fast(key, fields) {
        Ok(_) => {
            let as_hset = Command::Hset {
                key: key.clone(),
                fields: fields.clone(),
            };
            changelog.record(&as_hset);
            notify_hset_fields(key, fields);
            if db.has_search_indices() || crate::search::has_active_search_indices() {
                reindex_hash_for_search(db, key);
            }
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(err) => write_resp_err(out, err),
    }
    false
}

pub(super) fn exec_hsetnx(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Hsetnx { key, field, value } = cmd else {
        unreachable!()
    };
    match db.hsetnx(key.clone(), field.clone(), value.clone()) {
        Ok(count) => {
            if count > 0 {
                changelog.record(cmd);
                notify_hash_fields_event("hset", key, std::slice::from_ref(field));
            }
            write_resp_integer(out, count as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_hmset(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Hmset { key, fields } = cmd else {
        unreachable!()
    };
    match db.hset_slice_fast(key, fields) {
        Ok(_) => {
            changelog.record(cmd);
            notify_hset_fields(key, fields);
            if db.has_search_indices() || crate::search::has_active_search_indices() {
                reindex_hash_for_search(db, key);
            }
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_hdel(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Hdel { key, fields } = cmd else {
        unreachable!()
    };
    let (event, deleted) = hdel_event_and_fields(db, key, fields);
    match db.hdel(key, fields) {
        Ok(count) => {
            if count > 0 {
                changelog.record(cmd);
                notify_hash_event_then_del(db, key, event, &deleted);
            }
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_hexists(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Hexists { key, field } = cmd else {
        unreachable!()
    };
    match db.hexists(key, field) {
        Ok(exists) => {
            if exists {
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

pub(super) fn exec_hlen(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Hlen(key) = cmd else {
        unreachable!()
    };
    match db.hlen(key) {
        Ok(len) => {
            write_resp_integer(out, len as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_hkeys(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Hkeys(key) = cmd else {
        unreachable!()
    };
    match db.hkeys(key) {
        Ok(keys) => {
            out.extend_from_slice(format!("*{}\r\n", keys.len()).as_bytes());
            for k in keys {
                out.extend_from_slice(format!("${}\r\n", k.len()).as_bytes());
                out.extend_from_slice(&k);
                out.extend_from_slice(b"\r\n");
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_hvals(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Hvals(key) = cmd else {
        unreachable!()
    };
    match db.hvals(key) {
        Ok(vals) => {
            out.extend_from_slice(format!("*{}\r\n", vals.len()).as_bytes());
            for v in vals {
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

pub(super) fn exec_hstrlen(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Hstrlen { key, field } = cmd else {
        unreachable!()
    };
    match db.hstrlen(key, field) {
        Ok(len) => {
            write_resp_integer(out, len as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_hgetdel(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Hgetdel { key, fields } = cmd else {
        unreachable!()
    };
    match db.hgetdel(key, fields) {
        Ok((vals, deleted_fields)) => {
            if !deleted_fields.is_empty() {
                changelog.record(cmd);
                notify_hash_event_then_del(db, key, "hdel", &deleted_fields);
            }
            out.extend_from_slice(format!("*{}\r\n", vals.len()).as_bytes());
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

pub(super) fn exec_hincrby(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Hincrby {
        key,
        field,
        increment,
    } = cmd
    else {
        unreachable!()
    };
    match db.hincrby(key.clone(), field.clone(), *increment) {
        Ok(val) => {
            changelog.record(cmd);
            notify_hash_fields_event("hincrby", key, std::slice::from_ref(field));
            write_resp_integer(out, val);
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

pub(super) fn exec_hincrbyfloat(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Hincrbyfloat {
        key,
        field,
        increment,
    } = cmd
    else {
        unreachable!()
    };
    match db.hincrbyfloat(key.clone(), field.clone(), *increment) {
        Ok(val) => {
            // Replicated as HSETEX ... KEEPTTL of the result, as
            // Redis does: the float can't round differently on a
            // replica, and the field keeps its TTL there.
            let value = Bytes::from(val.to_string());
            changelog.record(&Command::Hsetex {
                key: key.clone(),
                condition: crate::resp::HsetexCondition::None,
                expire: crate::resp::HFieldExpireOpt::KeepTtl,
                pairs: vec![(field.clone(), value.clone())],
            });
            notify_hash_fields_event("hincrbyfloat", key, std::slice::from_ref(field));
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

pub(super) fn exec_hrandfield(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Hrandfield {
        key,
        count,
        with_values,
    } = cmd
    else {
        unreachable!()
    };
    match db.hrandfield(key, *count, *with_values) {
        Ok(items) => {
            if count.is_none() {
                if let Some(f) = items.first() {
                    write_resp_bulk(out, f);
                } else {
                    write_resp_null(out);
                }
            } else if *with_values && CURRENT_CLIENT_RESP3.get() {
                let num_pairs = items.len() / 2;
                out.extend_from_slice(format!("*{}\r\n", num_pairs).as_bytes());
                for chunk in items.chunks(2) {
                    out.extend_from_slice(b"*2\r\n");
                    write_resp_bulk(out, &chunk[0]);
                    write_resp_bulk(out, &chunk[1]);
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

pub(super) fn exec_hscan(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Hscan {
        key,
        cursor,
        pattern,
        count,
        no_values,
    } = cmd
    else {
        unreachable!()
    };
    match db.hscan(
        key,
        *cursor,
        pattern.as_deref(),
        count.unwrap_or(10),
        *no_values,
    ) {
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

pub(super) fn exec_hexpire(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Hexpire {
        key,
        expire_ms,
        is_at,
        condition,
        fields,
    } = cmd
    else {
        unreachable!()
    };
    match db
        .table
        .hexpire(key, *expire_ms, *is_at, *condition, fields)
    {
        Ok(res) => {
            changelog.record(cmd);
            notify_hexpire_result(db, key, fields, &res);
            write_resp_array_header(out, res.len());
            for code in res {
                write_resp_integer(out, code);
            }
        }
        Err(e) => write_resp_err(out, e),
    }
    false
}

pub(super) fn exec_httl(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Httl {
        key,
        is_ms,
        is_expiretime,
        fields,
    } = cmd
    else {
        unreachable!()
    };
    match db.table.httl(key, *is_ms, *is_expiretime, fields) {
        Ok(res) => {
            write_resp_array_header(out, res.len());
            for code in res {
                write_resp_integer(out, code);
            }
        }
        Err(e) => write_resp_err(out, e),
    }
    false
}

pub(super) fn exec_hpersist(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Hpersist { key, fields } = cmd else {
        unreachable!()
    };
    match db.table.hpersist(key, fields) {
        Ok(res) => {
            changelog.record(cmd);
            if res.contains(&1) {
                notify_hpersist_result(key, fields, &res);
            }
            write_resp_array_header(out, res.len());
            for code in res {
                write_resp_integer(out, code);
            }
        }
        Err(e) => write_resp_err(out, e),
    }
    false
}

pub(super) fn exec_hgetex(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Hgetex {
        key,
        expire,
        fields,
    } = cmd
    else {
        unreachable!()
    };
    match db.table.hgetex(key, *expire, fields) {
        Ok((vals, event)) => {
            if let Some((event, changed)) = event {
                changelog.record(cmd);
                notify_hash_event_then_del(db, key, event, &changed);
            }
            write_resp_array_header(out, vals.len());
            for v in vals {
                match v {
                    Some(val) => write_resp_bulk(out, &val),
                    None => write_resp_null(out),
                }
            }
        }
        Err(e) => write_resp_err(out, e),
    }
    false
}

pub(super) fn exec_hsetex(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Hsetex {
        key,
        condition,
        expire,
        pairs,
    } = cmd
    else {
        unreachable!()
    };
    let existed = db.exists(key);
    match db
        .table
        .hsetex(key.clone(), *condition, *expire, pairs.clone())
    {
        Ok(applied) => {
            if applied {
                changelog.record(cmd);
                notify_hsetex_applied(db, key, expire, pairs);
                write_resp_integer(out, 1);
            } else {
                // Nothing set, but expired fields may have been
                // the last ones: the hash is gone.
                if existed {
                    notify_del_if_gone(db, key);
                }
                write_resp_integer(out, 0);
            }
        }
        Err(e) => write_resp_err(out, e),
    }
    false
}
