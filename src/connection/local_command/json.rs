//! `execute_local_command` for this command group.

use super::*;

/// REDISJSON COMMANDS
pub(super) fn exec_json_set(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::JsonSet {
        key,
        path,
        json_val,
        nx,
        xx,
    } = cmd
    else {
        unreachable!()
    };
    match db.json_store.json_set(key, path, json_val, *nx, *xx) {
        Ok(true) => {
            changelog.record(cmd);
            if let Some(doc) = db.json_store.get(key).cloned() {
                let k_str = String::from_utf8_lossy(key);
                db.index_json_document_local(&k_str, &doc);
                crate::search::index_json_document_hook(&k_str, &doc);
            }
            out.extend_from_slice(b"+OK\r\n");
        }
        Ok(false) => {
            write_resp_null(out);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_json_get(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::JsonGet { key, paths } = cmd else {
        unreachable!()
    };
    let path_refs: Vec<&str> = paths.iter().map(|p| p.as_str()).collect();
    match db.json_store.json_get(key, &path_refs) {
        Some(res) => {
            write_resp_bulk(out, res.as_bytes());
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) fn exec_json_del(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::JsonDel { key, path } = cmd else {
        unreachable!()
    };
    let count = db.json_store.json_del(key, path.as_deref());
    if count > 0 {
        changelog.record(cmd);
        let k_str = String::from_utf8_lossy(key);
        if let Some(doc) = db.json_store.get(key).cloned() {
            db.index_json_document_local(&k_str, &doc);
            crate::search::index_json_document_hook(&k_str, &doc);
        } else {
            db.delete_document_local(&k_str);
            crate::search::delete_document_hook(&k_str);
        }
    }
    write_resp_integer(out, count as i64);
    false
}

pub(super) fn exec_json_type(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::JsonType { key, path } = cmd else {
        unreachable!()
    };
    match db.json_store.json_type(key, path.as_deref()) {
        Some(t) => {
            out.extend_from_slice(format!("+{}\r\n", t).as_bytes());
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) fn exec_json_num_incr_by(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::JsonNumIncrBy { key, path, delta } = cmd else {
        unreachable!()
    };
    match db.json_store.json_numincrby(key, path, *delta) {
        Ok(new_val) => {
            changelog.record(cmd);
            if let Some(doc) = db.json_store.get(key) {
                crate::search::index_json_document_hook(&String::from_utf8_lossy(key), doc);
            }
            write_resp_bulk(out, new_val.as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_json_num_mult_by(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::JsonNumMultBy { key, path, factor } = cmd else {
        unreachable!()
    };
    match db.json_store.json_nummultby(key, path, *factor) {
        Ok(res) => {
            changelog.record(cmd);
            if let Some(doc) = db.json_store.get(key) {
                crate::search::index_json_document_hook(&String::from_utf8_lossy(key), doc);
            }
            write_resp_bulk(out, res.as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_json_str_append(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::JsonStrAppend { key, path, value } = cmd else {
        unreachable!()
    };
    match db.json_store.json_strappend(key, path.as_deref(), value) {
        Ok(new_len) => {
            changelog.record(cmd);
            if let Some(doc) = db.json_store.get(key) {
                crate::search::index_json_document_hook(&String::from_utf8_lossy(key), doc);
            }
            write_resp_integer(out, new_len as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_json_str_len(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::JsonStrLen { key, path } = cmd else {
        unreachable!()
    };
    match db.json_store.json_strlen(key, path.as_deref()) {
        Some(len) => {
            write_resp_integer(out, len as i64);
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) fn exec_json_arr_append(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::JsonArrAppend { key, path, values } = cmd else {
        unreachable!()
    };
    let val_refs: Vec<&str> = values.iter().map(|v| v.as_str()).collect();
    match db.json_store.json_arrappend(key, path, &val_refs) {
        Ok(new_len) => {
            changelog.record(cmd);
            if let Some(doc) = db.json_store.get(key) {
                crate::search::index_json_document_hook(&String::from_utf8_lossy(key), doc);
            }
            write_resp_integer(out, new_len as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_json_arr_len(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::JsonArrLen { key, path } = cmd else {
        unreachable!()
    };
    match db.json_store.json_arrlen(key, path.as_deref()) {
        Some(len) => {
            write_resp_integer(out, len as i64);
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) fn exec_json_arr_pop(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::JsonArrPop { key, path, index } = cmd else {
        unreachable!()
    };
    match db.json_store.json_arrpop(key, path.as_deref(), *index) {
        Some(popped) => {
            changelog.record(cmd);
            if let Some(doc) = db.json_store.get(key) {
                crate::search::index_json_document_hook(&String::from_utf8_lossy(key), doc);
            }
            write_resp_bulk(out, popped.as_bytes());
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) fn exec_json_obj_keys(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::JsonObjKeys { key, path } = cmd else {
        unreachable!()
    };
    match db.json_store.json_objkeys(key, path.as_deref()) {
        Some(keys) => {
            out.extend_from_slice(format!("*{}\r\n", keys.len()).as_bytes());
            for k in keys {
                write_resp_bulk(out, k.as_bytes());
            }
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) fn exec_json_obj_len(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::JsonObjLen { key, path } = cmd else {
        unreachable!()
    };
    match db.json_store.json_objlen(key, path.as_deref()) {
        Some(len) => {
            write_resp_integer(out, len as i64);
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) fn exec_json_toggle(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::JsonToggle { key, path } = cmd else {
        unreachable!()
    };
    match db.json_store.json_toggle(key, path) {
        Ok(b) => {
            changelog.record(cmd);
            if let Some(doc) = db.json_store.get(key) {
                crate::search::index_json_document_hook(&String::from_utf8_lossy(key), doc);
            }
            write_resp_bulk(out, b.as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_json_clear(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::JsonClear { key, path } = cmd else {
        unreachable!()
    };
    let cleared = db.json_store.json_clear(key, path.as_deref());
    if cleared > 0 {
        changelog.record(cmd);
        if let Some(doc) = db.json_store.get(key) {
            crate::search::index_json_document_hook(&String::from_utf8_lossy(key), doc);
        }
    }
    write_resp_integer(out, cleared as i64);
    false
}
