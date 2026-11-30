//! `execute_local_command` for this command group.

use super::*;
use std::sync::atomic::Ordering;

pub(super) fn exec_setbit(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Setbit { key, offset, value } = cmd else {
        unreachable!()
    };
    match db.setbit(key.clone(), *offset, *value) {
        Ok((old, changed)) => {
            if changed {
                crate::snapshot::note_changes(1);
                changelog.record(cmd);
            }
            notify_keyspace_event(NOTIFY_STRING, "setbit", key);
            out.extend_from_slice(format!(":{}\r\n", old).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_getbit(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Getbit { key, offset } = cmd else {
        unreachable!()
    };
    match db.getbit(key, *offset) {
        Ok(bit) => {
            out.extend_from_slice(format!(":{}\r\n", bit).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_bitcount(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Bitcount {
        key,
        start,
        end,
        is_bit,
    } = cmd
    else {
        unreachable!()
    };
    match db.bitcount(key, *start, *end, *is_bit) {
        Ok(count) => {
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_bitpos(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Bitpos {
        key,
        bit,
        start,
        end,
        is_bit,
    } = cmd
    else {
        unreachable!()
    };
    match db.bitpos(key, *bit, *start, *end, *is_bit) {
        Ok(pos) => {
            out.extend_from_slice(format!(":{}\r\n", pos).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_bitfield(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Bitfield { key, ops, readonly } = cmd else {
        unreachable!()
    };
    let aof = changelog.aof;
    match db.bitfield(key.clone(), ops) {
        Ok((results, changes)) => {
            if changes > 0 && !*readonly {
                crate::snapshot::note_changes(changes as u64);
                if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                    touch_watched_key(db.port, key.as_ref());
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
            write_resp_array_header(out, results.len());
            for res in results {
                match res {
                    Some(val) => {
                        write_resp_integer(out, val);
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

pub(super) fn exec_bitop(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Bitop {
        op,
        destkey,
        srckeys,
    } = cmd
    else {
        unreachable!()
    };
    let prev_kind = db.type_of(destkey.as_ref());
    match db.bitop(op, destkey.clone(), srckeys) {
        Ok(len) => {
            changelog.record(cmd);
            if len > 0 {
                notify_set_key_events_local(prev_kind, "string", destkey.as_ref());
                notify_keyspace_event(NOTIFY_STRING, "set", destkey);
            } else if prev_kind != "none" {
                notify_keyspace_event(NOTIFY_GENERIC, "del", destkey.as_ref());
            }
            out.extend_from_slice(format!(":{}\r\n", len).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}
