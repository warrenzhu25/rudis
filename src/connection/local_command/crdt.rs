//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_crdt_del(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CrdtDel(key) = cmd else {
        unreachable!()
    };
    let removed = db.crdt_del(key);
    if removed {
        changelog.crdt_effect(cmd, || db.crdt_store.register_payload(key));
        write_resp_integer(out, 1);
    } else {
        write_resp_integer(out, 0);
    }
    false
}

pub(super) fn exec_crdt_incrby(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CrdtIncrby { key, delta } = cmd else {
        unreachable!()
    };
    match db.crdt_incrby(key.clone(), *delta) {
        Ok(val) => {
            changelog.crdt_effect(cmd, || db.crdt_store.counter_payload(key));
            write_resp_integer(out, val);
        }
        // Refused: the counter is unchanged, so nothing is logged.
        Err(e) => out.extend_from_slice(format!("-ERR {e}\r\n").as_bytes()),
    }
    false
}

pub(super) fn exec_crdt_srem(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CrdtSrem { key, member } = cmd else {
        unreachable!()
    };
    let removed = db.crdt_srem(key, member);
    if !removed.is_empty() {
        changelog.crdt_effect(cmd, || {
            crate::crdt::CrdtStore::set_removal_payload(key, &removed)
        });
        write_resp_integer(out, 1);
    } else {
        write_resp_integer(out, 0);
    }
    false
}

pub(super) fn exec_crdt_merge(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CrdtMerge(payload) = cmd else {
        unreachable!()
    };
    match db.crdt_merge(payload) {
        Ok(count) => {
            // Merging is a pure function of the payload and the
            // current state, so it is logged as issued.
            changelog.record(cmd);
            write_resp_integer(out, count as i64);
        }
        Err(e) => {
            let err_resp = format!("-ERR {}\r\n", e);
            out.extend_from_slice(err_resp.as_bytes());
        }
    }
    false
}

pub(super) fn exec_crdt_gc(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CrdtGc(horizon) = cmd else {
        unreachable!()
    };
    let aof = changelog.aof;
    // Logged with its absolute cutoff: replaying a TTL later would
    // prune more than this did.
    let cutoff = horizon.cutoff_ms();
    let (regs, set_tombstones) = db.crdt_gc(cutoff);
    if regs + set_tombstones > 0 {
        crate::replication::log_shard_mutation(db.port, db.shard_id, aof, || {
            Command::CrdtGc(crate::crdt::GcHorizon::Before(cutoff))
        });
    }
    out.extend_from_slice(b"*4\r\n");
    write_resp_bulk(out, b"registers_pruned");
    write_resp_integer(out, regs as i64);
    write_resp_bulk(out, b"set_tombstones_pruned");
    write_resp_integer(out, set_tombstones as i64);
    false
}
