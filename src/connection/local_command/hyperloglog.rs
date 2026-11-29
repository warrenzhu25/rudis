//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_pfadd(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Pfadd { key, elements } = cmd else {
        unreachable!()
    };
    match db.pfadd(key.clone(), elements) {
        Ok(updated) => {
            if updated {
                changelog.record(cmd);
                notify_keyspace_event(NOTIFY_STRING, "pfadd", key);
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

pub(super) fn exec_pfcount(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Pfcount { keys } = cmd else {
        unreachable!()
    };
    match db.pfcount(keys) {
        Ok(count) => {
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_pfmerge(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Pfmerge { destkey, srckeys } = cmd else {
        unreachable!()
    };
    match db.pfmerge(destkey.clone(), srckeys) {
        Ok(()) => {
            changelog.record(cmd);
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_pfdebug_getreg(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::PfdebugGetreg(key) = cmd else {
        unreachable!()
    };
    match db.pfdebug_getreg(key) {
        Ok(regs) => {
            out.extend_from_slice(b"*16384\r\n");
            for r in regs {
                out.extend_from_slice(format!(":{}\r\n", r).as_bytes());
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_pfdebug_encoding(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::PfdebugEncoding(key) = cmd else {
        unreachable!()
    };
    match db.pfdebug_encoding(key) {
        Ok(enc) => {
            out.extend_from_slice(format!("+{}\r\n", enc).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_pfdebug_todense(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::PfdebugTodense(key) = cmd else {
        unreachable!()
    };
    match db.pfdebug_todense(key) {
        Ok(changed) => {
            if changed {
                changelog.record(cmd);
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
