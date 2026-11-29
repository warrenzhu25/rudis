//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_select(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Select(idx) = cmd else {
        unreachable!()
    };
    if *idx as usize >= crate::config::databases_count() {
        out.extend_from_slice(errors::DB_INDEX_OUT_OF_RANGE_REPLY);
    } else {
        let d = *idx as usize;
        CURRENT_DB.set(d);
        db.select_db(d);
        out.extend_from_slice(b"+OK\r\n");
    }
    false
}

pub(super) fn exec_ping(cmd: &Command, out: &mut Vec<u8>) -> bool {
    let Command::Ping(msg) = cmd else {
        unreachable!()
    };
    match msg {
        Some(m) => {
            out.extend_from_slice(format!("${}\r\n", m.len()).as_bytes());
            out.extend_from_slice(m);
            out.extend_from_slice(b"\r\n");
        }
        None => {
            out.extend_from_slice(b"+PONG\r\n");
        }
    }
    false
}
