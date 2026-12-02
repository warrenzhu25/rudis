//! `execute_local_command` for this command group.

use super::*;

pub(in crate::connection) fn write_function_stats(port: u16, out: &mut Vec<u8>) -> bool {
    let libs = crate::scripting::list_functions();
    let lib_count = libs.len();
    let func_count: usize = libs.iter().map(|l| l.functions.len()).sum();
    if CURRENT_CLIENT_RESP3.get() {
        out.extend_from_slice(b"%2\r\n");
    } else {
        out.extend_from_slice(b"*4\r\n");
    }
    write_resp_bulk(out, b"running_script");
    write_function_stats_running(out, port);
    write_resp_bulk(out, b"engines");
    if CURRENT_CLIENT_RESP3.get() {
        out.extend_from_slice(b"%1\r\n");
    } else {
        out.extend_from_slice(b"*2\r\n");
    }
    write_resp_bulk(out, b"LUA");
    if CURRENT_CLIENT_RESP3.get() {
        out.extend_from_slice(b"%2\r\n");
    } else {
        out.extend_from_slice(b"*4\r\n");
    }
    write_resp_bulk(out, b"libraries_count");
    write_resp_integer(out, lib_count as i64);
    write_resp_bulk(out, b"functions_count");
    write_resp_integer(out, func_count as i64);
    false
}

pub(super) fn exec_function_stats(db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    write_function_stats(db.port, out)
}

/// From a master or the AOF: function libraries are server-wide.
pub(super) fn exec_function_load(
    cmd: &Command,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::FunctionLoad { replace, code } = cmd else {
        unreachable!()
    };
    match crate::scripting::load_function(&String::from_utf8_lossy(code), *replace) {
        Ok(lib_name) => {
            changelog.record(cmd);
            write_resp_bulk(out, lib_name.as_bytes());
        }
        Err(err) => write_resp_err(out, err),
    }
    false
}

pub(super) fn exec_function_restore(
    cmd: &Command,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::FunctionRestore { payload, policy } = cmd else {
        unreachable!()
    };
    match crate::scripting::restore_functions(payload, policy) {
        Ok(()) => {
            changelog.record(cmd);
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(e) => write_resp_err(out, e),
    }
    false
}
