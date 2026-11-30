//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_json_mget(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::JsonMget { keys, path } = cmd else {
        unreachable!()
    };
    let results = router.json_mget(keys, &path).await;
    write_resp_array_header(out, results.len());
    for val in results {
        match val {
            Some(s) => write_resp_bulk(out, s.as_bytes()),
            None => write_resp_null(out),
        }
    }
    false
}
