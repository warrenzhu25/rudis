//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_hexpire(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let (Command::Hexpire { ref key, .. }
    | Command::Httl { ref key, .. }
    | Command::Hpersist { ref key, .. }
    | Command::Hgetex { ref key, .. }
    | Command::Hsetex { ref key, .. }
    | Command::Xclaim { ref key, .. }
    | Command::Xautoclaim { ref key, .. }) = cmd
    else {
        unreachable!()
    };
    let target = router.target_shard(key);
    if target == router.shard_id {
        execute_local_command(
            &cmd,
            &mut router.local_db.borrow_mut(),
            out,
            router.aof().as_deref(),
        );
    } else {
        let res = router.execute_remote(target, cmd).await;
        out.extend_from_slice(&res);
    }
    false
}
