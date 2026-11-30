//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_bitop(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Bitop {
        ref op,
        ref destkey,
        ref srckeys,
    } = cmd
    else {
        unreachable!()
    };
    let first_shard = router.target_shard(destkey);
    let all_same = srckeys
        .iter()
        .all(|k| router.target_shard(k) == first_shard);
    if !all_same {
        if router.cluster_enabled {
            out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
        } else {
            out.extend_from_slice(
                &bitop_across_shards(router, op, destkey, srckeys, in_tx(client_id)).await,
            );
        }
        return false;
    }
    if first_shard == router.shard_id {
        execute_local_command(
            &cmd,
            &mut router.local_db.borrow_mut(),
            out,
            router.aof().as_deref(),
        );
    } else {
        let res = router.execute_remote(first_shard, cmd).await;
        out.extend_from_slice(&res);
    }
    false
}
