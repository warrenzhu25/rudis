//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_crdt_dump(router: &Router, out: &mut Vec<u8>) -> bool {
    let mut payload = router.local_db.borrow().crdt_dump();
    for sid in 0..router.num_shards {
        if sid != router.shard_id {
            let res = router.execute_remote(sid, Command::CrdtDump).await;
            if let Some(first_nl) = res.iter().position(|&b| b == b'\n')
                && res.len() > first_nl + 2
            {
                let chunk = &res[first_nl + 1..res.len() - 2];
                payload.extend_from_slice(chunk);
            }
        }
    }
    write_resp_bulk(out, &payload);
    false
}

pub(super) async fn exec_crdt_merge(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::CrdtMerge(payload) = cmd else {
        unreachable!()
    };
    // Each shard merges, and logs, only the keys it owns.
    let parts = match router.split_crdt_payload(&payload) {
        Ok(parts) => parts,
        Err(e) => {
            let err_resp = format!("-ERR {}\r\n", e);
            out.extend_from_slice(err_resp.as_bytes());
            return false;
        }
    };
    let mut total_merged = 0;
    for (sid, part) in parts {
        let res = router.execute_on_shard(sid, Command::CrdtMerge(part)).await;
        if let Ok(s) = std::str::from_utf8(&res)
            && let Some(num_str) = s.strip_prefix(':').and_then(|x| x.split("\r\n").next())
            && let Ok(n) = num_str.parse::<usize>()
        {
            total_merged += n;
        }
    }
    write_resp_integer(out, total_merged as i64);
    false
}

pub(super) async fn exec_crdt_gc(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::CrdtGc(horizon) = cmd else {
        unreachable!()
    };
    // One absolute cutoff for every shard, so they all log (and a
    // replica applies) the same GC.
    let before = Command::CrdtGc(crate::crdt::GcHorizon::Before(horizon.cutoff_ms()));
    let (mut total_regs, mut total_sets) = (0, 0);
    for sid in 0..router.num_shards {
        let res = router.execute_on_shard(sid, before.clone()).await;
        if let Ok(s) = std::str::from_utf8(&res) {
            let parts: Vec<&str> = s.split("\r\n").collect();
            if parts.len() >= 7 {
                if let Ok(r) = parts[3].trim_start_matches(':').parse::<usize>() {
                    total_regs += r;
                }
                if let Ok(st) = parts[6].trim_start_matches(':').parse::<usize>() {
                    total_sets += st;
                }
            }
        }
    }
    out.extend_from_slice(b"*4\r\n");
    write_resp_bulk(out, b"registers_pruned");
    write_resp_integer(out, total_regs as i64);
    write_resp_bulk(out, b"set_tombstones_pruned");
    write_resp_integer(out, total_sets as i64);
    false
}
