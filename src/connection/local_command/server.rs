//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_slowlog(cmd: &Command, out: &mut Vec<u8>) -> bool {
    let Command::Slowlog(args) = cmd else {
        unreachable!()
    };
    let sub = if !args.is_empty() {
        args[0].to_ascii_lowercase()
    } else {
        b"get".to_vec()
    };
    if sub == b"reset" {
        crate::slowlog::slowlog_reset();
        out.extend_from_slice(b"+OK\r\n");
    } else if sub == b"len" {
        let len = crate::slowlog::slowlog_len();
        out.extend_from_slice(format!(":{}\r\n", len).as_bytes());
    } else if sub == b"help" {
        let help_lines = [
            "SLOWLOG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "GET [<count>]",
            "    Return top <count> entries from the slowlog (default: 10, -1 for all).",
            "LEN",
            "    Return the length of the slowlog.",
            "RESET",
            "    Reset the slowlog, clearing all entries.",
            "HELP",
            "    Return top-level help about SLOWLOG subcommands.",
        ];
        out.extend_from_slice(format!("*{}\r\n", help_lines.len()).as_bytes());
        for line in help_lines {
            out.extend_from_slice(format!("${}\r\n{}\r\n", line.len(), line).as_bytes());
        }
    } else {
        let count = if args.len() > 1 {
            match std::str::from_utf8(&args[1])
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
            {
                Some(c) if c < -1 => {
                    out.extend_from_slice(b"-ERR count should be greater than or equal to -1\r\n");
                    return false;
                }
                Some(c) => Some(c),
                None => None,
            }
        } else {
            None
        };
        let entries = crate::slowlog::slowlog_get(count);
        crate::slowlog::write_slowlog_entries_resp(&entries, out);
    }
    false
}

pub(super) fn exec_flushdb(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let is_all = matches!(cmd, Command::Flushall);
    let cur_db = db.current_db;
    if HAS_WATCHED_KEYS.load(std::sync::atomic::Ordering::Relaxed) {
        let watched_keys_for_port: Vec<(usize, Bytes)> = {
            let map = WATCHED_KEYS.read();
            map.get(&db.port)
                .map(|m| m.keys().cloned().collect())
                .unwrap_or_default()
        };
        for (w_db, k) in watched_keys_for_port {
            if (is_all || w_db == cur_db)
                && db.table_for_db(w_db).is_some()
                && db.table_for_db_mut(w_db).exists(k.as_ref())
            {
                touch_watched_key_in_db(db.port, w_db, k.as_ref());
            }
        }
    }
    if is_all {
        db.flushall();
    } else {
        db.flushdb();
    }
    changelog.record(cmd);
    crate::block::get_block_hub_for_port(db.port)
        .lock()
        .notify_all_streams(db);
    out.extend_from_slice(b"+OK\r\n");
    false
}

pub(super) fn exec_swapdb(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Swapdb { db1, db2 } = cmd else {
        unreachable!()
    };
    let num_dbs = crate::config::databases_count();
    if *db1 < 0 || *db2 < 0 || (*db1 as usize) >= num_dbs || (*db2 as usize) >= num_dbs {
        out.extend_from_slice(errors::DB_INDEX_OUT_OF_RANGE_REPLY);
        return false;
    }
    let (d1, d2) = (*db1 as usize, *db2 as usize);
    if HAS_WATCHED_KEYS.load(std::sync::atomic::Ordering::Relaxed) {
        // As `touch_live_watched_keys_on_swapdb`.
        let keys: Vec<(usize, Bytes)> = WATCHED_KEYS
            .read()
            .get(&node_port(db.port))
            .map(|m| {
                m.keys()
                    .filter(|(w, _)| *w == d1 || *w == d2)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        for (w_db, k) in keys {
            let live = [d1, d2]
                .iter()
                .any(|&d| db.table_for_db(d).is_some() && db.table_for_db_mut(d).exists(&k));
            if live {
                touch_watched_key_in_db(db.port, w_db, &k);
            }
        }
    }
    db.swap_dbs(d1, d2);
    changelog.record(cmd);
    out.extend_from_slice(b"+OK\r\n");
    false
}

pub(super) fn exec_time(out: &mut Vec<u8>) -> bool {
    let now = crate::clock::system_now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs();
    let micros = now.subsec_micros();
    out.extend_from_slice(
        format!(
            "*2\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
            secs.to_string().len(),
            secs,
            micros.to_string().len(),
            micros
        )
        .as_bytes(),
    );
    false
}

pub(super) fn exec_memory(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Memory(sub) = cmd else {
        unreachable!()
    };
    match sub {
        MemorySubcommand::Usage { key } => {
            if let Some((val, _)) = db.get_entry(key) {
                let size = 24 + key.len() + val.approx_bytes();
                write_resp_integer(out, size as i64);
            } else {
                write_resp_null(out);
            }
        }
        MemorySubcommand::Stats => {
            // Inside a script or another shard's batch: this
            // shard's figures only.
            let report = crate::allocator::MemoryReport {
                breakdown: db.memory_breakdown(),
                used: db.total_used_memory(),
                maxmemory: 0,
                alloc: crate::allocator::get_allocator_stats(),
            };
            crate::allocator::format_memory_stats(&report, out);
        }
        _ => {
            out.extend_from_slice(b"+OK\r\n");
        }
    }
    false
}

pub(super) fn exec_debug(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Debug(args) = cmd else {
        unreachable!()
    };
    let aof = changelog.aof;
    if let Some(sub) = args.first() {
        if sub.eq_ignore_ascii_case(b"object") {
            if let Some(key) = args.get(1) {
                // As stored, expired keys included (see above).
                let _raw = ReplayingWrites::new();
                if let Some(enc) = db.object_encoding(key) {
                    let (lru, idle) = db.lru_and_idletime(key).unwrap_or((0, 0));
                    out.extend_from_slice(format!("+Value at:0x12345678 refcount:1 encoding:{} serializedlength:10 lru:{} lru_seconds_idle:{}\r\n", enc, lru, idle).as_bytes());
                } else {
                    out.extend_from_slice(b"-ERR no such key\r\n");
                }
                return false;
            }
        } else if sub.eq_ignore_ascii_case(b"pause-cron") {
            let flag = args.get(1).map(|v| v.as_ref() == b"1").unwrap_or(false);
            PAUSE_CRON.store(flag, std::sync::atomic::Ordering::Relaxed);
            out.extend_from_slice(b"+OK\r\n");
            return false;
        } else if sub.eq_ignore_ascii_case(b"set-allow-access-expired") {
            let flag = args.get(1).map(|v| v.as_ref() == b"1").unwrap_or(false);
            ALLOW_ACCESS_EXPIRED.store(flag, std::sync::atomic::Ordering::Relaxed);
            out.extend_from_slice(b"+OK\r\n");
            return false;
        } else if sub.eq_ignore_ascii_case(b"set-active-expire") {
            out.extend_from_slice(b"+OK\r\n");
            return false;
        } else if sub.eq_ignore_ascii_case(b"sleep") {
            if let Some(arg) = args.get(1)
                && let Ok(s) = std::str::from_utf8(arg)
                && let Ok(secs) = s.parse::<f64>()
            {
                std::thread::sleep(std::time::Duration::from_secs_f64(secs));
            }
            out.extend_from_slice(b"+OK\r\n");
            return false;
        } else if sub.eq_ignore_ascii_case(b"panic") {
            panic!("DEBUG PANIC requested by client");
        }
    }
    crate::debug_cmd::execute_shard_debug(args, db, out, aof);
    false
}
