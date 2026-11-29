//! `execute_local_command` for this command group.

use super::*;

/// PROBABILISTIC COMMANDS
pub(super) fn exec_bf_reserve(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::BfReserve {
        key,
        error_rate,
        capacity,
    } = cmd
    else {
        unreachable!()
    };
    if db.probabilistic_store.bloom_filters.contains_key(key) {
        out.extend_from_slice(b"-ERR item exists\r\n");
    } else {
        match crate::probabilistic::BloomFilter::try_new(*capacity, *error_rate) {
            Ok(bf) => {
                db.probabilistic_store.bloom_filters.insert(key.clone(), bf);
                changelog.record(cmd);
                out.extend_from_slice(b"+OK\r\n");
            }
            Err(e) => out.extend_from_slice(format!("-ERR {e}\r\n").as_bytes()),
        }
    }
    false
}

pub(super) fn exec_bf_add(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::BfAdd { key, item } = cmd else {
        unreachable!()
    };
    let bf = db
        .probabilistic_store
        .bloom_filters
        .entry(key.clone())
        .or_insert_with(|| crate::probabilistic::BloomFilter::new(1000, 0.01));
    let added = bf.add(item);
    if added {
        changelog.record(cmd);
        out.extend_from_slice(b":1\r\n");
    } else {
        out.extend_from_slice(b":0\r\n");
    }
    false
}

pub(super) fn exec_bf_madd(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::BfMadd { key, items } = cmd else {
        unreachable!()
    };
    let bf = db
        .probabilistic_store
        .bloom_filters
        .entry(key.clone())
        .or_insert_with(|| crate::probabilistic::BloomFilter::new(1000, 0.01));
    out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
    let mut any_added = false;
    for it in items {
        let added = bf.add(it);
        if added {
            any_added = true;
            out.extend_from_slice(b":1\r\n");
        } else {
            out.extend_from_slice(b":0\r\n");
        }
    }
    if any_added {
        changelog.record(cmd);
    }
    false
}

pub(super) fn exec_bf_exists(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::BfExists { key, item } = cmd else {
        unreachable!()
    };
    if let Some(bf) = db.probabilistic_store.bloom_filters.get(key) {
        if bf.contains(item) {
            out.extend_from_slice(b":1\r\n");
        } else {
            out.extend_from_slice(b":0\r\n");
        }
    } else {
        out.extend_from_slice(b":0\r\n");
    }
    false
}

pub(super) fn exec_bf_mexists(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::BfMexists { key, items } = cmd else {
        unreachable!()
    };
    out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
    if let Some(bf) = db.probabilistic_store.bloom_filters.get(key) {
        for it in items {
            if bf.contains(it) {
                out.extend_from_slice(b":1\r\n");
            } else {
                out.extend_from_slice(b":0\r\n");
            }
        }
    } else {
        for _ in items {
            out.extend_from_slice(b":0\r\n");
        }
    }
    false
}

pub(super) fn exec_bf_info(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::BfInfo(key) = cmd else {
        unreachable!()
    };
    if let Some(bf) = db.probabilistic_store.bloom_filters.get(key) {
        out.extend_from_slice(b"*8\r\n");
        write_resp_bulk(out, b"Capacity");
        write_resp_integer(out, bf.capacity as i64);
        write_resp_bulk(out, b"Size");
        write_resp_integer(out, (bf.bits.len() * 8) as i64);
        write_resp_bulk(out, b"Number of filters");
        write_resp_integer(out, 1);
        write_resp_bulk(out, b"Number of items inserted");
        write_resp_integer(out, bf.count as i64);
    } else {
        out.extend_from_slice(b"-ERR not found\r\n");
    }
    false
}

pub(super) fn exec_cf_reserve(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CfReserve { key, capacity } = cmd else {
        unreachable!()
    };
    if db.probabilistic_store.cuckoo_filters.contains_key(key) {
        out.extend_from_slice(b"-ERR item exists\r\n");
    } else {
        match crate::probabilistic::CuckooFilter::try_new(*capacity) {
            Ok(cf) => {
                db.probabilistic_store
                    .cuckoo_filters
                    .insert(key.clone(), cf);
                changelog.record(cmd);
                out.extend_from_slice(b"+OK\r\n");
            }
            Err(e) => out.extend_from_slice(format!("-ERR {e}\r\n").as_bytes()),
        }
    }
    false
}

pub(super) fn exec_cf_add(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CfAdd { key, item } = cmd else {
        unreachable!()
    };
    let cf = db
        .probabilistic_store
        .cuckoo_filters
        .entry(key.clone())
        .or_insert_with(|| crate::probabilistic::CuckooFilter::new(1000));
    match cf.add(item) {
        Ok(_) => {
            changelog.record(cmd);
            out.extend_from_slice(b":1\r\n");
        }
        Err(e) => {
            // A failed insert has already kicked fingerprints
            // around (and dropped one); replaying it does the same.
            changelog.record(cmd);
            out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes());
        }
    }
    false
}

pub(super) fn exec_cf_addnx(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CfAddnx { key, item } = cmd else {
        unreachable!()
    };
    let cf = db
        .probabilistic_store
        .cuckoo_filters
        .entry(key.clone())
        .or_insert_with(|| crate::probabilistic::CuckooFilter::new(1000));
    if cf.contains(item) {
        out.extend_from_slice(b":0\r\n");
    } else {
        match cf.add(item) {
            Ok(_) => {
                changelog.record(cmd);
                out.extend_from_slice(b":1\r\n");
            }
            Err(e) => {
                // As in CF.ADD, the failed insert changed the filter.
                changelog.record(cmd);
                out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes());
            }
        }
    }
    false
}

pub(super) fn exec_cf_exists(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::CfExists { key, item } = cmd else {
        unreachable!()
    };
    if let Some(cf) = db.probabilistic_store.cuckoo_filters.get(key) {
        if cf.contains(item) {
            out.extend_from_slice(b":1\r\n");
        } else {
            out.extend_from_slice(b":0\r\n");
        }
    } else {
        out.extend_from_slice(b":0\r\n");
    }
    false
}

pub(super) fn exec_cf_del(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CfDel { key, item } = cmd else {
        unreachable!()
    };
    if let Some(cf) = db.probabilistic_store.cuckoo_filters.get_mut(key) {
        if cf.delete(item) {
            changelog.record(cmd);
            out.extend_from_slice(b":1\r\n");
        } else {
            out.extend_from_slice(b":0\r\n");
        }
    } else {
        out.extend_from_slice(b":0\r\n");
    }
    false
}

pub(super) fn exec_cf_info(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::CfInfo(key) = cmd else {
        unreachable!()
    };
    if let Some(cf) = db.probabilistic_store.cuckoo_filters.get(key) {
        out.extend_from_slice(b"*6\r\n");
        write_resp_bulk(out, b"Size");
        write_resp_integer(out, (cf.num_buckets * 4 * 2) as i64);
        write_resp_bulk(out, b"Number of buckets");
        write_resp_integer(out, cf.num_buckets as i64);
        write_resp_bulk(out, b"Number of items inserted");
        write_resp_integer(out, cf.count as i64);
    } else {
        out.extend_from_slice(b"-ERR not found\r\n");
    }
    false
}

pub(super) fn exec_cms_initbydim(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CmsInitbydim { key, width, depth } = cmd else {
        unreachable!()
    };
    match crate::probabilistic::CountMinSketch::try_new(*width, *depth) {
        Ok(cms) => {
            db.probabilistic_store.cms_sketches.insert(key.clone(), cms);
            changelog.record(cmd);
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(e) => out.extend_from_slice(format!("-ERR {e}\r\n").as_bytes()),
    }
    false
}

pub(super) fn exec_cms_incrby(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::CmsIncrby { key, pairs } = cmd else {
        unreachable!()
    };
    let cms = db
        .probabilistic_store
        .cms_sketches
        .entry(key.clone())
        .or_insert_with(|| crate::probabilistic::CountMinSketch::new(2000, 5));
    out.extend_from_slice(format!("*{}\r\n", pairs.len()).as_bytes());
    for (item, delta) in pairs {
        let count = cms.incr_by(item, *delta);
        write_resp_integer(out, count as i64);
    }
    changelog.record(cmd);
    false
}

pub(super) fn exec_cms_query(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::CmsQuery { key, items } = cmd else {
        unreachable!()
    };
    out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
    if let Some(cms) = db.probabilistic_store.cms_sketches.get(key) {
        for it in items {
            let count = cms.query(it);
            write_resp_integer(out, count as i64);
        }
    } else {
        for _ in items {
            write_resp_integer(out, 0);
        }
    }
    false
}

pub(super) fn exec_cms_info(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::CmsInfo(key) = cmd else {
        unreachable!()
    };
    if let Some(cms) = db.probabilistic_store.cms_sketches.get(key) {
        out.extend_from_slice(b"*6\r\n");
        write_resp_bulk(out, b"width");
        write_resp_integer(out, cms.width as i64);
        write_resp_bulk(out, b"depth");
        write_resp_integer(out, cms.depth as i64);
        write_resp_bulk(out, b"count");
        write_resp_integer(out, cms.total_count as i64);
    } else {
        out.extend_from_slice(b"-ERR not found\r\n");
    }
    false
}

pub(super) fn exec_topk_add(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::TopkAdd { key, items } = cmd else {
        unreachable!()
    };
    let tk = db
        .probabilistic_store
        .topk_trackers
        .entry(key.clone())
        .or_insert_with(|| crate::probabilistic::TopK::new(50));
    out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
    for it in items {
        if let Some(evicted) = tk.add(it.clone(), 1) {
            write_resp_bulk(out, &evicted);
        } else {
            write_resp_null(out);
        }
    }
    changelog.record(cmd);
    false
}

pub(super) fn exec_topk_query(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::TopkQuery { key, items } = cmd else {
        unreachable!()
    };
    out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
    if let Some(tk) = db.probabilistic_store.topk_trackers.get(key) {
        for it in items {
            if tk.query(it) {
                out.extend_from_slice(b":1\r\n");
            } else {
                out.extend_from_slice(b":0\r\n");
            }
        }
    } else {
        for _ in items {
            out.extend_from_slice(b":0\r\n");
        }
    }
    false
}

pub(super) fn exec_topk_list(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::TopkList(key) = cmd else {
        unreachable!()
    };
    if let Some(tk) = db.probabilistic_store.topk_trackers.get(key) {
        let items = tk.list();
        out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
        for (item, _) in items {
            write_resp_bulk(out, &item);
        }
    } else {
        out.extend_from_slice(b"*0\r\n");
    }
    false
}

pub(super) fn exec_topk_info(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::TopkInfo(key) = cmd else {
        unreachable!()
    };
    if let Some(tk) = db.probabilistic_store.topk_trackers.get(key) {
        out.extend_from_slice(b"*4\r\n");
        write_resp_bulk(out, b"k");
        write_resp_integer(out, tk.k as i64);
        write_resp_bulk(out, b"width");
        write_resp_integer(out, tk.items.len() as i64);
    } else {
        out.extend_from_slice(b"-ERR not found\r\n");
    }
    false
}

pub(super) fn exec_prob_restore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::ProbRestore { kind, key, payload } = cmd else {
        unreachable!()
    };
    match db.probabilistic_store.restore(*kind, key.clone(), payload) {
        Ok(()) => {
            changelog.record(cmd);
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(e) => {
            out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes());
        }
    }
    false
}
