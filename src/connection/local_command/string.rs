//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_msetex(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Msetex {
        pairs,
        condition,
        expiry,
    } = cmd
    else {
        unreachable!()
    };
    let pass = match condition {
        MsetexCondition::None => true,
        MsetexCondition::Nx => pairs.iter().all(|(k, _)| !db.exists(k)),
        MsetexCondition::Xx => pairs.iter().all(|(k, _)| db.exists(k)),
    };

    if !pass {
        out.extend_from_slice(b":0\r\n");
        return false;
    }

    for (k, v) in pairs {
        let ttl = match expiry {
            MsetexExpiry::None => None,
            MsetexExpiry::KeepTtl => db.get_entry(k).and_then(|(_, exp)| exp),
            MsetexExpiry::ExpireIn(d) => Some(*d),
        };
        db.set(k.clone(), v.clone(), ttl);
    }
    changelog.record(cmd);
    match condition {
        MsetexCondition::None => {
            out.extend_from_slice(b"+OK\r\n");
        }
        MsetexCondition::Nx | MsetexCondition::Xx => {
            out.extend_from_slice(b":1\r\n");
        }
    }
    false
}

pub(in crate::connection) fn write_lcs_reply(
    s1: &[u8],
    s2: &[u8],
    len_only: bool,
    idx: bool,
    min_match_len: usize,
    with_match_len: bool,
    out: &mut Vec<u8>,
) -> bool {
    let m = s1.len();
    let n = s2.len();
    if let Some(err) = lcs_table_too_big(m, n) {
        write_resp_err(out, err);
        return false;
    }

    let mut dp = vec![vec![0u32; n + 1]; m + 1];
    for i in 1..=m {
        for j in 1..=n {
            if s1[i - 1] == s2[j - 1] {
                dp[i][j] = dp[i - 1][j - 1] + 1;
            } else {
                dp[i][j] = dp[i - 1][j].max(dp[i][j - 1]);
            }
        }
    }

    let lcs_len = dp[m][n] as usize;

    if len_only {
        out.extend_from_slice(format!(":{}\r\n", lcs_len).as_bytes());
        return false;
    }

    if idx {
        let mut matches = Vec::new();
        let mut i = m;
        let mut j = n;
        while i > 0 && j > 0 {
            if s1[i - 1] == s2[j - 1] {
                let end1 = i - 1;
                let end2 = j - 1;
                while i > 0 && j > 0 && s1[i - 1] == s2[j - 1] {
                    i -= 1;
                    j -= 1;
                }
                let start1 = i;
                let start2 = j;
                let match_len = end1 - start1 + 1;
                if match_len >= min_match_len {
                    matches.push(((start1, end1), (start2, end2), match_len));
                }
            } else if dp[i - 1][j] >= dp[i][j - 1] {
                i -= 1;
            } else {
                j -= 1;
            }
        }

        out.extend_from_slice(b"*4\r\n$7\r\nmatches\r\n");
        write_resp_array_header(out, matches.len());
        for ((s1_idx, e1_idx), (s2_idx, e2_idx), match_len) in matches {
            if with_match_len {
                out.extend_from_slice(
                    format!(
                        "*3\r\n*2\r\n:{}\r\n:{}\r\n*2\r\n:{}\r\n:{}\r\n:{}\r\n",
                        s1_idx, e1_idx, s2_idx, e2_idx, match_len
                    )
                    .as_bytes(),
                );
            } else {
                out.extend_from_slice(
                    format!(
                        "*2\r\n*2\r\n:{}\r\n:{}\r\n*2\r\n:{}\r\n:{}\r\n",
                        s1_idx, e1_idx, s2_idx, e2_idx
                    )
                    .as_bytes(),
                );
            }
        }
        out.extend_from_slice(format!("$3\r\nlen\r\n:{}\r\n", lcs_len).as_bytes());
        return false;
    }

    let mut lcs_bytes = Vec::with_capacity(lcs_len);
    let mut i = m;
    let mut j = n;
    while i > 0 && j > 0 {
        if s1[i - 1] == s2[j - 1] {
            lcs_bytes.push(s1[i - 1]);
            i -= 1;
            j -= 1;
        } else if dp[i - 1][j] >= dp[i][j - 1] {
            i -= 1;
        } else {
            j -= 1;
        }
    }
    lcs_bytes.reverse();
    out.extend_from_slice(format!("${}\r\n", lcs_bytes.len()).as_bytes());
    out.extend_from_slice(&lcs_bytes);
    out.extend_from_slice(b"\r\n");
    false
}

pub(super) fn exec_lcs(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Lcs {
        key1,
        key2,
        len_only,
        idx,
        min_match_len,
        with_match_len,
    } = cmd
    else {
        unreachable!()
    };
    let val1 = match db.table.get(key1) {
        Ok(v) => v.unwrap_or_default(),
        Err(err) => {
            write_resp_err(out, err);
            return false;
        }
    };
    let val2 = match db.table.get(key2) {
        Ok(v) => v.unwrap_or_default(),
        Err(err) => {
            write_resp_err(out, err);
            return false;
        }
    };
    write_lcs_reply(
        val1.as_ref(),
        val2.as_ref(),
        *len_only,
        *idx,
        *min_match_len,
        *with_match_len,
        out,
    )
}

/// EXTENDED STRING COMMANDS
pub(super) fn exec_setnx(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Setnx { key, value } = cmd else {
        unreachable!()
    };
    let set = db.setnx(key.clone(), value.clone());
    if set {
        changelog.record(cmd);
        notify_keyspace_event(NOTIFY_STRING, "set", key);
        out.extend_from_slice(b":1\r\n");
    } else {
        out.extend_from_slice(b":0\r\n");
    }
    false
}

pub(super) fn exec_getset(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Getset { key, value } = cmd else {
        unreachable!()
    };
    match db.getset(key.clone(), value.clone()) {
        Ok(old) => {
            changelog.record(cmd);
            notify_keyspace_event(NOTIFY_STRING, "set", key);
            match old {
                Some(v) => {
                    out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                    out.extend_from_slice(&v);
                    out.extend_from_slice(b"\r\n");
                }
                None => write_resp_null(out),
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_getdel(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Getdel(key) = cmd else {
        unreachable!()
    };
    match db.getdel(key) {
        Ok(old) => {
            if old.is_some() {
                changelog.record(cmd);
                notify_keyspace_event(NOTIFY_GENERIC, "del", key);
            }
            match old {
                Some(v) => {
                    out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                    out.extend_from_slice(&v);
                    out.extend_from_slice(b"\r\n");
                }
                None => write_resp_null(out),
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_strlen(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Strlen(key) = cmd else {
        unreachable!()
    };
    match db.strlen(key) {
        Ok(len) => {
            out.extend_from_slice(format!(":{}\r\n", len).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_msetnx(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Msetnx(pairs) = cmd else {
        unreachable!()
    };
    let any_exists = pairs.iter().any(|(k, _)| db.exists(k));
    if any_exists {
        out.extend_from_slice(b":0\r\n");
    } else {
        for (k, v) in pairs {
            db.set(k.clone(), v.clone(), None);
        }
        changelog.record(cmd);
        for (k, _) in pairs {
            notify_keyspace_event(NOTIFY_STRING, "set", k);
        }
        out.extend_from_slice(b":1\r\n");
    }
    false
}

pub(super) fn exec_setrange(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Setrange { key, offset, value } = cmd else {
        unreachable!()
    };
    match db.setrange(key.clone(), *offset, value) {
        Ok(len) => {
            // An empty value changed nothing: nothing to propagate.
            if !value.is_empty() {
                changelog.record(cmd);
                notify_keyspace_event(NOTIFY_STRING, "setrange", key);
            }
            write_resp_integer(out, len as i64);
        }
        Err(err) => {
            if err.starts_with("ERR") || err.starts_with("WRONGTYPE") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(super) fn exec_getrange(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Getrange { key, start, end } = cmd else {
        unreachable!()
    };
    match db.getrange(key, *start, *end) {
        Ok(slice) => {
            write_resp_bulk(out, &slice);
        }
        Err(err) => {
            if err.starts_with("ERR") || err.starts_with("WRONGTYPE") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}
