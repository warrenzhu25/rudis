//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_getex(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Getex {
        key,
        expire_in,
        persist,
    } = cmd
    else {
        unreachable!()
    };
    record_client_read(router.port, client_id, key.as_ref());
    let val = match router.get_checked(key.clone()).await {
        Ok(val) => val,
        Err(err) => {
            write_resp_err(out, err);
            return false;
        }
    };
    match val {
        Some(v) => {
            let ttl_change = if persist {
                router
                    .persist(key.clone())
                    .await
                    .then(|| ("persist", Command::Persist(key.clone())))
            } else if let Some(exp) = expire_in {
                let opts = crate::resp::ExpireOptions::default();
                router.expire(key.clone(), exp, opts).await.then(|| {
                    let cmd = Command::Expire {
                        key: key.clone(),
                        duration: exp,
                        opts,
                    };
                    ("expire", cmd)
                })
            } else {
                None
            };
            if let Some((event, change)) = ttl_change {
                if HAS_WATCHED_KEYS.load(atomic::Ordering::Relaxed) {
                    touch_watched_key(router.port, key.as_ref());
                }
                if HAS_TRACKING_CLIENTS.load(atomic::Ordering::Relaxed) {
                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                }
                // The owner shard logged and replicated the change.
                let _ = change;
                notify_keyspace_event_sync(router, NOTIFY_GENERIC, event, key.as_ref());
            }
            write_resp_bulk(out, &v);
        }
        None => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) async fn exec_msetex(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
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
        MsetexCondition::Nx => {
            let mut ok = true;
            for (k, _) in &pairs {
                if router.exists(k.clone()).await {
                    ok = false;
                    break;
                }
            }
            ok
        }
        MsetexCondition::Xx => {
            let mut ok = true;
            for (k, _) in &pairs {
                if !router.exists(k.clone()).await {
                    ok = false;
                    break;
                }
            }
            ok
        }
    };

    if !pass {
        out.extend_from_slice(b":0\r\n");
        return false;
    }

    for (key, val) in pairs {
        notify_key_invalidation(router.port, key.as_ref(), client_id);
        let ttl = match expiry {
            MsetexExpiry::None => None,
            MsetexExpiry::KeepTtl => {
                let ms = router.ttl(key.clone(), true).await;
                if ms > 0 {
                    Some(std::time::Duration::from_millis(ms as u64))
                } else {
                    None
                }
            }
            MsetexExpiry::ExpireIn(d) => Some(d),
        };
        router.set(key, val, ttl).await;
    }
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

pub(super) async fn exec_lcs(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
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
    let mut vals = [Bytes::new(), Bytes::new()];
    for (val, key) in vals.iter_mut().zip([key1, key2]) {
        match router.get_checked(key).await {
            Ok(v) => *val = v.unwrap_or_default(),
            Err(err) => {
                write_resp_err(out, err);
                return false;
            }
        }
    }
    let [val1, val2] = vals;
    let s1 = val1.as_ref();
    let s2 = val2.as_ref();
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
