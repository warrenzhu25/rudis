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
    crate::connection::local_command::string::write_lcs_reply(
        val1.as_ref(),
        val2.as_ref(),
        len_only,
        idx,
        min_match_len,
        with_match_len,
        out,
    )
}
