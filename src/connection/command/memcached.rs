//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_memcached_set(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::MemcachedSet {
        key,
        flags: _,
        exptime,
        bytes: _,
        noreply,
        data,
    } = cmd
    else {
        unreachable!()
    };
    let dur = if exptime > 0 {
        Some(std::time::Duration::from_secs(exptime as u64))
    } else {
        None
    };
    router.set(key, data, dur).await;
    if !noreply {
        out.extend_from_slice(b"STORED\r\n");
    }
    false
}

pub(super) async fn exec_memcached_add(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::MemcachedAdd {
        key,
        flags: _,
        exptime,
        bytes: _,
        noreply,
        data,
    } = cmd
    else {
        unreachable!()
    };
    if router.exists(key.clone()).await {
        if !noreply {
            out.extend_from_slice(b"NOT_STORED\r\n");
        }
    } else {
        let dur = if exptime > 0 {
            Some(std::time::Duration::from_secs(exptime as u64))
        } else {
            None
        };
        router.set(key, data, dur).await;
        if !noreply {
            out.extend_from_slice(b"STORED\r\n");
        }
    }
    false
}

pub(super) async fn exec_memcached_replace(
    cmd: Command,
    router: &Router,
    out: &mut Vec<u8>,
) -> bool {
    let Command::MemcachedReplace {
        key,
        flags: _,
        exptime,
        bytes: _,
        noreply,
        data,
    } = cmd
    else {
        unreachable!()
    };
    if router.exists(key.clone()).await {
        let dur = if exptime > 0 {
            Some(std::time::Duration::from_secs(exptime as u64))
        } else {
            None
        };
        router.set(key, data, dur).await;
        if !noreply {
            out.extend_from_slice(b"STORED\r\n");
        }
    } else {
        if !noreply {
            out.extend_from_slice(b"NOT_STORED\r\n");
        }
    }
    false
}

pub(super) async fn exec_memcached_get(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::MemcachedGet { keys } = cmd else {
        unreachable!()
    };
    for k in keys {
        if let Some(val) = router.get(k.clone()).await {
            out.extend_from_slice(
                format!("VALUE {} 0 {}\r\n", String::from_utf8_lossy(&k), val.len()).as_bytes(),
            );
            out.extend_from_slice(&val);
            out.extend_from_slice(b"\r\n");
        }
    }
    out.extend_from_slice(b"END\r\n");
    false
}

pub(super) async fn exec_memcached_delete(
    cmd: Command,
    router: &Router,
    out: &mut Vec<u8>,
) -> bool {
    let Command::MemcachedDelete { key, noreply } = cmd else {
        unreachable!()
    };
    let deleted = router.del(key).await;
    if !noreply {
        if deleted {
            out.extend_from_slice(b"DELETED\r\n");
        } else {
            out.extend_from_slice(b"NOT_FOUND\r\n");
        }
    }
    false
}

pub(super) async fn exec_memcached_incr(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::MemcachedIncr {
        key,
        value,
        noreply,
    } = cmd
    else {
        unreachable!()
    };
    match router
        .incr_by(key, value as i64, crate::resp::IncrName::IncrBy)
        .await
    {
        Ok(new_val) => {
            if !noreply {
                out.extend_from_slice(format!("{}\r\n", new_val).as_bytes());
            }
        }
        Err(_) => {
            if !noreply {
                out.extend_from_slice(b"NOT_FOUND\r\n");
            }
        }
    }
    false
}

pub(super) async fn exec_memcached_decr(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::MemcachedDecr {
        key,
        value,
        noreply,
    } = cmd
    else {
        unreachable!()
    };
    match router
        .incr_by(key, -(value as i64), crate::resp::IncrName::IncrBy)
        .await
    {
        Ok(new_val) => {
            let clamped = new_val.max(0);
            if !noreply {
                out.extend_from_slice(format!("{}\r\n", clamped).as_bytes());
            }
        }
        Err(_) => {
            if !noreply {
                out.extend_from_slice(b"NOT_FOUND\r\n");
            }
        }
    }
    false
}
