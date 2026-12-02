//! RESP encoding of [`Command`] values for AOF persistence and replication.

use super::unix_ms_after;
use crate::resp::Command;

/// Appends `args` as a RESP array of bulk strings directly into `buf`.
pub(crate) fn push_resp_argv<A: AsRef<[u8]>>(buf: &mut Vec<u8>, args: &[A]) {
    buf.reserve(16 + args.iter().map(|a| a.as_ref().len() + 16).sum::<usize>());
    push_len(buf, b"*", args.len());
    for a in args {
        push_bulk(buf, a.as_ref());
    }
}

/// Appends `HDEL key field...` (also how HGETDEL is logged).
fn encode_hdel(buf: &mut Vec<u8>, key: &[u8], fields: &[bytes::Bytes]) {
    push_len(buf, b"*", 2 + fields.len());
    push_bulk(buf, b"HDEL");
    push_bulk(buf, key);
    for f in fields {
        push_bulk(buf, f);
    }
}

/// Appends `SET key value` for a SET without TTL or KEEPTTL to `buf`.
#[inline]
pub(super) fn encode_plain_set(cmd: &Command, buf: &mut Vec<u8>) {
    if let Command::Set { key, value, .. } = cmd {
        buf.reserve(40 + key.len() + value.len());
        buf.extend_from_slice(b"*3\r\n$3\r\nSET\r\n");
        push_bulk(buf, key);
        push_bulk(buf, value);
    }
}

/// Appends `data` as a RESP bulk string, without `format!`.
#[inline]
fn push_bulk(buf: &mut Vec<u8>, data: &[u8]) {
    push_len(buf, b"$", data.len());
    buf.extend_from_slice(data);
    buf.extend_from_slice(b"\r\n");
}

pub fn command_to_resp(cmd: &Command) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    encode_command(cmd, &mut buf).then_some(buf)
}

/// Appends `cmd` encoded as RESP (as [`command_to_resp`] returns it) to
/// `buf`; returns false, appending nothing, if it has no encoding. Lets the
/// AOF encode straight into its buffer, without a temporary one per command.
pub fn encode_command(cmd: &Command, buf: &mut Vec<u8>) -> bool {
    let start = buf.len();
    match encode_command_inner(cmd, buf) {
        Some(own) => {
            buf.extend_from_slice(&own);
            true
        }
        None => {
            buf.truncate(start);
            false
        }
    }
}

/// Appends `n` in decimal after `prefix`, then CRLF (RESP lengths), without
/// `format!`.
#[inline]
fn push_len(buf: &mut Vec<u8>, prefix: &[u8], n: usize) {
    let mut digits = [0u8; 20];
    let mut i = digits.len();
    let mut n = n;
    loop {
        i -= 1;
        digits[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    buf.extend_from_slice(prefix);
    buf.extend_from_slice(&digits[i..]);
    buf.extend_from_slice(b"\r\n");
}

/// Body of [`encode_command`]: either writes the encoding into `buf` and
/// returns `Some` of an empty `Vec` (which does not allocate), or returns a
/// separately built encoding for the caller to append, or `None`.
/// Body of [`encode_command`]: dispatches by command family.
fn encode_command_inner(cmd: &Command, buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    encode_core(cmd, buf)
        .or_else(|| encode_stream(cmd, buf))
        .or_else(|| encode_extended(cmd, buf))
        .or_else(|| encode_ai_and_vector(cmd, buf))
}

#[allow(unused_imports)]
fn encode_core(cmd: &Command, buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    use std::io::Write;
    match cmd {
        Command::Set {
            key,
            value,
            expire_in,
            keepttl,
            ..
        } => {
            if *keepttl {
                buf.extend_from_slice(b"*4\r\n$3\r\nSET\r\n");
                push_bulk(buf, key);
                push_bulk(buf, value);
                buf.extend_from_slice(b"$7\r\nKEEPTTL\r\n");
            } else if let Some(dur) = expire_in {
                let ms = dur.as_millis().max(1);
                let abs_ms = if ms < 1_000_000_000_000 {
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis();
                    now_ms + ms
                } else {
                    ms
                };
                let mut digits = [0u8; 39];
                let mut i = digits.len();
                let mut v = abs_ms;
                loop {
                    i -= 1;
                    digits[i] = b'0' + (v % 10) as u8;
                    v /= 10;
                    if v == 0 {
                        break;
                    }
                }
                buf.extend_from_slice(b"*5\r\n$3\r\nSET\r\n");
                push_bulk(buf, key);
                push_bulk(buf, value);
                buf.extend_from_slice(b"$4\r\nPXAT\r\n");
                push_bulk(buf, &digits[i..]);
            } else {
                encode_plain_set(cmd, buf);
            }
            Some(Vec::new())
        }
        Command::Mset(pairs) => {
            let _ = write!(buf, "*{}\r\n$4\r\nMSET\r\n", 1 + pairs.len() * 2);
            for (k, v) in pairs {
                push_bulk(buf, k);
                push_bulk(buf, v);
            }
            Some(Vec::new())
        }
        Command::Msetex {
            pairs,
            condition,
            expiry,
        } => {
            let mut num_args = 2 + pairs.len() * 2;
            if *condition != crate::resp::MsetexCondition::None {
                num_args += 1;
            }
            match expiry {
                crate::resp::MsetexExpiry::None => {}
                crate::resp::MsetexExpiry::KeepTtl => num_args += 1,
                crate::resp::MsetexExpiry::ExpireIn(_) => num_args += 2,
            }
            let _ = write!(buf, "*{}\r\n$6\r\nMSETEX\r\n", num_args);
            let numkeys_str = pairs.len().to_string();
            let _ = write!(buf, "${}\r\n{}\r\n", numkeys_str.len(), numkeys_str);
            for (k, v) in pairs {
                push_bulk(buf, k);
                push_bulk(buf, v);
            }
            match condition {
                crate::resp::MsetexCondition::Nx => buf.extend_from_slice(b"$2\r\nNX\r\n"),
                crate::resp::MsetexCondition::Xx => buf.extend_from_slice(b"$2\r\nXX\r\n"),
                crate::resp::MsetexCondition::None => {}
            }
            match expiry {
                crate::resp::MsetexExpiry::KeepTtl => buf.extend_from_slice(b"$7\r\nKEEPTTL\r\n"),
                crate::resp::MsetexExpiry::ExpireIn(d) => {
                    buf.extend_from_slice(b"$4\r\nPXAT\r\n");
                    let ms_str = unix_ms_after(*d).to_string();
                    let _ = write!(buf, "${}\r\n{}\r\n", ms_str.len(), ms_str);
                }
                crate::resp::MsetexExpiry::None => {}
            }
            Some(Vec::new())
        }
        Command::Del(keys) => {
            let _ = write!(buf, "*{}\r\n$3\r\nDEL\r\n", 1 + keys.len());
            for k in keys {
                push_bulk(buf, k);
            }
            Some(Vec::new())
        }
        Command::Unlink(keys) => {
            let _ = write!(buf, "*{}\r\n$6\r\nUNLINK\r\n", 1 + keys.len());
            for k in keys {
                push_bulk(buf, k);
            }
            Some(Vec::new())
        }
        Command::IncrBy(key, delta, name) => {
            // Like Redis, the command as sent: INCR / DECR / INCRBY / DECRBY.
            let (verb, arg): (&str, Option<i64>) = match name {
                crate::resp::IncrName::Incr if *delta == 1 => ("INCR", None),
                crate::resp::IncrName::Decr if *delta == -1 => ("DECR", None),
                crate::resp::IncrName::DecrBy if *delta != i64::MIN => ("DECRBY", Some(-*delta)),
                _ => ("INCRBY", Some(*delta)),
            };
            let _ = write!(
                buf,
                "*{}\r\n${}\r\n{}\r\n${}\r\n",
                if arg.is_some() { 3 } else { 2 },
                verb.len(),
                verb,
                key.len()
            );
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            if let Some(d) = arg {
                let d_str = d.to_string();
                let _ = write!(buf, "${}\r\n{}\r\n", d_str.len(), d_str);
            }
            Some(Vec::new())
        }
        Command::Expire { key, duration, .. } => {
            let ms_str = unix_ms_after(*duration).to_string();
            let _ = write!(buf, "*3\r\n$9\r\nPEXPIREAT\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(buf, "\r\n${}\r\n{}\r\n", ms_str.len(), ms_str);
            Some(Vec::new())
        }
        Command::Persist(key) => {
            let _ = write!(buf, "*2\r\n$7\r\nPERSIST\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Hset { key, fields } | Command::Hmset { key, fields } => {
            let _ = write!(
                buf,
                "*{}\r\n$4\r\nHSET\r\n${}\r\n",
                2 + fields.len() * 2,
                key.len()
            );
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            for (f, v) in fields {
                push_bulk(buf, f);
                push_bulk(buf, v);
            }
            Some(Vec::new())
        }
        Command::Hsetnx { key, field, value } => {
            let _ = write!(buf, "*4\r\n$6\r\nHSETNX\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            push_bulk(buf, field);
            push_bulk(buf, value);
            Some(Vec::new())
        }
        Command::Hdel { key, fields } => {
            encode_hdel(buf, key, fields);
            Some(Vec::new())
        }
        Command::Hgetdel { key, fields } => {
            encode_hdel(buf, key, fields);
            Some(Vec::new())
        }
        Command::Lpush { key, values } => {
            let _ = write!(
                buf,
                "*{}\r\n$5\r\nLPUSH\r\n${}\r\n",
                2 + values.len(),
                key.len()
            );
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            for v in values {
                push_bulk(buf, v);
            }
            Some(Vec::new())
        }
        Command::Rpush { key, values } => {
            let _ = write!(
                buf,
                "*{}\r\n$5\r\nRPUSH\r\n${}\r\n",
                2 + values.len(),
                key.len()
            );
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            for v in values {
                push_bulk(buf, v);
            }
            Some(Vec::new())
        }
        Command::Lpop { key, count } => {
            if let Some(c) = count {
                let c_str = c.to_string();
                let _ = write!(buf, "*3\r\n$4\r\nLPOP\r\n${}\r\n", key.len());
                buf.extend_from_slice(key);
                let _ = write!(buf, "\r\n${}\r\n{}\r\n", c_str.len(), c_str);
            } else {
                let _ = write!(buf, "*2\r\n$4\r\nLPOP\r\n${}\r\n", key.len());
                buf.extend_from_slice(key);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::Rpop { key, count } => {
            if let Some(c) = count {
                let c_str = c.to_string();
                let _ = write!(buf, "*3\r\n$4\r\nRPOP\r\n${}\r\n", key.len());
                buf.extend_from_slice(key);
                let _ = write!(buf, "\r\n${}\r\n{}\r\n", c_str.len(), c_str);
            } else {
                let _ = write!(buf, "*2\r\n$4\r\nRPOP\r\n${}\r\n", key.len());
                buf.extend_from_slice(key);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::Sadd { key, members } => {
            let _ = write!(
                buf,
                "*{}\r\n$4\r\nSADD\r\n${}\r\n",
                2 + members.len(),
                key.len()
            );
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            for m in members {
                push_bulk(buf, m);
            }
            Some(Vec::new())
        }
        Command::Srem { key, members } => {
            let _ = write!(
                buf,
                "*{}\r\n$4\r\nSREM\r\n${}\r\n",
                2 + members.len(),
                key.len()
            );
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            for m in members {
                push_bulk(buf, m);
            }
            Some(Vec::new())
        }
        Command::Spop { key, count } => {
            if let Some(c) = count {
                let c_str = c.to_string();
                let _ = write!(buf, "*3\r\n$4\r\nSPOP\r\n${}\r\n", key.len());
                buf.extend_from_slice(key);
                let _ = write!(buf, "\r\n${}\r\n{}\r\n", c_str.len(), c_str);
            } else {
                let _ = write!(buf, "*2\r\n$4\r\nSPOP\r\n${}\r\n", key.len());
                buf.extend_from_slice(key);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::Zadd {
            key,
            elements,
            flags,
        } => {
            let mut num_args = 2 + elements.len() * 2;
            if flags.nx {
                num_args += 1;
            }
            if flags.xx {
                num_args += 1;
            }
            if flags.gt {
                num_args += 1;
            }
            if flags.lt {
                num_args += 1;
            }
            if flags.ch {
                num_args += 1;
            }
            if flags.incr {
                num_args += 1;
            }
            let _ = write!(buf, "*{}\r\n$4\r\nZADD\r\n${}\r\n", num_args, key.len());
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            if flags.nx {
                buf.extend_from_slice(b"$2\r\nNX\r\n");
            }
            if flags.xx {
                buf.extend_from_slice(b"$2\r\nXX\r\n");
            }
            if flags.gt {
                buf.extend_from_slice(b"$2\r\nGT\r\n");
            }
            if flags.lt {
                buf.extend_from_slice(b"$2\r\nLT\r\n");
            }
            if flags.ch {
                buf.extend_from_slice(b"$2\r\nCH\r\n");
            }
            if flags.incr {
                buf.extend_from_slice(b"$4\r\nINCR\r\n");
            }
            for (s, m) in elements {
                let s_str = s.to_string();
                let _ = write!(buf, "${}\r\n{}\r\n", s_str.len(), s_str);
                push_bulk(buf, m);
            }
            Some(Vec::new())
        }
        Command::Zrem { key, members } => {
            let _ = write!(
                buf,
                "*{}\r\n$4\r\nZREM\r\n${}\r\n",
                2 + members.len(),
                key.len()
            );
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            for m in members {
                push_bulk(buf, m);
            }
            Some(Vec::new())
        }
        Command::Zincrby { key, delta, member } => {
            let d_str = delta.to_string();
            let _ = write!(buf, "*4\r\n$7\r\nZINCRBY\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(buf, "\r\n${}\r\n{}\r\n", d_str.len(), d_str);
            push_bulk(buf, member);
            Some(Vec::new())
        }
        Command::Setnx { key, value } => {
            let _ = write!(buf, "*3\r\n$5\r\nSETNX\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", value.len());
            buf.extend_from_slice(value);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Getset { key, value } => {
            let _ = write!(buf, "*3\r\n$3\r\nSET\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", value.len());
            buf.extend_from_slice(value);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Getdel(key) => {
            let _ = write!(buf, "*2\r\n$3\r\nDEL\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Append { key, value } => {
            let _ = write!(buf, "*3\r\n$6\r\nAPPEND\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", value.len());
            buf.extend_from_slice(value);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Rename { key, newkey, .. } => {
            let _ = write!(buf, "*3\r\n$6\r\nRENAME\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", newkey.len());
            buf.extend_from_slice(newkey);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Copy {
            source,
            destination,
            destination_db,
            replace,
        } => {
            let mut count = 3;
            if destination_db.is_some() {
                count += 2;
            }
            if *replace {
                count += 1;
            }
            let _ = write!(buf, "*{}\r\n$4\r\nCOPY\r\n${}\r\n", count, source.len());
            buf.extend_from_slice(source);
            push_len(buf, b"\r\n$", destination.len());
            buf.extend_from_slice(destination);
            if let Some(db_id) = destination_db {
                let _ = write!(
                    buf,
                    "\r\n$2\r\nDB\r\n${}\r\n{}",
                    db_id.to_string().len(),
                    db_id
                );
            }
            if *replace {
                buf.extend_from_slice(b"\r\n$7\r\nREPLACE");
            }
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Flushdb => {
            buf.extend_from_slice(b"*1\r\n$7\r\nFLUSHDB\r\n");
            Some(Vec::new())
        }
        Command::Flushall => {
            buf.extend_from_slice(b"*1\r\n$8\r\nFLUSHALL\r\n");
            Some(Vec::new())
        }
        Command::Move { key, db } => {
            let s = db.to_string();
            let _ = write!(buf, "*3\r\n$4\r\nMOVE\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(buf, "\r\n${}\r\n{}\r\n", s.len(), s);
            Some(Vec::new())
        }
        Command::Swapdb { db1, db2 } => {
            let s1 = db1.to_string();
            let s2 = db2.to_string();
            let _ = write!(
                buf,
                "*3\r\n$6\r\nSWAPDB\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                s1.len(),
                s1,
                s2.len(),
                s2
            );
            Some(Vec::new())
        }
        Command::Msetnx(pairs) => {
            let _ = write!(buf, "*{}\r\n$4\r\nMSET\r\n", 1 + pairs.len() * 2);
            for (k, v) in pairs {
                push_bulk(buf, k);
                push_bulk(buf, v);
            }
            Some(Vec::new())
        }
        Command::Setbit { key, offset, value } => {
            let off_str = offset.to_string();
            let val_str = value.to_string();
            let _ = write!(buf, "*4\r\n$6\r\nSETBIT\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(buf, "\r\n${}\r\n{}\r\n", off_str.len(), off_str);
            let _ = write!(buf, "${}\r\n{}\r\n", val_str.len(), val_str);
            Some(Vec::new())
        }
        Command::Bitfield { key, ops, readonly } => {
            if *readonly {
                return None;
            }
            let mut parts: Vec<Vec<u8>> = Vec::new();
            parts.push(b"BITFIELD".to_vec());
            parts.push(key.to_vec());
            let mut last_overflow = crate::resp::BitfieldOverflow::Wrap;
            for op in ops {
                if op.overflow != last_overflow {
                    parts.push(b"OVERFLOW".to_vec());
                    match op.overflow {
                        crate::resp::BitfieldOverflow::Wrap => parts.push(b"WRAP".to_vec()),
                        crate::resp::BitfieldOverflow::Sat => parts.push(b"SAT".to_vec()),
                        crate::resp::BitfieldOverflow::Fail => parts.push(b"FAIL".to_vec()),
                    }
                    last_overflow = op.overflow;
                }
                let type_str = format!("{}{}", if op.sign { "i" } else { "u" }, op.bits);
                let off_str = op.offset.to_string();
                match op.op_type {
                    crate::resp::BitfieldOpType::Get => {
                        parts.push(b"GET".to_vec());
                        parts.push(type_str.into_bytes());
                        parts.push(off_str.into_bytes());
                    }
                    crate::resp::BitfieldOpType::Set(val) => {
                        parts.push(b"SET".to_vec());
                        parts.push(type_str.into_bytes());
                        parts.push(off_str.into_bytes());
                        parts.push(val.to_string().into_bytes());
                    }
                    crate::resp::BitfieldOpType::Incrby(incr) => {
                        parts.push(b"INCRBY".to_vec());
                        parts.push(type_str.into_bytes());
                        parts.push(off_str.into_bytes());
                        parts.push(incr.to_string().into_bytes());
                    }
                }
            }
            push_len(buf, b"*", parts.len());
            for p in parts {
                push_len(buf, b"$", p.len());
                buf.extend_from_slice(&p);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::Bitop {
            op,
            destkey,
            srckeys,
        } => {
            let _ = write!(
                buf,
                "*{}\r\n$5\r\nBITOP\r\n${}\r\n{}\r\n${}\r\n",
                3 + srckeys.len(),
                op.len(),
                op,
                destkey.len()
            );
            buf.extend_from_slice(destkey);
            buf.extend_from_slice(b"\r\n");
            for k in srckeys {
                push_bulk(buf, k);
            }
            Some(Vec::new())
        }
        Command::Pfadd { key, elements } => {
            let _ = write!(
                buf,
                "*{}\r\n$5\r\nPFADD\r\n${}\r\n",
                2 + elements.len(),
                key.len()
            );
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            for e in elements {
                push_bulk(buf, e);
            }
            Some(Vec::new())
        }
        Command::Pfmerge { destkey, srckeys } => {
            let _ = write!(
                buf,
                "*{}\r\n$7\r\nPFMERGE\r\n${}\r\n",
                2 + srckeys.len(),
                destkey.len()
            );
            buf.extend_from_slice(destkey);
            buf.extend_from_slice(b"\r\n");
            for k in srckeys {
                push_bulk(buf, k);
            }
            Some(Vec::new())
        }
        Command::Restore {
            key,
            ttl_ms,
            serialized,
            replace,
            absttl,
            idletime,
            freq,
            ..
        } => {
            let mut num_args = 4;
            if *replace {
                num_args += 1;
            }
            if *absttl {
                num_args += 1;
            }
            // Logged as given, as Redis propagates them: a replica or
            // AOF reload applies them under its own policy.
            let lru_lfu = match (idletime, freq) {
                (Some(i), _) => Some(("IDLETIME", i.to_string())),
                (None, Some(f)) => Some(("FREQ", f.to_string())),
                _ => None,
            };
            if lru_lfu.is_some() {
                num_args += 2;
            }
            let ttl_str = ttl_ms.to_string();
            let _ = write!(buf, "*{}\r\n$7\r\nRESTORE\r\n${}\r\n", num_args, key.len());
            buf.extend_from_slice(key);
            let _ = write!(
                buf,
                "\r\n${}\r\n{}\r\n${}\r\n",
                ttl_str.len(),
                ttl_str,
                serialized.len()
            );
            buf.extend_from_slice(serialized);
            buf.extend_from_slice(b"\r\n");
            if *replace {
                buf.extend_from_slice(b"$7\r\nREPLACE\r\n");
            }
            if *absttl {
                buf.extend_from_slice(b"$6\r\nABSTTL\r\n");
            }
            if let Some((opt, val)) = lru_lfu {
                let _ = write!(
                    buf,
                    "${}\r\n{}\r\n${}\r\n{}\r\n",
                    opt.len(),
                    opt,
                    val.len(),
                    val
                );
            }
            Some(Vec::new())
        }
        Command::Hincrby {
            key,
            field,
            increment,
        } => {
            let s = increment.to_string();
            let _ = write!(buf, "*4\r\n$7\r\nHINCRBY\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", field.len());
            buf.extend_from_slice(field);
            let _ = write!(buf, "\r\n${}\r\n{}\r\n", s.len(), s);
            Some(Vec::new())
        }
        Command::Hincrbyfloat {
            key,
            field,
            increment,
        } => {
            let s = increment.to_string();
            let _ = write!(buf, "*4\r\n$12\r\nHINCRBYFLOAT\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", field.len());
            buf.extend_from_slice(field);
            let _ = write!(buf, "\r\n${}\r\n{}\r\n", s.len(), s);
            Some(Vec::new())
        }
        Command::Smove {
            source,
            destination,
            member,
        } => {
            let _ = write!(buf, "*4\r\n$5\r\nSMOVE\r\n${}\r\n", source.len());
            buf.extend_from_slice(source);
            push_len(buf, b"\r\n$", destination.len());
            buf.extend_from_slice(destination);
            push_len(buf, b"\r\n$", member.len());
            buf.extend_from_slice(member);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Zremrangebyrank { key, start, stop } => {
            let st = start.to_string();
            let sp = stop.to_string();
            let _ = write!(buf, "*4\r\n$15\r\nZREMRANGEBYRANK\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(
                buf,
                "\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                st.len(),
                st,
                sp.len(),
                sp
            );
            Some(Vec::new())
        }
        Command::Zremrangebyscore {
            key,
            min_score,
            min_inc,
            max_score,
            max_inc,
        } => {
            let min_s = if *min_inc {
                min_score.to_string()
            } else {
                format!("({}", min_score)
            };
            let max_s = if *max_inc {
                max_score.to_string()
            } else {
                format!("({}", max_score)
            };
            let _ = write!(buf, "*4\r\n$16\r\nZREMRANGEBYSCORE\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(
                buf,
                "\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                min_s.len(),
                min_s,
                max_s.len(),
                max_s
            );
            Some(Vec::new())
        }
        Command::Zremrangebylex { key, min, max } => {
            let min_s = match min {
                crate::table::LexBound::UnboundedMin => "-".to_string(),
                crate::table::LexBound::UnboundedMax => "+".to_string(),
                crate::table::LexBound::Inclusive(b) => format!("[{}", String::from_utf8_lossy(b)),
                crate::table::LexBound::Exclusive(b) => format!("({}", String::from_utf8_lossy(b)),
            };
            let max_s = match max {
                crate::table::LexBound::UnboundedMin => "-".to_string(),
                crate::table::LexBound::UnboundedMax => "+".to_string(),
                crate::table::LexBound::Inclusive(b) => format!("[{}", String::from_utf8_lossy(b)),
                crate::table::LexBound::Exclusive(b) => format!("({}", String::from_utf8_lossy(b)),
            };
            let _ = write!(buf, "*4\r\n$14\r\nZREMRANGEBYLEX\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(
                buf,
                "\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                min_s.len(),
                min_s,
                max_s.len(),
                max_s
            );
            Some(Vec::new())
        }
        Command::Ltrim { key, start, stop } => {
            let st = start.to_string();
            let sp = stop.to_string();
            let _ = write!(buf, "*4\r\n$5\r\nLTRIM\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(
                buf,
                "\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                st.len(),
                st,
                sp.len(),
                sp
            );
            Some(Vec::new())
        }
        Command::Lset {
            key,
            index,
            element,
        } => {
            let idx_s = index.to_string();
            let _ = write!(buf, "*4\r\n$4\r\nLSET\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(
                buf,
                "\r\n${}\r\n{}\r\n${}\r\n",
                idx_s.len(),
                idx_s,
                element.len()
            );
            buf.extend_from_slice(element);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Lrem {
            key,
            count,
            element,
        } => {
            let cnt_s = count.to_string();
            let _ = write!(buf, "*4\r\n$4\r\nLREM\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(
                buf,
                "\r\n${}\r\n{}\r\n${}\r\n",
                cnt_s.len(),
                cnt_s,
                element.len()
            );
            buf.extend_from_slice(element);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Linsert {
            key,
            before,
            pivot,
            element,
        } => {
            let dir = if *before { "BEFORE" } else { "AFTER" };
            let _ = write!(buf, "*5\r\n$7\r\nLINSERT\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(buf, "\r\n${}\r\n{}\r\n${}\r\n", dir.len(), dir, pivot.len());
            buf.extend_from_slice(pivot);
            push_len(buf, b"\r\n$", element.len());
            buf.extend_from_slice(element);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Lmove {
            source,
            destination,
            where_from,
            where_to,
            is_rpoplpush,
        } => {
            if *is_rpoplpush {
                let _ = write!(buf, "*3\r\n$9\r\nRPOPLPUSH\r\n${}\r\n", source.len());
                buf.extend_from_slice(source);
                push_len(buf, b"\r\n$", destination.len());
                buf.extend_from_slice(destination);
                buf.extend_from_slice(b"\r\n");
                return Some(Vec::new());
            }
            let from_s = match where_from {
                crate::table::ListDirection::Left => "LEFT",
                crate::table::ListDirection::Right => "RIGHT",
            };
            let to_s = match where_to {
                crate::table::ListDirection::Left => "LEFT",
                crate::table::ListDirection::Right => "RIGHT",
            };
            let _ = write!(buf, "*5\r\n$5\r\nLMOVE\r\n${}\r\n", source.len());
            buf.extend_from_slice(source);
            push_len(buf, b"\r\n$", destination.len());
            buf.extend_from_slice(destination);
            let _ = write!(
                buf,
                "\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                from_s.len(),
                from_s,
                to_s.len(),
                to_s
            );
            Some(Vec::new())
        }
        Command::Lmovem {
            source,
            destination,
            where_from,
            where_to,
            mode,
            count,
            ordering,
            raw_tokens,
        } => {
            let (from_s, to_s, mode_s, order_s) = if let Some(tokens) = raw_tokens {
                (
                    &tokens[0][..],
                    &tokens[1][..],
                    &tokens[2][..],
                    &tokens[3][..],
                )
            } else {
                let from_s = match where_from {
                    crate::table::ListDirection::Left => b"left".as_slice(),
                    crate::table::ListDirection::Right => b"right".as_slice(),
                };
                let to_s = match where_to {
                    crate::table::ListDirection::Left => b"left".as_slice(),
                    crate::table::ListDirection::Right => b"right".as_slice(),
                };
                let mode_s = match mode {
                    crate::resp::LmovemMode::Count => b"COUNT".as_slice(),
                    crate::resp::LmovemMode::Exactly => b"EXACTLY".as_slice(),
                };
                let order_s = match ordering {
                    crate::resp::LmovemOrdering::Obo => b"OBO".as_slice(),
                    crate::resp::LmovemOrdering::Bulk => b"BULK".as_slice(),
                };
                (from_s, to_s, mode_s, order_s)
            };
            let count_s = count.to_string();
            let _ = write!(buf, "*8\r\n$6\r\nLMOVEM\r\n${}\r\n", source.len());
            buf.extend_from_slice(source);
            push_len(buf, b"\r\n$", destination.len());
            buf.extend_from_slice(destination);
            push_len(buf, b"\r\n$", from_s.len());
            buf.extend_from_slice(from_s);
            push_len(buf, b"\r\n$", to_s.len());
            buf.extend_from_slice(to_s);
            push_len(buf, b"\r\n$", mode_s.len());
            buf.extend_from_slice(mode_s);
            let _ = write!(
                buf,
                "\r\n${}\r\n{}\r\n${}\r\n",
                count_s.len(),
                count_s,
                order_s.len()
            );
            buf.extend_from_slice(order_s);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Incrbyfloat { key, increment } => {
            let s = increment.to_string();
            let _ = write!(buf, "*3\r\n$11\r\nINCRBYFLOAT\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(buf, "\r\n${}\r\n{}\r\n", s.len(), s);
            Some(Vec::new())
        }
        Command::Setrange { key, offset, value } => {
            let off_s = offset.to_string();
            let _ = write!(buf, "*4\r\n$8\r\nSETRANGE\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            let _ = write!(
                buf,
                "\r\n${}\r\n{}\r\n${}\r\n",
                off_s.len(),
                off_s,
                value.len()
            );
            buf.extend_from_slice(value);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Sort {
            key,
            desc,
            alpha,
            store: Some(dest),
            limit,
            by,
            get,
            readonly: _,
        } => {
            let mut args: Vec<Vec<u8>> = vec![b"SORT".to_vec(), key.to_vec()];
            if let Some(by_pat) = by {
                args.push(b"BY".to_vec());
                args.push(by_pat.to_vec());
            }
            if let Some((offset, count)) = limit {
                args.push(b"LIMIT".to_vec());
                args.push(offset.to_string().into_bytes());
                args.push(count.to_string().into_bytes());
            }
            for get_pat in get {
                args.push(b"GET".to_vec());
                args.push(get_pat.to_vec());
            }
            if *desc {
                args.push(b"DESC".to_vec());
            }
            if *alpha {
                args.push(b"ALPHA".to_vec());
            }
            args.push(b"STORE".to_vec());
            args.push(dest.to_vec());
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::Hexpire {
            key,
            expire_ms,
            is_at,
            condition,
            fields,
        } => {
            // Always propagate as an absolute deadline (see `unix_ms_after`).
            let cmd_name = "HPEXPIREAT";
            let exp_s = if *is_at {
                expire_ms.to_string()
            } else {
                unix_ms_after(std::time::Duration::from_millis((*expire_ms).max(0) as u64))
                    .to_string()
            };
            let numfields_s = fields.len().to_string();
            let mut args: Vec<&[u8]> = vec![cmd_name.as_bytes(), key.as_ref(), exp_s.as_bytes()];
            match condition {
                crate::resp::HexpireCondition::None => {}
                crate::resp::HexpireCondition::Nx => args.push(b"NX"),
                crate::resp::HexpireCondition::Xx => args.push(b"XX"),
                crate::resp::HexpireCondition::Gt => args.push(b"GT"),
                crate::resp::HexpireCondition::Lt => args.push(b"LT"),
            }
            args.push(b"FIELDS");
            args.push(numfields_s.as_bytes());
            for f in fields {
                args.push(f.as_ref());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_bulk(buf, a);
            }
            Some(Vec::new())
        }
        Command::Hpersist { key, fields } => {
            let numfields_s = fields.len().to_string();
            let mut args: Vec<&[u8]> =
                vec![b"HPERSIST", key.as_ref(), b"FIELDS", numfields_s.as_bytes()];
            for f in fields {
                args.push(f.as_ref());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_bulk(buf, a);
            }
            Some(Vec::new())
        }
        Command::Hgetex {
            key,
            expire,
            fields,
        } => {
            if matches!(
                expire,
                crate::resp::HFieldExpireOpt::None | crate::resp::HFieldExpireOpt::KeepTtl
            ) {
                return None;
            }
            let numfields_s = fields.len().to_string();
            let val_s;
            let mut args: Vec<&[u8]> = vec![b"HGETEX", key.as_ref()];
            match expire {
                crate::resp::HFieldExpireOpt::Persist => {
                    args.push(b"PERSIST");
                }
                crate::resp::HFieldExpireOpt::ExMs(ms) => {
                    val_s = unix_ms_after(std::time::Duration::from_millis((*ms).max(0) as u64))
                        .to_string();
                    args.push(b"PXAT");
                    args.push(val_s.as_bytes());
                }
                crate::resp::HFieldExpireOpt::ExAtMs(ms) => {
                    val_s = ms.to_string();
                    args.push(b"PXAT");
                    args.push(val_s.as_bytes());
                }
                _ => {}
            }
            args.push(b"FIELDS");
            args.push(numfields_s.as_bytes());
            for f in fields {
                args.push(f.as_ref());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_bulk(buf, a);
            }
            Some(Vec::new())
        }
        Command::Hsetex {
            key,
            condition,
            expire,
            pairs,
        } => {
            let numfields_s = pairs.len().to_string();
            let val_s;
            let mut args: Vec<&[u8]> = vec![b"HSETEX", key.as_ref()];
            match condition {
                crate::resp::HsetexCondition::None => {}
                crate::resp::HsetexCondition::Fnx => args.push(b"FNX"),
                crate::resp::HsetexCondition::Fxx => args.push(b"FXX"),
            }
            match expire {
                crate::resp::HFieldExpireOpt::None | crate::resp::HFieldExpireOpt::Persist => {}
                crate::resp::HFieldExpireOpt::KeepTtl => args.push(b"KEEPTTL"),
                crate::resp::HFieldExpireOpt::ExMs(ms) => {
                    val_s = unix_ms_after(std::time::Duration::from_millis((*ms).max(0) as u64))
                        .to_string();
                    args.push(b"PXAT");
                    args.push(val_s.as_bytes());
                }
                crate::resp::HFieldExpireOpt::ExAtMs(ms) => {
                    val_s = ms.to_string();
                    args.push(b"PXAT");
                    args.push(val_s.as_bytes());
                }
            }
            args.push(b"FIELDS");
            args.push(numfields_s.as_bytes());
            for (f, v) in pairs {
                args.push(f.as_ref());
                args.push(v.as_ref());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_bulk(buf, a);
            }
            Some(Vec::new())
        }
        Command::Zrangestore { dst, src, opts } => {
            let (start_s, stop_s) = if opts.by_score {
                let min_s = if opts.min_inc {
                    opts.min_score.to_string()
                } else {
                    format!("({}", opts.min_score)
                };
                let max_s = if opts.max_inc {
                    opts.max_score.to_string()
                } else {
                    format!("({}", opts.max_score)
                };
                (min_s.into_bytes(), max_s.into_bytes())
            } else {
                (
                    opts.start.to_string().into_bytes(),
                    opts.stop.to_string().into_bytes(),
                )
            };
            let mut args: Vec<Vec<u8>> = vec![
                b"ZRANGESTORE".to_vec(),
                dst.to_vec(),
                src.to_vec(),
                start_s,
                stop_s,
            ];
            if opts.by_score {
                args.push(b"BYSCORE".to_vec());
            } else if opts.by_lex {
                args.push(b"BYLEX".to_vec());
            }
            if opts.rev {
                args.push(b"REV".to_vec());
            }
            if let Some(count) = opts.count {
                args.push(b"LIMIT".to_vec());
                args.push(opts.offset.to_string().into_bytes());
                args.push(count.to_string().into_bytes());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::Lpushx { key, values } | Command::Rpushx { key, values } => {
            let name: &[u8] = if matches!(cmd, Command::Lpushx { .. }) {
                b"LPUSHX"
            } else {
                b"RPUSHX"
            };
            let mut args: Vec<&[u8]> = Vec::with_capacity(values.len() + 2);
            args.push(name);
            args.push(key);
            args.extend(values.iter().map(|v| v.as_ref()));
            Some(resp_argv(&args))
        }
        Command::Zpopmin { key, count } | Command::Zpopmax { key, count } => {
            let name: &[u8] = if matches!(cmd, Command::Zpopmin { .. }) {
                b"ZPOPMIN"
            } else {
                b"ZPOPMAX"
            };
            match count {
                Some(c) => Some(resp_argv(&[name, key, c.to_string().as_bytes()])),
                None => Some(resp_argv(&[name, key])),
            }
        }
        Command::Zmpop {
            keys,
            is_min,
            count,
        } => {
            let mut args: Vec<Vec<u8>> = Vec::with_capacity(keys.len() + 5);
            args.push(b"ZMPOP".to_vec());
            args.push(keys.len().to_string().into_bytes());
            args.extend(keys.iter().map(|k| k.to_vec()));
            args.push(if *is_min {
                b"MIN".to_vec()
            } else {
                b"MAX".to_vec()
            });
            args.push(b"COUNT".to_vec());
            args.push(count.to_string().into_bytes());
            Some(resp_argv(&args))
        }
        Command::Sinterstore { destination, keys }
        | Command::Sunionstore { destination, keys }
        | Command::Sdiffstore { destination, keys }
        | Command::Zdiffstore { destination, keys } => {
            let name: &[u8] = match cmd {
                Command::Sinterstore { .. } => b"SINTERSTORE",
                Command::Sunionstore { .. } => b"SUNIONSTORE",
                Command::Sdiffstore { .. } => b"SDIFFSTORE",
                _ => b"ZDIFFSTORE",
            };
            let numkeys = keys.len().to_string();
            let mut args: Vec<&[u8]> = Vec::with_capacity(keys.len() + 3);
            args.push(name);
            args.push(destination);
            if matches!(cmd, Command::Zdiffstore { .. }) {
                args.push(numkeys.as_bytes());
            }
            args.extend(keys.iter().map(|k| k.as_ref()));
            Some(resp_argv(&args))
        }
        Command::Zunionstore {
            destination,
            keys,
            weights,
            aggregate,
        }
        | Command::Zinterstore {
            destination,
            keys,
            weights,
            aggregate,
        } => {
            let mut args: Vec<Vec<u8>> = Vec::with_capacity(keys.len() + weights.len() + 6);
            args.push(if matches!(cmd, Command::Zunionstore { .. }) {
                b"ZUNIONSTORE".to_vec()
            } else {
                b"ZINTERSTORE".to_vec()
            });
            args.push(destination.to_vec());
            args.push(keys.len().to_string().into_bytes());
            args.extend(keys.iter().map(|k| k.to_vec()));
            if !weights.is_empty() {
                args.push(b"WEIGHTS".to_vec());
                args.extend(weights.iter().map(|w| w.to_string().into_bytes()));
            }
            let agg: Option<&[u8]> = match aggregate {
                crate::table::Aggregate::Sum => None,
                crate::table::Aggregate::Min => Some(b"MIN"),
                crate::table::Aggregate::Max => Some(b"MAX"),
                crate::table::Aggregate::Count => Some(b"COUNT"),
            };
            if let Some(a) = agg {
                args.push(b"AGGREGATE".to_vec());
                args.push(a.to_vec());
            }
            Some(resp_argv(&args))
        }
        // DELEX only records a change when the key was actually deleted, so
        // the condition has already been evaluated: replay it as a plain DEL.
        Command::Delex { key, .. } => Some(resp_argv(&[b"DEL".as_slice(), key])),
        _ => None,
    }
}

#[allow(unused_imports)]
fn encode_stream(cmd: &Command, buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    use std::io::Write;
    match cmd {
        // XADD and XTRIM log their trim as given, which their handlers
        // first make exact (see `stream_exact_trim_args`), and XADD logs the
        // ID it generated. IDMP is never logged here: XADD with IDMP logs
        // XIDMPRECORD after the entry instead.
        Command::Xadd {
            key,
            nomkstream,
            maxlen,
            minid,
            approx,
            trim_strategy,
            idmp: _,
            id,
            fields,
            limit,
        } => {
            let mut args: Vec<Vec<u8>> = vec![b"XADD".to_vec(), key.to_vec()];
            if *nomkstream {
                args.push(b"NOMKSTREAM".to_vec());
            }
            push_stream_trim_strategy(&mut args, *trim_strategy);
            push_stream_trim_args(
                &mut args,
                *maxlen,
                minid.as_deref().copied(),
                *approx,
                *limit,
            );
            let id_str = match id {
                crate::table::StreamAddId::Explicit(sid) => sid.to_string(),
                crate::table::StreamAddId::AutoSeq(ms) => format!("{}-*", ms),
                crate::table::StreamAddId::Auto => "*".to_string(),
            };
            args.push(id_str.into_bytes());
            for (k, v) in fields.iter() {
                args.push(k.to_vec());
                args.push(v.to_vec());
            }
            Some(resp_argv(&args))
        }
        Command::Xdel { key, ids } => {
            let _ = write!(
                buf,
                "*{}\r\n$4\r\nXDEL\r\n${}\r\n",
                2 + ids.len(),
                key.len()
            );
            buf.extend_from_slice(key);
            buf.extend_from_slice(b"\r\n");
            for id in ids {
                let s = id.to_string();
                let _ = write!(buf, "${}\r\n{}\r\n", s.len(), s);
            }
            Some(Vec::new())
        }
        Command::Xidmprecord {
            key,
            pid,
            iid,
            id_raw,
        } => {
            let _ = write!(buf, "*5\r\n$11\r\nXIDMPRECORD\r\n${}\r\n", key.len());
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", pid.len());
            buf.extend_from_slice(pid);
            push_len(buf, b"\r\n$", iid.len());
            buf.extend_from_slice(iid);
            push_len(buf, b"\r\n$", id_raw.len());
            buf.extend_from_slice(id_raw);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Xtrim {
            key,
            maxlen,
            minid,
            approx,
            trim_strategy,
            limit,
        } => {
            let mut args: Vec<Vec<u8>> = vec![b"XTRIM".to_vec(), key.to_vec()];
            push_stream_trim_args(&mut args, *maxlen, *minid, *approx, *limit);
            push_stream_trim_strategy(&mut args, *trim_strategy);
            Some(resp_argv(&args))
        }
        Command::Xcfgset {
            key,
            duration,
            maxsize,
        } => {
            let mut args: Vec<Vec<u8>> = vec![b"XCFGSET".to_vec(), key.to_vec()];
            if let Some(d) = duration {
                args.push(b"IDMP-DURATION".to_vec());
                args.push(d.to_string().into_bytes());
            }
            if let Some(m) = maxsize {
                args.push(b"IDMP-MAXSIZE".to_vec());
                args.push(m.to_string().into_bytes());
            }
            Some(resp_argv(&args))
        }
        // XDELEX and XACKDEL are deterministic: they are logged as given.
        Command::Xdelex { key, strategy, ids } => {
            let mut args: Vec<Vec<u8>> = vec![b"XDELEX".to_vec(), key.to_vec()];
            push_stream_trim_strategy(&mut args, *strategy);
            push_stream_ids(&mut args, ids);
            Some(resp_argv(&args))
        }
        Command::Xackdel {
            key,
            group,
            strategy,
            ids,
        } => {
            let mut args: Vec<Vec<u8>> = vec![b"XACKDEL".to_vec(), key.to_vec(), group.to_vec()];
            push_stream_trim_strategy(&mut args, *strategy);
            push_stream_ids(&mut args, ids);
            Some(resp_argv(&args))
        }
        Command::XgroupCreate {
            key,
            group,
            id,
            mkstream,
            entries_read,
        } => {
            let id_str = id.to_string();
            let mut num_args = 5;
            if *mkstream {
                num_args += 1;
            }
            if entries_read.is_some() {
                num_args += 2;
            }
            let _ = write!(
                buf,
                "*{}\r\n$6\r\nXGROUP\r\n$6\r\nCREATE\r\n${}\r\n",
                num_args,
                key.len()
            );
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", group.len());
            buf.extend_from_slice(group);
            let _ = write!(buf, "\r\n${}\r\n{}\r\n", id_str.len(), id_str);
            if *mkstream {
                buf.extend_from_slice(b"$8\r\nMKSTREAM\r\n");
            }
            if let Some(er) = entries_read {
                let er_str = er.to_string();
                buf.extend_from_slice(b"$11\r\nENTRIESREAD\r\n");
                let _ = write!(buf, "${}\r\n{}\r\n", er_str.len(), er_str);
            }
            Some(Vec::new())
        }
        Command::XgroupDestroy { key, group } => {
            let _ = write!(
                buf,
                "*4\r\n$6\r\nXGROUP\r\n$7\r\nDESTROY\r\n${}\r\n",
                key.len()
            );
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", group.len());
            buf.extend_from_slice(group);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::XgroupSetId {
            key,
            group,
            id,
            entries_read,
        } => {
            let mut num_args = 5;
            if entries_read.is_some() {
                num_args += 2;
            }
            let _ = write!(
                buf,
                "*{}\r\n$6\r\nXGROUP\r\n$5\r\nSETID\r\n${}\r\n",
                num_args,
                key.len()
            );
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", group.len());
            buf.extend_from_slice(group);
            let _ = write!(buf, "\r\n${}\r\n{}\r\n", id.len(), id);
            if let Some(er) = entries_read {
                let er_str = er.to_string();
                let _ = write!(
                    buf,
                    "$11\r\nENTRIESREAD\r\n${}\r\n{}\r\n",
                    er_str.len(),
                    er_str
                );
            }
            Some(Vec::new())
        }
        Command::Xack { key, group, ids } => {
            let _ = write!(
                buf,
                "*{}\r\n$4\r\nXACK\r\n${}\r\n",
                3 + ids.len(),
                key.len()
            );
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", group.len());
            buf.extend_from_slice(group);
            buf.extend_from_slice(b"\r\n");
            for id in ids {
                let s = id.to_string();
                let _ = write!(buf, "${}\r\n{}\r\n", s.len(), s);
            }
            Some(Vec::new())
        }
        Command::Xnack {
            key,
            group,
            mode,
            ids,
            retrycount,
            force,
        } => {
            let mut num_args = 3 + 1 + 2 + ids.len();
            if retrycount.is_some() {
                num_args += 2;
            }
            if *force {
                num_args += 1;
            }
            let _ = write!(buf, "*{}\r\n$5\r\nXNACK\r\n${}\r\n", num_args, key.len());
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", group.len());
            buf.extend_from_slice(group);
            buf.extend_from_slice(b"\r\n");
            let mode_str = match mode {
                crate::resp::XnackMode::Silent => "SILENT",
                crate::resp::XnackMode::Fail => "FAIL",
                crate::resp::XnackMode::Fatal => "FATAL",
            };
            let _ = write!(buf, "${}\r\n{}\r\n", mode_str.len(), mode_str);
            buf.extend_from_slice(b"$3\r\nIDS\r\n");
            let numids_s = ids.len().to_string();
            let _ = write!(buf, "${}\r\n{}\r\n", numids_s.len(), numids_s);
            for id in ids {
                let id_s = id.to_string();
                let _ = write!(buf, "${}\r\n{}\r\n", id_s.len(), id_s);
            }
            if let Some(rc) = retrycount {
                let rc_s = rc.to_string();
                buf.extend_from_slice(b"$10\r\nRETRYCOUNT\r\n");
                let _ = write!(buf, "${}\r\n{}\r\n", rc_s.len(), rc_s);
            }
            if *force {
                buf.extend_from_slice(b"$5\r\nFORCE\r\n");
            }
            Some(Vec::new())
        }
        Command::Xclaim {
            key,
            group,
            consumer,
            min_idle_time,
            ids,
            idle,
            time,
            retrycount,
            force,
            justid,
            lastid,
        } => {
            let mut args: Vec<Vec<u8>> = vec![
                b"XCLAIM".to_vec(),
                key.to_vec(),
                group.to_vec(),
                consumer.to_vec(),
                min_idle_time.to_string().into_bytes(),
            ];
            for id in ids.iter() {
                args.push(id.to_vec());
            }
            if let Some(i) = idle {
                args.push(b"IDLE".to_vec());
                args.push(i.to_string().into_bytes());
            }
            if let Some(t) = time {
                args.push(b"TIME".to_vec());
                args.push(t.to_string().into_bytes());
            }
            if let Some(r) = retrycount {
                args.push(b"RETRYCOUNT".to_vec());
                args.push(r.to_string().into_bytes());
            }
            if *force {
                args.push(b"FORCE".to_vec());
            }
            if *justid {
                args.push(b"JUSTID".to_vec());
            }
            if let Some(l) = lastid {
                args.push(b"LASTID".to_vec());
                args.push(l.to_string().into_bytes());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::Xautoclaim {
            key,
            group,
            consumer,
            min_idle_time,
            start,
            count,
            justid,
        } => {
            let mut args: Vec<Vec<u8>> = vec![
                b"XAUTOCLAIM".to_vec(),
                key.to_vec(),
                group.to_vec(),
                consumer.to_vec(),
                min_idle_time.to_string().into_bytes(),
                start.to_vec(),
            ];
            args.push(b"COUNT".to_vec());
            args.push(count.to_string().into_bytes());
            if *justid {
                args.push(b"JUSTID".to_vec());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::Xsetid {
            key,
            last_id,
            entries_added,
            max_deleted_id,
        } => {
            let mut args: Vec<Vec<u8>> = Vec::with_capacity(7);
            args.push(b"XSETID".to_vec());
            args.push(key.to_vec());
            args.push(last_id.to_string().into_bytes());
            if let Some(n) = entries_added {
                args.push(b"ENTRIESADDED".to_vec());
                args.push(n.to_string().into_bytes());
            }
            if let Some(id) = max_deleted_id {
                args.push(b"MAXDELETEDID".to_vec());
                args.push(id.to_string().into_bytes());
            }
            Some(resp_argv(&args))
        }
        Command::XgroupCreateConsumer {
            key,
            group,
            consumer,
        } => Some(resp_argv(&[
            b"XGROUP".as_slice(),
            b"CREATECONSUMER",
            key,
            group,
            consumer,
        ])),
        Command::XgroupDelConsumer {
            key,
            group,
            consumer,
        } => Some(resp_argv(&[
            b"XGROUP".as_slice(),
            b"DELCONSUMER",
            key,
            group,
            consumer,
        ])),
        _ => None,
    }
}

#[allow(unused_imports)]
fn encode_extended(cmd: &Command, _buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    use std::io::Write;
    match cmd {
        // JSON.* writes are logged as issued; replaying them in order
        // rebuilds the same document.
        Command::JsonSet {
            key,
            path,
            json_val,
            nx,
            xx,
        } => {
            let mut args: Vec<&[u8]> = vec![b"JSON.SET", key, path.as_bytes(), json_val.as_bytes()];
            if *nx {
                args.push(b"NX");
            }
            if *xx {
                args.push(b"XX");
            }
            Some(resp_argv(&args))
        }
        Command::JsonDel { key, path } | Command::JsonClear { key, path } => {
            let name: &[u8] = if matches!(cmd, Command::JsonDel { .. }) {
                b"JSON.DEL"
            } else {
                b"JSON.CLEAR"
            };
            let mut args: Vec<&[u8]> = vec![name, key];
            args.extend(path.as_deref().map(str::as_bytes));
            Some(resp_argv(&args))
        }
        Command::JsonNumIncrBy { key, path, delta } => Some(resp_argv(&[
            b"JSON.NUMINCRBY".as_slice(),
            key,
            path.as_bytes(),
            delta.to_string().as_bytes(),
        ])),
        Command::JsonNumMultBy { key, path, factor } => Some(resp_argv(&[
            b"JSON.NUMMULTBY".as_slice(),
            key,
            path.as_bytes(),
            factor.to_string().as_bytes(),
        ])),
        Command::JsonStrAppend { key, path, value } => {
            let mut args: Vec<&[u8]> = vec![b"JSON.STRAPPEND", key];
            args.extend(path.as_deref().map(str::as_bytes));
            args.push(value.as_bytes());
            Some(resp_argv(&args))
        }
        Command::JsonArrAppend { key, path, values } => {
            let mut args: Vec<&[u8]> = vec![b"JSON.ARRAPPEND", key, path.as_bytes()];
            args.extend(values.iter().map(String::as_bytes));
            Some(resp_argv(&args))
        }
        Command::JsonArrPop { key, path, index } => {
            let index = index.map(|i| i.to_string());
            let mut args: Vec<&[u8]> = vec![b"JSON.ARRPOP", key];
            // The parser only reads an index after a path.
            args.extend(path.as_deref().map(str::as_bytes));
            if path.is_some() {
                args.extend(index.as_deref().map(str::as_bytes));
            }
            Some(resp_argv(&args))
        }
        Command::JsonToggle { key, path } => Some(resp_argv(&[
            b"JSON.TOGGLE".as_slice(),
            key,
            path.as_bytes(),
        ])),
        // BF/CF/CMS/TOPK.* writes are logged as issued: the structures hash
        // deterministically (no RNG, Top-K ties broken by item), so replaying
        // them in order rebuilds the same state.
        Command::BfReserve {
            key,
            error_rate,
            capacity,
        } => Some(resp_argv(&[
            b"BF.RESERVE".as_slice(),
            key,
            error_rate.to_string().as_bytes(),
            capacity.to_string().as_bytes(),
        ])),
        Command::BfAdd { key, item } => Some(resp_argv(&[
            b"BF.ADD".as_slice(),
            key.as_ref(),
            item.as_ref(),
        ])),
        Command::BfMadd { key, items } | Command::TopkAdd { key, items } => {
            let name: &[u8] = if matches!(cmd, Command::BfMadd { .. }) {
                b"BF.MADD"
            } else {
                b"TOPK.ADD"
            };
            let mut args: Vec<&[u8]> = vec![name, key];
            args.extend(items.iter().map(|i| i.as_ref()));
            Some(resp_argv(&args))
        }
        Command::CfReserve { key, capacity } => Some(resp_argv(&[
            b"CF.RESERVE".as_slice(),
            key,
            capacity.to_string().as_bytes(),
        ])),
        Command::CfAdd { key, item }
        | Command::CfAddnx { key, item }
        | Command::CfDel { key, item } => {
            let name: &[u8] = match cmd {
                Command::CfAdd { .. } => b"CF.ADD",
                Command::CfAddnx { .. } => b"CF.ADDNX",
                _ => b"CF.DEL",
            };
            Some(resp_argv(&[name, key.as_ref(), item.as_ref()]))
        }
        Command::CmsInitbydim { key, width, depth } => Some(resp_argv(&[
            b"CMS.INITBYDIM".as_slice(),
            key,
            width.to_string().as_bytes(),
            depth.to_string().as_bytes(),
        ])),
        Command::CmsInitbyprob {
            key,
            error,
            probability,
        } => Some(resp_argv(&[
            b"CMS.INITBYPROB".as_slice(),
            key,
            error.to_string().as_bytes(),
            probability.to_string().as_bytes(),
        ])),
        Command::CmsIncrby { key, pairs } => {
            let incs: Vec<String> = pairs.iter().map(|(_, inc)| inc.to_string()).collect();
            let mut args: Vec<&[u8]> = vec![b"CMS.INCRBY", key];
            for ((item, _), inc) in pairs.iter().zip(&incs) {
                args.push(item);
                args.push(inc.as_bytes());
            }
            Some(resp_argv(&args))
        }
        Command::TopkReserve { key, topk } => Some(resp_argv(&[
            b"TOPK.RESERVE".as_slice(),
            key,
            topk.to_string().as_bytes(),
        ])),
        Command::ProbRestore { kind, key, payload } => Some(resp_argv(&[
            kind.restore_command().as_bytes(),
            key,
            payload,
        ])),
        // CRDT.SET/DEL/INCRBY/SADD/SREM stamp HLC timestamps and the node id,
        // so replaying them would not rebuild the same state; their handlers
        // log the change as a CRDT.MERGE of the affected key instead.
        Command::CrdtSet { .. }
        | Command::CrdtDel(_)
        | Command::CrdtIncrby { .. }
        | Command::CrdtSadd { .. }
        | Command::CrdtSrem { .. } => None,
        Command::CrdtMerge(payload) => Some(resp_argv(&[b"CRDT.MERGE".as_slice(), payload])),
        // Function libraries are server-wide; like Redis, the commands that
        // change them are replicated and written to the AOF as sent.
        Command::FunctionLoad { replace, code } => Some(if *replace {
            resp_argv(&[b"FUNCTION".as_slice(), b"load", b"replace", code])
        } else {
            resp_argv(&[b"FUNCTION".as_slice(), b"load", code])
        }),
        Command::FunctionDelete(lib) => Some(resp_argv(&[
            b"FUNCTION".as_slice(),
            b"DELETE",
            lib.as_bytes(),
        ])),
        Command::FunctionFlush => Some(resp_argv(&[b"FUNCTION".as_slice(), b"FLUSH"])),
        Command::FunctionRestore { payload, policy } => Some(resp_argv(&[
            b"FUNCTION".as_slice(),
            b"RESTORE",
            payload,
            policy.as_bytes(),
        ])),
        // Search index definitions are server-wide too. The documents are
        // the HASH/JSON keys, logged as their own writes; every shard logs
        // the definition and re-indexes its keys on replay. FT.CREATE is
        // written in canonical form (see `search::ft_create_args`).
        Command::FtCreate {
            index,
            on_type,
            prefixes,
            schema_fields,
            ..
        } => Some(resp_argv(&crate::search::ft_create_args(
            index,
            on_type,
            prefixes,
            schema_fields,
        ))),
        Command::FtAlter {
            index,
            schema_fields,
            ..
        } => Some(resp_argv(&crate::search::ft_alter_args(
            index,
            schema_fields,
        ))),
        Command::FtDropIndex { index, dd } => Some(if *dd {
            resp_argv(&[b"FT.DROPINDEX".as_slice(), index.as_bytes(), b"DD"])
        } else {
            resp_argv(&[b"FT.DROPINDEX".as_slice(), index.as_bytes()])
        }),
        Command::CrdtGc(horizon) => Some(match horizon {
            crate::crdt::GcHorizon::Ttl(None) => resp_argv(&[b"CRDT.GC"]),
            crate::crdt::GcHorizon::Ttl(Some(ttl)) => {
                resp_argv(&[b"CRDT.GC".as_slice(), ttl.to_string().as_bytes()])
            }
            crate::crdt::GcHorizon::Before(cutoff) => resp_argv(&[
                b"CRDT.GC".as_slice(),
                b"BEFORE",
                cutoff.to_string().as_bytes(),
            ]),
        }),
        Command::Geoadd {
            key,
            items,
            nx,
            xx,
            ch,
        } => {
            let mut args: Vec<Vec<u8>> = Vec::with_capacity(items.len() * 3 + 5);
            args.push(b"GEOADD".to_vec());
            args.push(key.to_vec());
            if *nx {
                args.push(b"NX".to_vec());
            }
            if *xx {
                args.push(b"XX".to_vec());
            }
            if *ch {
                args.push(b"CH".to_vec());
            }
            for (lon, lat, member) in items {
                args.push(lon.to_string().into_bytes());
                args.push(lat.to_string().into_bytes());
                args.push(member.to_vec());
            }
            Some(resp_argv(&args))
        }
        Command::Geosearchstore {
            dest,
            key,
            from_member,
            from_lonlat,
            by_radius,
            by_box,
            asc,
            count,
            any,
            storedist,
        } => {
            let unit = |u: &crate::geo::GeoUnit| -> Vec<u8> {
                match u {
                    crate::geo::GeoUnit::Meters => b"m".to_vec(),
                    crate::geo::GeoUnit::Kilometers => b"km".to_vec(),
                    crate::geo::GeoUnit::Miles => b"mi".to_vec(),
                    crate::geo::GeoUnit::Feet => b"ft".to_vec(),
                }
            };
            let mut args: Vec<Vec<u8>> = Vec::with_capacity(14);
            args.push(b"GEOSEARCHSTORE".to_vec());
            args.push(dest.to_vec());
            args.push(key.to_vec());
            if let Some(m) = from_member {
                args.push(b"FROMMEMBER".to_vec());
                args.push(m.to_vec());
            }
            if let Some((lon, lat)) = from_lonlat.as_deref() {
                args.push(b"FROMLONLAT".to_vec());
                args.push(lon.to_string().into_bytes());
                args.push(lat.to_string().into_bytes());
            }
            if let Some((r, u)) = by_radius {
                args.push(b"BYRADIUS".to_vec());
                args.push(r.to_string().into_bytes());
                args.push(unit(u));
            }
            if let Some((w, h, u)) = by_box.as_deref() {
                args.push(b"BYBOX".to_vec());
                args.push(w.to_string().into_bytes());
                args.push(h.to_string().into_bytes());
                args.push(unit(u));
            }
            match asc {
                Some(true) => args.push(b"ASC".to_vec()),
                Some(false) => args.push(b"DESC".to_vec()),
                None => {}
            }
            if let Some(c) = count {
                args.push(b"COUNT".to_vec());
                args.push(c.to_string().into_bytes());
                if *any {
                    args.push(b"ANY".to_vec());
                }
            }
            if *storedist {
                args.push(b"STOREDIST".to_vec());
            }
            Some(resp_argv(&args))
        }
        _ => None,
    }
}

#[allow(unused_imports)]
fn encode_ai_and_vector(cmd: &Command, buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    use std::io::Write;
    match cmd {
        Command::SemanticSet {
            namespace,
            id,
            prompt,
            response,
            vector,
            ttl,
            scope,
            quantize,
            tokens,
        } => {
            let mut args: Vec<Vec<u8>> = vec![
                b"SEMANTIC.SET".to_vec(),
                namespace.to_vec(),
                id.to_vec(),
                prompt.to_vec(),
                response.to_vec(),
                b"VECTOR".to_vec(),
                vector.len().to_string().into_bytes(),
            ];
            for v in vector.iter() {
                args.push(v.to_string().into_bytes());
            }
            if let Some(d) = ttl {
                args.push(b"PX".to_vec());
                args.push(d.as_millis().max(1).to_string().into_bytes());
            }
            if let Some(s) = scope {
                args.push(b"SCOPE".to_vec());
                args.push(s.to_vec());
            }
            if *quantize {
                args.push(b"QUANTIZE".to_vec());
            }
            if let Some(t) = tokens {
                args.push(b"TOKENS".to_vec());
                args.push(t.to_string().into_bytes());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::SemanticDel { namespace, ids } => {
            let _ = write!(buf, "*{}\r\n$12\r\nSEMANTIC.DEL\r\n", 2 + ids.len());
            push_bulk(buf, namespace);
            for id in ids {
                push_bulk(buf, id);
            }
            Some(Vec::new())
        }
        Command::SemanticFlush(namespace) => {
            let _ = write!(
                buf,
                "*2\r\n$14\r\nSEMANTIC.FLUSH\r\n${}\r\n",
                namespace.len()
            );
            buf.extend_from_slice(namespace);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::AgentMemAdd {
            session,
            role,
            content,
            tokens,
            vector,
            meta,
        } => {
            let mut args: Vec<Vec<u8>> = vec![
                b"AGENT.MEM.ADD".to_vec(),
                session.to_vec(),
                role.to_vec(),
                content.to_vec(),
            ];
            if let Some(t) = tokens {
                args.push(b"TOKENS".to_vec());
                args.push(t.to_string().into_bytes());
            }
            if let Some(v) = vector {
                args.push(b"VEC".to_vec());
                args.push(v.len().to_string().into_bytes());
                for &f in v.iter() {
                    args.push(f.to_string().into_bytes());
                }
            }
            if let Some(m) = meta {
                args.push(b"META".to_vec());
                args.push(m.to_vec());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::AgentMemCompact {
            session,
            keep_recent,
            summary,
            tokens,
            vector,
        } => {
            let mut args: Vec<Vec<u8>> = vec![
                b"AGENT.MEM.COMPACT".to_vec(),
                session.to_vec(),
                b"KEEP_RECENT".to_vec(),
                keep_recent.to_string().into_bytes(),
                b"SUMMARY".to_vec(),
                summary.to_vec(),
            ];
            if let Some(t) = tokens {
                args.push(b"TOKENS".to_vec());
                args.push(t.to_string().into_bytes());
            }
            if let Some(v) = vector {
                args.push(b"VEC".to_vec());
                args.push(v.len().to_string().into_bytes());
                for &f in v.iter() {
                    args.push(f.to_string().into_bytes());
                }
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::AgentMemClear(session) => {
            let _ = write!(
                buf,
                "*2\r\n$15\r\nAGENT.MEM.CLEAR\r\n${}\r\n",
                session.len()
            );
            buf.extend_from_slice(session);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::AgentCheckpointPut {
            key,
            step_id,
            parent_id,
            state,
            meta,
        } => {
            let mut args: Vec<Vec<u8>> = vec![
                b"AGENT.CHECKPOINT.PUT".to_vec(),
                key.to_vec(),
                step_id.to_vec(),
            ];
            if let Some(p) = parent_id {
                args.push(b"PARENT".to_vec());
                args.push(p.to_vec());
            }
            args.push(b"STATE".to_vec());
            args.push(state.to_vec());
            if let Some(m) = meta {
                args.push(b"META".to_vec());
                args.push(m.to_vec());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::AgentToolClaim {
            key,
            call_id,
            ttl_ms,
            input,
        } => {
            let mut args: Vec<Vec<u8>> = vec![
                b"AGENT.TOOL.CLAIM".to_vec(),
                key.to_vec(),
                call_id.to_vec(),
                b"TTL".to_vec(),
                ttl_ms.to_string().into_bytes(),
            ];
            if let Some(inp) = input {
                args.push(b"INPUT".to_vec());
                args.push(inp.to_vec());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::AgentToolComplete {
            key,
            call_id,
            output,
            ttl_ms,
        } => {
            let mut args: Vec<Vec<u8>> = vec![
                b"AGENT.TOOL.COMPLETE".to_vec(),
                key.to_vec(),
                call_id.to_vec(),
                b"OUTPUT".to_vec(),
                output.to_vec(),
            ];
            if let Some(ttl) = ttl_ms {
                args.push(b"TTL".to_vec());
                args.push(ttl.to_string().into_bytes());
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::Vadd {
            key,
            element,
            vector,
            metric,
            quantize,
            pq,
            tiered,
            reduce,
            quant,
            ef,
            setattr,
            m,
            cas,
            is_redis_vset,
        } => {
            let mut args: Vec<Vec<u8>> = Vec::with_capacity(14);
            args.push(b"VADD".to_vec());
            args.push(key.to_vec());
            if *is_redis_vset {
                if let Some(r) = reduce {
                    args.push(b"REDUCE".to_vec());
                    args.push(r.to_string().into_bytes());
                }
                args.push(b"FP32".to_vec());
                let mut blob = Vec::with_capacity(vector.len() * 4);
                for &v in vector.iter() {
                    blob.extend_from_slice(&v.to_le_bytes());
                }
                args.push(blob);
                args.push(element.to_vec());
                if *cas {
                    args.push(b"CAS".to_vec());
                }
                if let Some(q) = quant {
                    args.push(match q {
                        crate::vector::VQuant::NoQuant => b"NOQUANT".to_vec(),
                        crate::vector::VQuant::Q8 => b"Q8".to_vec(),
                        crate::vector::VQuant::Bin => b"BIN".to_vec(),
                    });
                }
                if let Some(e) = ef {
                    args.push(b"EF".to_vec());
                    args.push(e.to_string().into_bytes());
                }
                if let Some(attr) = setattr {
                    args.push(b"SETATTR".to_vec());
                    args.push(attr.as_bytes().to_vec());
                }
                if let Some(m_val) = m {
                    args.push(b"M".to_vec());
                    args.push(m_val.to_string().into_bytes());
                }
            } else {
                args.push(element.to_vec());
                for &v in vector.iter() {
                    args.push(v.to_string().into_bytes());
                }
                if let Some(m_type) = metric {
                    args.push(m_type.as_str().as_bytes().to_vec());
                }
                if *quantize {
                    args.push(b"QUANTIZE".to_vec());
                }
                if *pq {
                    args.push(b"PQ".to_vec());
                }
                if *tiered {
                    args.push(b"TIERED".to_vec());
                }
            }
            push_len(buf, b"*", args.len());
            for a in args {
                push_len(buf, b"$", a.len());
                buf.extend_from_slice(&a);
                buf.extend_from_slice(b"\r\n");
            }
            Some(Vec::new())
        }
        Command::Vdel { key, element } => {
            buf.extend_from_slice(b"*3\r\n$4\r\nVREM\r\n");
            push_len(buf, b"$", key.len());
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", element.len());
            buf.extend_from_slice(element);
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        Command::Vsetattr { key, element, attr } => {
            buf.extend_from_slice(b"*4\r\n$8\r\nVSETATTR\r\n");
            push_len(buf, b"$", key.len());
            buf.extend_from_slice(key);
            push_len(buf, b"\r\n$", element.len());
            buf.extend_from_slice(element);
            push_len(buf, b"\r\n$", attr.len());
            buf.extend_from_slice(attr.as_bytes());
            buf.extend_from_slice(b"\r\n");
            Some(Vec::new())
        }
        _ => None,
    }
}

/// `[KEEPREF | DELREF | ACKED]`; KEEPREF, the default, is left out so the
/// command stays valid for servers without the Redis 8.2 strategies.
fn push_stream_trim_strategy(args: &mut Vec<Vec<u8>>, strategy: crate::table::StreamTrimStrategy) {
    match strategy {
        crate::table::StreamTrimStrategy::KeepRef => {}
        crate::table::StreamTrimStrategy::DelRef => args.push(b"DELREF".to_vec()),
        crate::table::StreamTrimStrategy::Acked => args.push(b"ACKED".to_vec()),
    }
}

/// `MAXLEN|MINID <=|~> <threshold> [LIMIT <count>]` for each threshold given.
fn push_stream_trim_args(
    args: &mut Vec<Vec<u8>>,
    maxlen: Option<usize>,
    minid: Option<crate::table::StreamId>,
    approx: bool,
    limit: Option<usize>,
) {
    let op: &[u8] = if approx { b"~" } else { b"=" };
    if let Some(max) = maxlen {
        args.push(b"MAXLEN".to_vec());
        args.push(op.to_vec());
        args.push(max.to_string().into_bytes());
    }
    if let Some(min) = minid {
        args.push(b"MINID".to_vec());
        args.push(op.to_vec());
        args.push(min.to_string().into_bytes());
    }
    if let Some(l) = limit
        && (maxlen.is_some() || minid.is_some())
    {
        args.push(b"LIMIT".to_vec());
        args.push(l.to_string().into_bytes());
    }
}

/// `IDS <numids> <id> ...`
fn push_stream_ids(args: &mut Vec<Vec<u8>>, ids: &[crate::table::StreamId]) {
    args.push(b"IDS".to_vec());
    args.push(ids.len().to_string().into_bytes());
    args.extend(ids.iter().map(|id| id.to_string().into_bytes()));
}

/// Encodes `args` as a RESP array of bulk strings.
pub(crate) fn resp_argv<A: AsRef<[u8]>>(args: &[A]) -> Vec<u8> {
    let mut buf = Vec::new();
    push_resp_argv(&mut buf, args);
    buf
}
