use super::*;

/// A writer counts its buffers for `mem_not_counted_for_evict`: the
/// pending one, chunks being written, and the spare it keeps; dropping
/// it gives the bytes back.
#[test]
fn test_aof_buffers_are_counted_as_not_for_eviction() {
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async { aof_buffers_are_counted() });
}

fn aof_buffers_are_counted() {
    let mut w = AofWriter::new_in_memory();
    w.append(&vec![b'x'; 1 << 20]);
    assert!(w.counted_bytes >= 1 << 20, "{}", w.counted_bytes);
    assert_eq!(w.counted_bytes, w.buffer.capacity());
    // Being written: still held, plus the new pending buffer.
    w.file = Some(std::rc::Rc::new(
        monoio::fs::File::from_std(tempfile_for_test()).unwrap(),
    ));
    let (_, chunk, off) = w.take_flush_chunk().unwrap();
    let cap = chunk.capacity();
    assert_eq!(w.counted_bytes, cap + w.buffer.capacity());
    // Written: kept as the spare (up to 4 MB).
    w.chunk_written(&Ok(()), chunk, off);
    assert_eq!(w.counted_bytes, cap + w.buffer.capacity());
    assert_eq!(w.inflight_bytes, 0);
    drop(w);
}

fn tempfile_for_test() -> std::fs::File {
    let p = std::env::temp_dir().join(format!(
        "rudis-aof-count-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&p)
        .unwrap();
    let _ = std::fs::remove_file(&p);
    f
}

/// RESTORE is logged with its IDLETIME / FREQ, so a replica or an AOF
/// reload restores the key's LRU / LFU data too (as Redis propagates
/// the command as given).
#[test]
fn test_restore_logs_idletime_and_freq() {
    for (idletime, freq) in [(Some(1000), None), (None, Some(100)), (None, None)] {
        let cmd = Command::Restore {
            key: bytes::Bytes::from_static(b"k"),
            ttl_ms: 5000,
            serialized: bytes::Bytes::from_static(b"payload"),
            replace: true,
            absttl: true,
            asking: false,
            idletime,
            freq,
        };
        let resp = command_to_resp(&cmd).unwrap();
        let mut buf = bytes::BytesMut::from(&resp[..]);
        let parsed = crate::resp::parse_command(&mut buf).unwrap().unwrap();
        assert_eq!(parsed, cmd, "{}", String::from_utf8_lossy(&resp));
    }
}

/// The commands after an AOF's preamble are parsed a chunk at a time:
/// replaying a 64 MB tail that keeps overwriting one key stays far below
/// the tail's size in memory (it was copied whole first), and commands,
/// `#TS` annotations and a MULTI block that straddle chunk boundaries
/// still apply.
#[test]
fn test_replay_parses_the_tail_in_chunks() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-chunks-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("appendonly-0.aof");
    let mut log = Vec::new();
    let value = "v".repeat(1 << 20);
    let mut i = 0;
    while log.len() < 64 << 20 {
        log.extend_from_slice(&resp_argv(&["SET", "big", &value]));
        log.extend_from_slice(format!("#TS:{i}\r\n").as_bytes());
        log.extend_from_slice(&resp_argv(&["MULTI"]));
        log.extend_from_slice(&resp_argv(&["INCR", "n"]));
        log.extend_from_slice(&resp_argv(&["SET", &format!("k{i}"), "x"]));
        log.extend_from_slice(&resp_argv(&["EXEC"]));
        i += 1;
    }
    std::fs::write(&path, &log).unwrap();
    drop(log);
    let peak_mb = std::thread::spawn(move || {
        let mut db = ShardDb::new(6379);
        replay_aof(&path, &mut db).unwrap();
        let mut out = Vec::new();
        for (cmd, want) in [
            (
                Command::Get(Bytes::from_static(b"n")),
                format!("${}\r\n{i}\r\n", i.to_string().len()),
            ),
            (
                Command::Strlen(Bytes::from_static(b"big")),
                format!(":{}\r\n", 1 << 20),
            ),
        ] {
            out.clear();
            crate::connection::execute_local_command(&cmd, &mut db, &mut out, None);
            assert_eq!(String::from_utf8_lossy(&out), want);
        }
        assert_eq!(db.table.len(), i + 2);
        // SAFETY: `thread.peak.read` is a u64 ctl.
        unsafe { tikv_jemalloc_ctl::raw::read::<u64>(b"thread.peak.read\0").unwrap() >> 20 }
    })
    .join()
    .unwrap();
    assert!(
        peak_mb < 32,
        "replaying a 64 MB tail peaked at {peak_mb} MB"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Replaying an AOF maps its file rather than reading it into memory:
/// loading a 64 MB value allocates about the value, not the value plus
/// the file (which doubled the memory a restart needed).
#[test]
fn test_replay_maps_the_aof_file() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-mmap-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let big = 64usize << 20;
    let mut src = ShardDb::new(6379);
    // Incompressible, so the file is as big as the value.
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    let value: Vec<u8> = (0..big)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect();
    let mut out = Vec::new();
    crate::connection::execute_local_command(
        &Command::Set {
            key: Bytes::from_static(b"big"),
            value: Bytes::from(value),
            expire_in: None,
            condition: crate::resp::SetCondition::None,
            get: false,
            keepttl: false,
            past_expired: false,
        },
        &mut src,
        &mut out,
        None,
    );
    // An RDB-preamble AOF, as a rewrite writes it.
    let mut image = crate::shard::AofImage::start(&src).unwrap();
    let mut file = Vec::new();
    loop {
        let (piece, done) = image.step(&src, Duration::ZERO, 1 << 30).unwrap();
        file.extend(piece.unwrap_or_default());
        if done {
            break;
        }
    }
    file.extend(image.finish().unwrap());
    let crc = crate::table::crc64(&file);
    file.extend_from_slice(&crc.to_le_bytes());
    let path = dir.join("appendonly-0.aof");
    std::fs::write(&path, &file).unwrap();
    drop((src, file));
    let allocated = tikv_jemalloc_ctl::thread::allocatedp::read().unwrap();
    let mut db = ShardDb::new(6379);
    let before = allocated.get();
    replay_aof(&path, &mut db).unwrap();
    let used = allocated.get() - before;
    assert_eq!(db.table.len(), 1);
    assert!(
        used < big as u64 + big as u64 / 2,
        "replaying a {} MB value allocated {} MB",
        big >> 20,
        used >> 20
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// An AOF replay leaves this thread's allocator cache empty: buffers
/// freed by it (or before it) go back to the arena instead of staying
/// counted as allocated, against maxmemory.
#[test]
fn test_replay_aof_flushes_thread_cache() {
    std::thread::spawn(|| {
        crate::allocator::bind_thread_to_new_arena();
        let dir = std::env::temp_dir().join(format!("rudis-aof-tcache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("log.aof");
        std::fs::write(&path, resp_argv(&["SET", "k", "v"])).unwrap();
        let mut db = ShardDb::new(6379);
        // Fill the cache's large bins with freed 24 KB buffers.
        let bufs: Vec<Vec<u8>> = (0..16)
            .map(|_| std::hint::black_box(vec![1u8; 24 << 10]))
            .collect();
        drop(bufs);
        let before = crate::allocator::thread_cache_bytes();
        assert!(before >= 8 * (24 << 10), "cache holds {before} bytes");
        assert_eq!(replay_aof(&path, &mut db).unwrap(), 1);
        let after = crate::allocator::thread_cache_bytes();
        assert!(
            after < 16 << 10,
            "cache still holds {after} bytes after the replay"
        );
        let _ = std::fs::remove_dir_all(&dir);
    })
    .join()
    .unwrap();
}
use bytes::Bytes;
use std::time::Duration;

fn aof_tmp(name: &str, content: &[u8]) -> PathBuf {
    let p = std::env::temp_dir().join(format!("rudis-aoftail-{}-{}", std::process::id(), name));
    std::fs::write(&p, content).unwrap();
    p
}

#[test]
fn test_json_writes_round_trip_through_aof_encoding() {
    let writes: &[&[&str]] = &[
        &[
            "JSON.SET",
            "j",
            "$",
            r#"{"a":[1,2],"s":"x","b":true,"n":1.5}"#,
        ],
        &["JSON.SET", "j", "$.a", "3", "NX"],
        &["JSON.SET", "j", "$.a", "3", "XX"],
        &["JSON.DEL", "j"],
        &["JSON.DEL", "j", "$.a"],
        &["JSON.CLEAR", "j"],
        &["JSON.CLEAR", "j", "$.a"],
        &["JSON.NUMINCRBY", "j", "$.n", "0.1"],
        &["JSON.NUMMULTBY", "j", "$.n", "-2.5"],
        &["JSON.STRAPPEND", "j", r#""y""#],
        &["JSON.STRAPPEND", "j", "$.s", r#""y""#],
        &["JSON.ARRAPPEND", "j", "$.a", "3", r#"{"k":1}"#],
        &["JSON.ARRPOP", "j"],
        &["JSON.ARRPOP", "j", "$.a"],
        &["JSON.ARRPOP", "j", "$.a", "-1"],
        &["JSON.TOGGLE", "j", "$.b"],
    ];
    for args in writes {
        let cmd = parse_resp(&resp_argv(args));
        assert!(cmd.is_write_command(), "{args:?} should be a write");
        let bytes = command_to_resp(&cmd).unwrap_or_else(|| panic!("{args:?} not encoded"));
        assert_eq!(parse_resp(&bytes), cmd, "{args:?}");
    }
}

/// Every core write the AOF and replicas get re-encoded parses back to
/// the same command. ZREMRANGEBY{RANK,SCORE,LEX} were written with a
/// length one too long for their name: each one broke every replica's
/// link (protocol error, reconnect loop) and the AOF.
#[test]
fn test_core_writes_round_trip_through_aof_encoding() {
    let writes: &[&[&str]] = &[
        &["SET", "k", "v"],
        &["SET", "k", "v", "PX", "100", "NX"],
        &["APPEND", "k", "v"],
        &["INCRBY", "k", "5"],
        &["INCRBYFLOAT", "k", "1.5"],
        &["SETRANGE", "k", "2", "xy"],
        &["SETBIT", "k", "7", "1"],
        &["DEL", "k"],
        &["EXPIRE", "k", "10"],
        &["PEXPIREAT", "k", "1000"],
        &["PERSIST", "k"],
        &["LPUSH", "l", "a", "b"],
        &["RPUSH", "l", "c"],
        &["LPOP", "l"],
        &["RPOP", "l", "2"],
        &["LSET", "l", "0", "x"],
        &["LTRIM", "l", "0", "1"],
        &["LREM", "l", "0", "x"],
        &["LINSERT", "l", "BEFORE", "a", "z"],
        &["SADD", "s", "a", "b"],
        &["SREM", "s", "a"],
        &["SPOP", "s"],
        &["SMOVE", "s", "t", "b"],
        &["ZADD", "z", "1", "a", "2", "b"],
        &["ZADD", "z", "XX", "CH", "3", "a"],
        &["ZINCRBY", "z", "2", "a"],
        &["ZREM", "z", "a"],
        &["ZREMRANGEBYRANK", "z", "0", "1"],
        &["ZREMRANGEBYSCORE", "z", "-inf", "(3"],
        &["ZREMRANGEBYSCORE", "z", "(1", "+inf"],
        &["ZREMRANGEBYSCORE", "z", "1", "2.5"],
        &["ZREMRANGEBYLEX", "z", "-", "(d"],
        &["ZREMRANGEBYLEX", "z", "[a", "+"],
        &["ZPOPMIN", "z"],
        &["ZPOPMAX", "z", "2"],
        &["HSET", "h", "f", "v"],
        &["HDEL", "h", "f"],
        &["HINCRBY", "h", "f", "1"],
        &["HINCRBYFLOAT", "h", "f", "0.5"],
        &["HSETNX", "h", "g", "v"],
        &["XADD", "x", "*", "f", "v"],
        &["XTRIM", "x", "MAXLEN", "10"],
        &["XDEL", "x", "1-1"],
        &["PFADD", "p", "a", "b"],
        &["RENAME", "k", "k2"],
        &["COPY", "k", "k3"],
    ];
    for args in writes {
        let cmd = parse_resp(&resp_argv(args));
        assert!(cmd.is_write_command(), "{args:?} should be a write");
        let Some(bytes) = command_to_resp(&cmd) else {
            continue; // propagated as the client sent it
        };
        // Canonical forms differ (a TTL becomes PXAT, an applied NX is
        // dropped): what matters is one complete, valid command of the
        // same kind, with nothing left over.
        let mut buf = bytes::BytesMut::from(&bytes[..]);
        let parsed = match crate::resp::parse_command(&mut buf) {
            Ok(Some(c)) => c,
            other => panic!("{args:?}: {:?}: {other:?}", String::from_utf8_lossy(&bytes)),
        };
        assert!(
            buf.is_empty(),
            "{args:?}: bytes left over: {:?}",
            String::from_utf8_lossy(&buf)
        );
        assert_eq!(
            std::mem::discriminant(&parsed),
            std::mem::discriminant(&cmd),
            "{args:?}: {:?}",
            String::from_utf8_lossy(&bytes)
        );
    }
}

/// No hand-written `$<len>\r\nNAME\r\n` in this file has a length that
/// doesn't match the name (how the ZREMRANGEBY* bug happened).
#[test]
fn test_literal_bulk_lengths_in_aof_encoder_match() {
    let src = include_str!("encode.rs");
    let mut rest = src;
    let mut checked = 0;
    while let Some(i) = rest.find("$") {
        rest = &rest[i + 1..];
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        let Some(after) = rest[digits.len()..].strip_prefix("\\r\\n") else {
            continue;
        };
        let Ok(n) = digits.parse::<usize>() else {
            continue;
        };
        let word: String = after
            .chars()
            .take_while(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == '.')
            .collect();
        if word.is_empty() || !after[word.len()..].starts_with("\\r\\n") {
            continue;
        }
        assert_eq!(n, word.len(), "${n} before {word}");
        checked += 1;
    }
    assert!(checked > 50, "only {checked} literals found");
}

#[test]
fn test_probabilistic_writes_round_trip_through_aof_encoding() {
    let writes: &[&[&str]] = &[
        &["BF.RESERVE", "b", "0.001", "500"],
        &["BF.RESERVE", "b", "0.1", "1"],
        &["BF.ADD", "b", "x"],
        &["BF.MADD", "b", "x", "y", "z"],
        &["CF.RESERVE", "c", "64"],
        &["CF.ADD", "c", "x"],
        &["CF.ADDNX", "c", "x"],
        &["CF.DEL", "c", "x"],
        &["CMS.INITBYDIM", "m", "100", "4"],
        &["CMS.INITBYPROB", "m", "0.001", "0.995"],
        &["CMS.INCRBY", "m", "x", "3"],
        &["CMS.INCRBY", "m", "x", "3", "y", "18446744073709551615"],
        &["TOPK.RESERVE", "t", "10"],
        &["TOPK.ADD", "t", "x"],
        &["TOPK.ADD", "t", "x", "y", "x"],
        &["BF.RESTORE", "b", "\x00\r\n\x01"],
        &["CF.RESTORE", "c", ""],
        &["CMS.RESTORE", "m", "p"],
        &["TOPK.RESTORE", "t", "p"],
    ];
    for args in writes {
        let cmd = parse_resp(&resp_argv(args));
        assert!(cmd.is_write_command(), "{args:?} should be a write");
        let bytes = command_to_resp(&cmd).unwrap_or_else(|| panic!("{args:?} not encoded"));
        assert_eq!(parse_resp(&bytes), cmd, "{args:?}");
    }
}

/// Replaying the logged BF/CF/CMS/TOPK writes, or a rewrite of the
/// result, rebuilds exactly the same structures.
/// Nothing expires mid-replay (Redis loading rules): a key whose
/// PEXPIREAT is in the past by replay time but that later writes still
/// found live replays like the original run.
#[test]
fn test_replay_does_not_expire_keys_mid_load() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-noexp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let past = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        - 60_000)
        .to_string();
    let mut log = Vec::new();
    for args in [
        // Expired by replay time, but PERSISTed before it expired.
        &["SET", "kept", "v"][..],
        &["PEXPIREAT", "kept", &past],
        &["PERSIST", "kept"],
        // As a rewritten AOF stores a TTL: SET ... PXAT <past>, then
        // PERSISTed before it expired.
        &["SET", "rewritten", "v", "PXAT", &past],
        &["PERSIST", "rewritten"],
        // Expired by replay time after an APPEND: gone afterwards, not
        // recreated as "tail" without a TTL.
        &["SET", "gone", "v"],
        &["PEXPIREAT", "gone", &past],
        &["APPEND", "gone", "tail"],
    ] {
        log.extend_from_slice(&resp_argv(args));
    }
    // Kept, but with a deadline that has really passed: not one rounded
    // to the nearest stored millisecond, which can sit in the future.
    for i in 0..200 {
        let key = format!("late{i}");
        log.extend_from_slice(&resp_argv(&["SET", &key, "v", "PXAT", &past]));
    }
    let path = dir.join("log.aof");
    std::fs::write(&path, &log).unwrap();
    let mut db = ShardDb::new(6379);
    replay_aof(&path, &mut db).unwrap();
    let after = std::time::Instant::now();
    let not_passed = db
        .table
        .entries()
        .filter(|e| e.key.starts_with(b"late") && e.expire_at().is_none_or(|t| t > after))
        .count();
    assert_eq!(not_passed, 0, "replayed past PXAT must stay passed");
    assert!(!crate::connection::REPLAYING_WRITES.get());
    let mut out = Vec::new();
    let mut run = |db: &mut ShardDb, args: &[&str]| {
        out.clear();
        let cmd = parse_resp(&resp_argv(args));
        crate::connection::execute_local_command(&cmd, db, &mut out, None);
        String::from_utf8_lossy(&out).into_owned()
    };
    assert_eq!(run(&mut db, &["GET", "kept"]), "$1\r\nv\r\n");
    assert_eq!(run(&mut db, &["TTL", "kept"]), ":-1\r\n");
    assert_eq!(run(&mut db, &["GET", "rewritten"]), "$1\r\nv\r\n");
    assert_eq!(run(&mut db, &["TTL", "rewritten"]), ":-1\r\n");
    assert_eq!(run(&mut db, &["GET", "gone"]), "$-1\r\n");
    let _ = std::fs::remove_dir_all(&dir);
}

/// `append_command` logs exactly what `command_to_resp` encodes (plain
/// SETs are encoded in place, everything else through it), behind a
/// SELECT when the DB changes, and appends nothing for commands with no
/// encoding.
#[test]
fn test_append_command_matches_command_to_resp() {
    let mut w = AofWriter::new_in_memory();
    let mut expected = Vec::new();
    let big = "v".repeat(10_000);
    for (db, line) in [
        (0, "SET k v".to_string()),
        (0, "SET k v NX".to_string()),
        (0, format!("SET big {big}")),
        (0, "SET k v KEEPTTL".to_string()),
        (3, "SET k3 v".to_string()),
        (3, "INCR n".to_string()),
        (3, "HSET h f v".to_string()),
        (0, "GET k".to_string()),
        (0, "SET back v".to_string()),
    ] {
        crate::connection::CURRENT_DB.set(db);
        let cmd = parse_line(&line);
        let before = w.buffer().len();
        let start = w.append_command(&cmd);
        match command_to_resp(&cmd) {
            Some(bytes) => {
                let start = start.unwrap_or_else(|| panic!("{line}: not appended"));
                assert_eq!(&w.buffer()[start..], &bytes[..], "{line}");
                if start != before {
                    expected.extend_from_slice(&w.buffer()[before..start]);
                }
                expected.extend_from_slice(&bytes);
            }
            None => {
                assert_eq!(start, None, "{line}");
                assert_eq!(w.buffer().len(), before, "{line}: appended bytes");
            }
        }
    }
    crate::connection::CURRENT_DB.set(0);
    assert_eq!(w.buffer(), &expected[..]);
    // The shared plain-SET encoding itself, byte for byte.
    assert_eq!(
        command_to_resp(&parse_line("SET k v")).unwrap(),
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"
    );
    let mut long = b"*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$10000\r\n".to_vec();
    long.extend_from_slice(big.as_bytes());
    long.extend_from_slice(b"\r\n");
    assert_eq!(
        command_to_resp(&parse_line(&format!("SET big {big}"))).unwrap(),
        long
    );
    let log = String::from_utf8_lossy(w.buffer());
    assert_eq!(log.matches("SELECT").count(), 2, "{log:.300}");
}

/// `encode_command` appends after what `buf` holds, exactly the bytes
/// `command_to_resp` returns, and leaves `buf` untouched for a command
/// without an encoding.
#[test]
fn test_encode_command_appends_in_place() {
    let mut buf = b"prefix".to_vec();
    for line in [
        "HSET hash field value field2 value2",
        "INCR counter",
        "DECRBY counter 1234567",
        "LPUSH list alpha beta",
        "SADD set member",
        "ZADD zset NX 1.5 alpha",
        "DEL key1 key22",
        "XADD stream 1-1 field value",
    ] {
        let cmd = parse_line(line);
        let before = buf.len();
        assert!(encode_command(&cmd, &mut buf), "{line}");
        assert_eq!(
            &buf[before..],
            &command_to_resp(&cmd).unwrap()[..],
            "{line}"
        );
        assert_eq!(parse_resp(&buf[before..]), parse_line(line), "{line}");
    }
    let len = buf.len();
    assert!(!encode_command(&parse_line("GET key"), &mut buf));
    assert_eq!(buf.len(), len);
    assert!(buf.starts_with(b"prefix*6\r\n$4\r\nHSET\r\n"));
}

/// A key expiring on access is logged as DEL before the command that
/// found it expired, so replaying the AOF (where nothing expires)
/// rebuilds what the master had.
#[test]
fn test_lazy_expiry_logs_del_before_the_command() {
    let aof = std::rc::Rc::new(std::cell::RefCell::new(AofWriter::new_in_memory()));
    crate::replication::set_shard_log_context(6379, 0, Some(aof.clone()));
    let mut db = ShardDb::new(6379);
    let mut out = Vec::new();
    let mut run = |db: &mut ShardDb, args: &[&str]| {
        out.clear();
        let cmd = parse_resp(&resp_argv(args));
        crate::connection::execute_local_command(&cmd, db, &mut out, Some(&*aof));
        String::from_utf8_lossy(&out).into_owned()
    };
    run(&mut db, &["SET", "k", "v", "PX", "1"]);
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert_eq!(run(&mut db, &["APPEND", "k", "tail"]), ":4\r\n");
    crate::replication::set_shard_log_context(6379, 0, None);
    let log = String::from_utf8_lossy(aof.borrow().buffer()).into_owned();
    let del = log.find("DEL\r\n$1\r\nk").expect("expiry not logged");
    let append = log.find("APPEND").expect("append not logged");
    assert!(del < append, "DEL must precede the APPEND: {log:?}");
    // Replaying it gives the master's value, not "v" + "tail".
    let dir = std::env::temp_dir().join(format!("rudis-aof-expdel-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("log.aof"), aof.borrow().buffer()).unwrap();
    let mut replayed = ShardDb::new(6379);
    replay_aof(&dir.join("log.aof"), &mut replayed).unwrap();
    assert_eq!(run(&mut replayed, &["GET", "k"]), "$4\r\ntail\r\n");
    let _ = std::fs::remove_dir_all(&dir);
}

/// An expired hash field (HEXPIRE) is logged as HDEL when it is
/// dropped, before the command that dropped it, and a replay (where
/// nothing expires) gives the master's hash.
#[test]
fn test_hash_field_expiry_logs_hdel() {
    let aof = std::rc::Rc::new(std::cell::RefCell::new(AofWriter::new_in_memory()));
    crate::replication::set_shard_log_context(6379, 0, Some(aof.clone()));
    let mut db = ShardDb::new(6379);
    let mut out = Vec::new();
    let mut run = |db: &mut ShardDb, args: &[&str]| {
        out.clear();
        let cmd = parse_resp(&resp_argv(args));
        crate::connection::execute_local_command(&cmd, db, &mut out, Some(&*aof));
        String::from_utf8_lossy(&out).into_owned()
    };
    run(&mut db, &["HSET", "h", "f", "v", "g", "w"]);
    run(&mut db, &["HPEXPIRE", "h", "1", "FIELDS", "1", "f"]);
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert_eq!(run(&mut db, &["HLEN", "h"]), ":1\r\n");
    crate::replication::set_shard_log_context(6379, 0, None);
    let log = String::from_utf8_lossy(aof.borrow().buffer()).into_owned();
    assert!(log.contains("HDEL\r\n$1\r\nh\r\n$1\r\nf"), "{log:?}");
    let dir = std::env::temp_dir().join(format!("rudis-aof-hdel-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("log.aof"), aof.borrow().buffer()).unwrap();
    let mut replayed = ShardDb::new(6379);
    replay_aof(&dir.join("log.aof"), &mut replayed).unwrap();
    assert_eq!(
        run(&mut replayed, &["HGETALL", "h"]),
        "*2\r\n$1\r\ng\r\n$1\r\nw\r\n"
    );
    // A field deadline already past at replay time but HPERSISTed later
    // in the log is kept: nothing expires while replaying.
    let past = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        - 60_000)
        .to_string();
    let mut log = Vec::new();
    for args in [
        &["HSET", "p", "f", "v"][..],
        &["HPEXPIREAT", "p", &past, "FIELDS", "1", "f"],
        &["HPERSIST", "p", "FIELDS", "1", "f"],
    ] {
        log.extend_from_slice(&resp_argv(args));
    }
    std::fs::write(dir.join("log2.aof"), &log).unwrap();
    let mut replayed = ShardDb::new(6379);
    replay_aof(&dir.join("log2.aof"), &mut replayed).unwrap();
    assert_eq!(run(&mut replayed, &["HGET", "p", "f"]), "$1\r\nv\r\n");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_probabilistic_state_survives_aof_replay_and_rewrite() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-prob-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut db = ShardDb::new(6379);
    let aof = std::cell::RefCell::new(AofWriter::new_in_memory());
    let mut out = Vec::new();
    let mut run = |db: &mut ShardDb, args: &[&str]| {
        out.clear();
        let cmd = parse_resp(&resp_argv(args));
        crate::connection::execute_local_command(&cmd, db, &mut out, Some(&aof));
        String::from_utf8_lossy(&out).into_owned()
    };
    let scripted: &[&[&str]] = &[
        &["BF.RESERVE", "bf", "0.001", "50"],
        &["BF.ADD", "bf", "a"],
        &["BF.MADD", "bf", "b", "c", "a"],
        &["BF.ADD", "bf2", "x"],
        &["CF.RESERVE", "cf", "4"],
        &["CF.ADDNX", "cf", "i0"],
        &["CF.DEL", "cf", "i0"],
        &["CMS.INITBYDIM", "cms", "50", "3"],
        &["CMS.INCRBY", "cms", "a", "5", "b", "7"],
        &["CMS.INITBYPROB", "cms2", "0.01", "0.99"],
        &["CMS.INCRBY", "cms2", "a", "1"],
        &["CMS.INCRBY", "cms3", "x", "2"],
        &["TOPK.RESERVE", "tk", "2"],
        &["TOPK.ADD", "tk", "a", "b", "c", "d", "a"],
        &["TOPK.ADD", "tk2", "z"],
    ];
    for args in scripted {
        let reply = run(&mut db, args);
        assert!(!reply.starts_with('-'), "{args:?}: {reply}");
    }
    // Overfill the cuckoo filter: failed inserts still move
    // fingerprints, so they must be logged too.
    let mut failed = 0;
    for i in 0..64 {
        let item = format!("i{i}");
        failed += run(&mut db, &["CF.ADD", "cf", &item]).starts_with('-') as usize;
    }
    assert!(failed > 0, "the filter never filled up");

    let log = dir.join("log.aof");
    std::fs::write(&log, aof.borrow().buffer()).unwrap();
    let mut replayed = ShardDb::new(6379);
    replay_aof(&log, &mut replayed).unwrap();
    assert_eq!(replayed.probabilistic_store, db.probabilistic_store);

    let n = rewrite_shard_aof(&mut db, &dir, 0).unwrap().0;
    assert_eq!(n, 8, "one *.RESTORE per structure");
    let mut rewritten = ShardDb::new(6379);
    let applied = replay_aof(&dir.join("appendonly-0.aof"), &mut rewritten).unwrap();
    assert_eq!(applied, 8);
    assert_eq!(rewritten.probabilistic_store, db.probabilistic_store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_crdt_writes_round_trip_through_aof_encoding() {
    let mut remote = crate::crdt::CrdtStore::new(9);
    remote.set(
        Bytes::from_static(b"k"),
        Bytes::from_static(b"\x00\r\n\xff"),
    );
    let payload = remote.export_sync_payload();
    let writes: &[&[&[u8]]] = &[
        &[b"CRDT.MERGE", &payload],
        &[b"CRDT.MERGE", b""],
        &[b"CRDT.GC"],
        &[b"CRDT.GC", b"0"],
        &[b"CRDT.GC", b"BEFORE", b"1700000000000"],
    ];
    for args in writes {
        let cmd = parse_resp(&resp_argv(args));
        assert!(cmd.is_write_command(), "{cmd:?} should be a write");
        let bytes = command_to_resp(&cmd).unwrap_or_else(|| panic!("{cmd:?} not encoded"));
        assert_eq!(parse_resp(&bytes), cmd);
    }
    // These are logged as the CRDT.MERGE of their effect instead.
    for args in [
        &["CRDT.SET", "k", "v"][..],
        &["CRDT.DEL", "k"],
        &["CRDT.INCRBY", "k", "1"],
        &["CRDT.SADD", "k", "m"],
        &["CRDT.SREM", "k", "m"],
    ] {
        assert_eq!(command_to_resp(&parse_resp(&resp_argv(args))), None);
    }
}

/// Replaying the logged CRDT writes, or a rewrite of the result, rebuilds
/// exactly the same CRDT state, deletions and removals included.
#[test]
fn test_crdt_state_survives_aof_replay_and_rewrite() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-crdt-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut db = ShardDb::new(6379);
    let aof = std::cell::RefCell::new(AofWriter::new_in_memory());
    let mut out = Vec::new();
    let mut run = |db: &mut ShardDb, args: &[&[u8]]| {
        out.clear();
        let cmd = parse_resp(&resp_argv(args));
        crate::connection::execute_local_command(&cmd, db, &mut out, Some(&aof));
        String::from_utf8_lossy(&out).into_owned()
    };
    // State from another region, merged in below.
    let mut remote = crate::crdt::CrdtStore::new(9);
    remote.set(Bytes::from_static(b"m:reg"), Bytes::from_static(b"remote"));
    remote
        .counter_incr(Bytes::from_static(b"ctr"), 100)
        .unwrap();
    remote.set_add(Bytes::from_static(b"set"), Bytes::from_static(b"r1"));
    let remote_payload = remote.export_sync_payload();

    let scripted: &[(&[&[u8]], &str)] = &[
        (&[b"CRDT.SET", b"reg", b"v1"], "+OK"),
        (&[b"CRDT.SET", b"reg", b"v2"], "+OK"),
        (&[b"CRDT.SET", b"gone", b"x"], "+OK"),
        (&[b"CRDT.DEL", b"gone"], ":1"),
        (&[b"CRDT.DEL", b"never"], ":0"),
        (&[b"CRDT.INCRBY", b"ctr", b"10"], ":10"),
        (&[b"CRDT.INCRBY", b"ctr", b"-3"], ":7"),
        (&[b"CRDT.SADD", b"set", b"a"], ":1"),
        (&[b"CRDT.SADD", b"set", b"b"], ":1"),
        (&[b"CRDT.SADD", b"set", b"a"], ":0"),
        (&[b"CRDT.SREM", b"set", b"a"], ":1"),
        (&[b"CRDT.SREM", b"set", b"zz"], ":0"),
        (&[b"CRDT.SADD", b"set2", b"x"], ":1"),
        (&[b"CRDT.SREM", b"set2", b"x"], ":1"),
        (&[b"CRDT.MERGE", &remote_payload], ":3"),
        (&[b"CRDT.MERGE", b"\x07bad"], "-ERR"),
    ];
    for (args, want) in scripted {
        let reply = run(&mut db, args);
        assert!(reply.starts_with(want), "{args:?}: {reply}");
    }
    // An add of 'b' as it is now, merged again after 'b' is removed and
    // its tombstone collected, resurrects it; replay must agree.
    let stale_b = db
        .crdt_store
        .set_member_payload(b"set", &Bytes::from_static(b"b"));
    assert!(run(&mut db, &[b"CRDT.SREM", b"set", b"b"]).starts_with(":1"));
    std::thread::sleep(std::time::Duration::from_millis(5));
    let gc = run(&mut db, &[b"CRDT.GC", b"0"]);
    assert!(gc.contains("registers_pruned\r\n:1\r\n"), "{gc}");
    assert!(run(&mut db, &[b"CRDT.MERGE", &stale_b]).starts_with(":1"));

    let observe = |db: &ShardDb| {
        let mut members: Vec<Vec<Bytes>> = ["set", "set2"]
            .iter()
            .map(|k| db.crdt_smembers(&Bytes::from(*k)))
            .collect();
        members.iter_mut().for_each(|m| m.sort());
        (
            ["reg", "gone", "never", "m:reg"].map(|k| db.crdt_get(&Bytes::from(k))),
            db.crdt_counter_get(&Bytes::from_static(b"ctr")),
            members,
        )
    };
    let want = observe(&db);
    assert_eq!(want.0[0], Some(Bytes::from_static(b"v2")));
    assert_eq!(want.0[1], None);
    assert_eq!(want.0[3], Some(Bytes::from_static(b"remote")));
    assert_eq!(want.1, 107);
    assert_eq!(
        want.2,
        vec![
            vec![Bytes::from_static(b"b"), Bytes::from_static(b"r1")],
            vec![]
        ]
    );
    let same_state = |a: &ShardDb, b: &ShardDb| {
        assert_eq!(a.crdt_store.registers, b.crdt_store.registers);
        assert_eq!(a.crdt_store.counters, b.crdt_store.counters);
        assert_eq!(a.crdt_store.sets, b.crdt_store.sets);
        assert_eq!(observe(a), observe(b));
    };

    let log = dir.join("log.aof");
    std::fs::write(&log, aof.borrow().buffer()).unwrap();
    let mut replayed = ShardDb::new(6380);
    replay_aof(&log, &mut replayed).unwrap();
    same_state(&replayed, &db);

    // Both rewrite forms: the RDB image of a live rewrite, and the
    // canonical commands of a reshard (one CRDT.MERGE per register,
    // counter and set).
    rewrite_shard_aof(&mut db, &dir, 0).unwrap();
    let mut rewritten = ShardDb::new(6380);
    replay_aof(&dir.join("appendonly-0.aof"), &mut rewritten).unwrap();
    same_state(&rewritten, &db);
    let entries =
        db.crdt_store.registers.len() + db.crdt_store.counters.len() + db.crdt_store.sets.len();
    let n = rewrite_shard_aof_canonical(&mut db, &dir, 0).unwrap();
    assert_eq!(n, entries, "one CRDT.MERGE per register, counter and set");
    let mut rewritten = ShardDb::new(6380);
    let applied = replay_aof(&dir.join("appendonly-0.aof"), &mut rewritten).unwrap();
    assert_eq!(applied, entries);
    same_state(&rewritten, &db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A rewritten AOF is an RDB image (preamble) of the shard, and keeps
/// the function libraries, which the old command form dropped: after a
/// rewrite and a restart, FCALL failed with "Function not found".
#[test]
fn test_rewritten_aof_is_an_rdb_image_keeping_functions() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-img-fn-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let lib = "aofimgfnlib";
    let code = format!(
        "#!lua name={lib}\nredis.register_function('aofimgfn', function(keys, args) return 7 end)"
    );
    crate::scripting::load_function(&code, true).unwrap();
    let mut db = ShardDb::new(6381);
    db.set(Bytes::from("k"), Bytes::from("v"), None);
    db.rpush(Bytes::from("l"), vec![Bytes::from("a"), Bytes::from("b")])
        .unwrap();
    assert_eq!(rewrite_shard_aof(&mut db, &dir, 0).unwrap().0, 2);
    let file = std::fs::read(dir.join("appendonly-0.aof")).unwrap();
    assert!(file.starts_with(b"REDIS"), "an RDB preamble");
    assert!(crate::scripting::delete_function(lib));
    let mut restored = ShardDb::new(6381);
    replay_aof(&dir.join("appendonly-0.aof"), &mut restored).unwrap();
    assert!(
        crate::scripting::list_functions()
            .iter()
            .any(|l| l.name == lib),
        "function library restored"
    );
    assert_eq!(restored.get(b"k"), Some(Bytes::from("v")));
    assert_eq!(restored.llen(b"l").unwrap(), 2);
    crate::scripting::delete_function(lib);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Nothing expires while an AOF's RDB preamble loads (as in Redis): a
/// key or hash field whose deadline passed is kept, with that deadline,
/// so a later PERSIST / HPERSIST in the AOF still finds it.
#[test]
fn test_rdb_preamble_keeps_passed_deadlines_for_later_commands() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-img-ttl-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut db = ShardDb::new(6384);
    let mut out = Vec::new();
    for line in [
        "SET k v PX 150",
        "SET gone v PX 150",
        "HSET h f v g w",
        "HPEXPIRE h 150 FIELDS 2 f g",
    ] {
        crate::connection::execute_local_command(&parse_line(line), &mut db, &mut out, None);
    }
    rewrite_shard_aof(&mut db, &dir, 0).unwrap();
    let path = dir.join("appendonly-0.aof");
    let mut file = std::fs::read(&path).unwrap();
    file.extend_from_slice(&resp_argv(&["PERSIST", "k"]));
    file.extend_from_slice(&resp_argv(&["HPERSIST", "h", "FIELDS", "1", "f"]));
    std::fs::write(&path, &file).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(300));
    let mut restored = ShardDb::new(6384);
    replay_aof(&path, &mut restored).unwrap();
    let mut run = |line: &str| {
        out.clear();
        crate::connection::execute_local_command(&parse_line(line), &mut restored, &mut out, None);
        String::from_utf8_lossy(&out).into_owned()
    };
    assert_eq!(run("GET k"), "$1\r\nv\r\n");
    assert_eq!(run("TTL k"), ":-1\r\n");
    assert_eq!(run("GET gone"), "$-1\r\n");
    assert_eq!(run("HGETALL h"), "*2\r\n$1\r\nf\r\n$1\r\nv\r\n");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A slow switch is reported with each step's time; a fast one is not.
#[test]
fn test_switch_timer_reports_only_slow_switches() {
    let mut t = SwitchTimer::start();
    t.lap("fast");
    assert_eq!(t.summary(), None);
    std::thread::sleep(SLOW_SWITCH);
    t.lap("slow step");
    let msg = t
        .summary()
        .expect("a switch over the threshold is reported");
    assert!(
        msg.starts_with("AOF rewrite switch blocked the shard for "),
        "{msg}"
    );
    assert!(
        msg.contains("(fast 0.") && msg.contains(", slow step "),
        "{msg}"
    );
}

/// An unlinked file is truncated before it is closed (so its last
/// close frees nothing); a file a path still names is left whole.
#[test]
fn test_release_unlinked_truncates_only_unlinked_files() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-release-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (gone, kept) = (dir.join("gone"), dir.join("kept"));
    std::fs::write(&gone, vec![b'x'; 1 << 20]).unwrap();
    std::fs::write(&kept, vec![b'y'; 1 << 20]).unwrap();
    let watch_gone = std::fs::File::open(&gone).unwrap();
    let rw = |p: &Path| std::fs::OpenOptions::new().write(true).open(p).unwrap();
    let (h_gone, h_kept) = (rw(&gone), rw(&kept));
    std::fs::remove_file(&gone).unwrap();
    release_unlinked(h_gone);
    release_unlinked(h_kept);
    assert_eq!(watch_gone.metadata().unwrap().len(), 0);
    assert_eq!(std::fs::metadata(&kept).unwrap().len(), 1 << 20);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A rewrite's swap hands the replaced file to the `aof-close` thread,
/// which empties it, while the writer moves on to the new file.
#[monoio::test(timer_enabled = true)]
async fn test_swap_after_rewrite_releases_the_replaced_file() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-retire-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("appendonly-0.aof");
    let mut w = AofWriter::open(path.clone()).await.unwrap();
    w.append(&vec![b'z'; 1 << 20]);
    w.flush().await.unwrap();
    let old = std::fs::File::open(&path).unwrap();
    assert_eq!(old.metadata().unwrap().len(), 1 << 20);
    // A rewrite renames its new file over the old one.
    let tmp = dir.join("new.tmp");
    std::fs::write(&tmp, b"*1\r\n$4\r\nPING\r\n").unwrap();
    std::fs::rename(&tmp, &path).unwrap();
    assert_eq!(w.swap_after_rewrite().unwrap(), 14);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while old.metadata().unwrap().len() != 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "old AOF never released"
        );
        monoio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 14);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A live rewrite runs between writes (here: random INCR, LPUSH,
/// APPEND, RENAME, DEL, MOVE... in two DBs, many while its image is
/// being built), yet the new AOF replays to exactly the live dataset:
/// the image holds each key as of the start, and the tail everything
/// after. Without the before-write hook, a key changed before the walk
/// reached it was in the image with the change and in the tail again.
#[monoio::test(timer_enabled = true)]
async fn test_live_rewrite_replays_to_the_live_dataset() {
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    let dir = std::env::temp_dir().join(format!("rudis-aof-live-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Rc::new(RefCell::new(ShardDb::new(6383)));
    let aof = Rc::new(RefCell::new(
        AofWriter::open(dir.join("appendonly-0.aof")).await.unwrap(),
    ));
    let mut out = Vec::new();
    let mut run = |dbi: usize, line: String| {
        crate::connection::CURRENT_DB.set(dbi);
        out.clear();
        let cmd = parse_line(&line);
        crate::connection::execute_local_command(&cmd, &mut db.borrow_mut(), &mut out, Some(&aof));
    };
    for i in 0..20_000 {
        run(0, format!("SET s{i} v{i}"));
        run(0, format!("INCR c{}", i % 3000));
        run(0, format!("RPUSH l{} x{i}", i % 700));
        // DB 1 large enough to be walked a segment at a time.
        run(1, format!("INCR d{}", i % 5000));
        if i % 20 == 0 {
            run(1, format!("HSET h{} f v g w", i % 300));
            run(1, format!("HPEXPIRE h{} 3600000 FIELDS 1 g", i % 300));
            run(0, format!("JSON.SET j{} $ '{{\"n\":{i}}}'", i % 400));
        }
    }
    run(0, "CMS.INITBYDIM cms 100 4".to_string());
    run(0, "CF.RESERVE cf 10000".to_string());
    AofWriter::write_through(&aof).await.unwrap();
    let fallbacks = LIVE_REWRITE_FALLBACKS.load(Ordering::Relaxed);
    // A short pause between image steps, so plenty of writes land while
    // the image is built however fast this build walks it (a release
    // build finished the walk within ~40 writes).
    struct SaveDelay;
    impl Drop for SaveDelay {
        fn drop(&mut self) {
            crate::connection::RDB_KEY_SAVE_DELAY.store(0, Ordering::Relaxed);
        }
    }
    crate::connection::RDB_KEY_SAVE_DELAY.store(200, Ordering::Relaxed);
    let _save_delay = SaveDelay;
    let done = Rc::new(Cell::new(false));
    let task = {
        let (db, aof, dir, done) = (db.clone(), aof.clone(), dir.clone(), done.clone());
        monoio::spawn(async move {
            let res = rewrite_shard_aof_live(&db, &dir, 0, Some(&aof), false).await;
            done.set(true);
            res
        })
    };
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = |m: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % m
    };
    let mut during_image = 0;
    while !done.get() {
        for _ in 0..40 {
            if crate::shard::aof_image_active() {
                during_image += 1;
            }
            let (a, b) = (next(20_000), next(20_000));
            match next(14) {
                0 => run(0, format!("INCR c{}", next(3000))),
                1 => run(0, format!("LPUSH l{} y{a}", next(700))),
                2 => run(0, format!("APPEND s{a} z")),
                3 => run(0, format!("RENAME s{a} s{b}")),
                4 => run(0, format!("DEL s{a}")),
                5 => run(0, format!("SET n{a} {b}")),
                6 => run(0, format!("MOVE c{} 1", next(3000))),
                7 => run(1, format!("INCR d{}", next(5000))),
                8 => run(1, format!("HINCRBY h{} f2 1", next(300))),
                9 => run(0, format!("JSON.NUMINCRBY j{} $.n 1", next(400))),
                10 => run(0, format!("CMS.INCRBY cms i{} 1", next(50))),
                11 => run(0, format!("CF.ADD cf i{}", next(50))),
                12 => run(1, format!("RENAME d{} d{}", next(5000), next(5000))),
                _ => run(0, format!("LPOP l{}", next(700))),
            }
        }
        crate::mailbox::yield_now().await;
    }
    task.await.unwrap();
    assert!(
        during_image > 100,
        "writes while the image was built: {during_image}"
    );
    assert_eq!(
        LIVE_REWRITE_FALLBACKS.load(Ordering::Relaxed),
        fallbacks,
        "no blocking fallback"
    );
    // Writes after the switch go to the new file.
    run(0, "INCR after".to_string());
    run(1, "SET after1 x".to_string());
    AofWriter::write_through(&aof).await.unwrap();
    crate::connection::CURRENT_DB.set(0);
    let file = std::fs::read(dir.join("appendonly-0.aof")).unwrap();
    assert!(file.starts_with(b"REDIS"));
    let mut replayed = ShardDb::new(6383);
    replay_aof(&dir.join("appendonly-0.aof"), &mut replayed).unwrap();
    assert_eq!(
        crate::digest::shard_digest(&replayed),
        crate::digest::shard_digest(&db.borrow()),
        "the rewritten AOF replays to the live dataset"
    );
    // The extended structures and DB 1's hash field deadlines too.
    let live = db.borrow();
    let items = live.ext_item_keys();
    assert!(
        items.iter().any(|(k, _)| *k == crate::shard::ExtKind::Cms)
            && items
                .iter()
                .any(|(k, _)| *k == crate::shard::ExtKind::Cuckoo),
        "{items:?}"
    );
    for (kind, key) in items {
        let (mut a, mut b) = (Vec::new(), Vec::new());
        live.save_ext_item(kind, &key, &mut a);
        replayed.save_ext_item(kind, &key, &mut b);
        assert!(a == b, "{kind:?} {key:?} differs after replay");
    }
    let fields = |d: &ShardDb| {
        let mut v: Vec<(Bytes, Bytes)> = d
            .table_for_db(1)
            .unwrap()
            .hash_field_expires
            .iter()
            .flat_map(|(k, m)| m.keys().map(move |f| (k.clone(), f.clone())))
            .collect();
        v.sort();
        v
    };
    assert_eq!(fields(&replayed), fields(&live));
    assert!(!fields(&live).is_empty());
    drop(live);
    let _ = std::fs::remove_dir_all(&dir);
}

/// What the switch to a live-rewritten AOF records as durable: under
/// `appendfsync always` everything at once; otherwise what the
/// off-thread presync covered, the next fsync the rest. An fsync of the
/// old file finishing after the switch must not count for the new one.
#[monoio::test(timer_enabled = true)]
async fn test_live_rewrite_switch_records_what_is_durable() {
    use std::cell::RefCell;
    use std::rc::Rc;
    for always in [false, true] {
        let dir = std::env::temp_dir().join(format!(
            "rudis-aof-switch-durable-{}-{always}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Rc::new(RefCell::new(ShardDb::new(6384)));
        let aof = Rc::new(RefCell::new(
            AofWriter::open(dir.join("appendonly-0.aof")).await.unwrap(),
        ));
        let mut out = Vec::new();
        let mut run = |line: String| {
            crate::connection::CURRENT_DB.set(0);
            out.clear();
            crate::connection::execute_local_command(
                &parse_line(&line),
                &mut db.borrow_mut(),
                &mut out,
                Some(&aof),
            );
        };
        for i in 0..5000 {
            run(format!("SET k{i} v{i}"));
        }
        AofWriter::write_through(&aof).await.unwrap();
        let old_file = aof.borrow().get_file().unwrap();
        rewrite_shard_aof_live(&db, &dir, 0, Some(&aof), always)
            .await
            .unwrap();
        {
            let w = aof.borrow();
            assert!(!w.is_current_file(&old_file), "the writer switched files");
            assert!(w.durable <= w.offset);
            if always {
                assert_eq!(w.durable, w.offset, "always: all synced at the switch");
                assert_eq!(w.progress.fsynced.load(Ordering::Acquire), w.appended_total);
            }
        }
        // Writes after the switch, then an fsync: all durable.
        run("SET after x".to_string());
        AofWriter::sync_durable(&aof).await.unwrap();
        let w = aof.borrow();
        assert_eq!(w.durable, w.offset);
        assert_eq!(w.progress.fsynced.load(Ordering::Acquire), w.appended_total);
        drop(w);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Startup removes the temp files of rewrites a crash cut short, and
/// nothing else.
#[test]
fn test_startup_removes_stale_rewrite_temps() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-stale-tmp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("appendonly-0.aof"), SET_A).unwrap();
    std::fs::write(dir.join("appendonly-0.aof.tmp.4242_live1"), b"REDIS0012").unwrap();
    std::fs::write(dir.join("appendonly-1.aof.tmp.4242_3"), b"*1").unwrap();
    std::fs::write(dir.join("dump.rdb.tmp"), b"x").unwrap();
    reshard_aof_dir(&dir, 1, 0).unwrap();
    let mut names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| !n.starts_with(AOF_SHARDS_MANIFEST))
        .collect();
    names.sort();
    assert_eq!(names, ["appendonly-0.aof", "dump.rdb.tmp"]);
    let _ = std::fs::remove_dir_all(&dir);
}

fn parse_line(line: &str) -> Command {
    let mut buf = bytes::BytesMut::from(format!("{line}\r\n").as_str());
    match crate::resp::parse_command(&mut buf) {
        Ok(Some(cmd)) => cmd,
        other => panic!("{line}: {other:?}"),
    }
}

fn parse_resp(bytes: &[u8]) -> Command {
    let mut buf = bytes::BytesMut::from(bytes);
    match crate::resp::parse_command(&mut buf) {
        Ok(Some(cmd)) => cmd,
        other => panic!("{:?}: {other:?}", String::from_utf8_lossy(bytes)),
    }
}

/// A write command without an encoder arm is silently never written to
/// the AOF nor sent to replicas, so the replica diverges.
#[test]
fn test_write_commands_are_logged_and_replicated() {
    // Commands whose encoding re-parses to the very same command.
    let round_trip = [
        "LPUSHX l a b",
        "RPUSHX l a",
        "ZPOPMIN z",
        "ZPOPMAX z 3",
        "ZMPOP 2 a b MAX COUNT 2",
        "SINTERSTORE d a b",
        "SUNIONSTORE d a",
        "SDIFFSTORE d a b c",
        "ZDIFFSTORE d 2 a b",
        "ZUNIONSTORE d 2 a b WEIGHTS 2 0.5 AGGREGATE MAX",
        "ZINTERSTORE d 2 a b AGGREGATE MIN",
        "ZUNIONSTORE d 1 a",
        "GEOADD g NX CH 13.361389 38.115556 Palermo 15.087269 37.502669 Catania",
        "GEOSEARCHSTORE d s FROMLONLAT 15 37 BYRADIUS 200 km ASC COUNT 2 ANY STOREDIST",
        "GEOSEARCHSTORE d s FROMMEMBER m BYBOX 400 300 mi DESC",
        "XSETID s 5-1 ENTRIESADDED 7 MAXDELETEDID 3-0",
        "XSETID s 9-9",
        "XGROUP CREATECONSUMER s g c",
        "XGROUP DELCONSUMER s g c",
        "XGROUP SETID s g 5-0 ENTRIESREAD 3",
        "XADD s NOMKSTREAM MAXLEN = 10 1-1 f v",
        "XADD s DELREF MINID = 5-0 2-0 f v g w",
        "XADD s ACKED MAXLEN ~ 10 LIMIT 5 3-0 f v",
        "XADD s 1-* f v",
        "XTRIM s MAXLEN = 10",
        "XTRIM s MINID ~ 5-0 LIMIT 100 ACKED",
        "XTRIM s MAXLEN = 0 DELREF",
        "XCFGSET s IDMP-DURATION 60 IDMP-MAXSIZE 50",
        "XCFGSET s IDMP-MAXSIZE 5",
        "XDELEX s IDS 2 1-0 2-0",
        "XDELEX s ACKED IDS 1 1-0",
        "XACKDEL s g DELREF IDS 1 1-0",
        "XACKDEL s g IDS 2 1-0 3-5",
        "XCLAIM s g c 0 1-0 TIME 1700000000000 RETRYCOUNT 2 FORCE JUSTID LASTID 4-0",
        "XCLAIM s g c 10 1-0 2-0 IDLE 5",
        "XIDMPRECORD s p i 1-0",
        "XNACK s g FAIL IDS 1 1-0",
    ];
    for line in round_trip {
        let cmd = parse_line(line);
        let bytes = command_to_resp(&cmd).unwrap_or_else(|| panic!("{line} not encoded"));
        assert_eq!(parse_resp(&bytes), cmd, "{line}");
    }
    // DELEX only records a change once the key was deleted.
    let bytes = command_to_resp(&parse_line("DELEX k IFEQ v")).unwrap();
    assert_eq!(bytes, b"*2\r\n$3\r\nDEL\r\n$1\r\nk\r\n");

    // Every write command must encode. GETEX, LMPOP and INCREX are
    // excluded: their handlers log a translated command instead.
    let writes = [
        "APPEND k v",
        "BITFIELD k SET i5 0 1",
        "BITOP AND d a b",
        "COPY a b",
        "DECR k",
        "DEL k",
        "EXPIRE k 10",
        "FLUSHALL",
        "GETDEL k",
        "GETSET k v",
        "HDEL h f",
        "HINCRBYFLOAT h f 1.5",
        "HSET h f v",
        "INCR k",
        "LINSERT l BEFORE a b",
        "LMOVE a b LEFT RIGHT",
        "LPOP l",
        "LPUSH l a",
        "LREM l 1 a",
        "LSET l 0 a",
        "LTRIM l 0 1",
        "MSET a 1 b 2",
        "MSETNX a 1",
        "PERSIST k",
        "PFADD h a",
        "PFMERGE d a b",
        "RENAME a b",
        "RPOPLPUSH a b",
        "SADD s a",
        "SET k v",
        "SETBIT k 0 1",
        "SETRANGE k 0 v",
        "SMOVE a b m",
        "SORT l STORE d",
        "SPOP s",
        "SREM s a",
        "UNLINK k",
        "XACK s g 1-1",
        "XADD s * f v",
        "XDEL s 1-1",
        "XGROUP CREATE s g $ MKSTREAM",
        "XTRIM s MAXLEN 10",
        "ZADD z 1 a",
        "ZINCRBY z 1 a",
        "ZRANGESTORE d z 0 -1",
        "ZREM z a",
        "ZREMRANGEBYRANK z 0 1",
    ];
    for line in writes.iter().chain(round_trip.iter()) {
        let cmd = parse_line(line);
        assert!(cmd.is_write_command(), "{line} should be a write");
        assert!(command_to_resp(&cmd).is_some(), "{line} not encoded");
    }
}

/// FT.CREATE / FT.ALTER / FT.DROPINDEX encode to commands that parse
/// back to the same definition (FT.CREATE in canonical form).
#[test]
fn test_search_index_commands_round_trip_through_aof_encoding() {
    let lines = [
        "FT.CREATE i ON HASH PREFIX 2 a: b: SCHEMA t TEXT WEIGHT 2.5 NOSTEM SORTABLE n NUMERIC SORTABLE g TAG SEPARATOR ; CASESENSITIVE",
        "FT.CREATE i SCHEMA t TEXT",
        "FT.CREATE i ON JSON PREFIX 1 u: SCHEMA $.name AS name TEXT $.tags.* AS tags TAG $.age NUMERIC",
        "FT.CREATE i ON HASH SCHEMA v VECTOR HNSW 10 TYPE FLOAT64 DIM 4 DISTANCE_METRIC IP M 8 EF_RUNTIME 20 EPSILON 0.5",
        "FT.CREATE i ON HASH SCHEMA v AS vec VECTOR FLAT 8 TYPE FLOAT32 DIM 3 DISTANCE_METRIC L2 BLOCK_SIZE 64",
        "FT.ALTER i SCHEMA ADD x NUMERIC y AS z TEXT WEIGHT 3 SORTABLE",
        "FT.ALTER i SCHEMA ADD w TAG SEPARATOR |",
        "FT.ALTER i SCHEMA ADD v VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC COSINE",
        "FT.DROPINDEX i",
        "FT.DROPINDEX i DD",
    ];
    for line in lines {
        let cmd = parse_line(line);
        assert!(cmd.is_write_command(), "{line} should be a write");
        let bytes = command_to_resp(&cmd).unwrap_or_else(|| panic!("{line} not encoded"));
        assert_eq!(parse_resp(&bytes), cmd, "{line}");
    }
}

/// Replaying a shard's AOF, or a rewrite of the result, redefines its
/// search indexes and re-indexes its keys; a logged FT.DROPINDEX stays
/// dropped.
#[test]
fn test_search_indexes_survive_aof_replay_and_rewrite() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-ft-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut db = ShardDb::new(6379);
    let aof = std::cell::RefCell::new(AofWriter::new_in_memory());
    let mut out = Vec::new();
    let mut run = |db: &mut ShardDb, line: &str| {
        out.clear();
        crate::connection::execute_local_command(&parse_line(line), db, &mut out, Some(&aof));
        let reply = String::from_utf8_lossy(&out).into_owned();
        assert!(!reply.starts_with('-'), "{line}: {reply}");
    };
    // A document from before the index (backfilled), one after (hooked),
    // one outside the prefix, and an index that is dropped again.
    run(&mut db, "HSET aofft:1 title hello price 5");
    run(
        &mut db,
        "FT.CREATE idx:aofft ON HASH PREFIX 1 aofft: SCHEMA title TEXT",
    );
    run(&mut db, "HSET aofft:2 title hello price 50");
    run(&mut db, "HSET other:3 title hello");
    run(
        &mut db,
        "FT.ALTER idx:aofft SCHEMA ADD price NUMERIC SORTABLE",
    );
    run(
        &mut db,
        "FT.CREATE idx:aofft_gone ON HASH SCHEMA title TEXT",
    );
    run(&mut db, "FT.DROPINDEX idx:aofft_gone");

    let hits = |db: &ShardDb, query: &str| -> Vec<String> {
        let idx = db.search_indices.get("idx:aofft").expect("index defined");
        let ast = crate::search::parse_query(query);
        let (_, hits) =
            crate::search::execute_search(idx, &ast, &crate::search::SearchOptions::default());
        let mut ids: Vec<String> = hits.into_iter().map(|h| h.doc_id).collect();
        ids.sort();
        ids
    };
    let check = |db: &ShardDb| {
        assert_eq!(hits(db, "hello"), ["aofft:1", "aofft:2"]);
        assert_eq!(hits(db, "@price:[10 100]"), ["aofft:2"]);
        assert!(!db.search_indices.contains_key("idx:aofft_gone"));
        let schema = db.search_indices["idx:aofft"].schema.clone().unwrap();
        assert_eq!(schema.schema_fields.len(), 2);
    };
    check(&db);

    let log = dir.join("log.aof");
    std::fs::write(&log, aof.borrow().buffer()).unwrap();
    let mut replayed = ShardDb::new(6379);
    replay_aof(&log, &mut replayed).unwrap();
    check(&replayed);

    rewrite_shard_aof(&mut db, &dir, 0).unwrap();
    let mut rewritten = ShardDb::new(6379);
    replay_aof(&dir.join("appendonly-0.aof"), &mut rewritten).unwrap();
    check(&rewritten);

    let _ = crate::search::drop_search_index("idx:aofft");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Resharding the AOF gives every new shard file the index definitions.
#[test]
fn test_reshard_aof_dir_copies_search_indexes_to_every_shard() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-ft-reshard-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let create = command_to_resp(&parse_line(
        "FT.CREATE idx:reshardft ON HASH PREFIX 1 rft: SCHEMA title TEXT",
    ))
    .unwrap();
    let mut old = create.clone();
    for i in 0..20 {
        old.extend_from_slice(&resp_argv(&[
            "HSET".to_string(),
            format!("rft:{i}"),
            "title".to_string(),
            "hello".to_string(),
        ]));
    }
    std::fs::write(dir.join("appendonly-0.aof"), &old).unwrap();
    assert_eq!(reshard_aof_dir(&dir, 3, 0).unwrap(), Some(1));
    let mut total = 0;
    for i in 0..3 {
        let mut db = ShardDb::new(6379);
        replay_aof(&dir.join(format!("appendonly-{i}.aof")), &mut db).unwrap();
        let idx = db
            .search_indices
            .get("idx:reshardft")
            .expect("shard has the index");
        total += idx.key_to_id.len();
    }
    assert_eq!(total, 20, "every document indexed on exactly one shard");
    let _ = crate::search::drop_search_index("idx:reshardft");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every write command reaches the AOF and the replicas: either
/// `command_to_resp` encodes it, or it is listed below with the path
/// that logs its change instead. A write command that silently falls
/// into `command_to_resp`'s wildcard arm is never persisted nor
/// replicated (as FT.CREATE once was).
///
/// The write commands come from the command table (the `@write`
/// category, see `acl_categories`), and each needs a sample here, so a
/// newly added write command fails this test until it is encoded or
/// listed. The rudis-only families (BF., FT., JSON., ...) share one
/// table entry each, so their samples list the writing subcommands.
#[test]
fn test_every_write_command_is_propagated() {
    // Not encoded on purpose: the handler logs the effect instead.
    const PROPAGATED_ELSEWHERE: &[(&str, &str)] = &[
        (
            "TRIMSLOTS RANGES 1 0 0",
            "each shard logs TRIMSLOTS for its slots as it trims (asm::run_trim_shard)",
        ),
        (
            "BLPOP l 0",
            "the served pop is logged as LPOP/RPOP (block.rs)",
        ),
        (
            "BRPOP l 0",
            "the served pop is logged as LPOP/RPOP (block.rs)",
        ),
        ("BLMOVE a b LEFT RIGHT 0", "logged as LMOVE"),
        ("BLMOVEM a b LEFT RIGHT 0", "logged as LMOVE/LMOVEM"),
        ("BRPOPLPUSH a b 0", "logged as RPOPLPUSH"),
        ("BLMPOP 0 1 l LEFT", "logged as the LPOP/RPOP of its effect"),
        ("LMPOP 1 l LEFT", "logged as the LPOP/RPOP of its effect"),
        ("BZPOPMAX z 0", "logged as ZPOPMAX"),
        ("BZPOPMIN z 0", "logged as ZPOPMIN"),
        ("BZMPOP 0 1 z MIN", "logged as ZPOPMIN/ZPOPMAX"),
        ("GETEX k PX 100", "logged as EXPIRE/PERSIST"),
        ("INCREX k BYINT 1", "logged as the SET of the result"),
        (
            "GEORADIUS g 15 37 200 km STORE d",
            "logged as DEL + ZADD of the result",
        ),
        (
            "GEORADIUSBYMEMBER g m 100 km STORE d",
            "logged as DEL + ZADD of the result",
        ),
        (
            "MIGRATE 127.0.0.1 1 k 0 1000",
            "logged as the DEL of the moved keys",
        ),
        (
            "XREADGROUP GROUP g c STREAMS s >",
            "logged as XCLAIM / XGROUP SETID",
        ),
        (
            "PFDEBUG TODENSE h",
            "changes the encoding only, not the value",
        ),
        (
            "HIMPORT SET h fs v",
            "the connection resolves the fieldset; logged as DEL + HSET",
        ),
    ];
    // Known gaps, kept failing loudly once fixed: FT.ADD documents live
    // only in the global search registry (not in the keyspace, and not
    // seen by FT.SEARCH on shards with the index), so nothing persists
    // them.
    const NOT_PROPAGATED: &[&str] = &["FT.ADD i d 1 FIELDS t v"];
    // In the command table but not implemented: they reply an error.
    const NOT_IMPLEMENTED: &[(&str, &str)] = &[
        ("delifeq", "DELIFEQ k v"),
        ("cluster|flushslot", "CLUSTER FLUSHSLOT 0"),
    ];
    let samples: &[&str] = &[
        "APPEND k v",
        "BF.ADD b x",
        "BF.MADD b x y",
        "BF.RESERVE b 0.01 100",
        "BF.RESTORE b p",
        "BITFIELD k SET i5 0 1",
        "BITOP AND d a b",
        "CF.ADD c x",
        "CF.ADDNX c x",
        "CF.DEL c x",
        "CF.RESERVE c 64",
        "CF.RESTORE c p",
        "CMS.INCRBY m x 1",
        "CMS.INITBYDIM m 10 2",
        "CMS.INITBYPROB m 0.01 0.99",
        "CMS.RESTORE m p",
        "COPY a b",
        "CRDT.MERGE p",
        "CRDT.GC",
        "DECR k",
        "DECRBY k 2",
        "DEL k",
        "DELEX k IFEQ v",
        "EXPIRE k 10",
        "EXPIREAT k 2000000000",
        "FLUSHALL",
        "FLUSHDB",
        "FT.CREATE i ON HASH SCHEMA t TEXT",
        "FT.ALTER i SCHEMA ADD n NUMERIC",
        "FT.DROPINDEX i",
        "FUNCTION DELETE lib",
        "FUNCTION FLUSH",
        "FUNCTION LOAD code",
        "FUNCTION RESTORE payload",
        "GEOADD g 13.361389 38.115556 Palermo",
        "GEOSEARCHSTORE d s FROMLONLAT 15 37 BYRADIUS 200 km",
        "GETDEL k",
        "GETSET k v",
        "HDEL h f",
        "HEXPIRE h 10 FIELDS 1 f",
        "HEXPIREAT h 2000000000 FIELDS 1 f",
        "HGETDEL h FIELDS 1 f",
        "HGETEX h PX 100 FIELDS 1 f",
        "HINCRBY h f 1",
        "HINCRBYFLOAT h f 1.5",
        "HMSET h f v",
        "HPERSIST h FIELDS 1 f",
        "HPEXPIRE h 100 FIELDS 1 f",
        "HPEXPIREAT h 2000000000000 FIELDS 1 f",
        "HSET h f v",
        "HSETEX h PX 100 FIELDS 1 f v",
        "HSETNX h f v",
        "INCR k",
        "INCRBY k 2",
        "INCRBYFLOAT k 1.5",
        "JSON.SET j $ 1",
        "JSON.DEL j",
        "JSON.FORGET j",
        "JSON.CLEAR j",
        "JSON.NUMINCRBY j $ 1",
        "JSON.NUMMULTBY j $ 2",
        "JSON.STRAPPEND j \"x\"",
        "JSON.ARRAPPEND j $ 1",
        "JSON.ARRPOP j",
        "JSON.TOGGLE j $",
        "LINSERT l BEFORE a b",
        "LMOVE a b LEFT RIGHT",
        "LMOVEM a b LEFT RIGHT",
        "LPOP l",
        "LPUSH l a",
        "LPUSHX l a",
        "LREM l 1 a",
        "LSET l 0 a",
        "LTRIM l 0 1",
        "MOVE k 1",
        "MSET a 1 b 2",
        "MSETEX 1 k v PX 100",
        "MSETNX a 1",
        "PERSIST k",
        "PEXPIRE k 100",
        "PEXPIREAT k 2000000000000",
        "PFADD h a",
        "PFMERGE d a b",
        "PSETEX k 100 v",
        "RENAME a b",
        "RENAMENX a b",
        "RESTORE k 0 payload",
        "RESTORE-ASKING k 0 payload",
        "RPOP l",
        "RPOPLPUSH a b",
        "RPUSH l a",
        "RPUSHX l a",
        "SADD s a",
        "SDIFFSTORE d a b",
        "SEMANTIC.SET ns id prompt response VECTOR 2 1 2",
        "SEMANTIC.DEL ns id",
        "SEMANTIC.FLUSH ns",
        "SET k v",
        "SETBIT k 0 1",
        "SETEX k 10 v",
        "SETNX k v",
        "SETRANGE k 0 v",
        "SINTERSTORE d a b",
        "SMOVE a b m",
        "SORT l STORE d",
        "SPOP s",
        "SREM s a",
        "SUNIONSTORE d a b",
        "SWAPDB 0 1",
        "TOPK.ADD t x",
        "TOPK.RESERVE t 10",
        "TOPK.RESTORE t p",
        "UNLINK k",
        "VADD v VALUES 2 1 2 e",
        "VREM v e",
        "VSETATTR v e {}",
        "XACK s g 1-1",
        "XACKDEL s g IDS 1 1-0",
        "XADD s * f v",
        "XAUTOCLAIM s g c 0 0",
        "XCFGSET s IDMP-MAXSIZE 5",
        "XCLAIM s g c 10 1-0",
        "XDEL s 1-1",
        "XDELEX s IDS 1 1-0",
        "XGROUP CREATE s g $ MKSTREAM",
        "XGROUP CREATECONSUMER s g c",
        "XGROUP DELCONSUMER s g c",
        "XGROUP DESTROY s g",
        "XGROUP SETID s g 5-0",
        "XIDMPRECORD s p i 1-0",
        "XNACK s g FAIL IDS 1 1-0",
        "XSETID s 9-9",
        "XTRIM s MAXLEN 10",
        "ZADD z 1 a",
        "ZDIFFSTORE d 2 a b",
        "ZINCRBY z 1 a",
        "ZINTERSTORE d 2 a b",
        "ZMPOP 1 z MIN",
        "ZPOPMAX z",
        "ZPOPMIN z",
        "ZRANGESTORE d z 0 -1",
        "ZREM z a",
        "ZREMRANGEBYLEX z [a [b",
        "ZREMRANGEBYRANK z 0 1",
        "ZREMRANGEBYSCORE z 0 1",
        "ZUNIONSTORE d 2 a b",
        // Rudis-only writes outside the command table.
        "AGENT.MEM.ADD s user hi",
        "AGENT.MEM.CLEAR s",
    ];

    let parse = |line: &str| {
        let mut buf = bytes::BytesMut::from(format!("{line}\r\n").as_str());
        match crate::resp::parse_command(&mut buf) {
            Ok(Some(cmd)) => cmd,
            other => panic!("{line}: {other:?}"),
        }
    };
    // The command table name a sample line exercises: `parent|sub` for
    // container commands, the family (`bf`, `ft`, ...) for dotted ones.
    let table_name = |line: &str| -> String {
        let mut words = line.split(' ').map(str::to_ascii_lowercase);
        let first = words.next().unwrap_or_default();
        let sub = format!("{first}|{}", words.next().unwrap_or_default());
        if crate::acl_categories::COMMANDS
            .iter()
            .any(|c| c.name == sub)
        {
            sub
        } else {
            first.split('.').next().unwrap_or_default().to_string()
        }
    };
    let mut covered = std::collections::HashSet::new();
    let mut unencoded = Vec::new();
    for line in samples {
        let cmd = parse(line);
        covered.insert(table_name(line));
        if command_to_resp(&cmd).is_none() {
            unencoded.push(*line);
        }
    }
    assert!(
        unencoded.is_empty(),
        "write commands never logged: {unencoded:?}"
    );
    let elsewhere = PROPAGATED_ELSEWHERE.iter().map(|(line, _)| *line);
    for line in elsewhere.chain(NOT_PROPAGATED.iter().copied()) {
        let cmd = parse(line);
        assert!(cmd.is_write_command(), "{line} should be a write");
        assert!(
            command_to_resp(&cmd).is_none(),
            "{line} is encoded now: move it to the samples"
        );
        covered.insert(table_name(line));
    }
    for (name, line) in NOT_IMPLEMENTED {
        assert!(
            matches!(parse(line), Command::Unknown(_)),
            "{line} is implemented now: add a sample"
        );
        covered.insert(name.to_string());
    }

    let write_bit = crate::acl_categories::CATEGORIES
        .iter()
        .position(|c| *c == "write")
        .map(|i| 1u32 << i)
        .unwrap();
    let missing: Vec<&str> = crate::acl_categories::COMMANDS
        .iter()
        .filter(|c| c.cats & write_bit != 0 && c.subs.0 == c.subs.1)
        .map(|c| c.name)
        .filter(|n| !covered.contains(*n))
        .collect();
    assert!(
        missing.is_empty(),
        "write commands without a sample: {missing:?}"
    );
}

/// A change `command_to_resp` cannot encode is counted (and logged once
/// per command) instead of silently vanishing from the AOF/replicas.
#[test]
fn test_unencodable_changes_are_counted() {
    let cmd = parse_line("PFDEBUG TODENSE h");
    assert!(command_to_resp(&cmd).is_none());
    let before = unpropagated_changes();
    note_unpropagated(&cmd);
    note_unpropagated(&cmd);
    assert!(unpropagated_changes() >= before + 2);
}

#[test]
fn test_appendfsync_parse_and_live_policy() {
    assert_eq!(parse_appendfsync("everysec"), Ok(true));
    assert_eq!(parse_appendfsync("No"), Ok(false));
    assert_eq!(parse_appendfsync("always"), Ok(true));
    assert!(parse_appendfsync("").is_err());

    // Per-port, defaults to everysec, and the flusher's handle sees updates.
    let port = 59_101;
    assert_eq!(appendfsync_name(port), "everysec");
    let flag = fsync_every_sec_flag(port);
    set_fsync_every_sec(port, false);
    assert!(!flag.load(Ordering::Relaxed));
    assert_eq!(appendfsync_name(port), "no");
    assert_eq!(appendfsync_name(59_102), "everysec");
    set_fsync_every_sec(port, true);
    assert!(flag.load(Ordering::Relaxed));
}

const SET_A: &[u8] = b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n";

/// Replays each `appendonly-{i}.aof` and checks every key sits in the
/// shard that owns it. Returns the total key count.
fn assert_aof_keys_owned(dir: &Path, num_shards: usize) -> usize {
    let mut total = 0;
    for i in 0..num_shards {
        let mut db = ShardDb::new(0);
        replay_aof(&dir.join(format!("appendonly-{}.aof", i)), &mut db).unwrap();
        for e in db.table.entries() {
            assert_eq!(
                crate::router::target_shard(&e.key, num_shards),
                i,
                "key {:?} in wrong shard file",
                e.key
            );
        }
        total += db.table.dbsize();
    }
    assert!(!dir.join(format!("appendonly-{}.aof", num_shards)).exists());
    total
}

#[test]
fn test_reshard_aof_dir_moves_keys_to_owning_shards() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-reshard-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    // Legacy layout (no manifest), written by 4 shards.
    let mut dbs: Vec<ShardDb> = (0..4).map(|_| ShardDb::new(0)).collect();
    for k in 0..100 {
        let key = Bytes::from(format!("k{}", k));
        let ttl = (k % 10 == 0).then(|| Duration::from_secs(1000));
        dbs[crate::router::target_shard(&key, 4)].set(key, Bytes::from("v"), ttl);
    }
    for (i, db) in dbs.iter_mut().enumerate() {
        rewrite_shard_aof(db, &dir, i).unwrap();
    }

    assert_eq!(reshard_aof_dir(&dir, 2, 0).unwrap(), Some(4));
    assert_eq!(assert_aof_keys_owned(&dir, 2), 100);
    assert_eq!(
        read_aof_shards_manifest(&dir).unwrap(),
        Some(AofLayout::current(2))
    );
    assert!(!dir.join(AOF_RESHARD_MARKER).exists());
    assert!(!dir.join(AOF_RESHARD_STAGING).exists());
    let backups: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("aof-reshard-backup-4to2-")
        })
        .collect();
    assert_eq!(backups.len(), 1);
    assert_eq!(std::fs::read_dir(backups[0].path()).unwrap().count(), 4);

    // Same layout again: nothing to do.
    assert_eq!(reshard_aof_dir(&dir, 2, 0).unwrap(), None);
    // Grow, and TTLs survive the round trips.
    assert_eq!(reshard_aof_dir(&dir, 8, 0).unwrap(), Some(2));
    assert_eq!(assert_aof_keys_owned(&dir, 8), 100);
    let key = Bytes::from("k10");
    let mut db = ShardDb::new(0);
    let owner = crate::router::target_shard(&key, 8);
    replay_aof(&dir.join(format!("appendonly-{}.aof", owner)), &mut db).unwrap();
    assert!(
        db.table
            .entries()
            .any(|e| e.key == key && e.expire_at().is_some())
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// Replays each shard's file in `dir`'s multi-part layout, checking
/// every key sits in its owner's file. Returns the total key count.
fn assert_layout_keys_owned(dir: &Path, num_shards: usize) -> usize {
    let mut total = 0;
    for i in 0..num_shards {
        let mut db = ShardDb::new(0);
        replay_aof(&shard_aof_path(dir, i), &mut db).unwrap();
        for e in db.table.entries() {
            assert_eq!(crate::router::target_shard(&e.key, num_shards), i);
            total += 1;
        }
    }
    total
}

#[test]
fn test_multipart_aof_dir_migrates_reshards_and_rewrites() {
    use crate::aof_manifest::ShardAofFiles;
    let dir = std::env::temp_dir().join(format!("rudis-aof-multipart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let layout = || ShardAofFiles::new(dir.join("appendonlydir"), "appendonly.aof");
    // Flat files written by 2 shards.
    let mut dbs: Vec<ShardDb> = (0..2).map(|_| ShardDb::new(0)).collect();
    for k in 0..50 {
        let key = Bytes::from(format!("k{}", k));
        dbs[crate::router::target_shard(&key, 2)].set(key, Bytes::from("v"), None);
    }
    for (i, db) in dbs.iter_mut().enumerate() {
        rewrite_shard_aof(db, &dir, i).unwrap();
    }

    // Into the layout: flat files gone, data intact.
    let prep = |n| prepare_multipart_aof_dir(&dir, n, 0, "appendonlydir", "appendonly.aof");
    assert_eq!(prep(2).unwrap(), None);
    assert!(!dir.join("appendonly-0.aof").exists() && !dir.join("appendonly-1.aof").exists());
    assert!(layout().is_rudis_layout().unwrap());
    assert_eq!(layout().shard_count().unwrap(), Some(2));
    assert_eq!(
        shard_aof_path(&dir, 0),
        dir.join("appendonlydir/appendonly.aof.1.incr.aof")
    );
    assert_eq!(assert_layout_keys_owned(&dir, 2), 50);
    // Again: nothing to do.
    assert_eq!(prep(2).unwrap(), None);
    assert_eq!(layout().manifest().unwrap().max_seq(), 2);

    // A flat file that is a hard link to the layout's (a move cut short)
    // is a leftover; any other is refused.
    std::fs::hard_link(shard_aof_path(&dir, 1), dir.join("appendonly-1.aof")).unwrap();
    assert_eq!(prep(2).unwrap(), None);
    assert!(!dir.join("appendonly-1.aof").exists());
    std::fs::write(dir.join("appendonly-1.aof"), SET_A).unwrap();
    assert!(prep(2).is_err());
    std::fs::remove_file(dir.join("appendonly-1.aof")).unwrap();

    // A rewrite: the next seq, listed in the manifest, the old file gone.
    let old = shard_aof_path(&dir, 0);
    let (keys, new) = rewrite_shard_aof(&mut dbs[0], &dir, 0).unwrap();
    assert!(keys > 0);
    assert_eq!(new, dir.join("appendonlydir/appendonly.aof.3.incr.aof"));
    assert_eq!(shard_aof_path(&dir, 0), new);
    assert!(!old.exists());
    assert_eq!(assert_layout_keys_owned(&dir, 2), 50);
    // A crash between a rewrite's rename and the manifest update leaves
    // an unlisted file: removed at startup.
    std::fs::write(dir.join("appendonlydir/appendonly.aof.9.incr.aof"), SET_A).unwrap();
    assert_eq!(prep(2).unwrap(), None);
    assert!(!dir.join("appendonlydir/appendonly.aof.9.incr.aof").exists());

    // Another shard count: back to flat files, resharded, into the
    // layout again.
    assert_eq!(prep(3).unwrap(), Some(2));
    assert_eq!(layout().shard_count().unwrap(), Some(3));
    assert_eq!(assert_layout_keys_owned(&dir, 3), 50);
    assert!(!dir.join("appendonly-0.aof").exists());
    assert_eq!(
        read_aof_shards_manifest(&dir).unwrap(),
        Some(AofLayout::current(3))
    );

    // AOF turned on at runtime: the shard's file leaves the manifest.
    drop_shard_aof(&dir, 2).unwrap();
    assert_eq!(layout().shard_path(2).unwrap(), None);
    assert!(!shard_aof_path(&dir, 2).exists());
    assert_eq!(aof_files_size(&dir, 3), {
        let a = std::fs::metadata(shard_aof_path(&dir, 0)).unwrap().len();
        a + std::fs::metadata(shard_aof_path(&dir, 1)).unwrap().len()
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_flat_aof_dir_imports_and_moves_aside_a_multipart_one() {
    use crate::aof_manifest::ShardAofFiles;
    let dir = std::env::temp_dir().join(format!("rudis-aof-mp-off-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut dbs: Vec<ShardDb> = (0..2).map(|_| ShardDb::new(0)).collect();
    for k in 0..20 {
        let key = Bytes::from(format!("k{}", k));
        dbs[crate::router::target_shard(&key, 2)].set(key, Bytes::from("v"), None);
    }
    for (i, db) in dbs.iter_mut().enumerate() {
        rewrite_shard_aof(db, &dir, i).unwrap();
    }
    assert_eq!(
        prepare_multipart_aof_dir(&dir, 2, 0, "appendonlydir", "appendonly.aof").unwrap(),
        None
    );
    // `aof-multipart no` again: the layout is imported into flat files
    // and moved aside, so turning the option back on can't revive it.
    crate::aof_manifest::LAYOUTS.write().remove(&dir);
    reshard_aof_dir(&dir, 2, 0).unwrap();
    assert!(!dir.join("appendonlydir").exists());
    assert_eq!(assert_aof_keys_owned(&dir, 2), 20);
    assert!(
        !ShardAofFiles::new(dir.join("appendonlydir"), "appendonly.aof")
            .is_rudis_layout()
            .unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_reshard_aof_dir_refuses_after_interrupted_swap_or_bad_manifest() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-reshard-bad-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("appendonly-0.aof"), SET_A).unwrap();

    std::fs::write(dir.join(AOF_RESHARD_MARKER), "/backup/here").unwrap();
    let err = reshard_aof_dir(&dir, 1, 0).unwrap_err();
    assert!(err.to_string().contains("/backup/here"), "{err}");
    std::fs::remove_file(dir.join(AOF_RESHARD_MARKER)).unwrap();

    // Manifest says 1 shard but a second shard file exists.
    std::fs::write(dir.join(AOF_SHARDS_MANIFEST), "shards 1\nrouting hash\n").unwrap();
    std::fs::write(dir.join("appendonly-1.aof"), b"").unwrap();
    assert!(reshard_aof_dir(&dir, 2, 0).is_err());
    std::fs::remove_file(dir.join("appendonly-1.aof")).unwrap();

    // Staging leftovers from a crash before the swap are discarded.
    std::fs::create_dir_all(dir.join(AOF_RESHARD_STAGING)).unwrap();
    assert_eq!(reshard_aof_dir(&dir, 1, 0).unwrap(), None);
    assert!(!dir.join(AOF_RESHARD_STAGING).exists());

    std::fs::write(dir.join(AOF_SHARDS_MANIFEST), "garbage").unwrap();
    assert!(reshard_aof_dir(&dir, 1, 0).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_raw_resp_arg() {
    assert_eq!(raw_resp_arg(SET_A, 0), Some(&b"SET"[..]));
    assert_eq!(raw_resp_arg(SET_A, 1), Some(&b"a"[..]));
    assert_eq!(raw_resp_arg(SET_A, 2), Some(&b"1"[..]));
    assert_eq!(raw_resp_arg(SET_A, 3), None);
    assert_eq!(raw_resp_arg(b"*2\r\n$3\r\nGET", 1), None);
}

#[test]
fn test_replay_aof_truncated_tail_is_cut_when_allowed() {
    let mut content = SET_A.to_vec();
    content.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1"); // crash mid-write
    let p = aof_tmp("trunc-yes", &content);
    let mut db = ShardDb::new(0);
    assert_eq!(replay_aof_with(&p, &mut db, true).unwrap(), 1);
    assert_eq!(db.table.dbsize(), 1);
    // File now ends at the last complete command, so new appends are readable.
    assert_eq!(std::fs::read(&p).unwrap(), SET_A);
    let _ = std::fs::remove_file(&p);
}

#[test]
fn test_replay_aof_truncated_tail_is_fatal_when_disallowed() {
    let mut content = SET_A.to_vec();
    content.extend_from_slice(b"*3\r\n$3\r\nSET");
    let p = aof_tmp("trunc-no", &content);
    let mut db = ShardDb::new(0);
    let err = replay_aof_with(&p, &mut db, false).unwrap_err();
    assert!(err.to_string().contains("aof-load-truncated"), "{err}");
    assert_eq!(
        std::fs::read(&p).unwrap(),
        content,
        "file must be untouched"
    );
    let _ = std::fs::remove_file(&p);
}

#[test]
fn test_replay_aof_mid_file_corruption_is_fatal() {
    let mut content = SET_A.to_vec();
    content.extend_from_slice(b"garbage\r\n");
    content.extend_from_slice(SET_A);
    let p = aof_tmp("corrupt", &content);
    let mut db = ShardDb::new(0);
    let err = replay_aof_with(&p, &mut db, true).unwrap_err();
    assert!(
        err.to_string().contains(&format!("offset {}", SET_A.len())),
        "{err}"
    );
    // Bad multibulk header is corruption too, even with aof-load-truncated.
    let p2 = aof_tmp("corrupt2", b"*x\r\n");
    assert!(replay_aof_with(&p2, &mut db, true).is_err());
    let _ = std::fs::remove_file(&p);
    let _ = std::fs::remove_file(&p2);
}

#[test]
fn test_aof_expiries_are_absolute_so_downtime_does_not_extend_ttl() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-abs-exp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Live AOF: SET, then EXPIRE/PEXPIRE propagated as an absolute deadline.
    let expire = Command::Expire {
        key: Bytes::from_static(b"live"),
        duration: Duration::from_millis(50),
        opts: Default::default(),
    };
    let resp = command_to_resp(&expire).unwrap();
    assert!(
        resp.starts_with(b"*3\r\n$9\r\nPEXPIREAT\r\n"),
        "{:?}",
        String::from_utf8_lossy(&resp)
    );
    let mut live = SET_A.to_vec(); // SET a 1 (no TTL)
    live.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$4\r\nlive\r\n$1\r\nx\r\n");
    live.extend_from_slice(&resp);
    let live_path = dir.join("live.aof");
    std::fs::write(&live_path, &live).unwrap();

    // Rewrite output for keys with TTLs (string and non-string).
    let mut src = ShardDb::new(0);
    src.set(
        Bytes::from("rw_str"),
        Bytes::from("v"),
        Some(Duration::from_millis(50)),
    );
    src.rpush(Bytes::from("rw_list"), vec![Bytes::from("e")])
        .unwrap();
    src.table
        .expire(b"rw_list", Duration::from_millis(50), Default::default());
    rewrite_shard_aof(&mut src, &dir, 0).unwrap();

    // "Downtime" longer than every TTL before replaying.
    std::thread::sleep(Duration::from_millis(120));

    // Like Redis, nothing expires during the load itself: keys whose
    // deadline passed are kept until right after it (lazy or active
    // expiry), so count the keys still live, not the keys present.
    let live = |db: &ShardDb| {
        let now = std::time::Instant::now();
        db.table
            .entries()
            .filter(|e| e.expire_at().is_none_or(|t| t > now))
            .count()
    };
    let mut db = ShardDb::new(0);
    replay_aof_with(&live_path, &mut db, true).unwrap();
    assert_eq!(live(&db), 1, "only the key without TTL may survive");

    let mut db = ShardDb::new(0);
    replay_aof_with(&dir.join("appendonly-0.aof"), &mut db, true).unwrap();
    assert_eq!(live(&db), 0, "rewritten keys must not outlive their TTL");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_aof_compaction_and_rewrite() {
    let temp_dir =
        std::env::temp_dir().join(format!("rudis-aof-rewrite-unit-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&temp_dir);

    let mut db = ShardDb::new(6379);

    // 1. Populate various data types in ShardDb
    db.set(Bytes::from("str1"), Bytes::from("val1"), None);
    db.set(
        Bytes::from("str2"),
        Bytes::from("val2"),
        Some(Duration::from_secs(3600)),
    );
    db.hset(
        Bytes::from("hash1"),
        vec![
            (Bytes::from("f1"), Bytes::from("v1")),
            (Bytes::from("f2"), Bytes::from("v2")),
        ],
    )
    .unwrap();
    db.rpush(
        Bytes::from("list1"),
        vec![Bytes::from("elem1"), Bytes::from("elem2")],
    )
    .unwrap();
    db.sadd(
        Bytes::from("set1"),
        vec![Bytes::from("m1"), Bytes::from("m2")],
    )
    .unwrap();
    db.zadd(
        Bytes::from("zset1"),
        vec![(10.5, Bytes::from("z1")), (20.0, Bytes::from("z2"))],
        crate::table::ZAddFlags::default(),
    )
    .unwrap();
    db.json_store
        .json_set(b"doc1", "$", r#"{"title":"rewrite"}"#, false, false)
        .unwrap();

    // 2. Perform AOF rewrite
    let rewritten_count = rewrite_shard_aof(&mut db, &temp_dir, 0)
        .expect("rewrite should succeed")
        .0;
    assert_eq!(rewritten_count, 7);

    let aof_file = temp_dir.join("appendonly-0.aof");
    assert!(aof_file.exists());

    // 3. Replay rewritten AOF into fresh ShardDb and verify all state is restored
    let mut new_db = ShardDb::new(6379);
    let replayed = replay_aof(&aof_file, &mut new_db).expect("replay should succeed");
    assert_eq!(replayed, 7);

    assert_eq!(new_db.get(b"str1"), Some(Bytes::from("val1")));
    assert_eq!(new_db.get(b"str2"), Some(Bytes::from("val2")));
    assert_eq!(
        new_db.hget(b"hash1", b"f1").unwrap(),
        Some(Bytes::from("v1"))
    );
    assert_eq!(
        new_db.lrange(b"list1", 0, -1).unwrap(),
        vec![Bytes::from("elem1"), Bytes::from("elem2")]
    );
    assert!(new_db.sismember(b"set1", b"m1").unwrap());
    assert_eq!(new_db.zscore(b"zset1", b"z1").unwrap(), Some(10.5));
    assert!(
        new_db
            .json_store
            .json_get(b"doc1", &["$"])
            .unwrap()
            .contains("rewrite")
    );

    let _ = std::fs::remove_dir_all(temp_dir);
}

#[test]
fn test_aof_writer_reopen_and_continuous_logging() {
    let temp_dir =
        std::env::temp_dir().join(format!("rudis-aof-reopen-unit-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&temp_dir);
    let aof_file = temp_dir.join("appendonly-0.aof");

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .build()
        .unwrap();

    rt.block_on(async {
        let writer = std::rc::Rc::new(std::cell::RefCell::new(
            AofWriter::open(aof_file.clone()).await.unwrap(),
        ));
        writer
            .borrow_mut()
            .append(b"*3\r\n$3\r\nSET\r\n$2\r\nk1\r\n$2\r\nv1\r\n");
        AofWriter::flush_rc(&writer).await.unwrap();

        // Populate db with k1 and rewrite
        let mut db = ShardDb::new(6379);
        db.set(Bytes::from("k1"), Bytes::from("v1"), None);
        let count = rewrite_shard_aof(&mut db, &temp_dir, 0).unwrap().0;
        assert_eq!(count, 1);

        // Switch the writer to the rewritten file and log k2
        let new_size = writer.borrow_mut().swap_after_rewrite().unwrap();
        assert!(new_size > 0);
        writer
            .borrow_mut()
            .append(b"*3\r\n$3\r\nSET\r\n$2\r\nk2\r\n$2\r\nv2\r\n");
        AofWriter::flush_rc(&writer).await.unwrap();

        // Replay and verify both k1 and k2
        let mut new_db = ShardDb::new(6379);
        let replayed = replay_aof(&aof_file, &mut new_db).unwrap();
        assert_eq!(replayed, 2);
        assert_eq!(new_db.get(b"k1"), Some(Bytes::from("v1")));
        assert_eq!(new_db.get(b"k2"), Some(Bytes::from("v2")));
    });

    let _ = std::fs::remove_dir_all(temp_dir);
}

#[test]
fn test_rewrite_swap_neither_duplicates_nor_loses_writes() {
    let temp_dir = std::env::temp_dir().join(format!("rudis-aof-swap-unit-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&temp_dir);
    std::fs::create_dir_all(&temp_dir).unwrap();
    let aof_file = temp_dir.join("appendonly-0.aof");
    const INCR: &[u8] = b"*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n";

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .build()
        .unwrap();
    rt.block_on(async {
        let writer = std::rc::Rc::new(std::cell::RefCell::new(
            AofWriter::open(aof_file.clone()).await.unwrap(),
        ));
        let mut db = ShardDb::new(6379);
        // Two INCRs applied; the second is still only in the AOF buffer
        // when the rewrite snapshots the db.
        for flush in [true, false] {
            db.incr_by(Bytes::from("n"), 1).unwrap();
            writer.borrow_mut().append(INCR);
            if flush {
                AofWriter::flush_rc(&writer).await.unwrap();
            }
        }
        rewrite_and_swap_shard_aof(&mut db, &temp_dir, 0, Some(&writer)).unwrap();
        // A write after the swap must land in the new file.
        db.incr_by(Bytes::from("n"), 1).unwrap();
        writer.borrow_mut().append(INCR);
        AofWriter::flush_rc(&writer).await.unwrap();

        let mut replayed = ShardDb::new(6379);
        replay_aof(&aof_file, &mut replayed).unwrap();
        assert_eq!(replayed.get(b"n"), Some(Bytes::from("3")));
    });
    let _ = std::fs::remove_dir_all(temp_dir);
}

#[test]
fn test_full_sync_load_rewrites_the_aof() {
    let temp_dir =
        std::env::temp_dir().join(format!("rudis-aof-fullsync-unit-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&temp_dir);
    std::fs::create_dir_all(&temp_dir).unwrap();
    let aof_file = temp_dir.join("appendonly-0.aof");

    let mut master = ShardDb::new(6379);
    master.set(Bytes::from("fresh"), Bytes::from("1"), None);
    let mut rdb = b"REDIS0011\xFE\x00".to_vec();
    master.save_rdb_chunk(&mut rdb).unwrap();
    rdb.push(0xFF);
    let crc = crate::table::crc64(&rdb);
    rdb.extend_from_slice(&crc.to_le_bytes());

    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .build()
        .unwrap();
    rt.block_on(async {
        let writer = std::rc::Rc::new(std::cell::RefCell::new(
            AofWriter::open(aof_file.clone()).await.unwrap(),
        ));
        let mut replica = ShardDb::new(6379);
        replica.set(Bytes::from("stale"), Bytes::from("1"), None);
        writer
            .borrow_mut()
            .append(b"*3\r\n$3\r\nSET\r\n$5\r\nstale\r\n$1\r\n1\r\n");
        AofWriter::flush_rc(&writer).await.unwrap();

        replica
            .load_full_sync_rdb(&rdb, 0, 1, Some((&temp_dir, &writer)), false)
            .unwrap();
        let mut replayed = ShardDb::new(6379);
        replay_aof(&aof_file, &mut replayed).unwrap();
        assert_eq!(replayed.get(b"fresh"), Some(Bytes::from("1")));
        assert_eq!(replayed.get(b"stale"), None);

        // A failed load leaves both the shard and its AOF empty.
        assert!(
            replica
                .load_full_sync_rdb(
                    &rdb[..rdb.len() - 1],
                    0,
                    1,
                    Some((&temp_dir, &writer)),
                    false
                )
                .is_err()
        );
        let mut replayed = ShardDb::new(6379);
        replay_aof(&aof_file, &mut replayed).unwrap();
        assert_eq!(replayed.dbsize(), 0);
    });
    let _ = std::fs::remove_dir_all(temp_dir);
}

#[test]
fn test_sync_parent_dir_durability() {
    let temp_dir = std::env::temp_dir().join(format!("rudis-sync-dir-test-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&temp_dir);
    let test_file = temp_dir.join("test.txt");
    std::fs::write(&test_file, b"data").unwrap();

    assert!(sync_parent_dir(&test_file).is_ok());

    let _ = std::fs::remove_dir_all(temp_dir);
}

#[test]
fn test_rdb_and_aof_hash_field_expiration_persistence() {
    let temp_dir =
        std::env::temp_dir().join(format!("rudis-hexpire-persist-test-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&temp_dir);

    let mut db = ShardDb::new(6379);
    db.hset(
        Bytes::from("session_h"),
        vec![
            (Bytes::from("token"), Bytes::from("abc123")),
            (Bytes::from("perm"), Bytes::from("admin")),
        ],
    )
    .unwrap();
    let res = db
        .table
        .hexpire(
            b"session_h",
            60_000,
            false,
            crate::resp::HexpireCondition::None,
            &[Bytes::from("token")],
        )
        .unwrap();
    assert_eq!(res, vec![1]);

    // 1. Verify RDB chunk round-trip preserves field TTL
    let mut rdb_chunk = Vec::new();
    db.save_rdb_chunk(&mut rdb_chunk).unwrap();

    let mut restored_rdb_db = ShardDb::new(6379);
    restored_rdb_db.restore_rdb_chunk(&rdb_chunk).unwrap();
    let ttls = restored_rdb_db
        .table
        .httl(
            b"session_h",
            false,
            false,
            &[Bytes::from("token"), Bytes::from("perm")],
        )
        .unwrap();
    assert!(ttls[0] > 0 && ttls[0] <= 60);
    assert_eq!(ttls[1], -1);

    // 2. Verify AOF rewrite & replay preserves field TTL
    rewrite_shard_aof(&mut db, &temp_dir, 0).unwrap();
    let aof_file = temp_dir.join("appendonly-0.aof");
    let mut restored_aof_db = ShardDb::new(6379);
    replay_aof(&aof_file, &mut restored_aof_db).unwrap();
    let aof_ttls = restored_aof_db
        .table
        .httl(
            b"session_h",
            false,
            false,
            &[Bytes::from("token"), Bytes::from("perm")],
        )
        .unwrap();
    assert!(aof_ttls[0] > 0 && aof_ttls[0] <= 60);
    assert_eq!(aof_ttls[1], -1);

    let _ = std::fs::remove_dir_all(temp_dir);
}

#[test]
fn test_rdb_and_aof_vector_set_persistence() {
    let temp_dir =
        std::env::temp_dir().join(format!("rudis-vset-persist-test-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&temp_dir);

    let mut db = ShardDb::new(6379);
    db.vadd_ext(
        "movies",
        Bytes::from("m1"),
        vec![1.0, 0.0, 0.0],
        None,
        false,
        false,
        false,
        None,
        Some(crate::vector::VQuant::Q8),
        Some(64),
        Some(r#"{"genre":"sci-fi","year":1999}"#.to_string()),
        Some(24),
        true,
    )
    .unwrap();
    db.vadd_ext(
        "movies",
        Bytes::from("m2"),
        vec![0.0, 1.0, 0.0],
        None,
        false,
        false,
        false,
        None,
        Some(crate::vector::VQuant::Q8),
        None,
        Some(r#"{"genre":"drama","year":2020}"#.to_string()),
        Some(24),
        true,
    )
    .unwrap();

    // 1. Extended RDB round-trip
    let mut rdb_chunk = Vec::new();
    db.save_extended_rdb_chunk(&mut rdb_chunk);
    let mut restored_rdb = ShardDb::new(6379);
    restored_rdb.restore_rdb_chunk(&rdb_chunk).unwrap();
    let idx = restored_rdb.vector_indexes.get("movies").unwrap();
    assert!(idx.is_redis_vset);
    assert_eq!(idx.quant, crate::vector::VQuant::Q8);
    assert_eq!(idx.m, 24);
    assert_eq!(idx.len(), 2);
    assert_eq!(
        restored_rdb.vgetattr("movies", &Bytes::from("m1")).unwrap(),
        Some(r#"{"genre":"sci-fi","year":1999}"#.to_string())
    );

    // 2. AOF rewrite & replay round-trip
    rewrite_shard_aof(&mut db, &temp_dir, 0).unwrap();
    let aof_file = temp_dir.join("appendonly-0.aof");
    let mut restored_aof = ShardDb::new(6379);
    replay_aof(&aof_file, &mut restored_aof).unwrap();
    let aof_idx = restored_aof.vector_indexes.get("movies").unwrap();
    assert!(aof_idx.is_redis_vset);
    assert_eq!(aof_idx.quant, crate::vector::VQuant::Q8);
    assert_eq!(aof_idx.m, 24);
    assert_eq!(aof_idx.len(), 2);
    assert_eq!(
        restored_aof.vgetattr("movies", &Bytes::from("m2")).unwrap(),
        Some(r#"{"genre":"drama","year":2020}"#.to_string())
    );

    // 3. Incremental VSETATTR and VREM command_to_resp replay
    let setattr_cmd = Command::Vsetattr {
        key: Bytes::from("movies"),
        element: Bytes::from("m1"),
        attr: r#"{"genre":"action","year":2001}"#.to_string(),
    };
    let vrem_cmd = Command::Vdel {
        key: Bytes::from("movies"),
        element: Bytes::from("m2"),
    };
    let mut stream = command_to_resp(&setattr_cmd).unwrap();
    stream.extend_from_slice(&command_to_resp(&vrem_cmd).unwrap());
    std::fs::write(&aof_file, &stream).unwrap();
    replay_aof(&aof_file, &mut restored_aof).unwrap();
    assert_eq!(restored_aof.vector_indexes.get("movies").unwrap().len(), 1);
    assert_eq!(
        restored_aof.vgetattr("movies", &Bytes::from("m1")).unwrap(),
        Some(r#"{"genre":"action","year":2001}"#.to_string())
    );

    let _ = std::fs::remove_dir_all(temp_dir);
}

#[test]
fn test_rdb_and_aof_ai_native_state_persistence() {
    let temp_dir =
        std::env::temp_dir().join(format!("rudis-ai-persist-test-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&temp_dir);

    let mut db = ShardDb::new(6379);

    // 1. Populate Semantic Cache
    db.semantic_set(
        Bytes::from("llm:prod"),
        Bytes::from("q1"),
        Bytes::from("What is Rudis?"),
        Bytes::from("Rudis is a thread-per-core AI-native data platform."),
        vec![1.0, 0.0, 0.0],
        Some(Duration::from_secs(3600)),
        Some(Bytes::from("tenant:acme")),
        false,
        Some(42),
    )
    .unwrap();

    // 2. Populate Agent Memory (with compaction + episodic vectors)
    db.agent_mem_add(
        Bytes::from("sess:agent1"),
        Bytes::from("user"),
        Bytes::from(" Secret code is 7788."),
        Some(8),
        Some(vec![1.0, 0.0, 0.0]),
        Some(Bytes::from(r#"{"turn":1}"#)),
    )
    .unwrap();
    db.agent_mem_add(
        Bytes::from("sess:agent1"),
        Bytes::from("assistant"),
        Bytes::from("Understood, I stored 7788."),
        Some(8),
        Some(vec![0.9, 0.1, 0.0]),
        None,
    )
    .unwrap();
    let compacted = db
        .agent_mem_compact(
            &Bytes::from("sess:agent1"),
            0,
            Bytes::from("User shared secret code."),
            Some(6),
            Some(vec![0.5, 0.5, 0.0]),
        )
        .unwrap();
    assert_eq!(compacted, 2);
    db.agent_mem_add(
        Bytes::from("sess:agent1"),
        Bytes::from("user"),
        Bytes::from("Now help me deploy."),
        Some(5),
        Some(vec![0.0, 1.0, 0.0]),
        None,
    )
    .unwrap();

    // 3. Populate Agent Checkpoints (DAG lineage)
    db.agent_checkpoint_put(
        Bytes::from("thread:wf1"),
        Bytes::from("step1"),
        None,
        Bytes::from(r#"{"phase":"plan"}"#),
        Some(Bytes::from(r#"{"agent":"planner"}"#)),
    );
    db.agent_checkpoint_put(
        Bytes::from("thread:wf1"),
        Bytes::from("step2"),
        Some(Bytes::from("step1")),
        Bytes::from(r#"{"phase":"act"}"#),
        Some(Bytes::from(r#"{"agent":"executor"}"#)),
    );

    // 4. Populate Agent Tool Registry (one completed, one in-flight lease)
    let claim_done = db.agent_tool_claim(
        Bytes::from("tools:wf1"),
        Bytes::from("call:done"),
        60_000,
        Some(Bytes::from(r#"{"q":"weather"}"#)),
    );
    assert_eq!(claim_done.state, crate::agent::ToolClaimState::Claimed);
    db.agent_tool_complete(
        Bytes::from("tools:wf1"),
        Bytes::from("call:done"),
        Bytes::from(r#"{"temp":72}"#),
        Some(3_600_000),
    );
    let claim_inflight = db.agent_tool_claim(
        Bytes::from("tools:wf1"),
        Bytes::from("call:inflight"),
        60_000,
        Some(Bytes::from(r#"{"q":"search"}"#)),
    );
    assert_eq!(claim_inflight.state, crate::agent::ToolClaimState::Claimed);

    let verify_restored = |target: &mut ShardDb| {
        // Verify Semantic Cache
        let hit = target
            .semantic_get(
                &Bytes::from("llm:prod"),
                &[1.0, 0.0, 0.0],
                0.95,
                Some(b"tenant:acme"),
            )
            .unwrap()
            .expect("semantic cache hit expected");
        assert_eq!(hit.id, Bytes::from("q1"));
        assert_eq!(
            hit.response,
            Bytes::from("Rudis is a thread-per-core AI-native data platform.")
        );

        // Verify Agent Memory working window + episodic recall
        let ctx = target
            .agent_mem_context(&Bytes::from("sess:agent1"), 100, Some(&[1.0, 0.0, 0.0]), 2)
            .unwrap();
        assert_eq!(ctx.recent_turns.len(), 2);
        assert_eq!(
            ctx.recent_turns[0].content,
            Bytes::from("User shared secret code.")
        );
        assert_eq!(
            ctx.recent_turns[1].content,
            Bytes::from("Now help me deploy.")
        );
        assert!(!ctx.recalled_episodes.is_empty());
        assert_eq!(
            ctx.recalled_episodes[0].content,
            Bytes::from(" Secret code is 7788.")
        );

        // Verify Agent Checkpoint DAG history
        let history = target.agent_checkpoint_history(&Bytes::from("thread:wf1"), None, 10);
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].step_id, Bytes::from("step2"));
        assert_eq!(history[0].parent_id, Some(Bytes::from("step1")));
        assert_eq!(history[1].step_id, Bytes::from("step1"));

        // Verify Agent Tool Registry (completed & in-flight)
        let check_done = target.agent_tool_claim(
            Bytes::from("tools:wf1"),
            Bytes::from("call:done"),
            30_000,
            None,
        );
        assert_eq!(check_done.state, crate::agent::ToolClaimState::Completed);
        assert_eq!(check_done.output, Some(Bytes::from(r#"{"temp":72}"#)));

        let check_inflight = target.agent_tool_claim(
            Bytes::from("tools:wf1"),
            Bytes::from("call:inflight"),
            30_000,
            None,
        );
        assert_eq!(
            check_inflight.state,
            crate::agent::ToolClaimState::InProgress
        );
    };

    // Test 1: RDB chunk save & restore round-trip
    let mut rdb_chunk = Vec::new();
    db.save_rdb_chunk(&mut rdb_chunk).unwrap();
    let mut rdb_restored = ShardDb::new(6379);
    rdb_restored.restore_rdb_chunk(&rdb_chunk).unwrap();
    verify_restored(&mut rdb_restored);

    // Test 2: AOF rewrite & replay round-trip
    rewrite_shard_aof(&mut db, &temp_dir, 0).unwrap();
    let aof_file = temp_dir.join("appendonly-0.aof");
    let mut aof_restored = ShardDb::new(6379);
    replay_aof(&aof_file, &mut aof_restored).unwrap();
    verify_restored(&mut aof_restored);

    let _ = std::fs::remove_dir_all(temp_dir);
}

#[test]
fn test_aof_rewrite_keeps_tiered_values_and_types() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-tier-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut db = ShardDb::new(0);
        let tm = std::rc::Rc::new(
            crate::tiering::ShardTierManager::open(0, 55557, &dir.join("tier"))
                .await
                .unwrap(),
        );
        db.tier_manager = Some(tm.clone());
        db.set(
            bytes::Bytes::from_static(b"s"),
            bytes::Bytes::from_static(b"plain-value"),
            Some(std::time::Duration::from_secs(1000)),
        );
        db.hset(
            bytes::Bytes::from_static(b"h"),
            vec![(
                bytes::Bytes::from_static(b"f"),
                bytes::Bytes::from_static(b"v"),
            )],
        )
        .unwrap();
        db.zadd(
            bytes::Bytes::from_static(b"z"),
            vec![(2.5, bytes::Bytes::from_static(b"m"))],
            crate::table::ZAddFlags::default(),
        )
        .unwrap();
        for key in [&b"s"[..], b"h", b"z"] {
            let (payload, val_type) = db.table.get_value_for_spill(key).unwrap();
            let ptr = tm
                .stash_record(&bytes::Bytes::copy_from_slice(key), &payload, val_type)
                .await
                .unwrap();
            assert!(db.table.set_tiered_pointer(key, ptr));
        }

        rewrite_shard_aof(&mut db, &dir, 0).unwrap();
        let mut restored = ShardDb::new(0);
        replay_aof(&dir.join("appendonly-0.aof"), &mut restored).unwrap();
        assert_eq!(
            restored.get(b"s"),
            Some(bytes::Bytes::from_static(b"plain-value"))
        );
        assert!(restored.ttl(b"s", false) > 900);
        assert_eq!(
            restored.hget(b"h", b"f").unwrap(),
            Some(bytes::Bytes::from_static(b"v"))
        );
        assert_eq!(restored.zscore(b"z", b"m").unwrap(), Some(2.5));
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_aof_rewrite_fails_on_unreadable_tiered_value_and_keeps_old_aof() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-tier-fail-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut db = ShardDb::new(0);
        let tm = std::rc::Rc::new(
            crate::tiering::ShardTierManager::open(0, 55581, &dir.join("tier"))
                .await
                .unwrap(),
        );
        db.tier_manager = Some(tm.clone());
        db.set(
            bytes::Bytes::from_static(b"kept"),
            bytes::Bytes::from_static(b"k"),
            None,
        );
        // In DB 1, so the failure happens with another DB selected.
        db.select_db(1);
        // Big enough to bypass the in-memory small bins.
        db.set(
            bytes::Bytes::from_static(b"lost"),
            bytes::Bytes::from(vec![b'v'; 64 * 1024]),
            None,
        );
        let (payload, val_type) = db.table.get_value_for_spill(b"lost").unwrap();
        let ptr = tm
            .stash_record(&bytes::Bytes::from_static(b"lost"), &payload, val_type)
            .await
            .unwrap();
        assert!(db.table.set_tiered_pointer(b"lost", ptr));
        db.select_db(0);

        // A complete AOF from before the fault.
        rewrite_shard_aof(&mut db, &dir, 0).unwrap();
        let aof_path = dir.join("appendonly-0.aof");
        let before = std::fs::read(&aof_path).unwrap();

        std::fs::OpenOptions::new()
            .write(true)
            .open(&tm.path)
            .unwrap()
            .set_len(0)
            .unwrap();

        let err = rewrite_shard_aof(&mut db, &dir, 0).unwrap_err();
        assert!(err.to_string().contains("'lost'"), "{err}");
        // The old AOF is untouched, no temp file is left behind, and
        // the selected DB is restored.
        assert_eq!(std::fs::read(&aof_path).unwrap(), before);
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".tmp."))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        assert_eq!(db.current_db, 0);

        let mut restored = ShardDb::new(0);
        replay_aof(&aof_path, &mut restored).unwrap();
        restored.select_db(1);
        assert_eq!(restored.get(b"lost").map(|v| v.len()), Some(64 * 1024));
    });
    let _ = std::fs::remove_dir_all(&dir);
}

/// A Redis-format RDB file holding `db`'s keys.
fn redis_rdb_of(db: &mut ShardDb) -> Vec<u8> {
    let mut file = Vec::new();
    crate::redis_rdb::write_file_header(&mut file, 0);
    db.save_rdb_chunk(&mut file).unwrap();
    file.push(crate::redis_rdb::OP_EOF);
    let crc = crate::table::crc64(&file);
    file.extend_from_slice(&crc.to_le_bytes());
    file
}

/// A Redis 7 multi-part AOF dir: a base RDB plus an incremental AOF.
fn write_redis7_aof_dir(dir: &Path, incr: &[u8]) {
    let aof_dir = dir.join("appendonlydir");
    std::fs::create_dir_all(&aof_dir).unwrap();
    let mut base_db = ShardDb::new(0);
    base_db.set(
        Bytes::from_static(b"k_base"),
        Bytes::from_static(b"v_base"),
        None,
    );
    std::fs::write(
        aof_dir.join("appendonly.aof.1.base.rdb"),
        redis_rdb_of(&mut base_db),
    )
    .unwrap();
    std::fs::write(aof_dir.join("appendonly.aof.1.incr.aof"), incr).unwrap();
    std::fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        "file appendonly.aof.1.base.rdb seq 1 type b\n\
         file appendonly.aof.0.incr.aof seq 1 type h\n\
         file appendonly.aof.1.incr.aof seq 1 type i\n",
    )
    .unwrap();
}

fn redis7_incr_sample() -> Vec<u8> {
    let mut incr = Vec::new();
    incr.extend_from_slice(b"#TS:1700000000\r\n");
    incr.extend_from_slice(&resp_argv(&[b"MULTI".as_slice()]));
    incr.extend_from_slice(&resp_argv(&[b"SET".as_slice(), b"k_tx", b"v_tx"]));
    incr.extend_from_slice(&resp_argv(&[b"EXEC".as_slice()]));
    // Redis applied the second RPUSH to the list it had not yet expired,
    // so the whole list is gone once loaded.
    incr.extend_from_slice(&resp_argv(&[b"RPUSH".as_slice(), b"exp_list", b"foo"]));
    incr.extend_from_slice(&resp_argv(&[b"PEXPIREAT".as_slice(), b"exp_list", b"1000"]));
    incr.extend_from_slice(&resp_argv(&[b"RPUSH".as_slice(), b"exp_list", b"bar"]));
    incr
}

fn load_shards(dir: &Path, n: usize) -> ShardDb {
    let mut loaded = ShardDb::new(0);
    for i in 0..n {
        replay_aof(&dir.join(format!("appendonly-{}.aof", i)), &mut loaded).unwrap();
    }
    loaded
}

#[test]
fn test_redis_multipart_aof_manifest_and_past_pexpireat_replay() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-mp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    write_redis7_aof_dir(&dir, &redis7_incr_sample());

    assert_eq!(reshard_aof_dir(&dir, 2, 0).unwrap(), None);
    let mut loaded = load_shards(&dir, 2);
    assert_eq!(loaded.get(b"k_base"), Some(Bytes::from_static(b"v_base")));
    assert_eq!(loaded.get(b"k_tx"), Some(Bytes::from_static(b"v_tx")));
    assert_eq!(loaded.llen(b"exp_list").unwrap(), 0);
    // The expired list was left out of the import, not kept until accessed.
    assert_eq!(loaded.table.dbsize(), 2);
    // The import flag is per-thread and was reset.
    assert!(!crate::connection::REPLAYING_WRITES.get());

    // A restart with unchanged Redis files keeps rudis's own writes.
    let shard0 = dir.join("appendonly-0.aof");
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&shard0)
        .unwrap();
    std::io::Write::write_all(
        &mut f,
        &resp_argv(&[b"SET".as_slice(), b"after_import", b"1"]),
    )
    .unwrap();
    drop(f);
    assert_eq!(reshard_aof_dir(&dir, 2, 0).unwrap(), None);
    let mut loaded = load_shards(&dir, 2);
    assert_eq!(loaded.get(b"after_import"), Some(Bytes::from_static(b"1")));

    // A reshard keeps the record of what was imported.
    assert_eq!(reshard_aof_dir(&dir, 3, 0).unwrap(), Some(2));
    assert!(read_aof_shards_manifest_ext_crc(&dir).is_some());
    assert_eq!(reshard_aof_dir(&dir, 3, 0).unwrap(), None);
    let mut loaded = load_shards(&dir, 3);
    assert_eq!(loaded.get(b"after_import"), Some(Bytes::from_static(b"1")));

    // Removing the Redis files keeps the imported data.
    std::fs::remove_dir_all(dir.join("appendonlydir")).unwrap();
    assert_eq!(reshard_aof_dir(&dir, 3, 0).unwrap(), None);
    let mut loaded = load_shards(&dir, 3);
    assert_eq!(loaded.get(b"k_base"), Some(Bytes::from_static(b"v_base")));
    assert_eq!(loaded.get(b"after_import"), Some(Bytes::from_static(b"1")));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_truncated_redis_aof_is_not_reimported_over_later_writes() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-trunc-import-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut incr = Vec::new();
    for _ in 0..5 {
        incr.extend_from_slice(&resp_argv(&[b"INCR".as_slice(), b"foo"]));
    }
    // A torn final write, cut off by aof-load-truncated on import.
    let torn = resp_argv(&[b"INCR".as_slice(), b"foo"]);
    incr.extend_from_slice(&torn[..torn.len() - 1]);
    let aof_dir = dir.join("appendonlydir");
    std::fs::create_dir_all(&aof_dir).unwrap();
    std::fs::write(aof_dir.join("appendonly.aof.1.incr.aof"), &incr).unwrap();
    std::fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        "file appendonly.aof.1.incr.aof seq 1 type i\n",
    )
    .unwrap();

    assert_eq!(reshard_aof_dir(&dir, 2, 0).unwrap(), None);
    let mut loaded = load_shards(&dir, 2);
    assert_eq!(loaded.get(b"foo"), Some(Bytes::from_static(b"5")));

    // A write after the import, logged to foo's shard file.
    let shard = crate::router::target_shard(b"foo", 2);
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(dir.join(format!("appendonly-{}.aof", shard)))
        .unwrap();
    std::io::Write::write_all(&mut f, &resp_argv(&[b"INCR".as_slice(), b"foo"])).unwrap();
    drop(f);

    // The restart must keep it: the Redis files are unchanged since the
    // import truncated them, so they are not imported again.
    assert_eq!(reshard_aof_dir(&dir, 2, 0).unwrap(), None);
    let mut loaded = load_shards(&dir, 2);
    assert_eq!(loaded.get(b"foo"), Some(Bytes::from_static(b"6")));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_changed_redis_aof_is_reimported_with_a_backup() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-reimport-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let single = dir.join("appendonly.aof");
    std::fs::write(&single, resp_argv(&[b"SET".as_slice(), b"a", b"1"])).unwrap();
    assert_eq!(reshard_aof_dir(&dir, 1, 0).unwrap(), None);
    assert_eq!(
        load_shards(&dir, 1).get(b"a"),
        Some(Bytes::from_static(b"1"))
    );

    std::fs::write(&single, resp_argv(&[b"SET".as_slice(), b"b", b"2"])).unwrap();
    assert_eq!(reshard_aof_dir(&dir, 1, 0).unwrap(), None);
    let mut loaded = load_shards(&dir, 1);
    assert_eq!(loaded.get(b"a"), None);
    assert_eq!(loaded.get(b"b"), Some(Bytes::from_static(b"2")));
    // The previous shard file went to a backup dir, and no marker is left.
    let backups: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("aof-import-backup-")
        })
        .collect();
    assert_eq!(backups.len(), 2, "one per import");
    assert!(!dir.join(AOF_RESHARD_MARKER).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_redis_aof_next_to_unimported_rudis_data_is_refused() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-both-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("appendonly-0.aof"),
        resp_argv(&[b"SET".as_slice(), b"rudis", b"1"]),
    )
    .unwrap();
    std::fs::write(
        dir.join("appendonly.aof"),
        resp_argv(&[b"SET".as_slice(), b"redis", b"1"]),
    )
    .unwrap();
    let err = reshard_aof_dir(&dir, 1, 0).unwrap_err();
    assert!(err.to_string().contains("Refusing to guess"), "{err}");
    // Nothing was touched.
    assert_eq!(
        load_shards(&dir, 1).get(b"rudis"),
        Some(Bytes::from_static(b"1"))
    );

    // Empty rudis files (created at startup) don't count as data.
    std::fs::write(dir.join("appendonly-0.aof"), b"").unwrap();
    assert_eq!(reshard_aof_dir(&dir, 1, 0).unwrap(), None);
    assert_eq!(
        load_shards(&dir, 1).get(b"redis"),
        Some(Bytes::from_static(b"1"))
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_redis_aof_manifest_parsing() {
    assert_eq!(
        crate::aof_manifest::split_args(r#"file "a b.aof" seq 1 type 'i'"#).unwrap(),
        ["file", "a b.aof", "seq", "1", "type", "i"]
    );
    assert_eq!(
        crate::aof_manifest::split_args(r#"file "q\"\x41" seq 2"#).unwrap(),
        ["file", "q\"A", "seq", "2"]
    );
    assert!(crate::aof_manifest::split_args(r#"file "unterminated"#).is_none());
    assert!(crate::aof_manifest::split_args(r#"file "a"b seq 1"#).is_none());

    let dir = std::env::temp_dir().join(format!("rudis-aof-manifest-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let manifest = dir.join("appendonly.aof.manifest");
    for f in ["b.rdb", "i 1.aof", "i2.aof"] {
        std::fs::write(dir.join(f), b"").unwrap();
    }
    // Any key order, quoted names, history entries ignored.
    std::fs::write(
        &manifest,
        "type b seq 1 file b.rdb\n\
         file old.aof seq 1 type h\n\
         file \"i 1.aof\" seq 1 type i\n\
         seq 2 type i file i2.aof\n",
    )
    .unwrap();
    assert_eq!(
        parse_redis_aof_manifest(&manifest).unwrap(),
        [dir.join("b.rdb"), dir.join("i 1.aof"), dir.join("i2.aof")]
    );
    // Paths are rejected.
    std::fs::write(&manifest, "file ../evil.aof seq 1 type i\n").unwrap();
    let err = parse_redis_aof_manifest(&manifest).unwrap_err();
    assert!(err.to_string().contains("just a filename"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_split_shard_files_end_in_db_0() {
    let mut rewritten = resp_argv(&[b"SELECT".as_slice(), b"3"]);
    rewritten.extend_from_slice(&resp_argv(&[b"SET".as_slice(), b"k", b"v"]));
    rewritten.extend_from_slice(&resp_argv(&[b"SELECT".as_slice(), b"0"]));
    let outputs = split_rewritten_aof_to_shards(&rewritten, 2).unwrap();
    // A write the live writer appends afterwards (no SELECT, DB 0).
    let mut db = ShardDb::new(0);
    for mut out in outputs {
        out.extend_from_slice(&resp_argv(&[b"SET".as_slice(), b"later", b"x"]));
        let path = std::env::temp_dir().join(format!(
            "rudis-split-db0-{}-{}.aof",
            std::process::id(),
            db.table.dbsize()
        ));
        std::fs::write(&path, &out).unwrap();
        replay_aof(&path, &mut db).unwrap();
        let _ = std::fs::remove_file(&path);
    }
    assert_eq!(db.get(b"later"), Some(Bytes::from_static(b"x")));
    db.select_db(3);
    assert_eq!(db.get(b"k"), Some(Bytes::from_static(b"v")));
    assert_eq!(db.get(b"later"), None);
}

#[test]
fn test_auto_aof_rewrite_trigger_and_file_sizes() {
    // Redis serverCron: over min-size and grown by >= percentage.
    assert_eq!(
        auto_rewrite_due(100, 1000, 1000, 100),
        None,
        "not over min-size"
    );
    assert_eq!(auto_rewrite_due(100, 1000, 3000, 1500), Some(100));
    assert_eq!(auto_rewrite_due(100, 1000, 2999, 1500), None);
    assert_eq!(auto_rewrite_due(0, 0, u64::MAX, 1), None, "0 disables it");
    // No base yet (e.g. empty at startup) counts as 1 byte.
    assert!(auto_rewrite_due(100, 10, 5000, 0).is_some());

    let dir = std::env::temp_dir().join(format!("rudis-aof-sizes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    assert_eq!(aof_files_size(&dir, 3), 0);
    std::fs::write(dir.join("appendonly-0.aof"), [0u8; 10]).unwrap();
    std::fs::write(dir.join("appendonly-2.aof"), [0u8; 5]).unwrap();
    std::fs::write(dir.join("appendonly-3.aof"), [0u8; 100]).unwrap();
    assert_eq!(
        aof_files_size(&dir, 3),
        15,
        "only this layout's shard files"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_aof_write_errors_refuse_writes_until_a_write_succeeds() {
    // A port no server uses, so its shards' state is this test's alone.
    let port = 65_001;
    assert!(aof_write_misconf(port).is_none());
    let p0 = aof_progress(port, 0);
    let p1 = aof_progress(port, 1);
    p1.record_write(Err(libc::ENOSPC));
    let err = aof_write_misconf(port).expect("writes refused while a shard fails");
    assert!(
        err.starts_with("-MISCONF Errors writing to the AOF file: No space left"),
        "{err}"
    );
    // Another shard succeeding does not clear it; that shard's does.
    p0.record_write(Ok(()));
    assert!(aof_write_misconf(port).is_some());
    p1.record_write(Ok(()));
    assert!(aof_write_misconf(port).is_none());
    // Repeated failures count once (the global fast-path counter).
    p1.record_write(Err(libc::EIO));
    p1.record_write(Err(libc::EIO));
    p1.record_write(Ok(()));
    assert!(aof_write_misconf(port).is_none());
}

#[test]
fn test_failed_chunk_is_retried_not_dropped() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-requeue-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("appendonly-0.aof");
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let progress = aof_progress(65_003, 0);
        let mut w = AofWriter::open(path.clone()).await.unwrap();
        w.set_progress(progress.clone());
        w.append(b"first;");
        let (_file, chunk, off) = w.take_flush_chunk().unwrap();
        w.append(b"second;");
        // The write of `first;` failed (e.g. disk full).
        let failed: std::io::Result<()> = Err(std::io::Error::from_raw_os_error(libc::ENOSPC));
        w.chunk_written(&failed, chunk, off);
        assert!(aof_write_misconf(65_003).is_some());
        assert!(progress.pending());
        // The next write retries it, in order, and clears the error.
        assert!(w.write_pending_sync().unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), b"first;second;");
        assert!(aof_write_misconf(65_003).is_none());
        assert!(!progress.pending());
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_write_through_puts_appends_in_the_file_and_tracks_progress() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-wt-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("appendonly-0.aof");
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let progress = std::sync::Arc::new(AofProgress::default());
        let mut w = AofWriter::open(path.clone()).await.unwrap();
        w.set_progress(progress.clone());
        let aof = std::rc::Rc::new(std::cell::RefCell::new(w));
        assert!(!progress.pending());
        aof.borrow_mut().append(b"first;");
        assert!(progress.pending(), "an append is pending until written");
        // Another task took a chunk and hasn't written it yet: write_through
        // must wait for it, not just write its own part.
        let (file, chunk, off) = aof.borrow_mut().take_flush_chunk().unwrap();
        aof.borrow_mut().append(b"second;");
        let done = std::rc::Rc::new(std::cell::Cell::new(false));
        let (a, d) = (aof.clone(), done.clone());
        let writer = monoio::spawn(async move {
            AofWriter::write_through(&a).await.unwrap();
            d.set(true);
        });
        monoio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(
            !done.get(),
            "returned before the in-flight chunk was written"
        );
        let (res, buf) = file.write_all_at(chunk, off).await;
        aof.borrow_mut().chunk_written(&res, buf, off);
        res.unwrap();
        writer.await;
        assert!(!progress.pending());
        // No fsync needed: the bytes are in the file for any reader.
        assert_eq!(std::fs::read(&path).unwrap(), b"first;second;");
        // Nothing pending: returns at once, still nothing pending.
        AofWriter::write_through(&aof).await.unwrap();
        assert!(!progress.pending());
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_aof_enabling_flag_is_per_server() {
    assert!(!aof_enabling(41902));
    set_aof_enabling(41902, true);
    assert!(aof_enabling(41902) && !aof_enabling(41903));
    set_aof_enabling(41902, false);
    assert!(!aof_enabling(41902));
}

#[test]
fn test_aof_slot_swaps_the_writer_for_every_holder() {
    let slot = AofSlot::default();
    let other_holder = slot.clone();
    assert!(!slot.is_on() && other_holder.get().is_none());
    let w = std::rc::Rc::new(std::cell::RefCell::new(AofWriter::new_in_memory()));
    slot.set(Some(w.clone()));
    assert!(other_holder.is_on() && other_holder.holds(&w));
    let w2 = std::rc::Rc::new(std::cell::RefCell::new(AofWriter::new_in_memory()));
    assert!(!other_holder.holds(&w2));
    other_holder.set(None);
    assert!(!slot.is_on() && !slot.holds(&w));
}

/// WAITAOF's local copy: appended bytes count as fsynced only once an
/// fsync covered them, not when written to the kernel.
#[test]
fn test_fsynced_tracks_only_fsynced_appends() {
    use std::sync::atomic::Ordering::Acquire;
    let dir = std::env::temp_dir().join(format!("rudis-aof-fsynced-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("appendonly-0.aof");
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let progress = std::sync::Arc::new(AofProgress::default());
        let mut w = AofWriter::open(path.clone()).await.unwrap();
        w.set_progress(progress.clone());
        let aof = std::rc::Rc::new(std::cell::RefCell::new(w));
        aof.borrow_mut().append(b"first;");
        AofWriter::write_through(&aof).await.unwrap();
        assert_eq!(progress.written.load(Acquire), 6);
        assert_eq!(progress.fsynced.load(Acquire), 0, "written is not fsynced");
        // The everysec fsync covers what was written when it started.
        let upto = aof.borrow().written_total();
        aof.borrow_mut().append(b"second;");
        aof.borrow().mark_fsynced(upto);
        assert_eq!(progress.fsynced.load(Acquire), 6);
        // sync_durable covers everything appended before it.
        AofWriter::sync_durable(&aof).await.unwrap();
        assert_eq!(progress.fsynced.load(Acquire), 13);
        // Never goes back.
        aof.borrow().mark_fsynced(3);
        assert_eq!(progress.fsynced.load(Acquire), 13);
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_sync_durable_waits_for_in_flight_chunks() {
    let dir = std::env::temp_dir().join(format!("rudis-aof-durable-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("appendonly-0.aof");
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let aof = std::rc::Rc::new(std::cell::RefCell::new(
            AofWriter::open(path.clone()).await.unwrap(),
        ));
        aof.borrow_mut().append(b"first;");
        // Another task took this chunk and hasn't written it yet.
        let (file, chunk, off) = aof.borrow_mut().take_flush_chunk().unwrap();
        aof.borrow_mut().append(b"second;");
        let done = std::rc::Rc::new(std::cell::Cell::new(false));
        let (a, d) = (aof.clone(), done.clone());
        let syncer = monoio::spawn(async move {
            AofWriter::sync_durable(&a).await.unwrap();
            d.set(true);
        });
        monoio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(
            !done.get(),
            "returned before the in-flight chunk was written"
        );
        let (res, buf) = file.write_all_at(chunk, off).await;
        aof.borrow_mut().chunk_written(&res, buf, off);
        res.unwrap();
        syncer.await;
        assert!(done.get());
        assert_eq!(std::fs::read(&path).unwrap(), b"first;second;");
        {
            let w = aof.borrow();
            assert_eq!((w.durable, w.inflight), (w.offset, 0));
        }
        // Nothing new: covered by the last fsync.
        AofWriter::sync_durable(&aof).await.unwrap();
    });
    let _ = std::fs::remove_dir_all(&dir);
}
