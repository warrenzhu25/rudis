use super::{parse_cluster_slot, parse_cluster_slot_range};

#[test]
fn test_cluster_slot_args_are_checked_as_in_redis() {
    assert_eq!(parse_cluster_slot(b"16383"), Ok(16383));
    for bad in [&b"aaa"[..], b"-1000", b"16384", b"70000"] {
        assert_eq!(
            parse_cluster_slot(bad).unwrap_err(),
            "Invalid or out of range slot"
        );
    }
    assert_eq!(parse_cluster_slot_range(b"3020", b"3030"), Ok((3020, 3030)));
    assert_eq!(
        parse_cluster_slot_range(b"3030", b"3025").unwrap_err(),
        "start slot number 3030 is greater than end slot number 3025"
    );
}

use super::*;

/// TIER SNAPSHOT / BACKUP were removed; the other subcommands remain.
/// `BGSAVE` takes only `SCHEDULE` (any case), as in Redis; anything
/// else is a syntax error rather than ignored.
#[test]
fn test_bgsave_parses_schedule_and_rejects_other_args() {
    let parse = |args: &[&str]| {
        let mut frame = format!("*{}\r\n", args.len());
        for a in args {
            frame.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
        }
        parse_command(&mut BytesMut::from(frame.as_str()))
    };
    assert!(matches!(
        parse(&["BGSAVE"]),
        Ok(Some(Command::Bgsave { schedule: false }))
    ));
    assert!(matches!(
        parse(&["bgsave", "schedule"]),
        Ok(Some(Command::Bgsave { schedule: true }))
    ));
    for bad in [&["BGSAVE", "NOW"][..], &["BGSAVE", "SCHEDULE", "SCHEDULE"]] {
        match parse(bad) {
            Err(e) => assert_eq!(e, "syntax error"),
            other => panic!("{bad:?} parsed: {other:?}"),
        }
    }
}

#[test]
fn test_tier_snapshot_is_an_unknown_subcommand() {
    let parse = |args: &[&str]| {
        let mut frame = format!("*{}\r\n", args.len());
        for a in args {
            frame.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
        }
        parse_command(&mut BytesMut::from(frame.as_str()))
    };
    for sub in ["SNAPSHOT", "BACKUP"] {
        match parse(&["TIER", sub, "/tmp/x"]) {
            Err(e) => assert!(e.contains("unknown subcommand"), "{e}"),
            other => panic!("TIER {sub} parsed: {other:?}"),
        }
    }
    assert!(matches!(
        parse(&["TIER", "GC"]),
        Ok(Some(Command::Tier(TierSubcommand::Gc)))
    ));
}

#[test]
fn test_shutdown_flags_parse_like_redis() {
    let parse = |args: &[&str]| {
        let mut frame = format!("*{}\r\n", args.len());
        for a in args {
            frame.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
        }
        parse_command(&mut BytesMut::from(frame.as_str()))
    };
    assert!(matches!(
        parse(&["SHUTDOWN", "nosave", "NOW", "FORCE"]),
        Ok(Some(Command::Shutdown {
            save: Some(false),
            now: true,
            force: true,
            abort: false
        }))
    ));
    assert!(matches!(
        parse(&["SHUTDOWN", "ABORT"]),
        Ok(Some(Command::Shutdown { abort: true, .. }))
    ));
    assert!(matches!(
        parse(&["SHUTDOWN"]),
        Ok(Some(Command::Shutdown {
            save: None,
            now: false,
            force: false,
            abort: false
        }))
    ));
    for bad in [
        &["SHUTDOWN", "SAVE", "NOSAVE"][..],
        &["SHUTDOWN", "ABORT", "NOW"],
        &["SHUTDOWN", "NOSAVE", "ABORT"],
        &["SHUTDOWN", "BOGUS"],
    ] {
        assert_eq!(parse(bad).unwrap_err(), "syntax error", "{bad:?}");
    }
}

#[test]
fn test_failover_and_psync_failover_parse_like_redis() {
    let parse = |args: &[&str]| {
        let mut frame = format!("*{}\r\n", args.len());
        for a in args {
            frame.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
        }
        parse_command(&mut BytesMut::from(frame.as_str()))
    };
    let req = |args: &[&str]| match parse(args) {
        Ok(Some(Command::Failover { abort, request })) => Ok((abort, request)),
        Ok(other) => panic!("{other:?}"),
        Err(e) => Err(e),
    };
    let r = req(&[
        "FAILOVER", "TO", "10.0.0.1", "6380", "FORCE", "TIMEOUT", "500",
    ])
    .unwrap();
    assert!(!r.0);
    assert_eq!(r.1.target, Some(("10.0.0.1".to_string(), 6380)));
    assert!(r.1.force);
    assert_eq!(r.1.timeout_ms, 500);
    assert!(req(&["FAILOVER", "ABORT"]).unwrap().0);
    assert_eq!(req(&["FAILOVER"]).unwrap().1, Default::default());
    assert_eq!(
        req(&["FAILOVER", "TIMEOUT", "0"]).unwrap_err(),
        "FAILOVER timeout must be greater than 0"
    );
    assert_eq!(
        req(&["FAILOVER", "TIMEOUT", "x"]).unwrap_err(),
        "value is not an integer or out of range"
    );
    assert_eq!(
        req(&["FAILOVER", "FORCE", "FORCE"]).unwrap_err(),
        "syntax error"
    );
    assert_eq!(
        req(&["FAILOVER", "ABORT", "FORCE"]).unwrap_err(),
        "syntax error"
    );
    assert_eq!(req(&["FAILOVER", "TO", "h"]).unwrap_err(), "syntax error");
    assert!(matches!(
        parse(&["PSYNC", "abc", "10", "FAILOVER"]),
        Ok(Some(Command::Psync {
            offset: 10,
            failover: true,
            ..
        }))
    ));
    assert!(matches!(
        parse(&["PSYNC", "abc", "10"]),
        Ok(Some(Command::Psync {
            failover: false,
            ..
        }))
    ));
    assert!(parse(&["PSYNC", "abc", "10", "NOPE"]).is_err());
}

#[test]
fn test_wait_timeout_is_validated_like_redis() {
    let parse = |args: &[&str]| {
        let mut frame = format!("*{}\r\n", args.len());
        for a in args {
            frame.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
        }
        parse_command(&mut BytesMut::from(frame.as_str()))
    };
    assert!(matches!(
        parse(&["WAIT", "1", "5000"]),
        Ok(Some(Command::Wait {
            numreplicas: 1,
            timeout: 5000
        }))
    ));
    let err = |args: &[&str]| parse(args).unwrap_err();
    assert!(err(&["WAIT", "2", "9223372036854775808"]).contains("out of range"));
    assert_eq!(
        err(&["WAIT", "2", "9223372036854775807"]),
        "timeout is out of range"
    );
    assert_eq!(err(&["WAIT", "2", "-1"]), "timeout is negative");
    assert_eq!(err(&["WAITAOF", "0", "0", "-5"]), "timeout is negative");
}

/// Deterministic byte-level mutator shared by the parser fuzz tests.
/// `RUDIS_FUZZ_ITERS` raises the iteration count for longer local runs.
struct Mutator(u64);

impl Mutator {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }

    fn mutate(&mut self, input: &[u8]) -> Vec<u8> {
        const NUMBERS: &[&[u8]] = &[
            b"-1",
            b"0",
            b"-9223372036854775808",
            b"9223372036854775807",
            b"18446744073709551616",
            b"4294967296",
            b"536870912",
            b"99999999999999999999999",
        ];
        let mut v = input.to_vec();
        for _ in 0..=self.below(4) {
            let len = v.len();
            match self.below(8) {
                0 if len > 0 => {
                    let i = self.below(len);
                    v[i] ^= 1 << self.below(8);
                }
                1 if len > 0 => {
                    let i = self.below(len);
                    v[i] = [b'\r', b'\n', b'*', b'$', b'-', b' ', 0, 0xFF][self.below(8)];
                }
                2 => {
                    let i = self.below(len + 1);
                    let b = self.next() as u8;
                    v.insert(i, b);
                }
                3 if len > 0 => {
                    let i = self.below(len);
                    let j = (i + 1 + self.below(8)).min(len);
                    v.drain(i..j);
                }
                4 if len > 0 => v.truncate(self.below(len)),
                5 if len > 0 => {
                    let i = self.below(len);
                    let j = (i + 1 + self.below(16)).min(len);
                    let chunk = v[i..j].to_vec();
                    let at = self.below(v.len() + 1);
                    v.splice(at..at, chunk);
                }
                _ => {
                    // Replace a run of digits with a hostile number.
                    let digits: Vec<usize> = (0..len).filter(|&i| v[i].is_ascii_digit()).collect();
                    if let Some(&start) = digits.get(self.below(digits.len())) {
                        let mut end = start;
                        while end < len && v[end].is_ascii_digit() {
                            end += 1;
                        }
                        let n = NUMBERS[self.below(NUMBERS.len())];
                        v.splice(start..end, n.iter().copied());
                    }
                }
            }
        }
        v
    }
}

fn fuzz_iters(default: usize) -> usize {
    std::env::var("RUDIS_FUZZ_ITERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

/// Parses `buf` to exhaustion. Every `Ok(Some)` must consume input
/// (otherwise the connection loop would spin), and the parser must not
/// panic. Returns the commands and whether parsing ended in an error.
fn parse_all(buf: &mut BytesMut, out: &mut Vec<String>) -> bool {
    loop {
        let before = buf.len();
        match parse_command(buf) {
            Ok(Some(cmd)) => {
                assert!(buf.len() < before, "parsed {cmd:?} without consuming input");
                out.push(format!("{cmd:?}"));
            }
            Ok(None) => return false,
            Err(_) => return true,
        }
    }
}

/// Untrusted client bytes through the framer (RESP arrays, inline and
/// memcached text): no panics, no zero-progress loops, and feeding the
/// same bytes in two pieces yields the same commands as all at once.
#[test]
fn test_parse_command_byte_fuzz() {
    let mut many = b"*20\r\n$4\r\nMSET\r\n".to_vec();
    for i in 0..19 {
        many.extend_from_slice(format!("$2\r\nk{}\r\n", i % 10).as_bytes());
    }
    let corpus: Vec<Vec<u8>> = vec![
        b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n".to_vec(),
        b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n*2\r\n$3\r\nDEL\r\n$1\r\nk\r\n".to_vec(),
        b"SET a b\r\nGET a\r\nPING\r\n".to_vec(),
        b"set k 0 0 5\r\nhello\r\nget k\r\ndelete k\r\n".to_vec(),
        b"add k 1 60 3 noreply\r\nabc\r\nreplace k 0 0 0\r\n\r\ngets k j\r\n".to_vec(),
        b"set k 0 0 4294967295\r\nx\r\nset k 0 0 -1\r\n\r\n".to_vec(),
        b"replace k 0 0 3\r\nab\r\nset k 0 0 2\tnoreply\r\nhi\r\n".to_vec(),
        b"*5\r\n$4\r\nMSET\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n".to_vec(),
        b"*-1\r\n*0\r\n\r\n*1\r\n$4\r\nPING\r\n".to_vec(),
        b"*4\r\n$4\r\nZADD\r\n$1\r\nz\r\n$3\r\ninf\r\n$1\r\nm\r\n".to_vec(),
        many,
    ];
    let mut m = Mutator(0x2545_F491_4F6C_DD1D);
    for iter in 0..fuzz_iters(20_000) {
        let input = m.mutate(&corpus[iter % corpus.len()]);
        let split = m.below(input.len() + 1);
        let res = std::panic::catch_unwind(|| {
            let mut whole = Vec::new();
            let whole_err = parse_all(&mut BytesMut::from(&input[..]), &mut whole);

            let mut pieces = Vec::new();
            let mut buf = BytesMut::from(&input[..split]);
            let mut piece_err = parse_all(&mut buf, &mut pieces);
            if !piece_err {
                buf.extend_from_slice(&input[split..]);
                piece_err = parse_all(&mut buf, &mut pieces);
            }
            if !whole_err && !piece_err {
                assert_eq!(whole, pieces, "split at {split} changed the parse");
            }
        });
        assert!(
            res.is_ok(),
            "parser panicked on {:?}",
            String::from_utf8_lossy(&input)
        );
    }
}

#[test]
fn test_migrate_is_allowed_over_maxmemory() {
    let mut buf = BytesMut::from("MIGRATE 127.0.0.1 6380 k 0 5000\r\n");
    let migrate = parse_command(&mut buf).unwrap().unwrap();
    assert!(migrate.allows_oom());
    let mut buf = BytesMut::from("SET k v\r\n");
    assert!(!parse_command(&mut buf).unwrap().unwrap().allows_oom());
}

/// Redis' `denyoom` flag decides: writes that only free memory run
/// over `maxmemory`, writes that may grow it do not.
#[test]
fn test_allows_oom_follows_denyoom() {
    let allows = |line: &str| {
        let mut buf = BytesMut::from(format!("{line}\r\n").as_str());
        parse_command(&mut buf).unwrap().unwrap().allows_oom()
    };
    for line in [
        "DEL k",
        "UNLINK k",
        "FLUSHALL",
        "FLUSHDB",
        "EXPIRE k 10",
        "PERSIST k",
        "LPOP k",
        "SREM k m",
        "HDEL k f",
        "ZREM k m",
        "XDEL k 1-1",
        "FUNCTION FLUSH",
        "FUNCTION DELETE lib",
        "SCRIPT FLUSH",
    ] {
        assert!(allows(line), "{line} must run over maxmemory");
    }
    for line in [
        "SET k v",
        "LPUSH k v",
        "HSET k f v",
        "SADD k m",
        "ZADD k 1 m",
        "XADD k * f v",
        "INCR k",
        "APPEND k v",
        "RESTORE k 0 x",
        "FUNCTION LOAD x",
        "FUNCTION RESTORE x",
    ] {
        assert!(!allows(line), "{line} must be refused over maxmemory");
    }
}

#[test]
fn test_is_write_command_follows_command_table() {
    let parse = |line: &str| {
        let mut buf = BytesMut::from(format!("{line}\r\n").as_str());
        parse_command(&mut buf).unwrap().unwrap()
    };
    for line in [
        "SET k v",
        "SETBIT k 0 1",
        "BITFIELD k SET i5 0 1",
        "SETRANGE k 0 x",
        "BITOP AND d a b",
        "RENAME a b",
        "COPY a b",
        "PFADD h a",
        "GEOADD g 1 2 m",
        "LINSERT l BEFORE a b",
        "RPOPLPUSH a b",
        "SINTERSTORE d a b",
        "HINCRBY h f 1",
        "SORT l STORE d",
        "GEORADIUS g 0 0 1 km STORE d",
        "JSON.SET j $ 1",
        "BF.ADD b x",
    ] {
        assert!(parse(line).is_write_command(), "{line}");
    }
    for line in [
        "GET k",
        "GETBIT k 0",
        "PFCOUNT h",
        "SMEMBERS s",
        "PING",
        "INFO",
        "SORT_RO l",
        "GEORADIUS_RO g 0 0 1 km",
        "BITFIELD_RO k GET i5 0",
        "JSON.GET j",
        "BF.EXISTS b x",
        "SEMANTIC.GET ns VECTOR 2 0.1 0.2",
        "FT._LIST",
    ] {
        assert!(!parse(line).is_write_command(), "{line}");
    }
}

#[test]
fn test_resp_get() {
    let mut buf = BytesMut::from("*2\r\n$3\r\nGET\r\n$5\r\nmykey\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Get(Bytes::from_static(b"mykey")));
    assert!(buf.is_empty());
}

#[test]
fn test_hgetex_zero_expire_accepted_negative_rejected() {
    let mut buf = BytesMut::from("HGETEX h PX 0 FIELDS 1 f\r\n");
    match parse_command(&mut buf).unwrap().unwrap() {
        Command::Hgetex { expire, .. } => assert_eq!(expire, HFieldExpireOpt::ExMs(0)),
        other => panic!("unexpected {:?}", other),
    }
    let mut buf = BytesMut::from("HGETEX h EX 0 FIELDS 1 f\r\n");
    assert!(parse_command(&mut buf).unwrap().is_some());
    for opt in ["EX", "PX", "EXAT", "PXAT"] {
        let mut buf = BytesMut::from(format!("HGETEX h {} -1 FIELDS 1 f\r\n", opt).as_str());
        assert_eq!(
            parse_command(&mut buf).unwrap_err(),
            "ERR invalid expire time in 'hgetex' command"
        );
    }
}

#[test]
fn test_hsetex_zero_expire_accepted_negative_rejected() {
    for opt in ["EX", "PX", "EXAT", "PXAT"] {
        let mut buf = BytesMut::from(format!("HSETEX h {} 0 FIELDS 1 f v\r\n", opt).as_str());
        assert!(
            matches!(parse_command(&mut buf), Ok(Some(Command::Hsetex { .. }))),
            "{opt} 0"
        );
        let mut buf = BytesMut::from(format!("HSETEX h {} -1 FIELDS 1 f v\r\n", opt).as_str());
        assert_eq!(
            parse_command(&mut buf).unwrap_err(),
            "ERR invalid expire time in 'hsetex' command"
        );
    }
}

#[test]
fn test_resp_set_and_put() {
    let mut buf = BytesMut::from("*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Set {
            key: Bytes::from_static(b"mykey"),
            value: Bytes::from_static(b"myvalue"),
            expire_in: None,
            condition: SetCondition::None,
            get: false,
            keepttl: false,
            past_expired: false,
        }
    );
    assert!(buf.is_empty());

    let mut buf = BytesMut::from("*3\r\n$3\r\nPUT\r\n$1\r\nk\r\n$1\r\nv\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Set {
            key: Bytes::from_static(b"k"),
            value: Bytes::from_static(b"v"),
            expire_in: None,
            condition: SetCondition::None,
            get: false,
            keepttl: false,
            past_expired: false,
        }
    );
    assert!(buf.is_empty());

    // SET with EX
    let mut buf =
        BytesMut::from("*5\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n$2\r\nEX\r\n$2\r\n10\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Set {
            key: Bytes::from_static(b"k"),
            value: Bytes::from_static(b"v"),
            expire_in: Some(Duration::from_secs(10)),
            condition: SetCondition::None,
            get: false,
            keepttl: false,
            past_expired: false,
        }
    );
}

#[test]
fn test_inline_commands() {
    let mut buf = BytesMut::from("GET foo\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Get(Bytes::from_static(b"foo")));

    let mut buf = BytesMut::from("SET foo bar\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Set {
            key: Bytes::from_static(b"foo"),
            value: Bytes::from_static(b"bar"),
            expire_in: None,
            condition: SetCondition::None,
            get: false,
            keepttl: false,
            past_expired: false,
        }
    );

    let mut buf = BytesMut::from("EXPIRE foo 60\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Expire {
            key: Bytes::from_static(b"foo"),
            duration: Duration::from_secs(60),
            opts: ExpireOptions::default(),
        }
    );

    let mut buf = BytesMut::from("EXPIRE foo 60 NX\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Expire {
            key: Bytes::from_static(b"foo"),
            duration: Duration::from_secs(60),
            opts: ExpireOptions {
                nx: true,
                ..Default::default()
            },
        }
    );

    let mut buf = BytesMut::from("EXPIRE foo 60 LT GT\r\n");
    assert!(parse_command(&mut buf).is_err());

    let mut buf = BytesMut::from("TTL foo\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Ttl(Bytes::from_static(b"foo"), false));
}

#[test]
fn test_resp_hash_commands() {
    let mut buf = BytesMut::from("HSET myhash f1 v1 f2 v2\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Hset {
            key: Bytes::from_static(b"myhash"),
            fields: smallvec![
                (Bytes::from_static(b"f1"), Bytes::from_static(b"v1")),
                (Bytes::from_static(b"f2"), Bytes::from_static(b"v2")),
            ],
        }
    );

    let mut buf = BytesMut::from("HGET myhash f1\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Hget {
            key: Bytes::from_static(b"myhash"),
            field: Bytes::from_static(b"f1"),
        }
    );

    let mut buf = BytesMut::from("HMGET myhash f1 f2\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Hmget {
            key: Bytes::from_static(b"myhash"),
            fields: vec![Bytes::from_static(b"f1"), Bytes::from_static(b"f2")],
        }
    );

    let mut buf = BytesMut::from("HDEL myhash f1\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Hdel {
            key: Bytes::from_static(b"myhash"),
            fields: smallvec![Bytes::from_static(b"f1")],
        }
    );

    let mut buf = BytesMut::from("HEXISTS myhash f1\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Hexists {
            key: Bytes::from_static(b"myhash"),
            field: Bytes::from_static(b"f1"),
        }
    );

    let mut buf = BytesMut::from("HLEN myhash\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Hlen(Bytes::from_static(b"myhash")));

    let mut buf = BytesMut::from("HGETALL myhash\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Hgetall(Bytes::from_static(b"myhash")));
}

#[test]
fn test_resp_keyspace_and_transactions() {
    // KEYS
    let mut buf = BytesMut::from("KEYS user:*\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Keys(Bytes::from_static(b"user:*"))
    );

    // SCAN
    let mut buf = BytesMut::from("SCAN 123 MATCH pat:* COUNT 50\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Scan {
            cursor: 123,
            pattern: Some(Bytes::from_static(b"pat:*")),
            count: Some(50),
            key_type: None,
        }
    );

    // RANDOMKEY
    let mut buf = BytesMut::from("RANDOMKEY\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Randomkey
    );

    // EXPIRETIME & PEXPIRETIME
    let mut buf = BytesMut::from("EXPIRETIME k1\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Expiretime(Bytes::from_static(b"k1"), false)
    );
    let mut buf = BytesMut::from("PEXPIRETIME k1\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Expiretime(Bytes::from_static(b"k1"), true)
    );

    // MULTI, EXEC, DISCARD
    let mut buf = BytesMut::from("MULTI\r\n");
    assert_eq!(parse_command(&mut buf).unwrap().unwrap(), Command::Multi);
    let mut buf = BytesMut::from("EXEC\r\n");
    assert_eq!(parse_command(&mut buf).unwrap().unwrap(), Command::Exec);
    let mut buf = BytesMut::from("DISCARD\r\n");
    assert_eq!(parse_command(&mut buf).unwrap().unwrap(), Command::Discard);
}

#[test]
fn test_resp_bitmaps_and_hll() {
    // SETBIT
    let mut buf = BytesMut::from("SETBIT mykey 10 1\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Setbit {
            key: Bytes::from_static(b"mykey"),
            offset: 10,
            value: 1,
        }
    );

    // GETBIT
    let mut buf = BytesMut::from("GETBIT mykey 10\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Getbit {
            key: Bytes::from_static(b"mykey"),
            offset: 10,
        }
    );

    // BITCOUNT
    let mut buf = BytesMut::from("BITCOUNT mykey 0 5\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Bitcount {
            key: Bytes::from_static(b"mykey"),
            start: Some(0),
            end: Some(5),
            is_bit: false,
        }
    );

    // BITPOS
    let mut buf = BytesMut::from("BITPOS mykey 1 2 4\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Bitpos {
            key: Bytes::from_static(b"mykey"),
            bit: 1,
            start: Some(2),
            end: Some(4),
            is_bit: false,
        }
    );

    // BITOP
    let mut buf = BytesMut::from("BITOP AND dest k1 k2\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Bitop {
            op: "AND".to_string(),
            destkey: Bytes::from_static(b"dest"),
            srckeys: vec![Bytes::from_static(b"k1"), Bytes::from_static(b"k2")],
        }
    );

    // PFADD
    let mut buf = BytesMut::from("PFADD hll elem1 elem2\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Pfadd {
            key: Bytes::from_static(b"hll"),
            elements: vec![Bytes::from_static(b"elem1"), Bytes::from_static(b"elem2")],
        }
    );

    // PFCOUNT
    let mut buf = BytesMut::from("PFCOUNT hll1 hll2\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Pfcount {
            keys: vec![Bytes::from_static(b"hll1"), Bytes::from_static(b"hll2")],
        }
    );

    // PFMERGE
    let mut buf = BytesMut::from("PFMERGE dest hll1 hll2\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Pfmerge {
            destkey: Bytes::from_static(b"dest"),
            srckeys: vec![Bytes::from_static(b"hll1"), Bytes::from_static(b"hll2")],
        }
    );
}

#[test]
fn test_resp_dump_and_restore() {
    // DUMP
    let mut buf = BytesMut::from("DUMP mykey\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Dump(Bytes::from_static(b"mykey"))
    );

    // RESTORE
    let mut buf = BytesMut::from("*4\r\n$7\r\nRESTORE\r\n$5\r\nmykey\r\n$1\r\n0\r\n$4\r\ndata\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Restore {
            key: Bytes::from_static(b"mykey"),
            ttl_ms: 0,
            serialized: Bytes::from_static(b"data"),
            replace: false,
            absttl: false,
            asking: false,
            idletime: None,
            freq: None,
        }
    );

    // RESTORE with REPLACE and ABSTTL
    let mut buf = BytesMut::from(
        "*6\r\n$7\r\nRESTORE\r\n$5\r\nmykey\r\n$4\r\n1000\r\n$4\r\ndata\r\n$7\r\nREPLACE\r\n$6\r\nABSTTL\r\n",
    );
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Restore {
            key: Bytes::from_static(b"mykey"),
            ttl_ms: 1000,
            serialized: Bytes::from_static(b"data"),
            replace: true,
            absttl: true,
            asking: false,
            idletime: None,
            freq: None,
        }
    );

    // RESTORE-ASKING
    let mut buf = BytesMut::from(
        "*5\r\n$14\r\nRESTORE-ASKING\r\n$5\r\nmykey\r\n$1\r\n0\r\n$4\r\ndata\r\n$7\r\nREPLACE\r\n",
    );
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Restore {
            key: Bytes::from_static(b"mykey"),
            ttl_ms: 0,
            serialized: Bytes::from_static(b"data"),
            replace: true,
            absttl: false,
            asking: true,
            idletime: None,
            freq: None,
        }
    );
}

#[test]
fn test_resp_streams() {
    // XADD with auto ID
    let mut buf = BytesMut::from("XADD s1 * field1 val1\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Xadd {
            key: Bytes::from_static(b"s1"),
            nomkstream: false,
            maxlen: None,
            minid: None,
            approx: false,
            trim_strategy: crate::table::StreamTrimStrategy::KeepRef,
            idmp: None,
            id: crate::table::StreamAddId::Auto,
            fields: Box::new(vec![(
                Bytes::from_static(b"field1"),
                Bytes::from_static(b"val1"),
            )]),
            limit: None,
        }
    );

    // XADD with NOMKSTREAM and MAXLEN
    let mut buf = BytesMut::from("XADD s1 NOMKSTREAM MAXLEN ~ 1000 100-0 f1 v1\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Xadd {
            key: Bytes::from_static(b"s1"),
            nomkstream: true,
            maxlen: Some(1000),
            minid: None,
            approx: true,
            trim_strategy: crate::table::StreamTrimStrategy::KeepRef,
            idmp: None,
            id: crate::table::StreamAddId::Explicit(crate::table::StreamId::new(100, 0)),
            fields: Box::new(vec![(Bytes::from_static(b"f1"), Bytes::from_static(b"v1"))]),
            limit: None,
        }
    );

    // XLEN
    let mut buf = BytesMut::from("XLEN s1\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Xlen(Bytes::from_static(b"s1"))
    );

    // XRANGE
    let mut buf = BytesMut::from("XRANGE s1 - + COUNT 10\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Xrange {
            key: Bytes::from_static(b"s1"),
            start: "-".to_string(),
            end: "+".to_string(),
            count: Some(10),
        }
    );

    // XREVRANGE
    let mut buf = BytesMut::from("XREVRANGE s1 + - COUNT 5\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Xrevrange {
            key: Bytes::from_static(b"s1"),
            end: "+".to_string(),
            start: "-".to_string(),
            count: Some(5),
        }
    );

    // XREAD
    let mut buf = BytesMut::from("XREAD COUNT 2 STREAMS s1 s2 0-0 $\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Xread {
            count: Some(2),
            maxcount: None,
            maxsize: None,
            block_ms: None,
            keys: vec![Bytes::from_static(b"s1"), Bytes::from_static(b"s2")],
            ids: vec!["0-0".to_string(), "$".to_string()],
        }
    );

    // XDEL
    let mut buf = BytesMut::from("XDEL s1 100-1 100-2\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Xdel {
            key: Bytes::from_static(b"s1"),
            ids: vec![
                crate::table::StreamId::new(100, 1),
                crate::table::StreamId::new(100, 2)
            ],
        }
    );

    // XTRIM
    let mut buf = BytesMut::from("XTRIM s1 MAXLEN = 50\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Xtrim {
            key: Bytes::from_static(b"s1"),
            maxlen: Some(50),
            minid: None,
            approx: false,
            trim_strategy: crate::table::StreamTrimStrategy::KeepRef,
            limit: None,
        }
    );
}

#[test]
fn test_valkey_extended_parsers() {
    // HELLO
    let mut buf = BytesMut::from("HELLO 3 AUTH alice secret SETNAME client1\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Hello {
            proto: Some(3),
            auth: Some(("alice".to_string(), "secret".to_string())),
            setname: Some("client1".to_string()),
        }
    );

    // RESET, TIME, ECHO
    let mut buf = BytesMut::from("RESET\r\n");
    assert_eq!(parse_command(&mut buf).unwrap().unwrap(), Command::Reset);
    let mut buf = BytesMut::from("TIME\r\n");
    assert_eq!(parse_command(&mut buf).unwrap().unwrap(), Command::Time);
    let mut buf = BytesMut::from("ECHO hi\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Echo(Bytes::from_static(b"hi"))
    );

    // HASHES: HINCRBY, HINCRBYFLOAT, HRANDFIELD, HSCAN
    let mut buf = BytesMut::from("HINCRBY h f 5\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Hincrby {
            key: Bytes::from_static(b"h"),
            field: Bytes::from_static(b"f"),
            increment: 5
        }
    );
    let mut buf = BytesMut::from("HINCRBYFLOAT h f 2.5\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Hincrbyfloat {
            key: Bytes::from_static(b"h"),
            field: Bytes::from_static(b"f"),
            increment: 2.5
        }
    );
    let mut buf = BytesMut::from("HRANDFIELD h 3 WITHVALUES\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Hrandfield {
            key: Bytes::from_static(b"h"),
            count: Some(3),
            with_values: true
        }
    );
    let mut buf = BytesMut::from("HSCAN h 0 MATCH pat* COUNT 20\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Hscan {
            key: Bytes::from_static(b"h"),
            cursor: 0,
            pattern: Some(Bytes::from_static(b"pat*")),
            count: Some(20),
            no_values: false,
        }
    );

    // SETS: SMISMEMBER, SRANDMEMBER, SMOVE, SSCAN
    let mut buf = BytesMut::from("SMISMEMBER s m1 m2\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Smismember {
            key: Bytes::from_static(b"s"),
            members: vec![Bytes::from_static(b"m1"), Bytes::from_static(b"m2")]
        }
    );
    let mut buf = BytesMut::from("SRANDMEMBER s 2\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Srandmember {
            key: Bytes::from_static(b"s"),
            count: Some(2)
        }
    );
    let mut buf = BytesMut::from("SMOVE s1 s2 m\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Smove {
            source: Bytes::from_static(b"s1"),
            destination: Bytes::from_static(b"s2"),
            member: Bytes::from_static(b"m")
        }
    );
    let mut buf = BytesMut::from("SSCAN s 0\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Sscan {
            key: Bytes::from_static(b"s"),
            cursor: 0,
            pattern: None,
            count: None
        }
    );

    // ZSETS: ZMSCORE, ZRANDMEMBER, ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZREMRANGEBYLEX, ZLEXCOUNT, ZSCAN
    let mut buf = BytesMut::from("ZMSCORE z m1 m2\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Zmscore {
            key: Bytes::from_static(b"z"),
            members: vec![Bytes::from_static(b"m1"), Bytes::from_static(b"m2")]
        }
    );
    let mut buf = BytesMut::from("ZRANDMEMBER z 2 WITHSCORES\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Zrandmember {
            key: Bytes::from_static(b"z"),
            count: Some(2),
            with_scores: true
        }
    );
    let mut buf = BytesMut::from("ZREMRANGEBYRANK z 0 2\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Zremrangebyrank {
            key: Bytes::from_static(b"z"),
            start: 0,
            stop: 2
        }
    );
    let mut buf = BytesMut::from("ZREMRANGEBYSCORE z (1.5 5.0\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Zremrangebyscore {
            key: Bytes::from_static(b"z"),
            min_score: 1.5,
            min_inc: false,
            max_score: 5.0,
            max_inc: true
        }
    );
    let mut buf = BytesMut::from("ZREMRANGEBYLEX z [a (c\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Zremrangebylex {
            key: Bytes::from_static(b"z"),
            min: crate::table::LexBound::Inclusive(Bytes::from_static(b"a")),
            max: crate::table::LexBound::Exclusive(Bytes::from_static(b"c"))
        }
    );
    let mut buf = BytesMut::from("ZLEXCOUNT z - +\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Zlexcount {
            key: Bytes::from_static(b"z"),
            min: crate::table::LexBound::UnboundedMin,
            max: crate::table::LexBound::UnboundedMax
        }
    );
    let mut buf = BytesMut::from("ZSCAN z 0\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Zscan {
            key: Bytes::from_static(b"z"),
            cursor: 0,
            pattern: None,
            count: None
        }
    );

    // LISTS: LTRIM, LSET, LREM, LPOS, LINSERT, LMOVE, BLMOVE
    let mut buf = BytesMut::from("LTRIM l 1 2\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Ltrim {
            key: Bytes::from_static(b"l"),
            start: 1,
            stop: 2
        }
    );
    let mut buf = BytesMut::from("LSET l 0 val\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Lset {
            key: Bytes::from_static(b"l"),
            index: 0,
            element: Bytes::from_static(b"val")
        }
    );
    let mut buf = BytesMut::from("LREM l 2 val\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Lrem {
            key: Bytes::from_static(b"l"),
            count: 2,
            element: Bytes::from_static(b"val")
        }
    );
    let mut buf = BytesMut::from("LPOS l val RANK 2 COUNT 3 MAXLEN 100\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Lpos {
            key: Bytes::from_static(b"l"),
            element: Bytes::from_static(b"val"),
            rank: Some(2),
            count: Some(3),
            maxlen: Some(100)
        }
    );
    let mut buf = BytesMut::from("LINSERT l AFTER p e\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Linsert {
            key: Bytes::from_static(b"l"),
            before: false,
            pivot: Bytes::from_static(b"p"),
            element: Bytes::from_static(b"e")
        }
    );
    let mut buf = BytesMut::from("LMOVE l1 l2 LEFT RIGHT\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Lmove {
            source: Bytes::from_static(b"l1"),
            destination: Bytes::from_static(b"l2"),
            where_from: crate::table::ListDirection::Left,
            where_to: crate::table::ListDirection::Right,
            is_rpoplpush: false,
        }
    );
    let mut buf = BytesMut::from("BLMOVE l1 l2 RIGHT LEFT 1.5\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Blmove {
            source: Bytes::from_static(b"l1"),
            destination: Bytes::from_static(b"l2"),
            where_from: crate::table::ListDirection::Right,
            where_to: crate::table::ListDirection::Left,
            timeout: 1.5,
            is_rpoplpush: false,
        }
    );

    // STRINGS: INCRBYFLOAT, SETRANGE, GETRANGE
    let mut buf = BytesMut::from("INCRBYFLOAT num 1.25\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Incrbyfloat {
            key: Bytes::from_static(b"num"),
            increment: 1.25
        }
    );
    let mut buf = BytesMut::from("SETRANGE k 2 world\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Setrange {
            key: Bytes::from_static(b"k"),
            offset: 2,
            value: Bytes::from_static(b"world")
        }
    );
    let mut buf = BytesMut::from("GETRANGE k 0 -1\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Getrange {
            key: Bytes::from_static(b"k"),
            start: 0,
            end: -1
        }
    );
}

#[test]
fn test_parse_decimal_bytes_and_ascii_uppercase() {
    // Decimal parsing
    assert_eq!(parse_decimal_bytes(b"0"), Some(0));
    assert_eq!(parse_decimal_bytes(b"42"), Some(42));
    assert_eq!(parse_decimal_bytes(b"1048576"), Some(1048576));
    assert_eq!(parse_decimal_bytes(b""), None);
    assert_eq!(parse_decimal_bytes(b"-1"), None);
    assert_eq!(parse_decimal_bytes(b"abc"), None);

    // ASCII uppercase
    let mut buf = [0u8; 64];
    let mut heap = String::new();
    assert_eq!(bytes_to_uppercase_ascii(b"get", &mut buf, &mut heap), "GET");
    assert_eq!(bytes_to_uppercase_ascii(b"SeT", &mut buf, &mut heap), "SET");
    assert_eq!(
        bytes_to_uppercase_ascii(b"mget", &mut buf, &mut heap),
        "MGET"
    );

    // Command parsing through RESP array
    let mut buf = BytesMut::from("*2\r\n$3\r\nget\r\n$3\r\nfoo\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Get(Bytes::from_static(b"foo")));

    let mut buf = BytesMut::from("*3\r\n$3\r\nSET\r\n$3\r\nbar\r\n$3\r\nbaz\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Set { key, value, .. } => {
            assert_eq!(key, Bytes::from_static(b"bar"));
            assert_eq!(value, Bytes::from_static(b"baz"));
        }
        _ => panic!("Expected Set command"),
    }

    // Unknown command
    let mut buf = BytesMut::from("*1\r\n$7\r\nunknown\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Unknown("UNKNOWN".to_string()));
}

#[test]
fn test_fast_parse_rpush_rpop_spop_zpopmin() {
    let k = || Bytes::from_static(b"k");
    for (wire, want) in [
        (
            "*3\r\n$5\r\nrpush\r\n$1\r\nk\r\n$1\r\na\r\n",
            Command::Rpush {
                key: k(),
                values: smallvec![Bytes::from_static(b"a")],
            },
        ),
        (
            "*4\r\n$5\r\nRPUSH\r\n$1\r\nk\r\n$1\r\na\r\n$1\r\nb\r\n",
            Command::Rpush {
                key: k(),
                values: smallvec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
            },
        ),
        (
            "*2\r\n$4\r\nRpOp\r\n$1\r\nk\r\n",
            Command::Rpop {
                key: k(),
                count: None,
            },
        ),
        (
            "*2\r\n$4\r\nspop\r\n$1\r\nk\r\n",
            Command::Spop {
                key: k(),
                count: None,
            },
        ),
        (
            "*2\r\n$7\r\nZPOPMIN\r\n$1\r\nk\r\n",
            Command::Zpopmin {
                key: k(),
                count: None,
            },
        ),
        // With a count, the generic parser still handles them.
        (
            "*3\r\n$4\r\nRPOP\r\n$1\r\nk\r\n$1\r\n2\r\n",
            Command::Rpop {
                key: k(),
                count: Some(2),
            },
        ),
        (
            "*3\r\n$4\r\nSPOP\r\n$1\r\nk\r\n$1\r\n2\r\n",
            Command::Spop {
                key: k(),
                count: Some(2),
            },
        ),
        (
            "*3\r\n$7\r\nzpopmin\r\n$1\r\nk\r\n$1\r\n2\r\n",
            Command::Zpopmin {
                key: k(),
                count: Some(2),
            },
        ),
    ] {
        let mut buf = BytesMut::from(wire);
        assert_eq!(parse_command(&mut buf).unwrap().unwrap(), want, "{wire:?}");
        assert!(buf.is_empty());
    }
    // Arity errors are unchanged.
    let mut buf = BytesMut::from("*2\r\n$5\r\nRPUSH\r\n$1\r\nk\r\n");
    assert!(parse_command(&mut buf).is_err());
    let mut buf = BytesMut::from("*3\r\n$7\r\nZPOPMIN\r\n$1\r\nk\r\n$2\r\n-1\r\n");
    assert!(parse_command(&mut buf).is_err());
}

#[test]
fn test_smallvec_hdel_srem_zrem_touch_parsing() {
    // Single-item forms are stored inline; mixed case takes the same path.
    for (wire, want) in [
        (
            "*3\r\n$4\r\nhdel\r\n$1\r\nh\r\n$2\r\nf1\r\n",
            Command::Hdel {
                key: Bytes::from_static(b"h"),
                fields: smallvec![Bytes::from_static(b"f1")],
            },
        ),
        (
            "*3\r\n$4\r\nSrEm\r\n$1\r\ns\r\n$2\r\nm1\r\n",
            Command::Srem {
                key: Bytes::from_static(b"s"),
                members: smallvec![Bytes::from_static(b"m1")],
            },
        ),
        (
            "*3\r\n$4\r\nZREM\r\n$1\r\nz\r\n$2\r\nm1\r\n",
            Command::Zrem {
                key: Bytes::from_static(b"z"),
                members: smallvec![Bytes::from_static(b"m1")],
            },
        ),
        (
            "*2\r\n$5\r\ntouch\r\n$1\r\nk\r\n",
            Command::Touch(smallvec![Bytes::from_static(b"k")]),
        ),
    ] {
        let mut buf = BytesMut::from(wire);
        let cmd = parse_command(&mut buf).unwrap().unwrap();
        assert_eq!(cmd, want, "{wire:?}");
        let inline = match &cmd {
            Command::Hdel { fields: v, .. }
            | Command::Srem { members: v, .. }
            | Command::Zrem { members: v, .. }
            | Command::Touch(v) => !v.spilled(),
            _ => unreachable!(),
        };
        assert!(inline, "{wire:?} spilled to the heap");
        assert!(buf.is_empty());
    }

    // Multi-item forms keep every item, in order.
    let mut buf =
        BytesMut::from("*5\r\n$4\r\nHDEL\r\n$1\r\nh\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Hdel {
            key: Bytes::from_static(b"h"),
            fields: smallvec![
                Bytes::from_static(b"a"),
                Bytes::from_static(b"b"),
                Bytes::from_static(b"c"),
            ],
        }
    );
    let mut buf = BytesMut::from("*4\r\n$5\r\nTOUCH\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
    assert_eq!(
        parse_command(&mut buf).unwrap().unwrap(),
        Command::Touch(smallvec![
            Bytes::from_static(b"a"),
            Bytes::from_static(b"b"),
            Bytes::from_static(b"c"),
        ])
    );

    // Too few arguments still reach the generic parser's arity error.
    let mut buf = BytesMut::from("*2\r\n$4\r\nSREM\r\n$1\r\ns\r\n");
    assert!(parse_command(&mut buf).is_err());
    let mut buf = BytesMut::from("*1\r\n$5\r\nTOUCH\r\n");
    assert!(parse_command(&mut buf).is_err());
}

#[test]
fn test_smallvec_exists_and_sadd_parsing() {
    // Single-key EXISTS fast path
    let mut buf = BytesMut::from("*2\r\n$6\r\nEXISTS\r\n$4\r\nmyk1\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Exists(keys) => {
            assert_eq!(keys.len(), 1);
            assert!(!keys.spilled());
            assert_eq!(keys[0], Bytes::from_static(b"myk1"));
        }
        _ => panic!("Expected Exists command"),
    }

    // Single-member SADD fast path
    let mut buf = BytesMut::from("*3\r\n$4\r\nSADD\r\n$4\r\nmyk1\r\n$4\r\nmbr1\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Sadd { key, members } => {
            assert_eq!(key, Bytes::from_static(b"myk1"));
            assert_eq!(members.len(), 1);
            assert!(!members.spilled());
            assert_eq!(members[0], Bytes::from_static(b"mbr1"));
        }
        _ => panic!("Expected Sadd command"),
    }

    // Multi-key EXISTS
    let mut buf = BytesMut::from("*3\r\n$6\r\nEXISTS\r\n$2\r\nk1\r\n$2\r\nk2\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Exists(keys) => {
            assert_eq!(keys.len(), 2);
            assert!(keys.spilled());
            assert_eq!(keys[0], Bytes::from_static(b"k1"));
            assert_eq!(keys[1], Bytes::from_static(b"k2"));
        }
        _ => panic!("Expected Exists command"),
    }
}

#[test]
fn test_resp_lrange_zrange_fast_slice_parser() {
    let mut buf = BytesMut::from(
        "*4\r\n$6\r\nLRANGE\r\n$4\r\nmyl1\r\n$1\r\n0\r\n$2\r\n10\r\n*4\r\n$6\r\nZRANGE\r\n$4\r\nmyz1\r\n$1\r\n0\r\n$2\r\n-1\r\n",
    );
    let cmd1 = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd1,
        Command::Lrange {
            key: Bytes::from_static(b"myl1"),
            start: 0,
            stop: 10,
        }
    );
    let cmd2 = parse_command(&mut buf).unwrap().unwrap();
    assert!(buf.is_empty());
    assert_eq!(
        cmd2,
        Command::Zrange {
            key: Bytes::from_static(b"myz1"),
            opts: crate::table::ZRangeOpts {
                start: 0,
                stop: -1,
                ..Default::default()
            },
        }
    );
}

#[test]
fn test_smallvec_del_and_hset_parsing() {
    // Single-key DEL: not spilled
    let mut buf = BytesMut::from("*2\r\n$3\r\nDEL\r\n$4\r\nmyk1\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Del(keys) => {
            assert_eq!(keys.len(), 1);
            assert!(!keys.spilled());
            assert_eq!(keys[0], Bytes::from_static(b"myk1"));
        }
        _ => panic!("Expected Del command"),
    }

    // Single-field HSET: not spilled
    let mut buf = BytesMut::from("*4\r\n$4\r\nHSET\r\n$4\r\nmyh1\r\n$2\r\nf1\r\n$2\r\nv1\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Hset { key, fields } => {
            assert_eq!(key, Bytes::from_static(b"myh1"));
            assert_eq!(fields.len(), 1);
            assert!(!fields.spilled());
            assert_eq!(fields[0].0, Bytes::from_static(b"f1"));
            assert_eq!(fields[0].1, Bytes::from_static(b"v1"));
        }
        _ => panic!("Expected Hset command"),
    }

    // Multi-key DEL: spilled
    let mut buf = BytesMut::from("*3\r\n$3\r\nDEL\r\n$2\r\nk1\r\n$2\r\nk2\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Del(keys) => {
            assert_eq!(keys.len(), 2);
            assert!(keys.spilled());
            assert_eq!(keys[0], Bytes::from_static(b"k1"));
            assert_eq!(keys[1], Bytes::from_static(b"k2"));
        }
        _ => panic!("Expected Del command"),
    }

    // Single-element ZADD: not spilled
    let mut buf = BytesMut::from("*4\r\n$4\r\nZADD\r\n$4\r\nmyz1\r\n$2\r\n10\r\n$2\r\nm1\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Zadd { key, elements, .. } => {
            assert_eq!(key, Bytes::from_static(b"myz1"));
            assert_eq!(elements.len(), 1);
            assert!(!elements.spilled());
            assert_eq!(elements[0].0, 10.0);
            assert_eq!(elements[0].1, Bytes::from_static(b"m1"));
        }
        _ => panic!("Expected Zadd command"),
    }

    // Single-element LPUSH: not spilled
    let mut buf = BytesMut::from("*3\r\n$5\r\nLPUSH\r\n$4\r\nmyl1\r\n$2\r\nv1\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Lpush { key, values } => {
            assert_eq!(key, Bytes::from_static(b"myl1"));
            assert_eq!(values.len(), 1);
            assert!(!values.spilled());
            assert_eq!(values[0], Bytes::from_static(b"v1"));
        }
        _ => panic!("Expected Lpush command"),
    }

    // Fast-path multi-key EXISTS (3 keys):
    let mut buf = BytesMut::from("*4\r\n$6\r\nEXISTS\r\n$2\r\nk1\r\n$2\r\nk2\r\n$2\r\nk3\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Exists(keys) => {
            assert_eq!(keys.len(), 3);
            assert_eq!(keys[0], Bytes::from_static(b"k1"));
            assert_eq!(keys[1], Bytes::from_static(b"k2"));
            assert_eq!(keys[2], Bytes::from_static(b"k3"));
        }
        _ => panic!("Expected Exists command"),
    }

    // Fast-path MGET (3 keys):
    let mut buf = BytesMut::from("*4\r\n$4\r\nMGET\r\n$2\r\nk1\r\n$2\r\nk2\r\n$2\r\nk3\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Mget(keys) => {
            assert_eq!(keys.len(), 3);
            assert_eq!(keys[0], Bytes::from_static(b"k1"));
            assert_eq!(keys[1], Bytes::from_static(b"k2"));
            assert_eq!(keys[2], Bytes::from_static(b"k3"));
        }
        _ => panic!("Expected Mget command"),
    }

    // Fast-path MSET (2 pairs):
    let mut buf =
        BytesMut::from("*5\r\n$4\r\nMSET\r\n$2\r\nk1\r\n$2\r\nv1\r\n$2\r\nk2\r\n$2\r\nv2\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Mset(pairs) => {
            assert_eq!(pairs.len(), 2);
            assert_eq!(pairs[0].0, Bytes::from_static(b"k1"));
            assert_eq!(pairs[0].1, Bytes::from_static(b"v1"));
            assert_eq!(pairs[1].0, Bytes::from_static(b"k2"));
            assert_eq!(pairs[1].1, Bytes::from_static(b"v2"));
        }
        _ => panic!("Expected Mset command"),
    }
}

#[test]
fn test_unlink_readonly_wait_object_commands() {
    // UNLINK
    let mut buf = BytesMut::from("*3\r\n$6\r\nUNLINK\r\n$2\r\nk1\r\n$2\r\nk2\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    match cmd {
        Command::Unlink(keys) => {
            assert_eq!(keys.len(), 2);
            assert_eq!(keys[0], Bytes::from_static(b"k1"));
            assert_eq!(keys[1], Bytes::from_static(b"k2"));
        }
        _ => panic!("Expected Unlink command for UNLINK"),
    }

    // READONLY
    let mut buf = BytesMut::from("*1\r\n$8\r\nREADONLY\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Readonly);

    // READWRITE
    let mut buf = BytesMut::from("*1\r\n$9\r\nREADWRITE\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Readwrite);

    // WAIT
    let mut buf = BytesMut::from("*3\r\n$4\r\nWAIT\r\n$1\r\n2\r\n$4\r\n1000\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Wait {
            numreplicas: 2,
            timeout: 1000,
        }
    );

    // WAITAOF
    let mut buf = BytesMut::from("*4\r\n$7\r\nWAITAOF\r\n$1\r\n1\r\n$1\r\n2\r\n$4\r\n1000\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::WaitAof {
            numlocal: 1,
            numreplicas: 2,
            timeout: 1000,
        }
    );

    // OBJECT ENCODING
    let mut buf = BytesMut::from("*3\r\n$6\r\nOBJECT\r\n$8\r\nENCODING\r\n$5\r\nmykey\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Object(ObjectSubcommand::Encoding(Bytes::from_static(b"mykey")))
    );

    // OBJECT HELP
    let mut buf = BytesMut::from("*2\r\n$6\r\nOBJECT\r\n$4\r\nHELP\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Object(ObjectSubcommand::Help));

    // PROTO MAX BULK LEN
    TEST_PROTO_MAX_BULK_LEN.with(|c| c.set(Some(5)));
    let mut buf = BytesMut::from("*2\r\n$4\r\nECHO\r\n$6\r\n123456\r\n");
    let err = parse_command(&mut buf).unwrap_err();
    assert!(err.contains("invalid bulk length"));
    // The server's own data (AOF, master stream) isn't bound by it.
    let mut buf = BytesMut::from("*2\r\n$4\r\nECHO\r\n$6\r\n123456\r\n");
    assert!(parse_command_trusted(&mut buf).unwrap().is_some());
    // ...and the next client parse on this thread is again.
    let mut buf = BytesMut::from("*2\r\n$4\r\nECHO\r\n$6\r\n123456\r\n");
    assert!(parse_command(&mut buf).is_err());
    TEST_PROTO_MAX_BULK_LEN.with(|c| c.set(None));

    // XINFO STREAM
    let mut buf = BytesMut::from("*3\r\n$5\r\nXINFO\r\n$6\r\nSTREAM\r\n$8\r\nmystream\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Xinfo(XinfoSubcommand::Stream(Bytes::from_static(b"mystream")))
    );

    // XINFO GROUPS
    let mut buf = BytesMut::from("*3\r\n$5\r\nXINFO\r\n$6\r\nGROUPS\r\n$8\r\nmystream\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Xinfo(XinfoSubcommand::Groups(Bytes::from_static(b"mystream")))
    );

    // XINFO CONSUMERS
    let mut buf = BytesMut::from(
        "*4\r\n$5\r\nXINFO\r\n$9\r\nCONSUMERS\r\n$8\r\nmystream\r\n$7\r\nmygroup\r\n",
    );
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Xinfo(XinfoSubcommand::Consumers {
            key: Bytes::from_static(b"mystream"),
            group: Bytes::from_static(b"mygroup"),
        })
    );

    // XINFO HELP
    let mut buf = BytesMut::from("*2\r\n$5\r\nXINFO\r\n$4\r\nHELP\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Xinfo(XinfoSubcommand::Help));

    // COMMAND COUNT / LIST
    let mut buf = BytesMut::from("*2\r\n$7\r\nCOMMAND\r\n$5\r\nCOUNT\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::CommandCount);

    let mut buf = BytesMut::from("*2\r\n$7\r\nCOMMAND\r\n$4\r\nLIST\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::CommandList);

    // CLIENT SETINFO
    let mut buf = BytesMut::from(
        "*4\r\n$6\r\nCLIENT\r\n$7\r\nSETINFO\r\n$8\r\nlib-name\r\n$8\r\nredis-py\r\n",
    );
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Client(ClientSubcommand::SetInfo {
            attr: "lib-name".to_string(),
            val: "redis-py".to_string(),
        })
    );

    // LATENCY subcommands
    let mut buf = BytesMut::from("*2\r\n$7\r\nLATENCY\r\n$6\r\nLATEST\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Latency(LatencySubcommand::Latest));

    let mut buf = BytesMut::from("*2\r\n$7\r\nLATENCY\r\n$6\r\nDOCTOR\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Latency(LatencySubcommand::Doctor));

    let mut buf = BytesMut::from("*3\r\n$7\r\nLATENCY\r\n$7\r\nHISTORY\r\n$7\r\ncommand\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Latency(LatencySubcommand::History("command".to_string()))
    );

    let mut buf = BytesMut::from("*2\r\n$7\r\nLATENCY\r\n$5\r\nRESET\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Latency(LatencySubcommand::Reset(vec![])));

    let mut buf = BytesMut::from("*3\r\n$7\r\nLATENCY\r\n$5\r\nGRAPH\r\n$7\r\ncommand\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Latency(LatencySubcommand::Graph("command".to_string()))
    );

    let mut buf = BytesMut::from("*2\r\n$7\r\nLATENCY\r\n$4\r\nHELP\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::Latency(LatencySubcommand::Help));

    // PUBSUB HELP
    let mut buf = BytesMut::from("*2\r\n$6\r\nPUBSUB\r\n$4\r\nHELP\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::PubsubHelp);

    // FUNCTION STATS & KILL
    let mut buf = BytesMut::from("*2\r\n$8\r\nFUNCTION\r\n$5\r\nSTATS\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::FunctionStats);

    let mut buf = BytesMut::from("*2\r\n$8\r\nFUNCTION\r\n$4\r\nKILL\r\n");
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(cmd, Command::FunctionKill);

    // HEXPIRE / HTTL / HPERSIST
    let mut buf = BytesMut::from(
        "*8\r\n$7\r\nHEXPIRE\r\n$6\r\nmyhash\r\n$2\r\n10\r\n$2\r\nNX\r\n$6\r\nFIELDS\r\n$1\r\n2\r\n$2\r\nf1\r\n$2\r\nf2\r\n",
    );
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Hexpire {
            key: Bytes::from_static(b"myhash"),
            expire_ms: 10000,
            is_at: false,
            condition: HexpireCondition::Nx,
            fields: vec![Bytes::from_static(b"f1"), Bytes::from_static(b"f2")],
        }
    );

    let mut buf = BytesMut::from(
        "*5\r\n$4\r\nHTTL\r\n$6\r\nmyhash\r\n$6\r\nFIELDS\r\n$1\r\n1\r\n$2\r\nf1\r\n",
    );
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Httl {
            key: Bytes::from_static(b"myhash"),
            is_ms: false,
            is_expiretime: false,
            fields: vec![Bytes::from_static(b"f1")],
        }
    );

    let mut buf = BytesMut::from(
        "*5\r\n$8\r\nHPERSIST\r\n$6\r\nmyhash\r\n$6\r\nFIELDS\r\n$1\r\n1\r\n$2\r\nf1\r\n",
    );
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Hpersist {
            key: Bytes::from_static(b"myhash"),
            fields: vec![Bytes::from_static(b"f1")],
        }
    );

    // XCLAIM & XAUTOCLAIM
    let mut buf = BytesMut::from(
        "*7\r\n$6\r\nXCLAIM\r\n$2\r\ns1\r\n$2\r\ng1\r\n$2\r\nc2\r\n$1\r\n0\r\n$5\r\n100-0\r\n$6\r\nJUSTID\r\n",
    );
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Xclaim {
            key: Bytes::from_static(b"s1"),
            group: Box::new(Bytes::from_static(b"g1")),
            consumer: Box::new(Bytes::from_static(b"c2")),
            min_idle_time: 0,
            ids: Box::new(vec![Bytes::from_static(b"100-0")]),
            idle: None,
            time: None,
            retrycount: None,
            force: false,
            justid: true,
            lastid: None,
        }
    );

    // The propagated form: every option, IDs ending at the first option.
    let parse_args = |args: &[&str]| {
        let mut s = format!("*{}\r\n", args.len());
        for a in args {
            s.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
        }
        parse_command(&mut BytesMut::from(s.as_str()))
    };
    let cmd = parse_args(&[
        "XCLAIM",
        "s1",
        "g1",
        "c2",
        "0",
        "1-1",
        "2",
        "TIME",
        "1700000000000",
        "RETRYCOUNT",
        "3",
        "FORCE",
        "JUSTID",
        "LASTID",
        "5-0",
    ])
    .unwrap()
    .unwrap();
    assert_eq!(
        cmd,
        Command::Xclaim {
            key: Bytes::from_static(b"s1"),
            group: Box::new(Bytes::from_static(b"g1")),
            consumer: Box::new(Bytes::from_static(b"c2")),
            min_idle_time: 0,
            ids: Box::new(vec![Bytes::from_static(b"1-1"), Bytes::from_static(b"2")]),
            idle: None,
            time: Some(1_700_000_000_000),
            retrycount: Some(3),
            force: true,
            justid: true,
            lastid: Some(Box::new(crate::table::StreamId::new(5, 0))),
        }
    );
    // Negative values behave like Redis: min-idle 0, delivery time now
    // (IDLE 0), RETRYCOUNT ignored. The last of IDLE/TIME wins.
    match parse_args(&[
        "XCLAIM",
        "s",
        "g",
        "c",
        "-5",
        "1-0",
        "TIME",
        "-1",
        "RETRYCOUNT",
        "-2",
    ])
    .unwrap()
    .unwrap()
    {
        Command::Xclaim {
            min_idle_time,
            idle,
            time,
            retrycount,
            ..
        } => {
            assert_eq!(
                (min_idle_time, idle, time, retrycount),
                (0, Some(0), None, None)
            );
        }
        other => panic!("unexpected {other:?}"),
    }
    match parse_args(&[
        "XCLAIM", "s", "g", "c", "0", "1-0", "IDLE", "10", "TIME", "99",
    ])
    .unwrap()
    .unwrap()
    {
        Command::Xclaim { idle, time, .. } => assert_eq!((idle, time), (None, Some(99))),
        other => panic!("unexpected {other:?}"),
    }
    // No IDs at all is accepted (nothing to claim), as in Redis.
    assert!(matches!(
        parse_args(&["XCLAIM", "s", "g", "c", "0", "FORCE"]).unwrap().unwrap(),
        Command::Xclaim { ref ids, force: true, .. } if ids.is_empty()
    ));
    assert_eq!(
        parse_args(&["XCLAIM", "s", "g", "c", "0", "1-0", "BOGUS"]).unwrap_err(),
        "Unrecognized XCLAIM option 'BOGUS'"
    );
    assert_eq!(
        parse_args(&["XCLAIM", "s", "g", "c", "x", "1-0"]).unwrap_err(),
        "Invalid min-idle-time argument for XCLAIM"
    );
    assert!(parse_args(&["XCLAIM", "s", "g", "c", "0", "1-0", "LASTID", "nope"]).is_err());

    let mut buf = BytesMut::from(
        "*8\r\n$10\r\nXAUTOCLAIM\r\n$2\r\ns1\r\n$2\r\ng1\r\n$2\r\nc2\r\n$1\r\n0\r\n$3\r\n0-0\r\n$5\r\nCOUNT\r\n$2\r\n10\r\n",
    );
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::Xautoclaim {
            key: Bytes::from_static(b"s1"),
            group: Bytes::from_static(b"g1"),
            consumer: Bytes::from_static(b"c2"),
            min_idle_time: 0,
            start: Box::new(Bytes::from_static(b"0-0")),
            count: 10,
            justid: false,
        }
    );
}

#[test]
fn test_resp_semantic_cache_commands() {
    let mut buf = BytesMut::from(
        "*15\r\n$12\r\nSEMANTIC.SET\r\n$7\r\nllm:ns1\r\n$2\r\nq1\r\n$6\r\nprompt\r\n$4\r\nresp\r\n$6\r\nVECTOR\r\n$1\r\n3\r\n$3\r\n1.0\r\n$3\r\n0.0\r\n$3\r\n0.0\r\n$2\r\nEX\r\n$2\r\n60\r\n$5\r\nSCOPE\r\n$2\r\nt1\r\n$8\r\nQUANTIZE\r\n",
    );
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::SemanticSet {
            namespace: Bytes::from_static(b"llm:ns1"),
            id: Box::new(Bytes::from_static(b"q1")),
            prompt: Box::new(Bytes::from_static(b"prompt")),
            response: Box::new(Bytes::from_static(b"resp")),
            vector: Box::new(vec![1.0, 0.0, 0.0]),
            ttl: Some(Duration::from_secs(60)),
            scope: Some(Box::new(Bytes::from_static(b"t1"))),
            quantize: true,
            tokens: None,
        }
    );

    let mut buf = BytesMut::from(
        "*14\r\n$12\r\nSEMANTIC.GET\r\n$7\r\nllm:ns1\r\n$6\r\nVECTOR\r\n$1\r\n3\r\n$3\r\n1.0\r\n$3\r\n0.0\r\n$3\r\n0.0\r\n$9\r\nTHRESHOLD\r\n$4\r\n0.92\r\n$5\r\nSCOPE\r\n$2\r\nt1\r\n$9\r\nWITHSCORE\r\n$10\r\nWITHPROMPT\r\n$6\r\nWITHID\r\n",
    );
    let cmd = parse_command(&mut buf).unwrap().unwrap();
    assert_eq!(
        cmd,
        Command::SemanticGet {
            namespace: Bytes::from_static(b"llm:ns1"),
            query: vec![1.0, 0.0, 0.0],
            threshold: 0.92,
            scope: Some(Bytes::from_static(b"t1")),
            with_score: true,
            with_prompt: true,
            with_id: true,
        }
    );
}

fn cmd_args(parts: &[&str]) -> Vec<Bytes> {
    parts.iter().map(|p| Bytes::from(p.to_string())).collect()
}

/// Hostile clients must get an error, never a panic, a hang or an
/// unbounded allocation. Inputs stay short (<= 10 args), so any loop or
/// capacity driven by a client-supplied count only terminates quickly if
/// that count is validated against the arguments actually present.
#[test]
fn test_build_command_survives_hostile_arguments() {
    #[rustfmt::skip]
    const TOKENS: &[&[u8]] = &[
        b"", b"0", b"-1", b"1", b"2", b"3", b"-9223372036854775808", b"9223372036854775807",
        b"18446744073709551615", b"18446744073709551616", b"2147483647", b"4294967295",
        b"1000000000", b"nan", b"inf", b"1e400", b"0.5", b"\xff\xfe", b"\x00", b"k", b"$",
        b"$.a", b"(1", b"-", b"+", b"*", b"0-0", b"1-", b"18446744073709551615-0", b"LIMIT",
        b"COUNT", b"STORE", b"BY", b"GET", b"WITHSCORES", b"KEYS", b"MATCH", b"FIELDS", b"EX",
        b"PX", b"NX", b"XX", b"STREAMS", b">", b"ID", b"IDS", b"FILTER", b"ARGS", b"AGGREGATE",
        b"WEIGHTS", b"RANK", b"MAXLEN", b"~", b"VALUES", b"FP32", b"ELE", b"DIM", b"TYPE",
        b"SCHEMA", b"ON", b"PREFIX", b"TEXT", b"VECTOR", b"VEC", b"QUERY", b"HNSW", b"FLAT",
        b"RETURN", b"PARAMS", b"LOAD", b"GROUPBY", b"REDUCE", b"NUMKEYS", b"BLOCK",
    ];
    // Commands outside the ACL table (module families and extensions).
    #[rustfmt::skip]
    const EXTRA: &[&str] = &[
        "AGENT.CHECKPOINT.GET", "AGENT.CHECKPOINT.HISTORY", "AGENT.CHECKPOINT.PUT",
        "AGENT.MEM.ADD", "AGENT.MEM.CLEAR", "AGENT.MEM.COMPACT", "AGENT.MEM.CONTEXT",
        "AGENT.MEM.INFO", "AGENT.TOOL.CLAIM", "AGENT.TOOL.COMPLETE", "BF.ADD", "BF.EXISTS",
        "BF.INFO", "BF.MADD", "BF.MEXISTS", "BF.RESERVE", "CF.ADD", "CF.ADDNX", "CF.DEL",
        "CF.EXISTS", "CF.INFO", "CF.RESERVE", "CMS.INCRBY", "CMS.INFO", "CMS.INITBYDIM",
        "CMS.INITBYPROB", "CMS.QUERY", "CRDT.DEL", "CRDT.DUMP", "CRDT.GC", "CRDT.GET",
        "CRDT.INCRBY", "CRDT.MERGE", "CRDT.SADD", "CRDT.SET", "CRDT.SMEMBERS", "CRDT.SREM",
        "FT.ADD", "FT.AGGREGATE", "FT.ALTER", "FT.CREATE", "FT.DROPINDEX", "FT.EXPLAIN",
        "FT.HYBRID", "FT.INFO", "FT._LIST", "FT.PROFILE", "FT.SEARCH", "JSON.ARRAPPEND",
        "JSON.ARRLEN", "JSON.ARRPOP", "JSON.CLEAR", "JSON.DEL", "JSON.FORGET", "JSON.GET",
        "JSON.MGET", "JSON.NUMINCRBY", "JSON.NUMMULTBY", "JSON.OBJKEYS", "JSON.OBJLEN",
        "JSON.SET", "JSON.STRAPPEND", "JSON.STRLEN", "JSON.TOGGLE", "JSON.TYPE",
        "LLM.QUOTA.INFO", "LLM.QUOTA.RESERVE", "LLM.QUOTA.SETTLE", "MCP.CALL", "MCP.RPC",
        "MCP.TOOLS", "SEMANTIC.DEL", "SEMANTIC.FLUSH", "SEMANTIC.GET", "SEMANTIC.INFO",
        "SEMANTIC.SET", "TOPK.ADD", "TOPK.INFO", "TOPK.LIST", "TOPK.QUERY", "TOPK.RESERVE",
        "XDP.INFO", "XDP.INJECT", "XDP.PACKET", "XDP.RULE", "XDP.SOCKET", "XDP.STATS", "VDEL",
        "DFLY",
    ];
    let mut names: Vec<Vec<Bytes>> = crate::acl_categories::COMMANDS
        .iter()
        .map(|c| {
            c.name
                .split('|')
                .map(|w| Bytes::from(w.to_ascii_uppercase()))
                .collect()
        })
        .collect();
    names.extend(EXTRA.iter().map(|n| vec![Bytes::from_static(n.as_bytes())]));

    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for name in &names {
        for extra in 0..=8 {
            for _ in 0..40 {
                let mut args = name.clone();
                for _ in 0..extra {
                    let t = TOKENS[(next() % TOKENS.len() as u64) as usize];
                    args.push(Bytes::from_static(t));
                }
                let shown = format!("{args:?}");
                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _ = build_command(args);
                }));
                assert!(res.is_ok(), "build_command panicked on {shown}");
            }
        }
    }
}

#[test]
fn test_untrusted_counts_are_rejected() {
    let huge = "9223372036854775807";
    let max = "18446744073709551615";
    let rejected: &[&[&str]] = &[
        // Used to loop 2^63 times.
        &["FT.CREATE", "i", "PREFIX", huge, "a"],
        &["FT.CREATE", "x", "0x10", "PREFIX", huge, "ARGS", "inf", "*"],
        &["FT.SEARCH", "i", "*", "RETURN", huge, "f"],
        &["FT.SEARCH", "i", "*", "PARAMS", max, "k", "v"],
        &["FT.AGGREGATE", "i", "*", "LOAD", huge, "@f"],
        &["FT.AGGREGATE", "i", "*", "GROUPBY", huge, "@f"],
        &[
            "FT.AGGREGATE",
            "i",
            "*",
            "GROUPBY",
            "1",
            "@f",
            "REDUCE",
            "COUNT",
            huge,
        ],
        &[
            "FT.PROFILE",
            "i",
            "SEARCH",
            "QUERY",
            "*",
            "PARAMS",
            huge,
            "k",
            "v",
        ],
        &["FT.HYBRID", "i", "t", "v", "PARAMS", huge, "k", "v"],
        &["FT.HYBRID", "i", "t", "v", "RETURN", huge, "f"],
        // Used to overflow `start + count` and panic slicing.
        &[
            "FT.CREATE",
            "i",
            "SCHEMA",
            "v",
            "VECTOR",
            "HNSW",
            "18446744073709551614",
            "DIM",
            "2",
        ],
        &["HSETEX", "k", "FIELDS", huge, "f", "v"],
        &["HSETEX", "k", "ELE", "FIELDS", huge, "\0"],
        &["VADD", "k", "VALUES", max, "1", "e"],
        &["VSIM", "k", "VALUES", max, "1"],
        &["EVAL", "s", max, "k"],
        &["EVALSHA", "s", max, "k"],
        &["FCALL", "f", max, "k"],
        &["SEMANTIC.SET", "ns", "id", "p", "r", "VECTOR", max, "1"],
        &["SEMANTIC.GET", "ns", "VECTOR", max, "1"],
        // Used to preallocate numkeys (2^31) pairs and abort.
        &["MSETEX", "2147483647", "k", "v"],
    ];
    for parts in rejected {
        let res = build_command(cmd_args(parts));
        assert!(res.is_err(), "{parts:?} should be rejected, got {res:?}");
    }
    // A huge dim is no longer an overflow; it falls through to blob decoding.
    for cmd in ["AGENT.MEM.ADD", "AGENT.MEM.COMPACT"] {
        let _ = build_command(cmd_args(&[cmd, "s", "r", "c", "VEC", max, "1"]));
    }
    let _ = build_command(cmd_args(&[
        "AGENT.MEM.CONTEXT",
        "s",
        "x",
        "QUERY",
        max,
        "1",
    ]));
}

#[test]
fn test_counted_options_still_parse_valid_input() {
    match build_command(cmd_args(&[
        "FT.CREATE",
        "i",
        "PREFIX",
        "2",
        "a:",
        "b:",
        "SCHEMA",
        "t",
        "TEXT",
    ])) {
        Ok(Some(Command::FtCreate { prefixes, .. })) => assert_eq!(prefixes, ["a:", "b:"]),
        other => panic!("{other:?}"),
    }
    match build_command(cmd_args(&[
        "FT.SEARCH",
        "i",
        "*",
        "RETURN",
        "1",
        "f",
        "PARAMS",
        "3",
        "k",
        "v",
        "DIALECT",
        "2",
    ])) {
        Ok(Some(Command::FtSearch { options, .. })) => {
            assert_eq!(options.return_fields, Some(vec!["f".to_string()]));
            assert_eq!(options.params.get("k").map(Vec::as_slice), Some(&b"v"[..]));
            assert_eq!(options.dialect, Some(2));
        }
        other => panic!("{other:?}"),
    }
    match build_command(cmd_args(&[
        "FT.AGGREGATE",
        "i",
        "*",
        "LOAD",
        "2",
        "@a",
        "b",
    ])) {
        Ok(Some(Command::FtAggregate { options, .. })) => {
            assert_eq!(options.load_fields, ["a", "b"]);
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn test_trusted_parse_rejects_a_bulk_length_that_overflows() {
    // From the load_aof fuzz target: the AOF and the master's stream skip
    // proto-max-bulk-len, and a length near usize::MAX overflowed the
    // end-of-argument arithmetic (a panic with overflow checks, a wrapped
    // offset without).
    let mut buf =
        BytesMut::from(&b"*3\n$00000000000000000000000000000000018446744073709551615\n*"[..]);
    let err = parse_command_trusted(&mut buf).unwrap_err();
    assert!(err.contains("invalid bulk length"), "{err}");
    let mut buf = BytesMut::from(&b"*1\r\n$18446744073709551614\r\nx"[..]);
    let err = parse_command_trusted(&mut buf).unwrap_err();
    assert!(err.contains("invalid bulk length"), "{err}");
}

#[test]
fn test_framing_rejects_hostile_lengths() {
    // Oversized multibulk count: rejected before anything is allocated.
    let mut buf = BytesMut::from("*1000000000\r\n");
    let err = parse_command(&mut buf).unwrap_err();
    assert!(err.contains("invalid multibulk length"), "{err}");
    // At the limit the parser just waits for the arguments.
    let mut buf = BytesMut::from("*1048576\r\n");
    assert_eq!(parse_command(&mut buf), Ok(None));

    // A memcached block length beyond proto-max-bulk-len closes the
    // connection instead of overflowing or buffering forever.
    let mut buf = BytesMut::from(format!("set k 0 0 {}\r\n", usize::MAX).as_str());
    let err = parse_command(&mut buf).unwrap_err();
    assert!(err.starts_with("Protocol error:"), "{err}");

    // A bad data chunk is consumed, so the connection loop (which keeps
    // parsing after a non-protocol error) makes progress.
    let mut buf = BytesMut::from("set k 0 0 1\r\nab\r\nPING\r\n");
    let err = parse_command(&mut buf).unwrap_err();
    assert!(err.contains("bad data chunk"), "{err}");
    assert_eq!(parse_command(&mut buf), Ok(Some(Command::Ping(None))));
}

/// Blank lines, `*0` and `*-1` used to recurse once per frame, so a
/// buffer of them (a byte or two each) overflowed the stack and aborted
/// the process. They are skipped in a loop now; a 256 KiB stack is plenty.
#[test]
fn test_empty_frames_do_not_recurse() {
    std::thread::Builder::new()
        .stack_size(256 << 10)
        .spawn(|| {
            for frame in [&b"\n"[..], b"\r\n", b" \t\r\n", b"*0\r\n", b"*-1\r\n"] {
                let mut buf = BytesMut::new();
                for _ in 0..500_000 {
                    buf.extend_from_slice(frame);
                }
                buf.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
                assert_eq!(parse_command(&mut buf), Ok(Some(Command::Ping(None))));
                assert!(buf.is_empty());
                // Only empty frames: all consumed, then more data is awaited.
                buf.extend_from_slice(&frame.repeat(1000));
                assert_eq!(parse_command(&mut buf), Ok(None));
                assert!(buf.is_empty());
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

/// Like RedisBloom, BF.RESERVE needs 0 < error rate < 1; NaN used to build
/// a minimum-size filter.
#[test]
fn test_bf_reserve_error_rate_range() {
    for rate in ["nan", "NaN", "0", "-0.1", "1", "1.5", "inf", "-inf"] {
        assert_eq!(
            build_command(cmd_args(&["BF.RESERVE", "b", rate, "100"])).unwrap_err(),
            "(0 < error rate range < 1)",
            "{rate}"
        );
    }
    for rate in ["0.000001", "0.01", "0.999"] {
        assert!(build_command(cmd_args(&["BF.RESERVE", "b", rate, "100"])).is_ok());
    }
}

/// Client sizes that reached allocations or loops at execution time are
/// refused by the parser with Redis-compatible errors.
#[test]
fn test_vector_and_random_count_limits() {
    let max_dim = crate::vector::MAX_VECTOR_DIM.to_string();
    let over_dim = (crate::vector::MAX_VECTOR_DIM + 1).to_string();
    let over_m = (crate::vector::MAX_HNSW_M + 1).to_string();
    let over_ef = (crate::vector::MAX_VSET_EF + 1).to_string();
    let flat = |dim: &str| {
        cmd_args(&[
            "FT.CREATE",
            "i",
            "SCHEMA",
            "v",
            "VECTOR",
            "FLAT",
            "6",
            "TYPE",
            "FLOAT32",
            "DIM",
            dim,
            "DISTANCE_METRIC",
            "L2",
        ])
    };
    assert!(build_command(flat(&max_dim)).is_ok());
    assert_eq!(
        build_command(flat(&over_dim)).unwrap_err(),
        "Bad arguments for vector similarity FLAT argument DIM"
    );
    let hnsw_m = |m: &str| {
        cmd_args(&[
            "FT.CREATE",
            "i",
            "SCHEMA",
            "v",
            "VECTOR",
            "HNSW",
            "8",
            "TYPE",
            "FLOAT32",
            "DIM",
            "2",
            "DISTANCE_METRIC",
            "L2",
            "M",
            m,
        ])
    };
    assert!(build_command(hnsw_m("4096")).is_ok());
    assert_eq!(
        build_command(hnsw_m(&over_m)).unwrap_err(),
        "Bad arguments for vector similarity HNSW argument M"
    );
    for (attr, val) in [("DIM", over_dim.as_str()), ("M", over_m.as_str())] {
        let err = build_command(cmd_args(&[
            "FT.ALTER", "i", "SCHEMA", "ADD", "w", "VECTOR", "HNSW", "4", "TYPE", "FLOAT32", attr,
            val,
        ]))
        .unwrap_err();
        assert_eq!(
            err,
            format!("Bad arguments for vector similarity HNSW argument {attr}")
        );
    }

    // VADD: vector dimension, REDUCE, EF and M as in Redis vector sets.
    let blob = vec![0u8; (crate::vector::MAX_VECTOR_DIM + 1) * 4];
    let mut args = cmd_args(&["VADD", "k", "FP32"]);
    args.push(Bytes::from(blob));
    args.push(Bytes::from_static(b"e"));
    assert_eq!(
        build_command(args).unwrap_err(),
        "invalid vector specification"
    );
    let vadd = |extra: &[&str]| {
        let mut a = vec!["VADD", "k"];
        a.extend_from_slice(extra);
        build_command(cmd_args(&a))
    };
    assert_eq!(
        vadd(&["REDUCE", "3", "VALUES", "2", "1", "1", "e"]).unwrap_err(),
        "invalid vector specification"
    );
    assert!(vadd(&["REDUCE", "1", "VALUES", "2", "1", "1", "e"]).is_ok());
    assert_eq!(
        vadd(&["VALUES", "2", "1", "1", "e", "EF", &over_ef]).unwrap_err(),
        "invalid EF"
    );
    assert_eq!(
        vadd(&["VALUES", "2", "1", "1", "e", "M", &over_m]).unwrap_err(),
        "invalid M"
    );
    assert!(vadd(&["VALUES", "2", "1", "1", "e", "EF", "1000000", "M", "4096"]).is_ok());
    // input dim x reduced dim floats: 4096 x 4097 > MAX_PROJECTION_ENTRIES.
    let mut big = cmd_args(&["VADD", "k", "REDUCE", "4097", "FP32"]);
    big.push(Bytes::from(vec![0u8; 8192 * 4]));
    big.push(Bytes::from_static(b"e"));
    assert!(
        build_command(big)
            .unwrap_err()
            .starts_with("REDUCE projection too large")
    );
    assert_eq!(
        build_command(cmd_args(&["VSIM", "k", "ELE", "e", "EF", &over_ef])).unwrap_err(),
        "invalid EF"
    );

    // Repeating random counts are bounded; Redis streams them, rudis buffers.
    let limit = MAX_RANDOM_REPEATS.to_string();
    let over = (-MAX_RANDOM_REPEATS - 1).to_string();
    for cmd in ["SRANDMEMBER", "HRANDFIELD", "ZRANDMEMBER", "VRANDMEMBER"] {
        assert!(build_command(cmd_args(&[cmd, "k", &format!("-{limit}")])).is_ok());
        assert_eq!(
            build_command(cmd_args(&[cmd, "k", &over])).unwrap_err(),
            "value is out of range",
            "{cmd}"
        );
        assert!(build_command(cmd_args(&[cmd, "k", "9223372036854775807"])).is_ok());
    }
}

/// FT.ALTER checks the fields it adds as FT.CREATE does. It had its own
/// copy of the schema parser, which took a VECTOR field with DIM 0, an
/// unknown DISTANCE_METRIC or TYPE, or none of the three, and filled in
/// defaults.
#[test]
fn test_ft_alter_validates_vector_fields_like_create() {
    let alter = |attrs: &[&str]| {
        let mut a = vec!["FT.ALTER", "idx", "SCHEMA", "ADD", "v", "VECTOR", "HNSW"];
        let n = attrs.len().to_string();
        a.push(&n);
        a.extend_from_slice(attrs);
        super::parse::search::parse_ft_alter(cmd_args(&a))
    };
    let ok = ["TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2"];
    assert!(alter(&ok).is_ok());
    for bad in [
        &["TYPE", "FLOAT32", "DIM", "0", "DISTANCE_METRIC", "L2"][..],
        &[
            "TYPE",
            "FLOAT32",
            "DIM",
            "4",
            "DISTANCE_METRIC",
            "MANHATTAN",
        ],
        &["TYPE", "FLOAT99", "DIM", "4", "DISTANCE_METRIC", "L2"],
        &["DIM", "4", "DISTANCE_METRIC", "L2"],
        &["TYPE", "FLOAT32", "DISTANCE_METRIC", "L2"],
    ] {
        let r = alter(bad);
        assert!(r.is_err(), "{bad:?} was accepted");
    }
    let flat = super::parse::search::parse_ft_alter(cmd_args(&[
        "FT.ALTER", "idx", "SCHEMA", "ADD", "v", "VECTOR", "KDTREE", "2", "DIM", "4",
    ]));
    assert!(flat.is_err());
}

#[test]
fn test_incomplete_frame_len() {
    // Incomplete SET key <1MB>
    let hdr = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1048576\r\n";
    let mut partial = hdr.to_vec();
    partial.extend_from_slice(&[b'x'; 100]);
    assert_eq!(
        incomplete_frame_len(&partial),
        Some(hdr.len() + 1048576 + 2)
    );
    // Trailing args (e.g. SET key <1MB> EX 60) include 64 B slack.
    let hdr_ex = b"*5\r\n$3\r\nSET\r\n$1\r\nk\r\n$1048576\r\n";
    assert_eq!(
        incomplete_frame_len(hdr_ex),
        Some(hdr_ex.len() + 1048576 + 2 + 64)
    );
    // Complete frame returns None.
    assert_eq!(
        incomplete_frame_len(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"),
        None
    );
    // Non-array / inline returns None.
    assert_eq!(incomplete_frame_len(b"PING\r\n"), None);
    // Over proto_max_bulk_len returns None.
    assert_eq!(
        incomplete_frame_len(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$9999999999\r\n"),
        None
    );
}
