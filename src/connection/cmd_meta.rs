//! What a Command is: its name, keys and the shard that runs it.

use super::*;

/// The key of a command whose only key is one field of its variant: the
/// shared part of cmd_primary_key and for_each_cmd_key.
#[inline]
pub(crate) fn cmd_single_key(cmd: &Command) -> Option<&bytes::Bytes> {
    match cmd {
        Command::AgentCheckpointGet { key, .. }
        | Command::AgentCheckpointHistory { key, .. }
        | Command::AgentCheckpointPut { key, .. }
        | Command::AgentMemAdd { session: key, .. }
        | Command::AgentMemClear(key)
        | Command::AgentMemCompact { session: key, .. }
        | Command::AgentMemContext { session: key, .. }
        | Command::AgentMemInfo(key)
        | Command::AgentToolClaim { key, .. }
        | Command::AgentToolComplete { key, .. }
        | Command::Append { key, .. }
        | Command::Bitcount { key, .. }
        | Command::Bitfield { key, .. }
        | Command::Bitpos { key, .. }
        | Command::CrdtDel(key)
        | Command::CrdtGet(key)
        | Command::CrdtIncrby { key, .. }
        | Command::CrdtSadd { key, .. }
        | Command::CrdtSet { key, .. }
        | Command::CrdtSmembers(key)
        | Command::CrdtSrem { key, .. }
        | Command::Delex { key, .. }
        | Command::Dump(key)
        | Command::Expire { key, .. }
        | Command::Expiretime(key, _)
        | Command::Geoadd { key, .. }
        | Command::Geodist { key, .. }
        | Command::Geohash { key, .. }
        | Command::Geopos { key, .. }
        | Command::Geosearch { key, .. }
        | Command::Get(key)
        | Command::Getbit { key, .. }
        | Command::Getdel(key)
        | Command::Getex { key, .. }
        | Command::Getrange { key, .. }
        | Command::Getset { key, .. }
        | Command::Hdel { key, .. }
        | Command::Hexists { key, .. }
        | Command::Hexpire { key, .. }
        | Command::Hget { key, .. }
        | Command::Hgetall(key)
        | Command::Hgetdel { key, .. }
        | Command::Hgetex { key, .. }
        | Command::Himport(crate::resp::HimportSubcommand::Set { key, .. })
        | Command::HimportSet { key, .. }
        | Command::Hincrby { key, .. }
        | Command::Hincrbyfloat { key, .. }
        | Command::Hkeys(key)
        | Command::Hlen(key)
        | Command::Hmget { key, .. }
        | Command::Hmset { key, .. }
        | Command::Hpersist { key, .. }
        | Command::Hrandfield { key, .. }
        | Command::Hscan { key, .. }
        | Command::Hset { key, .. }
        | Command::Hsetex { key, .. }
        | Command::Hsetnx { key, .. }
        | Command::Hstrlen { key, .. }
        | Command::Httl { key, .. }
        | Command::Hvals(key)
        | Command::IncrBy(key, _, _)
        | Command::Incrbyfloat { key, .. }
        | Command::Increx { key, .. }
        | Command::JsonArrAppend { key, .. }
        | Command::JsonArrLen { key, .. }
        | Command::JsonArrPop { key, .. }
        | Command::JsonClear { key, .. }
        | Command::JsonDel { key, .. }
        | Command::JsonGet { key, .. }
        | Command::JsonNumIncrBy { key, .. }
        | Command::JsonNumMultBy { key, .. }
        | Command::JsonObjKeys { key, .. }
        | Command::JsonObjLen { key, .. }
        | Command::JsonSet { key, .. }
        | Command::JsonStrAppend { key, .. }
        | Command::JsonStrLen { key, .. }
        | Command::JsonToggle { key, .. }
        | Command::JsonType { key, .. }
        | Command::Lindex { key, .. }
        | Command::Linsert { key, .. }
        | Command::Llen(key)
        | Command::LlmQuotaInfo(key)
        | Command::LlmQuotaReserve { key, .. }
        | Command::LlmQuotaSettle { key, .. }
        | Command::Lpop { key, .. }
        | Command::Lpos { key, .. }
        | Command::Lpush { key, .. }
        | Command::Lpushx { key, .. }
        | Command::Lrange { key, .. }
        | Command::Lrem { key, .. }
        | Command::Lset { key, .. }
        | Command::Ltrim { key, .. }
        | Command::MemcachedAdd { key, .. }
        | Command::MemcachedDecr { key, .. }
        | Command::MemcachedDelete { key, .. }
        | Command::MemcachedIncr { key, .. }
        | Command::MemcachedReplace { key, .. }
        | Command::MemcachedSet { key, .. }
        | Command::Object(crate::resp::ObjectSubcommand::Encoding(key))
        | Command::Object(crate::resp::ObjectSubcommand::Freq(key))
        | Command::Object(crate::resp::ObjectSubcommand::Idletime(key))
        | Command::Object(crate::resp::ObjectSubcommand::Refcount(key))
        | Command::Persist(key)
        | Command::Pfadd { key, .. }
        | Command::Restore { key, .. }
        | Command::Rpop { key, .. }
        | Command::Rpush { key, .. }
        | Command::Rpushx { key, .. }
        | Command::Sadd { key, .. }
        | Command::Scard(key)
        | Command::SemanticDel { namespace: key, .. }
        | Command::SemanticFlush(key)
        | Command::SemanticGet { namespace: key, .. }
        | Command::SemanticInfo(key)
        | Command::SemanticSet { namespace: key, .. }
        | Command::Set { key, .. }
        | Command::Setbit { key, .. }
        | Command::Setnx { key, .. }
        | Command::Setrange { key, .. }
        | Command::Sismember { key, .. }
        | Command::Smembers(key)
        | Command::Smismember { key, .. }
        | Command::Spop { key, .. }
        | Command::Srandmember { key, .. }
        | Command::Srem { key, .. }
        | Command::Sscan { key, .. }
        | Command::Sticky(key)
        | Command::Strlen(key)
        | Command::Ttl(key, _)
        | Command::Type(key)
        | Command::Vadd { key, .. }
        | Command::Vcard(key)
        | Command::Vdel { key, .. }
        | Command::Vdim(key)
        | Command::Vdist { key, .. }
        | Command::Vemb { key, .. }
        | Command::Vgetattr { key, .. }
        | Command::Vinfo(key)
        | Command::Vismember { key, .. }
        | Command::Vlinks { key, .. }
        | Command::Vquery { key, .. }
        | Command::Vrandmember { key, .. }
        | Command::Vsetattr { key, .. }
        | Command::Vsim { key, .. }
        | Command::Xack { key, .. }
        | Command::Xackdel { key, .. }
        | Command::Xadd { key, .. }
        | Command::Xautoclaim { key, .. }
        | Command::Xcfgset { key, .. }
        | Command::Xclaim { key, .. }
        | Command::Xdel { key, .. }
        | Command::Xdelex { key, .. }
        | Command::XgroupCreate { key, .. }
        | Command::XgroupCreateConsumer { key, .. }
        | Command::XgroupDelConsumer { key, .. }
        | Command::XgroupDestroy { key, .. }
        | Command::XgroupSetId { key, .. }
        | Command::Xidmprecord { key, .. }
        | Command::Xinfo(crate::resp::XinfoSubcommand::Consumers { key, .. })
        | Command::Xinfo(crate::resp::XinfoSubcommand::Groups(key))
        | Command::Xinfo(crate::resp::XinfoSubcommand::Stream(key))
        | Command::Xinfo(crate::resp::XinfoSubcommand::StreamFull { key, .. })
        | Command::Xlen(key)
        | Command::Xpending { key, .. }
        | Command::Xrange { key, .. }
        | Command::Xrevrange { key, .. }
        | Command::Xsetid { key, .. }
        | Command::Xtrim { key, .. }
        | Command::Zadd { key, .. }
        | Command::Zcard(key)
        | Command::Zcount { key, .. }
        | Command::Zincrby { key, .. }
        | Command::Zlexcount { key, .. }
        | Command::Zmscore { key, .. }
        | Command::Zpopmax { key, .. }
        | Command::Zpopmin { key, .. }
        | Command::Zrandmember { key, .. }
        | Command::Zrange { key, .. }
        | Command::Zrank { key, .. }
        | Command::Zrem { key, .. }
        | Command::Zremrangebylex { key, .. }
        | Command::Zremrangebyrank { key, .. }
        | Command::Zremrangebyscore { key, .. }
        | Command::Zrevrank { key, .. }
        | Command::Zscan { key, .. }
        | Command::Zscore { key, .. } => Some(key),
        _ => None,
    }
}

pub fn cmd_primary_key(cmd: &Command) -> Option<&bytes::Bytes> {
    if let Some(key) = cmd_single_key(cmd) {
        return Some(key);
    }
    match cmd {
        Command::Exists(keys) => keys.first(),
        Command::Del(keys) | Command::Unlink(keys) => keys.first(),
        Command::Zrangestore { dst: key, .. }
        | Command::Sort { key, .. }
        | Command::Rename { key, .. }
        | Command::Copy { source: key, .. }
        | Command::Move { key, .. }
        | Command::Georadius { key, .. }
        | Command::Georadiusbymember { key, .. }
        | Command::Geosearchstore { key, .. }
        | Command::BfReserve { key, .. }
        | Command::BfAdd { key, .. }
        | Command::BfMadd { key, .. }
        | Command::BfExists { key, .. }
        | Command::BfMexists { key, .. }
        | Command::BfInfo(key)
        | Command::CfReserve { key, .. }
        | Command::CfAdd { key, .. }
        | Command::CfAddnx { key, .. }
        | Command::CfExists { key, .. }
        | Command::CfDel { key, .. }
        | Command::CfInfo(key)
        | Command::CmsInitbydim { key, .. }
        | Command::CmsInitbyprob { key, .. }
        | Command::CmsIncrby { key, .. }
        | Command::CmsQuery { key, .. }
        | Command::CmsInfo(key)
        | Command::TopkReserve { key, .. }
        | Command::TopkAdd { key, .. }
        | Command::TopkQuery { key, .. }
        | Command::TopkList(key)
        | Command::TopkInfo(key)
        | Command::ProbRestore { key, .. } => Some(key),
        Command::Smove { source, .. }
        | Command::Lmove { source, .. }
        | Command::Blmove { source, .. }
        | Command::Lmovem { source, .. }
        | Command::Blmovem { source, .. } => Some(source),
        Command::Touch(keys) => keys.first(),
        Command::Mget(keys) => keys.first(),
        Command::Pfcount { keys } => keys.first(),
        Command::Xread { keys, .. } | Command::Xreadgroup { keys, .. } => keys.first(),
        Command::Blpop { keys, .. }
        | Command::Brpop { keys, .. }
        | Command::Bzpopmin { keys, .. }
        | Command::Bzpopmax { keys, .. }
        | Command::Zmpop { keys, .. }
        | Command::Bzmpop { keys, .. } => keys.first(),
        Command::Sinter(keys)
        | Command::Sunion(keys)
        | Command::Sdiff(keys)
        | Command::Sintercard { keys, .. }
        | Command::Sunioncard { keys, .. }
        | Command::Sdiffcard { keys, .. } => keys.first(),
        Command::Sinterstore { destination, .. }
        | Command::Sunionstore { destination, .. }
        | Command::Sdiffstore { destination, .. } => Some(destination),
        Command::Zunionstore { destination, .. }
        | Command::Zinterstore { destination, .. }
        | Command::Zdiffstore { destination, .. } => Some(destination),
        Command::Zdiff { keys, .. }
        | Command::Zinter { keys, .. }
        | Command::Zunion { keys, .. }
        | Command::Zintercard { keys, .. } => keys.first(),
        Command::Mset(pairs) | Command::Msetnx(pairs) | Command::Msetex { pairs, .. } => {
            pairs.first().map(|(k, _)| k)
        }
        Command::Lcs { key1, .. } => Some(key1),
        Command::Bitop { destkey, .. } | Command::Pfmerge { destkey, .. } => Some(destkey),
        Command::Eval { keys, .. } | Command::Evalsha { keys, .. } => keys.first(),
        Command::Digest(key) => Some(key),
        Command::MemcachedGet { keys } => keys.first(),
        Command::PfdebugGetreg(key)
        | Command::PfdebugEncoding(key)
        | Command::PfdebugTodense(key) => Some(key),
        _ => None,
    }
}

pub fn for_each_cmd_key<'a, F: FnMut(&'a [u8])>(cmd: &'a Command, mut f: F) {
    if let Some(key) = cmd_single_key(cmd) {
        return f(key.as_ref());
    }
    match cmd {
        Command::Xnack { key, .. } => f(key.as_ref()),
        Command::Geosearchstore { dest, key, .. } => {
            f(dest.as_ref());
            f(key.as_ref());
        }
        Command::Georadius {
            key,
            store,
            storedist,
            ..
        }
        | Command::Georadiusbymember {
            key,
            store,
            storedist,
            ..
        } => {
            f(key.as_ref());
            if let Some(s) = store {
                f(s.as_ref());
            }
            if let Some(s) = storedist {
                f(s.as_ref());
            }
        }
        Command::BfReserve { key, .. }
        | Command::BfAdd { key, .. }
        | Command::BfMadd { key, .. }
        | Command::BfExists { key, .. }
        | Command::BfMexists { key, .. }
        | Command::BfInfo(key)
        | Command::CfReserve { key, .. }
        | Command::CfAdd { key, .. }
        | Command::CfAddnx { key, .. }
        | Command::CfExists { key, .. }
        | Command::CfDel { key, .. }
        | Command::CfInfo(key)
        | Command::CmsInitbydim { key, .. }
        | Command::CmsInitbyprob { key, .. }
        | Command::CmsIncrby { key, .. }
        | Command::CmsQuery { key, .. }
        | Command::CmsInfo(key)
        | Command::TopkReserve { key, .. }
        | Command::TopkAdd { key, .. }
        | Command::TopkQuery { key, .. }
        | Command::TopkList(key)
        | Command::TopkInfo(key)
        | Command::ProbRestore { key, .. } => f(key.as_ref()),
        // The keys it merges: WATCH, tracking, ACL key patterns and scripts'
        // shard checks all see them.
        Command::CrdtMerge(payload) => crate::crdt::for_each_payload_key(payload, f),

        Command::Smove {
            source,
            destination,
            ..
        }
        | Command::Zrangestore {
            dst: destination,
            src: source,
            ..
        }
        | Command::Lmove {
            source,
            destination,
            ..
        }
        | Command::Blmove {
            source,
            destination,
            ..
        }
        | Command::Lmovem {
            source,
            destination,
            ..
        }
        | Command::Blmovem {
            source,
            destination,
            ..
        } => {
            f(source.as_ref());
            f(destination.as_ref());
        }
        Command::Sort { key, store, .. } => {
            f(key.as_ref());
            if let Some(dest) = store {
                f(dest.as_ref());
            }
        }

        Command::Mget(keys) => {
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Del(keys)
        | Command::Unlink(keys)
        | Command::Exists(keys)
        | Command::Touch(keys) => {
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Pfcount { keys } => {
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Xread { keys, .. } | Command::Xreadgroup { keys, .. } => {
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Blpop { keys, .. }
        | Command::Brpop { keys, .. }
        | Command::Bzpopmin { keys, .. }
        | Command::Bzpopmax { keys, .. }
        | Command::Zmpop { keys, .. }
        | Command::Bzmpop { keys, .. } => {
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Sinter(keys)
        | Command::Sunion(keys)
        | Command::Sdiff(keys)
        | Command::Sintercard { keys, .. }
        | Command::Sunioncard { keys, .. }
        | Command::Sdiffcard { keys, .. } => {
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Sinterstore { destination, keys }
        | Command::Sunionstore { destination, keys }
        | Command::Sdiffstore { destination, keys } => {
            f(destination.as_ref());
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Zunionstore {
            destination, keys, ..
        }
        | Command::Zinterstore {
            destination, keys, ..
        }
        | Command::Zdiffstore { destination, keys } => {
            f(destination.as_ref());
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Zdiff { keys, .. }
        | Command::Zinter { keys, .. }
        | Command::Zunion { keys, .. }
        | Command::Zintercard { keys, .. } => {
            for k in keys {
                f(k.as_ref());
            }
        }

        Command::Mset(pairs) | Command::Msetnx(pairs) | Command::Msetex { pairs, .. } => {
            for (k, _) in pairs {
                f(k.as_ref());
            }
        }

        Command::Lcs { key1, key2, .. } => {
            f(key1.as_ref());
            f(key2.as_ref());
        }

        Command::Digest(key) => {
            f(key.as_ref());
        }

        Command::Rename { key, newkey, .. } => {
            f(key.as_ref());
            f(newkey.as_ref());
        }

        Command::Copy {
            source,
            destination,
            ..
        } => {
            f(source.as_ref());
            f(destination.as_ref());
        }

        Command::Move { key, .. } => {
            f(key.as_ref());
        }

        Command::Bitop {
            destkey, srckeys, ..
        }
        | Command::Pfmerge { destkey, srckeys } => {
            f(destkey.as_ref());
            for k in srckeys {
                f(k.as_ref());
            }
        }

        Command::PfdebugGetreg(k) | Command::PfdebugEncoding(k) | Command::PfdebugTodense(k) => {
            f(k.as_ref())
        }
        Command::Memory(crate::resp::MemorySubcommand::Usage { key: k }) => f(k.as_ref()),
        Command::Eval { keys, .. }
        | Command::Evalsha { keys, .. }
        | Command::Fcall { keys, .. }
        | Command::Lmpop { keys, .. }
        | Command::Blmpop { keys, .. }
        | Command::JsonMget { keys, .. }
        | Command::Stick(keys)
        | Command::Unstick(keys)
        | Command::MemcachedGet { keys } => {
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Migrate { key, keys, .. } => {
            if let Some(k) = key {
                f(k.as_ref());
            }
            for k in keys {
                f(k.as_ref());
            }
        }

        _ => {}
    }
}

/// CLUSTER SLOT-STATS accounting before a command from the read loop runs
/// (nothing unless it is on): counts its `in_bytes`, hands its slot to the
/// command's CPU statistics, and returns the slot its reply goes to.
#[inline]
pub(crate) fn slot_stats_before(
    router: &Router,
    acct: &mut crate::slot_stats::ClientAcct,
    cmd: &Command,
    in_multi: bool,
    in_bytes: u64,
) -> Option<u16> {
    if !crate::slot_stats::accounting(router.cluster_enabled) {
        return None;
    }
    use crate::slot_stats::TxRole;
    let role = match cmd {
        Command::Multi if !in_multi => TxRole::Multi,
        Command::Exec if in_multi => TxRole::Exec,
        Command::Discard if in_multi => TxRole::Discard,
        _ if in_multi => TxRole::Queued,
        _ => TxRole::None,
    };
    let slot = acct.before(role, command_slot(cmd), in_bytes);
    crate::slot_stats::hand_over(slot);
    slot
}

/// A command's keys and request size for HOTKEYS (its encoding, or near
/// enough for commands the AOF never logs).
pub(crate) fn hotkeys_command_info(cmd: &Command) -> (Vec<Bytes>, u64) {
    let keys: Vec<Bytes> = cmd_keys(cmd)
        .iter()
        .map(|k| Bytes::copy_from_slice(k))
        .collect();
    let net = crate::aof::command_to_resp(cmd).map_or_else(
        || keys.iter().map(|k| k.len() as u64 + 16).sum::<u64>() + 16,
        |b| b.len() as u64,
    );
    (keys, net)
}

/// The cluster slot a command is accounted to in CLUSTER SLOT-STATS: its
/// keys' (or sharded channels') slot when they all share one; `None` for
/// commands without keys or across slots.
pub fn command_slot(cmd: &Command) -> Option<u16> {
    let mut slot = None;
    let mut same = true;
    let mut see = |k: &[u8]| {
        let s = crate::router::key_slot(k);
        match slot {
            None => slot = Some(s),
            Some(p) if p != s => same = false,
            _ => {}
        }
    };
    match cmd {
        Command::Spublish { channel, .. } => see(channel),
        Command::Ssubscribe(chs) | Command::Sunsubscribe(chs) => chs.iter().for_each(|c| see(c)),
        _ => for_each_cmd_key(cmd, see),
    }
    if same { slot } else { None }
}

pub fn cmd_keys(cmd: &Command) -> Vec<&[u8]> {
    let mut v = Vec::new();
    for_each_cmd_key(cmd, |k| v.push(k));
    v
}

/// Canonical name of `cmd` (see [`crate::resp::CmdSpec::name`]).
#[inline(never)]
pub fn get_cmd_name(cmd: &Command) -> &'static str {
    cmd.spec().name
}

/// Key permissions (`crate::acl::KEY_READ` / `KEY_WRITE`) `cmd` needs on each
/// of its keys, from the command table's key specs. SET without GET only
/// overwrites (Redis setGetKeys). Unknown commands need both.
pub fn acl_key_perm(cmd: &Command) -> u8 {
    use crate::acl::{KEY_READ, KEY_WRITE};
    if let Command::Set { get: false, .. } = cmd {
        return KEY_WRITE;
    }
    crate::acl::command_index(acl_cmd_name(cmd))
        .map(|i| crate::acl_categories::COMMANDS[i].key_flags)
        .unwrap_or(KEY_READ | KEY_WRITE)
}

/// Name used for ACL checks (the `acl` of [`crate::resp::CmdSpec`]).
#[inline(never)]
pub fn acl_cmd_name(cmd: &Command) -> &'static str {
    cmd.spec().acl
}

/// Commands that run on one shard when all their keys are on it (the
/// rest go through the multi-shard paths even then). A guard keeps
/// multi-key forms of EXISTS / DEL / UNLINK / TOUCH / PFCOUNT off it.
pub(crate) fn runs_on_one_shard(cmd: &Command) -> bool {
    match cmd {
        Command::Exists(keys) if keys.len() == 1 => true,
        Command::Del(keys) | Command::Unlink(keys) if keys.len() == 1 => true,
        Command::Pfcount { keys } if keys.len() == 1 => true,
        Command::Touch(keys) if keys.len() == 1 => true,
        Command::Sismember { .. }
        | Command::Sadd { .. }
        | Command::Hset { .. }
        | Command::Hget { .. }
        | Command::Lpop { .. }
        | Command::Lpush { .. }
        | Command::Zadd { .. }
        | Command::Get(..)
        | Command::Getex { .. }
        | Command::Set { .. }
        | Command::Digest(..)
        | Command::IncrBy(..)
        | Command::Expire { .. }
        | Command::Persist(..)
        | Command::Ttl(..)
        | Command::Hsetnx { .. }
        | Command::HimportSet { .. }
        | Command::Himport(crate::resp::HimportSubcommand::Set { .. })
        | Command::Hmset { .. }
        | Command::Hmget { .. }
        | Command::Hdel { .. }
        | Command::Hexists { .. }
        | Command::Hlen(..)
        | Command::Hgetall(..)
        | Command::Hkeys(..)
        | Command::Hvals(..)
        | Command::Hstrlen { .. }
        | Command::Hgetdel { .. }
        | Command::Rpush { .. }
        | Command::Lpushx { .. }
        | Command::Rpushx { .. }
        | Command::Rpop { .. }
        | Command::Lrange { .. }
        | Command::Llen(..)
        | Command::Lindex { .. }
        | Command::Srem { .. }
        | Command::Smembers(..)
        | Command::Scard(..)
        | Command::Spop { .. }
        | Command::Zrem { .. }
        | Command::Zscore { .. }
        | Command::Zcard(..)
        | Command::Zrank { .. }
        | Command::Zrevrank { .. }
        | Command::Zcount { .. }
        | Command::Zincrby { .. }
        | Command::Zrange { .. }
        | Command::Zpopmin { .. }
        | Command::Zpopmax { .. }
        | Command::Type(..)
        | Command::Setnx { .. }
        | Command::Getset { .. }
        | Command::Getdel(..)
        | Command::Append { .. }
        | Command::Strlen(..)
        | Command::Expiretime(..)
        | Command::Setbit { .. }
        | Command::Getbit { .. }
        | Command::Bitcount { .. }
        | Command::Bitpos { .. }
        | Command::Bitfield { .. }
        | Command::Pfadd { .. }
        | Command::PfdebugGetreg(..)
        | Command::PfdebugEncoding(..)
        | Command::PfdebugTodense(..)
        | Command::Dump(..)
        | Command::Restore { .. }
        | Command::Xadd { .. }
        | Command::Xcfgset { .. }
        | Command::Xsetid { .. }
        | Command::Xdelex { .. }
        | Command::Xidmprecord { .. }
        | Command::Xlen(..)
        | Command::Xrange { .. }
        | Command::Xrevrange { .. }
        | Command::Xdel { .. }
        | Command::Xtrim { .. }
        | Command::XgroupCreate { .. }
        | Command::XgroupDestroy { .. }
        | Command::XgroupCreateConsumer { .. }
        | Command::XgroupDelConsumer { .. }
        | Command::XgroupSetId { .. }
        | Command::Xack { .. }
        | Command::Xackdel { .. }
        | Command::Xnack { .. }
        | Command::Xpending { .. }
        | Command::Hincrby { .. }
        | Command::Hincrbyfloat { .. }
        | Command::Hrandfield { .. }
        | Command::Hscan { .. }
        | Command::Smismember { .. }
        | Command::Srandmember { .. }
        | Command::Sscan { .. }
        | Command::Zmscore { .. }
        | Command::Zrandmember { .. }
        | Command::Zremrangebyrank { .. }
        | Command::Zremrangebyscore { .. }
        | Command::Zremrangebylex { .. }
        | Command::Zlexcount { .. }
        | Command::Zscan { .. }
        | Command::Ltrim { .. }
        | Command::Lset { .. }
        | Command::Lrem { .. }
        | Command::Lpos { .. }
        | Command::Linsert { .. }
        | Command::Incrbyfloat { .. }
        | Command::Increx { .. }
        | Command::Setrange { .. }
        | Command::Getrange { .. }
        | Command::JsonSet { .. }
        | Command::JsonGet { .. }
        | Command::JsonDel { .. }
        | Command::JsonType { .. }
        | Command::JsonNumIncrBy { .. }
        | Command::JsonNumMultBy { .. }
        | Command::JsonStrAppend { .. }
        | Command::JsonStrLen { .. }
        | Command::JsonArrAppend { .. }
        | Command::JsonArrLen { .. }
        | Command::JsonArrPop { .. }
        | Command::JsonObjKeys { .. }
        | Command::JsonObjLen { .. }
        | Command::JsonToggle { .. }
        | Command::JsonClear { .. }
        | Command::Geoadd { .. }
        | Command::Geodist { .. }
        | Command::Geopos { .. }
        | Command::Geohash { .. }
        | Command::Georadius { .. }
        | Command::Georadiusbymember { .. }
        | Command::Geosearch { .. }
        | Command::Geosearchstore { .. }
        | Command::BfReserve { .. }
        | Command::BfAdd { .. }
        | Command::BfMadd { .. }
        | Command::BfExists { .. }
        | Command::BfMexists { .. }
        | Command::BfInfo(..)
        | Command::CfReserve { .. }
        | Command::CfAdd { .. }
        | Command::CfAddnx { .. }
        | Command::CfExists { .. }
        | Command::CfDel { .. }
        | Command::CfInfo(..)
        | Command::CmsInitbydim { .. }
        | Command::CmsInitbyprob { .. }
        | Command::CmsIncrby { .. }
        | Command::CmsQuery { .. }
        | Command::CmsInfo(..)
        | Command::TopkReserve { .. }
        | Command::TopkAdd { .. }
        | Command::TopkQuery { .. }
        | Command::TopkList(..)
        | Command::TopkInfo(..)
        | Command::ProbRestore { .. }
        | Command::Sticky(..)
        | Command::Delex { .. }
        | Command::MemcachedSet { .. }
        | Command::MemcachedAdd { .. }
        | Command::MemcachedReplace { .. }
        | Command::MemcachedDelete { .. }
        | Command::MemcachedIncr { .. }
        | Command::MemcachedDecr { .. }
        | Command::CrdtSet { .. }
        | Command::CrdtGet(..)
        | Command::CrdtDel(..)
        | Command::CrdtIncrby { .. }
        | Command::CrdtSadd { .. }
        | Command::CrdtSmembers(..)
        | Command::CrdtSrem { .. }
        | Command::SemanticSet { .. }
        | Command::SemanticGet { .. }
        | Command::SemanticDel { .. }
        | Command::SemanticFlush(..)
        | Command::SemanticInfo(..)
        | Command::AgentMemAdd { .. }
        | Command::AgentMemContext { .. }
        | Command::AgentMemCompact { .. }
        | Command::AgentMemInfo(..)
        | Command::AgentMemClear(..)
        | Command::LlmQuotaReserve { .. }
        | Command::LlmQuotaSettle { .. }
        | Command::LlmQuotaInfo(..)
        | Command::AgentCheckpointPut { .. }
        | Command::AgentCheckpointGet { .. }
        | Command::AgentCheckpointHistory { .. }
        | Command::AgentToolClaim { .. }
        | Command::AgentToolComplete { .. }
        | Command::Vadd { .. }
        | Command::Vquery { .. }
        | Command::Vsim { .. }
        | Command::Vdist { .. }
        | Command::Vdel { .. }
        | Command::Vinfo(..)
        | Command::Vcard(..)
        | Command::Vdim(..)
        | Command::Vemb { .. }
        | Command::Vlinks { .. }
        | Command::Vrandmember { .. }
        | Command::Vsetattr { .. }
        | Command::Vgetattr { .. }
        | Command::Vismember { .. }
        | Command::Object(crate::resp::ObjectSubcommand::Encoding(..))
        | Command::Object(crate::resp::ObjectSubcommand::Freq(..))
        | Command::Object(crate::resp::ObjectSubcommand::Idletime(..))
        | Command::Object(crate::resp::ObjectSubcommand::Refcount(..))
        | Command::Xinfo(crate::resp::XinfoSubcommand::Stream(..))
        | Command::Xinfo(crate::resp::XinfoSubcommand::StreamFull { .. })
        | Command::Xinfo(crate::resp::XinfoSubcommand::Groups(..))
        | Command::Xinfo(crate::resp::XinfoSubcommand::Consumers { .. })
        | Command::Hexpire { .. }
        | Command::Httl { .. }
        | Command::Hpersist { .. }
        | Command::Hgetex { .. }
        | Command::Hsetex { .. }
        | Command::Xclaim { .. }
        | Command::Xautoclaim { .. }
        | Command::Move { .. }
        | Command::Zrangestore { .. }
        | Command::Smove { .. }
        | Command::Lmove { .. }
        | Command::Lmovem { .. }
        | Command::Blmovem { .. }
        | Command::Sort { .. }
        | Command::Rename { .. }
        | Command::Copy { .. }
        | Command::Pfmerge { .. }
        | Command::Bitop { .. }
        | Command::Mget(..)
        | Command::Mset(..)
        | Command::Xread { .. }
        | Command::Xreadgroup { .. }
        | Command::Sinter(..)
        | Command::Sunion(..)
        | Command::Sdiff(..)
        | Command::Zdiff { .. }
        | Command::Zinter { .. }
        | Command::Zunion { .. }
        | Command::Sinterstore { .. }
        | Command::Sunionstore { .. }
        | Command::Sdiffstore { .. }
        | Command::Zunionstore { .. }
        | Command::Zinterstore { .. }
        | Command::Zdiffstore { .. } => true,
        _ => false,
    }
}

/// The one shard that runs `cmd`: the shard of all its keys, for a command
/// that runs on one shard; `None` otherwise (keys on several shards, no
/// keys, or a command that always takes a multi-shard path).
pub fn target_shard_of_cmd(cmd: &Command, num_shards: usize) -> Option<usize> {
    // GET and SET skip the generic walk below: they are most of the traffic.
    if let Command::Get(key) | Command::Set { key, .. } = cmd {
        return Some(target_shard(key, num_shards));
    }
    if !runs_on_one_shard(cmd) {
        return None;
    }
    let mut shard = None;
    let mut same = true;
    for_each_cmd_key(cmd, |k| {
        let s = target_shard(k, num_shards);
        match shard {
            None => shard = Some(s),
            Some(p) if p != s => same = false,
            _ => {}
        }
    });
    if same { shard } else { None }
}

/// Which container a HDEL/SREM/ZREM fast path removes from.
#[derive(Clone, Copy)]
pub(crate) enum RemKind {
    Hash,
    Set,
    ZSet,
}

#[inline(always)]
pub fn target_shard_and_hash_of_cmd(cmd: &Command, num_shards: usize) -> Option<(usize, u64)> {
    match cmd {
        Command::Exists(keys) if keys.len() == 1 => {
            Some(crate::router::target_shard_and_hash(&keys[0], num_shards))
        }
        Command::Touch(keys) if keys.len() == 1 => {
            Some(crate::router::target_shard_and_hash(&keys[0], num_shards))
        }
        Command::Del(keys) | Command::Unlink(keys) if keys.len() == 1 => {
            Some(crate::router::target_shard_and_hash(&keys[0], num_shards))
        }
        Command::Sismember { key, .. }
        | Command::Smismember { key, .. }
        | Command::Sadd { key, .. }
        | Command::Hset { key, .. }
        | Command::Hget { key, .. }
        | Command::Hmget { key, .. }
        | Command::Lpop { key, .. }
        | Command::Lpush { key, .. }
        | Command::Rpush { key, .. }
        | Command::Spop { key, .. }
        | Command::Zpopmin { key, .. }
        | Command::Hdel { key, .. }
        | Command::Srem { key, .. }
        | Command::Zrem { key, .. }
        | Command::Zadd { key, .. }
        | Command::Zmscore { key, .. }
        | Command::Get(key)
        | Command::Set { key, .. }
        | Command::IncrBy(key, _, _)
        | Command::Lrange { key, .. }
        | Command::Zrange { key, .. } => {
            Some(crate::router::target_shard_and_hash(key, num_shards))
        }
        _ => target_shard_of_cmd(cmd, num_shards).map(|s| {
            let h = cmd_primary_key(cmd)
                .map(|k| crate::table::hash_key(k))
                .unwrap_or(0);
            (s, h)
        }),
    }
}

/// Re-indexes the full, binary-safe content of HASH `key` into local and global search indexes.
pub(crate) fn reindex_hash_for_search(db: &mut ShardDb, key: &[u8]) {
    let raw = db.reindex_hash_local(key);
    let key_str = String::from_utf8_lossy(key);
    if raw.is_empty() {
        crate::search::delete_document_hook(&key_str);
    } else {
        crate::search::index_document_hook(&key_str, &raw);
    }
}

/// Calls `f` with each key a read command reads, for client tracking and
/// keyspace hit/miss statistics.
pub(crate) fn for_each_read_key(cmd: &Command, mut f: impl FnMut(&[u8])) {
    match cmd {
        Command::Get(k)
        | Command::Ttl(k, _)
        | Command::Expiretime(k, _)
        | Command::Hlen(k)
        | Command::Hgetall(k)
        | Command::Hkeys(k)
        | Command::Hvals(k)
        | Command::Llen(k)
        | Command::Smembers(k)
        | Command::Scard(k)
        | Command::Zcard(k)
        | Command::Type(k)
        | Command::Strlen(k)
        | Command::Dump(k)
        | Command::Xlen(k) => f(k.as_ref()),
        Command::Hget { key, .. }
        | Command::Hmget { key, .. }
        | Command::Hexists { key, .. }
        | Command::Hstrlen { key, .. }
        | Command::Hrandfield { key, .. }
        | Command::Hscan { key, .. }
        | Command::Lrange { key, .. }
        | Command::Lindex { key, .. }
        | Command::Lpos { key, .. }
        | Command::Sismember { key, .. }
        | Command::Smismember { key, .. }
        | Command::Srandmember { key, .. }
        | Command::Sscan { key, .. }
        | Command::Zscore { key, .. }
        | Command::Zmscore { key, .. }
        | Command::Zrank { key, .. }
        | Command::Zrevrank { key, .. }
        | Command::Zcount { key, .. }
        | Command::Zlexcount { key, .. }
        | Command::Zrange { key, .. }
        | Command::Zrandmember { key, .. }
        | Command::Zscan { key, .. }
        | Command::Getbit { key, .. }
        | Command::Bitcount { key, .. }
        | Command::Bitpos { key, .. }
        | Command::Getrange { key, .. }
        | Command::Xrange { key, .. }
        | Command::Xrevrange { key, .. }
        | Command::Xpending { key, .. } => f(key.as_ref()),
        Command::Exists(keys) => {
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Mget(keys)
        | Command::Pfcount { keys }
        | Command::Sinter(keys)
        | Command::Sunion(keys)
        | Command::Sdiff(keys) => {
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Sintercard { keys, .. }
        | Command::Sunioncard { keys, .. }
        | Command::Sdiffcard { keys, .. }
        | Command::Zdiff { keys, .. }
        | Command::Zinter { keys, .. }
        | Command::Zunion { keys, .. } => {
            for k in keys {
                f(k.as_ref());
            }
        }
        Command::Sort {
            key, store: None, ..
        } => f(key.as_ref()),
        _ => {}
    }
}
