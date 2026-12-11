//! Facts about each command kept in one place: one exhaustive match over
//! `Command` (no wildcard), so a new variant doesn't compile until it says
//! what it is called.

use super::{
    AclSubcommand as A, ClientSubcommand, ClusterSubcommand as C, Command, HimportSubcommand,
    IncrName, MemorySubcommand as M, ObjectSubcommand, XinfoSubcommand as XI,
};

/// What a command is called, wherever a name is needed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CmdSpec {
    /// Canonical name (`get_cmd_name`): command stats, MONITOR, errors.
    pub name: &'static str,
    /// Name for ACL checks: `container|sub` where the subcommands of a
    /// container have different ACL categories. Unresolved containers keep
    /// the bare container name, which the ACL layer only permits if every
    /// subcommand is permitted.
    pub acl: &'static str,
    /// Name INFO commandstats and LATENCY HISTOGRAM count under: CONFIG,
    /// XGROUP and XINFO are split into their subcommands like Redis does.
    pub stat: &'static str,
    /// [`WRITE`] | [`ONE_SHARD`] | [`REDACT`].
    pub flags: u8,
}

/// Changes the dataset: replicas refuse it, it is propagated and logged to
/// the AOF. EVAL, EVALSHA and FCALL decide per script
/// ([`Command::is_write_command`]). Matches the Valkey command table's
/// @write category (a test checks), except for XGROUP HELP and the
/// read-only subcommands of rudis's own families (JSON, BF, FT, ...), which
/// share one coarse ACL name tagged @write.
pub const WRITE: u8 = 1;
/// Runs on one shard when all its keys are on it; the rest go through the
/// multi-shard paths even then. EXISTS / DEL / UNLINK / TOUCH / PFCOUNT
/// with one key are added in `runs_on_one_shard`.
pub const ONE_SHARD: u8 = 2;
/// Its arguments hold secrets or settings: MONITOR and SLOWLOG show a
/// reconstruction, never the arguments as sent.
pub const REDACT: u8 = 4;

type S = CmdSpec;

impl CmdSpec {
    #[inline]
    const fn n(name: &'static str) -> Self {
        CmdSpec {
            name,
            acl: name,
            stat: name,
            flags: 0,
        }
    }

    #[inline]
    const fn acl(self, acl: &'static str) -> Self {
        CmdSpec { acl, ..self }
    }

    #[inline]
    const fn f(self, flags: u8) -> Self {
        CmdSpec { flags, ..self }
    }

    #[inline]
    pub const fn has(&self, flag: u8) -> bool {
        self.flags & flag != 0
    }

    #[inline]
    const fn stat(self, stat: &'static str) -> Self {
        CmdSpec { stat, ..self }
    }
}

impl Command {
    #[inline]
    pub fn spec(&self) -> &'static CmdSpec {
        match self {
            Command::Auth { .. } => &const { S::n("AUTH").f(REDACT) },
            Command::Acl(sub) => match sub {
                A::List => &const { S::n("ACL").acl("acl|list").f(REDACT) },
                A::Users => &const { S::n("ACL").acl("acl|users").f(REDACT) },
                A::GetUser(_) => &const { S::n("ACL").acl("acl|getuser").f(REDACT) },
                A::SetUser { .. } => &const { S::n("ACL").acl("acl|setuser").f(REDACT) },
                A::DelUser(_) => &const { S::n("ACL").acl("acl|deluser").f(REDACT) },
                A::WhoAmI => &const { S::n("ACL").acl("acl|whoami").f(REDACT) },
                A::Cat(_) => &const { S::n("ACL").acl("acl|cat").f(REDACT) },
                A::GenPass(_) => &const { S::n("ACL").acl("acl|genpass").f(REDACT) },
                A::DryRun { .. } => &const { S::n("ACL").acl("acl|dryrun").f(REDACT) },
                A::Log(_) | A::LogReset => &const { S::n("ACL").acl("acl|log").f(REDACT) },
                A::Save => &const { S::n("ACL").acl("acl|save").f(REDACT) },
                A::Load => &const { S::n("ACL").acl("acl|load").f(REDACT) },
                A::Help => &const { S::n("ACL").acl("acl|help").f(REDACT) },
            },
            Command::Blpop { .. } => &const { S::n("BLPOP").f(WRITE) },
            Command::Brpop { .. } => &const { S::n("BRPOP").f(WRITE) },
            Command::Lmpop { .. } => &const { S::n("LMPOP").f(WRITE) },
            Command::Blmpop { .. } => &const { S::n("BLMPOP").f(WRITE) },
            Command::Sinter(_) => &const { S::n("SINTER").f(ONE_SHARD) },
            Command::Sunion(_) => &const { S::n("SUNION").f(ONE_SHARD) },
            Command::Sdiff(_) => &const { S::n("SDIFF").f(ONE_SHARD) },
            Command::Sinterstore { .. } => &const { S::n("SINTERSTORE").f(WRITE | ONE_SHARD) },
            Command::Sunionstore { .. } => &const { S::n("SUNIONSTORE").f(WRITE | ONE_SHARD) },
            Command::Sdiffstore { .. } => &const { S::n("SDIFFSTORE").f(WRITE | ONE_SHARD) },
            Command::Sintercard { .. } => &const { S::n("SINTERCARD") },
            Command::Sunioncard { .. } => &const { S::n("SUNIONCARD") },
            Command::Sdiffcard { .. } => &const { S::n("SDIFFCARD") },
            Command::Zunionstore { .. } => &const { S::n("ZUNIONSTORE").f(WRITE | ONE_SHARD) },
            Command::Zinterstore { .. } => &const { S::n("ZINTERSTORE").f(WRITE | ONE_SHARD) },
            Command::Zdiffstore { .. } => &const { S::n("ZDIFFSTORE").f(WRITE | ONE_SHARD) },
            Command::Zdiff { .. } => &const { S::n("ZDIFF").f(ONE_SHARD) },
            Command::Zinter { .. } => &const { S::n("ZINTER").f(ONE_SHARD) },
            Command::Zunion { .. } => &const { S::n("ZUNION").f(ONE_SHARD) },
            Command::Zintercard { .. } => &const { S::n("ZINTERCARD") },
            Command::Get(_) => &const { S::n("GET").f(ONE_SHARD) },
            Command::Getex { .. } => &const { S::n("GETEX").f(WRITE | ONE_SHARD) },
            Command::Set { .. } => &const { S::n("SET").f(WRITE | ONE_SHARD) },
            Command::Mget(_) => &const { S::n("MGET").f(ONE_SHARD) },
            Command::Mset(_) => &const { S::n("MSET").f(WRITE | ONE_SHARD) },
            Command::Msetex { .. } => &const { S::n("MSETEX").f(WRITE) },
            Command::Lcs { .. } => &const { S::n("LCS") },
            Command::Digest(_) => &const { S::n("DIGEST").f(ONE_SHARD) },
            Command::Del(_) => &const { S::n("DEL").f(WRITE) },
            Command::Unlink(_) => &const { S::n("UNLINK").f(WRITE) },
            Command::Exists(_) => &const { S::n("EXISTS") },
            Command::IncrBy(_, _, name) => match name {
                IncrName::Incr => &const { S::n("INCR").f(WRITE | ONE_SHARD) },
                IncrName::Decr => &const { S::n("DECR").f(WRITE | ONE_SHARD) },
                IncrName::IncrBy => &const { S::n("INCRBY").f(WRITE | ONE_SHARD) },
                IncrName::DecrBy => &const { S::n("DECRBY").f(WRITE | ONE_SHARD) },
            },
            Command::Expire { .. } => &const { S::n("EXPIRE").f(WRITE | ONE_SHARD) },
            Command::Persist(_) => &const { S::n("PERSIST").f(WRITE | ONE_SHARD) },
            Command::Ttl(_, _) => &const { S::n("TTL").f(ONE_SHARD) },
            Command::Cluster(sub) => match sub {
                C::KeySlot(_) => &const { S::n("CLUSTER").acl("cluster|keyslot") },
                C::CountKeysInSlot(_) => &const { S::n("CLUSTER").acl("cluster|countkeysinslot") },
                C::GetKeysInSlot(..) => &const { S::n("CLUSTER").acl("cluster|getkeysinslot") },
                C::Slots => &const { S::n("CLUSTER").acl("cluster|slots") },
                C::Shards => &const { S::n("CLUSTER").acl("cluster|shards") },
                C::Links => &const { S::n("CLUSTER").acl("cluster|links") },
                C::Nodes => &const { S::n("CLUSTER").acl("cluster|nodes") },
                C::Info => &const { S::n("CLUSTER").acl("cluster|info") },
                C::MyId => &const { S::n("CLUSTER").acl("cluster|myid") },
                C::Migration(_) => &const { S::n("CLUSTER").acl("cluster|migration") },
                _ => &const { S::n("CLUSTER").acl("cluster") },
            },
            Command::Client(sub) => match sub {
                ClientSubcommand::List(..) => &const { S::n("client|list") },
                ClientSubcommand::Info => &const { S::n("client|info") },
                ClientSubcommand::SetName(_) => &const { S::n("client|setname") },
                ClientSubcommand::GetName => &const { S::n("client|getname") },
                ClientSubcommand::Id => &const { S::n("client|id") },
                ClientSubcommand::Tracking { .. } => &const { S::n("client|tracking") },
                ClientSubcommand::Caching(_) => &const { S::n("client|caching") },
                ClientSubcommand::GetRedir => &const { S::n("client|getredir") },
                ClientSubcommand::TrackingInfo => &const { S::n("client|trackinginfo") },
                ClientSubcommand::Kill(_) => &const { S::n("client|kill") },
                ClientSubcommand::Unblock { .. } => &const { S::n("client|unblock") },
                ClientSubcommand::Pause(_, _) => &const { S::n("client|pause") },
                ClientSubcommand::Unpause => &const { S::n("client|unpause") },
                ClientSubcommand::NoTouch(_) => &const { S::n("client|no-touch") },
                ClientSubcommand::NoEvict(_) => &const { S::n("client|no-evict") },
                ClientSubcommand::SetInfo { .. } => &const { S::n("client|setinfo") },
                ClientSubcommand::Reply(_) => &const { S::n("client|reply") },
            },
            Command::Asking => &const { S::n("ASKING") },
            Command::Migrate { .. } => &const { S::n("MIGRATE").f(WRITE | REDACT) },
            Command::Hset { .. } => &const { S::n("HSET").f(WRITE | ONE_SHARD) },
            Command::Hsetnx { .. } => &const { S::n("HSETNX").f(WRITE | ONE_SHARD) },
            Command::HimportSet { .. } | Command::Himport(HimportSubcommand::Set { .. }) => {
                &const { S::n("HIMPORT").f(WRITE | ONE_SHARD) }
            }
            Command::Himport(_) => &const { S::n("HIMPORT") },
            Command::Hmset { .. } => &const { S::n("HMSET").f(WRITE | ONE_SHARD) },
            Command::Hget { .. } => &const { S::n("HGET").f(ONE_SHARD) },
            Command::Hmget { .. } => &const { S::n("HMGET").f(ONE_SHARD) },
            Command::Hdel { .. } => &const { S::n("HDEL").f(WRITE | ONE_SHARD) },
            Command::Hexists { .. } => &const { S::n("HEXISTS").f(ONE_SHARD) },
            Command::Hlen(_) => &const { S::n("HLEN").f(ONE_SHARD) },
            Command::Hgetall(_) => &const { S::n("HGETALL").f(ONE_SHARD) },
            Command::Hkeys(_) => &const { S::n("HKEYS").f(ONE_SHARD) },
            Command::Hvals(_) => &const { S::n("HVALS").f(ONE_SHARD) },
            Command::Hstrlen { .. } => &const { S::n("HSTRLEN").f(ONE_SHARD) },
            Command::Hgetdel { .. } => &const { S::n("HGETDEL").f(WRITE | ONE_SHARD) },
            Command::Hincrby { .. } => &const { S::n("HINCRBY").f(WRITE | ONE_SHARD) },
            Command::Hincrbyfloat { .. } => &const { S::n("HINCRBYFLOAT").f(WRITE | ONE_SHARD) },
            Command::Hrandfield { .. } => &const { S::n("HRANDFIELD").f(ONE_SHARD) },
            Command::Hscan { .. } => &const { S::n("HSCAN").f(ONE_SHARD) },
            Command::Lpush { .. } => &const { S::n("LPUSH").f(WRITE | ONE_SHARD) },
            Command::Rpush { .. } => &const { S::n("RPUSH").f(WRITE | ONE_SHARD) },
            Command::Lpushx { .. } => &const { S::n("LPUSHX").f(WRITE | ONE_SHARD) },
            Command::Rpushx { .. } => &const { S::n("RPUSHX").f(WRITE | ONE_SHARD) },
            Command::Lpop { .. } => &const { S::n("LPOP").f(WRITE | ONE_SHARD) },
            Command::Rpop { .. } => &const { S::n("RPOP").f(WRITE | ONE_SHARD) },
            Command::Lrange { .. } => &const { S::n("LRANGE").f(ONE_SHARD) },
            Command::Llen(_) => &const { S::n("LLEN").f(ONE_SHARD) },
            Command::Lindex { .. } => &const { S::n("LINDEX").f(ONE_SHARD) },
            Command::Ltrim { .. } => &const { S::n("LTRIM").f(WRITE | ONE_SHARD) },
            Command::Lset { .. } => &const { S::n("LSET").f(WRITE | ONE_SHARD) },
            Command::Lrem { .. } => &const { S::n("LREM").f(WRITE | ONE_SHARD) },
            Command::Lpos { .. } => &const { S::n("LPOS").f(ONE_SHARD) },
            Command::Linsert { .. } => &const { S::n("LINSERT").f(WRITE | ONE_SHARD) },
            Command::Sort { readonly, .. } => {
                if *readonly {
                    &const { S::n("SORT_RO").f(ONE_SHARD) }
                } else {
                    &const { S::n("SORT").f(WRITE | ONE_SHARD) }
                }
            }
            Command::Lmove { is_rpoplpush, .. } => {
                if *is_rpoplpush {
                    &const { S::n("RPOPLPUSH").f(WRITE | ONE_SHARD) }
                } else {
                    &const { S::n("LMOVE").f(WRITE | ONE_SHARD) }
                }
            }
            Command::Blmove { is_rpoplpush, .. } => {
                if *is_rpoplpush {
                    &const { S::n("BRPOPLPUSH").f(WRITE) }
                } else {
                    &const { S::n("BLMOVE").f(WRITE) }
                }
            }
            Command::Lmovem { .. } => &const { S::n("LMOVEM").f(WRITE | ONE_SHARD) },
            Command::Blmovem { .. } => &const { S::n("BLMOVEM").f(WRITE | ONE_SHARD) },
            Command::Sadd { .. } => &const { S::n("SADD").f(WRITE | ONE_SHARD) },
            Command::Srem { .. } => &const { S::n("SREM").f(WRITE | ONE_SHARD) },
            Command::Smembers(_) => &const { S::n("SMEMBERS").f(ONE_SHARD) },
            Command::Sismember { .. } => &const { S::n("SISMEMBER").f(ONE_SHARD) },
            Command::Smismember { .. } => &const { S::n("SMISMEMBER").f(ONE_SHARD) },
            Command::Scard(_) => &const { S::n("SCARD").f(ONE_SHARD) },
            Command::Spop { .. } => &const { S::n("SPOP").f(WRITE | ONE_SHARD) },
            Command::Srandmember { .. } => &const { S::n("SRANDMEMBER").f(ONE_SHARD) },
            Command::Smove { .. } => &const { S::n("SMOVE").f(WRITE | ONE_SHARD) },
            Command::Sscan { .. } => &const { S::n("SSCAN").f(ONE_SHARD) },
            Command::Zadd { .. } => &const { S::n("ZADD").f(WRITE | ONE_SHARD) },
            Command::Zrem { .. } => &const { S::n("ZREM").f(WRITE | ONE_SHARD) },
            Command::Zscore { .. } => &const { S::n("ZSCORE").f(ONE_SHARD) },
            Command::Zmscore { .. } => &const { S::n("ZMSCORE").f(ONE_SHARD) },
            Command::Zcard(_) => &const { S::n("ZCARD").f(ONE_SHARD) },
            Command::Zrank { .. } => &const { S::n("ZRANK").f(ONE_SHARD) },
            Command::Zrevrank { .. } => &const { S::n("ZREVRANK").f(ONE_SHARD) },
            Command::Zcount { .. } => &const { S::n("ZCOUNT").f(ONE_SHARD) },
            Command::Zlexcount { .. } => &const { S::n("ZLEXCOUNT").f(ONE_SHARD) },
            Command::Zincrby { .. } => &const { S::n("ZINCRBY").f(WRITE | ONE_SHARD) },
            Command::Zrange { .. } => &const { S::n("ZRANGE").f(ONE_SHARD) },
            Command::Zrangestore { .. } => &const { S::n("ZRANGESTORE").f(WRITE | ONE_SHARD) },
            Command::Zpopmin { .. } => &const { S::n("ZPOPMIN").f(WRITE | ONE_SHARD) },
            Command::Zpopmax { .. } => &const { S::n("ZPOPMAX").f(WRITE | ONE_SHARD) },
            Command::Bzpopmin { .. } => &const { S::n("BZPOPMIN").f(WRITE) },
            Command::Bzpopmax { .. } => &const { S::n("BZPOPMAX").f(WRITE) },
            Command::Zmpop { .. } => &const { S::n("ZMPOP").f(WRITE) },
            Command::Bzmpop { .. } => &const { S::n("BZMPOP").f(WRITE) },
            Command::Zrandmember { .. } => &const { S::n("ZRANDMEMBER").f(ONE_SHARD) },
            Command::Zremrangebyrank { .. } => {
                &const { S::n("ZREMRANGEBYRANK").f(WRITE | ONE_SHARD) }
            }
            Command::Zremrangebyscore { .. } => {
                &const { S::n("ZREMRANGEBYSCORE").f(WRITE | ONE_SHARD) }
            }
            Command::Zremrangebylex { .. } => {
                &const { S::n("ZREMRANGEBYLEX").f(WRITE | ONE_SHARD) }
            }
            Command::Zscan { .. } => &const { S::n("ZSCAN").f(ONE_SHARD) },
            Command::Incrbyfloat { .. } => &const { S::n("INCRBYFLOAT").f(WRITE | ONE_SHARD) },
            Command::Increx { .. } => &const { S::n("INCREX").f(WRITE | ONE_SHARD) },
            Command::Setrange { .. } => &const { S::n("SETRANGE").f(WRITE | ONE_SHARD) },
            Command::Getrange { .. } => &const { S::n("GETRANGE").f(ONE_SHARD) },
            Command::Hello { .. } => &const { S::n("HELLO").f(REDACT) },
            Command::Reset => &const { S::n("RESET") },
            Command::Time => &const { S::n("TIME") },
            Command::Echo(_) => &const { S::n("ECHO") },
            Command::Type(_) => &const { S::n("TYPE").f(ONE_SHARD) },
            Command::Dbsize => &const { S::n("DBSIZE") },
            Command::KeyspaceStats => &const { S::n("KEYSPACESTATS") },
            Command::Select(_) => &const { S::n("SELECT") },
            Command::Slowlog(_) => &const { S::n("SLOWLOG") },
            Command::Commandlog(args) => match args.first() {
                Some(a) if a.eq_ignore_ascii_case(b"get") => {
                    &const { S::n("COMMANDLOG").acl("commandlog|get") }
                }
                Some(a) if a.eq_ignore_ascii_case(b"len") => {
                    &const { S::n("COMMANDLOG").acl("commandlog|len") }
                }
                Some(a) if a.eq_ignore_ascii_case(b"reset") => {
                    &const { S::n("COMMANDLOG").acl("commandlog|reset") }
                }
                Some(a) if a.eq_ignore_ascii_case(b"help") => {
                    &const { S::n("COMMANDLOG").acl("commandlog|help") }
                }
                _ => &const { S::n("COMMANDLOG").acl("commandlog") },
            },
            Command::Lolwut(_) => &const { S::n("LOLWUT").acl("lolwut") },
            Command::Sentinel(_) => &const { S::n("SENTINEL").acl("sentinel").f(REDACT) },
            Command::Flushdb => &const { S::n("FLUSHDB").f(WRITE) },
            Command::Flushall => &const { S::n("FLUSHALL").f(WRITE) },
            Command::Swapdb { .. } => &const { S::n("SWAPDB").f(WRITE) },
            Command::Touch(_) => &const { S::n("TOUCH") },
            Command::Rename { nx: false, .. } => &const { S::n("RENAME").f(WRITE | ONE_SHARD) },
            Command::Rename { nx: true, .. } => &const { S::n("RENAMENX").f(WRITE | ONE_SHARD) },
            Command::Copy { .. } => &const { S::n("COPY").f(WRITE | ONE_SHARD) },
            Command::Move { .. } => &const { S::n("MOVE").f(WRITE | ONE_SHARD) },
            Command::Setnx { .. } => &const { S::n("SETNX").f(WRITE | ONE_SHARD) },
            Command::Getset { .. } => &const { S::n("GETSET").f(WRITE | ONE_SHARD) },
            Command::Getdel(_) => &const { S::n("GETDEL").f(WRITE | ONE_SHARD) },
            Command::Append { .. } => &const { S::n("APPEND").f(WRITE | ONE_SHARD) },
            Command::Strlen(_) => &const { S::n("STRLEN").f(ONE_SHARD) },
            Command::Msetnx(_) => &const { S::n("MSETNX").f(WRITE) },
            Command::Save => &const { S::n("SAVE") },
            Command::Bgsave { .. } => &const { S::n("BGSAVE") },
            Command::Bgrewriteaof => &const { S::n("BGREWRITEAOF") },
            Command::Lastsave => &const { S::n("LASTSAVE") },
            Command::Ping(_) => &const { S::n("PING") },
            Command::Monitor => &const { S::n("MONITOR") },
            Command::CommandDocs(_) => &const { S::n("COMMAND") },
            Command::Info(_) => &const { S::n("INFO") },
            Command::Replicaof { .. } => &const { S::n("REPLICAOF") },
            Command::Failover { .. } => &const { S::n("FAILOVER") },
            Command::Psync { .. } => &const { S::n("PSYNC") },
            Command::Sync => &const { S::n("SYNC") },
            Command::Trimslots(_) => &const { S::n("TRIMSLOTS").f(WRITE) },
            Command::SyncSlots(_) => &const { S::n("CLUSTER") },
            Command::Hotkeys(_) => &const { S::n("HOTKEYS") },
            Command::Autotune(_) => &const { S::n("AUTOTUNE") },
            Command::TimeSeries { .. } => &const { S::n("TS") },
            Command::Cdc { .. } => &const { S::n("CDC") },
            Command::Lakehouse { .. } => &const { S::n("LH") },
            Command::Tenant { .. } => &const { S::n("TENANT") },
            Command::KafkaReplicate { .. } => &const { S::n("KAFKA.REPLICATE") },
            Command::Replconf(_) => &const { S::n("REPLCONF") },
            Command::Role => &const { S::n("ROLE") },
            Command::Tier(_) => &const { S::n("TIER") },
            Command::ConfigGet(_) => {
                &const {
                    S::n("CONFIG")
                        .acl("config|get")
                        .stat("config|get")
                        .f(REDACT)
                }
            }
            Command::ConfigSet(pairs) => match pairs.first() {
                Some((p, _)) if p.eq_ignore_ascii_case(b"resetstat") => {
                    &const {
                        S::n("CONFIG")
                            .acl("config|set")
                            .stat("config|resetstat")
                            .f(REDACT)
                    }
                }
                Some((p, _)) if p.eq_ignore_ascii_case(b"rewrite") => {
                    &const {
                        S::n("CONFIG")
                            .acl("config|set")
                            .stat("config|rewrite")
                            .f(REDACT)
                    }
                }
                _ => {
                    &const {
                        S::n("CONFIG")
                            .acl("config|set")
                            .stat("config|set")
                            .f(REDACT)
                    }
                }
            },
            Command::Shutdown { .. } => &const { S::n("SHUTDOWN") },
            Command::Quit => &const { S::n("QUIT") },
            Command::Subscribe(_) => &const { S::n("SUBSCRIBE") },
            Command::Unsubscribe(_) => &const { S::n("UNSUBSCRIBE") },
            Command::Psubscribe(_) => &const { S::n("PSUBSCRIBE") },
            Command::Punsubscribe(_) => &const { S::n("PUNSUBSCRIBE") },
            Command::Ssubscribe(_) => &const { S::n("SSUBSCRIBE") },
            Command::Sunsubscribe(_) => &const { S::n("SUNSUBSCRIBE") },
            Command::Publish { .. } => &const { S::n("PUBLISH") },
            Command::Spublish { .. } => &const { S::n("SPUBLISH") },
            Command::PubsubChannels(_) => &const { S::n("PUBSUB CHANNELS") },
            Command::PubsubShardchannels(_) => &const { S::n("PUBSUB SHARDCHANNELS") },
            Command::PubsubNumsub(_) => &const { S::n("PUBSUB NUMSUB") },
            Command::PubsubShardnumsub(_) => &const { S::n("PUBSUB SHARDNUMSUB") },
            Command::PubsubNumpat => &const { S::n("PUBSUB NUMPAT") },
            Command::PubsubHelp => &const { S::n("PUBSUB HELP") },
            Command::Keys(_) => &const { S::n("KEYS") },
            Command::Scan { .. } => &const { S::n("SCAN") },
            Command::Randomkey => &const { S::n("RANDOMKEY") },
            Command::Expiretime(_, false) => &const { S::n("EXPIRETIME").f(ONE_SHARD) },
            Command::Expiretime(_, true) => &const { S::n("PEXPIRETIME").f(ONE_SHARD) },
            Command::Multi => &const { S::n("MULTI") },
            Command::Exec => &const { S::n("EXEC") },
            Command::Discard => &const { S::n("DISCARD") },
            Command::Watch(_) => &const { S::n("WATCH") },
            Command::Unwatch => &const { S::n("UNWATCH") },
            Command::Setbit { .. } => &const { S::n("SETBIT").f(WRITE | ONE_SHARD) },
            Command::Getbit { .. } => &const { S::n("GETBIT").f(ONE_SHARD) },
            Command::Bitcount { .. } => &const { S::n("BITCOUNT").f(ONE_SHARD) },
            Command::Bitpos { .. } => &const { S::n("BITPOS").f(ONE_SHARD) },
            Command::Bitfield { readonly, .. } => {
                if *readonly {
                    &const { S::n("BITFIELD_RO").f(ONE_SHARD) }
                } else {
                    &const { S::n("BITFIELD").f(WRITE | ONE_SHARD) }
                }
            }
            Command::Bitop { .. } => &const { S::n("BITOP").f(WRITE | ONE_SHARD) },
            Command::Pfadd { .. } => &const { S::n("PFADD").f(WRITE | ONE_SHARD) },
            Command::Pfcount { .. } => &const { S::n("PFCOUNT") },
            Command::Pfmerge { .. } => &const { S::n("PFMERGE").f(WRITE | ONE_SHARD) },
            Command::PfdebugGetreg(_)
            | Command::PfdebugEncoding(_)
            | Command::PfdebugTodense(_) => &const { S::n("PFDEBUG").f(WRITE | ONE_SHARD) },
            Command::PfdebugSimd(_) => &const { S::n("PFDEBUG").f(WRITE) },

            Command::Pfselftest => &const { S::n("PFSELFTEST") },
            Command::Dump(_) => &const { S::n("DUMP").f(ONE_SHARD) },
            Command::Restore { asking: true, .. } => {
                &const { S::n("RESTORE-ASKING").f(WRITE | ONE_SHARD) }
            }
            Command::Restore { asking: false, .. } => {
                &const { S::n("RESTORE").f(WRITE | ONE_SHARD) }
            }
            Command::Xadd { .. } => &const { S::n("XADD").f(WRITE | ONE_SHARD) },
            Command::Xlen(_) => &const { S::n("XLEN").f(ONE_SHARD) },
            Command::Xrange { .. } => &const { S::n("XRANGE").f(ONE_SHARD) },
            Command::Xrevrange { .. } => &const { S::n("XREVRANGE").f(ONE_SHARD) },
            Command::Xread { .. } => &const { S::n("XREAD").f(ONE_SHARD) },
            Command::Xdel { .. } => &const { S::n("XDEL").f(WRITE | ONE_SHARD) },
            Command::Xtrim { .. } => &const { S::n("XTRIM").f(WRITE | ONE_SHARD) },
            Command::Xcfgset { .. } => &const { S::n("XCFGSET").f(WRITE | ONE_SHARD) },
            Command::Xsetid { .. } => &const { S::n("XSETID").f(WRITE | ONE_SHARD) },
            Command::Xdelex { .. } => &const { S::n("XDELEX").f(WRITE | ONE_SHARD) },
            Command::Xidmprecord { .. } => &const { S::n("XIDMPRECORD").f(WRITE | ONE_SHARD) },
            Command::XgroupCreate { .. } => {
                &const { S::n("XGROUP").stat("xgroup|create").f(WRITE | ONE_SHARD) }
            }
            Command::XgroupDestroy { .. } => {
                &const { S::n("XGROUP").stat("xgroup|destroy").f(WRITE | ONE_SHARD) }
            }
            Command::XgroupCreateConsumer { .. } => {
                &const {
                    S::n("XGROUP")
                        .stat("xgroup|createconsumer")
                        .f(WRITE | ONE_SHARD)
                }
            }
            Command::XgroupDelConsumer { .. } => {
                &const {
                    S::n("XGROUP")
                        .stat("xgroup|delconsumer")
                        .f(WRITE | ONE_SHARD)
                }
            }
            Command::XgroupSetId { .. } => {
                &const { S::n("XGROUP").stat("xgroup|setid").f(WRITE | ONE_SHARD) }
            }
            Command::XgroupHelp => &const { S::n("XGROUP").stat("xgroup|help").f(WRITE) },
            Command::Xreadgroup { .. } => &const { S::n("XREADGROUP").f(WRITE | ONE_SHARD) },
            Command::Xack { .. } => &const { S::n("XACK").f(WRITE | ONE_SHARD) },
            Command::Xpending { .. } => &const { S::n("XPENDING").f(ONE_SHARD) },
            Command::Eval { read_only, .. } => {
                if *read_only {
                    &const { S::n("EVAL_RO") }
                } else {
                    &const { S::n("EVAL") }
                }
            }
            Command::Evalsha { read_only, .. } => {
                if *read_only {
                    &const { S::n("EVALSHA_RO") }
                } else {
                    &const { S::n("EVALSHA") }
                }
            }
            Command::ScriptLoad(_) => &const { S::n("SCRIPT").acl("script|load") },
            Command::ScriptExists(_) => &const { S::n("SCRIPT").acl("script|exists") },
            Command::ScriptFlush => &const { S::n("SCRIPT").acl("script|flush") },
            Command::ScriptKill => &const { S::n("SCRIPT").acl("script|kill") },
            Command::Vadd { .. } => &const { S::n("VADD").f(WRITE | ONE_SHARD) },
            Command::Vquery { .. } => &const { S::n("VQUERY").f(ONE_SHARD) },
            Command::Vsim { .. } | Command::Vdist { .. } => &const { S::n("VSIM").f(ONE_SHARD) },
            Command::Vdel { .. } => &const { S::n("VREM").f(WRITE | ONE_SHARD) },
            Command::Vinfo(_) => &const { S::n("VINFO").f(ONE_SHARD) },
            Command::Vcard(_) => &const { S::n("VCARD").f(ONE_SHARD) },
            Command::Vdim(_) => &const { S::n("VDIM").f(ONE_SHARD) },
            Command::Vemb { .. } => &const { S::n("VEMB").f(ONE_SHARD) },
            Command::Vlinks { .. } => &const { S::n("VLINKS").f(ONE_SHARD) },
            Command::Vrandmember { .. } => &const { S::n("VRANDMEMBER").f(ONE_SHARD) },
            Command::Vsetattr { .. } => &const { S::n("VSETATTR").f(WRITE | ONE_SHARD) },
            Command::Vgetattr { .. } => &const { S::n("VGETATTR").f(ONE_SHARD) },
            Command::Vismember { .. } => &const { S::n("VISMEMBER").f(ONE_SHARD) },
            Command::SemanticSet { .. }
            | Command::SemanticDel { .. }
            | Command::SemanticFlush(_) => &const { S::n("SEMANTIC").f(WRITE | ONE_SHARD) },
            Command::SemanticGet { .. } | Command::SemanticInfo(_) => {
                &const { S::n("SEMANTIC").f(ONE_SHARD) }
            }

            Command::AgentMemAdd { .. }
            | Command::AgentMemContext { .. }
            | Command::AgentMemCompact { .. }
            | Command::AgentMemInfo(_)
            | Command::AgentMemClear(_)
            | Command::AgentCheckpointPut { .. }
            | Command::AgentCheckpointGet { .. }
            | Command::AgentCheckpointHistory { .. }
            | Command::AgentToolClaim { .. }
            | Command::AgentToolComplete { .. } => &const { S::n("AGENT").f(ONE_SHARD) },
            Command::LlmQuotaReserve { .. }
            | Command::LlmQuotaSettle { .. }
            | Command::LlmQuotaInfo(_) => &const { S::n("LLM").f(ONE_SHARD) },
            Command::McpTools | Command::McpCall { .. } | Command::McpRpc(_) => {
                &const { S::n("MCP") }
            }
            Command::CrdtSet { .. }
            | Command::CrdtDel(_)
            | Command::CrdtIncrby { .. }
            | Command::CrdtSadd { .. }
            | Command::CrdtSrem { .. } => &const { S::n("CRDT").f(WRITE | ONE_SHARD) },
            Command::CrdtGet(_) | Command::CrdtSmembers(_) => &const { S::n("CRDT").f(ONE_SHARD) },
            Command::CrdtDump => &const { S::n("CRDT") },
            Command::CrdtMerge(_) | Command::CrdtGc(_) => &const { S::n("CRDT").f(WRITE) },

            Command::FunctionLoad { .. } => {
                &const { S::n("FUNCTION").acl("function|load").f(WRITE) }
            }
            Command::FunctionList { .. } => &const { S::n("FUNCTION").acl("function|list") },
            Command::FunctionDelete(_) => {
                &const { S::n("FUNCTION").acl("function|delete").f(WRITE) }
            }
            Command::FunctionFlush => &const { S::n("FUNCTION").acl("function|flush").f(WRITE) },
            Command::FunctionStats => &const { S::n("FUNCTION").acl("function|stats") },
            Command::FunctionDump => &const { S::n("FUNCTION").acl("function|dump") },
            Command::FunctionRestore { .. } => {
                &const { S::n("FUNCTION").acl("function|restore").f(WRITE) }
            }
            Command::FunctionKill => &const { S::n("FUNCTION").acl("function|kill") },
            Command::Fcall { read_only, .. } => {
                if *read_only {
                    &const { S::n("FCALL_RO") }
                } else {
                    &const { S::n("FCALL") }
                }
            }
            Command::JsonSet { .. }
            | Command::JsonDel { .. }
            | Command::JsonNumIncrBy { .. }
            | Command::JsonNumMultBy { .. }
            | Command::JsonStrAppend { .. }
            | Command::JsonArrAppend { .. }
            | Command::JsonArrPop { .. }
            | Command::JsonToggle { .. }
            | Command::JsonClear { .. } => &const { S::n("JSON").f(WRITE | ONE_SHARD) },
            Command::JsonGet { .. }
            | Command::JsonType { .. }
            | Command::JsonStrLen { .. }
            | Command::JsonArrLen { .. }
            | Command::JsonObjKeys { .. }
            | Command::JsonObjLen { .. } => &const { S::n("JSON").f(ONE_SHARD) },
            Command::JsonMget { .. } => &const { S::n("JSON") },

            Command::Geoadd { .. } => &const { S::n("GEOADD").f(WRITE | ONE_SHARD) },
            Command::Geodist { .. } => &const { S::n("GEODIST").f(ONE_SHARD) },
            Command::Geopos { .. } => &const { S::n("GEOPOS").f(ONE_SHARD) },
            Command::Geohash { .. } => &const { S::n("GEOHASH").f(ONE_SHARD) },
            // The parser does not keep the _RO spelling; a store-less query is
            // what GEORADIUS_RO accepts, and is read-only either way.
            Command::Georadius {
                store: None,
                storedist: None,
                ..
            } => &const { S::n("GEORADIUS_RO").f(ONE_SHARD) },
            Command::Georadius { .. } => &const { S::n("GEORADIUS").f(WRITE | ONE_SHARD) },
            Command::Georadiusbymember {
                store: None,
                storedist: None,
                ..
            } => &const { S::n("GEORADIUSBYMEMBER_RO").f(ONE_SHARD) },
            Command::Georadiusbymember { .. } => {
                &const { S::n("GEORADIUSBYMEMBER").f(WRITE | ONE_SHARD) }
            }
            Command::Geosearch { .. } => &const { S::n("GEOSEARCH").f(ONE_SHARD) },
            Command::Geosearchstore { .. } => {
                &const { S::n("GEOSEARCHSTORE").f(WRITE | ONE_SHARD) }
            }
            Command::BfReserve { .. } | Command::BfAdd { .. } | Command::BfMadd { .. } => {
                &const { S::n("BF").f(WRITE | ONE_SHARD) }
            }
            Command::BfExists { .. } | Command::BfMexists { .. } | Command::BfInfo(_) => {
                &const { S::n("BF").f(ONE_SHARD) }
            }

            Command::CfReserve { .. }
            | Command::CfAdd { .. }
            | Command::CfAddnx { .. }
            | Command::CfDel { .. } => &const { S::n("CF").f(WRITE | ONE_SHARD) },
            Command::CfExists { .. } | Command::CfInfo(_) => &const { S::n("CF").f(ONE_SHARD) },

            Command::CmsInitbydim { .. }
            | Command::CmsInitbyprob { .. }
            | Command::CmsIncrby { .. } => &const { S::n("CMS").f(WRITE | ONE_SHARD) },
            Command::CmsQuery { .. } | Command::CmsInfo(_) => &const { S::n("CMS").f(ONE_SHARD) },

            Command::TopkReserve { .. } | Command::TopkAdd { .. } => {
                &const { S::n("TOPK").f(WRITE | ONE_SHARD) }
            }
            Command::TopkQuery { .. } | Command::TopkList(_) | Command::TopkInfo(_) => {
                &const { S::n("TOPK").f(ONE_SHARD) }
            }

            Command::ProbRestore { kind, .. } => match kind {
                crate::probabilistic::ProbKind::Bloom => &const { S::n("BF").f(WRITE | ONE_SHARD) },
                crate::probabilistic::ProbKind::Cuckoo => {
                    &const { S::n("CF").f(WRITE | ONE_SHARD) }
                }
                crate::probabilistic::ProbKind::Cms => &const { S::n("CMS").f(WRITE | ONE_SHARD) },
                crate::probabilistic::ProbKind::TopK => {
                    &const { S::n("TOPK").f(WRITE | ONE_SHARD) }
                }
            },
            Command::FtCreate { .. }
            | Command::FtDropIndex { .. }
            | Command::FtAdd { .. }
            | Command::FtAlter { .. } => &const { S::n("FT").f(WRITE) },
            Command::FtSearch { .. }
            | Command::FtAggregate { .. }
            | Command::FtInfo(_)
            | Command::FtExplain { .. }
            | Command::FtList
            | Command::FtProfile { .. } => &const { S::n("FT") },

            Command::XdpInfo
            | Command::XdpRuleAdd { .. }
            | Command::XdpRuleDel(_)
            | Command::XdpRuleList
            | Command::XdpStats
            | Command::XdpSocket(_)
            | Command::XdpInject { .. }
            | Command::XdpPacket(_) => &const { S::n("XDP") },
            Command::DflyCluster(_) => &const { S::n("DFLYCLUSTER") },
            Command::DflyMigrate(_) => &const { S::n("DFLYMIGRATE") },
            Command::DflyFlow { .. } => &const { S::n("DFLY FLOW") },
            Command::Stick(_) => &const { S::n("STICK") },
            Command::Unstick(_) => &const { S::n("UNSTICK") },
            Command::Sticky(_) => &const { S::n("STICKY").f(ONE_SHARD) },
            Command::Delex { .. } => &const { S::n("DELEX").f(WRITE | ONE_SHARD) },
            Command::MemcachedSet { .. } => &const { S::n("MEMCACHED_SET").f(ONE_SHARD) },
            Command::MemcachedAdd { .. } => &const { S::n("MEMCACHED_ADD").f(ONE_SHARD) },
            Command::MemcachedReplace { .. } => &const { S::n("MEMCACHED_REPLACE").f(ONE_SHARD) },
            Command::MemcachedGet { .. } => &const { S::n("MEMCACHED_GET") },
            Command::MemcachedDelete { .. } => &const { S::n("MEMCACHED_DELETE").f(ONE_SHARD) },
            Command::MemcachedIncr { .. } => &const { S::n("MEMCACHED_INCR").f(ONE_SHARD) },
            Command::MemcachedDecr { .. } => &const { S::n("MEMCACHED_DECR").f(ONE_SHARD) },
            Command::MemcachedStats => &const { S::n("MEMCACHED_STATS") },
            Command::MemcachedVersion => &const { S::n("MEMCACHED_VERSION") },
            Command::MemcachedQuit => &const { S::n("MEMCACHED_QUIT") },
            Command::Memory(sub) => match sub {
                M::Usage { .. } => &const { S::n("MEMORY").acl("memory|usage") },
                M::Stats => &const { S::n("MEMORY").acl("memory|stats") },
                M::Purge => &const { S::n("MEMORY").acl("memory|purge") },
                M::Doctor => &const { S::n("MEMORY").acl("memory|doctor") },
                M::Defrag => &const { S::n("MEMORY").acl("memory") },
                M::MallocStats => &const { S::n("MEMORY").acl("memory|malloc-stats") },
            },
            Command::Latency(_) => &const { S::n("LATENCY") },
            Command::Debug(_) => &const { S::n("DEBUG").f(REDACT) },
            Command::Readonly => &const { S::n("READONLY") },
            Command::Readwrite => &const { S::n("READWRITE") },
            Command::Wait { .. } => &const { S::n("WAIT") },
            Command::WaitAof { .. } => &const { S::n("WAITAOF") },
            Command::Object(
                ObjectSubcommand::Encoding(..)
                | ObjectSubcommand::Freq(..)
                | ObjectSubcommand::Idletime(..)
                | ObjectSubcommand::Refcount(..),
            ) => &const { S::n("OBJECT").f(ONE_SHARD) },
            Command::Object(_) => &const { S::n("OBJECT") },
            Command::Xinfo(sub) => match sub {
                XI::Stream(_) | XI::StreamFull { .. } => {
                    &const { S::n("XINFO").stat("xinfo|stream").f(ONE_SHARD) }
                }
                XI::Groups(_) => &const { S::n("XINFO").stat("xinfo|groups").f(ONE_SHARD) },
                XI::Consumers { .. } => {
                    &const { S::n("XINFO").stat("xinfo|consumers").f(ONE_SHARD) }
                }
                XI::Help => &const { S::n("XINFO").stat("xinfo|help") },
            },
            Command::Hexpire { .. } => &const { S::n("HEXPIRE").f(WRITE | ONE_SHARD) },
            Command::Httl { .. } => &const { S::n("HTTL").f(ONE_SHARD) },
            Command::Hpersist { .. } => &const { S::n("HPERSIST").f(WRITE | ONE_SHARD) },
            Command::Hgetex { .. } => &const { S::n("HGETEX").f(WRITE | ONE_SHARD) },
            Command::Hsetex { .. } => &const { S::n("HSETEX").f(WRITE | ONE_SHARD) },
            Command::Xclaim { .. } => &const { S::n("XCLAIM").f(WRITE | ONE_SHARD) },
            Command::Xautoclaim { .. } => &const { S::n("XAUTOCLAIM").f(WRITE | ONE_SHARD) },
            Command::Xackdel { .. } => &const { S::n("XACKDEL").f(WRITE | ONE_SHARD) },
            Command::Xnack { .. } => &const { S::n("XNACK").f(WRITE | ONE_SHARD) },
            Command::CommandCount
            | Command::CommandList
            | Command::CommandListFiltered { .. }
            | Command::CommandGetkeys(_)
            | Command::CommandGetkeysAndFlags(_)
            | Command::CommandInfo(_) => &const { S::n("COMMAND") },
            Command::Unknown(s) => match s.as_str() {
                "SCRIPT HELP" => &const { S::n("UNKNOWN").acl("script|help") },
                "CONFIG HELP" => &const { S::n("UNKNOWN").acl("config|help") },
                "CLIENT HELP" => &const { S::n("UNKNOWN").acl("client|help") },
                "CLUSTER HELP" => &const { S::n("UNKNOWN").acl("cluster|help") },
                "COMMAND HELP" => &const { S::n("UNKNOWN").acl("command|help") },
                "FUNCTION HELP" => &const { S::n("UNKNOWN").acl("function|help") },
                "LATENCY HELP" => &const { S::n("UNKNOWN").acl("latency|help") },
                "MEMORY HELP" => &const { S::n("UNKNOWN").acl("memory|help") },
                "MODULE HELP" => &const { S::n("UNKNOWN").acl("module|help") },
                "OBJECT HELP" => &const { S::n("UNKNOWN").acl("object|help") },
                "PUBSUB HELP" => &const { S::n("UNKNOWN").acl("pubsub|help") },
                "SLOWLOG HELP" => &const { S::n("UNKNOWN").acl("slowlog|help") },
                "XGROUP HELP" => &const { S::n("UNKNOWN").acl("xgroup|help") },
                "XINFO HELP" => &const { S::n("UNKNOWN").acl("xinfo|help") },
                _ => &const { S::n("UNKNOWN").acl("UNKNOWN") },
            },
        }
    }
}
