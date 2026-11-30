//! Facts about each command kept in one place: one exhaustive match over
//! `Command` (no wildcard), so a new variant doesn't compile until it says
//! what it is called.

use super::{
    AclSubcommand as A, ClientSubcommand, ClusterSubcommand as C, Command, MemorySubcommand as M,
    XinfoSubcommand as XI,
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
}

type S = CmdSpec;

impl CmdSpec {
    #[inline]
    const fn n(name: &'static str) -> Self {
        CmdSpec {
            name,
            acl: name,
            stat: name,
        }
    }

    #[inline]
    const fn acl(self, acl: &'static str) -> Self {
        CmdSpec { acl, ..self }
    }

    #[inline]
    const fn stat(self, stat: &'static str) -> Self {
        CmdSpec { stat, ..self }
    }
}

impl Command {
    #[inline]
    pub fn spec(&self) -> CmdSpec {
        match self {
            Command::Auth { .. } => S::n("AUTH"),
            Command::Acl(sub) => S::n("ACL").acl(match sub {
                A::List => "acl|list",
                A::Users => "acl|users",
                A::GetUser(_) => "acl|getuser",
                A::SetUser { .. } => "acl|setuser",
                A::DelUser(_) => "acl|deluser",
                A::WhoAmI => "acl|whoami",
                A::Cat(_) => "acl|cat",
                A::GenPass(_) => "acl|genpass",
                A::DryRun { .. } => "acl|dryrun",
                A::Log(_) | A::LogReset => "acl|log",
                A::Save => "acl|save",
                A::Load => "acl|load",
                A::Help => "acl|help",
            }),
            Command::Blpop { .. } => S::n("BLPOP"),
            Command::Brpop { .. } => S::n("BRPOP"),
            Command::Lmpop { .. } => S::n("LMPOP"),
            Command::Blmpop { .. } => S::n("BLMPOP"),
            Command::Sinter(_) => S::n("SINTER"),
            Command::Sunion(_) => S::n("SUNION"),
            Command::Sdiff(_) => S::n("SDIFF"),
            Command::Sinterstore { .. } => S::n("SINTERSTORE"),
            Command::Sunionstore { .. } => S::n("SUNIONSTORE"),
            Command::Sdiffstore { .. } => S::n("SDIFFSTORE"),
            Command::Sintercard { .. } => S::n("SINTERCARD"),
            Command::Sunioncard { .. } => S::n("SUNIONCARD"),
            Command::Sdiffcard { .. } => S::n("SDIFFCARD"),
            Command::Zunionstore { .. } => S::n("ZUNIONSTORE"),
            Command::Zinterstore { .. } => S::n("ZINTERSTORE"),
            Command::Zdiffstore { .. } => S::n("ZDIFFSTORE"),
            Command::Zdiff { .. } => S::n("ZDIFF"),
            Command::Zinter { .. } => S::n("ZINTER"),
            Command::Zunion { .. } => S::n("ZUNION"),
            Command::Zintercard { .. } => S::n("ZINTERCARD"),
            Command::Get(_) => S::n("GET"),
            Command::Getex { .. } => S::n("GETEX"),
            Command::Set { .. } => S::n("SET"),
            Command::Mget(_) => S::n("MGET"),
            Command::Mset(_) => S::n("MSET"),
            Command::Msetex { .. } => S::n("MSETEX"),
            Command::Lcs { .. } => S::n("LCS"),
            Command::Digest(_) => S::n("DIGEST"),
            Command::Del(_) => S::n("DEL"),
            Command::Unlink(_) => S::n("UNLINK"),
            Command::Exists(_) => S::n("EXISTS"),
            Command::IncrBy(_, _, name) => S::n(name.as_str()),
            Command::Expire { .. } => S::n("EXPIRE"),
            Command::Persist(_) => S::n("PERSIST"),
            Command::Ttl(_, _) => S::n("TTL"),
            Command::Cluster(sub) => S::n("CLUSTER").acl(match sub {
                C::KeySlot(_) => "cluster|keyslot",
                C::CountKeysInSlot(_) => "cluster|countkeysinslot",
                C::GetKeysInSlot(..) => "cluster|getkeysinslot",
                C::Slots => "cluster|slots",
                C::Shards => "cluster|shards",
                C::Links => "cluster|links",
                C::Nodes => "cluster|nodes",
                C::Info => "cluster|info",
                C::MyId => "cluster|myid",
                C::Migration(_) => "cluster|migration",
                _ => "cluster",
            }),
            Command::Client(sub) => match sub {
                ClientSubcommand::List(..) => S::n("client|list"),
                ClientSubcommand::Info => S::n("client|info"),
                ClientSubcommand::SetName(_) => S::n("client|setname"),
                ClientSubcommand::GetName => S::n("client|getname"),
                ClientSubcommand::Id => S::n("client|id"),
                ClientSubcommand::Tracking { .. } => S::n("client|tracking"),
                ClientSubcommand::Caching(_) => S::n("client|caching"),
                ClientSubcommand::GetRedir => S::n("client|getredir"),
                ClientSubcommand::TrackingInfo => S::n("client|trackinginfo"),
                ClientSubcommand::Kill(_) => S::n("client|kill"),
                ClientSubcommand::Unblock { .. } => S::n("client|unblock"),
                ClientSubcommand::Pause(_, _) => S::n("client|pause"),
                ClientSubcommand::Unpause => S::n("client|unpause"),
                ClientSubcommand::NoTouch(_) => S::n("client|no-touch"),
                ClientSubcommand::NoEvict(_) => S::n("client|no-evict"),
                ClientSubcommand::SetInfo { .. } => S::n("client|setinfo"),
                ClientSubcommand::Reply(_) => S::n("client|reply"),
            },
            Command::Asking => S::n("ASKING"),
            Command::Migrate { .. } => S::n("MIGRATE"),
            Command::Hset { .. } => S::n("HSET"),
            Command::Hsetnx { .. } => S::n("HSETNX"),
            Command::Himport(_) | Command::HimportSet { .. } => S::n("HIMPORT"),
            Command::Hmset { .. } => S::n("HMSET"),
            Command::Hget { .. } => S::n("HGET"),
            Command::Hmget { .. } => S::n("HMGET"),
            Command::Hdel { .. } => S::n("HDEL"),
            Command::Hexists { .. } => S::n("HEXISTS"),
            Command::Hlen(_) => S::n("HLEN"),
            Command::Hgetall(_) => S::n("HGETALL"),
            Command::Hkeys(_) => S::n("HKEYS"),
            Command::Hvals(_) => S::n("HVALS"),
            Command::Hstrlen { .. } => S::n("HSTRLEN"),
            Command::Hgetdel { .. } => S::n("HGETDEL"),
            Command::Hincrby { .. } => S::n("HINCRBY"),
            Command::Hincrbyfloat { .. } => S::n("HINCRBYFLOAT"),
            Command::Hrandfield { .. } => S::n("HRANDFIELD"),
            Command::Hscan { .. } => S::n("HSCAN"),
            Command::Lpush { .. } => S::n("LPUSH"),
            Command::Rpush { .. } => S::n("RPUSH"),
            Command::Lpushx { .. } => S::n("LPUSHX"),
            Command::Rpushx { .. } => S::n("RPUSHX"),
            Command::Lpop { .. } => S::n("LPOP"),
            Command::Rpop { .. } => S::n("RPOP"),
            Command::Lrange { .. } => S::n("LRANGE"),
            Command::Llen(_) => S::n("LLEN"),
            Command::Lindex { .. } => S::n("LINDEX"),
            Command::Ltrim { .. } => S::n("LTRIM"),
            Command::Lset { .. } => S::n("LSET"),
            Command::Lrem { .. } => S::n("LREM"),
            Command::Lpos { .. } => S::n("LPOS"),
            Command::Linsert { .. } => S::n("LINSERT"),
            Command::Sort { readonly, .. } => {
                if *readonly {
                    S::n("SORT_RO")
                } else {
                    S::n("SORT")
                }
            }
            Command::Lmove { is_rpoplpush, .. } => {
                if *is_rpoplpush {
                    S::n("RPOPLPUSH")
                } else {
                    S::n("LMOVE")
                }
            }
            Command::Blmove { is_rpoplpush, .. } => {
                if *is_rpoplpush {
                    S::n("BRPOPLPUSH")
                } else {
                    S::n("BLMOVE")
                }
            }
            Command::Lmovem { .. } => S::n("LMOVEM"),
            Command::Blmovem { .. } => S::n("BLMOVEM"),
            Command::Sadd { .. } => S::n("SADD"),
            Command::Srem { .. } => S::n("SREM"),
            Command::Smembers(_) => S::n("SMEMBERS"),
            Command::Sismember { .. } => S::n("SISMEMBER"),
            Command::Smismember { .. } => S::n("SMISMEMBER"),
            Command::Scard(_) => S::n("SCARD"),
            Command::Spop { .. } => S::n("SPOP"),
            Command::Srandmember { .. } => S::n("SRANDMEMBER"),
            Command::Smove { .. } => S::n("SMOVE"),
            Command::Sscan { .. } => S::n("SSCAN"),
            Command::Zadd { .. } => S::n("ZADD"),
            Command::Zrem { .. } => S::n("ZREM"),
            Command::Zscore { .. } => S::n("ZSCORE"),
            Command::Zmscore { .. } => S::n("ZMSCORE"),
            Command::Zcard(_) => S::n("ZCARD"),
            Command::Zrank { .. } => S::n("ZRANK"),
            Command::Zrevrank { .. } => S::n("ZREVRANK"),
            Command::Zcount { .. } => S::n("ZCOUNT"),
            Command::Zlexcount { .. } => S::n("ZLEXCOUNT"),
            Command::Zincrby { .. } => S::n("ZINCRBY"),
            Command::Zrange { .. } => S::n("ZRANGE"),
            Command::Zrangestore { .. } => S::n("ZRANGESTORE"),
            Command::Zpopmin { .. } => S::n("ZPOPMIN"),
            Command::Zpopmax { .. } => S::n("ZPOPMAX"),
            Command::Bzpopmin { .. } => S::n("BZPOPMIN"),
            Command::Bzpopmax { .. } => S::n("BZPOPMAX"),
            Command::Zmpop { .. } => S::n("ZMPOP"),
            Command::Bzmpop { .. } => S::n("BZMPOP"),
            Command::Zrandmember { .. } => S::n("ZRANDMEMBER"),
            Command::Zremrangebyrank { .. } => S::n("ZREMRANGEBYRANK"),
            Command::Zremrangebyscore { .. } => S::n("ZREMRANGEBYSCORE"),
            Command::Zremrangebylex { .. } => S::n("ZREMRANGEBYLEX"),
            Command::Zscan { .. } => S::n("ZSCAN"),
            Command::Incrbyfloat { .. } => S::n("INCRBYFLOAT"),
            Command::Increx { .. } => S::n("INCREX"),
            Command::Setrange { .. } => S::n("SETRANGE"),
            Command::Getrange { .. } => S::n("GETRANGE"),
            Command::Hello { .. } => S::n("HELLO"),
            Command::Reset => S::n("RESET"),
            Command::Time => S::n("TIME"),
            Command::Echo(_) => S::n("ECHO"),
            Command::Type(_) => S::n("TYPE"),
            Command::Dbsize => S::n("DBSIZE"),
            Command::KeyspaceStats => S::n("KEYSPACESTATS"),
            Command::Select(_) => S::n("SELECT"),
            Command::Slowlog(_) => S::n("SLOWLOG"),
            Command::Commandlog(args) => S::n("COMMANDLOG").acl(
                match args.first().map(|a| a.to_ascii_lowercase()).as_deref() {
                    Some(b"get") => "commandlog|get",
                    Some(b"len") => "commandlog|len",
                    Some(b"reset") => "commandlog|reset",
                    Some(b"help") => "commandlog|help",
                    _ => "commandlog",
                },
            ),
            Command::Lolwut(_) => S::n("LOLWUT").acl("lolwut"),
            Command::Sentinel(_) => S::n("SENTINEL").acl("sentinel"),
            Command::Flushdb => S::n("FLUSHDB"),
            Command::Flushall => S::n("FLUSHALL"),
            Command::Swapdb { .. } => S::n("SWAPDB"),
            Command::Touch(_) => S::n("TOUCH"),
            Command::Rename { nx: false, .. } => S::n("RENAME"),
            Command::Rename { nx: true, .. } => S::n("RENAMENX"),
            Command::Copy { .. } => S::n("COPY"),
            Command::Move { .. } => S::n("MOVE"),
            Command::Setnx { .. } => S::n("SETNX"),
            Command::Getset { .. } => S::n("GETSET"),
            Command::Getdel(_) => S::n("GETDEL"),
            Command::Append { .. } => S::n("APPEND"),
            Command::Strlen(_) => S::n("STRLEN"),
            Command::Msetnx(_) => S::n("MSETNX"),
            Command::Save => S::n("SAVE"),
            Command::Bgsave { .. } => S::n("BGSAVE"),
            Command::Bgrewriteaof => S::n("BGREWRITEAOF"),
            Command::Lastsave => S::n("LASTSAVE"),
            Command::Ping(_) => S::n("PING"),
            Command::Monitor => S::n("MONITOR"),
            Command::CommandDocs(_) => S::n("COMMAND"),
            Command::Info(_) => S::n("INFO"),
            Command::Replicaof { .. } => S::n("REPLICAOF"),
            Command::Failover { .. } => S::n("FAILOVER"),
            Command::Psync { .. } => S::n("PSYNC"),
            Command::Sync => S::n("SYNC"),
            Command::Trimslots(_) => S::n("TRIMSLOTS"),
            Command::SyncSlots(_) => S::n("CLUSTER"),
            Command::Hotkeys(_) => S::n("HOTKEYS"),
            Command::Replconf(_) => S::n("REPLCONF"),
            Command::Role => S::n("ROLE"),
            Command::Tier(_) => S::n("TIER"),
            Command::ConfigGet(_) => S::n("CONFIG").acl("config|get").stat("config|get"),
            Command::ConfigSet(pairs) => {
                S::n("CONFIG").acl("config|set").stat(match pairs.first() {
                    Some((p, _)) if p.eq_ignore_ascii_case(b"resetstat") => "config|resetstat",
                    Some((p, _)) if p.eq_ignore_ascii_case(b"rewrite") => "config|rewrite",
                    _ => "config|set",
                })
            }
            Command::Shutdown { .. } => S::n("SHUTDOWN"),
            Command::Quit => S::n("QUIT"),
            Command::Subscribe(_) => S::n("SUBSCRIBE"),
            Command::Unsubscribe(_) => S::n("UNSUBSCRIBE"),
            Command::Psubscribe(_) => S::n("PSUBSCRIBE"),
            Command::Punsubscribe(_) => S::n("PUNSUBSCRIBE"),
            Command::Ssubscribe(_) => S::n("SSUBSCRIBE"),
            Command::Sunsubscribe(_) => S::n("SUNSUBSCRIBE"),
            Command::Publish { .. } => S::n("PUBLISH"),
            Command::Spublish { .. } => S::n("SPUBLISH"),
            Command::PubsubChannels(_) => S::n("PUBSUB CHANNELS"),
            Command::PubsubShardchannels(_) => S::n("PUBSUB SHARDCHANNELS"),
            Command::PubsubNumsub(_) => S::n("PUBSUB NUMSUB"),
            Command::PubsubShardnumsub(_) => S::n("PUBSUB SHARDNUMSUB"),
            Command::PubsubNumpat => S::n("PUBSUB NUMPAT"),
            Command::PubsubHelp => S::n("PUBSUB HELP"),
            Command::Keys(_) => S::n("KEYS"),
            Command::Scan { .. } => S::n("SCAN"),
            Command::Randomkey => S::n("RANDOMKEY"),
            Command::Expiretime(_, false) => S::n("EXPIRETIME"),
            Command::Expiretime(_, true) => S::n("PEXPIRETIME"),
            Command::Multi => S::n("MULTI"),
            Command::Exec => S::n("EXEC"),
            Command::Discard => S::n("DISCARD"),
            Command::Watch(_) => S::n("WATCH"),
            Command::Unwatch => S::n("UNWATCH"),
            Command::Setbit { .. } => S::n("SETBIT"),
            Command::Getbit { .. } => S::n("GETBIT"),
            Command::Bitcount { .. } => S::n("BITCOUNT"),
            Command::Bitpos { .. } => S::n("BITPOS"),
            Command::Bitfield { readonly, .. } => {
                if *readonly {
                    S::n("BITFIELD_RO")
                } else {
                    S::n("BITFIELD")
                }
            }
            Command::Bitop { .. } => S::n("BITOP"),
            Command::Pfadd { .. } => S::n("PFADD"),
            Command::Pfcount { .. } => S::n("PFCOUNT"),
            Command::Pfmerge { .. } => S::n("PFMERGE"),
            Command::PfdebugGetreg(_)
            | Command::PfdebugEncoding(_)
            | Command::PfdebugTodense(_)
            | Command::PfdebugSimd(_) => S::n("PFDEBUG"),
            Command::Pfselftest => S::n("PFSELFTEST"),
            Command::Dump(_) => S::n("DUMP"),
            Command::Restore { asking: true, .. } => S::n("RESTORE-ASKING"),
            Command::Restore { asking: false, .. } => S::n("RESTORE"),
            Command::Xadd { .. } => S::n("XADD"),
            Command::Xlen(_) => S::n("XLEN"),
            Command::Xrange { .. } => S::n("XRANGE"),
            Command::Xrevrange { .. } => S::n("XREVRANGE"),
            Command::Xread { .. } => S::n("XREAD"),
            Command::Xdel { .. } => S::n("XDEL"),
            Command::Xtrim { .. } => S::n("XTRIM"),
            Command::Xcfgset { .. } => S::n("XCFGSET"),
            Command::Xsetid { .. } => S::n("XSETID"),
            Command::Xdelex { .. } => S::n("XDELEX"),
            Command::Xidmprecord { .. } => S::n("XIDMPRECORD"),
            Command::XgroupCreate { .. } => S::n("XGROUP").stat("xgroup|create"),
            Command::XgroupDestroy { .. } => S::n("XGROUP").stat("xgroup|destroy"),
            Command::XgroupCreateConsumer { .. } => S::n("XGROUP").stat("xgroup|createconsumer"),
            Command::XgroupDelConsumer { .. } => S::n("XGROUP").stat("xgroup|delconsumer"),
            Command::XgroupSetId { .. } => S::n("XGROUP").stat("xgroup|setid"),
            Command::XgroupHelp => S::n("XGROUP").stat("xgroup|help"),
            Command::Xreadgroup { .. } => S::n("XREADGROUP"),
            Command::Xack { .. } => S::n("XACK"),
            Command::Xpending { .. } => S::n("XPENDING"),
            Command::Eval { read_only, .. } => {
                if *read_only {
                    S::n("EVAL_RO")
                } else {
                    S::n("EVAL")
                }
            }
            Command::Evalsha { read_only, .. } => {
                if *read_only {
                    S::n("EVALSHA_RO")
                } else {
                    S::n("EVALSHA")
                }
            }
            Command::ScriptLoad(_) => S::n("SCRIPT").acl("script|load"),
            Command::ScriptExists(_) => S::n("SCRIPT").acl("script|exists"),
            Command::ScriptFlush => S::n("SCRIPT").acl("script|flush"),
            Command::ScriptKill => S::n("SCRIPT").acl("script|kill"),
            Command::Vadd { .. } => S::n("VADD"),
            Command::Vquery { .. } => S::n("VQUERY"),
            Command::Vsim { .. } | Command::Vdist { .. } => S::n("VSIM"),
            Command::Vdel { .. } => S::n("VREM"),
            Command::Vinfo(_) => S::n("VINFO"),
            Command::Vcard(_) => S::n("VCARD"),
            Command::Vdim(_) => S::n("VDIM"),
            Command::Vemb { .. } => S::n("VEMB"),
            Command::Vlinks { .. } => S::n("VLINKS"),
            Command::Vrandmember { .. } => S::n("VRANDMEMBER"),
            Command::Vsetattr { .. } => S::n("VSETATTR"),
            Command::Vgetattr { .. } => S::n("VGETATTR"),
            Command::Vismember { .. } => S::n("VISMEMBER"),
            Command::SemanticSet { .. }
            | Command::SemanticGet { .. }
            | Command::SemanticDel { .. }
            | Command::SemanticFlush(_)
            | Command::SemanticInfo(_) => S::n("SEMANTIC"),
            Command::AgentMemAdd { .. }
            | Command::AgentMemContext { .. }
            | Command::AgentMemCompact { .. }
            | Command::AgentMemInfo(_)
            | Command::AgentMemClear(_)
            | Command::AgentCheckpointPut { .. }
            | Command::AgentCheckpointGet { .. }
            | Command::AgentCheckpointHistory { .. }
            | Command::AgentToolClaim { .. }
            | Command::AgentToolComplete { .. } => S::n("AGENT"),
            Command::LlmQuotaReserve { .. }
            | Command::LlmQuotaSettle { .. }
            | Command::LlmQuotaInfo(_) => S::n("LLM"),
            Command::McpTools | Command::McpCall { .. } | Command::McpRpc(_) => S::n("MCP"),
            Command::CrdtSet { .. }
            | Command::CrdtGet(_)
            | Command::CrdtDel(_)
            | Command::CrdtIncrby { .. }
            | Command::CrdtSadd { .. }
            | Command::CrdtSmembers(_)
            | Command::CrdtSrem { .. }
            | Command::CrdtDump
            | Command::CrdtMerge(_)
            | Command::CrdtGc(_) => S::n("CRDT"),
            Command::FunctionLoad { .. } => S::n("FUNCTION").acl("function|load"),
            Command::FunctionList { .. } => S::n("FUNCTION").acl("function|list"),
            Command::FunctionDelete(_) => S::n("FUNCTION").acl("function|delete"),
            Command::FunctionFlush => S::n("FUNCTION").acl("function|flush"),
            Command::FunctionStats => S::n("FUNCTION").acl("function|stats"),
            Command::FunctionDump => S::n("FUNCTION").acl("function|dump"),
            Command::FunctionRestore { .. } => S::n("FUNCTION").acl("function|restore"),
            Command::FunctionKill => S::n("FUNCTION").acl("function|kill"),
            Command::Fcall { read_only, .. } => {
                if *read_only {
                    S::n("FCALL_RO")
                } else {
                    S::n("FCALL")
                }
            }
            Command::JsonSet { .. }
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
            | Command::JsonMget { .. } => S::n("JSON"),
            Command::Geoadd { .. } => S::n("GEOADD"),
            Command::Geodist { .. } => S::n("GEODIST"),
            Command::Geopos { .. } => S::n("GEOPOS"),
            Command::Geohash { .. } => S::n("GEOHASH"),
            // The parser does not keep the _RO spelling; a store-less query is
            // what GEORADIUS_RO accepts, and is read-only either way.
            Command::Georadius {
                store: None,
                storedist: None,
                ..
            } => S::n("GEORADIUS_RO"),
            Command::Georadius { .. } => S::n("GEORADIUS"),
            Command::Georadiusbymember {
                store: None,
                storedist: None,
                ..
            } => S::n("GEORADIUSBYMEMBER_RO"),
            Command::Georadiusbymember { .. } => S::n("GEORADIUSBYMEMBER"),
            Command::Geosearch { .. } => S::n("GEOSEARCH"),
            Command::Geosearchstore { .. } => S::n("GEOSEARCHSTORE"),
            Command::BfReserve { .. }
            | Command::BfAdd { .. }
            | Command::BfMadd { .. }
            | Command::BfExists { .. }
            | Command::BfMexists { .. }
            | Command::BfInfo(_) => S::n("BF"),
            Command::CfReserve { .. }
            | Command::CfAdd { .. }
            | Command::CfAddnx { .. }
            | Command::CfExists { .. }
            | Command::CfDel { .. }
            | Command::CfInfo(_) => S::n("CF"),
            Command::CmsInitbydim { .. }
            | Command::CmsInitbyprob { .. }
            | Command::CmsIncrby { .. }
            | Command::CmsQuery { .. }
            | Command::CmsInfo(_) => S::n("CMS"),
            Command::TopkReserve { .. }
            | Command::TopkAdd { .. }
            | Command::TopkQuery { .. }
            | Command::TopkList(_)
            | Command::TopkInfo(_) => S::n("TOPK"),
            Command::ProbRestore { kind, .. } => match kind {
                crate::probabilistic::ProbKind::Bloom => S::n("BF"),
                crate::probabilistic::ProbKind::Cuckoo => S::n("CF"),
                crate::probabilistic::ProbKind::Cms => S::n("CMS"),
                crate::probabilistic::ProbKind::TopK => S::n("TOPK"),
            },
            Command::FtCreate { .. }
            | Command::FtSearch { .. }
            | Command::FtAggregate { .. }
            | Command::FtInfo(_)
            | Command::FtDropIndex { .. }
            | Command::FtExplain { .. }
            | Command::FtAdd { .. }
            | Command::FtList
            | Command::FtAlter { .. }
            | Command::FtProfile { .. } => S::n("FT"),
            Command::XdpInfo
            | Command::XdpRuleAdd { .. }
            | Command::XdpRuleDel(_)
            | Command::XdpRuleList
            | Command::XdpStats
            | Command::XdpSocket(_)
            | Command::XdpInject { .. }
            | Command::XdpPacket(_) => S::n("XDP"),
            Command::DflyCluster(_) => S::n("DFLYCLUSTER"),
            Command::DflyMigrate(_) => S::n("DFLYMIGRATE"),
            Command::DflyFlow { .. } => S::n("DFLY FLOW"),
            Command::Stick(_) => S::n("STICK"),
            Command::Unstick(_) => S::n("UNSTICK"),
            Command::Sticky(_) => S::n("STICKY"),
            Command::Delex { .. } => S::n("DELEX"),
            Command::MemcachedSet { .. } => S::n("MEMCACHED_SET"),
            Command::MemcachedAdd { .. } => S::n("MEMCACHED_ADD"),
            Command::MemcachedReplace { .. } => S::n("MEMCACHED_REPLACE"),
            Command::MemcachedGet { .. } => S::n("MEMCACHED_GET"),
            Command::MemcachedDelete { .. } => S::n("MEMCACHED_DELETE"),
            Command::MemcachedIncr { .. } => S::n("MEMCACHED_INCR"),
            Command::MemcachedDecr { .. } => S::n("MEMCACHED_DECR"),
            Command::MemcachedStats => S::n("MEMCACHED_STATS"),
            Command::MemcachedVersion => S::n("MEMCACHED_VERSION"),
            Command::MemcachedQuit => S::n("MEMCACHED_QUIT"),
            Command::Memory(sub) => S::n("MEMORY").acl(match sub {
                M::Usage { .. } => "memory|usage",
                M::Stats => "memory|stats",
                M::Purge => "memory|purge",
                M::Doctor => "memory|doctor",
                M::Defrag => "memory",
                M::MallocStats => "memory|malloc-stats",
            }),
            Command::Latency(_) => S::n("LATENCY"),
            Command::Debug(_) => S::n("DEBUG"),
            Command::Readonly => S::n("READONLY"),
            Command::Readwrite => S::n("READWRITE"),
            Command::Wait { .. } => S::n("WAIT"),
            Command::WaitAof { .. } => S::n("WAITAOF"),
            Command::Object(_) => S::n("OBJECT"),
            Command::Xinfo(sub) => S::n("XINFO").stat(match sub {
                XI::Stream(_) | XI::StreamFull { .. } => "xinfo|stream",
                XI::Groups(_) => "xinfo|groups",
                XI::Consumers { .. } => "xinfo|consumers",
                XI::Help => "xinfo|help",
            }),
            Command::Hexpire { .. } => S::n("HEXPIRE"),
            Command::Httl { .. } => S::n("HTTL"),
            Command::Hpersist { .. } => S::n("HPERSIST"),
            Command::Hgetex { .. } => S::n("HGETEX"),
            Command::Hsetex { .. } => S::n("HSETEX"),
            Command::Xclaim { .. } => S::n("XCLAIM"),
            Command::Xautoclaim { .. } => S::n("XAUTOCLAIM"),
            Command::Xackdel { .. } => S::n("XACKDEL"),
            Command::Xnack { .. } => S::n("XNACK"),
            Command::CommandCount
            | Command::CommandList
            | Command::CommandListFiltered { .. }
            | Command::CommandGetkeys(_)
            | Command::CommandGetkeysAndFlags(_)
            | Command::CommandInfo(_) => S::n("COMMAND"),
            Command::Unknown(s) => S::n("UNKNOWN").acl(match s.as_str() {
                "SCRIPT HELP" => "script|help",
                "CONFIG HELP" => "config|help",
                "CLIENT HELP" => "client|help",
                "CLUSTER HELP" => "cluster|help",
                "COMMAND HELP" => "command|help",
                "FUNCTION HELP" => "function|help",
                "LATENCY HELP" => "latency|help",
                "MEMORY HELP" => "memory|help",
                "MODULE HELP" => "module|help",
                "OBJECT HELP" => "object|help",
                "PUBSUB HELP" => "pubsub|help",
                "SLOWLOG HELP" => "slowlog|help",
                "XGROUP HELP" => "xgroup|help",
                "XINFO HELP" => "xinfo|help",
                _ => "UNKNOWN",
            }),
        }
    }
}
