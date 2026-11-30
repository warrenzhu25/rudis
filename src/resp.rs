use crate::errors;
use bytes::{Buf, Bytes, BytesMut};
use smallvec::{SmallVec, smallvec};
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Time left until the absolute Unix time `ts_ms` (milliseconds), measured
/// against the current time at full precision. Subtracting a whole-ms (or
/// whole-second) "now" instead would put the deadline up to 1 ms (1 s) late,
/// and `PEXPIRETIME` would then not return the `PXAT`/`PEXPIREAT` value.
pub(crate) fn until_unix_ms(ts_ms: i128) -> Duration {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i128;
    let left = ts_ms.saturating_mul(1_000_000) - now;
    Duration::from_nanos(left.clamp(0, u64::MAX as i128) as u64)
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum SetSlotSubcommand {
    Migrating(String),
    Importing(String),
    Stable,
    Node(String),
}

#[derive(Debug, PartialEq, Clone)]
pub enum ClusterSubcommand {
    /// CLUSTER REPLICAS / SLAVES <node-id>
    Replicas(String),
    /// CLUSTER COUNT-FAILURE-REPORTS <node-id>
    CountFailureReports(String),
    KeySlot(Bytes),
    /// CLUSTER SLOT-STATS SLOTSRANGE ... | ORDERBY ...
    SlotStats(crate::slot_stats::Query),
    /// CLUSTER MIGRATION IMPORT|CANCEL|STATUS ... (atomic slot migration)
    Migration(crate::asm::MigrationCmd),
    CountKeysInSlot(u16),
    GetKeysInSlot(u16, usize),
    SetSlot(u16, SetSlotSubcommand),
    Slots,
    Shards,
    Links,
    AddSlots(Vec<u16>),
    DelSlots(Vec<u16>),
    AddSlotsRange(Vec<(u16, u16)>),
    DelSlotsRange(Vec<(u16, u16)>),
    Nodes,
    Info,
    Meet {
        ip: String,
        port: u16,
    },
    MyId,
    MigrateSlot {
        slot: u16,
        host: String,
        port: u16,
    },
    Rebalance {
        host: Option<String>,
        port: Option<u16>,
        slots: Option<usize>,
        weights: Vec<(String, f64)>,
        simulate: bool,
        threshold: f64,
        pipeline: usize,
    },
    Check,
    Reshard {
        target_node_id: String,
        source_node_id: String,
        slots: usize,
    },
    Failover {
        force: bool,
    },
    Reset {
        hard: bool,
    },
    Forget(String),
    Replicate(String),
    SaveConfig,
    BumpEpoch,
    SetConfigEpoch(u64),
    FlushSlots,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum DflyClusterSubcommand {
    MyId,
    Config(String),
    GetSlotInfo(Vec<u16>),
    FlushSlots(Vec<(u16, u16)>),
    SlotMigrationStatus,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum DflyMigrateSubcommand {
    Init {
        source_id: String,
        num_shards: usize,
        slots: Vec<(u16, u16)>,
    },
    Flow {
        source_id: String,
        flow_id: u64,
    },
    Ack {
        flow_id: u64,
    },
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum SetCondition {
    None,
    Nx,
    Xx,
    Ifeq(Bytes),
    Ifne(Bytes),
    Ifdeq(Bytes),
    Ifdne(Bytes),
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum MsetexCondition {
    None,
    Nx,
    Xx,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum MsetexExpiry {
    None,
    KeepTtl,
    ExpireIn(Duration),
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum IncrexIncrement {
    Int(i64),
    Float(f64),
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum IncrexBound {
    Int(i64),
    Float(f64),
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum IncrexExpire {
    Ex(u64),
    Px(u64),
    Exat(u64),
    Pxat(u64),
    Persist,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum MemorySubcommand {
    Usage { key: Bytes },
    Stats,
    Purge,
    Doctor,
    Defrag,
    MallocStats,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum TierSubcommand {
    Spill(Bytes),
    Load(Bytes),
    Info,
    SpillAll,
    Cool(Bytes),
    Decommit(Option<Bytes>),
    Gc,
}

/// HIMPORT: builds hashes from a field list prepared once per connection
/// (a "fieldset") and values sent per key.
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum HimportSubcommand {
    /// `PREPARE <fieldset> <field>...`: defines (or redefines) a fieldset
    /// for this connection.
    Prepare { name: Bytes, fields: Vec<Bytes> },
    /// `SET <key> <fieldset> <value>...`: replaces `key` with the hash of
    /// the fieldset's fields and these values.
    Set {
        key: Bytes,
        fieldset: Bytes,
        values: Vec<Bytes>,
    },
    /// `DISCARD <fieldset>`
    Discard(Bytes),
    /// `DISCARDALL`
    DiscardAll,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum ClientSubcommand {
    /// `CLIENT LIST [TYPE type] [ID id ...]`: the ids and the lowercase type.
    List(Vec<u64>, Option<String>),
    Info,
    SetName(String),
    GetName,
    Id,
    Kill(Vec<Bytes>),
    Tracking {
        enabled: bool,
        redirect: Option<i64>,
        bcast: bool,
        prefixes: Vec<Bytes>,
        optin: bool,
        optout: bool,
        noloop: bool,
    },
    Caching(Option<bool>),
    GetRedir,
    TrackingInfo,
    Unblock {
        client_id: u64,
        unblock_type: crate::block::ClientUnblockType,
    },
    Pause(u64, bool),
    Unpause,
    NoTouch(bool),
    NoEvict(bool),
    SetInfo {
        attr: String,
        val: String,
    },
    Reply(ClientReplyMode),
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum ClientReplyMode {
    On,
    Off,
    Skip,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum LatencySubcommand {
    Latest,
    History(String),
    Doctor,
    Reset(Vec<String>),
    Graph(String),
    Histogram(Vec<String>),
    Help,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum AclSubcommand {
    List,
    Users,
    GetUser(String),
    SetUser {
        username: String,
        rules: Vec<String>,
    },
    DelUser(Vec<String>),
    WhoAmI,
    Cat(Option<String>),
    GenPass(Option<i64>),
    DryRun {
        username: String,
        cmd_args: Vec<Bytes>,
    },
    Log(Option<usize>),
    LogReset,
    Save,
    Load,
    Help,
}

#[derive(Debug, PartialEq, Clone)]
pub enum ObjectSubcommand {
    Encoding(Bytes),
    Freq(Bytes),
    Idletime(Bytes),
    Refcount(Bytes),
    Help,
}

#[derive(Debug, PartialEq, Clone)]
pub enum XinfoSubcommand {
    Stream(Bytes),
    StreamFull { key: Bytes, count: Option<usize> },
    Groups(Bytes),
    Consumers { key: Bytes, group: Bytes },
    Help,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum HexpireCondition {
    None,
    Nx,
    Xx,
    Gt,
    Lt,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum HFieldExpireOpt {
    None,
    Persist,
    KeepTtl,
    ExMs(i64),
    ExAtMs(i64),
}

#[derive(Debug, PartialEq, Eq, Clone, Copy, Default)]
pub struct ExpireOptions {
    pub nx: bool,
    pub xx: bool,
    pub gt: bool,
    pub lt: bool,
}

pub fn parse_expire_options(args: &[Bytes]) -> Result<ExpireOptions, String> {
    let mut opts = ExpireOptions::default();
    for arg in args {
        let s = std::str::from_utf8(arg).map_err(|_| "ERR syntax error".to_string())?;
        if s.eq_ignore_ascii_case("NX") {
            opts.nx = true;
        } else if s.eq_ignore_ascii_case("XX") {
            opts.xx = true;
        } else if s.eq_ignore_ascii_case("GT") {
            opts.gt = true;
        } else if s.eq_ignore_ascii_case("LT") {
            opts.lt = true;
        } else {
            return Err(format!("ERR Unsupported option {}", s));
        }
    }
    if (opts.nx && opts.xx) || (opts.nx && opts.gt) || (opts.nx && opts.lt) {
        return Err(
            "ERR NX and XX, GT or LT options at the same time are not compatible".to_string(),
        );
    }
    if opts.gt && opts.lt {
        return Err("ERR GT and LT options at the same time are not compatible".to_string());
    }
    Ok(opts)
}

#[inline]
fn parse_integer(b: &[u8]) -> Result<i64, ()> {
    std::str::from_utf8(b)
        .map_err(|_| ())?
        .parse::<i64>()
        .map_err(|_| ())
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum HsetexCondition {
    None,
    Fnx,
    Fxx,
}

#[derive(Debug, PartialEq, Clone)]
pub enum VsimTarget {
    Element(Bytes),
    Vector(Vec<f32>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BitfieldOpType {
    Get,
    Set(i64),
    Incrby(i64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitfieldOverflow {
    Wrap,
    Sat,
    Fail,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BitfieldSubOp {
    pub op_type: BitfieldOpType,
    pub sign: bool,
    pub bits: usize,
    pub offset: u64,
    pub overflow: BitfieldOverflow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LmovemMode {
    Count,
    Exactly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LmovemOrdering {
    Obo,
    Bulk,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum XnackMode {
    Silent,
    Fail,
    Fatal,
}

/// The command a [`Command::IncrBy`] was parsed from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrName {
    Incr,
    Decr,
    IncrBy,
    DecrBy,
}

impl IncrName {
    pub fn as_str(self) -> &'static str {
        match self {
            IncrName::Incr => "INCR",
            IncrName::Decr => "DECR",
            IncrName::IncrBy => "INCRBY",
            IncrName::DecrBy => "DECRBY",
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
/// Every pipelined command is moved several times (parse vector, per-shard
/// batches, the remote shard's drain), so the enum is kept small: rare
/// commands box their large fields (`Command` was 248 bytes, set by FT.*,
/// SEMANTIC.SET, ZRANGESTORE, XADD, XCLAIM, LMOVEM and XREADGROUP).
pub enum Command {
    Object(ObjectSubcommand),
    Xinfo(XinfoSubcommand),
    Latency(LatencySubcommand),
    PubsubHelp,
    FunctionStats,
    FunctionKill,
    CommandCount,
    CommandList,
    CommandListFiltered {
        filter_type: String,
        filter_val: String,
    },
    CommandGetkeys(Vec<Bytes>),
    CommandGetkeysAndFlags(Vec<Bytes>),
    CommandInfo(Vec<String>),
    Hexpire {
        key: Bytes,
        expire_ms: i64,
        is_at: bool,
        condition: HexpireCondition,
        fields: Vec<Bytes>,
    },
    Httl {
        key: Bytes,
        is_ms: bool,
        is_expiretime: bool,
        fields: Vec<Bytes>,
    },
    Hpersist {
        key: Bytes,
        fields: Vec<Bytes>,
    },
    Hgetex {
        key: Bytes,
        expire: HFieldExpireOpt,
        fields: Vec<Bytes>,
    },
    Hsetex {
        key: Bytes,
        condition: HsetexCondition,
        expire: HFieldExpireOpt,
        pairs: Vec<(Bytes, Bytes)>,
    },
    Xclaim {
        key: Bytes,
        group: Bytes,
        consumer: Bytes,
        min_idle_time: u64,
        ids: Box<Vec<Bytes>>,
        idle: Option<u64>,
        time: Option<u64>,
        retrycount: Option<usize>,
        force: bool,
        justid: bool,
        /// `LASTID <id>`: raises the group's last-delivered-id to `id`.
        lastid: Option<Box<crate::table::StreamId>>,
    },
    Xautoclaim {
        key: Bytes,
        group: Bytes,
        consumer: Bytes,
        min_idle_time: u64,
        start: Bytes,
        count: usize,
        justid: bool,
    },
    Auth {
        username: Option<String>,
        password: String,
    },
    Acl(AclSubcommand),
    Get(Bytes),
    Getex {
        key: Bytes,
        expire_in: Option<Duration>,
        persist: bool,
    },
    Set {
        key: Bytes,
        value: Bytes,
        expire_in: Option<Duration>,
        condition: SetCondition,
        get: bool,
        keepttl: bool,
        past_expired: bool,
    },
    Mget(Vec<Bytes>),
    Mset(Vec<(Bytes, Bytes)>),
    Msetex {
        pairs: Vec<(Bytes, Bytes)>,
        condition: MsetexCondition,
        expiry: MsetexExpiry,
    },
    Lcs {
        key1: Bytes,
        key2: Bytes,
        len_only: bool,
        idx: bool,
        min_match_len: usize,
        with_match_len: bool,
    },
    Digest(Bytes),
    Del(SmallVec<[Bytes; 1]>),
    Unlink(SmallVec<[Bytes; 1]>),
    Exists(SmallVec<[Bytes; 1]>),
    /// INCR, DECR, INCRBY and DECRBY, all as a signed delta. The name the
    /// client used is kept for ACL checks, stats and MONITOR.
    IncrBy(Bytes, i64, IncrName),
    Expire {
        key: Bytes,
        duration: Duration,
        opts: ExpireOptions,
    },
    Copy {
        source: Bytes,
        destination: Bytes,
        destination_db: Option<u32>,
        replace: bool,
    },
    Persist(Bytes),
    Ttl(Bytes, bool), // true for PTTL (milliseconds), false for TTL (seconds)
    Cluster(ClusterSubcommand),
    Client(ClientSubcommand),
    Asking,
    Readonly,
    Readwrite,
    Wait {
        numreplicas: usize,
        timeout: u64,
    },
    WaitAof {
        numlocal: usize,
        numreplicas: usize,
        timeout: u64,
    },
    Migrate {
        host: String,
        port: u16,
        key: Option<Bytes>,
        keys: Vec<Bytes>,
        destination_db: u32,
        timeout_ms: u64,
        copy: bool,
        replace: bool,
        /// AUTH <password> (`None` user) or AUTH2 <username> <password>.
        auth: Option<(Option<Bytes>, Bytes)>,
    },
    Hset {
        key: Bytes,
        fields: SmallVec<[(Bytes, Bytes); 1]>,
    },
    Hsetnx {
        key: Bytes,
        field: Bytes,
        value: Bytes,
    },
    Himport(HimportSubcommand),
    /// HIMPORT SET with its fieldset resolved on the client's connection:
    /// what the key's shard runs (replace `key` with this hash).
    HimportSet {
        key: Bytes,
        fields: SmallVec<[(Bytes, Bytes); 1]>,
    },
    Hmset {
        key: Bytes,
        fields: SmallVec<[(Bytes, Bytes); 1]>,
    },
    Hget {
        key: Bytes,
        field: Bytes,
    },
    Hmget {
        key: Bytes,
        fields: Vec<Bytes>,
    },
    Hdel {
        key: Bytes,
        fields: SmallVec<[Bytes; 1]>,
    },
    Hexists {
        key: Bytes,
        field: Bytes,
    },
    Hlen(Bytes),
    Hgetall(Bytes),
    Hkeys(Bytes),
    Hvals(Bytes),
    Hstrlen {
        key: Bytes,
        field: Bytes,
    },
    Hgetdel {
        key: Bytes,
        fields: Vec<Bytes>,
    },
    // LIST COMMANDS
    Lpush {
        key: Bytes,
        values: SmallVec<[Bytes; 1]>,
    },
    Rpush {
        key: Bytes,
        values: SmallVec<[Bytes; 1]>,
    },
    Lpushx {
        key: Bytes,
        values: Vec<Bytes>,
    },
    Rpushx {
        key: Bytes,
        values: Vec<Bytes>,
    },
    Lpop {
        key: Bytes,
        count: Option<usize>,
    },
    Rpop {
        key: Bytes,
        count: Option<usize>,
    },
    Lrange {
        key: Bytes,
        start: i64,
        stop: i64,
    },
    Llen(Bytes),
    Lindex {
        key: Bytes,
        index: i64,
    },
    Blpop {
        keys: Vec<Bytes>,
        timeout: f64,
    },
    Brpop {
        keys: Vec<Bytes>,
        timeout: f64,
    },
    // SET COMMANDS
    Sadd {
        key: Bytes,
        members: SmallVec<[Bytes; 1]>,
    },
    Srem {
        key: Bytes,
        members: SmallVec<[Bytes; 1]>,
    },
    Smembers(Bytes),
    Sismember {
        key: Bytes,
        member: Bytes,
    },
    Scard(Bytes),
    Spop {
        key: Bytes,
        count: Option<usize>,
    },
    Sinter(Vec<Bytes>),
    Sunion(Vec<Bytes>),
    Sdiff(Vec<Bytes>),
    Sinterstore {
        destination: Bytes,
        keys: Vec<Bytes>,
    },
    Sunionstore {
        destination: Bytes,
        keys: Vec<Bytes>,
    },
    Sdiffstore {
        destination: Bytes,
        keys: Vec<Bytes>,
    },
    Sintercard {
        keys: Vec<Bytes>,
        limit: usize,
    },
    Sunioncard {
        keys: Vec<Bytes>,
        limit: usize,
    },
    Sdiffcard {
        keys: Vec<Bytes>,
        limit: usize,
    },
    // ZSET COMMANDS
    Zadd {
        key: Bytes,
        elements: SmallVec<[(f64, Bytes); 1]>,
        flags: crate::table::ZAddFlags,
    },
    Zrem {
        key: Bytes,
        members: SmallVec<[Bytes; 1]>,
    },
    Zscore {
        key: Bytes,
        member: Bytes,
    },
    Zcard(Bytes),
    Zrank {
        key: Bytes,
        member: Bytes,
        with_score: bool,
    },
    Zrevrank {
        key: Bytes,
        member: Bytes,
        with_score: bool,
    },
    Zcount {
        key: Bytes,
        min: f64,
        min_inc: bool,
        max: f64,
        max_inc: bool,
    },
    Zincrby {
        key: Bytes,
        delta: f64,
        member: Bytes,
    },
    Zrange {
        key: Bytes,
        opts: crate::table::ZRangeOpts,
    },
    Zrangestore {
        dst: Bytes,
        src: Bytes,
        opts: Box<crate::table::ZRangeOpts>,
    },
    Zpopmin {
        key: Bytes,
        count: Option<usize>,
    },
    Zpopmax {
        key: Bytes,
        count: Option<usize>,
    },
    Bzpopmin {
        keys: Vec<Bytes>,
        timeout: f64,
    },
    Bzpopmax {
        keys: Vec<Bytes>,
        timeout: f64,
    },
    Zmpop {
        keys: Vec<Bytes>,
        is_min: bool,
        count: usize,
    },
    Bzmpop {
        timeout: f64,
        keys: Vec<Bytes>,
        is_min: bool,
        count: usize,
    },
    Zunionstore {
        destination: Bytes,
        keys: Vec<Bytes>,
        weights: Vec<f64>,
        aggregate: crate::table::Aggregate,
    },
    Zinterstore {
        destination: Bytes,
        keys: Vec<Bytes>,
        weights: Vec<f64>,
        aggregate: crate::table::Aggregate,
    },
    Zdiffstore {
        destination: Bytes,
        keys: Vec<Bytes>,
    },
    Zdiff {
        keys: Vec<Bytes>,
        with_scores: bool,
    },
    Zinter {
        keys: Vec<Bytes>,
        weights: Vec<f64>,
        aggregate: crate::table::Aggregate,
        with_scores: bool,
    },
    Zunion {
        keys: Vec<Bytes>,
        weights: Vec<f64>,
        aggregate: crate::table::Aggregate,
        with_scores: bool,
    },
    Zintercard {
        keys: Vec<Bytes>,
        limit: usize,
    },
    // GENERIC & DATABASE COMMANDS
    Type(Bytes),
    Dbsize,
    /// Internal (never parsed from the wire): per-shard `[keys, expires]`
    /// for `INFO keyspace`.
    KeyspaceStats,
    Select(u32),
    Slowlog(Vec<Bytes>),
    Commandlog(Vec<Bytes>),
    Lolwut(Vec<Bytes>),
    Sentinel(Vec<Bytes>),
    Debug(Vec<Bytes>),
    Flushdb,
    Flushall,
    Touch(SmallVec<[Bytes; 1]>),
    Rename {
        key: Bytes,
        newkey: Bytes,
        nx: bool,
    },
    Move {
        key: Bytes,
        db: i64,
    },
    Swapdb {
        db1: i64,
        db2: i64,
    },
    // EXTENDED STRING COMMANDS
    Setnx {
        key: Bytes,
        value: Bytes,
    },
    Getset {
        key: Bytes,
        value: Bytes,
    },
    Getdel(Bytes),
    Append {
        key: Bytes,
        value: Bytes,
    },
    Strlen(Bytes),
    Msetnx(Vec<(Bytes, Bytes)>),
    Save,
    /// `BGSAVE [SCHEDULE]`.
    Bgsave {
        schedule: bool,
    },
    Bgrewriteaof,
    Lastsave,
    Ping(Option<Bytes>),
    Monitor,
    /// COMMAND DOCS [name ...] (lower-cased names).
    CommandDocs(Vec<String>),
    Info(Option<Bytes>),
    Replicaof {
        host: Bytes,
        port: Bytes,
    },
    Psync {
        replid: Bytes,
        offset: i64,
        /// `PSYNC <replid> <offset> FAILOVER`: our master asks us to take
        /// over (its FAILOVER command).
        failover: bool,
    },
    Sync,
    /// `TRIMSLOTS RANGES <n> <start> <end> ...`: deletes the keys of slots
    /// this node doesn't serve (atomic slot migration).
    Trimslots(Vec<(u16, u16)>),
    /// `CLUSTER SYNCSLOTS ...`: the atomic slot migration protocol between
    /// rudis nodes (see `crate::asm`). `START` hands the connection over to
    /// the source side of the migration.
    SyncSlots(Vec<Bytes>),
    /// `HOTKEYS <subcommand> ...` (see `crate::hotkeys`).
    Hotkeys(Vec<Bytes>),
    /// `FAILOVER ABORT`, or `FAILOVER [TO host port [FORCE]] [TIMEOUT ms]`.
    Failover {
        abort: bool,
        request: crate::replication::FailoverRequest,
    },
    Replconf(Vec<Bytes>),
    Role,
    // LUA SCRIPTING COMMANDS
    Eval {
        script: Bytes,
        keys: Vec<Bytes>,
        args: Vec<Bytes>,
        read_only: bool,
        auth_user: String,
    },
    Evalsha {
        sha: Bytes,
        keys: Vec<Bytes>,
        args: Vec<Bytes>,
        read_only: bool,
        auth_user: String,
    },
    ScriptLoad(Bytes),
    ScriptExists(Vec<Bytes>),
    ScriptFlush,
    /// SCRIPT KILL. Scripts run to completion on their shard, so there is
    /// never one to kill.
    ScriptKill,
    // TIERED STORAGE COMMANDS
    Tier(TierSubcommand),
    // CONFIG COMMANDS
    ConfigGet(Vec<Bytes>),
    ConfigSet(Vec<(Bytes, Bytes)>),
    /// `SHUTDOWN [NOSAVE|SAVE] [NOW] [FORCE]`, or `SHUTDOWN ABORT`.
    Shutdown {
        save: Option<bool>,
        /// Don't wait for replicas to catch up.
        now: bool,
        /// Exit even if the final save fails.
        force: bool,
        /// Cancel a shutdown that is waiting for replicas.
        abort: bool,
    },
    Quit,
    // PUBSUB COMMANDS
    Subscribe(Vec<Bytes>),
    Unsubscribe(Vec<Bytes>),
    Psubscribe(Vec<Bytes>),
    Punsubscribe(Vec<Bytes>),
    Publish {
        channel: Bytes,
        message: Bytes,
    },
    Spublish {
        channel: Bytes,
        message: Bytes,
    },
    Ssubscribe(Vec<Bytes>),
    Sunsubscribe(Vec<Bytes>),
    PubsubChannels(Option<Bytes>),
    PubsubNumsub(Vec<Bytes>),
    PubsubNumpat,
    PubsubShardchannels(Option<Bytes>),
    PubsubShardnumsub(Vec<Bytes>),
    // KEYSPACE INSPECTION
    Keys(Bytes),
    Scan {
        cursor: u64,
        pattern: Option<Bytes>,
        count: Option<usize>,
        key_type: Option<Bytes>,
    },
    Randomkey,
    Expiretime(Bytes, bool),
    // TRANSACTIONS
    Multi,
    Exec,
    Discard,
    Watch(Vec<Bytes>),
    Unwatch,
    // BITMAP COMMANDS
    Setbit {
        key: Bytes,
        offset: usize,
        value: u8,
    },
    Getbit {
        key: Bytes,
        offset: usize,
    },
    Bitcount {
        key: Bytes,
        start: Option<i64>,
        end: Option<i64>,
        is_bit: bool,
    },
    Bitpos {
        key: Bytes,
        bit: u8,
        start: Option<i64>,
        end: Option<i64>,
        is_bit: bool,
    },
    Bitfield {
        key: Bytes,
        ops: Vec<BitfieldSubOp>,
        readonly: bool,
    },
    Bitop {
        op: String,
        destkey: Bytes,
        srckeys: Vec<Bytes>,
    },
    Sort {
        key: Bytes,
        desc: bool,
        alpha: bool,
        store: Option<Bytes>,
        limit: Option<(i64, i64)>,
        by: Option<Bytes>,
        get: Vec<Bytes>,
        readonly: bool,
    },
    // HYPERLOGLOG COMMANDS
    Pfadd {
        key: Bytes,
        elements: Vec<Bytes>,
    },
    Pfcount {
        keys: Vec<Bytes>,
    },
    Pfmerge {
        destkey: Bytes,
        srckeys: Vec<Bytes>,
    },
    PfdebugGetreg(Bytes),
    PfdebugEncoding(Bytes),
    PfdebugTodense(Bytes),
    PfdebugSimd(bool),
    Pfselftest,
    // RDB SERIALIZATION
    Dump(Bytes),
    Restore {
        key: Bytes,
        ttl_ms: u64,
        serialized: Bytes,
        replace: bool,
        absttl: bool,
        asking: bool,
        /// IDLETIME: the key's LRU idle seconds (applied under an LRU policy).
        idletime: Option<u64>,
        /// FREQ: the key's LFU counter (applied under an LFU policy).
        freq: Option<u8>,
    },
    // STREAM COMMANDS
    Xadd {
        key: Bytes,
        nomkstream: bool,
        maxlen: Option<usize>,
        minid: Option<crate::table::StreamId>,
        approx: bool,
        trim_strategy: crate::table::StreamTrimStrategy,
        idmp: Option<Box<crate::table::StreamIdmpOption>>,
        id: crate::table::StreamAddId,
        fields: Vec<(Bytes, Bytes)>,
        limit: Option<usize>,
    },
    Xlen(Bytes),
    Xrange {
        key: Bytes,
        start: String,
        end: String,
        count: Option<usize>,
    },
    Xrevrange {
        key: Bytes,
        end: String,
        start: String,
        count: Option<usize>,
    },
    Xread {
        count: Option<usize>,
        maxcount: Option<usize>,
        maxsize: Option<usize>,
        block_ms: Option<u64>,
        keys: Vec<Bytes>,
        ids: Vec<String>,
    },
    Xdel {
        key: Bytes,
        ids: Vec<crate::table::StreamId>,
    },
    Xtrim {
        key: Bytes,
        maxlen: Option<usize>,
        minid: Option<crate::table::StreamId>,
        approx: bool,
        trim_strategy: crate::table::StreamTrimStrategy,
        limit: Option<usize>,
    },
    Xcfgset {
        key: Bytes,
        duration: Option<u64>,
        maxsize: Option<usize>,
    },
    Xsetid {
        key: Bytes,
        last_id: crate::table::StreamId,
        entries_added: Option<u64>,
        max_deleted_id: Option<crate::table::StreamId>,
    },
    Xdelex {
        key: Bytes,
        strategy: crate::table::StreamTrimStrategy,
        ids: Vec<crate::table::StreamId>,
    },
    Xackdel {
        key: Bytes,
        group: Bytes,
        strategy: crate::table::StreamTrimStrategy,
        ids: Vec<crate::table::StreamId>,
    },
    Xidmprecord {
        key: Bytes,
        pid: Bytes,
        iid: Bytes,
        id_raw: Bytes,
    },
    XgroupCreate {
        key: Bytes,
        group: Bytes,
        id: String,
        mkstream: bool,
        entries_read: Option<u64>,
    },
    XgroupDestroy {
        key: Bytes,
        group: Bytes,
    },
    XgroupCreateConsumer {
        key: Bytes,
        group: Bytes,
        consumer: Bytes,
    },
    XgroupDelConsumer {
        key: Bytes,
        group: Bytes,
        consumer: Bytes,
    },
    XgroupSetId {
        key: Bytes,
        group: Bytes,
        id: String,
        entries_read: Option<u64>,
    },
    XgroupHelp,
    Xreadgroup {
        group: Bytes,
        consumer: Bytes,
        count: Option<usize>,
        maxcount: Option<usize>,
        maxsize: Option<Box<usize>>,
        block_ms: Option<u64>,
        noack: bool,
        claim: Option<Box<u64>>,
        keys: Vec<Bytes>,
        ids: Vec<String>,
    },
    Xack {
        key: Bytes,
        group: Bytes,
        ids: Vec<crate::table::StreamId>,
    },
    Xnack {
        key: Bytes,
        group: Bytes,
        mode: XnackMode,
        ids: Vec<crate::table::StreamId>,
        retrycount: Option<usize>,
        force: bool,
    },
    Xpending {
        key: Bytes,
        group: Bytes,
        range: Option<(
            std::ops::Bound<crate::table::StreamId>,
            std::ops::Bound<crate::table::StreamId>,
            usize,
            Option<Bytes>,
            Option<u64>,
        )>,
    },
    // VALKEY EXTENDED COMMANDS
    Hello {
        proto: Option<i64>,
        auth: Option<(String, String)>,
        setname: Option<String>,
    },
    Reset,
    Time,
    Echo(Bytes),
    Hincrby {
        key: Bytes,
        field: Bytes,
        increment: i64,
    },
    Hincrbyfloat {
        key: Bytes,
        field: Bytes,
        increment: f64,
    },
    Hrandfield {
        key: Bytes,
        count: Option<i64>,
        with_values: bool,
    },
    Hscan {
        key: Bytes,
        cursor: usize,
        pattern: Option<Bytes>,
        count: Option<usize>,
        no_values: bool,
    },
    Smismember {
        key: Bytes,
        members: Vec<Bytes>,
    },
    Srandmember {
        key: Bytes,
        count: Option<i64>,
    },
    Smove {
        source: Bytes,
        destination: Bytes,
        member: Bytes,
    },
    Sscan {
        key: Bytes,
        cursor: u64,
        pattern: Option<Bytes>,
        count: Option<usize>,
    },
    Zmscore {
        key: Bytes,
        members: Vec<Bytes>,
    },
    Zrandmember {
        key: Bytes,
        count: Option<i64>,
        with_scores: bool,
    },
    Zremrangebyrank {
        key: Bytes,
        start: i64,
        stop: i64,
    },
    Zremrangebyscore {
        key: Bytes,
        min_score: f64,
        min_inc: bool,
        max_score: f64,
        max_inc: bool,
    },
    Zremrangebylex {
        key: Bytes,
        min: crate::table::LexBound,
        max: crate::table::LexBound,
    },
    Zlexcount {
        key: Bytes,
        min: crate::table::LexBound,
        max: crate::table::LexBound,
    },
    Zscan {
        key: Bytes,
        cursor: usize,
        pattern: Option<Bytes>,
        count: Option<usize>,
    },
    Ltrim {
        key: Bytes,
        start: i64,
        stop: i64,
    },
    Lset {
        key: Bytes,
        index: i64,
        element: Bytes,
    },
    Lrem {
        key: Bytes,
        count: i64,
        element: Bytes,
    },
    Lpos {
        key: Bytes,
        element: Bytes,
        rank: Option<i64>,
        count: Option<usize>,
        maxlen: Option<usize>,
    },
    Linsert {
        key: Bytes,
        before: bool,
        pivot: Bytes,
        element: Bytes,
    },
    Lmove {
        source: Bytes,
        destination: Bytes,
        where_from: crate::table::ListDirection,
        where_to: crate::table::ListDirection,
        is_rpoplpush: bool,
    },
    Blmove {
        source: Bytes,
        destination: Bytes,
        where_from: crate::table::ListDirection,
        where_to: crate::table::ListDirection,
        timeout: f64,
        is_rpoplpush: bool,
    },
    Lmovem {
        source: Bytes,
        destination: Bytes,
        where_from: crate::table::ListDirection,
        where_to: crate::table::ListDirection,
        mode: LmovemMode,
        count: usize,
        ordering: LmovemOrdering,
        raw_tokens: Option<Box<[Bytes; 4]>>,
    },
    Blmovem {
        source: Bytes,
        destination: Bytes,
        where_from: crate::table::ListDirection,
        where_to: crate::table::ListDirection,
        timeout: f64,
        mode: LmovemMode,
        count: usize,
        ordering: LmovemOrdering,
    },
    Lmpop {
        keys: Vec<Bytes>,
        where_from: crate::table::ListDirection,
        count: usize,
    },
    Blmpop {
        timeout: f64,
        keys: Vec<Bytes>,
        where_from: crate::table::ListDirection,
        count: usize,
    },
    Incrbyfloat {
        key: Bytes,
        increment: f64,
    },
    Increx {
        key: Bytes,
        increment: IncrexIncrement,
        lbound: Option<IncrexBound>,
        ubound: Option<IncrexBound>,
        saturate: bool,
        expire: Option<IncrexExpire>,
        enx: bool,
    },
    Setrange {
        key: Bytes,
        offset: usize,
        value: Bytes,
    },
    Getrange {
        key: Bytes,
        start: i64,
        end: i64,
    },
    // VECTOR COMMANDS
    Vadd {
        key: Bytes,
        element: Bytes,
        vector: Vec<f32>,
        metric: Option<crate::vector::VectorMetric>,
        quantize: bool,
        pq: bool,
        tiered: bool,
        reduce: Option<usize>,
        quant: Option<crate::vector::VQuant>,
        ef: Option<usize>,
        setattr: Option<String>,
        m: Option<usize>,
        cas: bool,
        is_redis_vset: bool,
    },
    Vquery {
        key: Bytes,
        k: usize,
        query: Vec<f32>,
        rerank: bool,
    },
    /// Redis 8 `VSIM key (ELE elem | FP32 blob | VALUES n ...) [WITHSCORES] [WITHATTRIBS] ...`
    Vsim {
        key: Bytes,
        target: VsimTarget,
        with_scores: bool,
        with_attribs: bool,
        count: usize,
        epsilon: Option<f32>,
        ef: Option<usize>,
        filter: Option<String>,
        filter_ef: Option<usize>,
        truth: bool,
        no_thread: bool,
    },
    /// Legacy Rudis pairwise distance `VSIM index k1 k2 [COSINE|L2|IP]`.
    Vdist {
        key: Bytes,
        k1: Bytes,
        k2: Bytes,
        metric: Option<crate::vector::VectorMetric>,
    },
    Vdel {
        key: Bytes,
        element: Bytes,
    },
    Vinfo(Bytes),
    Vcard(Bytes),
    Vdim(Bytes),
    Vemb {
        key: Bytes,
        element: Bytes,
        raw: bool,
    },
    Vlinks {
        key: Bytes,
        element: Bytes,
        with_scores: bool,
    },
    Vrandmember {
        key: Bytes,
        count: Option<i64>,
    },
    Vsetattr {
        key: Bytes,
        element: Bytes,
        attr: String,
    },
    Vgetattr {
        key: Bytes,
        element: Bytes,
    },
    Vismember {
        key: Bytes,
        element: Bytes,
    },
    // AI SEMANTIC CACHE COMMANDS
    SemanticSet {
        namespace: Bytes,
        id: Bytes,
        prompt: Bytes,
        response: Bytes,
        vector: Box<Vec<f32>>,
        ttl: Option<Duration>,
        scope: Option<Box<Bytes>>,
        quantize: bool,
        tokens: Option<u64>,
    },
    SemanticGet {
        namespace: Bytes,
        query: Vec<f32>,
        threshold: f32,
        scope: Option<Bytes>,
        with_score: bool,
        with_prompt: bool,
        with_id: bool,
    },
    SemanticDel {
        namespace: Bytes,
        ids: Vec<Bytes>,
    },
    SemanticFlush(Bytes),
    SemanticInfo(Bytes),
    // AI AGENT MEMORY COMMANDS
    AgentMemAdd {
        session: Bytes,
        role: Bytes,
        content: Bytes,
        tokens: Option<u64>,
        vector: Option<Vec<f32>>,
        meta: Option<Bytes>,
    },
    AgentMemContext {
        session: Bytes,
        max_tokens: u64,
        query: Option<Vec<f32>>,
        recall_k: usize,
    },
    AgentMemCompact {
        session: Bytes,
        keep_recent: usize,
        summary: Bytes,
        tokens: Option<u64>,
        vector: Option<Vec<f32>>,
    },
    AgentMemInfo(Bytes),
    AgentMemClear(Bytes),
    // LLM QUOTA GOVERNOR COMMANDS
    LlmQuotaReserve {
        key: Bytes,
        rpm: usize,
        tpm: u64,
        est_tokens: u64,
        window_ms: Option<u64>,
    },
    LlmQuotaSettle {
        key: Bytes,
        reservation_id: u64,
        actual_tokens: u64,
    },
    LlmQuotaInfo(Bytes),
    // AGENT CHECKPOINT & IDEMPOTENT TOOL EXECUTION COMMANDS
    AgentCheckpointPut {
        key: Bytes,
        step_id: Bytes,
        parent_id: Option<Bytes>,
        state: Bytes,
        meta: Option<Bytes>,
    },
    AgentCheckpointGet {
        key: Bytes,
        step_id: Option<Bytes>,
    },
    AgentCheckpointHistory {
        key: Bytes,
        from_step: Option<Bytes>,
        limit: usize,
    },
    AgentToolClaim {
        key: Bytes,
        call_id: Bytes,
        ttl_ms: u64,
        input: Option<Bytes>,
    },
    AgentToolComplete {
        key: Bytes,
        call_id: Bytes,
        output: Bytes,
        ttl_ms: Option<u64>,
    },
    // MODEL CONTEXT PROTOCOL (MCP) COMMANDS
    McpTools,
    McpCall {
        tool: String,
        args_json: Bytes,
    },
    McpRpc(Bytes),
    // CRDT MULTI-REGION COMMANDS
    CrdtSet {
        key: Bytes,
        val: Bytes,
    },
    CrdtGet(Bytes),
    CrdtDel(Bytes),
    CrdtIncrby {
        key: Bytes,
        delta: i64,
    },
    CrdtSadd {
        key: Bytes,
        member: Bytes,
    },
    CrdtSmembers(Bytes),
    CrdtSrem {
        key: Bytes,
        member: Bytes,
    },
    CrdtDump,
    /// `CRDT.MERGE payload`. The CRDT write handlers log their effect in this
    /// form (the changed key's state as a payload), since their HLC
    /// timestamps would differ on replay.
    CrdtMerge(Bytes),
    CrdtGc(crate::crdt::GcHorizon),
    // REDIS 7 FUNCTIONS
    FunctionLoad {
        replace: bool,
        code: Bytes,
    },
    Fcall {
        function: String,
        keys: Vec<Bytes>,
        args: Vec<Bytes>,
        read_only: bool,
        auth_user: String,
    },
    FunctionList {
        library_name_pattern: Option<String>,
        with_code: bool,
    },
    FunctionDelete(String),
    FunctionFlush,
    FunctionDump,
    FunctionRestore {
        payload: Bytes,
        policy: String,
    },
    // REDISJSON COMMANDS
    JsonSet {
        key: Bytes,
        path: String,
        json_val: String,
        nx: bool,
        xx: bool,
    },
    JsonGet {
        key: Bytes,
        paths: Vec<String>,
    },
    JsonDel {
        key: Bytes,
        path: Option<String>,
    },
    JsonType {
        key: Bytes,
        path: Option<String>,
    },
    JsonNumIncrBy {
        key: Bytes,
        path: String,
        delta: f64,
    },
    JsonNumMultBy {
        key: Bytes,
        path: String,
        factor: f64,
    },
    JsonStrAppend {
        key: Bytes,
        path: Option<String>,
        value: String,
    },
    JsonStrLen {
        key: Bytes,
        path: Option<String>,
    },
    JsonArrAppend {
        key: Bytes,
        path: String,
        values: Vec<String>,
    },
    JsonArrLen {
        key: Bytes,
        path: Option<String>,
    },
    JsonArrPop {
        key: Bytes,
        path: Option<String>,
        index: Option<isize>,
    },
    JsonObjKeys {
        key: Bytes,
        path: Option<String>,
    },
    JsonObjLen {
        key: Bytes,
        path: Option<String>,
    },
    JsonToggle {
        key: Bytes,
        path: String,
    },
    JsonClear {
        key: Bytes,
        path: Option<String>,
    },
    JsonMget {
        keys: Vec<Bytes>,
        path: String,
    },
    // GEOSPATIAL COMMANDS
    Geoadd {
        key: Bytes,
        items: Vec<(f64, f64, Bytes)>,
        nx: bool,
        xx: bool,
        ch: bool,
    },
    Geodist {
        key: Bytes,
        m1: Bytes,
        m2: Bytes,
        unit: Option<crate::geo::GeoUnit>,
    },
    Geopos {
        key: Bytes,
        members: Vec<Bytes>,
    },
    Geohash {
        key: Bytes,
        members: Vec<Bytes>,
    },
    Georadius {
        key: Bytes,
        lon: f64,
        lat: f64,
        radius: f64,
        unit: crate::geo::GeoUnit,
        withcoord: bool,
        withdist: bool,
        withhash: bool,
        count: Option<usize>,
        any: bool,
        asc: Option<bool>,
        store: Option<Bytes>,
        storedist: Option<Bytes>,
    },
    Georadiusbymember {
        key: Bytes,
        member: Bytes,
        radius: f64,
        unit: crate::geo::GeoUnit,
        withcoord: bool,
        withdist: bool,
        withhash: bool,
        count: Option<usize>,
        any: bool,
        asc: Option<bool>,
        store: Option<Bytes>,
        storedist: Option<Bytes>,
    },
    Geosearch {
        key: Bytes,
        from_member: Option<Bytes>,
        from_lonlat: Option<(f64, f64)>,
        by_radius: Option<(f64, crate::geo::GeoUnit)>,
        by_box: Option<(f64, f64, crate::geo::GeoUnit)>,
        asc: Option<bool>,
        count: Option<usize>,
        any: bool,
        withcoord: bool,
        withdist: bool,
        withhash: bool,
    },
    Geosearchstore {
        dest: Bytes,
        key: Bytes,
        from_member: Option<Bytes>,
        from_lonlat: Option<(f64, f64)>,
        by_radius: Option<(f64, crate::geo::GeoUnit)>,
        by_box: Option<(f64, f64, crate::geo::GeoUnit)>,
        asc: Option<bool>,
        count: Option<usize>,
        any: bool,
        storedist: bool,
    },
    // PROBABILISTIC COMMANDS
    BfReserve {
        key: Bytes,
        error_rate: f64,
        capacity: usize,
    },
    BfAdd {
        key: Bytes,
        item: Bytes,
    },
    BfMadd {
        key: Bytes,
        items: Vec<Bytes>,
    },
    BfExists {
        key: Bytes,
        item: Bytes,
    },
    BfMexists {
        key: Bytes,
        items: Vec<Bytes>,
    },
    BfInfo(Bytes),
    CfReserve {
        key: Bytes,
        capacity: usize,
    },
    CfAdd {
        key: Bytes,
        item: Bytes,
    },
    CfAddnx {
        key: Bytes,
        item: Bytes,
    },
    CfExists {
        key: Bytes,
        item: Bytes,
    },
    CfDel {
        key: Bytes,
        item: Bytes,
    },
    CfInfo(Bytes),
    CmsInitbydim {
        key: Bytes,
        width: usize,
        depth: usize,
    },
    CmsInitbyprob {
        key: Bytes,
        error: f64,
        probability: f64,
    },
    CmsIncrby {
        key: Bytes,
        pairs: Vec<(Bytes, u64)>,
    },
    CmsQuery {
        key: Bytes,
        items: Vec<Bytes>,
    },
    CmsInfo(Bytes),
    TopkReserve {
        key: Bytes,
        topk: usize,
    },
    TopkAdd {
        key: Bytes,
        items: Vec<Bytes>,
    },
    TopkQuery {
        key: Bytes,
        items: Vec<Bytes>,
    },
    TopkList(Bytes),
    TopkInfo(Bytes),
    /// `BF.RESTORE`/`CF.RESTORE`/`CMS.RESTORE`/`TOPK.RESTORE key payload`:
    /// replaces `key`'s structure with an encoded state. The AOF rewrite
    /// emits these, since Bloom and Count-Min state can't be rebuilt from
    /// the commands that made it.
    ProbRestore {
        kind: crate::probabilistic::ProbKind,
        key: Bytes,
        payload: Bytes,
    },
    // Full-Text Search (FT.*)
    FtCreate {
        index: String,
        on_type: String,
        prefixes: Vec<String>,
        fields: std::collections::HashMap<String, crate::search::FieldType>,
        schema_fields: Vec<crate::search::SchemaField>,
    },
    FtSearch {
        index: String,
        query: String,
        options: Box<crate::search::SearchOptions>,
    },
    FtAggregate {
        index: String,
        query: String,
        options: crate::search::AggregateOptions,
    },
    FtInfo(String),
    FtDropIndex {
        index: String,
        dd: bool,
    },
    FtExplain {
        index: String,
        query: String,
    },
    FtAdd {
        index: String,
        doc_id: String,
        score: f64,
        fields: Vec<(String, String)>,
    },
    FtList,
    FtAlter {
        index: String,
        fields: std::collections::HashMap<String, crate::search::FieldType>,
        schema_fields: Vec<crate::search::SchemaField>,
    },
    FtProfile {
        index: String,
        query: String,
        options: Box<crate::search::SearchOptions>,
    },
    // AF_XDP & eBPF (XDP.*)
    XdpInfo,
    XdpRuleAdd {
        action: crate::xdp::XdpAction,
        cidr: String,
    },
    XdpRuleDel(u32),
    XdpRuleList,
    XdpStats,
    XdpPacket(Bytes),
    XdpSocket(u32),
    XdpInject {
        queue_id: u32,
        payload: Bytes,
    },
    // Dragonfly native extensions
    DflyCluster(DflyClusterSubcommand),
    DflyMigrate(DflyMigrateSubcommand),
    DflyFlow {
        master_replid: String,
        sync_id: String,
        shard_id: usize,
        lsn: Option<u64>,
    },
    Stick(Vec<Bytes>),
    Unstick(Vec<Bytes>),
    Sticky(Bytes),
    Delex {
        key: Bytes,
        condition: Option<(String, Bytes)>,
    },
    // Memcached Protocol
    MemcachedSet {
        key: Bytes,
        flags: u32,
        exptime: u32,
        bytes: usize,
        noreply: bool,
        data: Bytes,
    },
    MemcachedAdd {
        key: Bytes,
        flags: u32,
        exptime: u32,
        bytes: usize,
        noreply: bool,
        data: Bytes,
    },
    MemcachedReplace {
        key: Bytes,
        flags: u32,
        exptime: u32,
        bytes: usize,
        noreply: bool,
        data: Bytes,
    },
    MemcachedGet {
        keys: Vec<Bytes>,
    },
    MemcachedDelete {
        key: Bytes,
        noreply: bool,
    },
    MemcachedIncr {
        key: Bytes,
        value: u64,
        noreply: bool,
    },
    MemcachedDecr {
        key: Bytes,
        value: u64,
        noreply: bool,
    },
    MemcachedStats,
    MemcachedVersion,
    MemcachedQuit,
    Memory(MemorySubcommand),
    Unknown(String),
}

const _: () = assert!(std::mem::size_of::<Command>() <= 184);

impl Command {
    pub fn allows_oom(&self) -> bool {
        match self {
            Command::Eval { script, .. } => {
                let s = script.as_ref();
                if s.starts_with(b"#!") {
                    let s_str = String::from_utf8_lossy(s);
                    let first_line = s_str.lines().next().unwrap_or("");
                    first_line.contains("allow-oom")
                } else {
                    false
                }
            }
            Command::Evalsha { sha, .. } => {
                let sha_str = String::from_utf8_lossy(sha);
                if let Some(cached) = crate::scripting::get_script(&sha_str) {
                    if cached.starts_with("#!") {
                        let first_line = cached.lines().next().unwrap_or("");
                        first_line.contains("allow-oom")
                    } else {
                        false
                    }
                } else {
                    false
                }
            }
            // Like Redis, MIGRATE is not denied over maxmemory: it only removes
            // local keys, so it is one way to get back under the limit.
            Command::Migrate { .. } => true,
            Command::Fcall { function, .. } => crate::scripting::function_allows_oom(function),
            // Redis' `denyoom` flag (unknown commands stay refused).
            _ => {
                !crate::command_info::denyoom(crate::connection::acl_cmd_name(self)).unwrap_or(true)
            }
        }
    }

    pub fn is_write_command(&self) -> bool {
        match self {
            Command::Eval {
                script, read_only, ..
            } => {
                if *read_only {
                    return false;
                }
                let s = script.as_ref();
                if s.starts_with(b"#!") {
                    let s_str = String::from_utf8_lossy(s);
                    let first_line = s_str.lines().next().unwrap_or("");
                    !first_line.contains("no-writes")
                } else {
                    false
                }
            }
            Command::Evalsha { sha, read_only, .. } => {
                if *read_only {
                    return false;
                }
                let sha_str = String::from_utf8_lossy(sha);
                if let Some(cached) = crate::scripting::get_script(&sha_str) {
                    if cached.starts_with("#!") {
                        let first_line = cached.lines().next().unwrap_or("");
                        !first_line.contains("no-writes")
                    } else {
                        false
                    }
                } else {
                    false
                }
            }
            Command::Fcall {
                function,
                read_only,
                ..
            } => {
                if *read_only {
                    return false;
                }
                !crate::scripting::is_function_read_only(function)
            }
            Command::Himport(sub) => matches!(sub, HimportSubcommand::Set { .. }),
            Command::HimportSet { .. } => true,
            _ => {
                matches!(
                    crate::connection::get_cmd_name(self),
                    "SET"
                        | "SETEX"
                        | "PSETEX"
                        | "SETNX"
                        | "MSET"
                        | "MSETNX"
                        | "MSETEX"
                        | "GETSET"
                        | "GETDEL"
                        | "APPEND"
                        | "INCR"
                        | "DECR"
                        | "INCRBY"
                        | "DECRBY"
                        | "INCRBYFLOAT"
                        | "DEL"
                        | "UNLINK"
                        | "EXPIRE"
                        | "PEXPIRE"
                        | "EXPIREAT"
                        | "PEXPIREAT"
                        | "PERSIST"
                        | "HEXPIRE"
                        | "HEXPIREAT"
                        | "HPEXPIRE"
                        | "HPEXPIREAT"
                        | "HPERSIST"
                        | "HSETEX"
                        | "HSET"
                        | "HSETNX"
                        | "HMSET"
                        | "HDEL"
                        | "HINCRBY"
                        | "HINCRBYFLOAT"
                        | "LPUSH"
                        | "RPUSH"
                        | "LPUSHX"
                        | "RPUSHX"
                        | "LPOP"
                        | "RPOP"
                        | "LSET"
                        | "LTRIM"
                        | "LREM"
                        | "LMOVE"
                        | "BLMOVE"
                        | "BLPOP"
                        | "BRPOP"
                        | "BRPOPLPUSH"
                        | "LMPOP"
                        | "BLMPOP"
                        | "SADD"
                        | "SREM"
                        | "SPOP"
                        | "SMOVE"
                        | "ZADD"
                        | "ZINCRBY"
                        | "ZREM"
                        | "ZREMRANGEBYRANK"
                        | "ZREMRANGEBYSCORE"
                        | "ZREMRANGEBYLEX"
                        | "ZPOPMAX"
                        | "ZPOPMIN"
                        | "BZPOPMAX"
                        | "BZPOPMIN"
                        | "ZMPOP"
                        | "BZMPOP"
                        | "XADD"
                        | "XDEL"
                        | "XTRIM"
                        | "XGROUP"
                        | "XACK"
                        | "XCLAIM"
                        | "XAUTOCLAIM"
                        | "FLUSHDB"
                        | "FLUSHALL"
                ) || {
                    let name = crate::connection::acl_cmd_name(self);
                    // rudis-only families (JSON, BF, FT, ...) share one
                    // coarse name tagged @write for ACLs, so exclude their
                    // read-only subcommands.
                    is_write_in_command_table(name) && !self.is_family_read()
                }
            }
        }
    }

    /// Read-only subcommands of the rudis-only command families whose
    /// shared `acl_cmd_name` is tagged @write (see EXTRA in
    /// scripts/gen_acl_categories.py).
    fn is_family_read(&self) -> bool {
        matches!(
            self,
            Command::JsonGet { .. }
                | Command::JsonType { .. }
                | Command::JsonStrLen { .. }
                | Command::JsonArrLen { .. }
                | Command::JsonObjKeys { .. }
                | Command::JsonObjLen { .. }
                | Command::JsonMget { .. }
                | Command::BfExists { .. }
                | Command::BfMexists { .. }
                | Command::BfInfo(_)
                | Command::CfExists { .. }
                | Command::CfInfo(_)
                | Command::CmsQuery { .. }
                | Command::CmsInfo(_)
                | Command::TopkQuery { .. }
                | Command::TopkList(_)
                | Command::TopkInfo(_)
                | Command::FtSearch { .. }
                | Command::FtAggregate { .. }
                | Command::FtInfo(_)
                | Command::FtExplain { .. }
                | Command::FtList
                | Command::FtProfile { .. }
                | Command::SemanticGet { .. }
                | Command::SemanticInfo(_)
                | Command::CrdtGet(_)
                | Command::CrdtSmembers(_)
                | Command::CrdtDump
        )
    }
}

/// Whether `name` (as returned by `acl_cmd_name`) is in the `@write`
/// category of the command table generated from Valkey's, i.e. carries the
/// WRITE flag. Cached per thread by the name's address, since every command
/// goes through here.
fn is_write_in_command_table(name: &'static str) -> bool {
    thread_local! {
        static CACHE: std::cell::RefCell<fxhash::FxHashMap<(usize, usize), bool>> =
            std::cell::RefCell::new(fxhash::FxHashMap::default());
    }
    CACHE.with(|cache| {
        *cache
            .borrow_mut()
            .entry((name.as_ptr() as usize, name.len()))
            .or_insert_with(|| {
                let write_bit = crate::acl_categories::CATEGORIES
                    .iter()
                    .position(|c| *c == "write")
                    .map_or(0, |i| 1u32 << i);
                crate::acl::command_index(name)
                    .is_some_and(|i| crate::acl_categories::COMMANDS[i].cats & write_bit != 0)
            })
    })
}

fn parse_memcached_storage_command(buf: &mut BytesMut) -> Result<Option<Option<Command>>, String> {
    // Only the first line is looked at: searching the whole buffer for a CRLF
    // made a run of bare-LF frames quadratic.
    let newline_pos = match find_newline(buf) {
        Some((line_end, advance_len)) if advance_len == line_end + 2 => line_end,
        _ => return Ok(None),
    };
    let line = &buf[..newline_pos];
    let first_space = match line.iter().position(|&b| b == b' ' || b == b'\t') {
        Some(p) => p,
        None => return Ok(None),
    };
    let first_word = &line[..first_space];
    let is_set = first_word.eq_ignore_ascii_case(b"set");
    let is_add = first_word.eq_ignore_ascii_case(b"add");
    let is_replace = first_word.eq_ignore_ascii_case(b"replace");
    if !is_set && !is_add && !is_replace {
        return Ok(None);
    }
    let parts: Vec<&[u8]> = line
        .split(|&b| b == b' ' || b == b'\t')
        .filter(|p| !p.is_empty())
        .collect();
    if parts.len() < 5 {
        return Ok(None);
    }
    let flags: u32 = match std::str::from_utf8(parts[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(f) => f,
        None => return Ok(None),
    };
    let exptime: u32 = match std::str::from_utf8(parts[3])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(e) => e,
        None => return Ok(None),
    };
    let bytes_len: usize = match std::str::from_utf8(parts[4])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(b) => b,
        None => return Ok(None),
    };
    let noreply = parts.len() > 5 && parts[5].eq_ignore_ascii_case(b"noreply");

    // Like an oversized RESP bulk, a data block beyond proto-max-bulk-len is a
    // protocol error (closes the connection) rather than buffering it forever;
    // this also keeps the length arithmetic below from overflowing.
    if bytes_len > get_proto_max_bulk_len() {
        return Err("Protocol error: invalid bulk length".to_string());
    }
    let total_len = newline_pos + 2 + bytes_len + 2;
    if buf.len() < total_len {
        return Ok(Some(None));
    }
    if &buf[newline_pos + 2 + bytes_len..total_len] != b"\r\n" {
        // Swallow the malformed block: the caller keeps parsing after a
        // non-protocol error, so leaving it in `buf` would loop forever.
        buf.advance(total_len);
        return Err("CLIENT_ERROR bad data chunk".to_string());
    }

    let key = Bytes::copy_from_slice(parts[1]);
    let data = Bytes::copy_from_slice(&buf[newline_pos + 2..newline_pos + 2 + bytes_len]);
    buf.advance(total_len);

    let cmd = if is_set {
        Command::MemcachedSet {
            key,
            flags,
            exptime,
            bytes: bytes_len,
            noreply,
            data,
        }
    } else if is_add {
        Command::MemcachedAdd {
            key,
            flags,
            exptime,
            bytes: bytes_len,
            noreply,
            data,
        }
    } else {
        Command::MemcachedReplace {
            key,
            flags,
            exptime,
            bytes: bytes_len,
            noreply,
            data,
        }
    };
    Ok(Some(Some(cmd)))
}

fn parse_min_idle_time(s: &str) -> Result<u64, String> {
    if s.is_empty() || s.starts_with('+') || s == "-0" {
        return Err("ERR min-idle-time is not an integer".to_string());
    }
    if s.starts_with('-') {
        if let Ok(val) = s.parse::<i64>()
            && val < 0
        {
            return Err("ERR min-idle-time must be a positive integer".to_string());
        }
        return Err("ERR min-idle-time is not an integer".to_string());
    }
    match s.parse::<u64>() {
        Ok(val) => Ok(val),
        Err(_) => Err("ERR min-idle-time is not an integer".to_string()),
    }
}

/// Parse a single Redis command from the buffer.
/// Supports both RESP arrays (e.g., `*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n`)
/// and inline commands (e.g., `GET foo\r\n`).
/// The arguments a client sent for one command, as received. MONITOR and
/// SLOWLOG show these: rebuilding them from the parsed command lost
/// arguments for most commands (`XADD s * a 1` showed as `xadd`) and
/// garbled others (`LRANGE l 0 -1` as `lrange l -1`). A command of up to 16
/// arguments keeps just its RESP frame (one reference count), its arguments
/// found again only when MONITOR or SLOWLOG asks for them.
#[derive(Debug, Clone)]
pub enum RawArgv {
    Frame(Bytes),
    Args(Vec<Bytes>),
}

impl RawArgv {
    /// The arguments' (start, len) in a validated RESP array frame.
    fn frame_offsets(f: &[u8]) -> SmallVec<[(usize, usize); 16]> {
        let mut out = SmallVec::new();
        let line_end = |from: usize| {
            f[from..]
                .windows(2)
                .position(|w| w == b"\r\n")
                .map(|p| from + p)
        };
        let Some(e) = line_end(0) else { return out };
        let n = parse_decimal_bytes(&f[1..e]).unwrap_or(0);
        let mut i = e + 2;
        for _ in 0..n {
            let Some(e) = line_end(i) else { break };
            let Some(len) = parse_decimal_bytes(&f[i + 1..e]) else {
                break;
            };
            let start = e + 2;
            if start.checked_add(len).is_none_or(|end| end > f.len()) {
                break;
            }
            out.push((start, len));
            i = start + len + 2;
        }
        out
    }

    /// The command name, as sent.
    pub fn name(&self) -> &[u8] {
        match self {
            RawArgv::Frame(f) => Self::frame_offsets(f)
                .first()
                .map_or(&[][..], |&(s, l)| &f[s..s + l]),
            RawArgv::Args(a) => a.first().map_or(&[][..], |b| &b[..]),
        }
    }

    pub fn to_vec(&self) -> Vec<Bytes> {
        match self {
            RawArgv::Frame(f) => Self::frame_offsets(f)
                .iter()
                .map(|&(s, l)| f.slice(s..s + l))
                .collect(),
            RawArgv::Args(a) => a.clone(),
        }
    }
}

/// [`parse_command`], also returning the arguments as the client sent them
/// (`None` for a Memcached command).
pub fn parse_command_with_argv(
    buf: &mut BytesMut,
) -> Result<Option<(Command, Option<RawArgv>)>, String> {
    let mut argv = None;
    let res = parse_command_inner(buf, &mut Some(&mut argv));
    res.map(|c| c.map(|c| (c, argv)))
}

pub fn parse_command(buf: &mut BytesMut) -> Result<Option<Command>, String> {
    parse_command_inner(buf, &mut None)
}

fn parse_command_inner(
    buf: &mut BytesMut,
    argv_out: &mut Option<&mut Option<RawArgv>>,
) -> Result<Option<Command>, String> {
    // Frames that carry no command (blank inline lines, `*0`, `*-1`) are
    // consumed here in a loop rather than by recursing: a peer can send
    // millions of them for a byte or two each, which would overflow the stack.
    loop {
        if buf.is_empty() {
            return Ok(None);
        }
        let mut skipped = false;
        let parsed = if buf[0] == b'*' {
            parse_resp_array(buf, &mut skipped, argv_out)
        } else {
            match parse_memcached_storage_command(buf)? {
                Some(Some(cmd)) => Ok(Some(cmd)),
                Some(None) => Ok(None),
                None => parse_inline_command(buf, &mut skipped, argv_out),
            }
        };
        if !skipped {
            return parsed;
        }
    }
}

#[inline]
pub fn parse_decimal_bytes(bytes: &[u8]) -> Option<usize> {
    if bytes.is_empty() {
        return None;
    }
    let mut val: usize = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val.checked_mul(10)?.checked_add((b - b'0') as usize)?;
    }
    Some(val)
}

#[inline]
pub fn bytes_to_uppercase_ascii<'a>(
    bytes: &[u8],
    buf: &'a mut [u8; 64],
    heap: &'a mut String,
) -> &'a str {
    if bytes.len() <= 64 && bytes.is_ascii() {
        for (i, b) in bytes.iter().enumerate() {
            buf[i] = b.to_ascii_uppercase();
        }
        // All bytes are ASCII, so this never fails (and is a cheap scan of
        // at most 64 bytes).
        std::str::from_utf8(&buf[..bytes.len()]).unwrap_or_default()
    } else {
        *heap = String::from_utf8_lossy(bytes).to_uppercase();
        heap.as_str()
    }
}

pub static PROTO_MAX_BULK_LEN: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(512 * 1024 * 1024);

/// Command frames (or, for >16-argument commands, single arguments) up to
/// this size are copied out of the connection's read buffer into their own
/// allocation, so retained keys/values pin only their own bytes. Larger ones
/// stay zero-copy: the copy would cost more, and the pinned buffer is then
/// mostly the value itself.
pub const DETACH_FRAME_MAX: usize = 64 * 1024;

thread_local! {
    /// Set while parsing the server's own data (see `parse_command_trusted`).
    static TRUSTED_INPUT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[inline]
fn trusted_input() -> bool {
    TRUSTED_INPUT.with(std::cell::Cell::get)
}

/// [`parse_command`] for the server's own data: the AOF it replays and the
/// stream from its master. Like Redis, `proto-max-bulk-len` limits what
/// clients send, not these: they only hold what was accepted earlier, maybe
/// under a higher limit, and refusing them left a server unable to load its
/// own AOF (or follow its master) after the limit was lowered.
pub fn parse_command_trusted(buf: &mut BytesMut) -> Result<Option<Command>, String> {
    TRUSTED_INPUT.with(|t| t.set(true));
    let parsed = parse_command(buf);
    TRUSTED_INPUT.with(|t| t.set(false));
    parsed
}

#[cfg(test)]
thread_local! {
    /// Unit tests: a `proto-max-bulk-len` for this thread only, so a test
    /// of the limit doesn't fail parse tests running beside it.
    static TEST_PROTO_MAX_BULK_LEN: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

/// FAILOVER's arguments, checked as Redis checks them.
fn parse_failover(args: &[Bytes]) -> Result<Option<Command>, String> {
    if args.len() == 2 && args[1].eq_ignore_ascii_case(b"abort") {
        return Ok(Some(Command::Failover {
            abort: true,
            request: Default::default(),
        }));
    }
    let int = |b: &Bytes| -> Result<i64, String> {
        std::str::from_utf8(b)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| errors::NOT_INTEGER.to_string())
    };
    let mut request = crate::replication::FailoverRequest::default();
    let mut j = 1;
    while j < args.len() {
        let a = &args[j];
        if a.eq_ignore_ascii_case(b"timeout") && j + 1 < args.len() && request.timeout_ms == 0 {
            let ms = int(&args[j + 1])?;
            if ms <= 0 {
                return Err("FAILOVER timeout must be greater than 0".to_string());
            }
            request.timeout_ms = ms as u64;
            j += 2;
        } else if a.eq_ignore_ascii_case(b"to") && j + 2 < args.len() && request.target.is_none() {
            let port = int(&args[j + 2])?;
            let host = String::from_utf8_lossy(&args[j + 1]).into_owned();
            // An impossible port matches no replica (Redis's error).
            request.target = Some((host, u16::try_from(port).unwrap_or(0)));
            j += 3;
        } else if a.eq_ignore_ascii_case(b"force") && !request.force {
            request.force = true;
            j += 1;
        } else {
            return Err(errors::SYNTAX.to_string());
        }
    }
    Ok(Some(Command::Failover {
        abort: false,
        request,
    }))
}

/// A WAIT / WAITAOF timeout in milliseconds (0 = forever), checked as
/// Redis checks it: an integer, not negative, and not so large that adding
/// it to the current time overflows (a near-i64::MAX value used to block
/// the client for good instead of erroring).
fn parse_wait_timeout(arg: &[u8]) -> Result<u64, String> {
    let ms: i64 = std::str::from_utf8(arg)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    if ms < 0 {
        return Err("timeout is negative".to_string());
    }
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    if ms.checked_add(now_ms).is_none() {
        return Err("timeout is out of range".to_string());
    }
    Ok(ms as u64)
}

#[inline(always)]
pub fn get_proto_max_bulk_len() -> usize {
    #[cfg(test)]
    if let Some(v) = TEST_PROTO_MAX_BULK_LEN.with(|c| c.get()) {
        return v;
    }
    PROTO_MAX_BULK_LEN.load(Ordering::Relaxed)
}

pub fn set_proto_max_bulk_len(val: usize) {
    PROTO_MAX_BULK_LEN.store(val, Ordering::Relaxed);
}

/// Sets `skipped` instead of returning when the frame is an empty array.
fn parse_resp_array(
    buf: &mut BytesMut,
    skipped: &mut bool,
    argv_out: &mut Option<&mut Option<RawArgv>>,
) -> Result<Option<Command>, String> {
    let (newline_pos, advance_len) = match find_newline(buf) {
        Some(res) => res,
        None => {
            if buf.len() > 64 * 1024 {
                return Err("Protocol error: too big mbulk count string".to_string());
            }
            return Ok(None);
        }
    };

    let line = &buf[1..newline_pos];
    if line.starts_with(b"-") {
        buf.advance(advance_len);
        *skipped = true;
        return Ok(None);
    }
    let num_args: usize = match parse_decimal_bytes(line) {
        Some(n) => {
            if n > 1024 * 1024 {
                return Err("Protocol error: invalid multibulk length".to_string());
            }
            n
        }
        None => return Err("Protocol error: invalid multibulk length".to_string()),
    };
    if num_args == 0 {
        buf.advance(advance_len);
        *skipped = true;
        return Ok(None);
    }

    // First check if the full frame is present before consuming any bytes from buf
    let mut scan_cursor = advance_len;
    let mut offsets = [(0usize, 0usize); 16];
    let is_small = num_args <= 16;

    #[allow(clippy::needless_range_loop)]
    for i in 0..num_args {
        if scan_cursor >= buf.len() {
            return Ok(None);
        }
        if buf[scan_cursor] != b'$' {
            return Err(format!(
                "Protocol error: expected '$', got '{}'",
                buf[scan_cursor] as char
            ));
        }

        let (next_crlf, next_advance) = match find_newline_at(buf, scan_cursor) {
            Some(res) => res,
            None => {
                if buf.len() - scan_cursor > 64 * 1024 {
                    return Err("Protocol error: too big bulk count string".to_string());
                }
                return Ok(None);
            }
        };

        let len_str = &buf[scan_cursor + 1..next_crlf];
        if len_str.starts_with(b"-") {
            return Err("Protocol error: invalid bulk length".to_string());
        }
        let arg_len: usize = match parse_decimal_bytes(len_str) {
            Some(len) => len,
            None => return Err("Protocol error: invalid bulk length".to_string()),
        };

        if arg_len > get_proto_max_bulk_len() && !trusted_input() {
            return Err("Protocol error: invalid bulk length".to_string());
        }

        let data_start = scan_cursor + next_advance;
        // Trusted input (the AOF, the master's stream) skips the length
        // limit above, so a corrupt length can be near usize::MAX.
        let Some(data_end) = data_start
            .checked_add(arg_len)
            .filter(|end| end.checked_add(2).is_some())
        else {
            return Err("Protocol error: invalid bulk length".to_string());
        };

        if data_end + 2 > buf.len() {
            return Ok(None);
        }

        if &buf[data_end..data_end + 2] != b"\r\n" {
            return Err("Protocol error: invalid CRLF in request".to_string());
        }

        if is_small {
            offsets[i] = (data_start, arg_len);
        }

        scan_cursor = data_end + 2;
    }

    if is_small {
        // Arguments are sliced out of `frame`; any key or value the table
        // keeps holds the frame's whole backing allocation alive. A slice of
        // the shared read buffer would pin all of it (128 KB+), so a few
        // surviving keys could keep every buffer ever read resident and
        // invisible to `maxmemory`. Copy frames up to DETACH_FRAME_MAX into
        // their own allocation instead. Plain GET never retains its argument,
        // so it keeps the zero-copy slice.
        let is_get = num_args == 2
            && offsets[0].1 == 3
            && buf[offsets[0].0..offsets[0].0 + 3].eq_ignore_ascii_case(b"GET");
        let frame = if !is_get && scan_cursor <= DETACH_FRAME_MAX {
            let f = Bytes::copy_from_slice(&buf[..scan_cursor]);
            buf.advance(scan_cursor);
            f
        } else {
            buf.split_to(scan_cursor).freeze()
        };
        if let Some(out) = argv_out {
            **out = Some(RawArgv::Frame(frame.clone()));
        }
        if num_args > 0 {
            let (cmd_start, cmd_len) = offsets[0];
            let cmd_bytes = &frame[cmd_start..cmd_start + cmd_len];
            match cmd_len {
                3 => {
                    if cmd_bytes.eq_ignore_ascii_case(b"GET") && num_args == 2 {
                        let (k_start, k_len) = offsets[1];
                        return Ok(Some(Command::Get(frame.slice(k_start..k_start + k_len))));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"SET") && num_args == 3 {
                        let (k_start, k_len) = offsets[1];
                        let (v_start, v_len) = offsets[2];
                        return Ok(Some(Command::Set {
                            key: frame.slice(k_start..k_start + k_len),
                            value: frame.slice(v_start..v_start + v_len),
                            expire_in: None,
                            condition: SetCondition::None,
                            get: false,
                            keepttl: false,
                            past_expired: false,
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"DEL") && num_args >= 2 {
                        let (k_start, k_len) = offsets[1];
                        if num_args == 2 {
                            return Ok(Some(Command::Del(smallvec![
                                frame.slice(k_start..k_start + k_len),
                            ])));
                        }
                        let mut keys = SmallVec::with_capacity(num_args - 1);
                        for &(k_s, k_l) in &offsets[1..num_args] {
                            keys.push(frame.slice(k_s..k_s + k_l));
                        }
                        return Ok(Some(Command::Del(keys)));
                    }
                }
                4 => {
                    if cmd_bytes.eq_ignore_ascii_case(b"INCR") && num_args == 2 {
                        let (k_start, k_len) = offsets[1];
                        return Ok(Some(Command::IncrBy(
                            frame.slice(k_start..k_start + k_len),
                            1,
                            IncrName::Incr,
                        )));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"HGET") && num_args == 3 {
                        let (k_start, k_len) = offsets[1];
                        let (f_start, f_len) = offsets[2];
                        return Ok(Some(Command::Hget {
                            key: frame.slice(k_start..k_start + k_len),
                            field: frame.slice(f_start..f_start + f_len),
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"HSET") && num_args == 4 {
                        let (k_start, k_len) = offsets[1];
                        let (f_start, f_len) = offsets[2];
                        let (v_start, v_len) = offsets[3];
                        return Ok(Some(Command::Hset {
                            key: frame.slice(k_start..k_start + k_len),
                            fields: smallvec![(
                                frame.slice(f_start..f_start + f_len),
                                frame.slice(v_start..v_start + v_len),
                            )],
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"SADD") && num_args == 3 {
                        let (k_start, k_len) = offsets[1];
                        let (m_start, m_len) = offsets[2];
                        return Ok(Some(Command::Sadd {
                            key: frame.slice(k_start..k_start + k_len),
                            members: smallvec![frame.slice(m_start..m_start + m_len)],
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"LPOP") && num_args == 2 {
                        let (k_start, k_len) = offsets[1];
                        return Ok(Some(Command::Lpop {
                            key: frame.slice(k_start..k_start + k_len),
                            count: None,
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"ZADD") && num_args == 4 {
                        let (k_start, k_len) = offsets[1];
                        let (s_start, s_len) = offsets[2];
                        let (m_start, m_len) = offsets[3];
                        if let Ok(score_str) = std::str::from_utf8(&frame[s_start..s_start + s_len])
                            && let Some(score) = parse_redis_f64(score_str)
                        {
                            return Ok(Some(Command::Zadd {
                                key: frame.slice(k_start..k_start + k_len),
                                elements: smallvec![(score, frame.slice(m_start..m_start + m_len))],
                                flags: crate::table::ZAddFlags::default(),
                            }));
                        }
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"HDEL") && num_args >= 3 {
                        let (k_start, k_len) = offsets[1];
                        let mut items = SmallVec::with_capacity(num_args - 2);
                        for &(s, l) in &offsets[2..num_args] {
                            items.push(frame.slice(s..s + l));
                        }
                        return Ok(Some(Command::Hdel {
                            key: frame.slice(k_start..k_start + k_len),
                            fields: items,
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"SREM") && num_args >= 3 {
                        let (k_start, k_len) = offsets[1];
                        let mut items = SmallVec::with_capacity(num_args - 2);
                        for &(s, l) in &offsets[2..num_args] {
                            items.push(frame.slice(s..s + l));
                        }
                        return Ok(Some(Command::Srem {
                            key: frame.slice(k_start..k_start + k_len),
                            members: items,
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"ZREM") && num_args >= 3 {
                        let (k_start, k_len) = offsets[1];
                        let mut items = SmallVec::with_capacity(num_args - 2);
                        for &(s, l) in &offsets[2..num_args] {
                            items.push(frame.slice(s..s + l));
                        }
                        return Ok(Some(Command::Zrem {
                            key: frame.slice(k_start..k_start + k_len),
                            members: items,
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"RPOP") && num_args == 2 {
                        let (k_start, k_len) = offsets[1];
                        return Ok(Some(Command::Rpop {
                            key: frame.slice(k_start..k_start + k_len),
                            count: None,
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"SPOP") && num_args == 2 {
                        let (k_start, k_len) = offsets[1];
                        return Ok(Some(Command::Spop {
                            key: frame.slice(k_start..k_start + k_len),
                            count: None,
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"PING") && num_args == 1 {
                        return Ok(Some(Command::Ping(None)));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"MGET") && num_args >= 2 {
                        let mut keys = Vec::with_capacity(num_args - 1);
                        for &(k_s, k_l) in &offsets[1..num_args] {
                            keys.push(frame.slice(k_s..k_s + k_l));
                        }
                        return Ok(Some(Command::Mget(keys)));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"MSET")
                        && num_args >= 3
                        && (num_args - 1).is_multiple_of(2)
                    {
                        let num_pairs = (num_args - 1) / 2;
                        let mut pairs = Vec::with_capacity(num_pairs);
                        for p in 0..num_pairs {
                            let (k_start, k_len) = offsets[1 + p * 2];
                            let (v_start, v_len) = offsets[2 + p * 2];
                            pairs.push((
                                frame.slice(k_start..k_start + k_len),
                                frame.slice(v_start..v_start + v_len),
                            ));
                        }
                        return Ok(Some(Command::Mset(pairs)));
                    }
                }
                5 => {
                    if cmd_bytes.eq_ignore_ascii_case(b"TOUCH") && num_args >= 2 {
                        let mut keys = SmallVec::with_capacity(num_args - 1);
                        for &(k_s, k_l) in &offsets[1..num_args] {
                            keys.push(frame.slice(k_s..k_s + k_l));
                        }
                        return Ok(Some(Command::Touch(keys)));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"RPUSH") && num_args >= 3 {
                        let (k_start, k_len) = offsets[1];
                        let mut values = SmallVec::with_capacity(num_args - 2);
                        for &(v_s, v_l) in &offsets[2..num_args] {
                            values.push(frame.slice(v_s..v_s + v_l));
                        }
                        return Ok(Some(Command::Rpush {
                            key: frame.slice(k_start..k_start + k_len),
                            values,
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"LPUSH") && num_args == 3 {
                        let (k_start, k_len) = offsets[1];
                        let (v_start, v_len) = offsets[2];
                        return Ok(Some(Command::Lpush {
                            key: frame.slice(k_start..k_start + k_len),
                            values: smallvec![frame.slice(v_start..v_start + v_len)],
                        }));
                    }
                }
                6 => {
                    if cmd_bytes.eq_ignore_ascii_case(b"EXISTS") && num_args >= 2 {
                        let (k_start, k_len) = offsets[1];
                        if num_args == 2 {
                            return Ok(Some(Command::Exists(smallvec![
                                frame.slice(k_start..k_start + k_len),
                            ])));
                        }
                        let mut keys = SmallVec::with_capacity(num_args - 1);
                        for &(k_s, k_l) in &offsets[1..num_args] {
                            keys.push(frame.slice(k_s..k_s + k_l));
                        }
                        return Ok(Some(Command::Exists(keys)));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"LRANGE")
                        && num_args == 4
                        && let (Some(start), Some(stop)) = (
                            crate::table::RudisTable::parse_i64_bytes(
                                &frame[offsets[2].0..offsets[2].0 + offsets[2].1],
                            ),
                            crate::table::RudisTable::parse_i64_bytes(
                                &frame[offsets[3].0..offsets[3].0 + offsets[3].1],
                            ),
                        )
                    {
                        let (k_start, k_len) = offsets[1];
                        return Ok(Some(Command::Lrange {
                            key: frame.slice(k_start..k_start + k_len),
                            start,
                            stop,
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"ZRANGE")
                        && num_args == 4
                        && let (Some(start), Some(stop)) = (
                            crate::table::RudisTable::parse_i64_bytes(
                                &frame[offsets[2].0..offsets[2].0 + offsets[2].1],
                            ),
                            crate::table::RudisTable::parse_i64_bytes(
                                &frame[offsets[3].0..offsets[3].0 + offsets[3].1],
                            ),
                        )
                    {
                        let (k_start, k_len) = offsets[1];
                        return Ok(Some(Command::Zrange {
                            key: frame.slice(k_start..k_start + k_len),
                            opts: crate::table::ZRangeOpts {
                                start,
                                stop,
                                ..Default::default()
                            },
                        }));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"UNLINK") && num_args >= 2 {
                        let (k_start, k_len) = offsets[1];
                        if num_args == 2 {
                            return Ok(Some(Command::Unlink(smallvec![
                                frame.slice(k_start..k_start + k_len),
                            ])));
                        }
                        let mut keys = SmallVec::with_capacity(num_args - 1);
                        for &(k_s, k_l) in &offsets[1..num_args] {
                            keys.push(frame.slice(k_s..k_s + k_l));
                        }
                        return Ok(Some(Command::Unlink(keys)));
                    }
                }
                7 => {
                    if cmd_bytes.eq_ignore_ascii_case(b"ZPOPMIN") && num_args == 2 {
                        let (k_start, k_len) = offsets[1];
                        return Ok(Some(Command::Zpopmin {
                            key: frame.slice(k_start..k_start + k_len),
                            count: None,
                        }));
                    }
                }
                8 => {
                    if cmd_bytes.eq_ignore_ascii_case(b"READONLY") && num_args == 1 {
                        return Ok(Some(Command::Readonly));
                    }
                }
                9 => {
                    if cmd_bytes.eq_ignore_ascii_case(b"READWRITE") && num_args == 1 {
                        return Ok(Some(Command::Readwrite));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"SISMEMBER") && num_args == 3 {
                        let (k_start, k_len) = offsets[1];
                        let (m_start, m_len) = offsets[2];
                        return Ok(Some(Command::Sismember {
                            key: frame.slice(k_start..k_start + k_len),
                            member: frame.slice(m_start..m_start + m_len),
                        }));
                    }
                }
                _ => {}
            }
        }
        let mut args = Vec::with_capacity(num_args);
        for &(start, len) in offsets.iter().take(num_args) {
            args.push(frame.slice(start..start + len));
        }
        build_command(args)
    } else {
        buf.advance(advance_len); // Consume "*N\r\n"
        let mut args = Vec::with_capacity(num_args);

        for _ in 0..num_args {
            let (header_crlf, next_advance) = find_newline(buf).unwrap();
            let arg_len: usize = parse_decimal_bytes(&buf[1..header_crlf]).unwrap_or(0);

            buf.advance(next_advance); // Consume "$len\r\n"
            // See DETACH_FRAME_MAX: small arguments get their own allocation
            // so a retained one doesn't pin the shared read buffer.
            let data = if arg_len <= DETACH_FRAME_MAX {
                let d = Bytes::copy_from_slice(&buf[..arg_len]);
                buf.advance(arg_len);
                d
            } else {
                buf.split_to(arg_len).freeze()
            };
            buf.advance(2); // Consume "\r\n"
            args.push(data);
        }

        if let Some(out) = argv_out {
            **out = Some(RawArgv::Args(args.clone()));
        }
        build_command(args)
    }
}

fn split_inline_args(line: &[u8]) -> Result<Vec<Bytes>, String> {
    let mut args = Vec::new();
    let mut p = line;
    while !p.is_empty() {
        while !p.is_empty() && (p[0] == b' ' || p[0] == b'\t' || p[0] == b'\r' || p[0] == b'\n') {
            p = &p[1..];
        }
        if p.is_empty() {
            break;
        }
        let in_quote = p[0] == b'"' || p[0] == b'\'';
        if in_quote {
            let quote_char = p[0];
            p = &p[1..];
            let mut arg = Vec::new();
            let mut closed = false;
            while !p.is_empty() {
                if p[0] == b'\\' {
                    if p.len() > 1 {
                        if quote_char == b'"' {
                            match p[1] {
                                b'n' => arg.push(b'\n'),
                                b'r' => arg.push(b'\r'),
                                b't' => arg.push(b'\t'),
                                b'b' => arg.push(b'\x08'),
                                b'a' => arg.push(b'\x07'),
                                b'x' if p.len() > 3 => {
                                    if let Ok(b) = u8::from_str_radix(
                                        std::str::from_utf8(&p[2..4]).unwrap_or(""),
                                        16,
                                    ) {
                                        arg.push(b);
                                        p = &p[4..];
                                        continue;
                                    }
                                }
                                other => arg.push(other),
                            }
                        } else {
                            arg.push(p[1]);
                        }
                        p = &p[2..];
                        continue;
                    }
                    return Err("Protocol error: unbalanced quotes in request".to_string());
                } else if p[0] == quote_char {
                    p = &p[1..];
                    closed = true;
                    break;
                }
                arg.push(p[0]);
                p = &p[1..];
            }
            if !closed {
                return Err("Protocol error: unbalanced quotes in request".to_string());
            }
            if !p.is_empty() && p[0] != b' ' && p[0] != b'\t' && p[0] != b'\r' && p[0] != b'\n' {
                return Err("Protocol error: unbalanced quotes in request".to_string());
            }
            args.push(Bytes::from(arg));
        } else {
            let mut arg = Vec::new();
            while !p.is_empty() && p[0] != b' ' && p[0] != b'\t' && p[0] != b'\r' && p[0] != b'\n' {
                if p[0] == b'"' || p[0] == b'\'' {
                    return Err("Protocol error: unbalanced quotes in request".to_string());
                }
                arg.push(p[0]);
                p = &p[1..];
            }
            args.push(Bytes::from(arg));
        }
    }
    Ok(args)
}

/// Sets `skipped` instead of returning when the line is blank.
fn parse_inline_command(
    buf: &mut BytesMut,
    skipped: &mut bool,
    argv_out: &mut Option<&mut Option<RawArgv>>,
) -> Result<Option<Command>, String> {
    let (line_end, advance_len) = match find_newline(buf) {
        Some(res) => res,
        None => {
            if buf.len() > 64 * 1024 {
                return Err("Protocol error: too big inline request".to_string());
            }
            return Ok(None);
        }
    };

    let line = &buf[..line_end];
    let parts = split_inline_args(line)?;
    buf.advance(advance_len);

    if parts.is_empty() {
        *skipped = true;
        return Ok(None);
    }

    if let Some(out) = argv_out {
        **out = Some(RawArgv::Args(parts.clone()));
    }
    build_command(parts)
}

/// Returns the `count` arguments starting at `start` for a RediSearch-style
/// `<KEYWORD> <count> arg...` option. The count is client-supplied, so it is
/// validated against the arguments actually present (never looped over
/// blindly); `start` may already be past the end of `args`.
fn counted_args<'a>(
    args: &'a [Bytes],
    start: usize,
    count: usize,
    keyword: &str,
) -> Result<&'a [Bytes], String> {
    if count > args.len().saturating_sub(start) {
        return Err(format!(
            "Bad arguments for {keyword}: Expected an argument, but none provided"
        ));
    }
    Ok(args.get(start..start + count).unwrap_or_default())
}

/// Field name with an optional leading `@` removed (FT.AGGREGATE syntax).
fn strip_field_sigil(arg: &Bytes) -> String {
    let f = String::from_utf8_lossy(arg);
    f.strip_prefix('@').unwrap_or(&f).to_string()
}

/// Parses the name/value pairs of an FT.* `PARAMS <count> name value ...`
/// option starting at `start` (an odd count ignores the trailing argument).
/// Returns how many arguments were consumed.
fn parse_ft_params(
    args: &[Bytes],
    start: usize,
    count: usize,
    params: &mut std::collections::HashMap<String, Vec<u8>>,
) -> Result<usize, String> {
    let pairs = counted_args(args, start, count / 2 * 2, "PARAMS")?;
    for [k, v] in pairs.as_chunks::<2>().0 {
        params.insert(String::from_utf8_lossy(k).to_string(), v.to_vec());
    }
    Ok(pairs.len())
}

fn parse_lmovem_trailer(args: &[Bytes]) -> Result<(LmovemMode, usize, LmovemOrdering), String> {
    if args.is_empty() {
        return Ok((LmovemMode::Count, 1, LmovemOrdering::Bulk));
    }
    if args.len() != 3 {
        return Err(errors::SYNTAX.to_string());
    }
    let mode_str = UpperArg::new(&args[0]);
    let mode = match mode_str.as_str() {
        "COUNT" => LmovemMode::Count,
        "EXACTLY" => LmovemMode::Exactly,
        _ => return Err(errors::SYNTAX.to_string()),
    };
    let count_str =
        std::str::from_utf8(&args[1]).map_err(|_| "count should be greater than 0".to_string())?;
    let count_num: i64 = count_str
        .parse()
        .map_err(|_| "count should be greater than 0".to_string())?;
    if count_num <= 0 {
        return Err("count should be greater than 0".to_string());
    }
    let order_str = UpperArg::new(&args[2]);
    let ordering = match order_str.as_str() {
        "OBO" => LmovemOrdering::Obo,
        "BULK" => LmovemOrdering::Bulk,
        _ => return Err(errors::SYNTAX.to_string()),
    };
    Ok((mode, count_num as usize, ordering))
}

// On in this crate's unit tests, which exercise every parser.
static EXPERIMENTAL_COMMANDS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(cfg!(test));

/// Enables the experimental command families (`enable-experimental-commands`).
pub fn set_experimental_commands(enabled: bool) {
    EXPERIMENTAL_COMMANDS.store(enabled, Ordering::Relaxed);
}

pub fn experimental_commands_enabled() -> bool {
    EXPERIMENTAL_COMMANDS.load(Ordering::Relaxed)
}

/// Command families that are off unless `enable-experimental-commands` is
/// set. They are not Redis/Valkey commands, and apart from JSON.,
/// SEMANTIC., BF., CF., CMS., TOPK. and CRDT. most of their writes are
/// neither written to the AOF nor replicated, so a restart or failover silently
/// loses that data and replicas never see it. MCP./XDP. also expose tool
/// calls and packet-filter control.
const EXPERIMENTAL_PREFIXES: &[&str] = &[
    "JSON.",
    "BF.",
    "CF.",
    "CMS.",
    "TOPK.",
    "FT.",
    "SEMANTIC.",
    "CRDT.",
    "LLM.",
    "MCP.",
    "XDP.",
];

/// `name` must be upper case.
pub fn is_experimental_command_name(name: &str) -> bool {
    EXPERIMENTAL_PREFIXES.iter().any(|p| name.starts_with(p))
}

/// Most elements a negative (repeating) `SRANDMEMBER`/`HRANDFIELD`/`ZRANDMEMBER`/
/// `VRANDMEMBER` count may ask for. Redis streams such replies; rudis builds them in
/// memory first, so a count near -i64::MAX hung the shard or exhausted memory.
pub const MAX_RANDOM_REPEATS: i64 = 1 << 20;

/// Parses the `count` of the `*RANDMEMBER`/`HRANDFIELD` family.
fn parse_random_count(arg: &[u8]) -> Result<i64, String> {
    let c: i64 = std::str::from_utf8(arg)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| errors::NOT_INTEGER.to_string())?;
    if c < -MAX_RANDOM_REPEATS {
        return Err("value is out of range".to_string());
    }
    Ok(c)
}

/// An argument upper-cased for matching keywords, without allocating for
/// short ASCII ones (every option name): `UpperArg::new(&args[i])` matches
/// as `UpperArg::new(&args[i])` did.
pub struct UpperArg {
    buf: [u8; 32],
    len: u8,
    heap: Option<String>,
}

impl UpperArg {
    #[inline]
    pub fn new(arg: &[u8]) -> Self {
        let mut u = UpperArg {
            buf: [0; 32],
            len: 0,
            heap: None,
        };
        if arg.len() <= 32 && arg.is_ascii() {
            for (d, s) in u.buf.iter_mut().zip(arg) {
                *d = s.to_ascii_uppercase();
            }
            u.len = arg.len() as u8;
        } else {
            u.heap = Some(String::from_utf8_lossy(arg).to_uppercase());
        }
        u
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        match &self.heap {
            Some(h) => h,
            // ASCII by construction.
            None => std::str::from_utf8(&self.buf[..self.len as usize]).unwrap_or_default(),
        }
    }
}

impl std::ops::Deref for UpperArg {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl std::fmt::Display for UpperArg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl PartialEq<&str> for UpperArg {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<str> for UpperArg {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

/// Redis's arity error for command (or `container|sub`) `cmd`.
#[cold]
fn arity_error(cmd: &str) -> String {
    format!("wrong number of arguments for '{cmd}' command")
}

/// Fails with the arity error unless there are exactly `n` arguments
/// (command name included).
#[inline]
fn arity_exact(args: &[Bytes], n: usize, cmd: &str) -> Result<(), String> {
    if args.len() == n {
        Ok(())
    } else {
        Err(arity_error(cmd))
    }
}

/// Fails with the arity error unless there are at least `n` arguments
/// (command name included).
#[inline]
fn arity_min(args: &[Bytes], n: usize, cmd: &str) -> Result<(), String> {
    if args.len() >= n {
        Ok(())
    } else {
        Err(arity_error(cmd))
    }
}

mod parse;
mod spec;
pub use spec::CmdSpec;

pub fn build_command(mut args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.is_empty() {
        return Ok(None);
    }

    let mut cmd_buf = [0u8; 64];
    let mut cmd_heap = String::new();
    let cmd_name = bytes_to_uppercase_ascii(&args[0], &mut cmd_buf, &mut cmd_heap);

    // No core command has a '.', so this costs one byte scan on the hot path.
    if cmd_name.as_bytes().contains(&b'.')
        && !experimental_commands_enabled()
        && is_experimental_command_name(cmd_name)
    {
        return Ok(Some(Command::Unknown(
            String::from_utf8_lossy(&args[0]).into_owned(),
        )));
    }

    match cmd_name {
        "AUTH" => parse::connection::parse_auth(args),
        "ACL" => parse::server::parse_acl(args),
        "GET" => {
            arity_exact(&args, 2, "get")?;
            Ok(Some(Command::Get(args[1].clone())))
        }
        "GETEX" => parse::string::parse_getex(args),
        "SET" | "PUT" => parse::string::parse_set(args),
        "MGET" => {
            arity_min(&args, 2, "mget")?;
            args.remove(0);
            Ok(Some(Command::Mget(args)))
        }
        "MSET" => parse::string::parse_mset(args),
        "MSETEX" => parse::string::parse_msetex(args),
        "LCS" => parse::string::parse_lcs(args),
        "DEL" | "DELETE" | "UNLINK" => parse::keys::parse_del(cmd_name, args),
        "READONLY" => Ok(Some(Command::Readonly)),
        "READWRITE" => Ok(Some(Command::Readwrite)),
        "WAIT" => parse::keys::parse_wait(args),
        "WAITAOF" => parse::keys::parse_waitaof(args),
        "OBJECT" => parse::keys::parse_object(args),
        "EXISTS" => {
            arity_min(&args, 2, "exists")?;
            args.remove(0);
            Ok(Some(Command::Exists(SmallVec::from_vec(args))))
        }
        "INCR" => parse::string::parse_incr(args),
        "DECR" => parse::string::parse_decr(args),
        "INCRBY" => parse::string::parse_incrby(args),
        "DECRBY" => parse::string::parse_decrby(args),
        "EXPIRE" => parse::keys::parse_expire(args),
        "PEXPIRE" => parse::keys::parse_pexpire(args),
        "PERSIST" => {
            arity_min(&args, 2, "persist")?;
            Ok(Some(Command::Persist(args[1].clone())))
        }
        "TTL" => {
            arity_min(&args, 2, "ttl")?;
            Ok(Some(Command::Ttl(args[1].clone(), false)))
        }
        "PTTL" => {
            arity_min(&args, 2, "pttl")?;
            Ok(Some(Command::Ttl(args[1].clone(), true)))
        }
        "PING" => parse::connection::parse_ping(args),
        "CLUSTER" => parse::cluster::parse_cluster(args),
        "ASKING" => Ok(Some(Command::Asking)),
        "MIGRATE" => parse::keys::parse_migrate(args),
        "CLIENT" => parse::connection::parse_client(args),

        "HSET" => parse::hash::parse_hset(args),
        "HIMPORT" => parse_himport(&args).map(Some),
        "HSETNX" => {
            arity_exact(&args, 4, "hsetnx")?;
            Ok(Some(Command::Hsetnx {
                key: args[1].clone(),
                field: args[2].clone(),
                value: args[3].clone(),
            }))
        }
        "HMSET" => parse::hash::parse_hmset(args),
        "HGET" => {
            arity_exact(&args, 3, "hget")?;
            Ok(Some(Command::Hget {
                key: args[1].clone(),
                field: args[2].clone(),
            }))
        }
        "HMGET" => {
            arity_min(&args, 3, "hmget")?;
            Ok(Some(Command::Hmget {
                key: args[1].clone(),
                fields: args[2..].to_vec(),
            }))
        }
        "HDEL" => {
            arity_min(&args, 3, "hdel")?;
            Ok(Some(Command::Hdel {
                key: args[1].clone(),
                fields: SmallVec::from_vec(args[2..].to_vec()),
            }))
        }
        "HEXISTS" => {
            arity_exact(&args, 3, "hexists")?;
            Ok(Some(Command::Hexists {
                key: args[1].clone(),
                field: args[2].clone(),
            }))
        }
        "HLEN" => {
            arity_exact(&args, 2, "hlen")?;
            Ok(Some(Command::Hlen(args[1].clone())))
        }
        "HGETALL" => {
            arity_exact(&args, 2, "hgetall")?;
            Ok(Some(Command::Hgetall(args[1].clone())))
        }
        "HKEYS" => {
            arity_exact(&args, 2, "hkeys")?;
            Ok(Some(Command::Hkeys(args[1].clone())))
        }
        "HVALS" => {
            arity_exact(&args, 2, "hvals")?;
            Ok(Some(Command::Hvals(args[1].clone())))
        }
        "HSTRLEN" => {
            arity_exact(&args, 3, "hstrlen")?;
            Ok(Some(Command::Hstrlen {
                key: args[1].clone(),
                field: args[2].clone(),
            }))
        }
        "HGETDEL" => parse::hash::parse_hgetdel(args),
        "LPUSH" => {
            arity_min(&args, 3, "lpush")?;
            Ok(Some(Command::Lpush {
                key: args[1].clone(),
                values: args[2..].iter().cloned().collect(),
            }))
        }
        "RPUSH" => {
            arity_min(&args, 3, "rpush")?;
            Ok(Some(Command::Rpush {
                key: args[1].clone(),
                values: args[2..].iter().cloned().collect(),
            }))
        }
        "LPUSHX" => {
            arity_min(&args, 3, "lpushx")?;
            Ok(Some(Command::Lpushx {
                key: args[1].clone(),
                values: args[2..].to_vec(),
            }))
        }
        "RPUSHX" => {
            arity_min(&args, 3, "rpushx")?;
            Ok(Some(Command::Rpushx {
                key: args[1].clone(),
                values: args[2..].to_vec(),
            }))
        }
        "LPOP" => parse::list::parse_lpop(args),
        "RPOP" => parse::list::parse_rpop(args),
        "LRANGE" => parse::list::parse_lrange(args),
        "LLEN" => {
            arity_exact(&args, 2, "llen")?;
            Ok(Some(Command::Llen(args[1].clone())))
        }
        "LINDEX" => parse::list::parse_lindex(args),
        "BLPOP" => parse::list::parse_blpop(args),
        "BRPOP" => parse::list::parse_brpop(args),
        "LMPOP" => parse::list::parse_lmpop(args),
        "BLMPOP" => parse::list::parse_blmpop(args),
        "SADD" => {
            arity_min(&args, 3, "sadd")?;
            Ok(Some(Command::Sadd {
                key: args[1].clone(),
                members: SmallVec::from_vec(args[2..].to_vec()),
            }))
        }
        "SREM" => {
            arity_min(&args, 3, "srem")?;
            Ok(Some(Command::Srem {
                key: args[1].clone(),
                members: SmallVec::from_vec(args[2..].to_vec()),
            }))
        }
        "SMEMBERS" => {
            arity_exact(&args, 2, "smembers")?;
            Ok(Some(Command::Smembers(args[1].clone())))
        }
        "SISMEMBER" => {
            arity_exact(&args, 3, "sismember")?;
            Ok(Some(Command::Sismember {
                key: args[1].clone(),
                member: args[2].clone(),
            }))
        }
        "SCARD" => {
            arity_exact(&args, 2, "scard")?;
            Ok(Some(Command::Scard(args[1].clone())))
        }
        "SPOP" => parse::set::parse_spop(args),
        "SINTER" => {
            arity_min(&args, 2, "sinter")?;
            Ok(Some(Command::Sinter(args[1..].to_vec())))
        }
        "SUNION" => {
            arity_min(&args, 2, "sunion")?;
            Ok(Some(Command::Sunion(args[1..].to_vec())))
        }
        "SDIFF" => {
            arity_min(&args, 2, "sdiff")?;
            Ok(Some(Command::Sdiff(args[1..].to_vec())))
        }
        "SINTERSTORE" => {
            arity_min(&args, 3, "sinterstore")?;
            Ok(Some(Command::Sinterstore {
                destination: args[1].clone(),
                keys: args[2..].to_vec(),
            }))
        }
        "SUNIONSTORE" => {
            arity_min(&args, 3, "sunionstore")?;
            Ok(Some(Command::Sunionstore {
                destination: args[1].clone(),
                keys: args[2..].to_vec(),
            }))
        }
        "SDIFFSTORE" => {
            arity_min(&args, 3, "sdiffstore")?;
            Ok(Some(Command::Sdiffstore {
                destination: args[1].clone(),
                keys: args[2..].to_vec(),
            }))
        }
        "SINTERCARD" | "SUNIONCARD" | "SDIFFCARD" => parse::set::parse_sintercard(cmd_name, args),
        "ZADD" => parse::zset::parse_zadd(args),
        "ZREM" => {
            arity_min(&args, 3, "zrem")?;
            Ok(Some(Command::Zrem {
                key: args[1].clone(),
                members: SmallVec::from_vec(args[2..].to_vec()),
            }))
        }
        "ZSCORE" => {
            arity_exact(&args, 3, "zscore")?;
            Ok(Some(Command::Zscore {
                key: args[1].clone(),
                member: args[2].clone(),
            }))
        }
        "ZCARD" => {
            arity_exact(&args, 2, "zcard")?;
            Ok(Some(Command::Zcard(args[1].clone())))
        }
        "ZRANK" => parse::zset::parse_zrank(args),
        "ZREVRANK" => parse::zset::parse_zrevrank(args),
        "ZCOUNT" => parse::zset::parse_zcount(args),
        "ZINCRBY" => parse::zset::parse_zincrby(args),
        "ZRANGE" => parse::zset::parse_zrange(args),
        "ZREVRANGE" => parse::zset::parse_zrevrange(args),
        "ZRANGEBYSCORE" => parse::zset::parse_zrangebyscore(args),
        "ZREVRANGEBYSCORE" => parse::zset::parse_zrevrangebyscore(args),
        "ZRANGEBYLEX" => parse::zset::parse_zrangebylex(args),
        "ZREVRANGEBYLEX" => parse::zset::parse_zrevrangebylex(args),
        "ZRANGESTORE" => parse::zset::parse_zrangestore(args),
        "ZPOPMIN" | "ZPOPMAX" => parse::zset::parse_zpopmin(cmd_name, args),
        "BZPOPMIN" | "BZPOPMAX" => parse::zset::parse_bzpopmin(cmd_name, args),
        "ZMPOP" => parse::zset::parse_zmpop(args),
        "BZMPOP" => parse::zset::parse_bzmpop(args),
        "ZUNIONSTORE" | "ZINTERSTORE" => parse::zset::parse_zunionstore(cmd_name, args),
        "ZDIFFSTORE" => parse::zset::parse_zdiffstore(args),
        "ZDIFF" => parse::zset::parse_zdiff(args),
        "ZUNION" | "ZINTER" => parse::zset::parse_zunion(cmd_name, args),
        "ZINTERCARD" => parse::zset::parse_zintercard(args),
        "TYPE" => {
            arity_exact(&args, 2, "type")?;
            Ok(Some(Command::Type(args[1].clone())))
        }
        "DBSIZE" => {
            arity_exact(&args, 1, "dbsize")?;
            Ok(Some(Command::Dbsize))
        }
        "SELECT" => parse::connection::parse_select(args),
        "SLOWLOG" => {
            let sub_args = if args.len() > 1 {
                args[1..].to_vec()
            } else {
                vec![Bytes::from_static(b"GET")]
            };
            Ok(Some(Command::Slowlog(sub_args)))
        }
        "COMMANDLOG" => Ok(Some(Command::Commandlog(args[1..].to_vec()))),
        "LOLWUT" => Ok(Some(Command::Lolwut(args[1..].to_vec()))),
        "SENTINEL" => Ok(Some(Command::Sentinel(args[1..].to_vec()))),
        "DEBUG" => Ok(Some(Command::Debug(args[1..].to_vec()))),
        "DIGEST" => {
            arity_exact(&args, 2, "digest")?;
            Ok(Some(Command::Digest(args[1].clone())))
        }
        "MEMORY" => parse::server::parse_memory(args),
        "DEFRAG" | "ACTIVE-DEFRAG" => Ok(Some(Command::Memory(MemorySubcommand::Defrag))),
        "MODULE" => {
            arity_min(&args, 2, "module")?;
            let sub = UpperArg::new(&args[1]);
            Ok(Some(Command::Unknown(format!("MODULE {}", sub))))
        }
        "HOTKEYS" => {
            arity_min(&args, 2, "hotkeys")?;
            Ok(Some(Command::Hotkeys(args[1..].to_vec())))
        }
        "MONITOR" => {
            arity_exact(&args, 1, "monitor")?;
            Ok(Some(Command::Monitor))
        }
        "EXPIREAT" => parse::keys::parse_expireat(args),
        "PEXPIREAT" => parse::keys::parse_pexpireat(args),
        "TOUCH" => {
            arity_min(&args, 2, "touch")?;
            args.remove(0);
            Ok(Some(Command::Touch(SmallVec::from_vec(args))))
        }
        "RENAME" => {
            arity_exact(&args, 3, "rename")?;
            Ok(Some(Command::Rename {
                key: args[1].clone(),
                newkey: args[2].clone(),
                nx: false,
            }))
        }
        "RENAMENX" => {
            arity_exact(&args, 3, "renamenx")?;
            Ok(Some(Command::Rename {
                key: args[1].clone(),
                newkey: args[2].clone(),
                nx: true,
            }))
        }
        "MOVE" => parse::keys::parse_move(args),
        "SWAPDB" => parse::server::parse_swapdb(args),
        "COPY" => parse::keys::parse_copy(args),
        "FLUSHDB" => Ok(Some(Command::Flushdb)),
        "FLUSHALL" => Ok(Some(Command::Flushall)),
        "SETNX" => {
            arity_exact(&args, 3, "setnx")?;
            Ok(Some(Command::Setnx {
                key: args[1].clone(),
                value: args[2].clone(),
            }))
        }
        "SETEX" => parse::string::parse_setex(args),
        "PSETEX" => parse::string::parse_psetex(args),
        "GETSET" => {
            arity_exact(&args, 3, "getset")?;
            Ok(Some(Command::Getset {
                key: args[1].clone(),
                value: args[2].clone(),
            }))
        }
        "GETDEL" => {
            arity_exact(&args, 2, "getdel")?;
            Ok(Some(Command::Getdel(args[1].clone())))
        }
        "APPEND" => {
            arity_exact(&args, 3, "append")?;
            Ok(Some(Command::Append {
                key: args[1].clone(),
                value: args[2].clone(),
            }))
        }
        "STRLEN" => {
            arity_exact(&args, 2, "strlen")?;
            Ok(Some(Command::Strlen(args[1].clone())))
        }
        "MSETNX" => parse::string::parse_msetnx(args),
        "SAVE" => Ok(Some(Command::Save)),
        "BGSAVE" => match args.len() {
            1 => Ok(Some(Command::Bgsave { schedule: false })),
            2 if args[1].eq_ignore_ascii_case(b"SCHEDULE") => {
                Ok(Some(Command::Bgsave { schedule: true }))
            }
            _ => Err(errors::SYNTAX.to_string()),
        },
        "BGREWRITEAOF" => Ok(Some(Command::Bgrewriteaof)),
        "LASTSAVE" => Ok(Some(Command::Lastsave)),
        "LATENCY" => parse::server::parse_latency(args),
        "COMMAND" => parse::server::parse_command(args),
        "INFO" => parse::server::parse_info(args),
        "REPLICAOF" | "SLAVEOF" => {
            arity_exact(&args, 3, "replicaof")?;
            Ok(Some(Command::Replicaof {
                host: args[1].clone(),
                port: args[2].clone(),
            }))
        }
        "FAILOVER" => parse_failover(&args),
        "PSYNC" => parse::server::parse_psync(args),
        "SYNC" => {
            arity_exact(&args, 1, "sync")?;
            Ok(Some(Command::Sync))
        }
        "TRIMSLOTS" => Ok(Some(Command::Trimslots(
            crate::asm::parse_trimslots(&args[1..])
                .map_err(|e| e.trim_start_matches("ERR ").to_string())?,
        ))),
        "REPLCONF" => {
            arity_min(&args, 2, "replconf")?;
            Ok(Some(Command::Replconf(args[1..].to_vec())))
        }
        "ROLE" => Ok(Some(Command::Role)),
        "EVAL" | "EVAL_RO" => parse::scripting::parse_eval(args),
        "EVALSHA" | "EVALSHA_RO" => parse::scripting::parse_evalsha(args),
        "SCRIPT" => parse::scripting::parse_script(args),
        "TIER" => parse::server::parse_tier(args),
        "DFLYCLUSTER" => parse::dragonfly::parse_dflycluster(args),
        "DFLY" => parse::dragonfly::parse_dfly(args),
        "DFLYMIGRATE" => parse::dragonfly::parse_dflymigrate(args),
        "STICK" => {
            arity_min(&args, 2, "stick")?;
            Ok(Some(Command::Stick(args[1..].to_vec())))
        }
        "UNSTICK" => {
            arity_min(&args, 2, "unstick")?;
            Ok(Some(Command::Unstick(args[1..].to_vec())))
        }
        "STICKY" => {
            arity_exact(&args, 2, "sticky")?;
            Ok(Some(Command::Sticky(args[1].clone())))
        }
        "DELEX" => parse::keys::parse_delex(args),
        "STATS" => Ok(Some(Command::MemcachedStats)),
        "VERSION" => Ok(Some(Command::MemcachedVersion)),
        "CONFIG" => parse::server::parse_config(args),
        "QUIT" => Ok(Some(Command::Quit)),
        "SHUTDOWN" => parse::server::parse_shutdown(args),
        "SUBSCRIBE" => {
            arity_min(&args, 2, "subscribe")?;
            Ok(Some(Command::Subscribe(args[1..].to_vec())))
        }
        "UNSUBSCRIBE" => Ok(Some(Command::Unsubscribe(args[1..].to_vec()))),
        "PSUBSCRIBE" => {
            arity_min(&args, 2, "psubscribe")?;
            Ok(Some(Command::Psubscribe(args[1..].to_vec())))
        }
        "PUNSUBSCRIBE" => Ok(Some(Command::Punsubscribe(args[1..].to_vec()))),
        "PUBLISH" => {
            arity_exact(&args, 3, "publish")?;
            Ok(Some(Command::Publish {
                channel: args[1].clone(),
                message: args[2].clone(),
            }))
        }
        "SPUBLISH" => {
            arity_exact(&args, 3, "spublish")?;
            Ok(Some(Command::Spublish {
                channel: args[1].clone(),
                message: args[2].clone(),
            }))
        }
        "SSUBSCRIBE" => {
            arity_min(&args, 2, "ssubscribe")?;
            Ok(Some(Command::Ssubscribe(args[1..].to_vec())))
        }
        "SUNSUBSCRIBE" => Ok(Some(Command::Sunsubscribe(args[1..].to_vec()))),
        "PUBSUB" => parse::pubsub::parse_pubsub(args),
        "KEYS" => {
            arity_exact(&args, 2, "keys")?;
            Ok(Some(Command::Keys(args[1].clone())))
        }
        "SCAN" => parse::keys::parse_scan(args),
        "RANDOMKEY" => {
            arity_exact(&args, 1, "randomkey")?;
            Ok(Some(Command::Randomkey))
        }
        "EXPIRETIME" => {
            arity_exact(&args, 2, "expiretime")?;
            Ok(Some(Command::Expiretime(args[1].clone(), false)))
        }
        "PEXPIRETIME" => {
            arity_exact(&args, 2, "pexpiretime")?;
            Ok(Some(Command::Expiretime(args[1].clone(), true)))
        }
        "MULTI" => {
            arity_exact(&args, 1, "multi")?;
            Ok(Some(Command::Multi))
        }
        "EXEC" => {
            arity_exact(&args, 1, "exec")?;
            Ok(Some(Command::Exec))
        }
        "DISCARD" => {
            arity_exact(&args, 1, "discard")?;
            Ok(Some(Command::Discard))
        }
        "WATCH" => {
            arity_min(&args, 2, "watch")?;
            Ok(Some(Command::Watch(args[1..].to_vec())))
        }
        "UNWATCH" => {
            arity_exact(&args, 1, "unwatch")?;
            Ok(Some(Command::Unwatch))
        }
        "SETBIT" => parse::bitmap::parse_setbit(args),
        "GETBIT" => parse::bitmap::parse_getbit(args),
        "BITCOUNT" => parse::bitmap::parse_bitcount(args),
        "BITPOS" => parse::bitmap::parse_bitpos(args),
        "BITFIELD" | "BITFIELD_RO" => parse::bitmap::parse_bitfield(cmd_name, args),
        "BITOP" => parse::bitmap::parse_bitop(args),
        "PFADD" => {
            arity_min(&args, 2, "pfadd")?;
            let key = args[1].clone();
            let elements = args[2..].to_vec();
            Ok(Some(Command::Pfadd { key, elements }))
        }
        "PFCOUNT" => {
            arity_min(&args, 2, "pfcount")?;
            let keys = args[1..].to_vec();
            Ok(Some(Command::Pfcount { keys }))
        }
        "PFMERGE" => {
            arity_min(&args, 2, "pfmerge")?;
            let destkey = args[1].clone();
            let srckeys = args[2..].to_vec();
            Ok(Some(Command::Pfmerge { destkey, srckeys }))
        }
        "PFSELFTEST" => Ok(Some(Command::Pfselftest)),
        "PFDEBUG" => parse::hyperloglog::parse_pfdebug(args),
        "DUMP" => {
            arity_exact(&args, 2, "dump")?;
            Ok(Some(Command::Dump(args[1].clone())))
        }
        cmd_name @ ("RESTORE" | "RESTORE-ASKING") => parse::keys::parse_restore(cmd_name, args),
        "XADD" => parse::stream::parse_xadd(args),
        "XLEN" => {
            arity_exact(&args, 2, "xlen")?;
            Ok(Some(Command::Xlen(args[1].clone())))
        }
        "XRANGE" => parse::stream::parse_xrange(args),
        "XREVRANGE" => parse::stream::parse_xrevrange(args),
        "XREAD" => parse::stream::parse_xread(args),
        "XDEL" => parse::stream::parse_xdel(args),
        "XTRIM" => parse::stream::parse_xtrim(args),
        "XCFGSET" => parse::keys::parse_xcfgset(args),
        "XSETID" => parse::stream::parse_xsetid(args),
        "XDELEX" => parse::keys::parse_xdelex(args),
        "XACKDEL" => parse::keys::parse_xackdel(args),
        "XIDMPRECORD" => parse::keys::parse_xidmprecord(args),
        "XGROUP" => parse::stream::parse_xgroup(args),
        "XREADGROUP" => parse::stream::parse_xreadgroup(args),
        "XNACK" => parse::keys::parse_xnack(args),
        "XACK" => parse::stream::parse_xack(args),
        "XPENDING" => parse::stream::parse_xpending(args),
        "HEXPIRE" | "HPEXPIRE" | "HEXPIREAT" | "HPEXPIREAT" => {
            parse::hash::parse_hexpire(cmd_name, args)
        }
        "HTTL" | "HPTTL" | "HEXPIRETIME" | "HPEXPIRETIME" => {
            parse::hash::parse_httl(cmd_name, args)
        }
        "HPERSIST" => parse::hash::parse_hpersist(args),
        "HGETEX" => parse::hash::parse_hgetex(args),
        "HSETEX" => parse::hash::parse_hsetex(args),
        "XCLAIM" => parse::stream::parse_xclaim(args),
        "XAUTOCLAIM" => parse::stream::parse_xautoclaim(args),
        "XINFO" => parse::stream::parse_xinfo(args),
        "HELLO" => parse::connection::parse_hello(args),
        "RESET" => Ok(Some(Command::Reset)),
        "TIME" => Ok(Some(Command::Time)),
        "ECHO" => {
            arity_exact(&args, 2, "echo")?;
            Ok(Some(Command::Echo(args[1].clone())))
        }
        "HINCRBY" => parse::hash::parse_hincrby(args),
        "HINCRBYFLOAT" => parse::hash::parse_hincrbyfloat(args),
        "HRANDFIELD" => parse::hash::parse_hrandfield(args),
        "HSCAN" => parse::hash::parse_hscan(args),
        "SMISMEMBER" => {
            arity_min(&args, 3, "smismember")?;
            Ok(Some(Command::Smismember {
                key: args[1].clone(),
                members: args[2..].to_vec(),
            }))
        }
        "SRANDMEMBER" => parse::set::parse_srandmember(args),
        "SMOVE" => {
            arity_exact(&args, 4, "smove")?;
            Ok(Some(Command::Smove {
                source: args[1].clone(),
                destination: args[2].clone(),
                member: args[3].clone(),
            }))
        }
        "SSCAN" => parse::set::parse_sscan(args),
        "ZMSCORE" => {
            arity_min(&args, 3, "zmscore")?;
            Ok(Some(Command::Zmscore {
                key: args[1].clone(),
                members: args[2..].to_vec(),
            }))
        }
        "ZRANDMEMBER" => parse::zset::parse_zrandmember(args),
        "ZREMRANGEBYRANK" => parse::zset::parse_zremrangebyrank(args),
        "ZREMRANGEBYSCORE" => parse::zset::parse_zremrangebyscore(args),
        "ZREMRANGEBYLEX" => parse::zset::parse_zremrangebylex(args),
        "ZLEXCOUNT" => parse::zset::parse_zlexcount(args),
        "ZSCAN" => parse::zset::parse_zscan(args),
        "LTRIM" => parse::list::parse_ltrim(args),
        "LSET" => parse::list::parse_lset(args),
        "LREM" => parse::list::parse_lrem(args),
        "LPOS" => parse::list::parse_lpos(args),
        "LINSERT" => parse::list::parse_linsert(args),
        "LMOVE" => parse::list::parse_lmove(args),
        "BLMOVE" => parse::list::parse_blmove(args),
        "LMOVEM" => parse::keys::parse_lmovem(args),
        "BLMOVEM" => parse::keys::parse_blmovem(args),
        "SORT" | "SORT_RO" => parse::keys::parse_sort(cmd_name, args),
        "RPOPLPUSH" => parse::list::parse_rpoplpush(args),
        "BRPOPLPUSH" => parse::list::parse_brpoplpush(args),
        "INCRBYFLOAT" => parse::string::parse_incrbyfloat(args),
        "INCREX" => parse::keys::parse_increx(args),
        "SETRANGE" => parse::string::parse_setrange(args),
        "GETRANGE" | "SUBSTR" => parse::string::parse_getrange(cmd_name, args),
        "VADD" => parse::keys::parse_vadd(args),
        "VQUERY" => parse::keys::parse_vquery(args),
        "CRDT.SET" => {
            arity_exact(&args, 3, "crdt.set")?;
            Ok(Some(Command::CrdtSet {
                key: args[1].clone(),
                val: args[2].clone(),
            }))
        }
        "CRDT.GET" => {
            arity_exact(&args, 2, "crdt.get")?;
            Ok(Some(Command::CrdtGet(args[1].clone())))
        }
        "CRDT.DEL" => {
            arity_exact(&args, 2, "crdt.del")?;
            Ok(Some(Command::CrdtDel(args[1].clone())))
        }
        "CRDT.INCRBY" => parse::crdt::parse_crdt_incrby(args),
        "CRDT.SADD" => {
            arity_min(&args, 3, "crdt.sadd")?;
            Ok(Some(Command::CrdtSadd {
                key: args[1].clone(),
                member: args[2].clone(),
            }))
        }
        "CRDT.SMEMBERS" => {
            arity_exact(&args, 2, "crdt.smembers")?;
            Ok(Some(Command::CrdtSmembers(args[1].clone())))
        }
        "CRDT.SREM" => {
            arity_exact(&args, 3, "crdt.srem")?;
            Ok(Some(Command::CrdtSrem {
                key: args[1].clone(),
                member: args[2].clone(),
            }))
        }
        "CRDT.DUMP" => Ok(Some(Command::CrdtDump)),
        "CRDT.MERGE" => {
            arity_exact(&args, 2, "crdt.merge")?;
            Ok(Some(Command::CrdtMerge(args[1].clone())))
        }
        "CRDT.GC" => parse::crdt::parse_crdt_gc(args),
        "VSIM" => parse::keys::parse_vsim(args),
        "VDEL" | "VREM" => {
            arity_exact(&args, 3, "vrem")?;
            Ok(Some(Command::Vdel {
                key: args[1].clone(),
                element: args[2].clone(),
            }))
        }
        "VINFO" => {
            arity_exact(&args, 2, "vinfo")?;
            Ok(Some(Command::Vinfo(args[1].clone())))
        }
        "VCARD" => {
            arity_exact(&args, 2, "vcard")?;
            Ok(Some(Command::Vcard(args[1].clone())))
        }
        "VDIM" => {
            arity_exact(&args, 2, "vdim")?;
            Ok(Some(Command::Vdim(args[1].clone())))
        }
        "VEMB" => parse::keys::parse_vemb(args),
        "VLINKS" => parse::keys::parse_vlinks(args),
        "VRANDMEMBER" => parse::keys::parse_vrandmember(args),
        "VSETATTR" => parse::keys::parse_vsetattr(args),
        "VGETATTR" => {
            arity_exact(&args, 3, "vgetattr")?;
            Ok(Some(Command::Vgetattr {
                key: args[1].clone(),
                element: args[2].clone(),
            }))
        }
        "VISMEMBER" => {
            arity_exact(&args, 3, "vismember")?;
            Ok(Some(Command::Vismember {
                key: args[1].clone(),
                element: args[2].clone(),
            }))
        }
        "FUNCTION" => parse::scripting::parse_function(args),
        "FCALL" | "FCALL_RO" => parse::scripting::parse_fcall(args),
        "JSON.SET" => parse::json::parse_json_set(args),
        "JSON.GET" => parse::json::parse_json_get(args),
        "JSON.DEL" | "JSON.FORGET" => parse::json::parse_json_del(args),
        "JSON.TYPE" => parse::json::parse_json_type(args),
        "JSON.NUMINCRBY" => {
            arity_min(&args, 4, "json.numincrby")?;
            let key = args[1].clone();
            let path = String::from_utf8_lossy(&args[2]).to_string();
            let delta = String::from_utf8_lossy(&args[3])
                .parse::<f64>()
                .map_err(|_| "not a number")?;
            Ok(Some(Command::JsonNumIncrBy { key, path, delta }))
        }
        "JSON.NUMMULTBY" => {
            arity_min(&args, 4, "json.nummultby")?;
            let key = args[1].clone();
            let path = String::from_utf8_lossy(&args[2]).to_string();
            let factor = String::from_utf8_lossy(&args[3])
                .parse::<f64>()
                .map_err(|_| "not a number")?;
            Ok(Some(Command::JsonNumMultBy { key, path, factor }))
        }
        "JSON.STRAPPEND" => parse::json::parse_json_strappend(args),
        "JSON.STRLEN" => parse::json::parse_json_strlen(args),
        "JSON.ARRAPPEND" => parse::json::parse_json_arrappend(args),
        "JSON.ARRLEN" => parse::json::parse_json_arrlen(args),
        "JSON.ARRPOP" => parse::json::parse_json_arrpop(args),
        "JSON.OBJKEYS" => parse::json::parse_json_objkeys(args),
        "JSON.OBJLEN" => parse::json::parse_json_objlen(args),
        "JSON.TOGGLE" => {
            arity_min(&args, 3, "json.toggle")?;
            let key = args[1].clone();
            let path = String::from_utf8_lossy(&args[2]).to_string();
            Ok(Some(Command::JsonToggle { key, path }))
        }
        "JSON.CLEAR" => parse::json::parse_json_clear(args),
        "JSON.MGET" => {
            arity_min(&args, 3, "json.mget")?;
            let path = String::from_utf8_lossy(args.last().unwrap()).to_string();
            let keys = args[1..args.len() - 1].to_vec();
            Ok(Some(Command::JsonMget { keys, path }))
        }
        "GEOADD" => parse::geo::parse_geoadd(args),
        "GEODIST" => parse::geo::parse_geodist(args),
        "GEOPOS" => {
            arity_min(&args, 2, "geopos")?;
            let key = args[1].clone();
            let members = args[2..].to_vec();
            Ok(Some(Command::Geopos { key, members }))
        }
        "GEOHASH" => {
            arity_min(&args, 2, "geohash")?;
            let key = args[1].clone();
            let members = args[2..].to_vec();
            Ok(Some(Command::Geohash { key, members }))
        }
        "GEORADIUS" | "GEORADIUS_RO" => parse::geo::parse_georadius(args),
        "GEORADIUSBYMEMBER" | "GEORADIUSBYMEMBER_RO" => parse::geo::parse_georadiusbymember(args),
        "GEOSEARCH" => parse::geo::parse_geosearch(args),
        "GEOSEARCHSTORE" => parse::geo::parse_geosearchstore(args),
        "BF.RESERVE" => parse::probabilistic::parse_bf_reserve(args),
        "BF.ADD" => {
            arity_exact(&args, 3, "bf.add")?;
            Ok(Some(Command::BfAdd {
                key: args[1].clone(),
                item: args[2].clone(),
            }))
        }
        "BF.MADD" => {
            arity_min(&args, 3, "bf.madd")?;
            Ok(Some(Command::BfMadd {
                key: args[1].clone(),
                items: args[2..].to_vec(),
            }))
        }
        "BF.EXISTS" => {
            arity_exact(&args, 3, "bf.exists")?;
            Ok(Some(Command::BfExists {
                key: args[1].clone(),
                item: args[2].clone(),
            }))
        }
        "BF.MEXISTS" => {
            arity_min(&args, 3, "bf.mexists")?;
            Ok(Some(Command::BfMexists {
                key: args[1].clone(),
                items: args[2..].to_vec(),
            }))
        }
        "BF.INFO" => {
            arity_exact(&args, 2, "bf.info")?;
            Ok(Some(Command::BfInfo(args[1].clone())))
        }
        "CF.RESERVE" => {
            arity_exact(&args, 3, "cf.reserve")?;
            let key = args[1].clone();
            let capacity: usize = std::str::from_utf8(&args[2])
                .map_err(|_| "not an integer")?
                .parse()
                .map_err(|_| "not an integer")?;
            Ok(Some(Command::CfReserve { key, capacity }))
        }
        "CF.ADD" => {
            arity_exact(&args, 3, "cf.add")?;
            Ok(Some(Command::CfAdd {
                key: args[1].clone(),
                item: args[2].clone(),
            }))
        }
        "CF.ADDNX" => {
            arity_exact(&args, 3, "cf.addnx")?;
            Ok(Some(Command::CfAddnx {
                key: args[1].clone(),
                item: args[2].clone(),
            }))
        }
        "CF.EXISTS" => {
            arity_exact(&args, 3, "cf.exists")?;
            Ok(Some(Command::CfExists {
                key: args[1].clone(),
                item: args[2].clone(),
            }))
        }
        "CF.DEL" => {
            arity_exact(&args, 3, "cf.del")?;
            Ok(Some(Command::CfDel {
                key: args[1].clone(),
                item: args[2].clone(),
            }))
        }
        "CF.INFO" => {
            arity_exact(&args, 2, "cf.info")?;
            Ok(Some(Command::CfInfo(args[1].clone())))
        }
        "CMS.INITBYDIM" => parse::probabilistic::parse_cms_initbydim(args),
        "CMS.INITBYPROB" => parse::probabilistic::parse_cms_initbyprob(args),
        "CMS.INCRBY" => parse::probabilistic::parse_cms_incrby(args),
        "CMS.QUERY" => {
            arity_min(&args, 3, "cms.query")?;
            Ok(Some(Command::CmsQuery {
                key: args[1].clone(),
                items: args[2..].to_vec(),
            }))
        }
        "CMS.INFO" => {
            arity_exact(&args, 2, "cms.info")?;
            Ok(Some(Command::CmsInfo(args[1].clone())))
        }
        "TOPK.RESERVE" => {
            arity_exact(&args, 3, "topk.reserve")?;
            let key = args[1].clone();
            let topk: usize = std::str::from_utf8(&args[2])
                .map_err(|_| "not an integer")?
                .parse()
                .map_err(|_| "not an integer")?;
            Ok(Some(Command::TopkReserve { key, topk }))
        }
        "TOPK.ADD" => {
            arity_min(&args, 3, "topk.add")?;
            Ok(Some(Command::TopkAdd {
                key: args[1].clone(),
                items: args[2..].to_vec(),
            }))
        }
        "TOPK.QUERY" => {
            arity_min(&args, 3, "topk.query")?;
            Ok(Some(Command::TopkQuery {
                key: args[1].clone(),
                items: args[2..].to_vec(),
            }))
        }
        "TOPK.LIST" => {
            arity_exact(&args, 2, "topk.list")?;
            Ok(Some(Command::TopkList(args[1].clone())))
        }
        "TOPK.INFO" => {
            arity_exact(&args, 2, "topk.info")?;
            Ok(Some(Command::TopkInfo(args[1].clone())))
        }
        "BF.RESTORE" | "CF.RESTORE" | "CMS.RESTORE" | "TOPK.RESTORE" => {
            parse::probabilistic::parse_bf_restore(cmd_name, args)
        }
        "FT.CREATE" => parse::search::parse_ft_create(args),
        "FT.SEARCH" => parse::search::parse_ft_search(args),
        "FT.AGGREGATE" => parse::search::parse_ft_aggregate(args),
        "FT.INFO" => {
            arity_exact(&args, 2, "ft.info")?;
            Ok(Some(Command::FtInfo(
                String::from_utf8_lossy(&args[1]).to_string(),
            )))
        }
        "FT.DROPINDEX" => {
            arity_min(&args, 2, "ft.dropindex")?;
            let index = String::from_utf8_lossy(&args[1]).to_string();
            let dd = args.len() >= 3 && UpperArg::new(&args[2]) == "DD";
            Ok(Some(Command::FtDropIndex { index, dd }))
        }
        "FT.EXPLAIN" => {
            arity_exact(&args, 3, "ft.explain")?;
            let index = String::from_utf8_lossy(&args[1]).to_string();
            let query = String::from_utf8_lossy(&args[2]).to_string();
            Ok(Some(Command::FtExplain { index, query }))
        }
        "FT.ADD" => parse::search::parse_ft_add(args),
        "FT._LIST" => Ok(Some(Command::FtList)),
        "FT.ALTER" => parse::search::parse_ft_alter(args),
        "FT.PROFILE" => parse::search::parse_ft_profile(args),
        "FT.HYBRID" => parse::search::parse_ft_hybrid(args),
        "SEMANTIC.SET" => parse::agent::parse_semantic_set(args),
        "SEMANTIC.GET" => parse::agent::parse_semantic_get(args),
        "SEMANTIC.DEL" => {
            arity_min(&args, 3, "semantic.del")?;
            let namespace = args[1].clone();
            let ids = args[2..].to_vec();
            Ok(Some(Command::SemanticDel { namespace, ids }))
        }
        "SEMANTIC.FLUSH" => {
            arity_exact(&args, 2, "semantic.flush")?;
            Ok(Some(Command::SemanticFlush(args[1].clone())))
        }
        "SEMANTIC.INFO" => {
            arity_exact(&args, 2, "semantic.info")?;
            Ok(Some(Command::SemanticInfo(args[1].clone())))
        }
        "AGENT.MEM.ADD" => parse::agent::parse_agent_mem_add(args),
        "AGENT.MEM.CONTEXT" => parse::agent::parse_agent_mem_context(args),
        "AGENT.MEM.COMPACT" => parse::agent::parse_agent_mem_compact(args),
        "AGENT.MEM.INFO" => {
            arity_exact(&args, 2, "agent.mem.info")?;
            Ok(Some(Command::AgentMemInfo(args[1].clone())))
        }
        "AGENT.MEM.CLEAR" => {
            arity_exact(&args, 2, "agent.mem.clear")?;
            Ok(Some(Command::AgentMemClear(args[1].clone())))
        }
        "LLM.QUOTA.RESERVE" => parse::agent::parse_llm_quota_reserve(args),
        "LLM.QUOTA.SETTLE" => parse::agent::parse_llm_quota_settle(args),
        "LLM.QUOTA.INFO" => {
            arity_exact(&args, 2, "llm.quota.info")?;
            Ok(Some(Command::LlmQuotaInfo(args[1].clone())))
        }
        "AGENT.CHECKPOINT.PUT" => parse::agent::parse_agent_checkpoint_put(args),
        "AGENT.CHECKPOINT.GET" => parse::agent::parse_agent_checkpoint_get(args),
        "AGENT.CHECKPOINT.HISTORY" => parse::agent::parse_agent_checkpoint_history(args),
        "AGENT.TOOL.CLAIM" => parse::agent::parse_agent_tool_claim(args),
        "AGENT.TOOL.COMPLETE" => parse::agent::parse_agent_tool_complete(args),
        "MCP.TOOLS" => Ok(Some(Command::McpTools)),
        "MCP.CALL" => parse::agent::parse_mcp_call(args),
        "MCP.RPC" => {
            arity_exact(&args, 2, "mcp.rpc")?;
            Ok(Some(Command::McpRpc(args[1].clone())))
        }
        "XDP.INFO" => Ok(Some(Command::XdpInfo)),
        "XDP.RULE" => parse::server::parse_xdp_rule(args),
        "XDP.STATS" => Ok(Some(Command::XdpStats)),
        "XDP.PACKET" => {
            arity_exact(&args, 2, "xdp.packet")?;
            Ok(Some(Command::XdpPacket(args[1].clone())))
        }
        "XDP.SOCKET" => {
            arity_exact(&args, 2, "xdp.socket")?;
            let qid: u32 = String::from_utf8_lossy(&args[1]).parse().unwrap_or(0);
            Ok(Some(Command::XdpSocket(qid)))
        }
        "XDP.INJECT" => {
            arity_exact(&args, 3, "xdp.inject")?;
            let qid: u32 = String::from_utf8_lossy(&args[1]).parse().unwrap_or(0);
            Ok(Some(Command::XdpInject {
                queue_id: qid,
                payload: args[2].clone(),
            }))
        }
        _ => Ok(Some(Command::Unknown(cmd_name.to_string()))),
    }
}

pub fn parse_redis_f64(s: &str) -> Option<f64> {
    if s.is_empty() || s.starts_with(char::is_whitespace) || s.ends_with(char::is_whitespace) {
        return None;
    }
    if s.eq_ignore_ascii_case("nan")
        || s.eq_ignore_ascii_case("+nan")
        || s.eq_ignore_ascii_case("-nan")
    {
        return None;
    }
    let is_literal_inf = s.eq_ignore_ascii_case("inf")
        || s.eq_ignore_ascii_case("+inf")
        || s.eq_ignore_ascii_case("-inf")
        || s.eq_ignore_ascii_case("infinity")
        || s.eq_ignore_ascii_case("+infinity")
        || s.eq_ignore_ascii_case("-infinity");

    if let Ok(v) = s.parse::<f64>() {
        if !v.is_nan() {
            if v.is_infinite() && !is_literal_inf {
                return None;
            }
            return Some(v);
        }
        return None;
    }
    if let Ok(c_str) = std::ffi::CString::new(s) {
        // SAFETY: `c_str` is a NUL-terminated CString alive for the whole block;
        // strtod reads up to the NUL and sets `end` to a pointer into that buffer
        // (at most its NUL), so `*end` (after the null check) reads inside it.
        unsafe {
            let mut end: *mut libc::c_char = std::ptr::null_mut();
            let val = libc::strtod(c_str.as_ptr(), &mut end);
            if !end.is_null() && *end == 0 && !std::ptr::eq(end, c_str.as_ptr()) && !val.is_nan() {
                if val.is_infinite() && !is_literal_inf {
                    return None;
                }
                return Some(val);
            }
        }
    }
    None
}

pub fn parse_score_bound(arg: &[u8]) -> Result<(f64, bool), String> {
    if arg.is_empty() {
        return Err("min or max not specified".to_string());
    }
    let (slice, inc) = if arg[0] == b'(' {
        (&arg[1..], false)
    } else {
        (arg, true)
    };
    let s = std::str::from_utf8(slice).map_err(|_| errors::NOT_FLOAT.to_string())?;
    if s.eq_ignore_ascii_case("-inf") {
        Ok((f64::NEG_INFINITY, inc))
    } else if s.eq_ignore_ascii_case("+inf") || s.eq_ignore_ascii_case("inf") {
        Ok((f64::INFINITY, inc))
    } else {
        let val = parse_redis_f64(s).ok_or_else(|| errors::NOT_FLOAT.to_string())?;
        Ok((val, inc))
    }
}

fn find_newline(buf: &[u8]) -> Option<(usize, usize)> {
    find_newline_at(buf, 0)
}

fn find_newline_at(buf: &[u8], start: usize) -> Option<(usize, usize)> {
    if buf.len() <= start {
        return None;
    }
    if let Some(pos) = buf[start..].iter().position(|&b| b == b'\n') {
        let abs_pos = start + pos;
        let line_end = if abs_pos > start && buf[abs_pos - 1] == b'\r' {
            abs_pos - 1
        } else {
            abs_pos
        };
        let advance_len = abs_pos + 1 - start;
        Some((line_end, advance_len))
    } else {
        None
    }
}

/// HIMPORT PREPARE | SET | DISCARD | DISCARDALL.
fn parse_himport(args: &[Bytes]) -> Result<Command, String> {
    let arity = |sub: &str| format!("wrong number of arguments for 'himport|{sub}' command");
    let Some(sub) = args.get(1) else {
        return Err(arity_error("himport"));
    };
    let sub_str = String::from_utf8_lossy(sub).to_ascii_lowercase();
    let sub = match sub_str.as_str() {
        "prepare" => {
            if args.len() < 4 {
                return Err(arity("prepare"));
            }
            let fields = args[3..].to_vec();
            {
                let mut seen = hashbrown::HashSet::with_capacity(fields.len());
                for f in &fields {
                    if !seen.insert(f) {
                        return Err(format!(
                            "duplicate field name '{}' in fieldset",
                            String::from_utf8_lossy(f)
                        ));
                    }
                }
            }
            HimportSubcommand::Prepare {
                name: args[2].clone(),
                fields,
            }
        }
        "set" => {
            if args.len() < 5 {
                return Err(arity("set"));
            }
            HimportSubcommand::Set {
                key: args[2].clone(),
                fieldset: args[3].clone(),
                values: args[4..].to_vec(),
            }
        }
        "discard" => {
            if args.len() != 3 {
                return Err(arity("discard"));
            }
            HimportSubcommand::Discard(args[2].clone())
        }
        "discardall" => {
            if args.len() != 2 {
                return Err(arity("discardall"));
            }
            HimportSubcommand::DiscardAll
        }
        _ => {
            return Err(format!(
                "unknown subcommand '{}'. Try HIMPORT HELP.",
                String::from_utf8_lossy(&args[1])
            ));
        }
    };
    Ok(Command::Himport(sub))
}

/// A slot argument of CLUSTER ADDSLOTS / DELSLOTS (and the ranges): an
/// integer in 0..16384, else Redis's error.
fn parse_cluster_slot(arg: &[u8]) -> Result<u16, String> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|s| (0..crate::router::NUM_SLOTS as i64).contains(s))
        .map(|s| s as u16)
        .ok_or_else(|| "Invalid or out of range slot".to_string())
}

/// A `<start> <end>` pair of CLUSTER ADDSLOTSRANGE / DELSLOTSRANGE.
fn parse_cluster_slot_range(start: &[u8], end: &[u8]) -> Result<(u16, u16), String> {
    let (s, e) = (parse_cluster_slot(start)?, parse_cluster_slot(end)?);
    if s > e {
        return Err(format!(
            "start slot number {s} is greater than end slot number {e}"
        ));
    }
    Ok((s, e))
}

#[cfg(test)]
mod tests {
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
                        let digits: Vec<usize> =
                            (0..len).filter(|&i| v[i].is_ascii_digit()).collect();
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
        let mut buf =
            BytesMut::from("*4\r\n$7\r\nRESTORE\r\n$5\r\nmykey\r\n$1\r\n0\r\n$4\r\ndata\r\n");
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
                fields: vec![(Bytes::from_static(b"field1"), Bytes::from_static(b"val1"))],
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
                fields: vec![(Bytes::from_static(b"f1"), Bytes::from_static(b"v1"))],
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
                group: Bytes::from_static(b"g1"),
                consumer: Bytes::from_static(b"c2"),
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
                group: Bytes::from_static(b"g1"),
                consumer: Bytes::from_static(b"c2"),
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
                start: Bytes::from_static(b"0-0"),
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
                id: Bytes::from_static(b"q1"),
                prompt: Bytes::from_static(b"prompt"),
                response: Bytes::from_static(b"resp"),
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
                "FT.ALTER", "i", "SCHEMA", "ADD", "w", "VECTOR", "HNSW", "4", "TYPE", "FLOAT32",
                attr, val,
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
}
