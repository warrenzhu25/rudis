use crate::errors;
use bytes::{Bytes, BytesMut};
use monoio::io::{AsyncReadRent, AsyncWriteRentExt, Splitable};
use monoio::net::TcpStream;
use smallvec::smallvec;
use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::resp::{
    ClientSubcommand, ClusterSubcommand, Command, LatencySubcommand, MemorySubcommand,
    MsetexCondition, MsetexExpiry, SetSlotSubcommand, parse_command,
};
use crate::router::{Router, key_slot, target_shard};
use crate::shard::{CompactResp, ShardDb, ShardMessage};
mod client_loop;
pub use client_loop::*;
mod cmd_meta;
pub use cmd_meta::*;
mod migrate;
pub use migrate::*;
mod squash;
pub(crate) use squash::*;
mod cross_shard;
pub use cross_shard::*;
mod tx;
pub(crate) use tx::*;
mod notify;
pub use notify::*;
mod watch;
pub use watch::*;
mod acl_check;
pub use acl_check::*;
mod resp_write;
pub use resp_write::*;

pub(crate) const READ_BUFFER_SIZE: usize = 65536;

/// Limits on one parse/execute batch. While a frame is incomplete the read
/// loop drains more bytes straight from the socket (`read_ready`) instead of
/// going back to the event loop; past either limit it stops draining, runs
/// what it has and leaves the rest for the next read. Without a limit a client
/// that keeps the socket full (`--pipe`, a bulk loader) gets its whole stream
/// parsed into one batch: memory grows with the stream and the shard serves
/// nobody else until the batch is done.
const MAX_DRAIN_BATCH_CMDS: usize = 1024;
const MAX_DRAIN_BATCH_BYTES: usize = 1 << 20;

/// Pooled connection scratch keeps its buffers' capacity for the next client;
/// anything that grew past these is shrunk back first, so one burst does not
/// pin memory on the shard for the life of the process.
const SCRATCH_KEEP_ITEMS: usize = 1024;
const SCRATCH_KEEP_BYTES: usize = 1 << 20;

#[derive(Debug)]
pub struct ClientStats {
    pub connected_at: Instant,
    pub addr: SocketAddr,
    pub tot_net_in: std::sync::atomic::AtomicU64,
    pub tot_net_out: std::sync::atomic::AtomicU64,
    pub tot_cmds: std::sync::atomic::AtomicU64,
    pub read_events: std::sync::atomic::AtomicU64,
    /// When the client last sent anything, by [`crate::table::coarse_now_ms`]
    /// (INFO clients' `active_clients`).
    pub last_read_ms: std::sync::atomic::AtomicU64,
    pub pipeline_len_sum: std::sync::atomic::AtomicU64,
    pub pipeline_len_cnt: std::sync::atomic::AtomicU64,
    pub killed: std::sync::atomic::AtomicBool,
    /// The connection became a replica's replication link (PSYNC, SYNC or
    /// a DFLY FLOW): CLIENT LIST flag `S`, CLIENT KILL TYPE replica.
    pub is_replica: std::sync::atomic::AtomicBool,
    /// The connection is a dual-channel RDB-transfer link: CLIENT LIST flag `SC`.
    pub is_rdb_channel: std::sync::atomic::AtomicBool,
    /// Commands queued in its MULTI (CLIENT LIST `multi`), -1 outside one.
    pub multi_count: std::sync::atomic::AtomicI64,
    /// Bytes of those commands (CLIENT LIST `multi-mem`).
    pub multi_mem: std::sync::atomic::AtomicUsize,
    /// CLIENT NO-EVICT ON: never evicted for `maxmemory-clients`.
    pub no_evict: std::sync::atomic::AtomicBool,
    /// Its `tot-mem` as its shard last measured it (every 100 ms while
    /// `maxmemory-clients` is set), for the evictor on another thread.
    pub tot_mem: std::sync::atomic::AtomicUsize,
}

impl ClientStats {
    pub fn new(connected_at: Instant, addr: SocketAddr) -> Self {
        Self {
            connected_at,
            addr,
            tot_net_in: std::sync::atomic::AtomicU64::new(0),
            tot_net_out: std::sync::atomic::AtomicU64::new(0),
            tot_cmds: std::sync::atomic::AtomicU64::new(0),
            read_events: std::sync::atomic::AtomicU64::new(0),
            last_read_ms: std::sync::atomic::AtomicU64::new(crate::table::coarse_now_ms()),
            pipeline_len_sum: std::sync::atomic::AtomicU64::new(0),
            pipeline_len_cnt: std::sync::atomic::AtomicU64::new(0),
            killed: std::sync::atomic::AtomicBool::new(false),
            is_replica: std::sync::atomic::AtomicBool::new(false),
            is_rdb_channel: std::sync::atomic::AtomicBool::new(false),
            multi_count: std::sync::atomic::AtomicI64::new(-1),
            multi_mem: std::sync::atomic::AtomicUsize::new(0),
            no_evict: std::sync::atomic::AtomicBool::new(false),
            tot_mem: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ClientInfo {
    pub id: u64,
    pub addr: SocketAddr,
    pub name: Option<String>,
    pub lib_name: Option<String>,
    pub lib_ver: Option<String>,
    pub connected_at: Instant,
    pub last_active: Instant,
    pub last_cmd: &'static str,
    pub is_resp3: bool,
    pub db: usize,
    pub track_tx: Option<flume::Sender<Vec<u8>>>,
    pub raw_fd: std::os::unix::io::RawFd,
    pub omem: usize,
    pub qbuf_len: usize,
    pub qbuf_cap: usize,
    pub reply_mode: crate::resp::ClientReplyMode,
    pub is_monitor: bool,
    /// READONLY: reads for its master's slots are served on this cluster
    /// replica instead of redirected (until READWRITE).
    pub readonly: bool,
    pub stats: std::sync::Arc<ClientStats>,
    /// How other threads deliver MONITOR output to this client.
    pub push: crate::transport::PushTarget,
    /// HIMPORT PREPARE's fieldsets: field lists by name, this connection's
    /// own until DISCARD, RESET or disconnect.
    pub himport_fieldsets: hashbrown::HashMap<Bytes, Vec<Bytes>>,
    /// Once the connection's writes go through a queue (subscribers,
    /// MONITOR), its byte count.
    pub out_queue: Option<crate::pubsub::QueueGauge>,
}

impl ClientInfo {
    /// Output bytes waiting (CLIENT LIST `omem`).
    pub fn omem_now(&self) -> usize {
        self.out_queue.as_ref().map_or(self.omem, |q| q.queued())
    }

    pub fn effective_qbuf(&self, idle_secs: u64) -> (usize, usize) {
        if self.qbuf_cap == 0 && self.qbuf_len == 0 {
            (0, 0)
        } else if !PAUSE_CRON.load(Ordering::Relaxed) && idle_secs >= 2 {
            (self.qbuf_len, 0)
        } else {
            (self.qbuf_len, self.qbuf_cap.saturating_sub(self.qbuf_len))
        }
    }
}

/// Where the data of the big argument (32 KB or more, Redis's
/// PROTO_MBULK_BIG_ARG) that the incomplete command in `buf` is still
/// reading starts. Redis moves such an argument to the start of the query
/// buffer, the arguments before it into argv, so CLIENT LIST's qbuf counts
/// only its bytes read so far.
fn pending_big_arg_start(buf: &[u8]) -> Option<usize> {
    fn line(buf: &[u8], from: usize, prefix: u8) -> Option<(usize, usize)> {
        if buf.get(from) != Some(&prefix) {
            return None;
        }
        let end = from + 1 + buf[from + 1..].windows(2).position(|w| w == b"\r\n")?;
        let n = std::str::from_utf8(&buf[from + 1..end])
            .ok()?
            .parse()
            .ok()?;
        Some((n, end + 2))
    }
    let (argc, mut i) = line(buf, 0, b'*')?;
    for _ in 0..argc {
        let (len, data) = line(buf, i, b'$')?;
        if data + len + 2 > buf.len() {
            return (len >= 32 * 1024).then_some(data);
        }
        i = data + len + 2;
    }
    None
}

pub fn estimate_incomplete_qbuf_cap(buf: &[u8]) -> usize {
    let mut max_bulk = 0usize;
    let mut i = 0;
    while i < buf.len() {
        if buf[i] == b'$' {
            let start = i + 1;
            let mut end = start;
            while end < buf.len() && buf[end].is_ascii_digit() {
                end += 1;
            }
            if end > start
                && end + 1 < buf.len()
                && buf[end] == b'\r'
                && buf[end + 1] == b'\n'
                && let Ok(s) = std::str::from_utf8(&buf[start..end])
                && let Ok(n) = s.parse::<usize>()
                && n <= 512 * 1024 * 1024
            {
                max_bulk = max_bulk.max(n);
            }
            i = end;
        } else {
            i += 1;
        }
    }
    // The buffer grows to hold the biggest argument (as Redis sizes its
    // query buffer for a big bulk), not that much on top of what came: a
    // bulk nearly all in counted twice, and maxmemory-clients evicted a
    // client at half the limit.
    buf.len().max(max_bulk + 64).max(16384)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BufferLimit {
    pub hard_limit: u64,
    pub soft_limit: u64,
    pub soft_seconds: u64,
}

impl BufferLimit {
    pub const fn new(hard: u64, soft: u64, secs: u64) -> Self {
        Self {
            hard_limit: hard,
            soft_limit: soft,
            soft_seconds: secs,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientClass {
    Normal,
    Replica,
    Pubsub,
}

pub static HAS_CUSTOM_BUFFER_LIMIT: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
pub static NORMAL_BUFFER_LIMIT: parking_lot::RwLock<BufferLimit> =
    parking_lot::RwLock::new(BufferLimit::new(0, 0, 0));
pub static SLAVE_BUFFER_LIMIT: parking_lot::RwLock<BufferLimit> =
    parking_lot::RwLock::new(BufferLimit::new(268435456, 67108864, 60));
pub static PUBSUB_BUFFER_LIMIT: parking_lot::RwLock<BufferLimit> =
    parking_lot::RwLock::new(BufferLimit::new(33554432, 8388608, 60));

#[inline(always)]
pub fn get_client_output_buffer_limit(class: ClientClass) -> BufferLimit {
    match class {
        ClientClass::Normal => {
            if !HAS_CUSTOM_BUFFER_LIMIT.load(Ordering::Relaxed) {
                return BufferLimit::new(0, 0, 0);
            }
            *NORMAL_BUFFER_LIMIT.read()
        }
        ClientClass::Replica => *SLAVE_BUFFER_LIMIT.read(),
        ClientClass::Pubsub => *PUBSUB_BUFFER_LIMIT.read(),
    }
}

pub fn format_client_output_buffer_limit_config() -> String {
    let norm = *NORMAL_BUFFER_LIMIT.read();
    let slv = *SLAVE_BUFFER_LIMIT.read();
    let ps = *PUBSUB_BUFFER_LIMIT.read();
    format!(
        "normal {} {} {} slave {} {} {} pubsub {} {} {}",
        norm.hard_limit,
        norm.soft_limit,
        norm.soft_seconds,
        slv.hard_limit,
        slv.soft_limit,
        slv.soft_seconds,
        ps.hard_limit,
        ps.soft_limit,
        ps.soft_seconds
    )
}

pub fn parse_limit_bytes(s: &str) -> Option<u64> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let lower = s.to_lowercase();
    let (num_str, multiplier) = if lower.ends_with("gb") {
        (&lower[..lower.len() - 2], 1024 * 1024 * 1024u64)
    } else if lower.ends_with("g") {
        (&lower[..lower.len() - 1], 1024 * 1024 * 1024u64)
    } else if lower.ends_with("mb") {
        (&lower[..lower.len() - 2], 1024 * 1024u64)
    } else if lower.ends_with("m") {
        (&lower[..lower.len() - 1], 1024 * 1024u64)
    } else if lower.ends_with("kb") {
        (&lower[..lower.len() - 2], 1024u64)
    } else if lower.ends_with("k") {
        (&lower[..lower.len() - 1], 1024u64)
    } else if lower.ends_with("b") {
        (&lower[..lower.len() - 1], 1u64)
    } else {
        (lower.as_str(), 1u64)
    };

    if let Ok(n) = num_str.trim().parse::<u64>() {
        Some(n.saturating_mul(multiplier))
    } else if num_str.trim().chars().all(|c| c.is_ascii_digit()) {
        Some(u64::MAX)
    } else {
        None
    }
}

pub fn set_client_output_buffer_limit_str(val: &str) -> Result<(), &'static str> {
    let tokens: Vec<&str> = val.split_whitespace().collect();
    if tokens.is_empty() || !tokens.len().is_multiple_of(4) {
        return Err("-ERR Wrong number of arguments for client-output-buffer-limit\r\n");
    }

    let mut updates = Vec::new();
    for chunk in tokens.chunks(4) {
        let class = match chunk[0].to_lowercase().as_str() {
            "normal" => ClientClass::Normal,
            "slave" | "replica" => ClientClass::Replica,
            "pubsub" => ClientClass::Pubsub,
            _ => return Err("-ERR Invalid client class for client-output-buffer-limit\r\n"),
        };
        let hard = parse_limit_bytes(chunk[1]).ok_or("-ERR Error parsing hard limit\r\n")?;
        let soft = parse_limit_bytes(chunk[2]).ok_or("-ERR Error parsing soft limit\r\n")?;
        let secs = chunk[3]
            .parse::<u64>()
            .map_err(|_| "-ERR Error parsing soft_seconds\r\n")?;
        updates.push((class, BufferLimit::new(hard, soft, secs)));
    }

    for (class, limit) in updates {
        match class {
            ClientClass::Normal => {
                *NORMAL_BUFFER_LIMIT.write() = limit;
                HAS_CUSTOM_BUFFER_LIMIT.store(
                    limit.hard_limit > 0 || limit.soft_limit > 0,
                    Ordering::Relaxed,
                );
            }
            ClientClass::Replica => *SLAVE_BUFFER_LIMIT.write() = limit,
            ClientClass::Pubsub => *PUBSUB_BUFFER_LIMIT.write() = limit,
        }
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct GlobalClientEntry {
    pub raw_fd: std::os::unix::io::RawFd,
    /// How other threads deliver tracking invalidations to this client.
    pub push: crate::transport::PushTarget,
    pub track_tx: flume::Sender<Vec<u8>>,
    pub is_resp3: bool,
    pub auth_user: String,
    pub is_pubsub: bool,
    pub stats: std::sync::Arc<ClientStats>,
}

#[derive(Clone, Debug)]
pub struct ClientTracker {
    pub port: u16,
    pub client_id: u64,
    pub redirect_id: u64,
    pub broken_redirect: bool,
    pub bcast: bool,
    pub prefixes: Vec<Bytes>,
    pub optin: bool,
    pub optout: bool,
    pub noloop: bool,
    pub caching: Option<bool>,
    pub tracked_keys: hashbrown::HashSet<Vec<u8>>,
    pub pending_bcast: Vec<(Bytes, Vec<Vec<u8>>)>,
}

thread_local! {
    pub static CURRENT_CLIENT_RESP3: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub static CURRENT_DB: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Set while this thread re-applies writes that already happened: an AOF
    /// replay (`aof::replay_aof_with`) or commands from this replica's
    /// master. Like Redis (nothing expires while loading; a replica waits
    /// for its master's DEL), expired keys count as live meanwhile, so a
    /// past `PEXPIREAT` followed by more writes to the key (APPEND, PERSIST,
    /// ...) applies the way it did originally. Expiring mid-replay dropped
    /// such keys, or recreated them from the later writes alone, without a
    /// TTL. See [`ReplayingWrites`].
    pub static REPLAYING_WRITES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub static CURRENT_CLIENT_ID: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub static EXECUTING_CLIENT_ID: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub static DEFER_BCAST_FLUSH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub static PRE_CMD_TRACK_BUF: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
    /// `CLIENT NO-TOUCH` of the client whose command runs (per client, like
    /// Redis: reads by this client leave LRU/LFU data untouched).
    pub static CLIENT_NO_TOUCH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Clients of this shard thread whose EXEC is running. A transaction
    /// awaits cross-shard work mid-way, letting other connections' tasks run
    /// on this thread, so "in a transaction" has to be per client, not a
    /// thread-wide flag (that made a concurrent BLPOP return nil at once and
    /// let other clients skip cross-shard locks).
    static TX_CLIENTS: std::cell::RefCell<Vec<u64>> = const { std::cell::RefCell::new(Vec::new()) };
    pub static CURRENT_ROUTER: std::cell::RefCell<Option<std::rc::Rc<Router>>> = const { std::cell::RefCell::new(None) };
    /// This shard thread's connections, for commands run without a
    /// connection's state (CLIENT LIST from a script).
    pub static SHARD_CLIENTS: std::cell::RefCell<Option<Rc<RefCell<hashbrown::HashMap<u64, ClientInfo>>>>> =
        const { std::cell::RefCell::new(None) };
}

/// CLIENT LIST run by a script: every shard's clients, as a bulk string.
#[inline(never)]
pub fn script_client_list(filter_ids: &[u64], ty: Option<&str>, out: &mut Vec<u8>) {
    let router = CURRENT_ROUTER.with(|r| r.borrow().clone());
    let clients = SHARD_CLIENTS.with(|c| c.borrow().clone());
    let list = match (router, clients) {
        (Some(router), Some(clients)) => router.client_list_blocking(&clients, filter_ids),
        _ => String::new(),
    };
    write_resp_bulk(out, filter_client_list_type(list, ty).as_bytes());
}

/// Keeps the CLIENT LIST lines of clients of type `ty` (`normal`, `master`,
/// `replica`/`slave` or `pubsub`), told apart by their `flags` and `resp`
/// fields as Redis's `getClientType` does: a monitor is a normal client,
/// and a RESP3 subscriber too.
pub fn filter_client_list_type(list: String, ty: Option<&str>) -> String {
    let Some(ty) = ty else { return list };
    let field = |line: &str, name: &str| -> String {
        line.split(' ')
            .find_map(|f| f.strip_prefix(name))
            .unwrap_or("")
            .to_string()
    };
    let mut out = String::with_capacity(list.len());
    let mut rdb_channel_lines = String::new();
    for line in list.split_inclusive('\n') {
        let flags = field(line, "flags=");
        let class = if flags.contains('M') {
            "master"
        } else if flags.contains('S') && !flags.contains('O') {
            "replica"
        } else if flags.contains('P') && field(line, "resp=").trim_end() != "3" {
            "pubsub"
        } else {
            "normal"
        };
        let wanted = if ty == "slave" { "replica" } else { ty };
        if class == wanted {
            if wanted == "replica" && flags.contains('C') {
                rdb_channel_lines.push_str(line);
            } else {
                out.push_str(line);
            }
        }
    }
    out.push_str(&rdb_channel_lines);
    out
}

/// The client whose command this shard thread is running, from
/// thread-local state only (0 if none). Pass it along with work sent to
/// other shards; there is deliberately no process-wide "active client"
/// (every shard thread would overwrite it).
#[inline]
pub fn requesting_client_id() -> u64 {
    let c = CURRENT_CLIENT_ID.get();
    if c != 0 { c } else { EXECUTING_CLIENT_ID.get() }
}

/// Whether `client_id`'s EXEC is running (its queued commands execute
/// without blocking, pausing or taking cross-shard locks again).
#[inline]
pub fn in_tx(client_id: u64) -> bool {
    client_id != 0 && TX_CLIENTS.with(|t| t.borrow().contains(&client_id))
}

thread_local! {
    /// Work held for the end of a client's running EXEC (see [`after_exec`]).
    static AFTER_EXEC: std::cell::RefCell<Vec<(u64, Box<dyn FnOnce()>)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Runs `f` when the EXEC `client_id` is running ends, or now if it runs
/// none: where Redis would act on its event loop's next turn, after the
/// transaction (REPLICAOF's link to the master).
pub(crate) fn after_exec(client_id: u64, f: Box<dyn FnOnce()>) {
    if in_tx(client_id) {
        AFTER_EXEC.with(|a| a.borrow_mut().push((client_id, f)));
    } else {
        f();
    }
}

fn enter_tx(client_id: u64) {
    TX_CLIENTS.with(|t| t.borrow_mut().push(client_id));
}

fn exit_tx(client_id: u64) {
    TX_CLIENTS.with(|t| {
        let mut t = t.borrow_mut();
        if let Some(i) = t.iter().position(|&c| c == client_id) {
            t.swap_remove(i);
        }
    });
}

/// Undoes what a running EXEC set up: the in-transaction mark, deferred
/// tracking broadcasts, the cross-shard (VLL) locks and the pause of
/// blocking-client notifications. Runs on drop, so it also happens when the
/// EXEC future is dropped part-way: connection tasks run under
/// `catch_unwind`, and a panicking queued command used to leave the port's
/// blocked clients never woken again and the locked shards closed to every
/// later multi-shard transaction.
struct ExecCleanup<'a> {
    router: &'a Router,
    client_id: u64,
    locks: Option<(Vec<usize>, u64)>,
    /// Marks the transaction as a cross-shard write while it holds `locks`.
    xwrite: Option<crate::router::XShardWriteGuard>,
    hub: Option<std::sync::Arc<parking_lot::Mutex<crate::block::BlockHub>>>,
}

impl Drop for ExecCleanup<'_> {
    fn drop(&mut self) {
        DEFER_BCAST_FLUSH.set(false);
        exit_tx(self.client_id);
        flush_pending_bcast(self.router.port);
        EXECUTING_CLIENT_ID.set(0);
        // Before the locks go: a reader that then locks the shards must
        // not take the write for still running.
        self.xwrite.take();
        if let Some((shards, tx_id)) = self.locks.take() {
            self.router.release_tx_locks_now(&shards, tx_id);
        }
        if let Some(hub_arc) = self.hub.take() {
            resume_blocked_serving(self.router, &hub_arc);
        }
        let held: Vec<_> = AFTER_EXEC.with(|a| {
            let mut a = a.borrow_mut();
            let (mine, rest) = std::mem::take(&mut *a)
                .into_iter()
                .partition(|(c, _)| *c == self.client_id);
            *a = rest;
            mine
        });
        for (_, f) in held {
            f();
        }
    }
}

/// Ends one pause of `hub_arc` (EXEC's, or a script's): once none is left,
/// serves the blocked clients whose keys changed meanwhile.
fn resume_blocked_serving(router: &Router, hub_arc: &parking_lot::Mutex<crate::block::BlockHub>) {
    let pending = hub_arc.lock().resume();
    let prev_cur_db = CURRENT_DB.get();
    for (db_id, k) in pending {
        let shard_id = router.target_shard(&k);
        // `try_borrow_mut`: when unwinding, a borrow may still be
        // live higher up; hand the key to the shard's own mailbox.
        let local = (shard_id == router.shard_id)
            .then(|| router.local_db.try_borrow_mut().ok())
            .flatten();
        if let Some(mut local_db) = local {
            let prev_local_db = local_db.current_db;
            CURRENT_DB.set(db_id);
            local_db.select_db(db_id);
            let mut hub = hub_arc.lock();
            hub.notify_stream(&mut local_db, &k);
            hub.notify_list(&mut local_db.table, &k);
            hub.notify_zset(&mut local_db.table, &k);
            drop(hub);
            local_db.select_db(prev_local_db);
        } else {
            let _ = router.senders[shard_id].send(ShardMessage::NotifyList {
                db: db_id,
                keys: vec![k],
            });
        }
    }
    CURRENT_DB.set(prev_cur_db);
}

/// Holds back serving blocked clients while a script runs, as Redis
/// serves them only once the script is done: a BLPOP waiting on a list
/// the script pushes to and then pushes to again must see the script's
/// final list, not pop its first push mid-run (which a suspended script
/// would also show other clients).
pub struct BlockedServingPause {
    router: Rc<Router>,
    hub: std::sync::Arc<parking_lot::Mutex<crate::block::BlockHub>>,
}

impl BlockedServingPause {
    /// `None` off a shard thread (AOF replay, unit tests): no clients.
    pub fn start() -> Option<Self> {
        let router = CURRENT_ROUTER.with(|r| r.borrow().clone())?;
        let hub = crate::block::get_block_hub_for_port(router.port);
        hub.lock().pause();
        Some(Self { router, hub })
    }
}

impl Drop for BlockedServingPause {
    fn drop(&mut self) {
        resume_blocked_serving(&self.router, &self.hub);
    }
}

thread_local! {
    /// While maxmemory eviction runs on behalf of a client (locally or for
    /// a remote shard's request), that client's id and the tracking
    /// invalidations owed to it, which must reach it before the reply to
    /// the command that triggered the eviction.
    static EVICT_CAPTURE: std::cell::RefCell<Option<(u64, Vec<u8>)>> =
        const { std::cell::RefCell::new(None) };
}

/// Runs `f` (maxmemory eviction) capturing the tracking invalidations
/// addressed to `client_id`; returns `f`'s result and those bytes, which the
/// caller writes ahead of the client's reply. Nested captures are kept
/// separate.
pub fn with_evict_capture<R>(client_id: u64, f: impl FnOnce() -> R) -> (R, Vec<u8>) {
    let prev = EVICT_CAPTURE.with(|c| c.replace(Some((client_id, Vec::new()))));
    let r = f();
    let captured = EVICT_CAPTURE.with(|c| c.replace(prev));
    (r, captured.map(|(_, buf)| buf).unwrap_or_default())
}

/// Shard id of the router installed on this thread (0 if none).
pub fn current_shard_id() -> usize {
    CURRENT_ROUTER.with(|cr| cr.borrow().as_ref().map_or(0, |r| r.shard_id))
}

pub fn set_current_router(router: std::rc::Rc<Router>) {
    CURRENT_ROUTER.with(|cr| {
        *cr.borrow_mut() = Some(router);
    });
}

/// Publishes `del` when a write removed the last element of `key`. The
/// existence check only runs when notifications are enabled.
#[inline]
fn notify_del_if_emptied(db: &mut ShardDb, key: &[u8]) {
    if NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed) != 0 && !db.exists(key) {
        notify_keyspace_event(NOTIFY_GENERIC, "del", key);
    }
}

pub fn notify_keyspace_event(event_type: u32, event: &str, key: &[u8]) {
    CURRENT_ROUTER.with(|cr| {
        if let Some(router) = cr.borrow().as_ref() {
            notify_keyspace_event_sync(router, event_type, event, key);
        }
    });
}

pub fn notify_keyspace_event_in_db(db_id: usize, event_type: u32, event: &str, key: &[u8]) {
    CURRENT_ROUTER.with(|cr| {
        if let Some(router) = cr.borrow().as_ref() {
            notify_keyspace_event_sync_in_db(router, db_id, event_type, event, key);
        }
    });
}

/// A blocking command first checks its keys and, finding nothing to serve,
/// then registers as a waiter. A push that lands on a key's owner shard in
/// between (shards run concurrently, and the check itself may await remote
/// hops) finds no waiter and wakes nobody, leaving the client blocked until
/// its timeout. Called right after registering: asks each key's owner to run
/// the wakeup again, so a push from that window serves the new waiter.
pub fn recheck_blocking_keys<'a>(router: &Router, keys: impl IntoIterator<Item = &'a Bytes>) {
    let db_id = CURRENT_DB.get();
    let hub_arc = crate::block::get_block_hub_for_port(router.port);
    let mut remote: Vec<Vec<Bytes>> = Vec::new();
    for k in keys {
        let shard = router.target_shard(k);
        if shard == router.shard_id {
            let mut db = router.local_db.borrow_mut();
            db.select_db(db_id);
            let mut hub = hub_arc.lock();
            if hub.is_paused() {
                hub.add_pending_notify(k.clone());
                continue;
            }
            hub.notify_stream(&mut db, k);
            hub.notify_list(&mut db.table, k);
            hub.notify_zset(&mut db.table, k);
        } else {
            if remote.is_empty() {
                remote.resize(router.num_shards, Vec::new());
            }
            remote[shard].push(k.clone());
        }
    }
    for (shard, keys) in remote.into_iter().enumerate() {
        if keys.is_empty() {
            continue;
        }
        {
            // While paused, resume() routes pending keys to their owners.
            let mut hub = hub_arc.lock();
            if hub.is_paused() {
                for k in keys {
                    hub.add_pending_notify(k);
                }
                continue;
            }
        }
        let _ = router.senders[shard].send(ShardMessage::NotifyList { db: db_id, keys });
    }
}

#[inline]
pub fn notify_list_or_defer(db: &mut ShardDb, key: &Bytes) {
    touch_watched_key(db.port, key.as_ref());
    if !crate::block::has_blocked_waiters(db.port) {
        return;
    }
    let hub_arc = crate::block::get_block_hub_for_port(db.port);
    let mut hub = hub_arc.lock();
    if hub.is_paused() {
        hub.add_pending_notify(key.clone());
    } else {
        hub.notify_list(&mut db.table, key);
    }
}

#[inline]
pub fn notify_zset_or_defer(db: &mut ShardDb, key: &Bytes) {
    touch_watched_key(db.port, key.as_ref());
    if !crate::block::has_blocked_waiters(db.port) {
        return;
    }
    let hub_arc = crate::block::get_block_hub_for_port(db.port);
    let mut hub = hub_arc.lock();
    if hub.is_paused() {
        hub.add_pending_notify(key.clone());
    } else {
        hub.notify_zset(&mut db.table, key);
    }
}

#[inline]
pub fn notify_stream_or_defer(db: &mut ShardDb, key: &Bytes) {
    touch_watched_key(db.port, key.as_ref());
    if !crate::block::has_blocked_waiters(db.port) {
        return;
    }
    let hub_arc = crate::block::get_block_hub_for_port(db.port);
    let mut hub = hub_arc.lock();
    if hub.is_paused() {
        hub.add_pending_notify(key.clone());
    } else {
        hub.notify_stream(db, key);
    }
}

/// The idempotent XCLAIM Redis propagates for a PEL entry that XREADGROUP,
/// XCLAIM or XAUTOCLAIM created or changed (`streamPropagateXCLAIM`):
///
/// `XCLAIM <key> <group> <consumer> 0 <id> TIME <ms> RETRYCOUNT <count> FORCE JUSTID LASTID <last-id>`
///
/// On the replica it recreates the entry with its owner, delivery time and
/// count, or drops it if the stream entry no longer exists.
fn stream_xclaim_cmd(
    key: &Bytes,
    group: &Bytes,
    consumer: Bytes,
    id: crate::table::StreamId,
    pel: &crate::table::StreamPelEntry,
    last_id: crate::table::StreamId,
) -> Command {
    Command::Xclaim {
        key: key.clone(),
        group: Box::new(group.clone()),
        consumer: Box::new(consumer),
        min_idle_time: 0,
        ids: Box::new(vec![Bytes::from(id.to_string())]),
        idle: None,
        time: Some(pel.delivery_time_ms),
        retrycount: Some(pel.delivery_count),
        force: true,
        justid: true,
        lastid: Some(Box::new(last_id)),
    }
}

/// `XGROUP SETID <key> <group> <last-id> ENTRIESREAD <n>`, which Redis
/// propagates when a group's last-delivered-id moved without an XCLAIM
/// carrying it (`streamPropagateGroupID`). ENTRIESREAD is left out when
/// the counter is invalid, which SETID then also sets on the replica.
fn stream_setid_cmd(
    key: &Bytes,
    group: &Bytes,
    snap: &crate::table::StreamGroupSnapshot,
) -> Command {
    Command::XgroupSetId {
        key: key.clone(),
        group: group.clone(),
        id: snap.last_delivered_id.to_string(),
        entries_read: snap.entries_read,
    }
}

fn stream_createconsumer_cmd(key: &Bytes, group: &Bytes, consumer: &Bytes) -> Command {
    Command::XgroupCreateConsumer {
        key: key.clone(),
        group: group.clone(),
        consumer: consumer.clone(),
    }
}

/// The commands that propagate what an XREADGROUP did to `key`, in place of
/// the command itself (which would block or deliver differently on a
/// replica): consumer creation, an XCLAIM for every entry it now has
/// pending (new deliveries, CLAIMed entries and re-read history), and an
/// XGROUP SETID if the group's last-delivered-id moved.
///
/// Unlike Redis, the consumer creation is propagated with or without NOACK
/// and history reads propagate their new delivery count and time, so the
/// replica and the AOF match the master exactly.
pub(crate) fn stream_read_propagation(
    db: &mut ShardDb,
    key: &Bytes,
    group: &Bytes,
    consumer: &Bytes,
    consumer_created: bool,
    delivered: &[crate::table::StreamId],
    prev_last_id: crate::table::StreamId,
) -> Vec<Command> {
    let mut cmds = Vec::new();
    if consumer_created {
        cmds.push(stream_createconsumer_cmd(key, group, consumer));
    }
    let Some(snap) = db.table.stream_group_snapshot(key, group, delivered) else {
        return cmds;
    };
    for (id, pe) in &snap.pel {
        if pe.consumer == *consumer {
            cmds.push(stream_xclaim_cmd(
                key,
                group,
                consumer.clone(),
                *id,
                pe,
                snap.last_delivered_id,
            ));
        }
    }
    if snap.last_delivered_id != prev_last_id {
        cmds.push(stream_setid_cmd(key, group, &snap));
    }
    cmds
}

/// The commands that propagate an XCLAIM or XAUTOCLAIM, as Redis does: an
/// XCLAIM per claimed entry and per PEL entry dropped because its stream
/// entry is gone, and XGROUP SETID if XCLAIM's LASTID moved the group
/// without any XCLAIM carrying it. A consumer the command created is
/// propagated too, even when nothing was claimed.
pub(crate) fn stream_claim_propagation(
    db: &mut ShardDb,
    key: &Bytes,
    group: &Bytes,
    consumer: &Bytes,
    outcome: &crate::table::StreamClaimOutcome,
) -> Vec<Command> {
    let mut cmds = Vec::new();
    if outcome.consumer_created {
        cmds.push(stream_createconsumer_cmd(key, group, consumer));
    }
    let ids: Vec<crate::table::StreamId> = outcome.claimed.iter().map(|(id, _)| *id).collect();
    let Some(snap) = db.table.stream_group_snapshot(key, group, &ids) else {
        return cmds;
    };
    let mut claims = 0;
    for (id, pe) in &snap.pel {
        cmds.push(stream_xclaim_cmd(
            key,
            group,
            pe.consumer.clone(),
            *id,
            pe,
            snap.last_delivered_id,
        ));
        claims += 1;
    }
    for (id, pe) in &outcome.deleted {
        // XNACKed entries have no owner: name the claiming consumer, which
        // exists on the replica too.
        let owner = if pe.consumer.is_empty() {
            consumer.clone()
        } else {
            pe.consumer.clone()
        };
        cmds.push(stream_xclaim_cmd(
            key,
            group,
            owner,
            *id,
            pe,
            snap.last_delivered_id,
        ));
        claims += 1;
    }
    if outcome.last_id_advanced && claims == 0 {
        cmds.push(stream_setid_cmd(key, group, &snap));
    }
    cmds
}

#[inline]
pub fn tx_has_cross_slot(tx_queue: &[Command]) -> bool {
    let mut expected_slot: Option<u16> = None;
    for cmd in tx_queue {
        // A shard channel has a slot too, as in Redis.
        let channel = match cmd {
            Command::Spublish { channel, .. } => Some(channel.as_ref()),
            _ => None,
        };
        for k in cmd_keys(cmd).into_iter().chain(channel) {
            let slot = crate::router::key_slot(k);
            if let Some(s) = expected_slot {
                if s != slot {
                    return true;
                }
            } else {
                expected_slot = Some(slot);
            }
        }
    }
    false
}

pub struct BlockedClientGuard {
    pub port: u16,
    pub client_id: u64,
}

impl Drop for BlockedClientGuard {
    fn drop(&mut self) {
        let hub_arc = crate::block::get_block_hub_for_port(self.port);
        let mut hub = hub_arc.lock();
        hub.unregister_blocked_client(self.client_id);
    }
}

#[inline]
pub fn is_fd_closed(fd: std::os::unix::io::RawFd) -> bool {
    let mut pollfd = libc::pollfd {
        fd,
        events: libc::POLLIN | libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR,
        revents: 0,
    };
    // SAFETY: `pollfd` is a valid, exclusively borrowed local and nfds is 1;
    // timeout 0 never blocks. A stale fd only yields POLLNVAL.
    let ret = unsafe { libc::poll(&mut pollfd, 1, 0) };
    if ret > 0 {
        if pollfd.revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR) != 0 {
            return true;
        }
        if pollfd.revents & libc::POLLIN != 0 {
            let mut buf = [0u8; 1];
            // SAFETY: `buf` is a 1-byte local array and the length passed is 1;
            // MSG_PEEK | MSG_DONTWAIT neither consumes data nor blocks.
            let n = unsafe {
                libc::recv(
                    fd,
                    buf.as_mut_ptr() as *mut libc::c_void,
                    1,
                    libc::MSG_PEEK | libc::MSG_DONTWAIT,
                )
            };
            if n == 0 {
                return true;
            }
        }
    }
    false
}

/// Remaining milliseconds until `dl`, rounded up so a caller that waits in
/// whole-millisecond steps never times out before `dl` has passed.
#[inline]
pub(crate) fn remaining_wait_ms(dl: Instant, now: Instant) -> u64 {
    if now >= dl {
        0
    } else {
        (dl - now).as_nanos().div_ceil(1_000_000) as u64
    }
}

pub async fn wait_for_blocked_result<T>(
    rx: &flume::Receiver<T>,
    timeout_secs: f64,
    raw_fd: Option<std::os::unix::io::RawFd>,
) -> (Option<T>, bool) {
    let has_timeout = timeout_secs > 0.0;
    let deadline = if has_timeout {
        Some(Instant::now() + std::time::Duration::from_secs_f64(timeout_secs))
    } else {
        None
    };

    if let Ok(res) = rx.try_recv() {
        return (Some(res), false);
    }

    loop {
        let check_dur = match deadline {
            Some(dl) => {
                let now = Instant::now();
                let rem_ms = remaining_wait_ms(dl, now);
                if rem_ms == 0 {
                    return (None, false);
                }
                std::time::Duration::from_millis(rem_ms.min(20))
            }
            None => std::time::Duration::from_millis(20),
        };

        match monoio::time::timeout(check_dur, rx.recv_async()).await {
            Ok(Ok(res)) => return (Some(res), false),
            Ok(Err(_)) => return (None, false),
            Err(_) => {
                // While draining for shutdown the server has shut the read
                // side itself, which reads as a peer close: let the command
                // finish (the drain timeout bounds the wait) and reply.
                if let Some(fd) = raw_fd
                    && !crate::shutdown::is_shutting_down()
                    && is_fd_closed(fd)
                {
                    return (None, true);
                }
                if let Some(dl) = deadline
                    && Instant::now() >= dl
                {
                    return (None, false);
                }
            }
        }
    }
}

pub async fn wait_for_stream_result(
    rx: &flume::Receiver<crate::block::BlockedStreamResult>,
    timeout_ms: u64,
    raw_fd: Option<std::os::unix::io::RawFd>,
) -> (Option<crate::block::BlockedStreamResult>, bool) {
    let has_timeout = timeout_ms > 0;
    let deadline = if has_timeout {
        Some(Instant::now() + std::time::Duration::from_millis(timeout_ms))
    } else {
        None
    };

    loop {
        let check_dur = match deadline {
            Some(dl) => {
                let now = Instant::now();
                let rem_ms = remaining_wait_ms(dl, now);
                if rem_ms == 0 {
                    return (None, false);
                }
                std::time::Duration::from_millis(rem_ms.min(20))
            }
            None => std::time::Duration::from_millis(20),
        };

        match monoio::time::timeout(check_dur, rx.recv_async()).await {
            Ok(Ok(res)) => return (Some(res), false),
            Ok(Err(_)) => return (None, false),
            Err(_) => {
                if let Some(fd) = raw_fd
                    && !crate::shutdown::is_shutting_down()
                    && is_fd_closed(fd)
                {
                    return (None, true);
                }
                if let Some(dl) = deadline
                    && Instant::now() >= dl
                {
                    return (None, false);
                }
            }
        }
    }
}

/// INFO clients' `watching_clients` (clients watching at least one key)
/// and `total_watched_keys` (keys watched, by database and name).
fn watch_counts(port: u16) -> (usize, usize) {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return (0, 0);
    }
    let map = WATCHED_KEYS.read();
    let Some(port_map) = map.get(&node_port(port)) else {
        return (0, 0);
    };
    let watchers: hashbrown::HashSet<u64> = port_map.values().flatten().copied().collect();
    let keys = port_map.values().filter(|c| !c.is_empty()).count();
    (watchers.len(), keys)
}

/// What every connection costs before it buffers anything: its client
/// state and reply buffer (Redis's idle `tot-mem` is about this).
pub const CLIENT_BASE_MEM: usize = 2048;
/// Per subscription, watched key or queued MULTI command, besides its bytes.
const CLIENT_ENTRY_OVERHEAD: usize = 64;

/// A client's memory, as Redis's `tot-mem` counts it: its query buffer,
/// output buffer, MULTI queue, subscriptions and watched keys, plus
/// [`CLIENT_BASE_MEM`]. `maxmemory-clients` evicts by it.
pub(crate) fn client_tot_mem(
    c: &ClientInfo,
    idle_secs: u64,
    port: u16,
    pubsub: &crate::pubsub::PubSubHub,
) -> usize {
    use std::sync::atomic::Ordering::Relaxed;
    let (qbuf, qbuf_free) = c.effective_qbuf(idle_secs);
    let (sub, psub, ssub, sub_bytes) = pubsub.client_sub_stats(c.id);
    let (watched, watch_bytes) = client_watch_mem(port, c.id);
    let (prefixes, prefix_bytes) = client_tracking_mem(c.id);
    let queued = c.stats.multi_count.load(Relaxed).max(0) as usize;
    CLIENT_BASE_MEM
        + qbuf
        + qbuf_free
        + c.omem_now()
        + c.stats.multi_mem.load(Relaxed)
        + sub_bytes
        + watch_bytes
        + prefix_bytes
        + (sub + psub + ssub + watched + queued + prefixes) * CLIENT_ENTRY_OVERHEAD
}

/// One CLIENT LIST / CLIENT INFO line (with its newline).
pub(crate) fn format_client_line(
    c: &ClientInfo,
    port: u16,
    pubsub: &crate::pubsub::PubSubHub,
    now: Instant,
) -> String {
    use std::sync::atomic::Ordering::Relaxed;
    let age = now.duration_since(c.connected_at).as_secs();
    let idle = now.duration_since(c.last_active).as_secs();
    let is_blocked = crate::block::get_block_hub_for_port(port)
        .lock()
        .is_blocked(c.id);
    let (sub, psub, ssub, _) = pubsub.client_sub_stats(c.id);
    let mut flags = String::new();
    if c.is_monitor {
        flags.push('O');
    } else if c.stats.is_replica.load(Relaxed) {
        flags.push('S');
        if c.stats.is_rdb_channel.load(Relaxed) {
            flags.push('C');
        }
    }
    if sub + psub + ssub > 0 {
        flags.push('P');
    }
    if is_blocked {
        flags.push('b');
    }
    let multi = c.stats.multi_count.load(Relaxed);
    if multi >= 0 {
        flags.push('x');
    }
    if c.stats.no_evict.load(Relaxed) {
        flags.push('e');
    }
    if flags.is_empty() {
        flags.push('N');
    }
    let (qbuf, qbuf_free) = c.effective_qbuf(idle);
    let s = &c.stats;
    format!(
        "id={} addr={} laddr=127.0.0.1:{} fd=8 name={} age={} idle={} flags={} db={} \
         sub={} psub={} ssub={} multi={} watch={} qbuf={} qbuf-free={} argv-mem=0 \
         multi-mem={} rbs=1024 rbp=0 obl=0 oll=0 omem={} omem-shared=0 omem-unshared=0 \
         tot-mem={} events=r cmd={} user=default redir=-1 resp={} lib-name={} lib-ver={} \
         io-thread=0 tot-net-in={} tot-net-out={} tot-cmds={} read-events={} \
         avg-pipeline-len-sum={} avg-pipeline-len-cnt={}\n",
        c.id,
        c.addr,
        port,
        c.name.as_deref().unwrap_or(""),
        age,
        idle,
        flags,
        c.db,
        sub,
        psub,
        ssub,
        multi,
        client_watch_count(port, c.id),
        qbuf,
        qbuf_free,
        s.multi_mem.load(Relaxed),
        c.omem_now(),
        client_tot_mem(c, idle, port, pubsub),
        c.last_cmd.to_lowercase(),
        if c.is_resp3 { 3 } else { 2 },
        c.lib_name.as_deref().unwrap_or(""),
        c.lib_ver.as_deref().unwrap_or(""),
        s.tot_net_in.load(Relaxed),
        s.tot_net_out.load(Relaxed),
        s.tot_cmds.load(Relaxed),
        s.read_events.load(Relaxed),
        s.pipeline_len_sum.load(Relaxed),
        s.pipeline_len_cnt.load(Relaxed),
    )
}

/// Client `id`'s CLIENT TRACKING prefixes: how many, and their bytes
/// (part of `tot-mem`, as in Redis).
pub(crate) fn client_tracking_mem(id: u64) -> (usize, usize) {
    if !HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
        return (0, 0);
    }
    let map = TRACKING_CLIENTS.read();
    map.iter()
        .find(|((_, cid), _)| *cid == id)
        .map_or((0, 0), |(_, t)| {
            (t.prefixes.len(), t.prefixes.iter().map(|p| p.len()).sum())
        })
}

/// The keys client `id` watches: how many, and their bytes.
pub(crate) fn client_watch_mem(port: u16, id: u64) -> (usize, usize) {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return (0, 0);
    }
    let map = WATCHED_KEYS.read();
    map.get(&node_port(port)).map_or((0, 0), |m| {
        m.iter()
            .filter(|(_, c)| c.contains(&id))
            .fold((0, 0), |(n, b), ((_, key), _)| (n + 1, b + key.len()))
    })
}

/// CLIENT LIST/INFO `watch=`: how many keys client `id` is watching.
pub(crate) fn client_watch_count(port: u16, id: u64) -> usize {
    if !HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
        return 0;
    }
    let map = WATCHED_KEYS.read();
    map.get(&node_port(port))
        .map_or(0, |m| m.values().filter(|c| c.contains(&id)).count())
}

/// INFO clients' `active_clients`: the server's clients that sent
/// something in the last 512 ms.
fn active_clients(router: &Router) -> usize {
    let now = crate::table::coarse_now_ms();
    GLOBAL_CLIENTS
        .read()
        .iter()
        .filter(|((p, _), e)| {
            is_server_client_port(router, *p)
                && now.saturating_sub(e.stats.last_read_ms.load(Ordering::Relaxed)) < 512
        })
        .count()
}

static WATCHED_KEYS: std::sync::LazyLock<
    parking_lot::RwLock<
        hashbrown::HashMap<u16, hashbrown::HashMap<(usize, Bytes), hashbrown::HashSet<u64>>>,
    >,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(hashbrown::HashMap::new()));

static CLIENT_WATCH_TAINTED: std::sync::LazyLock<
    parking_lot::RwLock<hashbrown::HashMap<(u16, u64), bool>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(hashbrown::HashMap::new()));

/// Number of latency histogram buckets; bucket `i` counts calls taking at
/// most 2^i microseconds (the last one also takes everything slower).
pub const LATENCY_BUCKETS: usize = 31;

/// Calls, total execution time and latency distribution of one command,
/// as reported by INFO commandstats and LATENCY HISTOGRAM.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct CmdStat {
    pub calls: u64,
    pub nanos: u64,
    pub hist: [u64; LATENCY_BUCKETS],
}

impl CmdStat {
    /// Adds `calls` calls taking `nanos` in total. All of them land in the
    /// bucket of their average latency.
    #[inline]
    fn add(&mut self, calls: u64, nanos: u64) {
        self.calls += calls;
        self.nanos += nanos;
        let usec = nanos / 1000 / calls.max(1);
        self.hist[latency_bucket(usec)] += calls;
    }

    fn merge(&mut self, other: &CmdStat) {
        self.calls += other.calls;
        self.nanos += other.nanos;
        for (a, b) in self.hist.iter_mut().zip(other.hist.iter()) {
            *a += b;
        }
    }
}

/// Index of the smallest power-of-two bucket holding `usec`.
#[inline]
fn latency_bucket(usec: u64) -> usize {
    if usec <= 1 {
        0
    } else {
        ((64 - (usec - 1).leading_zeros()) as usize).min(LATENCY_BUCKETS - 1)
    }
}

/// `cross-shard-strict`: refuse a multi-key command, or a transaction,
/// whose keys live on different shards, with Redis Cluster's CROSSSLOT
/// error. Off by default: such commands then run across shards, with the
/// weaker atomicity `docs/differences.md` describes.
static CROSS_SHARD_STRICT: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn set_cross_shard_strict(on: bool) {
    CROSS_SHARD_STRICT.store(on, Ordering::Relaxed);
}

pub fn cross_shard_strict() -> bool {
    CROSS_SHARD_STRICT.load(Ordering::Relaxed)
}

/// Whether `keys` live on more than one of `num_shards` shards.
pub fn keys_on_several_shards<'a>(
    keys: impl IntoIterator<Item = &'a [u8]>,
    num_shards: usize,
) -> bool {
    let mut first = None;
    for k in keys {
        let shard = target_shard(k, num_shards);
        match first {
            None => first = Some(shard),
            Some(f) if f != shard => return true,
            Some(_) => {}
        }
    }
    false
}

/// `latency-tracking`: whether `INFO latencystats` reports percentiles.
pub static LATENCY_TRACKING: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);

/// `latency-tracking-info-percentiles` (Redis default `50 99 99.9`).
static LATENCY_PERCENTILES: parking_lot::RwLock<Vec<f64>> = parking_lot::RwLock::new(Vec::new());

fn latency_percentiles() -> Vec<f64> {
    let p = LATENCY_PERCENTILES.read();
    if p.is_empty() {
        vec![50.0, 99.0, 99.9]
    } else {
        p.clone()
    }
}

/// Formats a percentile like Redis does in `INFO latencystats` and
/// `CONFIG GET latency-tracking-info-percentiles` (`50`, `99.9`).
fn format_percentile(p: f64) -> String {
    let s = format!("{p:.3}");
    s.trim_end_matches('0').trim_end_matches('.').to_string()
}

/// The `p`th percentile (0-100) of a command's latency in microseconds,
/// interpolated inside the power-of-two histogram bucket it falls in.
fn latency_percentile_usec(hist: &[u64; LATENCY_BUCKETS], calls: u64, p: f64) -> f64 {
    if calls == 0 {
        return 0.0;
    }
    let target = ((p / 100.0) * calls as f64).ceil().max(1.0);
    let mut cum = 0u64;
    for (i, &n) in hist.iter().enumerate() {
        if n == 0 {
            continue;
        }
        if (cum + n) as f64 >= target {
            let upper = (1u64 << i) as f64;
            let lower = if i == 0 {
                0.0
            } else {
                (1u64 << (i - 1)) as f64
            };
            let frac = (target - cum as f64) / n as f64;
            return lower + (upper - lower) * frac;
        }
        cum += n;
    }
    (1u64 << (LATENCY_BUCKETS - 1)) as f64
}

pub static CMD_STATS: std::sync::LazyLock<
    parking_lot::RwLock<hashbrown::HashMap<String, CmdStat>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(hashbrown::HashMap::new()));
pub static MIN_REPLICAS_TO_WRITE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
/// `min-replicas-max-lag`: seconds since its last ack within which a
/// replica counts towards `min-replicas-to-write`.
pub static MIN_REPLICAS_MAX_LAG: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(10);

/// Whether `min-replicas-to-write` rejects writes on this server now: it
/// is set, this is a master, and fewer replicas than that acked within
/// `min-replicas-max-lag` seconds (Redis's NOREPLICAS).
pub fn not_enough_good_replicas(port: u16) -> bool {
    let min = MIN_REPLICAS_TO_WRITE.load(Ordering::Relaxed);
    if min == 0 {
        return false;
    }
    let hub = crate::replication::cached_hub(port);
    if hub.is_slave() {
        return false;
    }
    let lag = MIN_REPLICAS_MAX_LAG.load(Ordering::Relaxed);
    hub.good_replicas(lag) < min
}

thread_local! {
    static LOCAL_CMD_STATS: RefCell<hashbrown::HashMap<&'static str, CmdStat>> = RefCell::new(hashbrown::HashMap::new());
    static LOCAL_CMD_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub static CURRENT_AUTH_USER: RefCell<String> = const { RefCell::new(String::new()) };
}

#[inline]
pub fn record_cmd_stat(name: &'static str) {
    record_cmd_stats(name, 1, 0);
}

/// Adds `calls` calls of `name` taking `nanos` in total to this thread's
/// command statistics.
pub fn record_cmd_stats(name: &'static str, calls: u64, nanos: u64) {
    crate::server_stats::add(crate::server_stats::Stat::Commands, calls);
    LOCAL_CMD_STATS.with(|stats| {
        let mut map = stats.borrow_mut();
        map.entry(name).or_default().add(calls, nanos);
    });
    LOCAL_CMD_COUNT.with(|count| {
        let c = count.get() + calls as usize;
        if c >= 1024 {
            count.set(0);
            flush_local_cmd_stats();
        } else {
            count.set(c);
        }
    });
}

/// Commands whose run time includes waiting for data, replicas or fsync.
/// Like Redis, the wait is not counted as execution time.
fn may_block(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Blpop { .. }
            | Command::Brpop { .. }
            | Command::Blmpop { .. }
            | Command::Blmove { .. }
            | Command::Bzpopmin { .. }
            | Command::Bzpopmax { .. }
            | Command::Bzmpop { .. }
            | Command::Xread { .. }
            | Command::Xreadgroup { .. }
            | Command::Wait { .. }
            | Command::WaitAof { .. }
    )
}

/// Records one call of a command run by `execute_command`, timed from
/// `start` until the guard drops.
struct CmdStatGuard {
    name: &'static str,
    start: Option<u64>,
    port: u16,
    client_id: u64,
    /// Refused before it ran (NOAUTH, NOPERM, OOM, READONLY, ...): a
    /// rejected call, as Redis's rejectCommand counts it, not a call.
    rejected: std::cell::Cell<bool>,
    /// The slot its CPU time goes to (CLUSTER SLOT-STATS cpu-usec).
    slot: Option<u16>,
    /// While a HOTKEYS session runs: the command's keys and request bytes.
    hot: Option<(Vec<Bytes>, u64)>,
}

impl Drop for CmdStatGuard {
    fn drop(&mut self) {
        // A blocked command refused by ACL when data arrived is a rejected
        // call, as in Redis (it never ran).
        if self.rejected.get() || take_blocked_rejected(self.port, self.client_id) {
            record_rejected_stat(self.name);
            return;
        }
        let nanos = self.start.map_or(0, crate::cycleclock::nanos_since);
        record_cmd_stats(self.name, 1, nanos);
        if let Some((keys, net)) = self.hot.take() {
            crate::hotkeys::record(&keys, nanos, net);
        }
        if self.slot.is_some() && !crate::slot_stats::take_crossed() {
            crate::slot_stats::record_cpu(self.slot, nanos);
        }
    }
}

/// Command statistics for one batched pipeline. Calls are tallied per
/// command name; the time of each segment (the stretch between `restart`
/// and `flush`) is split across the commands counted in it in proportion
/// to their calls. That costs two clock reads per segment instead of two
/// per command.
struct CmdStatBatch {
    start: std::time::Instant,
    runs: smallvec::SmallVec<[(&'static str, u64); 8]>,
}

impl CmdStatBatch {
    fn new() -> Self {
        Self {
            start: std::time::Instant::now(),
            runs: smallvec::SmallVec::new(),
        }
    }

    #[inline]
    fn note(&mut self, name: &'static str) {
        if let Some(last) = self.runs.last_mut()
            && std::ptr::eq(last.0, name)
        {
            last.1 += 1;
        } else if let Some(run) = self.runs.iter_mut().find(|r| std::ptr::eq(r.0, name)) {
            run.1 += 1;
        } else {
            self.runs.push((name, 1));
        }
    }

    /// Ends the current segment and records its commands.
    fn flush(&mut self) {
        if self.runs.is_empty() {
            return;
        }
        let elapsed = self.start.elapsed().as_nanos();
        let total: u64 = self.runs.iter().map(|r| r.1).sum();
        for (name, calls) in self.runs.drain(..) {
            let nanos = elapsed * u128::from(calls) / u128::from(total);
            record_cmd_stats(name, calls, nanos as u64);
        }
    }

    /// Starts a new segment, leaving out the time since the last `flush`.
    fn restart(&mut self) {
        self.start = std::time::Instant::now();
    }
}

pub fn flush_local_cmd_stats() {
    LOCAL_CMD_STATS.with(|stats| {
        let mut local_map = stats.borrow_mut();
        if local_map.is_empty() {
            return;
        }
        {
            let mut global_map = CMD_STATS.write();
            for (&cmd, stat) in local_map.iter() {
                global_map
                    .entry(cmd.to_lowercase())
                    .or_default()
                    .merge(stat);
            }
        }
        local_map.clear();
    });
}

pub fn reset_local_cmd_stats() {
    LOCAL_CMD_STATS.with(|stats| stats.borrow_mut().clear());
    LOCAL_CMD_COUNT.with(|count| count.set(0));
}

pub static LATENCY_MONITOR_THRESHOLD: std::sync::atomic::AtomicI64 =
    std::sync::atomic::AtomicI64::new(0);
pub static LATENCY_EVENTS: std::sync::LazyLock<
    parking_lot::RwLock<std::collections::BTreeMap<String, Vec<(u64, u64)>>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(std::collections::BTreeMap::new()));

/// Name a command is counted under in INFO commandstats and LATENCY
/// HISTOGRAM (the `stat` of [`crate::resp::CmdSpec`]).
pub fn stat_cmd_name(cmd: &Command) -> &'static str {
    cmd.spec().stat
}

pub fn record_latency_event(event: &str, latency_ms: u64) {
    let thresh = LATENCY_MONITOR_THRESHOLD.load(Ordering::Relaxed);
    if thresh <= 0 || latency_ms < thresh as u64 {
        return;
    }
    let now_sec = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    {
        let mut map = LATENCY_EVENTS.write();
        let samples = map.entry(event.to_string()).or_default();
        if let Some(last) = samples.last_mut()
            && last.0 == now_sec
        {
            if latency_ms > last.1 {
                last.1 = latency_ms;
            }
            return;
        }
        samples.push((now_sec, latency_ms));
    }
}

pub fn write_latency_response(sub: &LatencySubcommand, out: &mut Vec<u8>) {
    match sub {
        LatencySubcommand::Latest => {
            let map = LATENCY_EVENTS.read();
            let active: Vec<_> = map.iter().filter(|(_, s)| !s.is_empty()).collect();
            write_resp_array_header(out, active.len());
            for (ev, samples) in active {
                let &(last_ts, last_lat) = samples.last().unwrap();
                let max_lat = samples.iter().map(|&(_, l)| l).max().unwrap_or(last_lat);
                write_resp_array_header(out, 4);
                write_resp_bulk(out, ev.as_bytes());
                write_resp_integer(out, last_ts as i64);
                write_resp_integer(out, last_lat as i64);
                write_resp_integer(out, max_lat as i64);
            }
        }
        LatencySubcommand::History(ev) => {
            if ev.is_empty() {
                out.extend_from_slice(
                    b"-ERR wrong number of arguments for 'latency|history' command\r\n",
                );
            } else {
                let map = LATENCY_EVENTS.read();
                if let Some(samples) = map.get(ev) {
                    write_resp_array_header(out, samples.len());
                    for &(ts, lat) in samples {
                        write_resp_array_header(out, 2);
                        write_resp_integer(out, ts as i64);
                        write_resp_integer(out, lat as i64);
                    }
                } else {
                    out.extend_from_slice(b"*0\r\n");
                }
            }
        }
        LatencySubcommand::Doctor => {
            out.extend_from_slice(b"+Dave, no latency spikes observed in your instance.\r\n");
        }
        LatencySubcommand::Reset(events) => {
            let mut map = LATENCY_EVENTS.write();
            let count = if events.is_empty() {
                let n = map.len() as i64;
                map.clear();
                n
            } else {
                let mut n = 0;
                for ev in events {
                    if map.remove(ev).is_some() {
                        n += 1;
                    }
                }
                n
            };
            write_resp_integer(out, count);
        }
        LatencySubcommand::Graph(ev) => {
            if ev.is_empty() {
                out.extend_from_slice(
                    b"-ERR wrong number of arguments for 'latency|graph' command\r\n",
                );
            } else {
                let map = LATENCY_EVENTS.read();
                if let Some(samples) = map.get(ev)
                    && !samples.is_empty()
                {
                    let high = samples.iter().map(|&(_, l)| l).max().unwrap_or(0);
                    let low = samples.iter().map(|&(_, l)| l).min().unwrap_or(0);
                    let graph = format!(
                        "{} - high {} ms, low {} ms (all time high {} ms)\n--------------------------------------------------------------------------------\n",
                        ev, high, low, high
                    );
                    write_resp_bulk(out, graph.as_bytes());
                } else {
                    let err = format!("-ERR No samples available for event '{}'\r\n", err_arg(ev));
                    out.extend_from_slice(err.as_bytes());
                }
            }
        }
        LatencySubcommand::Histogram(cmds) => {
            // Callers flush every shard's pending stats first.
            let map = CMD_STATS.read();
            let wanted: Vec<String> = cmds.iter().map(|c| c.to_lowercase()).collect();
            let mut matched: Vec<(&String, &CmdStat)> = map
                .iter()
                .filter(|&(k, stat)| {
                    stat.calls > 0
                        && (wanted.is_empty()
                            || wanted.iter().any(|c| {
                                k == c
                                    || (k.starts_with(c.as_str()) && k[c.len()..].starts_with('|'))
                            }))
                })
                .collect();
            matched.sort_by(|a, b| a.0.cmp(b.0));
            write_resp_array_header(out, matched.len() * 2);
            for (k, stat) in matched {
                write_resp_bulk(out, k.as_bytes());
                write_resp_array_header(out, 4);
                write_resp_bulk(out, b"calls");
                write_resp_integer(out, stat.calls as i64);
                write_resp_bulk(out, b"histogram_usec");
                // Like Redis: (bucket upper bound in usec, cumulative calls)
                // for every non-empty power-of-two bucket.
                let buckets = stat.hist.iter().filter(|&&n| n > 0).count();
                write_resp_array_header(out, buckets * 2);
                let mut cumulative = 0u64;
                for (i, &n) in stat.hist.iter().enumerate() {
                    if n > 0 {
                        cumulative += n;
                        write_resp_integer(out, 1i64 << i);
                        write_resp_integer(out, cumulative as i64);
                    }
                }
            }
        }
        LatencySubcommand::Help => {
            let help_lines = [
                "LATENCY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "DOCTOR",
                "    Return a human readable latency analysis report.",
                "GRAPH <event>",
                "    Return an ASCII latency graph for the <event> class.",
                "HISTORY <event>",
                "    Return time-latency samples for the <event> class.",
                "LATEST",
                "    Return the latest latency samples for all events.",
                "RESET [<event> ...]",
                "    Reset latency data of one or more <event> classes.",
                "    (default: reset all data for all event classes)",
                "HISTOGRAM [<command> ...]",
                "    Return a cumulative distribution of latencies in the format of a histogram for the specified command names, or all commands if no command name is specified.",
                "HELP",
                "    Print this help.",
            ];
            write_resp_array_header(out, help_lines.len());
            for line in help_lines {
                write_resp_status(out, line);
            }
        }
    }
}

/// `timeout`: close a client connection after this many idle seconds
/// (0, the default, means never).
pub static CLIENT_IDLE_TIMEOUT_SECS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// `tcp-keepalive`: SO_KEEPALIVE idle time in seconds for client sockets
/// (0 disables keepalive). 300 like Redis.
pub static TCP_KEEPALIVE_SECS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(300);

/// `replica-read-only`: whether a replica rejects writes from its clients.
/// `stop-writes-on-bgsave-error` (Redis default yes).
pub static STOP_WRITES_ON_BGSAVE_ERROR: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);

/// Whether any command of a batch writes (by the same test as the
/// -READONLY check of `execute_command`).
pub(crate) fn batch_has_writes(commands: &[Command]) -> bool {
    commands
        .iter()
        .any(|c| c.is_write_command() || crate::aof::command_to_resp(c).is_some())
}

/// The `-MISCONF` reply for write commands while the server at `router`
/// cannot persist, as Redis refuses writes then: an AOF write is failing,
/// or the last RDB save failed with save points set and
/// `stop-writes-on-bgsave-error yes`. `None` when writes are allowed.
pub(crate) fn persistence_misconf(router: &Router) -> Option<String> {
    if let Some(e) = crate::aof::aof_write_misconf(router.port) {
        return Some(e);
    }
    if crate::snapshot::any_save_failing()
        && STOP_WRITES_ON_BGSAVE_ERROR.load(Ordering::Relaxed)
        && !crate::snapshot::state(router.base_port).last_save_ok()
        && !crate::config::save_points(router.base_port).is_empty()
    {
        return Some(
            "-MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk. Commands that may modify the data set are disabled, because this instance is configured to report errors during writes if RDB snapshotting fails (stop-writes-on-bgsave-error option). Please check the Redis logs for details about the RDB error.\r\n"
                .to_string(),
        );
    }
    None
}

/// `replica-serve-stale-data`: whether a replica whose master link is
/// down still serves its clients (yes, the Redis default); with no, only
/// commands flagged `stale` (see `command_info::serves_stale`) are, the
/// others get -MASTERDOWN.
pub static REPLICA_SERVE_STALE_DATA: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);

/// The -MASTERDOWN reply (without the leading `-`) when this server, a
/// replica with `replica-serve-stale-data no` and its master link down,
/// must refuse `cmd`; None otherwise.
pub(crate) fn masterdown_refuses(router: &Router, cmd: &Command) -> Option<&'static [u8]> {
    if !serving_stale_data(router.base_port) {
        return None;
    }
    let served = match cmd {
        // A script runs on a stale replica only if it says it may
        // (Redis decides from the script's flags, not FCALL's).
        Command::Fcall { function, .. } => {
            crate::scripting::function_has_flag(function, "allow-stale")
        }
        Command::Eval { script, .. } => crate::scripting::shebang_has_flag(script, "allow-stale"),
        Command::Evalsha { sha, .. } => crate::scripting::get_script(&String::from_utf8_lossy(sha))
            .is_some_and(|src| crate::scripting::shebang_has_flag(src.as_bytes(), "allow-stale")),
        _ => crate::command_info::serves_stale(acl_cmd_name(cmd)),
    };
    if served {
        return None;
    }
    Some(b"MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.\r\n")
}

/// Whether the server on `base_port` is a replica whose master link is
/// down with `replica-serve-stale-data no`: only commands flagged `stale`
/// (and scripts flagged `allow-stale`) may run.
pub(crate) fn serving_stale_data(base_port: u16) -> bool {
    if REPLICA_SERVE_STALE_DATA.load(Ordering::Relaxed)
        || !crate::replication::HAS_SLAVE_INSTANCE.load(Ordering::Relaxed)
    {
        return false;
    }
    let hub = crate::replication::cached_hub(base_port);
    hub.is_slave() && !hub.can_serve_replicas()
}

/// Inside an `allow-stale` script on such a replica: the error for a
/// command not flagged `stale`, as Redis refuses it there.
pub(crate) fn script_stale_refuses(port: u16, cmd: &Command) -> bool {
    serving_stale_data(node_port(port)) && !crate::command_info::serves_stale(acl_cmd_name(cmd))
}

pub(crate) const SCRIPT_STALE_ERR: &str = "ERR Can not execute the command on a stale replica. Please use a non-stale replica or the master";

pub static REPLICA_READ_ONLY: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);

/// `replica-ignore-maxmemory`: whether a replica leaves `maxmemory` to its
/// master (yes, the Redis default). A replica evicting on its own would
/// drop keys its master still has, and its keyspace would diverge.
pub static REPLICA_IGNORE_MAXMEMORY: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);

/// Whether the server on `port` skips `maxmemory` enforcement because it is
/// a replica and `replica-ignore-maxmemory` is on.
#[inline]
pub fn maxmemory_ignored_as_replica(port: u16) -> bool {
    REPLICA_IGNORE_MAXMEMORY.load(Ordering::Relaxed)
        && crate::replication::HAS_SLAVE_INSTANCE.load(Ordering::Relaxed)
        && crate::replication::cached_hub(port).is_slave()
}

/// Applies `tcp-keepalive` to an accepted client socket, like Redis's
/// anetKeepAlive: probes start after the idle time and are sent every third
/// of it, three times, before the peer is considered dead.
pub fn apply_tcp_keepalive(fd: std::os::unix::io::RawFd) {
    let secs = TCP_KEEPALIVE_SECS.load(Ordering::Relaxed);
    if secs == 0 {
        return;
    }
    // SAFETY: (for the closure's unsafe block) `val` is a live c_int on the stack and
    // optlen is its exact size; setsockopt only reads it. `fd` is the caller's
    // freshly accepted socket.
    let set = |level: libc::c_int, opt: libc::c_int, val: libc::c_int| unsafe {
        libc::setsockopt(
            fd,
            level,
            opt,
            &val as *const _ as *const libc::c_void,
            std::mem::size_of_val(&val) as libc::socklen_t,
        );
    };
    let idle = secs.min(i32::MAX as u64) as libc::c_int;
    set(libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1);
    set(libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, idle);
    set(libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, (idle / 3).max(1));
    set(libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 3);
}

/// How long the next read from this client may wait before the connection
/// is closed for being idle, or None if it must not time out. As in Redis,
/// MONITOR clients and Pub/Sub subscribers are exempt (replica links leave
/// this loop for the replication stream); blocked clients are not reading.
fn idle_read_limit(
    router: &Router,
    client_id: u64,
    registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
) -> Option<std::time::Duration> {
    let secs = CLIENT_IDLE_TIMEOUT_SECS.load(Ordering::Relaxed);
    if secs == 0 {
        return None;
    }
    if router.pubsub.borrow().clients.contains_key(&client_id)
        || registry
            .borrow()
            .get(&client_id)
            .is_some_and(|c| c.is_monitor)
    {
        return None;
    }
    Some(std::time::Duration::from_secs(secs))
}

pub static PAUSE_DEADLINE_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static PAUSE_WRITE_ONLY: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
pub static PAUSED_CLIENTS: std::sync::LazyLock<
    parking_lot::Mutex<Vec<(u16, u64, flume::Sender<()>)>>,
> = std::sync::LazyLock::new(|| parking_lot::Mutex::new(Vec::new()));

#[inline]
pub fn now_epoch_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn set_client_pause(timeout_ms: u64, write_only: bool) {
    if timeout_ms == 0 {
        let _ = unpause_clients();
        return;
    }
    let now = now_epoch_ms();
    let new_deadline = now.saturating_add(timeout_ms);
    let old_deadline = PAUSE_DEADLINE_MS.load(Ordering::SeqCst);
    if old_deadline > now {
        let old_write_only = PAUSE_WRITE_ONLY.load(Ordering::SeqCst);
        let merged_write_only = old_write_only && write_only;
        let merged_deadline = old_deadline.max(new_deadline);
        PAUSE_WRITE_ONLY.store(merged_write_only, Ordering::SeqCst);
        PAUSE_DEADLINE_MS.store(merged_deadline, Ordering::SeqCst);
    } else {
        PAUSE_WRITE_ONLY.store(write_only, Ordering::SeqCst);
        PAUSE_DEADLINE_MS.store(new_deadline, Ordering::SeqCst);
    }
}

pub fn unpause_clients() -> usize {
    PAUSE_DEADLINE_MS.store(0, Ordering::SeqCst);
    let mut list = PAUSED_CLIENTS.lock();
    let woken = list.len();
    for (_, _, tx) in list.drain(..) {
        let _ = tx.send(());
    }
    woken
}

#[inline]
pub fn is_client_paused() -> Option<(u64, bool)> {
    let dl = PAUSE_DEADLINE_MS.load(Ordering::Relaxed);
    if dl == 0 {
        return None;
    }
    let now = now_epoch_ms();
    // Times are whole milliseconds, so `now == dl` can still be up to 1ms
    // short of the full pause; only release once `dl` has passed.
    if now > dl {
        let _ = unpause_clients();
        return None;
    }
    let write_only = PAUSE_WRITE_ONLY.load(Ordering::Relaxed);
    Some((dl - now + 1, write_only))
}

#[inline]
pub fn paused_clients_count() -> usize {
    if is_client_paused().is_none() {
        return 0;
    }
    PAUSED_CLIENTS.lock().len()
}

/// Commands Redis flags `allow-busy`: served while a script runs past
/// `busy-reply-threshold`, when every other command gets `-BUSY`.
fn allowed_while_busy(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Auth { .. }
            | Command::Hello { .. }
            | Command::Client(
                ClientSubcommand::Caching(_)
                    | ClientSubcommand::GetName
                    | ClientSubcommand::GetRedir
                    | ClientSubcommand::Id
                    | ClientSubcommand::NoEvict(_)
                    | ClientSubcommand::NoTouch(_)
                    | ClientSubcommand::Reply(_)
                    | ClientSubcommand::SetInfo { .. }
                    | ClientSubcommand::SetName(_)
            )
            | Command::Discard
            | Command::FunctionKill
            | Command::FunctionStats
            | Command::Multi
            | Command::Quit
            | Command::Replconf(_)
            | Command::Reset
            | Command::ScriptKill
            | Command::Select(_)
            | Command::Shutdown { .. }
            | Command::Unwatch
            | Command::Watch(_)
    )
}

pub fn should_pause_command(cmd: &Command, write_only: bool) -> bool {
    if matches!(
        cmd,
        Command::Client(ClientSubcommand::Unpause | ClientSubcommand::Pause(..)) | Command::Quit
    ) {
        return false;
    }
    if !write_only {
        return true;
    }
    match cmd {
        Command::Eval {
            script, read_only, ..
        } => !*read_only && !crate::scripting::is_script_read_only(script),
        Command::Evalsha { sha, read_only, .. } => {
            !*read_only && !crate::scripting::is_sha_read_only(sha)
        }
        Command::Fcall {
            function,
            read_only,
            ..
        } => !*read_only && !crate::scripting::is_function_read_only(function),
        Command::Publish { .. }
        | Command::Spublish { .. }
        | Command::Pfcount { .. }
        | Command::Blpop { .. }
        | Command::Brpop { .. }
        | Command::Blmove { .. }
        | Command::Blmovem { .. }
        | Command::Blmpop { .. }
        | Command::Bzpopmin { .. }
        | Command::Bzpopmax { .. }
        | Command::Bzmpop { .. }
        | Command::Xreadgroup { .. } => true,
        _ => cmd.is_write_command(),
    }
}

const WRITE_SLOTS: usize = 64;
/// Write commands (and squashed batches with writes) executing now, past
/// the CLIENT PAUSE gate; slotted per thread so the count isn't one
/// contended cache line. See [`writes_running`].
static WRITES_RUNNING: [crate::mailbox::CachePadded<std::sync::atomic::AtomicUsize>; WRITE_SLOTS] =
    [const { crate::mailbox::CachePadded(std::sync::atomic::AtomicUsize::new(0)) }; WRITE_SLOTS];
static NEXT_WRITE_SLOT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

thread_local! {
    static MY_WRITE_SLOT: usize =
        NEXT_WRITE_SLOT.fetch_add(1, Ordering::Relaxed) % WRITE_SLOTS;
}

/// Counts a write as running (see [`writes_running`]) while it lives.
pub struct WriteRunning(Option<usize>);

impl WriteRunning {
    /// Counted before checking the pause (both SeqCst), so a pause and a
    /// write racing it see each other: either the write waits, or whoever
    /// paused sees it running.
    fn enter(counts: bool) -> Self {
        if !counts {
            return Self(None);
        }
        let slot = MY_WRITE_SLOT.with(|s| *s);
        WRITES_RUNNING[slot].fetch_add(1, Ordering::SeqCst);
        Self(Some(slot))
    }
}

impl Drop for WriteRunning {
    fn drop(&mut self) {
        if let Some(slot) = self.0 {
            WRITES_RUNNING[slot].fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// Write commands that passed the pause gate and haven't finished. Right
/// after pausing writes, some may still be running; once this is 0 every
/// write is applied and replicated, so the replication offset is final
/// (FAILOVER, and a shutdown waiting for replicas, compare it).
pub fn writes_running() -> usize {
    WRITES_RUNNING
        .iter()
        .map(|c| c.0.load(Ordering::SeqCst))
        .sum()
}

/// Whether `cmd` counts in [`writes_running`]: a write a pause holds, and
/// not one that may block (a blocked BLPOP changes nothing until a write
/// serves it).
fn counts_as_running_write(cmd: &Command) -> bool {
    should_pause_command(cmd, true) && !may_block(cmd)
}

/// Whether `cmd` is `DEBUG REBALANCE-SLOT`, which itself acquires the internal
/// rebalance barrier and therefore must not hold a `RebalanceInflightGuard`.
#[inline]
pub(super) fn is_rebalance_slot_cmd(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Debug(args) if args.first().is_some_and(|a| a.eq_ignore_ascii_case(b"rebalance-slot"))
    )
}

/// Whether `cmd` should hold a `RebalanceInflightGuard` across execution.
/// Excludes `DEBUG REBALANCE-SLOT` (self-deadlock), blocking commands that may
/// sleep waiting for external wakeups, and nested wrapper commands (MCP) that
/// delegate to an inner `execute_command`.
#[inline]
pub(super) fn should_guard_rebalance(cmd: &Command) -> bool {
    if is_rebalance_slot_cmd(cmd) || may_block(cmd) {
        return false;
    }
    #[cfg(feature = "mcp")]
    if matches!(cmd, Command::McpCall { .. } | Command::McpRpc(_)) {
        return false;
    }
    true
}

/// A squashed pipeline batch with writes, counted while it runs; None
/// (nothing counted) if writes are paused now: then it must take the
/// per-command path, which waits at the pause gate.
pub fn enter_write_batch(commands: &[Command]) -> Option<WriteRunning> {
    if crate::router::is_rebalance_paused() {
        return None;
    }
    let guard = WriteRunning::enter(commands.iter().any(counts_as_running_write));
    // Writes to slots being handed over wait on the per-command path.
    if guard.0.is_some() && crate::asm::any_write_pause() {
        return None;
    }
    // A congested replica (`repl-backpressure-threshold`) holds writes back
    // at the same gate.
    if guard.0.is_some()
        && (is_client_paused().is_some() || crate::replication::backpressure_active())
    {
        return None;
    }
    Some(guard)
}

struct PausedClientGuard {
    client_id: u64,
}

impl Drop for PausedClientGuard {
    fn drop(&mut self) {
        let mut list = PAUSED_CLIENTS.lock();
        list.retain(|&(_, cid, _)| cid != self.client_id);
    }
}

pub async fn wait_if_client_paused(port: u16, client_id: u64, cmd: &Command) -> WriteRunning {
    if in_tx(client_id) {
        return WriteRunning(None);
    }
    let counts = counts_as_running_write(cmd);
    let mut waited_for_replicas = false;
    loop {
        let running = WriteRunning::enter(counts);
        let Some((rem_ms, write_only)) = is_client_paused() else {
            // A replica falling behind holds the write back (once, bounded
            // by `repl-backpressure-max-delay`), then it checks the pause
            // again.
            if counts && !waited_for_replicas && crate::replication::backpressure_active() {
                drop(running);
                waited_for_replicas = true;
                crate::replication::backpressure_delay().await;
                continue;
            }
            return running;
        };
        if !should_pause_command(cmd, write_only) {
            return running;
        }
        drop(running);
        let (tx, rx) = flume::bounded(1);
        {
            let mut list = PAUSED_CLIENTS.lock();
            if !list.iter().any(|&(_, cid, _)| cid == client_id) {
                list.push((port, client_id, tx));
            }
        }
        let _guard = PausedClientGuard { client_id };
        let _ = monoio::time::timeout(
            std::time::Duration::from_millis(rem_ms.max(1)),
            rx.recv_async(),
        )
        .await;
        drop(_guard);
        if now_epoch_ms() > PAUSE_DEADLINE_MS.load(Ordering::Relaxed) {
            let _ = unpause_clients();
        }
    }
}

pub async fn wait_if_tx_paused(port: u16, client_id: u64, tx_queue: &[Command]) -> WriteRunning {
    let counts = tx_queue.iter().any(counts_as_running_write);
    let mut waited_for_replicas = false;
    loop {
        let running = WriteRunning::enter(counts);
        let Some((rem_ms, write_only)) = is_client_paused() else {
            // See wait_if_client_paused.
            if counts && !waited_for_replicas && crate::replication::backpressure_active() {
                drop(running);
                waited_for_replicas = true;
                crate::replication::backpressure_delay().await;
                continue;
            }
            return running;
        };
        let should_pause =
            !write_only || tx_queue.iter().any(|c| should_pause_command(c, write_only));
        if !should_pause {
            return running;
        }
        drop(running);
        let (tx, rx) = flume::bounded(1);
        {
            let mut list = PAUSED_CLIENTS.lock();
            if !list.iter().any(|&(_, cid, _)| cid == client_id) {
                list.push((port, client_id, tx));
            }
        }
        let _guard = PausedClientGuard { client_id };
        let _ = monoio::time::timeout(
            std::time::Duration::from_millis(rem_ms.max(1)),
            rx.recv_async(),
        )
        .await;
        drop(_guard);
        if now_epoch_ms() > PAUSE_DEADLINE_MS.load(Ordering::Relaxed) {
            let _ = unpause_clients();
        }
    }
}

pub static TOTAL_ERROR_REPLIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static ERROR_STATS: std::sync::LazyLock<parking_lot::RwLock<hashbrown::HashMap<String, u64>>> =
    std::sync::LazyLock::new(|| parking_lot::RwLock::new(hashbrown::HashMap::new()));
pub static FAILED_CMD_STATS: std::sync::LazyLock<
    parking_lot::RwLock<hashbrown::HashMap<String, u64>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(hashbrown::HashMap::new()));
pub static REJECTED_CMD_STATS: std::sync::LazyLock<
    parking_lot::RwLock<hashbrown::HashMap<String, u64>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(hashbrown::HashMap::new()));

/// Increments `map[key]` (lowercased when `lower`), allocating the key only
/// on first insert. Error replies can be hot (e.g. every write rejected
/// under `noeviction`), so the common case stays allocation-free.
fn bump_stat(map: &mut hashbrown::HashMap<String, u64>, key: &str, lower: bool) {
    let mut buf = [0u8; 64];
    let key = if lower && key.bytes().any(|b| b.is_ascii_uppercase()) {
        if key.len() <= buf.len() && key.is_ascii() {
            buf[..key.len()].copy_from_slice(key.as_bytes());
            buf[..key.len()].make_ascii_lowercase();
            // ASCII in, ASCII out.
            std::str::from_utf8(&buf[..key.len()]).unwrap_or(key)
        } else {
            *map.entry(key.to_lowercase()).or_insert(0) += 1;
            return;
        }
    } else {
        key
    };
    *map.entry_ref(key).or_insert(0) += 1;
}

pub fn record_rejected_stat(cmd_name: &str) {
    {
        let mut map = REJECTED_CMD_STATS.write();
        bump_stat(&mut map, cmd_name, true);
    }
}

pub fn record_failed_stat(cmd_name: &str) {
    {
        let mut map = FAILED_CMD_STATS.write();
        bump_stat(&mut map, cmd_name, true);
    }
}

/// Distinct error codes INFO errorstats tracks, as in Redis. Scripts can
/// reply errors with any code (`redis.error_reply`), so without a cap the
/// table grows without bound.
const ERROR_STATS_NUMBER: usize = 128;
/// Cleared when the cap is hit; CONFIG RESETSTAT sets it again.
static ERRORSTATS_ENABLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

pub fn record_error_stat(prefix: &str, cmd_name: Option<&str>) {
    TOTAL_ERROR_REPLIES.fetch_add(1, Ordering::Relaxed);
    if ERRORSTATS_ENABLED.load(Ordering::Relaxed) {
        let mut map = ERROR_STATS.write();
        if !ERRORSTATS_ENABLED.load(Ordering::Relaxed) {
            // Disabled by another thread while we waited for the lock.
        } else if map.len() >= ERROR_STATS_NUMBER && !map.contains_key(prefix) {
            let mut codes: Vec<&str> = map.keys().map(String::as_str).collect();
            codes.sort_unstable();
            crate::log_warning!(
                "Errorstats stopped adding new errors because the number of different errors reached {}; new errors will be reported as 'ERRORSTATS_DISABLED'. Use CONFIG RESETSTAT to reset errorstats.",
                ERROR_STATS_NUMBER
            );
            crate::log_warning!("Current errors code list: {}", codes.join(", "));
            map.clear();
            map.insert("ERRORSTATS_DISABLED".to_string(), 1);
            ERRORSTATS_ENABLED.store(false, Ordering::Relaxed);
        } else {
            bump_stat(&mut map, prefix, false);
        }
    }
    if let Some(cmd) = cmd_name {
        bump_stat(&mut FAILED_CMD_STATS.write(), cmd, true);
    }
}

pub fn reset_error_stats() {
    TOTAL_ERROR_REPLIES.store(0, Ordering::Relaxed);
    {
        let mut map = ERROR_STATS.write();
        map.clear();
        ERRORSTATS_ENABLED.store(true, Ordering::Relaxed);
    }
    {
        let mut map = FAILED_CMD_STATS.write();
        map.clear();
    }
    {
        let mut map = REJECTED_CMD_STATS.write();
        map.clear();
    }
}

pub static HAS_WATCHED_KEYS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

static GLOBAL_CLIENTS: std::sync::LazyLock<
    parking_lot::RwLock<hashbrown::HashMap<(u16, u64), GlobalClientEntry>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(hashbrown::HashMap::new()));

/// The registry entry of client `cid`, whichever of the node's ports it
/// connected on (client ids are unique in the process). CLIENT KILL looked
/// it up under the killer's own port, so on a cluster-mode node a client on
/// another shard port was reported killed but stayed connected.
/// The registry entry of client `cid` of the server on `base_port`. Client
/// ids are per-server sequences, so several servers in one process (tests
/// run many) hand out the same ids: the port must match too. A cluster-mode
/// node's shard N registers its clients under `base_port + N`.
fn global_client_entry(
    map: &hashbrown::HashMap<(u16, u64), GlobalClientEntry>,
    base_port: u16,
    shard_ports: u16,
    cid: u64,
) -> Option<&GlobalClientEntry> {
    (0..shard_ports.max(1)).find_map(|s| map.get(&(base_port.wrapping_add(s), cid)))
}

/// The number of client ports of `router`'s server, from its base port.
fn client_port_span(router: &Router) -> u16 {
    if router.cluster_enabled {
        router.num_shards as u16
    } else {
        1
    }
}

/// Whether `port` is one of the client ports of `router`'s server: the base
/// port, or any shard port in cluster mode. ACL tables are shared across those
/// ports, so ACL-driven disconnects must cover all of them.
fn is_server_client_port(router: &Router, port: u16) -> bool {
    port_in_span(router.base_port, client_port_span(router), port)
}

fn port_in_span(base_port: u16, span: u16, port: u16) -> bool {
    port >= base_port && u32::from(port) < u32::from(base_port) + u32::from(span.max(1))
}

/// Counts a command a script ran towards its calling client's `tot_cmds`.
pub fn inc_active_client_tot_cmds(port: u16) {
    let cid = requesting_client_id();
    if cid > 0
        && let Some(entry) = GLOBAL_CLIENTS.read().get(&(port, cid))
    {
        entry.stats.tot_cmds.fetch_add(1, Ordering::Relaxed);
    }
}

pub static HAS_MONITOR_CLIENTS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

static MONITOR_CLIENTS: std::sync::LazyLock<
    parking_lot::RwLock<Vec<(u16, u64, crate::transport::PushTarget)>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(Vec::new()));

#[inline(always)]
pub fn has_monitor_clients() -> bool {
    HAS_MONITOR_CLIENTS.load(Ordering::Relaxed)
}

/// Shard port -> the node's base port, for registries that are the node's
/// (MONITOR): in cluster mode every shard listens on its own port.
static NODE_PORTS: std::sync::LazyLock<parking_lot::RwLock<hashbrown::HashMap<u16, u16>>> =
    std::sync::LazyLock::new(|| parking_lot::RwLock::new(hashbrown::HashMap::new()));

/// Records that `shard_port` is a port of the node on `base_port`.
pub fn set_node_port(shard_port: u16, base_port: u16) {
    if shard_port != base_port {
        NODE_PORTS.write().insert(shard_port, base_port);
    }
}

/// The base port of the node `port` belongs to.
pub(crate) fn node_port(port: u16) -> u16 {
    NODE_PORTS.read().get(&port).copied().unwrap_or(port)
}

pub fn register_monitor_client(port: u16, client_id: u64, push: crate::transport::PushTarget) {
    // One node, one MONITOR feed: commands on every shard port reach every
    // monitor (keyed by the shard port, a monitor saw only its own port's).
    let port = node_port(port);
    let mut list = MONITOR_CLIENTS.write();
    if !list.iter().any(|(p, id, _)| *p == port && *id == client_id) {
        list.push((port, client_id, push));
    }
    HAS_MONITOR_CLIENTS.store(!list.is_empty(), Ordering::Release);
}

pub fn unregister_monitor_client(port: u16, client_id: u64) {
    if !has_monitor_clients() {
        return;
    }
    let port = node_port(port);
    let mut list = MONITOR_CLIENTS.write();
    let prev_len = list.len();
    list.retain(|(p, id, _)| !(*p == port && *id == client_id));
    if list.len() != prev_len {
        HAS_MONITOR_CLIENTS.store(!list.is_empty(), Ordering::Release);
    }
}

pub fn broadcast_monitor(port: u16, source_addr: &str, argv: &[Bytes]) {
    if !has_monitor_clients() || argv.is_empty() {
        return;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let mut line = format!(
        "+{}.{:06} [{} {}]",
        now.as_secs(),
        now.subsec_micros(),
        CURRENT_DB.get(),
        source_addr
    );
    for arg in argv {
        line.push_str(" \"");
        for &b in arg {
            match b {
                b'\\' => line.push_str("\\\\"),
                b'"' => line.push_str("\\\""),
                b'\n' => line.push_str("\\n"),
                b'\r' => line.push_str("\\r"),
                b'\t' => line.push_str("\\t"),
                0x20..=0x7e => line.push(b as char),
                _ => line.push_str(&format!("\\x{:02x}", b)),
            }
        }
        line.push('"');
    }
    line.push_str("\r\n");
    let bytes = line.as_bytes();
    let port = node_port(port);
    let list = MONITOR_CLIENTS.read();
    for (p, _, target) in list.iter() {
        if *p == port {
            target.push(bytes);
        }
    }
}

pub static RDB_KEY_SAVE_DELAY: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static RDB_BGSAVE_IN_PROGRESS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
pub static RDB_BGSAVE_ABORTED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn register_global_client(
    port: u16,
    client_id: u64,
    raw_fd: std::os::unix::io::RawFd,
    push: crate::transport::PushTarget,
    track_tx: flume::Sender<Vec<u8>>,
    is_resp3: bool,
    auth_user: String,
    is_pubsub: bool,
    stats: std::sync::Arc<ClientStats>,
) {
    GLOBAL_CLIENTS.write().insert(
        (port, client_id),
        GlobalClientEntry {
            raw_fd,
            push,
            track_tx,
            is_resp3,
            auth_user,
            is_pubsub,
            stats,
        },
    );
}

pub fn unregister_global_client(port: u16, client_id: u64) {
    GLOBAL_CLIENTS.write().remove(&(port, client_id));
}

pub fn update_global_client_resp3(port: u16, client_id: u64, is_resp3: bool) {
    if let Some(entry) = GLOBAL_CLIENTS.write().get_mut(&(port, client_id)) {
        entry.is_resp3 = is_resp3;
    }
}

pub fn update_global_client_auth(port: u16, client_id: u64, auth_user: &str) {
    if let Some(entry) = GLOBAL_CLIENTS.write().get_mut(&(port, client_id)) {
        entry.auth_user = auth_user.to_string();
    }
}

pub fn update_global_client_pubsub(port: u16, client_id: u64, is_pubsub: bool) {
    if let Some(entry) = GLOBAL_CLIENTS.write().get_mut(&(port, client_id)) {
        entry.is_pubsub = is_pubsub;
    }
}

static TRACKING_CLIENTS: std::sync::LazyLock<
    parking_lot::RwLock<hashbrown::HashMap<(u16, u64), ClientTracker>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(hashbrown::HashMap::new()));

pub static HAS_TRACKING_CLIENTS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub static TRACKING_TABLE_MAX_KEYS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(1_000_000);

/// `list-max-listpack-size`: positive, the most entries a list reports
/// `listpack` encoding with; -1 to -5, the most bytes (4 KB to 64 KB), as
/// Redis's list encoding switch.
pub static LIST_MAX_LISTPACK_SIZE: std::sync::atomic::AtomicI64 =
    std::sync::atomic::AtomicI64::new(-2);

pub static HASH_MAX_ENTRIES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(512);
pub static HASH_MAX_VALUE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(64);
pub static ALLOW_ACCESS_EXPIRED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Whether expired keys must be treated as live: set process-wide by `DEBUG
/// SET-ALLOW-ACCESS-EXPIRED`, or for this thread while it re-applies writes
/// ([`REPLAYING_WRITES`]).
#[inline]
pub fn access_expired_allowed() -> bool {
    ALLOW_ACCESS_EXPIRED.load(Ordering::Relaxed) || REPLAYING_WRITES.get()
}

/// Sets [`REPLAYING_WRITES`] for this thread until dropped.
pub struct ReplayingWrites(bool);

impl ReplayingWrites {
    #[inline]
    pub fn new() -> Self {
        ReplayingWrites(REPLAYING_WRITES.replace(true))
    }
}

impl Default for ReplayingWrites {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for ReplayingWrites {
    #[inline]
    fn drop(&mut self) {
        REPLAYING_WRITES.set(self.0);
    }
}
pub static PAUSE_CRON: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// `DEBUG CROSS-SHARD-MOVE-DELAY <microseconds>` (a test knob): how long a
/// cross-shard LMOVE / SMOVE waits between its pop and its push, so a test
/// can catch one half done.
pub static CROSS_SHARD_MOVE_DELAY_US: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
/// `client-default-resp` (Valkey 8): the protocol a new connection speaks
/// before any HELLO, and returns to on RESET. `true` = RESP3.
pub static CLIENT_DEFAULT_RESP3: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// `client-default-resp`'s value: `true` for 3, `false` for 2.
fn parse_client_default_resp(v: &str) -> Result<bool, String> {
    match v {
        "2" => Ok(false),
        "3" => Ok(true),
        _ => Err("client-default-resp must be 2 or 3".to_string()),
    }
}

#[inline]
fn client_default_resp3() -> bool {
    CLIENT_DEFAULT_RESP3.load(Ordering::Relaxed)
}
/// `DEBUG CROSS-SHARD-PUSH-DELAY <microseconds>` (a test knob): how long
/// the destination shard of a cross-shard LMOVE / SMOVE stalls before it
/// claims the push, so a test can make the source give up waiting.
pub static CROSS_SHARD_PUSH_DELAY_US: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
/// `DEBUG CROSS-SHARD-MOVE-TIMEOUT <milliseconds>`: how long the source of
/// a cross-shard LMOVE / SMOVE waits for the destination to take its push
/// before withdrawing it and undoing the pop (default 10 s).
pub static CROSS_SHARD_MOVE_TIMEOUT_MS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(10_000);
pub static ACTIVE_CLIENTS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static MAX_CLIENTS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(10000);
/// `max-keys-scan-limit`: maximum number of keys/entries `KEYS` may scan
/// before aborting/capping so a rogue `KEYS *` on a large keyspace cannot
/// stall the event loop. `0` (default) means unlimited for full Redis
/// compatibility.
pub static MAX_KEYS_SCAN_LIMIT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
/// Number of times a `KEYS` scan hit `max-keys-scan-limit`.
pub static KEYS_SCAN_GUARD_TRIPS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub static MAX_MEMORY_POLICY: parking_lot::RwLock<String> = parking_lot::RwLock::new(String::new());

static CONFIG_BACKUP_SEALED_TTL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(86400);
static CONFIG_MAXMEMORY_SAMPLES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(5);

/// A `maxmemory-samples` value: 1..=64, as in Redis.
fn maxmemory_samples_arg(val: &str) -> Result<u64, String> {
    match val.trim().parse::<u64>() {
        Ok(n) if (1..=64).contains(&n) => Ok(n),
        _ => Err("argument must be between 1 and 64 inclusive".to_string()),
    }
}

/// `maxmemory-samples`: how many keys eviction compares to pick its victim.
pub fn maxmemory_samples() -> usize {
    CONFIG_MAXMEMORY_SAMPLES
        .load(Ordering::Relaxed)
        .clamp(1, 64) as usize
}
static CONFIG_CLIENT_QUERY_BUFFER_LIMIT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(1073741824);
static CONFIG_KEY_LOAD_DELAY: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Smallest `client-query-buffer-limit` accepted, as in Redis (1mb).
const MIN_CLIENT_QUERY_BUFFER_LIMIT: u64 = 1024 * 1024;

/// `client-query-buffer-limit` in bytes: the most input a client may have
/// buffered for one command (a partially received command, or a complete
/// one) before it is disconnected. Read once per batch of input.
#[inline]
fn client_query_buffer_limit() -> usize {
    usize::try_from(CONFIG_CLIENT_QUERY_BUFFER_LIMIT.load(Ordering::Relaxed)).unwrap_or(usize::MAX)
}

/// Whether the incomplete command left in a client's query buffer after
/// parsing (`pending` bytes, all of it one partial frame) breaks `limit`.
#[inline(always)]
fn partial_query_over_limit(pending: usize, limit: usize) -> bool {
    pending > limit
}

/// Whether the complete command just parsed off the front of a query buffer
/// (which held `len_before` bytes and now holds `len_after`) breaks `limit`.
/// The first compare is almost always false, so a normal pipeline pays one
/// predictable branch per command.
#[inline(always)]
fn parsed_query_over_limit(len_before: usize, len_after: usize, limit: usize) -> bool {
    len_before > limit && len_before - len_after > limit
}

/// Counts and logs a client dropped for breaking client-query-buffer-limit
/// (Redis's wording; rate-limited, as many clients may break it at once).
fn client_query_limit_reached(client_id: u64, qbuf: usize) {
    static LOG_LIMIT: crate::log::RateLimit = crate::log::RateLimit::new();
    crate::server_stats::add(
        crate::server_stats::Stat::ClientQueryBufferLimitDisconnections,
        1,
    );
    if LOG_LIMIT.allow(std::time::Duration::from_secs(1)) {
        crate::log_warning!(
            "Closing client that reached max query buffer length: id={} qbuf={}",
            client_id,
            qbuf
        );
    }
}

/// `key-load-delay`: microseconds to pause after each key an RDB load
/// adds, like Redis (which uses it to make loads observable in tests).
/// Values <= 0 mean no pause.
pub fn key_load_delay_us() -> u64 {
    CONFIG_KEY_LOAD_DELAY.load(Ordering::Relaxed).max(0) as u64
}
static CONFIG_LUA_TIME_LIMIT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(5000);

/// `busy-reply-threshold` (alias `lua-time-limit`) in milliseconds: how long
/// a script runs before other clients get `-BUSY` (0: never).
pub fn busy_reply_threshold_ms() -> u64 {
    CONFIG_LUA_TIME_LIMIT.load(Ordering::Relaxed)
}
static CONFIG_OOM_SCORE_ADJ: std::sync::LazyLock<parking_lot::RwLock<String>> =
    std::sync::LazyLock::new(|| parking_lot::RwLock::new("no".to_string()));
static CONFIG_OOM_SCORE_ADJ_VALUES: std::sync::LazyLock<parking_lot::RwLock<String>> =
    std::sync::LazyLock::new(|| parking_lot::RwLock::new("0 200 800".to_string()));
static CONFIG_MAXMEMORY_CLIENTS: std::sync::LazyLock<parking_lot::RwLock<String>> =
    std::sync::LazyLock::new(|| parking_lot::RwLock::new("0".to_string()));
static CONFIG_BACKUPDIRNAME: std::sync::LazyLock<parking_lot::RwLock<String>> =
    std::sync::LazyLock::new(|| parking_lot::RwLock::new("backup".to_string()));

/// Whether a `maxmemory-clients` value asks for client eviction (anything
/// but 0 / 0%), which rudis does not implement.
/// `maxmemory-clients` in bytes (0: off, or given as a percentage).
static MAXMEMORY_CLIENTS_BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// `maxmemory-clients` as a percentage of `maxmemory` (0: given in bytes).
static MAXMEMORY_CLIENTS_PCT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Parses `maxmemory-clients`: bytes (`1gb`) or a percentage of
/// maxmemory (`10%`, at most 100); 0 turns client eviction off.
fn parse_maxmemory_clients(val: &str) -> Result<(u64, u64), String> {
    let val = val.trim();
    match val.strip_suffix('%') {
        Some(pct) => match pct.trim().parse::<u64>() {
            Ok(p) if p <= 100 => Ok((0, p)),
            _ => Err("percentage argument must be less or equal to 100".to_string()),
        },
        None => crate::tiering::parse_memory_bytes(val)
            .map(|b| (b, 0))
            .ok_or_else(|| "invalid maxmemory-clients".to_string()),
    }
}

/// The client memory limit `maxmemory-clients` sets on the server at
/// `port`, in bytes; 0 when off (also a percentage while maxmemory is 0).
pub fn maxmemory_clients_limit(port: u16) -> u64 {
    match MAXMEMORY_CLIENTS_PCT.load(Ordering::Relaxed) {
        0 => MAXMEMORY_CLIENTS_BYTES.load(Ordering::Relaxed),
        pct => crate::tiering::get_max_memory(port).saturating_mul(pct) / 100,
    }
}

/// Measures every client of this shard (`registry`) for the evictor
/// (`ClientStats::tot_mem`): its shard holds what tot-mem counts.
pub fn measure_client_memory(
    registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    port: u16,
    pubsub: &crate::pubsub::PubSubHub,
) {
    let now = Instant::now();
    for c in registry.borrow().values() {
        let idle = now.duration_since(c.last_active).as_secs();
        c.stats
            .tot_mem
            .store(client_tot_mem(c, idle, port, pubsub), Ordering::Relaxed);
    }
}

/// INFO memory's `mem_clients_slaves` and `mem_clients_normal`: the
/// clients' memory as last measured (tot-mem, once a second), replicas
/// apart from the others.
pub fn mem_clients_info() -> String {
    use std::sync::atomic::Ordering::Relaxed;
    let (mut replicas, mut normal) = (0u64, 0u64);
    for e in GLOBAL_CLIENTS.read().values() {
        if e.stats.killed.load(Relaxed) {
            continue;
        }
        let mem = e.stats.tot_mem.load(Relaxed) as u64;
        if e.stats.is_replica.load(Relaxed) {
            replicas += mem;
        } else {
            normal += mem;
        }
    }
    format!("mem_clients_slaves:{replicas}\r\nmem_clients_normal:{normal}\r\n")
}

/// `maxmemory-clients`: while the clients subject to eviction (not
/// replicas, not CLIENT NO-EVICT) hold more than the limit, closes the
/// biggest, as Redis evicts clients largest first. Runs on one shard for
/// the whole node (`port`: its base port), from the shards' measurements.
pub fn evict_clients(port: u16, limit: u64) {
    use std::sync::atomic::Ordering::Relaxed;
    let mut candidates: Vec<(usize, u64)> = Vec::new();
    let mut total: u64 = 0;
    {
        let map = GLOBAL_CLIENTS.read();
        for (&(p, id), e) in map.iter() {
            if node_port(p) != port
                || e.stats.killed.load(Relaxed)
                || e.stats.is_replica.load(Relaxed)
                || e.stats.no_evict.load(Relaxed)
            {
                continue;
            }
            let mem = e.stats.tot_mem.load(Relaxed);
            total += mem as u64;
            candidates.push((mem, id));
        }
    }
    if total <= limit {
        return;
    }
    candidates.sort_unstable_by(|a, b| b.cmp(a));
    for (mem, id) in candidates {
        if total <= limit {
            break;
        }
        if evict_client(port, id, mem) {
            total = total.saturating_sub(mem as u64);
        }
    }
}

/// `maxmemory-clients`, checked as client `id` (holding `my_mem` now)
/// grows, as Redis evicts on reading input and queueing MULTI commands:
/// if the evictable clients' memory is over the limit and this client is
/// the biggest, it is evicted at once (true: close it without running
/// what it sent). The 100 ms check handles the rest.
pub(crate) fn client_evicted_for_memory(port: u16, id: u64, my_mem: usize) -> bool {
    use std::sync::atomic::Ordering::Relaxed;
    let limit = maxmemory_clients_limit(port);
    if limit == 0 {
        return false;
    }
    let mut total = my_mem as u64;
    let mut biggest_other = 0;
    {
        let map = GLOBAL_CLIENTS.read();
        for (&(p, cid), e) in map.iter() {
            if node_port(p) != port {
                continue;
            }
            let exempt = e.stats.killed.load(Relaxed)
                || e.stats.is_replica.load(Relaxed)
                || e.stats.no_evict.load(Relaxed);
            if cid == id {
                if exempt {
                    return false;
                }
                e.stats.tot_mem.fetch_max(my_mem, Relaxed);
                continue;
            }
            if !exempt {
                let mem = e.stats.tot_mem.load(Relaxed);
                total += mem as u64;
                biggest_other = biggest_other.max(mem);
            }
        }
    }
    total > limit && my_mem >= biggest_other && evict_client(port, id, my_mem)
}

/// Closes client `id` for `maxmemory-clients` (as CLIENT KILL does), logs
/// and counts it. Returns whether it was still open.
fn evict_client(port: u16, id: u64, mem: usize) -> bool {
    let map = GLOBAL_CLIENTS.read();
    let Some((_, entry)) = map
        .iter()
        .find(|((p, cid), _)| *cid == id && node_port(*p) == port)
    else {
        return false;
    };
    if entry
        .stats
        .killed
        .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
        .is_err()
    {
        return false;
    }
    ACTIVE_CLIENTS.fetch_sub(1, Ordering::Relaxed);
    crate::server_stats::add(crate::server_stats::Stat::EvictedClients, 1);
    crate::log_verbose!(
        "Evicting client: id={} addr={} tot-mem={} (maxmemory-clients)",
        id,
        entry.stats.addr,
        mem
    );
    // SAFETY: shutdown(2) takes no pointers; the entry is read under the
    // GLOBAL_CLIENTS read lock and a connection removes its entry before
    // closing its socket (see close_client_over_output_limit).
    unsafe {
        libc::shutdown(entry.raw_fd, libc::SHUT_RDWR);
    }
    true
}

/// The process's `oom_score_adj` before rudis changed it: what `relative`
/// values add to, and what `oom-score-adj no` restores.
static OOM_SCORE_ADJ_BASE: std::sync::OnceLock<i32> = std::sync::OnceLock::new();
const OOM_SCORE_ADJ_PATH: &str = "/proc/self/oom_score_adj";

/// Parses `oom-score-adj-values`: three integers (master, replica,
/// background child) in -2000..=2000, as in Redis.
fn parse_oom_score_adj_values(val: &str) -> Result<[i32; 3], String> {
    let nums: Vec<i32> = val
        .split_whitespace()
        .map(|v| v.parse::<i32>().ok().filter(|n| (-2000..=2000).contains(n)))
        .collect::<Option<_>>()
        .ok_or(
            "Invalid oom-score-adj-values: each value must be an integer between -2000 and 2000",
        )?;
    <[i32; 3]>::try_from(nums).map_err(|_| "oom-score-adj-values must have 3 values".to_string())
}

/// The `oom_score_adj` to set for `mode`/`values` (or None for `no`, which
/// keeps `base`): `absolute` uses the value as is, `yes`/`relative` adds it
/// to `base`; clamped to the kernel's -1000..=1000.
fn oom_score_adj_target(
    mode: &str,
    values: &[i32; 3],
    base: i32,
    is_replica: bool,
) -> Result<Option<i32>, String> {
    let v = values[usize::from(is_replica)];
    let target = match mode.to_ascii_lowercase().as_str() {
        "no" => return Ok(None),
        "yes" | "relative" => base + v,
        "absolute" => v,
        _ => {
            return Err(
                "argument(s) must be one of the following: no, yes, relative, absolute".into(),
            );
        }
    };
    Ok(Some(target.clamp(-1000, 1000)))
}

/// Applies `oom-score-adj`/`oom-score-adj-values` for the current role
/// (master or replica) to the process, like Redis's `setOOMScoreAdj`.
pub fn apply_oom_score_adj(is_replica: bool) -> Result<(), String> {
    let read = || -> Option<i32> {
        std::fs::read_to_string(OOM_SCORE_ADJ_PATH)
            .ok()?
            .trim()
            .parse()
            .ok()
    };
    let mode = CONFIG_OOM_SCORE_ADJ.read().clone();
    let values = parse_oom_score_adj_values(&CONFIG_OOM_SCORE_ADJ_VALUES.read())?;
    if mode.eq_ignore_ascii_case("no") && OOM_SCORE_ADJ_BASE.get().is_none() {
        return Ok(()); // never changed it
    }
    let Some(&base) = OOM_SCORE_ADJ_BASE.get().or_else(|| {
        let base = read()?;
        Some(OOM_SCORE_ADJ_BASE.get_or_init(|| base))
    }) else {
        return Err("Failed to read the current oom_score_adj".into());
    };
    let target = oom_score_adj_target(&mode, &values, base, is_replica)?.unwrap_or(base);
    if read() == Some(target) {
        return Ok(());
    }
    std::fs::write(OOM_SCORE_ADJ_PATH, target.to_string()).map_err(|e| {
        crate::log_warning!("Unable to write oom_score_adj {}: {}", target, e);
        "Failed to set current oom_score_adj. Check server logs.".to_string()
    })
}
static CONFIG_SLAVEOF: std::sync::LazyLock<parking_lot::RwLock<String>> =
    std::sync::LazyLock::new(|| parking_lot::RwLock::new(String::new()));

pub fn set_max_clients(limit: usize) {
    MAX_CLIENTS.store(limit, Ordering::Relaxed);
}

#[inline]
pub fn max_keys_scan_limit() -> usize {
    MAX_KEYS_SCAN_LIMIT.load(Ordering::Relaxed)
}

#[inline]
pub fn set_max_keys_scan_limit(limit: usize) {
    MAX_KEYS_SCAN_LIMIT.store(limit, Ordering::Relaxed);
}

#[inline]
pub fn keys_scan_guard_trips() -> u64 {
    KEYS_SCAN_GUARD_TRIPS.load(Ordering::Relaxed)
}

/// When this process started, for INFO uptime.
static SERVER_START: std::sync::LazyLock<(std::time::Instant, String)> =
    std::sync::LazyLock::new(|| {
        // INFO run_id: 40 random hex characters, fixed for the process.
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let a = fxhash::hash64(&(seed, std::process::id()));
        let b = fxhash::hash64(&(a, seed.rotate_left(17)));
        let c = fxhash::hash64(&(b, a));
        let run_id = format!("{a:016x}{b:016x}{c:016x}")[..40].to_string();
        (std::time::Instant::now(), run_id)
    });

/// Called at startup so uptime counts from then, not from the first INFO.
pub fn mark_server_start() {
    std::sync::LazyLock::force(&SERVER_START);
}

/// The process fields of Redis's INFO server section (process_id, run_id,
/// uptime, executable, config_file, ...), which monitoring relies on.
fn server_info_process_fields() -> String {
    let (started, run_id) = &*SERVER_START;
    let uptime = started.elapsed().as_secs();
    let now_us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros();
    let executable = std::env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_default();
    let config_file = crate::config::ACTIVE_CONFIG_FILE
        .read()
        .as_ref()
        .map(|p| p.display().to_string())
        .unwrap_or_default();
    format!(
        "process_id:{}\r\nprocess_supervised:no\r\nrun_id:{}\r\nserver_time_usec:{}\r\nuptime_in_seconds:{}\r\nuptime_in_days:{}\r\nhz:10\r\nconfigured_hz:10\r\nlru_clock:{}\r\nexecutable:{}\r\nconfig_file:{}\r\nio_threads_active:0\r\nshutdown_in_milliseconds:{}\r\n",
        std::process::id(),
        run_id,
        now_us,
        uptime,
        uptime / 86400,
        (now_us / 1_000_000) as u64 & ((1 << 24) - 1),
        executable,
        config_file,
        crate::replication::shutdown_in_milliseconds(),
    )
}

/// INFO cpu from getrusage: the whole process (all shard threads).
fn info_cpu_section() -> String {
    let secs = |tv: libc::timeval| tv.tv_sec as f64 + tv.tv_usec as f64 / 1e6;
    let mut ru = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: getrusage writes one `rusage` into the pointer it is given;
    // `ru` is a valid, writable, properly aligned `rusage`. A zeroed
    // `rusage` is a valid value, so reading it after a failed call is fine.
    let ru = unsafe {
        libc::getrusage(libc::RUSAGE_SELF, ru.as_mut_ptr());
        ru.assume_init()
    };
    let (sys, user) = (secs(ru.ru_stime), secs(ru.ru_utime));
    format!(
        "# CPU\r\nused_cpu_sys:{sys:.6}\r\nused_cpu_user:{user:.6}\r\nused_cpu_sys_children:0.000000\r\nused_cpu_user_children:0.000000\r\nused_cpu_sys_main_thread:{sys:.6}\r\nused_cpu_user_main_thread:{user:.6}\r\n"
    )
}

pub fn get_max_clients() -> usize {
    MAX_CLIENTS.load(Ordering::Relaxed)
}

pub fn get_active_clients() -> usize {
    ACTIVE_CLIENTS.load(Ordering::Relaxed)
}

/// INFO `connected_clients`: connections other than replicas, as Redis
/// counts them (replicas are `connected_slaves`), so a master with
/// replicas does not look like it has clients that aren't there.
pub fn connected_clients(base_port: u16) -> usize {
    let replicas = crate::replication::cached_hub(base_port)
        .replicas
        .read()
        .len();
    connected_clients_of(get_active_clients(), replicas)
}

fn connected_clients_of(connections: usize, replicas: usize) -> usize {
    connections.saturating_sub(replicas)
}

pub fn set_max_memory_policy(policy: &str) {
    {
        let mut lock = MAX_MEMORY_POLICY.write();
        *lock = policy.to_lowercase();
        crate::table::LFU_ACTIVE.store(lock.contains("lfu"), Ordering::Relaxed);
    }
    crate::tiering::bump_maxmemory_epoch();
}

thread_local! {
    /// Set on a shard thread whose own io_uring ring could not be created
    /// (typically ENOMEM from RLIMIT_MEMLOCK) after the process-wide probe
    /// succeeded, so that shard serves on epoll.
    static SHARD_ON_EPOLL_FALLBACK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Shards that fell back to epoll after the process-wide io_uring probe
/// succeeded. Non-zero means `INFO` and the banner must not claim io_uring
/// for every shard.
static EPOLL_FALLBACK_SHARDS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Records that the calling shard thread runs on the epoll driver because its
/// io_uring ring could not be set up.
pub fn mark_shard_epoll_fallback() {
    SHARD_ON_EPOLL_FALLBACK.with(|f| f.set(true));
    EPOLL_FALLBACK_SHARDS.fetch_add(1, Ordering::Relaxed);
}

/// Number of shards running on epoll although io_uring is available.
pub fn epoll_fallback_shards() -> usize {
    EPOLL_FALLBACK_SHARDS.load(Ordering::Relaxed)
}

/// The I/O driver the calling thread actually runs on. monoio falls back to
/// epoll when io_uring is unavailable or `MONOIO_FORCE_LEGACY_DRIVER` is set,
/// and a single shard falls back when its own ring cannot be created, so this
/// must not be hard-coded. Called on a shard thread (e.g. from `INFO`), it
/// reports that shard's driver.
pub fn io_driver_name() -> &'static str {
    if monoio::utils::detect_uring() && !SHARD_ON_EPOLL_FALLBACK.with(|f| f.get()) {
        "io_uring"
    } else {
        "epoll"
    }
}

/// Why the process-wide io_uring probe failed, with the usual fix, for the
/// startup warning. Only meaningful when `monoio::utils::detect_uring()` is
/// false.
pub fn io_uring_unavailable_reason() -> String {
    if let Ok(v) = std::env::var("MONOIO_FORCE_LEGACY_DRIVER")
        && matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes")
    {
        return "MONOIO_FORCE_LEGACY_DRIVER is set".to_string();
    }
    #[cfg(target_os = "linux")]
    {
        let sysctl = std::fs::read_to_string("/proc/sys/kernel/io_uring_disabled")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        match io_uring::IoUring::new(2) {
            Ok(_) => "the kernel lacks io_uring operations rudis needs (kernel too old)".to_string(),
            Err(e) => match e.raw_os_error() {
                Some(libc::EPERM) if sysctl == "2" || sysctl == "1" => format!(
                    "io_uring_setup returned EPERM and sysctl kernel.io_uring_disabled={sysctl} \
                     disables io_uring for this process; set it to 0 on the host"
                ),
                Some(libc::EPERM) => "io_uring_setup returned EPERM: a seccomp profile blocks it \
                     (Docker's and containerd's default profiles do). In Docker, run with \
                     --security-opt seccomp=deploy/seccomp/rudis-io-uring.json --ulimit memlock=-1; \
                     in Kubernetes, use a Localhost seccomp profile that allows io_uring_setup, \
                     io_uring_enter and io_uring_register"
                    .to_string(),
                Some(libc::ENOSYS) => "io_uring_setup returned ENOSYS: the kernel has no io_uring \
                     (too old or built without it) or a sandbox such as gVisor does not \
                     implement it"
                    .to_string(),
                Some(libc::ENOMEM) => "io_uring_setup returned ENOMEM: the locked-memory limit is \
                     too low (ulimit -l / systemd LimitMEMLOCK=infinity / docker --ulimit memlock=-1)"
                    .to_string(),
                _ => format!("io_uring_setup failed: {e}"),
            },
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        "io_uring exists only on Linux".to_string()
    }
}

pub fn get_max_memory_policy() -> String {
    let lock = MAX_MEMORY_POLICY.read();
    if lock.is_empty() {
        "noeviction".to_string()
    } else {
        lock.clone()
    }
}

/// Serialises unit tests that mutate the process-global `maxmemory-policy`.
#[cfg(test)]
pub(crate) static MAX_MEMORY_POLICY_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// Whether `maxmemory-policy` is `noeviction` (the default), without
/// allocating.
pub fn max_memory_policy_is_noeviction() -> bool {
    let lock = MAX_MEMORY_POLICY.read();
    lock.is_empty() || lock.eq_ignore_ascii_case("noeviction")
}

pub const NOTIFY_KEYSPACE: u32 = 1 << 0; // K
pub const NOTIFY_KEYEVENT: u32 = 1 << 1; // E
pub const NOTIFY_GENERIC: u32 = 1 << 2; // g
pub const NOTIFY_STRING: u32 = 1 << 3; // $
pub const NOTIFY_LIST: u32 = 1 << 4; // l
pub const NOTIFY_SET: u32 = 1 << 5; // s
pub const NOTIFY_HASH: u32 = 1 << 6; // h
pub const NOTIFY_ZSET: u32 = 1 << 7; // z
pub const NOTIFY_EXPIRED: u32 = 1 << 8; // x
pub const NOTIFY_EVICTED: u32 = 1 << 9; // e
pub const NOTIFY_STREAM: u32 = 1 << 10; // t
pub const NOTIFY_KEY_MISS: u32 = 1 << 11; // m
pub const NOTIFY_MODULE: u32 = 1 << 12; // d
pub const NOTIFY_NEW: u32 = 1 << 13; // n
pub const NOTIFY_OVERWRITTEN: u32 = 1 << 14; // o
pub const NOTIFY_TYPE_CHANGED: u32 = 1 << 15; // c
/// Subkey (hash field) notification channels. Like `K`/`E` they select
/// where events go; the type letters (`h`) still select which events.
pub const NOTIFY_SUBKEYSPACE: u32 = 1 << 16; // S: __subkeyspace@<db>__:<key>
pub const NOTIFY_SUBKEYEVENT: u32 = 1 << 17; // T: __subkeyevent@<db>__:<event>
pub const NOTIFY_SUBKEYSPACEITEM: u32 = 1 << 18; // I: __subkeyspaceitem@<db>__:<key>\n<field>
pub const NOTIFY_SUBKEYSPACEEVENT: u32 = 1 << 19; // V: __subkeyspaceevent@<db>__:<event>|<key>
pub const NOTIFY_SUBKEY_CHANNELS: u32 =
    NOTIFY_SUBKEYSPACE | NOTIFY_SUBKEYEVENT | NOTIFY_SUBKEYSPACEITEM | NOTIFY_SUBKEYSPACEEVENT;

pub const NOTIFY_ALL: u32 = NOTIFY_GENERIC
    | NOTIFY_STRING
    | NOTIFY_LIST
    | NOTIFY_SET
    | NOTIFY_HASH
    | NOTIFY_ZSET
    | NOTIFY_EXPIRED
    | NOTIFY_EVICTED
    | NOTIFY_STREAM
    | NOTIFY_MODULE; // A

pub static NOTIFY_KEYSPACE_FLAGS: std::sync::atomic::AtomicU32 =
    std::sync::atomic::AtomicU32::new(0);
pub static NOTIFY_KEYSPACE_STR: parking_lot::RwLock<String> =
    parking_lot::RwLock::new(String::new());
/// Held by unit tests that change the process-wide notification flags.
#[cfg(test)]
pub(crate) static NOTIFY_FLAGS_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// Warns (at most once a minute) that writes are being refused with -OOM,
/// which Redis only reports to the client: operators should see it too.
#[cold]
fn log_oom_rejection(max_mem: u64, policy: &str) {
    static LOG_LIMIT: crate::log::RateLimit = crate::log::RateLimit::new();
    if LOG_LIMIT.allow(std::time::Duration::from_secs(60)) {
        crate::log_warning!(
            "WARNING: used memory is over 'maxmemory' ({} bytes) and maxmemory-policy '{}' cannot free enough: write commands are refused with -OOM",
            max_mem,
            policy
        );
    }
}

/// For SUBSCRIBE / PSUBSCRIBE / SSUBSCRIBE (`denyoom` in Redis): whether
/// used memory is over `maxmemory` after the policy had its chance to free
/// some, so the subscription is refused. Subscriptions take memory (the
/// channel names, the registry), and a client could otherwise grow it past
/// the limit without bound. `incoming` is the size of the names about to be
/// subscribed: Redis counts them in the client's query buffer, but rudis
/// may hold them in a pooled read buffer that was already allocated, so
/// used memory alone did not always show them (a 2 MB channel name under a
/// 2 MB limit was sometimes accepted).
async fn subscribe_over_maxmemory(router: &Router, client_id: u64, incoming: usize) -> bool {
    let max_mem = router.tier_stats.max_memory.load(Ordering::Relaxed);
    if max_mem == 0 || maxmemory_ignored_as_replica(router.base_port) {
        return false;
    }
    let policy = get_max_memory_policy();
    let mut over = if policy != "noeviction" {
        let mut scratch = Vec::new();
        !router
            .evict_until_under_maxmemory(max_mem as usize, &policy, client_id, &mut scratch)
            .await
    } else {
        router.over_maxmemory_checked().await && {
            router.check_auto_tier().await;
            router.over_maxmemory()
        }
    };
    if !over && incoming > 0 {
        router.over_maxmemory();
        router.refresh_published_usage().await;
        over = router.tier_stats.real_used_total(None) + incoming as i64 > max_mem as i64;
    }
    if over {
        log_oom_rejection(max_mem, &policy);
    }
    over
}

pub static ISOLATED_PANICS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[inline]
pub fn inc_isolated_panics() {
    ISOLATED_PANICS.fetch_add(1, Ordering::Relaxed);
}

#[inline]
pub fn get_isolated_panics() -> u64 {
    ISOLATED_PANICS.load(Ordering::Relaxed)
}

/// The cluster redirect (or -CLUSTERDOWN / -ASK) `cmd`'s key gets on this
/// node, written to `out`: whether there was one. Run for every command,
/// and when a command is queued in MULTI (Redis answers -MOVED then, and
/// the EXEC aborts).
async fn cluster_redirects(
    cmd: &Command,
    router: &Router,
    is_asking: bool,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    if let Some(key) = cmd_primary_key(cmd) {
        let slot = key_slot(key);
        let state = router.get_slot_state(slot);
        match state {
            crate::shard::SlotState::Moved(target) => {
                out.extend_from_slice(format!("-MOVED {} {}\r\n", slot, target).as_bytes());
                return true;
            }
            crate::shard::SlotState::Importing(source) => {
                if !is_asking {
                    out.extend_from_slice(format!("-MOVED {} {}\r\n", slot, source).as_bytes());
                    return true;
                }
            }
            crate::shard::SlotState::Migrating(target) => {
                let key_exists = router.exists(key.clone()).await;
                if !key_exists {
                    out.extend_from_slice(format!("-ASK {} {}\r\n", slot, target).as_bytes());
                    return true;
                }
            }
            crate::shard::SlotState::Stable => {
                if router.cluster_enabled || crate::cluster::has_active_cluster(router.base_port) {
                    let hub = crate::cluster::get_cluster_hub(router.base_port);
                    // A master cut off from the majority of masters serves
                    // no keys (Redis's minority rule; see
                    // `cluster::update_cluster_state`).
                    if hub.is_down()
                        && (cmd.is_write_command()
                            || !hub.allow_reads_when_down.load(Ordering::Relaxed))
                    {
                        out.extend_from_slice(b"-CLUSTERDOWN The cluster is down\r\n");
                        return true;
                    }
                    // Never hold `my_slots` while taking `nodes` below: the
                    // cluster bus takes them the other way round.
                    // Like Redis, a READONLY client of a cluster replica gets
                    // reads for its master's slots served here.
                    let owns_slot = hub.owns_slot(slot)
                        || (!cmd.is_write_command()
                            && client_registry
                                .borrow()
                                .get(&client_id)
                                .is_some_and(|c| c.readonly)
                            && hub.replicates_slot(slot));
                    if owns_slot {
                        if router.cluster_enabled {
                            let target_shard = router.target_shard_for_slot(slot);
                            if target_shard != crate::router::SUBSHARDED_SLOT
                                && target_shard != router.shard_id
                            {
                                let target_port = hub.my_port() + target_shard as u16;
                                out.extend_from_slice(
                                    format!(
                                        "-MOVED {} {}:{}\r\n",
                                        slot,
                                        hub.endpoint(&hub.my_ip(), &hub.my_hostname()),
                                        target_port
                                    )
                                    .as_bytes(),
                                );
                                return true;
                            }
                        }
                    } else {
                        let nodes = hub.nodes.read();
                        if !nodes.is_empty()
                            && let Some(peer) = nodes.values().find(|n| {
                                n.is_master()
                                    && n.fail != crate::cluster::FailState::Fail
                                    && n.slots.iter().any(|&(s, e)| slot >= s && slot <= e)
                            })
                        {
                            out.extend_from_slice(
                                format!(
                                    "-MOVED {} {}:{}\r\n",
                                    slot,
                                    hub.endpoint(&peer.ip, &peer.hostname),
                                    peer.port_for_slot(slot)
                                )
                                .as_bytes(),
                            );
                            return true;
                        }
                        out.extend_from_slice(b"-CLUSTERDOWN Hash slot not served\r\n");
                        return true;
                    }
                }
            }
        }
    }
    false
}

/// Removes a connection from the cross-thread registries (GLOBAL_CLIENTS,
/// MONITOR) on drop. Declared after a stream is split so it runs before the
/// socket closes: other threads `shutdown`/`send` on the registered raw fd and
/// must never act on a closed, possibly reused, fd number. Idempotent with the
/// connection's own cleanup.
struct UnregisterFdOnDrop {
    port: u16,
    client_id: u64,
}

impl Drop for UnregisterFdOnDrop {
    fn drop(&mut self) {
        unregister_global_client(self.port, self.client_id);
        unregister_monitor_client(self.port, self.client_id);
    }
}

/// Unregisters a replica (and forgets its fd) however its master-side task
/// ends, including when the future is dropped part-way (connections run
/// under `catch_unwind`): otherwise the hub keeps buffering for a dead
/// replica and other threads may `send`/`shutdown` a reused fd number.
/// Unregistering is idempotent with the explicit calls.
struct ReplicaLink {
    hub: std::sync::Arc<crate::replication::ReplicationHub>,
    client_id: u64,
    repl: Option<std::sync::Arc<crate::replication::ConnectedReplica>>,
    /// The replica's `ip:port`, for "Connection with replica ... lost.".
    name: String,
    /// False for a dual-channel sync's RDB channel: the replica it
    /// registered lives on with its main connection.
    active: bool,
}

impl Drop for ReplicaLink {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Some(r) = self.repl.take() {
            // The writer task still holds the socket's write half: shut it
            // down so the replica sees the link end now (a link dropped
            // for a command with a reply would otherwise stay open).
            r.drop_link();
            r.detach_fd();
        }
        self.hub.unregister_replica(self.client_id);
        crate::log_notice!("Connection with replica {} lost.", self.name);
    }
}

/// [`ReplicaLink`] for a per-shard replication flow.
struct ShardFlowLink {
    hub: std::sync::Arc<crate::replication::ReplicationHub>,
    shard_id: usize,
    client_id: u64,
    flow: std::sync::Arc<crate::replication::ShardReplicaFlow>,
}

impl Drop for ShardFlowLink {
    fn drop(&mut self) {
        self.flow.detach_fd();
        self.hub
            .unregister_shard_flow(self.shard_id, self.client_id);
    }
}

/// How [`migrate_keys_to_node`] moves keys.
#[derive(Clone)]
pub(crate) struct MigrateOpts {
    /// The target database (MIGRATE's destination-db), selected first;
    /// `None` for slot migration (a cluster node has database 0 only).
    db: Option<u32>,
    /// Credentials for the target (MIGRATE AUTH / AUTH2).
    auth: Option<(Option<Bytes>, Bytes)>,
    /// Keep the source keys (MIGRATE COPY).
    copy: bool,
    /// Overwrite keys that already exist on the target.
    replace: bool,
    /// Limit for connecting to the target and for each read of its replies.
    timeout: std::time::Duration,
}

/// Timeout for moving one batch of keys during slot migration.
const SLOT_MIGRATION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Appends `args` to `out` as a RESP command (an array of bulk strings).
pub fn write_resp_command(out: &mut Vec<u8>, args: &[&[u8]]) {
    write_resp_array_header(out, args.len());
    for arg in args {
        write_resp_bulk(out, arg);
    }
}

/// Splits complete simple-string / integer / error replies off the front
/// of `buf` into `replies`: Ok for `+...` and `:...`, Err(message) for
/// `-...` and for any other reply type. Returns how many bytes were
/// consumed.
fn take_simple_replies(buf: &[u8], replies: &mut Vec<Result<(), String>>) -> usize {
    let mut pos = 0;
    while let Some(nl) = buf[pos..].windows(2).position(|w| w == b"\r\n") {
        let line = &buf[pos..pos + nl];
        replies.push(match line.first() {
            Some(b'+' | b':') => Ok(()),
            Some(b'-') => Err(String::from_utf8_lossy(&line[1..]).into_owned()),
            _ => Err(format!(
                "unexpected reply {:?}",
                String::from_utf8_lossy(line)
            )),
        });
        pos += nl + 2;
    }
    pos
}

/// Like Redis (`flushAllDataAndResetRDB`), with save points configured
/// FLUSHALL saves the now-empty dataset right away: otherwise the snapshot
/// on disk still held the flushed keys, and a crash or kill before the
/// next save brought them all back on restart. A BGSAVE that FLUSHALL just
/// aborted may still be winding down, so this waits for it briefly.
async fn save_empty_rdb_after_flushall(router: &Router) {
    if crate::config::save_points(router.base_port).is_empty() {
        return;
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match router.save_rdb().await {
            Ok(()) => return,
            Err(e) if e.contains("in progress") && std::time::Instant::now() < deadline => {
                monoio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            Err(e) => {
                crate::log_warning!("FLUSHALL: saving the empty dataset failed: {}", e);
                return;
            }
        }
    }
}

// Keyspace events of the hash commands. Kept out of line: in debug builds
// `execute_local_command` reserves stack for every arm's locals, and
// inlining these pushed deep call chains over the test threads' stack.

/// Seconds a cached MIGRATE connection may stay unused (Redis
/// `MIGRATE_SOCKET_CACHE_TTL`).
const MIGRATE_SOCKET_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(10);
/// Cached MIGRATE connections, server-wide (Redis `MIGRATE_SOCKET_CACHE_ITEMS`).
const MIGRATE_SOCKET_CACHE_ITEMS: usize = 64;
/// INFO `migrate_cached_sockets`.
static MIGRATE_CACHED_SOCKETS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

thread_local! {
    /// This thread's idle connections to MIGRATE targets, by "host:port"
    /// and credentials, with when each was last used. Like Redis, MIGRATE reuses them so a
    /// resharding tool calling it batch after batch doesn't reconnect
    /// every time.
    static MIGRATE_CACHE: RefCell<hashbrown::HashMap<Vec<u8>, (TcpStream, std::time::Instant)>> =
        RefCell::new(hashbrown::HashMap::new());
}

fn parse_bulk_str_from_resp(res: &[u8]) -> Option<Bytes> {
    if res.starts_with(b"$") && !res.starts_with(b"$-1") {
        let mut parts = res[1..].splitn(2, |&b| b == b'\r');
        let len_str = std::str::from_utf8(parts.next()?).ok()?;
        let len: usize = len_str.parse().ok()?;
        let rest = parts.next()?;
        let val_slice = rest.strip_prefix(b"\n")?;
        if val_slice.len() >= len {
            return Some(Bytes::copy_from_slice(&val_slice[..len]));
        }
    }
    None
}

fn parse_array_from_resp(res: &[u8]) -> Option<Vec<Bytes>> {
    if !res.starts_with(b"*") || res.starts_with(b"*-1") {
        return None;
    }
    let mut cur = &res[1..];
    let idx = cur.iter().position(|&b| b == b'\r')?;
    let count: usize = std::str::from_utf8(&cur[..idx]).ok()?.parse().ok()?;
    cur = &cur[idx + 2..];
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        if !cur.starts_with(b"$") || cur.starts_with(b"$-1") {
            return None;
        }
        cur = &cur[1..];
        let blk_idx = cur.iter().position(|&b| b == b'\r')?;
        let blk_len: usize = std::str::from_utf8(&cur[..blk_idx]).ok()?.parse().ok()?;
        cur = &cur[blk_idx + 2..];
        if cur.len() < blk_len + 2 {
            return None;
        }
        items.push(Bytes::copy_from_slice(&cur[..blk_len]));
        cur = &cur[blk_len + 2..];
    }
    Some(items)
}

fn parse_zpop_items(res: &[u8]) -> Option<Vec<(Bytes, f64)>> {
    if !res.starts_with(b"*") || res.starts_with(b"*-1") || res.starts_with(b"*0") {
        return None;
    }
    let mut cur = &res[1..];
    let idx = cur.iter().position(|&b| b == b'\r')?;
    let top_count: usize = std::str::from_utf8(&cur[..idx]).ok()?.parse().ok()?;
    cur = &cur[idx + 2..];
    if top_count == 0 {
        return None;
    }

    let mut items = Vec::new();
    if cur.starts_with(b"*2\r\n") {
        for _ in 0..top_count {
            if !cur.starts_with(b"*2\r\n") {
                return None;
            }
            cur = &cur[4..];
            if !cur.starts_with(b"$") {
                return None;
            }
            cur = &cur[1..];
            let m_len_idx = cur.iter().position(|&b| b == b'\r')?;
            let m_len: usize = std::str::from_utf8(&cur[..m_len_idx]).ok()?.parse().ok()?;
            cur = &cur[m_len_idx + 2..];
            let member = Bytes::copy_from_slice(&cur[..m_len]);
            cur = &cur[m_len + 2..];

            let score: f64 = if cur.starts_with(b",") {
                cur = &cur[1..];
                let s_idx = cur.iter().position(|&b| b == b'\r')?;
                let s_str = std::str::from_utf8(&cur[..s_idx]).ok()?;
                cur = &cur[s_idx + 2..];
                s_str.parse().ok()?
            } else if cur.starts_with(b"$") {
                cur = &cur[1..];
                let s_len_idx = cur.iter().position(|&b| b == b'\r')?;
                let s_len: usize = std::str::from_utf8(&cur[..s_len_idx]).ok()?.parse().ok()?;
                cur = &cur[s_len_idx + 2..];
                let s_str = std::str::from_utf8(&cur[..s_len]).ok()?;
                cur = &cur[s_len + 2..];
                s_str.parse().ok()?
            } else {
                return None;
            };
            items.push((member, score));
        }
    } else if cur.starts_with(b"$") {
        let num_pairs = top_count / 2;
        for _ in 0..num_pairs {
            if !cur.starts_with(b"$") {
                return None;
            }
            cur = &cur[1..];
            let m_len_idx = cur.iter().position(|&b| b == b'\r')?;
            let m_len: usize = std::str::from_utf8(&cur[..m_len_idx]).ok()?.parse().ok()?;
            cur = &cur[m_len_idx + 2..];
            let member = Bytes::copy_from_slice(&cur[..m_len]);
            cur = &cur[m_len + 2..];

            let score: f64 = if cur.starts_with(b",") {
                cur = &cur[1..];
                let s_idx = cur.iter().position(|&b| b == b'\r')?;
                let s_str = std::str::from_utf8(&cur[..s_idx]).ok()?;
                cur = &cur[s_idx + 2..];
                s_str.parse().ok()?
            } else if cur.starts_with(b"$") {
                cur = &cur[1..];
                let s_len_idx = cur.iter().position(|&b| b == b'\r')?;
                let s_len: usize = std::str::from_utf8(&cur[..s_len_idx]).ok()?.parse().ok()?;
                cur = &cur[s_len_idx + 2..];
                let s_str = std::str::from_utf8(&cur[..s_len]).ok()?;
                cur = &cur[s_len + 2..];
                s_str.parse().ok()?
            } else {
                return None;
            };
            items.push((member, score));
        }
    }
    Some(items)
}

pub fn write_command_getkeys(out: &mut Vec<u8>, cmd_args: &[Bytes]) {
    if cmd_args.is_empty() {
        out.extend_from_slice(b"-ERR Invalid number of arguments specified for command\r\n");
        return;
    }
    match crate::resp::build_command(cmd_args.to_vec()) {
        Ok(Some(Command::Unknown(_))) | Ok(None) => {
            out.extend_from_slice(b"-ERR Invalid command specified\r\n");
        }
        Err(_) => {
            out.extend_from_slice(b"-ERR Invalid arguments specified for command\r\n");
        }
        Ok(Some(inner_cmd)) => {
            let mut keys = Vec::new();
            for_each_cmd_key(&inner_cmd, |k| keys.push(Bytes::copy_from_slice(k)));
            write_resp_array_header(out, keys.len());
            for k in keys {
                write_resp_bulk(out, &k);
            }
        }
    }
}

pub fn write_command_getkeys_and_flags(out: &mut Vec<u8>, cmd_args: &[Bytes]) {
    if cmd_args.is_empty() {
        out.extend_from_slice(b"-ERR Invalid number of arguments specified for command\r\n");
        return;
    }
    match crate::resp::build_command(cmd_args.to_vec()) {
        Ok(Some(Command::Unknown(_))) | Ok(None) => {
            out.extend_from_slice(b"-ERR Invalid command specified\r\n");
        }
        Err(_) => {
            out.extend_from_slice(b"-ERR Invalid arguments specified for command\r\n");
        }
        Ok(Some(inner_cmd)) => {
            let mut items: Vec<(Bytes, &'static [&'static str])> = Vec::new();
            match &inner_cmd {
                Command::Set {
                    key,
                    condition,
                    get,
                    ..
                } => {
                    let flags: &'static [&'static str] = if *get {
                        &["RW", "access", "update"]
                    } else if !matches!(condition, crate::resp::SetCondition::None) {
                        &["RW", "update"]
                    } else {
                        &["OW", "update"]
                    };
                    items.push((key.clone(), flags));
                }
                Command::Mset(pairs) | Command::Msetex { pairs, .. } => {
                    for (k, _) in pairs {
                        items.push((k.clone(), &["OW", "update"]));
                    }
                }
                Command::Lmove {
                    source,
                    destination,
                    ..
                }
                | Command::Blmove {
                    source,
                    destination,
                    ..
                } => {
                    items.push((source.clone(), &["RW", "access", "delete"]));
                    items.push((destination.clone(), &["RW", "insert"]));
                }
                Command::Sort { key, store, .. } => {
                    items.push((key.clone(), &["RO", "access"]));
                    if let Some(dst) = store {
                        items.push(((**dst).clone(), &["OW", "update"]));
                    }
                }
                Command::Delex { key, condition } => {
                    let flags: &'static [&'static str] = if condition.is_some() {
                        &["RW", "delete"]
                    } else {
                        &["RM", "delete"]
                    };
                    items.push((key.clone(), flags));
                }
                _ => {
                    let default_flags: &'static [&'static str] = if inner_cmd.is_write_command() {
                        &["RW", "access", "update"]
                    } else {
                        &["RO", "access"]
                    };
                    for_each_cmd_key(&inner_cmd, |k| {
                        items.push((Bytes::copy_from_slice(k), default_flags))
                    });
                }
            }
            write_resp_array_header(out, items.len());
            for (k, flags) in items {
                write_resp_array_header(out, 2);
                write_resp_bulk(out, &k);
                write_resp_array_header(out, flags.len());
                for f in flags {
                    write_resp_bulk(out, f.as_bytes());
                }
            }
        }
    }
}

pub fn pattern_subst_and_field(pattern: &[u8], item: &[u8]) -> (Bytes, Option<Bytes>) {
    let mut arrow_pos = None;
    if let Some(star_pos) = pattern.iter().position(|&b| b == b'*') {
        if let Some(arrow_rel) = pattern[star_pos..].windows(2).position(|w| w == b"->") {
            let actual_arrow = star_pos + arrow_rel;
            if actual_arrow + 2 < pattern.len() {
                arrow_pos = Some(actual_arrow);
            }
        }
    } else if let Some(arrow) = pattern.windows(2).position(|w| w == b"->")
        && arrow + 2 < pattern.len()
    {
        arrow_pos = Some(arrow);
    }

    let (key_pat, field) = match arrow_pos {
        Some(pos) => (
            &pattern[..pos],
            Some(Bytes::copy_from_slice(&pattern[pos + 2..])),
        ),
        None => (pattern, None),
    };

    if let Some(star_idx) = key_pat.iter().position(|&b| b == b'*') {
        let mut key_buf = Vec::with_capacity(key_pat.len() + item.len());
        key_buf.extend_from_slice(&key_pat[..star_idx]);
        key_buf.extend_from_slice(item);
        key_buf.extend_from_slice(&key_pat[star_idx + 1..]);
        (Bytes::from(key_buf), field)
    } else {
        (Bytes::copy_from_slice(key_pat), field)
    }
}

async fn handle_bzpop(
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
    keys: Vec<Bytes>,
    timeout: f64,
    is_min: bool,
) -> bool {
    let mut popped: Option<(Bytes, Bytes, f64)> = None;
    for k in &keys {
        let target = router.target_shard(k);
        if target == router.shard_id {
            let mut db = router.local_db.borrow_mut();
            if !db.exists(k) {
                continue;
            }
            let res = if is_min {
                db.zpopmin(k, 1)
            } else {
                db.zpopmax(k, 1)
            };
            match res {
                Ok(mut items) => {
                    if let Some((m, s)) = items.pop() {
                        let rep_cmd = if is_min {
                            Command::Zpopmin {
                                key: k.clone(),
                                count: Some(1),
                            }
                        } else {
                            Command::Zpopmax {
                                key: k.clone(),
                                count: Some(1),
                            }
                        };
                        if let Some(bytes) = crate::aof::command_to_resp(&rep_cmd) {
                            if let Some(aof_w) = &router.aof() {
                                aof_w.borrow_mut().append(&bytes);
                            }
                            if crate::replication::has_connected_replicas(router.base_port) {
                                crate::replication::propagate_shard_bytes(
                                    router.base_port,
                                    router.shard_id,
                                    &bytes,
                                );
                            }
                        }
                        popped = Some((k.clone(), m, s));
                        break;
                    }
                }
                Err(err) => {
                    write_resp_err(out, err);
                    return false;
                }
            }
        } else {
            let remote_cmd = if is_min {
                Command::Zpopmin {
                    key: k.clone(),
                    count: Some(1),
                }
            } else {
                Command::Zpopmax {
                    key: k.clone(),
                    count: Some(1),
                }
            };
            let remote_res = router.execute_remote(target, remote_cmd).await;
            if remote_res.starts_with(b"-WRONGTYPE") {
                out.extend_from_slice(&remote_res);
                return false;
            }
            if let Some(mut items) = parse_zpop_items(&remote_res)
                && let Some((m, s)) = items.pop()
            {
                popped = Some((k.clone(), m, s));
                break;
            }
        }
    }

    if let Some((k, m, s)) = popped {
        format_bzpop_response(out, &k, &m, s);
        return false;
    }

    if in_tx(client_id) {
        write_resp_null_array(out);
        return false;
    }

    let _guard = BlockedClientGuard {
        port: router.port,
        client_id,
    };
    let (tx, rx) = flume::bounded(1);
    let pop_type = if is_min {
        crate::block::ZSetPopType::Min
    } else {
        crate::block::ZSetPopType::Max
    };
    {
        let hub_arc = crate::block::get_block_hub_for_port(router.port);
        let mut hub = hub_arc.lock();
        hub.register_blocked_zset_client(client_id, tx.clone());
        for k in &keys {
            hub.register_zset_waiter(client_id, k.clone(), pop_type, 1, false, tx.clone());
        }
    }
    recheck_blocking_keys(router, keys.iter());

    let raw_fd = client_registry.borrow().get(&client_id).map(|c| c.raw_fd);
    let (recv_res, client_disconnected) = wait_for_blocked_result(&rx, timeout, raw_fd).await;
    if client_disconnected {
        return true;
    }

    match recv_res {
        Some(crate::block::BlockedZSetResult::Popped { key, mut items, .. }) => {
            // The block hub logged and replicated the pop on the key's shard.
            if let Some((m, s)) = items.pop() {
                format_bzpop_response(out, &key, &m, s);
            } else {
                write_resp_null_array(out);
            }
        }
        Some(crate::block::BlockedZSetResult::Unblocked(
            crate::block::ClientUnblockType::NoPerm,
        )) => {
            out.extend_from_slice(BLOCKED_NOPERM_REPLY);
        }
        Some(crate::block::BlockedZSetResult::Unblocked(
            crate::block::ClientUnblockType::Error,
        )) => {
            out.extend_from_slice(RESP_ERR_UNBLOCKED);
        }
        Some(crate::block::BlockedZSetResult::Unblocked(
            crate::block::ClientUnblockType::Moved(slot),
        )) => {
            blocked_moved_reply(router, slot, out);
        }
        _ => {
            write_resp_null_array(out);
        }
    }
    false
}

async fn fetch_remote_set(
    router: &Router,
    key: &Bytes,
) -> Result<hashbrown::HashSet<Bytes>, Vec<u8>> {
    let target = router.target_shard(key);
    let cmd = Command::Smembers(key.clone());
    let raw = exec_on_shard_resp2(router, target, cmd).await;
    if raw.starts_with(b"-") {
        return Err(raw);
    }
    let mut set = hashbrown::HashSet::new();
    let mut pos = 0usize;
    if pos < raw.len()
        && raw[pos] == b'*'
        && let Some(nl) = raw[pos..].iter().position(|&b| b == b'\n')
    {
        pos += nl + 1;
        while pos < raw.len() {
            if raw[pos] != b'$' {
                break;
            }
            let Some(len_nl) = raw[pos..].iter().position(|&b| b == b'\n') else {
                break;
            };
            let len_str = std::str::from_utf8(&raw[pos + 1..pos + len_nl - 1]).unwrap_or("0");
            let bulk_len: usize = len_str.parse().unwrap_or(0);
            pos += len_nl + 1;
            if pos + bulk_len + 2 > raw.len() {
                break;
            }
            let val = Bytes::copy_from_slice(&raw[pos..pos + bulk_len]);
            pos += bulk_len + 2;
            set.insert(val);
        }
    }
    Ok(set)
}

/// Runs `cmd` on `shard` with its reply in RESP2, for callers that parse
/// it (a RESP3 client would otherwise get maps, sets and doubles there).
async fn exec_on_shard_resp2(router: &Router, shard: usize, cmd: Command) -> Vec<u8> {
    if shard == router.shard_id {
        let prev = CURRENT_CLIENT_RESP3.replace(false);
        let mut out = Vec::new();
        execute_local_command(&cmd, &mut router.local_db.borrow_mut(), &mut out, None);
        CURRENT_CLIENT_RESP3.set(prev);
        out
    } else {
        router.execute_remote_proto(shard, cmd, false).await
    }
}

async fn fetch_key_type(router: &Router, key: &Bytes) -> String {
    let target = router.target_shard(key);
    let type_cmd = Command::Type(key.clone());
    let t_raw = exec_on_shard_resp2(router, target, type_cmd).await;
    if t_raw.starts_with(b"+") {
        String::from_utf8_lossy(&t_raw[1..t_raw.len().saturating_sub(2)]).to_string()
    } else {
        "none".to_string()
    }
}

async fn fetch_remote_zset(
    router: &Router,
    key: &Bytes,
) -> Result<hashbrown::HashMap<Bytes, f64>, Vec<u8>> {
    let target = router.target_shard(key);
    let type_cmd = Command::Type(key.clone());
    let t_raw = exec_on_shard_resp2(router, target, type_cmd).await;
    if t_raw.as_slice() == b"+none\r\n" {
        return Ok(hashbrown::HashMap::new());
    }
    if t_raw.as_slice() == b"+set\r\n" {
        let set = fetch_remote_set(router, key).await?;
        return Ok(set.into_iter().map(|m| (m, 1.0)).collect());
    }
    if t_raw.as_slice() != b"+zset\r\n" {
        return Err(errors::WRONGTYPE_REPLY.to_vec());
    }
    let zrange_cmd = Command::Zrange {
        key: key.clone(),
        opts: crate::table::ZRangeOpts {
            start: 0,
            stop: -1,
            with_scores: true,
            ..crate::table::ZRangeOpts::default()
        },
    };
    let raw = exec_on_shard_resp2(router, target, zrange_cmd).await;
    if raw.starts_with(b"-") {
        return Err(raw);
    }
    let mut items = Vec::new();
    let mut pos = 0usize;
    if pos < raw.len()
        && raw[pos] == b'*'
        && let Some(nl) = raw[pos..].iter().position(|&b| b == b'\n')
    {
        pos += nl + 1;
        while pos < raw.len() {
            if raw[pos] != b'$' {
                break;
            }
            let Some(len_nl) = raw[pos..].iter().position(|&b| b == b'\n') else {
                break;
            };
            let len_str = std::str::from_utf8(&raw[pos + 1..pos + len_nl - 1]).unwrap_or("0");
            let bulk_len: usize = len_str.parse().unwrap_or(0);
            pos += len_nl + 1;
            if pos + bulk_len + 2 > raw.len() {
                break;
            }
            let val = Bytes::copy_from_slice(&raw[pos..pos + bulk_len]);
            pos += bulk_len + 2;
            items.push(val);
        }
    }
    let mut map = hashbrown::HashMap::with_capacity(items.len() / 2);
    for pair in items.as_chunks::<2>().0 {
        let score: f64 = std::str::from_utf8(&pair[1])
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        map.insert(pair[0].clone(), score);
    }
    Ok(map)
}

fn extract_stream_blocks(raw: &[u8]) -> Vec<&[u8]> {
    let mut blocks = Vec::new();
    if raw.is_empty()
        || raw.starts_with(b"$-1")
        || raw.starts_with(b"_\r\n")
        || raw.starts_with(b"*0\r\n")
        || raw.starts_with(b"-")
    {
        return blocks;
    }
    if raw[0] != b'*' {
        return blocks;
    }
    let Some(first_nl) = raw.iter().position(|&b| b == b'\n') else {
        return blocks;
    };
    let mut pos = first_nl + 1;
    while pos < raw.len() {
        if raw[pos] != b'*' {
            break;
        }
        let block_start = pos;
        let Some(nl1) = raw[pos..].iter().position(|&b| b == b'\n') else {
            break;
        };
        pos += nl1 + 1;
        if pos >= raw.len() || raw[pos] != b'$' {
            break;
        }
        let Some(nl2) = raw[pos..].iter().position(|&b| b == b'\n') else {
            break;
        };
        let klen: usize = std::str::from_utf8(&raw[pos + 1..pos + nl2 - 1])
            .unwrap_or("0")
            .parse()
            .unwrap_or(0);
        pos += nl2 + 1 + klen + 2;
        if pos >= raw.len() || raw[pos] != b'*' {
            break;
        }
        let Some(nl3) = raw[pos..].iter().position(|&b| b == b'\n') else {
            break;
        };
        let num_entries: usize = std::str::from_utf8(&raw[pos + 1..pos + nl3 - 1])
            .unwrap_or("0")
            .parse()
            .unwrap_or(0);
        pos += nl3 + 1;
        let mut ok = true;
        for _ in 0..num_entries {
            if pos >= raw.len() || raw[pos] != b'*' {
                ok = false;
                break;
            }
            let Some(enl1) = raw[pos..].iter().position(|&b| b == b'\n') else {
                ok = false;
                break;
            };
            pos += enl1 + 1;
            if pos >= raw.len() || raw[pos] != b'$' {
                ok = false;
                break;
            }
            let Some(enl2) = raw[pos..].iter().position(|&b| b == b'\n') else {
                ok = false;
                break;
            };
            let idlen: usize = std::str::from_utf8(&raw[pos + 1..pos + enl2 - 1])
                .unwrap_or("0")
                .parse()
                .unwrap_or(0);
            pos += enl2 + 1 + idlen + 2;
            if pos >= raw.len() || raw[pos] != b'*' {
                ok = false;
                break;
            }
            let Some(enl3) = raw[pos..].iter().position(|&b| b == b'\n') else {
                ok = false;
                break;
            };
            let num_fields_kv: usize = std::str::from_utf8(&raw[pos + 1..pos + enl3 - 1])
                .unwrap_or("0")
                .parse()
                .unwrap_or(0);
            pos += enl3 + 1;
            for _ in 0..num_fields_kv {
                if pos >= raw.len() || raw[pos] != b'$' {
                    ok = false;
                    break;
                }
                let Some(fnl) = raw[pos..].iter().position(|&b| b == b'\n') else {
                    ok = false;
                    break;
                };
                let flen: usize = std::str::from_utf8(&raw[pos + 1..pos + fnl - 1])
                    .unwrap_or("0")
                    .parse()
                    .unwrap_or(0);
                pos += fnl + 1 + flen + 2;
            }
            if !ok {
                break;
            }
        }
        if !ok {
            break;
        }
        let block_end = pos;
        blocks.push(&raw[block_start..block_end]);
    }
    blocks
}

async fn query_cross_shard_streams(
    router: &Router,
    cmd: &Command,
) -> Result<Vec<Vec<u8>>, Vec<u8>> {
    let (keys, ids): (&[Bytes], &[String]) = match cmd {
        Command::Xread { keys, ids, .. } => (keys.as_slice(), ids.as_slice()),
        Command::Xreadgroup { keys, ids, .. } => (keys.as_slice(), ids.as_slice()),
        _ => return Ok(Vec::new()),
    };
    let mut shard_keys: hashbrown::HashMap<usize, (Vec<Bytes>, Vec<String>)> =
        hashbrown::HashMap::new();
    for (k, id) in keys.iter().zip(ids.iter()) {
        let s = router.target_shard(k);
        let entry = shard_keys.entry(s).or_default();
        entry.0.push(k.clone());
        entry.1.push(id.clone());
    }

    let mut shard_ids: Vec<usize> = shard_keys.keys().copied().collect();
    shard_ids.sort_unstable();

    let mut all_stream_blocks = Vec::new();
    for s in shard_ids {
        let (sub_keys, sub_ids) = shard_keys.remove(&s).unwrap();
        let sub_cmd = match cmd {
            Command::Xread {
                count,
                maxcount,
                maxsize,
                ..
            } => Command::Xread {
                count: *count,
                maxcount: *maxcount,
                maxsize: *maxsize,
                block_ms: None,
                keys: sub_keys,
                ids: sub_ids,
            },
            Command::Xreadgroup {
                group,
                consumer,
                count,
                maxcount,
                maxsize,
                noack,
                claim,
                ..
            } => Command::Xreadgroup {
                group: group.clone(),
                consumer: consumer.clone(),
                count: *count,
                maxcount: *maxcount,
                maxsize: maxsize.clone(),
                block_ms: None,
                noack: *noack,
                claim: claim.clone(),
                keys: Box::new(sub_keys),
                ids: Box::new(sub_ids),
            },
            _ => continue,
        };

        let raw = if s == router.shard_id {
            let mut tmp = Vec::new();
            execute_local_command(
                &sub_cmd,
                &mut router.local_db.borrow_mut(),
                &mut tmp,
                router.aof().as_deref(),
            );
            tmp
        } else {
            router.execute_remote(s, sub_cmd).await
        };

        if raw.starts_with(b"-") {
            return Err(raw);
        }
        let blocks = extract_stream_blocks(&raw);
        for b in blocks {
            all_stream_blocks.push(b.to_vec());
        }
    }
    Ok(all_stream_blocks)
}

fn extract_xinfo_last_id(raw: &[u8]) -> Option<String> {
    const NEEDLE: &[u8] = b"last-generated-id\r\n$";
    let pos = raw.windows(NEEDLE.len()).position(|w| w == NEEDLE)?;
    let rem = &raw[pos + NEEDLE.len()..];
    let nl = rem.iter().position(|&b| b == b'\n')?;
    let len_str = std::str::from_utf8(&rem[..nl.saturating_sub(1)]).ok()?;
    let val_len: usize = len_str.parse().ok()?;
    let val_start = nl + 1;
    if val_start + val_len <= rem.len() {
        let id_str = std::str::from_utf8(&rem[val_start..val_start + val_len]).ok()?;
        Some(id_str.to_string())
    } else {
        None
    }
}

async fn resolve_stream_last_ids(router: &Router, keys: &[Bytes], ids: &[String]) -> Vec<String> {
    let mut resolved = Vec::with_capacity(ids.len());
    for (k, id) in keys.iter().zip(ids.iter()) {
        if id != "$" && id != "+" {
            resolved.push(id.clone());
            continue;
        }
        let target = router.target_shard(k);
        let last_id = if target == router.shard_id {
            router
                .local_db
                .borrow_mut()
                .table
                .stream_last_id(k)
                .map(|sid| sid.to_string())
        } else {
            let res = router
                .execute_remote(
                    target,
                    Command::Xinfo(crate::resp::XinfoSubcommand::Stream(k.clone())),
                )
                .await;
            extract_xinfo_last_id(&res)
        };
        resolved.push(last_id.unwrap_or_else(|| "0-0".to_string()));
    }
    resolved
}

/// Commands that move a connection out of the normal request loop.
fn is_mode_switch_cmd(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Subscribe(_)
            | Command::Psubscribe(_)
            | Command::Ssubscribe(_)
            | Command::Psync { .. }
            | Command::Sync
            | Command::DflyFlow { .. }
    ) || is_syncslots_start(cmd)
}

/// `CLUSTER SYNCSLOTS START ...`: a node importing slots from this one
/// (see `crate::asm::run_migrate_source`).
fn is_syncslots_start(cmd: &Command) -> bool {
    matches!(cmd, Command::SyncSlots(args) if args.first().is_some_and(|a| a.eq_ignore_ascii_case(b"START")))
}

const NOPERM_CHANNEL: &[u8] =
    b"-NOPERM this user has no permissions to access one of the channels used as arguments\r\n";

/// `appendfsync always`: if any AOF was appended to since this connection
/// last checked, makes every shard's AOF durable before its replies go out.
/// One relaxed load when no server in the process runs `always`.
#[inline]
/// Run before sending a batch's replies: under `appendfsync always` makes
/// its writes durable ([`aof_always_barrier`]); otherwise, if the batch had
/// writes and the AOF is on, gets them into the kernel first, as Redis does.
async fn aof_reply_barrier(
    router: &Router,
    seen: &mut u64,
    batch_writes: bool,
    progress: &[std::sync::Arc<crate::aof::AofProgress>],
) {
    aof_always_barrier(router, seen).await;
    if batch_writes && !crate::aof::appendfsync_is_always(router.base_port) {
        router.write_aof_through(progress).await;
    }
    // Shards hold replication bytes for a mailbox burst: an acknowledged
    // write must be in the stream (WAIT, a replica promoted after it).
    if batch_writes && crate::replication::has_connected_replicas(router.base_port) {
        crate::replication::wait_streams_flushed(router.base_port, router.num_shards).await;
    }
}

async fn aof_always_barrier(router: &Router, seen: &mut u64) {
    if !crate::aof::APPENDFSYNC_ALWAYS_ANY.load(Ordering::Relaxed) {
        return;
    }
    let now = crate::aof::AOF_APPENDS.load(Ordering::Relaxed);
    if now != *seen {
        *seen = now;
        if crate::aof::appendfsync_is_always(router.base_port) {
            router.sync_aof().await;
        }
    }
}

/// AUTH/ACL gate for mode-switching commands, which bypass execute_command.
/// Returns the error reply if the client may not run `cmd`; `None` otherwise
/// (and always `None` for commands that are not mode switches).
fn mode_switch_denied(
    cmd: &Command,
    port: u16,
    authenticated: bool,
    auth_user: &str,
) -> Option<Vec<u8>> {
    if !is_mode_switch_cmd(cmd) {
        return None;
    }
    if !authenticated {
        return Some(b"-NOAUTH Authentication required.\r\n".to_vec());
    }
    if !crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed) && auth_user == "default" {
        return None;
    }
    let name = acl_cmd_name(cmd);
    let denial = {
        let acl = crate::acl::get_acl_for_port(port);
        let guard = acl.read();
        let user = guard.users.get(auth_user)?;
        let first_arg = acl_first_arg(cmd);
        if user.can_execute_command_with_first_arg(name, first_arg.as_deref()) {
            acl_first_denied_channel(user, cmd).map(|ch| {
                (
                    crate::acl::AclDeniedReason::Channel,
                    String::from_utf8_lossy(ch).into_owned(),
                    NOPERM_CHANNEL.to_vec(),
                )
            })
        } else {
            let lower = name.to_lowercase();
            let reply = format!(
                "-NOPERM this user has no permissions to run the '{}' command\r\n",
                err_arg(&lower)
            )
            .into_bytes();
            Some((crate::acl::AclDeniedReason::Command, lower, reply))
        }
    };
    if let Some((reason, obj, reply)) = denial {
        let ctx = if in_tx(requesting_client_id()) {
            "multi"
        } else {
            "toplevel"
        };
        record_acl_denial(port, reason, ctx, &obj, auth_user, name);
        Some(reply)
    } else {
        None
    }
}

/// Redis' `enable-debug-command` / `enable-module-command` gate
/// (`allowProtectedAction`): the error reply if the client may not run
/// `cmd`, `None` otherwise. Anything but DEBUG/MODULE costs one tag compare.
fn protected_command_denied(
    cmd: &Command,
    base_port: u16,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
) -> Option<&'static [u8]> {
    let (setting, reply) = match cmd {
        Command::Debug(_) => (
            crate::netsec::enable_debug_command(base_port),
            crate::netsec::DEBUG_COMMAND_NOT_ALLOWED,
        ),
        // Like Redis, only loading and unloading modules is protected.
        Command::Unknown(name)
            if name.starts_with("MODULE ")
                && !matches!(name.as_str(), "MODULE LIST" | "MODULE HELP") =>
        {
            (
                crate::netsec::enable_module_command(base_port),
                crate::netsec::MODULE_COMMAND_NOT_ALLOWED,
            )
        }
        _ => return None,
    };
    let peer = client_registry
        .borrow()
        .get(&client_id)
        .map(|c| c.addr.ip());
    (!setting.allows(peer)).then_some(reply)
}

/// Commands Redis flags `loading`: what a client may run while a replica
/// loads its master's dataset. Everything else gets `-LOADING`.
fn allowed_while_loading(cmd: &Command) -> bool {
    if matches!(cmd, Command::ScriptKill | Command::FunctionKill) {
        return true;
    }
    let name = get_cmd_name(cmd);
    name.starts_with("client|")
        || name.starts_with("PUBSUB ")
        || matches!(
            name,
            "ACL"
                | "AUTH"
                | "COMMAND"
                | "CONFIG"
                | "DEBUG"
                | "HELLO"
                | "INFO"
                | "LATENCY"
                | "MONITOR"
                | "PSUBSCRIBE"
                | "PUBLISH"
                | "PUNSUBSCRIBE"
                | "QUIT"
                | "REPLCONF"
                | "REPLICAOF"
                | "RESET"
                | "ROLE"
                | "SELECT"
                | "SHUTDOWN"
                | "SLOWLOG"
                | "COMMANDLOG"
                | "LOLWUT"
                | "SPUBLISH"
                | "SSUBSCRIBE"
                | "SUBSCRIBE"
                | "SUNSUBSCRIBE"
                | "TIME"
                | "UNSUBSCRIBE"
        )
}

/// Commands allowed while loading ([`allowed_while_loading`]) that are
/// still refused during the startup load, because they would act on a
/// dataset only part loaded or replace it under the load: replication
/// (a full sync would be overwritten by the load), saving or reloading
/// (`DEBUG RELOAD`, ...), and turning AOF on (its rewrite would write the
/// part loaded so far).
fn refused_during_startup_load(cmd: &Command) -> bool {
    match cmd {
        Command::Replicaof { .. } => true,
        Command::Debug(args) => !args.first().is_some_and(|sub| {
            [b"log".as_slice(), b"sleep", b"help"]
                .iter()
                .any(|ok| sub.eq_ignore_ascii_case(ok))
        }),
        Command::ConfigSet(pairs) => pairs
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case(b"appendonly")),
        _ => false,
    }
}

/// Commands Redis flags `no-async-loading`: refused with `-LOADING` while
/// a replica loads its master's dataset asynchronously (the old dataset is
/// served meanwhile), because they would act on the replication link, save
/// the dataset about to be replaced, or change the cluster under the load.
/// Turning AOF on is refused too, as during any load.
fn refused_during_async_load(cmd: &Command) -> bool {
    use crate::resp::ClusterSubcommand as C;
    match cmd {
        Command::Replicaof { .. }
        | Command::Psync { .. }
        | Command::Sync
        | Command::Save
        | Command::Bgsave { .. }
        | Command::Bgrewriteaof => true,
        Command::Cluster(sub) => matches!(
            sub,
            C::AddSlots(_)
                | C::AddSlotsRange(_)
                | C::DelSlots(_)
                | C::DelSlotsRange(_)
                | C::SetSlot(..)
                | C::Meet { .. }
                | C::Failover { .. }
                | C::Forget(_)
                | C::Replicate(_)
                | C::SaveConfig
                | C::BumpEpoch
                | C::SetConfigEpoch(_)
                | C::FlushSlots
        ),
        Command::ConfigSet(pairs) => pairs
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case(b"appendonly")),
        _ => false,
    }
}

pub struct WithCurrentDb<'a, F> {
    pub router: &'a Router,
    pub db: usize,
    pub fut: F,
}

impl<'a, F: std::future::Future> std::future::Future for WithCurrentDb<'a, F> {
    type Output = (usize, F::Output);

    #[inline(always)]
    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        // SAFETY: `fut` is structurally pinned and never moved; `router` and `db` are Unpin.
        let this = unsafe { self.get_unchecked_mut() };
        CURRENT_DB.set(this.db);
        if let Ok(mut local_db) = this.router.local_db.try_borrow_mut() {
            local_db.select_db(this.db);
        }
        // SAFETY: `this.fut` is pinned for the lifetime of `Self`.
        let res = unsafe { std::pin::Pin::new_unchecked(&mut this.fut) }.poll(cx);
        this.db = CURRENT_DB.get();
        if let Ok(mut local_db) = this.router.local_db.try_borrow_mut() {
            local_db.select_db(this.db);
        }
        match res {
            std::task::Poll::Ready(out) => std::task::Poll::Ready((this.db, out)),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

thread_local! {
    /// The raw arguments of the command the read loop is about to run,
    /// handed to [`execute_command`] (which takes them before its first
    /// await, so no other task on the thread can see them).
    static EXEC_ARGV: RefCell<Option<crate::resp::RawArgv>> = const { RefCell::new(None) };
}

/// Hands `argv` to the next [`execute_command`] on this thread.
#[inline]
fn set_exec_argv(argv: Option<crate::resp::RawArgv>) {
    if argv.is_some() {
        EXEC_ARGV.with(|a| *a.borrow_mut() = argv);
    }
}

/// `argv` if it is `cmd`'s and may be shown as is: commands with arguments
/// to redact (AUTH, HELLO, MIGRATE, ACL, CONFIG, SENTINEL, DEBUG) keep the
/// reconstruction that redacts them.
fn shown_argv(argv: Option<&crate::resp::RawArgv>, cmd: &Command) -> Option<Vec<Bytes>> {
    let argv = argv?;
    if cmd.spec().has(crate::resp::spec::REDACT)
        || !argv
            .name()
            .eq_ignore_ascii_case(get_cmd_name(cmd).as_bytes())
    {
        return None;
    }
    Some(argv.to_vec())
}

/// What MONITOR shows for `cmd`: its arguments as sent (`argv`), or a
/// reconstruction when they can't be shown (see [`shown_argv`]).
pub(crate) fn monitor_argv(argv: Option<&crate::resp::RawArgv>, cmd: &Command) -> Vec<Bytes> {
    shown_argv(argv, cmd).unwrap_or_else(|| crate::slowlog::command_to_monitor_argv(cmd))
}

async fn execute_command(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
    asking: &mut bool,
    authenticated: &mut bool,
    auth_user: &mut String,
) -> bool {
    // First, before any await: the arguments and the accounting slot the
    // read loop handed over.
    let raw_argv = EXEC_ARGV.with(|a| a.borrow_mut().take());
    let stat_slot = crate::slot_stats::take_exec_slot();
    let initial_db = client_registry
        .borrow()
        .get(&client_id)
        .map(|c| c.db)
        .unwrap_or_else(|| CURRENT_DB.get());
    let replica_keys = writable_replica_write_keys(router, &cmd);
    // Replies assembled in RESP2 that RESP3 clients get as maps or
    // verbatim strings (see `crate::resp3`).
    let reshape = if CURRENT_CLIENT_RESP3.get() {
        crate::resp3::reshape_for(&cmd)
    } else {
        None
    };
    let reply_start = out.len();
    let keys_guard_limit = if matches!(cmd, Command::Keys(_))
        && *authenticated
        && !crate::replication::is_startup_loading(router.base_port)
    {
        let limit = max_keys_scan_limit();
        if limit > 0 {
            let acl_ok = (!crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed)
                && auth_user == "default")
                || crate::acl::get_acl_for_port(router.port)
                    .read()
                    .users
                    .get(auth_user.as_str())
                    .is_some_and(|u| u.can_execute_command_with_first_arg("keys", None));
            if acl_ok { Some(limit) } else { None }
        } else {
            None
        }
    } else {
        None
    };
    let fut = async {
        if let Some(limit) = keys_guard_limit {
            let total_keys = router.dbsize().await;
            if total_keys > limit {
                KEYS_SCAN_GUARD_TRIPS.fetch_add(1, Ordering::Relaxed);
                out.extend_from_slice(
                    format!(
                        "-ERR KEYS scan limit exceeded (max-keys-scan-limit: {}, keyspace: {}); use SCAN instead\r\n",
                        limit, total_keys
                    )
                    .as_bytes(),
                );
                return false;
            }
        }
        execute_command_inner(
            cmd,
            raw_argv,
            stat_slot,
            router,
            client_id,
            client_registry,
            out,
            asking,
            authenticated,
            auth_user,
        )
        .await
    };
    #[cfg(debug_assertions)]
    let fut = Box::pin(fut);
    let quit = WithCurrentDb {
        router,
        db: initial_db,
        fut,
    }
    .await
    .1;
    if let Some(how) = reshape {
        crate::resp3::apply(how, out, reply_start);
    }
    if let Some(keys) = replica_keys {
        remember_replica_keys(router, initial_db, keys);
    }
    quit
}

/// The keys of a write a client sends to this server while it is a
/// writable replica (`replica-read-only no`), which the replica must
/// expire itself; `None` otherwise (the usual case: one atomic load).
fn writable_replica_write_keys(router: &Router, cmd: &Command) -> Option<Vec<Bytes>> {
    if !crate::replication::HAS_SLAVE_INSTANCE.load(Ordering::Relaxed)
        || REPLICA_READ_ONLY.load(Ordering::Relaxed)
        || !cmd.is_write_command()
        || !crate::replication::cached_hub(router.base_port).is_slave()
    {
        return None;
    }
    let mut keys = Vec::new();
    for_each_cmd_key(cmd, |k| keys.push(Bytes::copy_from_slice(k)));
    (!keys.is_empty()).then_some(keys)
}

/// Hands `keys` (written by a client on this writable replica) to the
/// shards that own them, to expire them (`ShardDb::replica_local_keys`).
fn remember_replica_keys(router: &Router, db: usize, keys: Vec<Bytes>) {
    let mut by_shard: Vec<Vec<Bytes>> = vec![Vec::new(); router.num_shards];
    for k in keys {
        by_shard[router.target_shard(&k)].push(k);
    }
    for (shard, keys) in by_shard.into_iter().enumerate() {
        if keys.is_empty() {
            continue;
        }
        if shard == router.shard_id {
            router
                .local_db
                .borrow_mut()
                .replica_local_keys
                .extend(keys.into_iter().map(|k| (db, k)));
        } else {
            let _ = router.senders[shard]
                .send(crate::shard::ShardMessage::RememberReplicaKeys { db, keys });
        }
    }
}

/// [`aof_image_before_command`] for a shard applying `cmd` to its own keys
/// outside the command path (a batch's fast paths write to the table
/// directly).
#[cold]
pub(crate) fn images_before_command(db: &ShardDb, cmd: &Command) {
    aof_image_before_command(db, cmd, |_| true);
}

/// While an AOF rewrite builds its image of this shard (see
/// [`crate::shard::AofImage`]), keeps it as of the rewrite's start: the
/// keys `cmd` may change (those `local` accepts) are written to it first.
#[cold]
fn aof_image_before_command(db: &ShardDb, cmd: &Command, local: impl Fn(&[u8]) -> bool) {
    if !cmd.is_write_command() {
        return;
    }
    if matches!(cmd, Command::Swapdb { .. }) {
        // Each shard's images follow the swap (`shard::images_swap_dbs`).
        return;
    }
    for_each_cmd_key(cmd, |k| {
        if local(k) {
            crate::shard::before_write(db, k);
        }
    });
    // Writes to another DB than the current one.
    let target = match cmd {
        Command::Move { key, db: to } => Some((key, *to as usize)),
        Command::Copy {
            destination,
            destination_db: Some(to),
            ..
        } => Some((destination, *to as usize)),
        _ => None,
    };
    if let Some((key, to)) = target
        && local(key)
    {
        crate::shard::before_write_in(db, to, key);
    }
}

/// Counts an error reply (`-PREFIX ...`) written to `out[start_len..]` in
/// INFO errorstats / commandstats.
fn record_reply_error_stat(out: &[u8], start_len: usize, cmd_name: &'static str) {
    if out.len() <= start_len {
        return;
    }
    let reply = &out[start_len..];
    if let Some(err_line) = reply.strip_prefix(b"-") {
        let end_idx = err_line
            .iter()
            .position(|&b| b == b' ' || b == b'\r' || b == b'\n')
            .unwrap_or(err_line.len());
        if let Ok(prefix) = std::str::from_utf8(&err_line[..end_idx]) {
            let is_script_cmd = matches!(
                cmd_name,
                "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO" | "FCALL" | "FCALL_RO"
            );
            if is_script_cmd {
                record_failed_stat(cmd_name);
                // Set by this command's script only: a script command that
                // failed before running one (EVALSHA NOSCRIPT, ...) must
                // not see a flag left by an earlier script.
                if !crate::scripting::SCRIPT_RECORDED_ERROR.replace(false) {
                    record_error_stat(prefix, None);
                }
            } else {
                record_error_stat(prefix, Some(cmd_name));
            }
        }
    }
}

/// Runs the part of a HIMPORT subcommand that works on the session's
/// `fieldsets` (a connection's, or a script run's). For SET, returns the
/// resolved [`Command::HimportSet`] for the key's shard to run; anything
/// else is answered in `out`.
#[inline(never)]
pub fn himport_session(
    fieldsets: &mut hashbrown::HashMap<Bytes, Vec<Bytes>>,
    sub: &crate::resp::HimportSubcommand,
    out: &mut Vec<u8>,
) -> Option<Command> {
    use crate::resp::HimportSubcommand as H;
    match sub {
        H::Prepare { name, fields } => {
            fieldsets.insert(name.clone(), fields.clone());
            out.extend_from_slice(b"+OK\r\n");
            None
        }
        H::Discard(name) => {
            write_resp_integer(out, fieldsets.remove(name).is_some() as i64);
            None
        }
        H::DiscardAll => {
            let n = fieldsets.len();
            fieldsets.clear();
            write_resp_integer(out, n as i64);
            None
        }
        H::Set {
            key,
            fieldset,
            values,
        } => {
            let Some(fields) = fieldsets.get(fieldset) else {
                write_resp_err(
                    out,
                    format!(
                        "ERR no such fieldset '{}'",
                        String::from_utf8_lossy(fieldset)
                    ),
                );
                return None;
            };
            if fields.len() != values.len() {
                write_resp_err(
                    out,
                    format!(
                        "ERR value count does not match the fieldset ({} fields, {} values)",
                        fields.len(),
                        values.len()
                    ),
                );
                return None;
            }
            // In Redis' template order (shorter field names first, then
            // bytewise), so HGETALL lists them as Redis does.
            let mut pairs: smallvec::SmallVec<[(Bytes, Bytes); 1]> =
                fields.iter().cloned().zip(values.iter().cloned()).collect();
            pairs.sort_by(|(a, _), (b, _)| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
            Some(Command::HimportSet {
                key: key.clone(),
                fields: pairs,
            })
        }
    }
}

thread_local! {
    /// HIMPORT fieldsets of the script running on this thread: each script
    /// run starts with none, as each EVAL / FCALL is its own session.
    pub static SCRIPT_FIELDSETS: RefCell<hashbrown::HashMap<Bytes, Vec<Bytes>>> =
        RefCell::new(hashbrown::HashMap::new());
}

/// Write commands that, like in Redis, count toward
/// `rdb_changes_since_last_save` only for what they actually change, when
/// they execute. Other write commands count once per call up front.
#[inline]
pub fn dirty_counted_on_change(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Setbit { .. }
            | Command::Bitfield { .. }
            | Command::Xreadgroup { .. }
            | Command::Xdel { .. }
            | Command::Xdelex { .. }
            | Command::Xtrim { .. }
    )
}

/// Applies a command received from this replica's master on the local
/// shard. Like Redis, it counts in INFO commandstats, and an error reply
/// (which goes nowhere: the master never reads replies) is logged, since it
/// means the replica's data may now differ from the master's.
pub fn apply_replicated_command(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    aof: Option<&RefCell<crate::aof::AofWriter>>,
) {
    out.clear();
    if crate::slot_stats::net_accounting()
        && let Some(slot) = command_slot(cmd)
        && let Some(bytes) = crate::aof::command_to_resp(cmd)
    {
        // What the master sent for it, near enough: its encoding.
        crate::slot_stats::record(slot, 0, bytes.len() as u64, 0);
    }
    let start = std::time::Instant::now();
    {
        let _master_write = ReplayingWrites::new();
        execute_local_command(cmd, db, out, aof);
    }
    let name = stat_cmd_name(cmd);
    let nanos = start.elapsed().as_nanos() as u64;
    record_cmd_stats(name, 1, nanos);
    if crate::slot_stats::accounting(crate::cluster::HAS_ACTIVE_CLUSTER.load(Ordering::Relaxed)) {
        crate::slot_stats::record_cpu(command_slot(cmd), nanos);
    }
    if out.first() == Some(&b'-') {
        let end = out.iter().position(|&b| b == b'\r').unwrap_or(out.len());
        crate::log_warning!(
            "== CRITICAL == This replica is sending an error to its master: '{}' after processing the command '{}'",
            String::from_utf8_lossy(&out[1..end]),
            name.to_ascii_lowercase(),
        );
    }
}

thread_local! {
    /// Where the running script's writes propagate (redis.set_repl): bit 1
    /// the AOF, bit 2 the replicas. 3 (both) outside scripts.
    pub static SCRIPT_REPL_TARGETS: std::cell::Cell<u8> = const { std::cell::Cell::new(3) };
}

/// Appends a change to the AOF and replicates it (see `record_change!` in
/// [`execute_local_command`]). Out of line: expanded at every write site,
/// this grew that function's stack frame enough to overflow test threads.
#[inline(never)]
fn log_change(
    changed: &Command,
    aof: Option<&RefCell<crate::aof::AofWriter>>,
    port: u16,
    shard_id: usize,
    warn: bool,
) {
    // A script's redis.set_repl() may leave out the AOF, the replicas or
    // both (bit 1: AOF, bit 2: replicas; both outside scripts).
    let targets = SCRIPT_REPL_TARGETS.get();
    let need_rep = targets & 2 != 0 && crate::replication::has_connected_replicas(port);
    let aof = if targets & 1 != 0 { aof } else { None };
    if let Some(aof_w) = aof {
        // Encoded straight into the AOF buffer; replicas get the same bytes
        // from there.
        let mut w = aof_w.borrow_mut();
        match w.append_command(changed) {
            Some(start) if need_rep => {
                crate::replication::propagate_shard_bytes(port, shard_id, &w.buffer()[start..])
            }
            Some(_) => {}
            None if warn => crate::aof::note_unpropagated(changed),
            None => {}
        }
    } else if need_rep {
        if let Some(bytes) = crate::aof::command_to_resp(changed) {
            crate::replication::propagate_shard_bytes(port, shard_id, &bytes);
        } else if warn {
            crate::aof::note_unpropagated(changed);
        }
    }
}

pub(crate) struct RecvBytesMut(pub BytesMut);

// SAFETY: `write_ptr` is the start of the BytesMut's spare capacity and
// `bytes_total` is exactly its length, so that range is writable memory owned
// by `self.0`; the heap buffer does not move when the wrapper is moved, and
// `set_init` only extends `len` over bytes the kernel has written.
unsafe impl monoio::buf::IoBufMut for RecvBytesMut {
    #[inline(always)]
    fn write_ptr(&mut self) -> *mut u8 {
        // SAFETY: `len <= capacity`, so the offset stays within (or one past the end
        // of) the BytesMut's allocation.
        unsafe { self.0.as_mut_ptr().add(self.0.len()) }
    }

    #[inline(always)]
    fn bytes_total(&mut self) -> usize {
        self.0.capacity() - self.0.len()
    }

    /// # Safety
    ///
    /// The first `read_len` bytes at `write_ptr()` must have been initialized
    /// (e.g. by a completed read) and `read_len <= bytes_total()`.
    #[inline(always)]
    unsafe fn set_init(&mut self, read_len: usize) {
        // SAFETY: By the caller contract, `len + read_len <= capacity` and those
        // `read_len` spare bytes are initialized.
        unsafe {
            self.0.set_len(self.0.len() + read_len);
        }
    }
}

// Parts of this module, in files of their own.
mod tracking;
pub use self::tracking::*;
mod config;
pub use self::config::*;
mod replica_sync;
use self::replica_sync::*;
mod info;
pub(crate) use self::info::*;
mod command;
use self::command::*;
mod local_command;
pub use self::local_command::*;
#[cfg(test)]
mod tests;
