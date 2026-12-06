use crate::resp::Command;
use bytes::Bytes;
use mlua::{IntoLuaMulti, Lua, LuaOptions, MultiValue, StdLib, Value};
use parking_lot::RwLock;
use sha1::{Digest, Sha1};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::LazyLock;
use std::sync::atomic;

/// Per-Lua-VM memory cap (256 MB) so a runaway script errors out instead of
/// OOM-killing the server before `lua-time-limit` fires.
const LUA_VM_MEMORY_LIMIT: usize = 256 * 1024 * 1024;

/// Creates a sandboxed Lua 5.4 VM that never loads `io`, `package` (`require` /
/// `package.loadlib`), or `debug` into the C Lua state, and caps the Lua heap.
fn new_sandboxed_lua() -> Result<Lua, String> {
    let libs = StdLib::TABLE
        | StdLib::STRING
        | StdLib::UTF8
        | StdLib::MATH
        | StdLib::COROUTINE
        | StdLib::OS;
    let lua = Lua::new_with(libs, LuaOptions::default()).map_err(|e| e.to_string())?;
    let _ = lua.set_memory_limit(LUA_VM_MEMORY_LIMIT);
    Ok(lua)
}

/// Bounds on the global `SCRIPT_CACHE` so apps that interpolate dynamic values
/// into `EVAL` source strings cannot grow memory without limit.
const SCRIPT_CACHE_MAX_ENTRIES: usize = 10_000;
const SCRIPT_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

struct ScriptCache {
    map: HashMap<String, String>,
    order: std::collections::VecDeque<String>,
    bytes: usize,
}

impl ScriptCache {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            order: std::collections::VecDeque::new(),
            bytes: 0,
        }
    }

    fn insert_bounded(
        &mut self,
        sha: String,
        script: String,
        max_entries: usize,
        max_bytes: usize,
    ) -> bool {
        if self.map.contains_key(&sha) {
            return false;
        }
        let add_bytes = sha.len() + script.len();
        let mut evicted = false;
        while !self.order.is_empty()
            && (self.map.len() >= max_entries || self.bytes + add_bytes > max_bytes)
        {
            if let Some(old_sha) = self.order.pop_front()
                && let Some(old_src) = self.map.remove(&old_sha)
            {
                self.bytes = self.bytes.saturating_sub(old_sha.len() + old_src.len());
                evicted = true;
            }
        }
        self.bytes += add_bytes;
        self.order.push_back(sha.clone());
        self.map.insert(sha, script);
        evicted
    }

    fn clear(&mut self) {
        self.map.clear();
        self.order.clear();
        self.bytes = 0;
    }
}

static SCRIPT_CACHE: LazyLock<RwLock<ScriptCache>> =
    LazyLock::new(|| RwLock::new(ScriptCache::new()));

pub fn sha1_hex(data: &[u8]) -> String {
    use std::fmt::Write;
    let mut hasher = Sha1::new();
    hasher.update(data);
    let res = hasher.finalize();
    let mut s = String::with_capacity(res.len() * 2);
    for b in res {
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}

pub fn load_script(script: &[u8]) -> String {
    let sha = sha1_hex(script);
    let script_str = String::from_utf8_lossy(script).to_string();
    let evicted = SCRIPT_CACHE.write().insert_bounded(
        sha.clone(),
        script_str,
        SCRIPT_CACHE_MAX_ENTRIES,
        SCRIPT_CACHE_MAX_BYTES,
    );
    if evicted {
        SCRIPT_GENERATION.fetch_add(1, atomic::Ordering::AcqRel);
    }
    sha
}

pub fn get_script(sha: &str) -> Option<String> {
    let sha_lower = sha.to_lowercase();
    SCRIPT_CACHE.read().map.get(&sha_lower).cloned()
}

pub fn script_exists(shas: &[Bytes]) -> Vec<bool> {
    let cache = SCRIPT_CACHE.read();
    shas.iter()
        .map(|s| {
            let s_str = String::from_utf8_lossy(s).to_lowercase();
            cache.map.contains_key(&s_str)
        })
        .collect()
}

pub fn flush_scripts() {
    SCRIPT_CACHE.write().clear();
    SCRIPT_GENERATION.fetch_add(1, atomic::Ordering::AcqRel);
}

pub fn cached_scripts_count() -> usize {
    SCRIPT_CACHE.read().map.len()
}

/// How many Lua instructions run between two checks of a script's deadline
/// and kill flag. A check is one relaxed load plus, until the script is
/// busy, one clock read: noise next to 10k instructions.
const SCRIPT_HOOK_INSTRUCTIONS: u32 = 10_000;

/// How long a script past `busy-reply-threshold` runs, at least, between
/// two turns it hands its shard's event loop (see [`run_yielding`]).
const SCRIPT_YIELD_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);

/// A script (EVAL/EVALSHA/FCALL) running on some shard thread. A shard runs
/// one script at a time. Until the script is past `busy-reply-threshold` it
/// runs synchronously; from then on its instruction hook suspends it every
/// [`SCRIPT_YIELD_INTERVAL`] so the shard's event loop answers -BUSY and
/// runs SCRIPT KILL / FUNCTION KILL / SHUTDOWN NOSAVE (see
/// [`run_yielding`]). Those reach the script through this registry, from
/// any shard, and its hook acts on them.
pub struct RunningScript {
    /// Base (node) port of the server running it.
    port: u16,
    /// EVAL/EVALSHA (killed by SCRIPT KILL) or FCALL (FUNCTION KILL).
    is_eval: bool,
    /// For FUNCTION STATS: the function's name and the FCALL command.
    function: Option<(String, Vec<Bytes>)>,
    start: std::time::Instant,
    /// Set by SCRIPT KILL / FUNCTION KILL; the hook then fails the script.
    killed: std::sync::atomic::AtomicBool,
    /// A write command ran: killing it now would leave a partial effect, so
    /// only SHUTDOWN NOSAVE (or waiting) ends it, as in Redis.
    wrote: std::sync::atomic::AtomicBool,
    /// It has run past `busy-reply-threshold`.
    busy: std::sync::atomic::AtomicBool,
    /// In cluster mode, a script with a shebang or a function without
    /// `allow-cross-slot-keys` may only touch keys of one slot, as in Redis:
    /// that slot once known, [`SLOT_UNSET`] before, [`SLOT_ANY`] when it may
    /// touch any.
    slot: std::sync::atomic::AtomicI32,
}

impl RunningScript {
    fn killed_message(&self) -> String {
        let by = if self.is_eval {
            "SCRIPT KILL"
        } else {
            "FUNCTION KILL"
        };
        format!("ERR Script killed by user with {}...", by)
    }

    fn killed_error(&self) -> mlua::Error {
        mlua::Error::RuntimeError(self.killed_message())
    }

    /// A failed run's error: the kill message if the hook ended it (Lua may
    /// report the hook's error as "error in error handling").
    fn error_or_killed(&self, err: String) -> String {
        if self.was_stopped() {
            self.killed_message()
        } else {
            err
        }
    }

    /// Whether the hook ended (or is ending) the script.
    fn was_stopped(&self) -> bool {
        self.killed.load(atomic::Ordering::Relaxed) || crate::shutdown::is_shutting_down()
    }

    fn mark_busy(&self) {
        use std::sync::atomic::Ordering;
        if !self.busy.swap(true, Ordering::SeqCst) {
            BUSY_SCRIPTS.fetch_add(1, Ordering::SeqCst);
            crate::log_warning!(
                "Slow script detected: still in execution after {} milliseconds. \
                 You can try killing the script using the {} command.",
                self.start.elapsed().as_millis(),
                if self.is_eval {
                    "SCRIPT KILL"
                } else {
                    "FUNCTION KILL"
                }
            );
        }
    }
}

/// Every script currently running, across all servers in the process.
static RUNNING_SCRIPTS: LazyLock<parking_lot::Mutex<Vec<std::sync::Arc<RunningScript>>>> =
    LazyLock::new(|| parking_lot::Mutex::new(Vec::new()));

/// How many running scripts are past `busy-reply-threshold`: lets
/// [`busy_script_reply`] skip the registry on every command while none is.
static BUSY_SCRIPTS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

thread_local! {
    /// The script running on this thread, for `redis.call` to flag writes.
    static CURRENT_SCRIPT: RefCell<Option<std::sync::Arc<RunningScript>>> =
        const { RefCell::new(None) };
}

/// Registers a script for its whole run; dropping it unregisters.
/// [`RunningScript::slot`]: no key touched yet.
const SLOT_UNSET: i32 = -1;
/// [`RunningScript::slot`]: keys of any slot allowed.
const SLOT_ANY: i32 = -2;

const SCRIPT_CROSS_SLOT_ERR: &str =
    "ERR Script attempted to access keys that do not hash to the same slot";
const SCRIPT_NO_CLUSTER_ERR: &str = "ERR Can not run script on cluster, 'no-cluster' flag is set.";

fn cluster_enabled(port: u16) -> bool {
    crate::cluster::cluster_mode(crate::connection::node_port(port))
}

impl ScriptRunGuard {
    /// Holds this run to one slot (see [`RunningScript::slot`]): the
    /// declared keys' if any, else the first key it touches.
    fn pin_slot(&self, keys: &[Bytes]) {
        let slot = keys
            .first()
            .map_or(SLOT_UNSET, |k| i32::from(crate::router::key_slot(k)));
        self.0.slot.store(slot, atomic::Ordering::Relaxed);
    }
}

/// Whether the running script's `cmd` touches a key outside the one slot it
/// is held to (see [`RunningScript::slot`]); the first key sets the slot.
fn script_crosses_slot(cmd: &Command) -> bool {
    use std::sync::atomic::Ordering;
    CURRENT_SCRIPT.with(|c| {
        let Some(run) = c.borrow().clone() else {
            return false;
        };
        if run.slot.load(Ordering::Relaxed) == SLOT_ANY {
            crate::connection::for_each_cmd_key(cmd, |k| {
                crate::slot_stats::script_touch(crate::router::key_slot(k));
            });
            return false;
        }
        let mut crosses = false;
        crate::connection::for_each_cmd_key(cmd, |k| {
            let slot = i32::from(crate::router::key_slot(k));
            match run.slot.load(Ordering::Relaxed) {
                SLOT_UNSET => run.slot.store(slot, Ordering::Relaxed),
                s if s != slot => crosses = true,
                _ => {}
            }
        });
        crosses
    })
}

struct ScriptRunGuard(std::sync::Arc<RunningScript>);

impl ScriptRunGuard {
    fn start(port: u16, is_eval: bool, function: Option<(String, Vec<Bytes>)>) -> Self {
        let run = std::sync::Arc::new(RunningScript {
            port: crate::connection::node_port(port),
            is_eval,
            function,
            start: std::time::Instant::now(),
            killed: std::sync::atomic::AtomicBool::new(false),
            wrote: std::sync::atomic::AtomicBool::new(false),
            busy: std::sync::atomic::AtomicBool::new(false),
            slot: std::sync::atomic::AtomicI32::new(SLOT_ANY),
        });
        RUNNING_SCRIPTS.lock().push(run.clone());
        CURRENT_SCRIPT.with(|c| *c.borrow_mut() = Some(run.clone()));
        crate::replication::script_capture_begin();
        Self(run)
    }
}

impl Drop for ScriptRunGuard {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering;
        crate::replication::script_capture_end();
        CURRENT_SCRIPT.with(|c| *c.borrow_mut() = None);
        RUNNING_SCRIPTS
            .lock()
            .retain(|r| !std::sync::Arc::ptr_eq(r, &self.0));
        if self.0.busy.load(Ordering::SeqCst) {
            BUSY_SCRIPTS.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

struct CrossShardScriptState {
    router: crate::router::Router,
    remotes: std::collections::HashMap<usize, flume::Sender<crate::shard::ScriptRemoteOp>>,
}

thread_local! {
    static CROSS_SHARD_REMOTES: RefCell<Option<CrossShardScriptState>> = const { RefCell::new(None) };
}

/// Installs the locked remote shard channels for an atomic cross-shard Lua script
/// executing on this shard thread.
pub fn set_cross_shard_remotes(
    router: crate::router::Router,
    remotes: std::collections::HashMap<usize, flume::Sender<crate::shard::ScriptRemoteOp>>,
) {
    CROSS_SHARD_REMOTES.with(|c| {
        *c.borrow_mut() = Some(CrossShardScriptState { router, remotes });
    });
}

/// Clears the locked remote shard channels on this shard thread.
pub fn clear_cross_shard_remotes() {
    CROSS_SHARD_REMOTES.with(|c| *c.borrow_mut() = None);
}

/// Returns `true` if `cmd` only touches keys on this shard or on remote shards
/// currently locked by an active atomic cross-shard Lua script.
fn cmd_covered_by_cross_shard_locks(cmd: &Command) -> bool {
    CROSS_SHARD_REMOTES.with(|cell| {
        let borrow = cell.borrow();
        let Some(state) = borrow.as_ref() else {
            return false;
        };
        let router = &state.router;
        let remotes = &state.remotes;
        let mut distinct_shards: smallvec::SmallVec<[usize; 4]> = smallvec::SmallVec::new();
        let mut all_covered = true;
        crate::connection::for_each_cmd_key(cmd, |k| {
            let s = router.target_shard(k);
            if s != router.shard_id && !remotes.contains_key(&s) {
                all_covered = false;
            }
            if !distinct_shards.contains(&s) {
                distinct_shards.push(s);
            }
        });
        if !all_covered {
            return false;
        }
        // Single-shard commands can always run directly on their locked owning shard.
        // Multi-key commands spanning locked shards are supported for MGET/MSET/DEL/UNLINK/EXISTS.
        distinct_shards.len() <= 1
            || matches!(
                cmd,
                Command::Mget(_)
                    | Command::Mset(_)
                    | Command::Del(_)
                    | Command::Unlink(_)
                    | Command::Exists(_)
            )
    })
}

fn exec_on_locked_remote(
    tx: &flume::Sender<crate::shard::ScriptRemoteOp>,
    cmd: Command,
    out: &mut Vec<u8>,
) {
    let (reply_tx, reply_rx) = flume::bounded(1);
    let op = crate::shard::ScriptRemoteOp::Exec {
        db: crate::connection::CURRENT_DB.get(),
        cmd: Box::new(cmd),
        is_resp3: crate::connection::CURRENT_CLIENT_RESP3.get(),
        auth_user: crate::connection::CURRENT_AUTH_USER.with(|u| u.borrow().clone()),
        reply_tx,
    };
    if tx.send(op).is_ok() {
        for _ in 0..512 {
            match reply_rx.try_recv() {
                Ok(reply) => {
                    out.extend_from_slice(&reply);
                    return;
                }
                Err(flume::TryRecvError::Disconnected) => {
                    crate::connection::write_resp_err(
                        out,
                        "ERR cross-shard script remote shard unavailable",
                    );
                    return;
                }
                Err(flume::TryRecvError::Empty) => std::hint::spin_loop(),
            }
        }
        if let Ok(reply) = reply_rx.recv() {
            out.extend_from_slice(&reply);
            return;
        }
    }
    crate::connection::write_resp_err(out, "ERR cross-shard script remote shard unavailable");
}

/// Runs one `redis.call` / `redis.pcall` command on this shard (or routes it to a
/// locked remote shard when running an atomic cross-shard Lua script).
#[inline]
fn script_execute(
    cmd: &Command,
    db: &Rc<RefCell<crate::shard::ShardDb>>,
    out: &mut Vec<u8>,
    aof: Option<&RefCell<crate::aof::AofWriter>>,
) {
    let xshard_router = CROSS_SHARD_REMOTES.with(|c| c.borrow().as_ref().map(|s| s.router.clone()));
    if let Some(router) = xshard_router {
        let mut target_shard: Option<usize> = None;
        let mut multi_shard = false;
        crate::connection::for_each_cmd_key(cmd, |k| {
            let s = router.target_shard(k);
            match target_shard {
                None => target_shard = Some(s),
                Some(prev) if prev != s => multi_shard = true,
                _ => {}
            }
        });
        if multi_shard {
            CROSS_SHARD_REMOTES.with(|cell| {
                let borrow = cell.borrow();
                let Some(state) = borrow.as_ref() else {
                    return;
                };
                let remotes = &state.remotes;
                match cmd {
                    Command::Mget(keys) => {
                        crate::connection::write_resp_array_header(out, keys.len());
                        for k in keys {
                            let s = router.target_shard(k);
                            let sub = Command::Get(k.clone());
                            if s == router.shard_id {
                                crate::connection::execute_local_command(
                                    &sub,
                                    &mut db.borrow_mut(),
                                    out,
                                    aof,
                                );
                            } else if let Some(tx) = remotes.get(&s) {
                                exec_on_locked_remote(tx, sub, out);
                            }
                        }
                    }
                    Command::Mset(pairs) => {
                        let mut tmp = Vec::new();
                        for (k, v) in pairs {
                            let s = router.target_shard(k);
                            let sub = Command::Set {
                                key: k.clone(),
                                value: v.clone(),
                                expire_in: None,
                                condition: crate::resp::SetCondition::None,
                                get: false,
                                keepttl: false,
                                past_expired: false,
                            };
                            tmp.clear();
                            if s == router.shard_id {
                                crate::connection::execute_local_command(
                                    &sub,
                                    &mut db.borrow_mut(),
                                    &mut tmp,
                                    aof,
                                );
                            } else if let Some(tx) = remotes.get(&s) {
                                exec_on_locked_remote(tx, sub, &mut tmp);
                            }
                        }
                        out.extend_from_slice(b"+OK\r\n");
                    }
                    Command::Del(keys) | Command::Unlink(keys) => {
                        let is_unlink = matches!(cmd, Command::Unlink(_));
                        let mut total = 0i64;
                        let mut tmp = Vec::new();
                        for k in keys {
                            let s = router.target_shard(k);
                            let sub = if is_unlink {
                                Command::Unlink(smallvec::smallvec![k.clone()])
                            } else {
                                Command::Del(smallvec::smallvec![k.clone()])
                            };
                            tmp.clear();
                            if s == router.shard_id {
                                crate::connection::execute_local_command(
                                    &sub,
                                    &mut db.borrow_mut(),
                                    &mut tmp,
                                    aof,
                                );
                            } else if let Some(tx) = remotes.get(&s) {
                                exec_on_locked_remote(tx, sub, &mut tmp);
                            }
                            if let Some(rest) = tmp.strip_prefix(b":")
                                && let Ok(s_num) = std::str::from_utf8(rest).map(|s| s.trim())
                                && let Ok(n) = s_num.parse::<i64>()
                            {
                                total += n;
                            }
                        }
                        crate::connection::write_resp_integer(out, total);
                    }
                    Command::Exists(keys) => {
                        let mut total = 0i64;
                        let mut tmp = Vec::new();
                        for k in keys {
                            let s = router.target_shard(k);
                            let sub = Command::Exists(smallvec::smallvec![k.clone()]);
                            tmp.clear();
                            if s == router.shard_id {
                                crate::connection::execute_local_command(
                                    &sub,
                                    &mut db.borrow_mut(),
                                    &mut tmp,
                                    aof,
                                );
                            } else if let Some(tx) = remotes.get(&s) {
                                exec_on_locked_remote(tx, sub, &mut tmp);
                            }
                            if let Some(rest) = tmp.strip_prefix(b":")
                                && let Ok(s_num) = std::str::from_utf8(rest).map(|s| s.trim())
                                && let Ok(n) = s_num.parse::<i64>()
                            {
                                total += n;
                            }
                        }
                        crate::connection::write_resp_integer(out, total);
                    }
                    _ => {
                        crate::connection::write_resp_err(
                            out,
                            crate::connection::SCRIPT_NON_LOCAL_KEY_ERR,
                        );
                    }
                }
            });
            return;
        }
        if let Some(target) = target_shard
            && target != router.shard_id
        {
            let handled = CROSS_SHARD_REMOTES.with(|cell| {
                let borrow = cell.borrow();
                if let Some(tx) = borrow.as_ref().and_then(|s| s.remotes.get(&target)) {
                    exec_on_locked_remote(tx, cmd.clone(), out);
                    true
                } else {
                    false
                }
            });
            if handled {
                return;
            }
        }
    }
    match cmd {
        Command::Client(crate::resp::ClientSubcommand::List(ids, ty)) => {
            crate::connection::script_client_list(ids, ty.as_deref(), out);
        }
        // Not under the database borrow: INFO reads this shard's keyspace.
        Command::Info(section) => script_info(section.clone(), out),
        _ => {
            crate::connection::execute_local_command(cmd, &mut db.borrow_mut(), out, aof);
        }
    }
}

/// How long INFO from a script waits for the other shards' parts.
const SCRIPT_INFO_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// INFO from a script, which can't await: runs the connection path's
/// `info_reply` here, polling it while the other shards answer (it only
/// waits on their replies). A shard that doesn't answer in time (say, one
/// running a script that is waiting on this shard the same way) makes it
/// fail instead of deadlocking both. Before, INFO from a script returned
/// nil.
#[inline(never)]
fn script_info(section: Option<Bytes>, out: &mut Vec<u8>) {
    let Some(router) = crate::connection::CURRENT_ROUTER.with(|r| r.borrow().clone()) else {
        crate::connection::write_resp_err(out, "ERR INFO is not available here");
        return;
    };
    let mut reply = Vec::new();
    let done = {
        let mut fut = std::pin::pin!(crate::connection::info_reply(&router, section, &mut reply));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let deadline = std::time::Instant::now() + SCRIPT_INFO_TIMEOUT;
        loop {
            if fut.as_mut().poll(&mut cx).is_ready() {
                break true;
            }
            if std::time::Instant::now() >= deadline {
                break false;
            }
            std::thread::sleep(std::time::Duration::from_micros(50));
        }
    };
    if done {
        out.extend_from_slice(&reply);
    } else {
        crate::connection::write_resp_err(out, "ERR INFO timed out waiting for other shards");
    }
}

/// `DEBUG set-disable-deny-scripts 1`: scripts may run `noscript`
/// commands (Redis keeps it for tests that need, say, CLIENT LIST).
pub static DENY_SCRIPTS_DISABLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Whether a script may not run `cmd`: Redis' `noscript` commands
/// (CLIENT, CONFIG, MULTI, EVAL, SUBSCRIBE, ...), plus CLUSTER, which
/// rudis can't run from a script either.
fn script_denies(cmd: &Command) -> bool {
    if matches!(cmd, Command::Cluster(_)) {
        return true;
    }
    !DENY_SCRIPTS_DISABLED.load(atomic::Ordering::Relaxed)
        && crate::command_info::noscript(crate::connection::acl_cmd_name(cmd))
}

/// Notes that the running script issued a write command.
fn note_script_write() {
    CURRENT_SCRIPT.with(|c| {
        if let Some(run) = c.borrow().as_ref() {
            run.wrote.store(true, atomic::Ordering::Relaxed);
        }
    });
}

/// Marks the running script busy once past `busy-reply-threshold` on its
/// `redis.call`s too: a loop of slow calls runs few Lua instructions, so
/// the instruction hook alone may notice late.
#[inline(never)]
fn note_script_call() {
    CURRENT_SCRIPT.with(|c| {
        if let Some(run) = c.borrow().as_ref()
            && !run.busy.load(atomic::Ordering::Relaxed)
        {
            let limit_ms = crate::connection::busy_reply_threshold_ms();
            if limit_ms != 0 && run.start.elapsed().as_millis() >= limit_ms as u128 {
                run.mark_busy();
            }
        }
    });
}

/// Lets the instruction hook suspend a script run by [`run_yielding`].
struct YieldControl {
    /// The coroutine running the script's body (null until it exists).
    /// Only it is suspended: a yield inside a coroutine the script made
    /// would return to the script's own `coroutine.resume` instead.
    main: std::cell::Cell<*const std::ffi::c_void>,
    /// When the script last got the CPU back (or started).
    resumed_at: std::cell::Cell<std::time::Instant>,
    /// The hook asked for the latest yield (else the script yielded itself).
    hook_yielded: std::cell::Cell<bool>,
    /// Yielding is allowed (an async caller can suspend the script).
    enabled: bool,
}

impl YieldControl {
    fn new(enabled: bool) -> Rc<Self> {
        Rc::new(Self {
            main: std::cell::Cell::new(std::ptr::null()),
            resumed_at: std::cell::Cell::new(std::time::Instant::now()),
            hook_yielded: std::cell::Cell::new(false),
            enabled,
        })
    }
}

/// Installs the hook that ends `run` on SCRIPT KILL / FUNCTION KILL or
/// shutdown, marks it busy past `busy-reply-threshold`, and from then on
/// (if `ctl` allows) suspends it every [`SCRIPT_YIELD_INTERVAL`]. A global
/// hook, so coroutines the script creates inherit it. Lua ignores the yield
/// where it can't suspend (inside a C call such as a `table.sort`
/// comparator): the script then keeps the shard until it returns from it.
fn install_script_hook(
    lua: &Lua,
    run: &std::sync::Arc<RunningScript>,
    ctl: &Rc<YieldControl>,
) -> Result<(), String> {
    let run = run.clone();
    let ctl = ctl.clone();
    lua.set_global_hook(
        mlua::HookTriggers::new().every_nth_instruction(SCRIPT_HOOK_INSTRUCTIONS),
        move |lua, _| {
            use std::sync::atomic::Ordering;
            if run.was_stopped() {
                // Fire on every line from now on, so a `pcall` loop in the
                // script cannot swallow the error and keep going.
                let err_run = run.clone();
                let _ = lua.set_global_hook(
                    mlua::HookTriggers::new()
                        .every_line()
                        .every_nth_instruction(1),
                    move |_, _| Err(err_run.killed_error()),
                );
                return Err(run.killed_error());
            }
            if !run.busy.load(Ordering::Relaxed) {
                let limit_ms = crate::connection::busy_reply_threshold_ms();
                if limit_ms == 0 || run.start.elapsed().as_millis() < limit_ms as u128 {
                    return Ok(mlua::VmState::Continue);
                }
                run.mark_busy();
            }
            ctl.hook_yielded.set(false);
            if ctl.enabled
                && ctl.resumed_at.get().elapsed() >= SCRIPT_YIELD_INTERVAL
                && lua.current_thread().to_pointer() == ctl.main.get()
            {
                ctl.hook_yielded.set(true);
                return Ok(mlua::VmState::Yield);
            }
            Ok(mlua::VmState::Continue)
        },
    )
    .map_err(|e| e.to_string())
}

thread_local! {
    /// A script on this shard thread is suspended mid-run (see
    /// [`run_yielding`]): until it ends, nothing else may touch the shard's
    /// data. Set from its first suspension to its end.
    static SCRIPT_SUSPENDED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Tasks waiting in [`wait_script_done`].
    static SCRIPT_DONE_WAITERS: RefCell<Vec<std::task::Waker>> = const { RefCell::new(Vec::new()) };
}

/// Whether a script on this shard thread is suspended mid-run. Anything
/// that changes (or reads, for a reply) the shard's data outside the
/// command path must wait for [`wait_script_done`] or skip its turn: the
/// script must look atomic.
#[inline(always)]
pub fn script_suspended() -> bool {
    SCRIPT_SUSPENDED.get()
}

/// Waits until no script is suspended on this shard thread (at once if
/// none is).
pub async fn wait_script_done() {
    std::future::poll_fn(|cx| {
        if !SCRIPT_SUSPENDED.get() {
            return std::task::Poll::Ready(());
        }
        SCRIPT_DONE_WAITERS.with(|w| w.borrow_mut().push(cx.waker().clone()));
        std::task::Poll::Pending
    })
    .await
}

/// Marks this shard thread's script suspended until dropped (the script's
/// end), then wakes [`wait_script_done`].
struct ShardSuspended;

impl ShardSuspended {
    fn enter() -> Self {
        SCRIPT_SUSPENDED.set(true);
        ShardSuspended
    }
}

impl Drop for ShardSuspended {
    fn drop(&mut self) {
        SCRIPT_SUSPENDED.set(false);
        for w in SCRIPT_DONE_WAITERS.with(|w| std::mem::take(&mut *w.borrow_mut())) {
            w.wake();
        }
    }
}

/// The per-command thread state a script runs with, which the shard's
/// other tasks set while it is suspended: saved when it yields, put back
/// before it resumes.
struct ScriptThreadState {
    db: usize,
    selected: usize,
    auth_user: String,
    client_id: u64,
    executing_client_id: u64,
    resp3: bool,
    no_touch: bool,
    defer_bcast: bool,
    recorded_error: bool,
    redirect: ScriptRedirect,
    script: Option<std::sync::Arc<RunningScript>>,
}

impl ScriptThreadState {
    fn save(db: &Rc<RefCell<crate::shard::ShardDb>>) -> Self {
        use crate::connection as c;
        Self {
            db: c::CURRENT_DB.get(),
            selected: db.borrow().current_db,
            auth_user: c::CURRENT_AUTH_USER.with(|u| u.borrow().clone()),
            client_id: c::CURRENT_CLIENT_ID.get(),
            executing_client_id: c::EXECUTING_CLIENT_ID.get(),
            resp3: c::CURRENT_CLIENT_RESP3.get(),
            no_touch: c::CLIENT_NO_TOUCH.get(),
            defer_bcast: c::DEFER_BCAST_FLUSH.get(),
            recorded_error: SCRIPT_RECORDED_ERROR.get(),
            redirect: SCRIPT_REDIRECT.get(),
            script: CURRENT_SCRIPT.with(|s| s.borrow().clone()),
        }
    }

    fn restore(self, db: &Rc<RefCell<crate::shard::ShardDb>>) {
        use crate::connection as c;
        c::CURRENT_DB.set(self.db);
        db.borrow_mut().select_db(self.selected);
        c::CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = self.auth_user);
        c::CURRENT_CLIENT_ID.set(self.client_id);
        c::EXECUTING_CLIENT_ID.set(self.executing_client_id);
        c::CURRENT_CLIENT_RESP3.set(self.resp3);
        c::CLIENT_NO_TOUCH.set(self.no_touch);
        c::DEFER_BCAST_FLUSH.set(self.defer_bcast);
        SCRIPT_RECORDED_ERROR.set(self.recorded_error);
        SCRIPT_REDIRECT.set(self.redirect);
        CURRENT_SCRIPT.with(|s| *s.borrow_mut() = self.script);
    }
}

/// The `-BUSY` reply for a command arriving while a script on `port` runs
/// past `busy-reply-threshold`, if any (callers exempt the commands Redis
/// flags `allow-busy`).
pub fn busy_script_reply(port: u16) -> Option<&'static [u8]> {
    if BUSY_SCRIPTS.load(atomic::Ordering::Relaxed) == 0 {
        return None;
    }
    let port = crate::connection::node_port(port);
    let scripts = RUNNING_SCRIPTS.lock();
    let run = scripts
        .iter()
        .find(|r| r.port == port && r.busy.load(atomic::Ordering::Relaxed))?;
    Some(busy_error(run.is_eval))
}

fn busy_error(is_eval: bool) -> &'static [u8] {
    if is_eval {
        b"-BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.\r\n"
    } else {
        b"-BUSY Redis is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE.\r\n"
    }
}

/// SCRIPT KILL (`is_eval`) or FUNCTION KILL for the server on `port`: the
/// RESP reply. Kills a script that has not written yet; the script fails
/// with "killed by user" at its next hook check.
pub fn kill_running_script(port: u16, is_eval: bool) -> &'static [u8] {
    use std::sync::atomic::Ordering;
    let port = crate::connection::node_port(port);
    let scripts = RUNNING_SCRIPTS.lock();
    let Some(run) = scripts.iter().find(|r| r.port == port) else {
        return b"-NOTBUSY No scripts in execution right now.\r\n";
    };
    if run.wrote.load(Ordering::Relaxed) {
        return b"-UNKILLABLE Sorry the script already executed write commands against the dataset. You can either wait the script termination or kill the server in a hard way using the SHUTDOWN NOSAVE command.\r\n";
    }
    if run.is_eval != is_eval {
        // SCRIPT KILL can't end a function, nor FUNCTION KILL a script.
        return busy_error(run.is_eval);
    }
    run.killed.store(true, Ordering::Relaxed);
    b"+OK\r\n"
}

/// Ends every script running on the server on `port`, written or not: for
/// SHUTDOWN NOSAVE, which must not wait for a script that never returns.
pub fn stop_running_scripts(port: u16) {
    let port = crate::connection::node_port(port);
    for run in RUNNING_SCRIPTS.lock().iter().filter(|r| r.port == port) {
        run.killed.store(true, atomic::Ordering::Relaxed);
    }
}

/// Whether a script on the server on `port` runs past
/// `busy-reply-threshold` (the server answers -BUSY).
pub fn script_busy(port: u16) -> bool {
    busy_script_reply(port).is_some()
}

/// FUNCTION STATS `running_script`: the running function's name, its
/// FCALL command and how long it has run, in ms.
pub fn running_function(port: u16) -> Option<(String, Vec<Bytes>, u128)> {
    let port = crate::connection::node_port(port);
    let scripts = RUNNING_SCRIPTS.lock();
    scripts.iter().find(|r| r.port == port).and_then(|r| {
        r.function
            .as_ref()
            .map(|(name, argv)| (name.clone(), argv.clone(), r.start.elapsed().as_millis()))
    })
}

/// A registered Redis 7 Function definition
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct FunctionDef {
    pub name: String,
    pub description: String,
    pub flags: Vec<String>,
}

/// A registered Redis 7 Function Library
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct FunctionLib {
    pub name: String,
    pub engine: String,
    pub raw_code: String,
    #[serde(default)]
    pub original_code: String,
    pub functions: Vec<FunctionDef>,
}

static FUNCTION_LIBS: LazyLock<RwLock<HashMap<String, FunctionLib>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

pub fn is_script_read_only(script: &[u8]) -> bool {
    if let Ok(s) = std::str::from_utf8(script)
        && let Some(rest) = s.strip_prefix("#!")
    {
        let header = rest.lines().next().unwrap_or("");
        for token in header.split_whitespace() {
            if let Some(flags_str) = token.strip_prefix("flags=")
                && flags_str.split(',').any(|f| f == "no-writes")
            {
                return true;
            }
        }
    }
    false
}

pub fn is_sha_read_only(sha: &[u8]) -> bool {
    if let Ok(sha_str) = std::str::from_utf8(sha)
        && let Some(script) = get_script(sha_str)
    {
        return is_script_read_only(script.as_bytes());
    }
    false
}

pub fn is_function_read_only(name: &str) -> bool {
    let cache = FUNCTION_LIBS.read();
    for l in cache.values() {
        for f in &l.functions {
            if f.name.eq_ignore_ascii_case(name) {
                return f.flags.iter().any(|flag| flag == "no-writes");
            }
        }
    }
    false
}

/// Whether function `name` has `flag` (false if there is no such function).
pub fn function_has_flag(name: &str, flag: &str) -> bool {
    let cache = FUNCTION_LIBS.read();
    cache.values().any(|l| {
        l.functions
            .iter()
            .any(|f| f.name.eq_ignore_ascii_case(name) && f.flags.iter().any(|x| x == flag))
    })
}

/// Whether an EVAL script's `#!lua flags=...` shebang lists `flag`. A
/// script without a shebang has no flags.
pub fn shebang_has_flag(script: &[u8], flag: &str) -> bool {
    let first = script.split(|&b| b == b'\n').next().unwrap_or_default();
    let Ok(first) = std::str::from_utf8(first) else {
        return false;
    };
    let Some(rest) = first.trim().strip_prefix("#!") else {
        return false;
    };
    rest.split_whitespace()
        .filter_map(|opt| opt.strip_prefix("flags="))
        .any(|v| v.trim_matches('"').split(',').any(|f| f.trim() == flag))
}

/// Whether FCALL of `name` may start over maxmemory, as Redis decides from
/// its flags: a `no-writes` or `allow-oom` function may; any other is
/// refused up front, before it writes part of its work. Unknown functions
/// are let through to fail with "Function not found".
pub fn function_allows_oom(name: &str) -> bool {
    let cache = FUNCTION_LIBS.read();
    for l in cache.values() {
        for f in &l.functions {
            if f.name.eq_ignore_ascii_case(name) {
                return f
                    .flags
                    .iter()
                    .any(|flag| flag == "no-writes" || flag == "allow-oom");
            }
        }
    }
    true
}

pub fn count_functions() -> usize {
    let cache = FUNCTION_LIBS.read();
    cache.values().map(|l| l.functions.len()).sum()
}

pub fn count_libraries() -> usize {
    FUNCTION_LIBS.read().len()
}

/// The source of every loaded function library (as given to FUNCTION
/// LOAD), in name order, for the RDB's `FUNCTION2` records.
pub fn library_codes() -> Vec<String> {
    let cache = FUNCTION_LIBS.read();
    let mut libs: Vec<&FunctionLib> = cache
        .values()
        .filter(|l| !l.original_code.is_empty())
        .collect();
    libs.sort_by(|a, b| a.name.cmp(&b.name));
    libs.iter().map(|l| l.original_code.clone()).collect()
}

/// Where a script that declared no keys may still run. With several shards
/// such a script runs on the client's shard; if its very first command
/// touches a key of another shard, nothing has happened yet, so the
/// dispatcher can rerun it on that key's shard (see `arm_script_redirect`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum ScriptRedirect {
    Off,
    /// No command issued yet; a non-local key redirects.
    Armed,
    /// A command ran; non-local keys are errors from now on.
    Disarmed,
    /// Rerun on this shard; every further command fails.
    To(usize),
}

thread_local! {
    static SCRIPT_REDIRECT: std::cell::Cell<ScriptRedirect> =
        const { std::cell::Cell::new(ScriptRedirect::Off) };
}

/// Lets the next script on this thread be redirected to another shard if
/// its first command touches a key there. Call `take_script_redirect` after
/// it returns.
pub fn arm_script_redirect() {
    SCRIPT_REDIRECT.set(ScriptRedirect::Armed);
}

/// Ends the armed script; returns the shard to rerun it on, if any. The
/// script's own result must then be discarded.
pub fn take_script_redirect() -> Option<usize> {
    match SCRIPT_REDIRECT.replace(ScriptRedirect::Off) {
        ScriptRedirect::To(shard) => Some(shard),
        _ => None,
    }
}

/// Checks a command a script is about to run against the redirect state;
/// true means fail it with the non-local key error, unrecorded.
fn script_redirects(cmd: &Command) -> bool {
    match SCRIPT_REDIRECT.get() {
        ScriptRedirect::Off | ScriptRedirect::Disarmed => false,
        ScriptRedirect::To(_) => true,
        ScriptRedirect::Armed => match crate::connection::script_non_local_target(cmd) {
            Some(shard) => {
                SCRIPT_REDIRECT.set(ScriptRedirect::To(shard));
                true
            }
            None => {
                SCRIPT_REDIRECT.set(ScriptRedirect::Disarmed);
                false
            }
        },
    }
}

thread_local! {
    pub static SCRIPT_RECORDED_ERROR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn validate_library_or_function_name(bytes: &[u8]) -> Result<(), &'static str> {
    if bytes.is_empty()
        || !bytes
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b == b'_')
    {
        Err(
            "Library names can only contain letters, numbers, or underscores(_) and must be at least one character long",
        )
    } else {
        Ok(())
    }
}

fn is_valid_function_flag(flag: &str) -> bool {
    matches!(
        flag,
        "no-writes" | "allow-oom" | "allow-stale" | "no-cluster" | "allow-cross-slot-keys"
    )
}

fn create_load_redis_proxy(lua: &Lua, reg_fn: mlua::Function) -> mlua::Result<mlua::Table> {
    let raw_load_redis = lua.create_table()?;
    raw_load_redis.set("register_function", reg_fn)?;
    raw_load_redis.set("REDIS_VERSION", "7.2.0")?;
    raw_load_redis.set("REDIS_VERSION_NUM", 0x00070200i64)?;
    raw_load_redis.set("LOG_DEBUG", 0i64)?;
    raw_load_redis.set("LOG_VERBOSE", 1i64)?;
    raw_load_redis.set("LOG_NOTICE", 2i64)?;
    raw_load_redis.set("LOG_WARNING", 3i64)?;

    let make_proxy: mlua::Function = lua
        .load(
            r#"
        local raw_load_redis = ...
        local setmetatable = setmetatable
        local error = error
        local tostring = tostring
        local string = string
        local proxy = {}
        local mt = {
            __index = function(t, k)
                local v = raw_load_redis[k]
                if v ~= nil then return v end
                error(string.format("Script attempted to access nonexistent global variable '%s'", tostring(k)), 2)
            end,
            __newindex = function(t, k, v)
                error("Attempt to modify a readonly table", 2)
            end
        }
        setmetatable(proxy, mt)
        return proxy
        "#,
        )
        .into_function()?;
    make_proxy.call(raw_load_redis)
}

/// Load a Redis 7 Function Library
pub fn load_function(code: &str, replace: bool) -> Result<String, String> {
    let first_line = code.lines().next().unwrap_or("");
    if !first_line.starts_with("#!") {
        return Err("ERR Missing library metadata".to_string());
    }
    let after_shebang = &first_line[2..];
    let (eng_raw, rest_meta) = match after_shebang.find(char::is_whitespace) {
        Some(idx) => (&after_shebang[..idx], &after_shebang[idx..]),
        None => (after_shebang, ""),
    };

    if !eng_raw.eq_ignore_ascii_case("lua") {
        return Err(format!("ERR Engine '{}' not found", eng_raw));
    }
    let engine = "LUA".to_string();

    let mut name_opt: Option<String> = None;
    for part in rest_meta.split_whitespace() {
        if let Some(val_raw) = part.strip_prefix("name=") {
            if name_opt.is_some() {
                return Err(
                    "ERR Invalid metadata value, name argument was given multiple times"
                        .to_string(),
                );
            }
            let val = val_raw.trim_matches('"');
            name_opt = Some(val.to_string());
        } else {
            return Err(format!("ERR Invalid metadata value given: {}", part));
        }
    }

    let lib_name = match name_opt {
        Some(n) => n,
        None => return Err("ERR Library name was not given".to_string()),
    };

    if let Err(msg) = validate_library_or_function_name(lib_name.as_bytes()) {
        return Err(format!("ERR {}", msg));
    }

    {
        let cache = FUNCTION_LIBS.read();
        if cache.keys().any(|k| k.eq_ignore_ascii_case(&lib_name)) && !replace {
            return Err(format!("ERR Library '{}' already exists", lib_name));
        }
    }

    let lua = new_sandboxed_lua()?;
    let real_g = lua.create_table().map_err(|e| e.to_string())?;
    let globals = lua.globals();
    for pair in globals.clone().pairs::<Value, Value>() {
        let (k, v) = pair.map_err(|e| e.to_string())?;
        real_g.set(k, v).map_err(|e| e.to_string())?;
    }
    if let Ok(table_mod) = real_g.get::<mlua::Table>("table")
        && let Ok(unpack_fn) = table_mod.get::<mlua::Function>("unpack")
    {
        let _ = real_g.set("unpack", unpack_fn);
    }
    // Remove globals not allowed during FUNCTION LOAD
    for disallowed in [
        "math",
        "os",
        "getmetatable",
        "setmetatable",
        "load",
        "loadstring",
        "dofile",
        "loadfile",
        "print",
        "rawget",
        "rawset",
        "rawequal",
        "collectgarbage",
        "package",
        "coroutine",
        "io",
        "debug",
    ] {
        let _ = real_g.set(disallowed, Value::Nil);
    }

    register_bit_module(&lua, &real_g).map_err(|e| e.to_string())?;
    register_cjson_module(&lua, &real_g).map_err(|e| e.to_string())?;
    register_cmsgpack_module(&lua, &real_g).map_err(|e| e.to_string())?;

    let func_defs: Rc<RefCell<Vec<FunctionDef>>> = Rc::new(RefCell::new(Vec::new()));
    let func_defs_clone = func_defs.clone();

    let reg_fn = lua
        .create_function(move |_, args: MultiValue| {
            let args_vec: Vec<Value> = args.into_iter().collect();
            if args_vec.is_empty() || args_vec.len() > 2 {
                return Err(mlua::Error::RuntimeError(
                    "wrong number of arguments to redis.register_function".to_string(),
                ));
            }

            let (name, desc, flags) = if args_vec.len() == 2 {
                let name_s = match &args_vec[0] {
                    Value::String(s) => s,
                    _ => {
                        return Err(mlua::Error::RuntimeError(
                            "first argument to redis.register_function must be a string"
                                .to_string(),
                        ))
                    }
                };
                if let Err(msg) = validate_library_or_function_name(&name_s.as_bytes()) {
                    return Err(mlua::Error::RuntimeError(msg.to_string()));
                }
                let name_str = String::from_utf8_lossy(&name_s.as_bytes()).to_string();
                match &args_vec[1] {
                    Value::Function(_) => {}
                    _ => {
                        return Err(mlua::Error::RuntimeError(
                            "second argument to redis.register_function must be a function"
                                .to_string(),
                        ))
                    }
                }
                (name_str, String::new(), Vec::new())
            } else {
                let t = match &args_vec[0] {
                    Value::Table(t) => t,
                    _ => {
                        return Err(mlua::Error::RuntimeError(
                            "calling redis.register_function with a single argument is only applicable to Lua table (representing named arguments).".to_string(),
                        ))
                    }
                };
                let mut fn_name_opt: Option<String> = None;
                let mut callback_set = false;
                let mut desc_opt: Option<String> = None;
                let mut flags_vec: Vec<String> = Vec::new();

                for pair in t.clone().pairs::<Value, Value>() {
                    let (k, v) = pair?;
                    let key_str = match k {
                        Value::String(s) => s.to_str().map(|s| s.to_string()).unwrap_or_default(),
                        _ => {
                            return Err(mlua::Error::RuntimeError(
                                "unknown argument given to redis.register_function".to_string(),
                            ))
                        }
                    };
                    match key_str.as_str() {
                        "function_name" => match v {
                            Value::String(s) => {
                                if let Err(msg) = validate_library_or_function_name(&s.as_bytes()) {
                                    return Err(mlua::Error::RuntimeError(msg.to_string()));
                                }
                                fn_name_opt =
                                    Some(String::from_utf8_lossy(&s.as_bytes()).to_string());
                            }
                            _ => {
                                return Err(mlua::Error::RuntimeError(
                                    "function_name argument given to redis.register_function must be a string".to_string(),
                                ))
                            }
                        },
                        "callback" => match v {
                            Value::Function(_) => {
                                callback_set = true;
                            }
                            _ => {
                                return Err(mlua::Error::RuntimeError(
                                    "callback argument given to redis.register_function must be a function".to_string(),
                                ))
                            }
                        },
                        "description" => match v {
                            Value::String(s) => {
                                desc_opt = Some(String::from_utf8_lossy(&s.as_bytes()).to_string());
                            }
                            _ => {
                                return Err(mlua::Error::RuntimeError(
                                    "description argument given to redis.register_function must be a string".to_string(),
                                ))
                            }
                        },
                        "flags" => match v {
                            Value::Table(flags_tbl) => {
                                for fpair in flags_tbl.pairs::<Value, Value>() {
                                    let (fk, fv) = fpair?;
                                    if !matches!(fk, Value::Integer(_)) {
                                        return Err(mlua::Error::RuntimeError(
                                            "unknown flag given".to_string(),
                                        ));
                                    }
                                    match fv {
                                        Value::String(fs) => {
                                            let f_str =
                                                String::from_utf8_lossy(&fs.as_bytes()).to_string();
                                            if !is_valid_function_flag(&f_str) {
                                                return Err(mlua::Error::RuntimeError(
                                                    "unknown flag given".to_string(),
                                                ));
                                            }
                                            if !flags_vec.contains(&f_str) {
                                                flags_vec.push(f_str);
                                            }
                                        }
                                        _ => {
                                            return Err(mlua::Error::RuntimeError(
                                                "unknown flag given".to_string(),
                                            ))
                                        }
                                    }
                                }
                            }
                            _ => {
                                return Err(mlua::Error::RuntimeError(
                                    "flags argument to redis.register_function must be a table representing function flags".to_string(),
                                ))
                            }
                        },
                        _ => {
                            return Err(mlua::Error::RuntimeError(
                                "unknown argument given to redis.register_function".to_string(),
                            ))
                        }
                    }
                }

                let name_str = match fn_name_opt {
                    Some(n) => n,
                    None => {
                        return Err(mlua::Error::RuntimeError(
                            "redis.register_function must get a function name argument".to_string(),
                        ))
                    }
                };
                if !callback_set {
                    return Err(mlua::Error::RuntimeError(
                        "redis.register_function must get a callback argument".to_string(),
                    ));
                }
                (name_str, desc_opt.unwrap_or_default(), flags_vec)
            };

            let mut defs = func_defs_clone.borrow_mut();
            if defs.iter().any(|d| d.name.eq_ignore_ascii_case(&name)) {
                return Err(mlua::Error::RuntimeError(
                    "Function already exists in the library".to_string(),
                ));
            }
            defs.push(FunctionDef {
                name,
                description: desc,
                flags,
            });
            Ok(())
        })
        .map_err(|e| e.to_string())?;

    let load_redis_proxy = create_load_redis_proxy(&lua, reg_fn).map_err(|e| e.to_string())?;
    real_g
        .set("redis", load_redis_proxy)
        .map_err(|e| e.to_string())?;

    let setup_load_sandbox: mlua::Function = lua
        .load(
            r#"
        local real_g = ...
        local globals = _G
        local setmetatable = setmetatable
        local error = error
        local pairs = pairs
        local tostring = tostring
        local string = string

        for k in pairs(globals) do
            globals[k] = nil
        end

        local g_mt = {
            __index = function(t, k)
                if k == "_G" then return globals end
                local v = real_g[k]
                if v ~= nil then return v end
                error(string.format("Script attempted to access nonexistent global variable '%s'", tostring(k)), 2)
            end,
            __newindex = function(t, k, v)
                error("Attempt to modify a readonly table", 2)
            end
        }
        setmetatable(globals, g_mt)
        "#,
        )
        .into_function()
        .map_err(|e| e.to_string())?;
    setup_load_sandbox
        .call::<()>(real_g)
        .map_err(|e| e.to_string())?;

    let start_time = std::time::Instant::now();
    let _ = lua.set_hook(
        mlua::HookTriggers::new().every_nth_instruction(1000),
        move |_, _| {
            if start_time.elapsed() > std::time::Duration::from_millis(500) {
                Err(mlua::Error::RuntimeError(
                    "FUNCTION LOAD timeout".to_string(),
                ))
            } else {
                Ok(mlua::VmState::Continue)
            }
        },
    );

    let lua_code: String = code
        .lines()
        .enumerate()
        .map(|(i, line)| {
            if i == 0 && line.starts_with("#!") {
                format!("--{}", line)
            } else {
                line.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");

    lua.load(&lua_code).exec().map_err(|e| {
        let s = e.to_string();
        if s.contains("FUNCTION LOAD timeout") {
            return "ERR FUNCTION LOAD timeout".to_string();
        }
        let first = s.lines().next().unwrap_or(&s);
        format!("ERR Error compiling function: {}", first)
    })?;

    let registered = func_defs.borrow().clone();
    if registered.is_empty() {
        return Err("ERR No functions registered".to_string());
    }

    let mut cache = FUNCTION_LIBS.write();
    // Check cross-library function name collision
    for existing_lib in cache.values() {
        if !existing_lib.name.eq_ignore_ascii_case(&lib_name) {
            for f in &registered {
                if existing_lib
                    .functions
                    .iter()
                    .any(|ef| ef.name.eq_ignore_ascii_case(&f.name))
                {
                    return Err(format!("ERR Function {} already exists", f.name));
                }
            }
        }
    }

    if let Some(existing_key) = cache
        .keys()
        .find(|k| k.eq_ignore_ascii_case(&lib_name))
        .cloned()
    {
        cache.remove(&existing_key);
    }

    let lib = FunctionLib {
        name: lib_name.clone(),
        engine,
        raw_code: lua_code,
        original_code: code.to_string(),
        functions: registered,
    };

    cache.insert(lib_name.clone(), lib);
    Ok(lib_name)
}

/// Returns list of registered libraries and functions
pub fn list_functions() -> Vec<FunctionLib> {
    let cache = FUNCTION_LIBS.read();
    cache.values().cloned().collect()
}

/// Delete a registered function library
pub fn delete_function(lib_name: &str) -> bool {
    let mut cache = FUNCTION_LIBS.write();
    if let Some(k) = cache
        .keys()
        .find(|k| k.eq_ignore_ascii_case(lib_name))
        .cloned()
    {
        cache.remove(&k).is_some()
    } else {
        false
    }
}

/// Flush all registered function libraries
pub fn flush_functions() {
    let mut cache = FUNCTION_LIBS.write();
    let func_count: usize = cache.values().map(|l| l.functions.len()).sum();
    if func_count > 64 {
        crate::table::add_lazyfreed_objects((func_count + 1) as u64);
    }
    cache.clear();
}

pub fn dump_functions() -> Vec<u8> {
    let cache = FUNCTION_LIBS.read();
    let libs: Vec<FunctionLib> = cache.values().cloned().collect();
    let json = serde_json::to_vec(&libs).unwrap_or_default();
    let mut out = Vec::with_capacity(16 + json.len());
    out.extend_from_slice(b"RUDFUNCv1\x00");
    let crc = crc16::State::<crc16::XMODEM>::calculate(&json);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&json);
    out
}

/// The lowercased names of every function in `libs`.
fn function_names<'a>(libs: impl Iterator<Item = &'a FunctionLib>) -> HashSet<String> {
    libs.flat_map(|l| l.functions.iter().map(|f| f.name.to_ascii_lowercase()))
        .collect()
}

pub fn restore_functions(payload: &[u8], policy: &str) -> Result<(), String> {
    if payload.len() < 12 || !payload.starts_with(b"RUDFUNCv1\x00") {
        return Err("ERR DUMP payload version or checksum are wrong".to_string());
    }
    let crc_expected = u16::from_be_bytes([payload[10], payload[11]]);
    let json = &payload[12..];
    let crc_actual = crc16::State::<crc16::XMODEM>::calculate(json);
    if crc_expected != crc_actual {
        return Err("ERR DUMP payload version or checksum are wrong".to_string());
    }
    let libs: Vec<FunctionLib> = serde_json::from_slice(json)
        .map_err(|_| "ERR DUMP payload version or checksum are wrong".to_string())?;

    merge_function_libs(&mut FUNCTION_LIBS.write(), libs, policy)
}

/// Adds restored `libs` to `cache` under FUNCTION RESTORE's `policy`.
fn merge_function_libs(
    cache: &mut HashMap<String, FunctionLib>,
    libs: Vec<FunctionLib>,
    policy: &str,
) -> Result<(), String> {
    if policy == "FLUSH" {
        cache.clear();
        for lib in libs {
            cache.insert(lib.name.clone(), lib);
        }
    } else if policy == "APPEND" {
        // Name sets keep the checks linear: a payload may carry many
        // libraries and this runs under the global write lock.
        let lib_names: HashSet<String> = cache.keys().map(|k| k.to_ascii_lowercase()).collect();
        let func_names = function_names(cache.values());
        for lib in &libs {
            if lib_names.contains(&lib.name.to_ascii_lowercase()) {
                return Err(format!("ERR Library {} already exists", lib.name));
            }
            for f in &lib.functions {
                if func_names.contains(&f.name.to_ascii_lowercase()) {
                    return Err(format!("ERR Function {} already exists", f.name));
                }
            }
        }
        for lib in libs {
            cache.insert(lib.name.clone(), lib);
        }
    } else if policy == "REPLACE" {
        let replaced: HashSet<String> = libs.iter().map(|l| l.name.to_ascii_lowercase()).collect();
        let kept_funcs = function_names(
            cache
                .values()
                .filter(|l| !replaced.contains(&l.name.to_ascii_lowercase())),
        );
        for lib in &libs {
            for f in &lib.functions {
                if kept_funcs.contains(&f.name.to_ascii_lowercase()) {
                    return Err(format!("ERR Function {} already exists", f.name));
                }
            }
        }
        let mut keys: HashMap<String, String> = cache
            .keys()
            .map(|k| (k.to_ascii_lowercase(), k.clone()))
            .collect();
        for lib in libs {
            if let Some(existing_key) = keys.insert(lib.name.to_ascii_lowercase(), lib.name.clone())
            {
                cache.remove(&existing_key);
            }
            cache.insert(lib.name.clone(), lib);
        }
    }
    Ok(())
}

fn format_lua_error(s: &str) -> String {
    let first = s.lines().next().unwrap_or(s);
    if let Some(pos) = first.find("ERR ") {
        return first[pos..].to_string();
    }
    if let Some(pos) = first.find("NOSCRIPT ") {
        return first[pos..].to_string();
    }
    if let Some(pos) = first.find("WRONGTYPE ") {
        return first[pos..].to_string();
    }
    if let Some(pos) = first.find("attempt to call a nil value (field '") {
        let after = &first[pos + 36..];
        let field_name = after.split('\'').next().unwrap_or("");
        return format!("ERR attempt to call field '{}' (a nil value)", field_name);
    }
    if let Some(pos) = first.find("attempt to call a nil value (global '") {
        let after = &first[pos + 37..];
        let global_name = after.split('\'').next().unwrap_or("");
        return format!("ERR attempt to call global '{}' (a nil value)", global_name);
    }
    if first.contains("attempt to index a nil value") {
        return "ERR user_script:1: attempt to index a nil value script".to_string();
    }
    if first.starts_with("ERR ") {
        first.to_string()
    } else {
        format!("ERR {}", first)
    }
}

fn format_eval_error(err: &str, sha: &str) -> String {
    let mut msg = err.lines().next().unwrap_or(err).trim_start();
    if let Some(pos) = msg.find("runtime error: ") {
        msg = &msg[pos + 15..];
    }
    if let Some(stripped) = msg.strip_prefix('@') {
        msg = stripped;
    }
    if let Some(pos) = msg.find("NOREPLICAS ") {
        return msg[pos..].to_string();
    }
    if let Some(pos) = msg.find("OOM ") {
        return msg[pos..].to_string();
    }
    if let Some(pos) = msg.find("attempt to call a nil value (field '") {
        let after = &msg[pos + 36..];
        let field_name = after.split('\'').next().unwrap_or("");
        return format!(
            "ERR attempt to call field '{}' (a nil value) script: {}, on @user_script:1.",
            field_name, sha
        );
    }
    if let Some(pos) = msg.find("attempt to call a nil value (global '") {
        let after = &msg[pos + 37..];
        let global_name = after.split('\'').next().unwrap_or("");
        return format!(
            "ERR attempt to call global '{}' (a nil value) script: {}, on @user_script:1.",
            global_name, sha
        );
    }
    let final_prefix = if msg.starts_with("ERR ")
        || msg.starts_with("NOSCRIPT ")
        || msg.starts_with("WRONGTYPE ")
        || msg.starts_with("NOPERM ")
    {
        msg.to_string()
    } else {
        format!("ERR {}", msg)
    };
    format!("{} script: {}, on @user_script:1.", final_prefix, sha)
}

/// What the `redis.*` functions of the reused Lua state act on, set for
/// each script run.
struct ScriptCtx {
    db: RefCell<Option<Rc<RefCell<crate::shard::ShardDb>>>>,
    aof: RefCell<Option<Rc<RefCell<crate::aof::AofWriter>>>>,
    read_only: std::cell::Cell<bool>,
    /// The script's `allow-oom` flag: its writes run over maxmemory.
    allow_oom: std::cell::Cell<bool>,
    /// `redis.setresp`: 2 at the start of each run.
    resp_ver: Rc<RefCell<u8>>,
}

type ScriptTarget = (
    Rc<RefCell<crate::shard::ShardDb>>,
    Option<Rc<RefCell<crate::aof::AofWriter>>>,
    bool,
);

impl ScriptCtx {
    /// The running script's database, AOF writer and read-only flag.
    fn current(&self) -> mlua::Result<ScriptTarget> {
        let db = self.db.borrow().clone().ok_or_else(|| {
            mlua::Error::RuntimeError("ERR redis.call used outside a script run".to_string())
        })?;
        Ok((db, self.aof.borrow().clone(), self.read_only.get()))
    }
}

/// Bumped by SCRIPT FLUSH: every thread's Lua state is then rebuilt, as
/// Redis resets its Lua state.
static SCRIPT_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Compiled EVAL scripts kept per thread before the cache starts over.
const MAX_COMPILED_SCRIPTS: usize = 10_000;

/// A Lua state with the sandboxed Redis environment, kept per shard thread
/// and reused by each script run on it, as Redis keeps one. Building one
/// (and compiling the script) took about 50 us, far longer than running a
/// typical script: EVAL ran about 100x slower than SET.
struct ScriptVm {
    lua: Lua,
    ctx: Rc<ScriptCtx>,
    /// The xpcall wrapper EVAL scripts run under.
    runner: mlua::RegistryKey,
    /// Compiled EVAL scripts, by source.
    evals: RefCell<HashMap<String, mlua::RegistryKey>>,
    /// Functions of the libraries loaded so far, by lowercase name.
    functions: RefCell<HashMap<String, mlua::RegistryKey>>,
    /// The code each loaded library was loaded from: a library replaced
    /// since (FUNCTION LOAD REPLACE, RESTORE) is loaded again.
    loaded_libs: RefCell<HashMap<String, String>>,
    script_generation: u64,
    in_use: std::cell::Cell<bool>,
}

thread_local! {
    static SCRIPT_VM: RefCell<Option<Rc<ScriptVm>>> = const { RefCell::new(None) };
}

/// A [`ScriptVm`] lent to one script run; returns it when dropped.
struct VmLease(Rc<ScriptVm>);

impl std::ops::Deref for VmLease {
    type Target = ScriptVm;
    fn deref(&self) -> &ScriptVm {
        &self.0
    }
}

impl Drop for VmLease {
    fn drop(&mut self) {
        // The hook holds the run's state; KEYS / ARGV and the database
        // are the run's too.
        self.0.lua.remove_global_hook();
        if let Ok(real_g) = self.0.real_g() {
            let _ = real_g.raw_set("KEYS", Value::Nil);
            let _ = real_g.raw_set("ARGV", Value::Nil);
        }
        *self.0.ctx.db.borrow_mut() = None;
        *self.0.ctx.aof.borrow_mut() = None;
        crate::connection::SCRIPT_FIELDSETS.with(|f| f.borrow_mut().clear());
        crate::connection::SCRIPT_REPL_TARGETS.set(3);
        self.0.in_use.set(false);
    }
}

impl ScriptVm {
    fn new() -> Result<Self, String> {
        let lua = new_sandboxed_lua()?;
        let ctx = Rc::new(ScriptCtx {
            db: RefCell::new(None),
            aof: RefCell::new(None),
            read_only: std::cell::Cell::new(false),
            allow_oom: std::cell::Cell::new(false),
            resp_ver: Rc::new(RefCell::new(2)),
        });
        setup_redis_lua_env(&lua, &ctx)?;
        let runner = lua
            .load(
                r#"
            local f = ...
            return xpcall(f, function(err)
                if type(err) == "table" then
                    if err.err then
                        return tostring(err.err)
                    else
                        return "ERR unknown error"
                    end
                end
                return tostring(err)
            end)
            "#,
            )
            .into_function()
            .and_then(|f| lua.create_registry_value(f))
            .map_err(|e| e.to_string())?;
        Ok(Self {
            lua,
            ctx,
            runner,
            evals: RefCell::new(HashMap::new()),
            functions: RefCell::new(HashMap::new()),
            loaded_libs: RefCell::new(HashMap::new()),
            script_generation: SCRIPT_GENERATION.load(atomic::Ordering::Acquire),
            in_use: std::cell::Cell::new(false),
        })
    }

    /// This thread's state, set up for a run on `db`. A fresh one if a
    /// run (suspended past its time limit) still holds this thread's.
    fn acquire(
        db: &Rc<RefCell<crate::shard::ShardDb>>,
        aof: Option<Rc<RefCell<crate::aof::AofWriter>>>,
        read_only: bool,
        allow_oom: bool,
    ) -> Result<VmLease, String> {
        use std::sync::atomic::Ordering;
        let vm = SCRIPT_VM.with(|slot| -> Result<Rc<ScriptVm>, String> {
            let mut slot = slot.borrow_mut();
            let stale = slot
                .as_ref()
                .is_none_or(|vm| vm.script_generation != SCRIPT_GENERATION.load(Ordering::Acquire));
            if stale && slot.as_ref().is_none_or(|vm| !vm.in_use.get()) {
                *slot = Some(Rc::new(ScriptVm::new()?));
            }
            match slot.as_ref() {
                Some(vm) if !vm.in_use.get() && !stale => Ok(vm.clone()),
                _ => Ok(Rc::new(ScriptVm::new()?)),
            }
        })?;
        vm.in_use.set(true);
        crate::connection::SCRIPT_REPL_TARGETS.set(3);
        crate::connection::SCRIPT_FIELDSETS.with(|f| f.borrow_mut().clear());
        *vm.ctx.db.borrow_mut() = Some(db.clone());
        *vm.ctx.aof.borrow_mut() = aof;
        vm.ctx.read_only.set(read_only);
        vm.ctx.allow_oom.set(allow_oom);
        *vm.ctx.resp_ver.borrow_mut() = 2;
        Ok(VmLease(vm))
    }

    fn real_g(&self) -> Result<mlua::Table, String> {
        self.lua
            .named_registry_value("__real_G")
            .map_err(|e| e.to_string())
    }

    fn runner(&self) -> Result<mlua::Function, String> {
        self.lua
            .registry_value(&self.runner)
            .map_err(|e| e.to_string())
    }

    /// The compiled chunk of the EVAL script `src` (`processed` if its
    /// shebang line had to be commented out).
    fn compiled_eval(&self, src: &str, processed: Option<&str>) -> Result<mlua::Function, String> {
        if let Some(key) = self.evals.borrow().get(src) {
            return self.lua.registry_value(key).map_err(|e| e.to_string());
        }
        let f = self
            .lua
            .load(processed.unwrap_or(src))
            .set_name("@user_script")
            .into_function()
            .map_err(|e| format_lua_error(&e.to_string()))?;
        let key = self
            .lua
            .create_registry_value(f.clone())
            .map_err(|e| e.to_string())?;
        let mut evals = self.evals.borrow_mut();
        if evals.len() >= MAX_COMPILED_SCRIPTS {
            evals.clear();
            self.lua.expire_registry_values();
        }
        evals.insert(src.to_string(), key);
        Ok(f)
    }

    /// Function `name` of `lib`, loading the library into this state first
    /// if it isn't yet.
    fn function(&self, lib: &FunctionLib, name: &str) -> Result<mlua::Function, String> {
        let lower = name.to_lowercase();
        let loaded = self.loaded_libs.borrow().get(&lib.name) == Some(&lib.raw_code);
        if !loaded {
            self.load_library(lib)?;
        }
        let functions = self.functions.borrow();
        let key = functions
            .get(&lower)
            .ok_or_else(|| format!("ERR Function '{}' registered but failed to capture", name))?;
        self.lua.registry_value(key).map_err(|e| e.to_string())
    }

    /// Runs `lib`'s code with a `redis` whose `register_function` records
    /// each function it registers.
    fn load_library(&self, lib: &FunctionLib) -> Result<(), String> {
        let lua = &self.lua;
        let captured: Rc<RefCell<Vec<(String, mlua::Function)>>> =
            Rc::new(RefCell::new(Vec::new()));
        let in_load_phase = Rc::new(std::cell::Cell::new(true));
        let (captured_in, phase_in) = (captured.clone(), in_load_phase.clone());
        let reg_fn = lua
            .create_function(move |_lua, margs: MultiValue| {
                if !phase_in.get() {
                    return Err(mlua::Error::RuntimeError(
                        "redis.register_function can only be called on FUNCTION LOAD command"
                            .to_string(),
                    ));
                }
                let mut name_opt = None;
                let mut func_opt = None;
                match margs.iter().next() {
                    Some(Value::String(s)) => {
                        if let Ok(name_str) = s.to_str() {
                            name_opt = Some(name_str.to_string());
                        }
                        if let Some(Value::Function(f)) = margs.iter().nth(1) {
                            func_opt = Some(f.clone());
                        }
                    }
                    Some(Value::Table(t)) => {
                        if let Ok(name_str) = t
                            .raw_get::<String>("function_name")
                            .or_else(|_| t.raw_get::<String>("name"))
                        {
                            name_opt = Some(name_str);
                        }
                        if let Ok(f) = t.raw_get::<mlua::Function>("callback") {
                            func_opt = Some(f);
                        }
                    }
                    _ => {}
                }
                if let (Some(name), Some(f)) = (name_opt, func_opt) {
                    captured_in.borrow_mut().push((name.to_lowercase(), f));
                }
                Ok(())
            })
            .map_err(|e| e.to_string())?;

        let load_redis_proxy = create_load_redis_proxy(lua, reg_fn).map_err(|e| e.to_string())?;
        let real_g = self.real_g()?;
        let runtime_redis: Value = real_g.raw_get("redis").map_err(|e| e.to_string())?;
        real_g
            .raw_set("redis", load_redis_proxy)
            .map_err(|e| e.to_string())?;
        let loaded = lua
            .load(&lib.raw_code)
            .exec()
            .map_err(|e| format!("ERR Failed to compile library: {}", e));
        in_load_phase.set(false);
        real_g
            .raw_set("redis", runtime_redis)
            .map_err(|e| e.to_string())?;
        loaded?;
        let mut functions = self.functions.borrow_mut();
        for (name, f) in captured.borrow_mut().drain(..) {
            let key = lua.create_registry_value(f).map_err(|e| e.to_string())?;
            functions.insert(name, key);
        }
        self.loaded_libs
            .borrow_mut()
            .insert(lib.name.clone(), lib.raw_code.clone());
        Ok(())
    }
}

/// Execute a registered Redis 7 Function via FCALL
fn prepare_function(
    func_name: &str,
    keys: &[Bytes],
    args: &[Bytes],
    db: &Rc<RefCell<crate::shard::ShardDb>>,
    aof: Option<Rc<RefCell<crate::aof::AofWriter>>>,
    read_only: bool,
    can_yield: bool,
) -> Result<ScriptRun, String> {
    SCRIPT_RECORDED_ERROR.set(false);
    let (lib, func_def) = {
        let cache = FUNCTION_LIBS.read();
        let mut found = None;
        for l in cache.values() {
            if let Some(f) = l
                .functions
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case(func_name))
            {
                found = Some((l.clone(), f.clone()));
                break;
            }
        }
        found.ok_or_else(|| "ERR Function not found".to_string())?
    };

    if read_only && !func_def.flags.iter().any(|f| f == "no-writes") {
        return Err("ERR Can not execute a script with write flag using *_ro command.".to_string());
    }

    let effective_read_only = read_only || func_def.flags.iter().any(|f| f == "no-writes");
    let in_cluster = cluster_enabled(db.borrow().port);
    if in_cluster && func_def.flags.iter().any(|f| f == "no-cluster") {
        return Err(SCRIPT_NO_CLUSTER_ERR.to_string());
    }

    let allow_oom = func_def.flags.iter().any(|f| f == "allow-oom");
    let vm = ScriptVm::acquire(db, aof, effective_read_only, allow_oom)?;
    let lua = vm.lua.clone();
    // FUNCTION STATS shows the running function and its FCALL command.
    let mut argv = vec![
        Bytes::from_static(if read_only { b"fcall_ro" } else { b"fcall" }),
        Bytes::copy_from_slice(func_name.as_bytes()),
        Bytes::from(keys.len().to_string()),
    ];
    argv.extend(keys.iter().cloned());
    argv.extend(args.iter().cloned());
    let run = ScriptRunGuard::start(db.borrow().port, false, Some((func_def.name.clone(), argv)));
    crate::slot_stats::script_begin(keys.first().map(|k| crate::router::key_slot(k)));
    if in_cluster && !func_def.flags.iter().any(|f| f == "allow-cross-slot-keys") {
        run.pin_slot(keys);
    }
    let ctl = YieldControl::new(can_yield);
    install_script_hook(&lua, &run.0, &ctl)?;
    let (keys_tbl, argv_tbl) = keys_and_argv(&lua, keys, args)?;
    let f = vm.function(&lib, &func_def.name)?;

    let thread = lua.create_thread(f).map_err(|e| e.to_string())?;
    ctl.main.set(thread.to_pointer());
    let first_args = (keys_tbl, argv_tbl)
        .into_lua_multi(&lua)
        .map_err(|e| e.to_string())?;
    Ok(ScriptRun {
        thread,
        first_args: Some(first_args),
        resp_ver: vm.0.ctx.resp_ver.clone(),
        kind: ScriptKind::Function,
        ctl,
        run,
        vm,
        frozen: crate::clock::snapshot(),
        _blocked: crate::connection::BlockedServingPause::start(),
    })
}

/// Runs an FCALL to its end on this thread: it never yields.
pub fn call_function(
    func_name: &str,
    keys: &[Bytes],
    args: &[Bytes],
    db: &Rc<RefCell<crate::shard::ShardDb>>,
    aof: Option<Rc<RefCell<crate::aof::AofWriter>>>,
    read_only: bool,
) -> Result<Vec<u8>, String> {
    prepare_function(func_name, keys, args, db, aof, read_only, false)?.run_to_end()
}

/// Runs an FCALL for a connection, yielding past `busy-reply-threshold`
/// (see [`drive_script`]).
pub async fn call_function_yielding(
    func_name: &str,
    keys: &[Bytes],
    args: &[Bytes],
    db: &Rc<RefCell<crate::shard::ShardDb>>,
    aof: Option<Rc<RefCell<crate::aof::AofWriter>>>,
    read_only: bool,
) -> Result<Vec<u8>, String> {
    let run = prepare_function(func_name, keys, args, db, aof, read_only, true)?;
    drive_script(run, db).await
}

/// What a [`ScriptRun`] runs: an EVAL script (its source, for the SHA in
/// error replies) or a function.
enum ScriptKind {
    Eval(String),
    Function,
}

/// A script prepared to run in its own Lua thread, resumed until it
/// finishes. Its instruction hook may suspend it (see [`install_script_hook`]).
/// Field order is drop order: the thread and its pending arguments go
/// before the guard (which unregisters the run) and the Lua state.
struct ScriptRun {
    thread: mlua::Thread,
    first_args: Option<MultiValue>,
    resp_ver: Rc<RefCell<u8>>,
    kind: ScriptKind,
    ctl: Rc<YieldControl>,
    run: ScriptRunGuard,
    /// The Lua state it runs in, held until it ends.
    vm: VmLease,
    /// The time its commands see (Redis freezes time for a script).
    frozen: (std::time::Instant, std::time::SystemTime),
    /// Blocked clients are served once the script is done (Redis too).
    _blocked: Option<crate::connection::BlockedServingPause>,
}

/// One resumption of a [`ScriptRun`].
enum ScriptStep {
    /// The hook suspended it: resume it later.
    Yielded,
    Done(Result<Vec<u8>, String>),
}

impl ScriptRun {
    fn step(&mut self) -> ScriptStep {
        // Only while it runs: tasks this thread runs while it is suspended
        // see the real time.
        let _frozen = crate::clock::Frozen::at(self.frozen);
        let args = self.first_args.take().unwrap_or_default();
        self.ctl.hook_yielded.set(false);
        self.ctl.resumed_at.set(std::time::Instant::now());
        let res = match self.thread.resume::<MultiValue>(args) {
            Err(e) => Err(format_lua_error(&e.to_string())),
            Ok(vals) => {
                if self.thread.status() == mlua::thread::ThreadStatus::Resumable {
                    if self.ctl.hook_yielded.get() {
                        return ScriptStep::Yielded;
                    }
                    // The script's own `coroutine.yield()` at top level.
                    Err("ERR attempt to yield from outside a coroutine".to_string())
                } else {
                    self.finish(vals)
                }
            }
        };
        ScriptStep::Done(res.map_err(|e| self.run.0.error_or_killed(e)))
    }

    /// The reply for the values the script's thread returned.
    fn finish(&self, vals: MultiValue) -> Result<Vec<u8>, String> {
        let res = match &self.kind {
            ScriptKind::Eval(src) => {
                let (ok, res): (bool, Value) = self
                    .vm
                    .lua
                    .unpack_multi(vals)
                    .map_err(|e| format_lua_error(&e.to_string()))?;
                if !ok {
                    let err_msg = match res {
                        Value::String(s) => s.to_str().map(|s| s.to_string()).unwrap_or_default(),
                        _ => format!("{:?}", res),
                    };
                    let sha = load_script(src.as_bytes());
                    return Err(format_eval_error(&err_msg, &sha));
                }
                res
            }
            ScriptKind::Function => vals.into_iter().next().unwrap_or(Value::Nil),
        };
        let mut out = Vec::new();
        let ver = *self.resp_ver.borrow();
        lua_val_to_resp_with_depth(&res, &mut out, 0, ver)?;
        Ok(out)
    }

    fn run_to_end(mut self) -> Result<Vec<u8>, String> {
        loop {
            if let ScriptStep::Done(res) = self.step() {
                return res;
            }
        }
    }
}

/// Runs a script command another shard sent here (its keys live on this
/// shard): EVAL, EVALSHA or FCALL as `auth_user`, yielding past
/// `busy-reply-threshold` like a local script. Returns the reply.
async fn lock_cross_shard_if_needed(
    router: &crate::router::Router,
    keys: &[Bytes],
) -> Option<crate::router::CrossShardScriptGuard> {
    if router.cluster_enabled || crate::connection::cross_shard_strict() || keys.len() < 2 {
        return None;
    }
    let mut shards: smallvec::SmallVec<[usize; 4]> = smallvec::SmallVec::new();
    for k in keys {
        let s = router.target_shard(k);
        if !shards.contains(&s) {
            shards.push(s);
        }
    }
    if shards.len() <= 1 {
        return None;
    }
    shards.sort_unstable();
    let remote_shards: smallvec::SmallVec<[usize; 4]> = shards
        .into_iter()
        .filter(|&s| s != router.shard_id)
        .collect();
    let guard = router.lock_shards_for_script(&remote_shards).await;
    set_cross_shard_remotes(router.clone(), guard.remotes.clone());
    Some(guard)
}

pub async fn run_script_command(
    router: &crate::router::Router,
    cmd: crate::resp::Command,
) -> Vec<u8> {
    use crate::resp::Command;
    let mut out = Vec::new();
    let saved_db = crate::connection::CURRENT_DB.get();
    let res = match cmd {
        Command::Eval {
            script,
            keys,
            args,
            read_only,
            auth_user,
        } => {
            crate::connection::CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = auth_user);
            let script_str = String::from_utf8_lossy(&script).into_owned();
            load_script(&script);
            let _xshard_guard = lock_cross_shard_if_needed(router, &keys).await;
            Some(
                eval_script_yielding(
                    &script_str,
                    &keys,
                    &args,
                    &router.local_db,
                    router.aof(),
                    read_only,
                )
                .await,
            )
        }
        Command::Evalsha {
            sha,
            keys,
            args,
            read_only,
            auth_user,
        } => {
            crate::connection::CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = auth_user);
            match get_script(&String::from_utf8_lossy(&sha)) {
                Some(script) => {
                    let _xshard_guard = lock_cross_shard_if_needed(router, &keys).await;
                    Some(
                        eval_script_yielding(
                            &script,
                            &keys,
                            &args,
                            &router.local_db,
                            router.aof(),
                            read_only,
                        )
                        .await,
                    )
                }
                None => {
                    out.extend_from_slice(b"-NOSCRIPT No matching script. Please use EVAL.\r\n");
                    None
                }
            }
        }
        Command::Fcall {
            function,
            keys,
            args,
            read_only,
            auth_user,
        } => {
            crate::connection::CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = auth_user);
            let _xshard_guard = lock_cross_shard_if_needed(router, &keys).await;
            Some(
                call_function_yielding(
                    &function,
                    &keys,
                    &args,
                    &router.local_db,
                    router.aof(),
                    read_only,
                )
                .await,
            )
        }
        _ => {
            out.extend_from_slice(b"-ERR internal error: not a script command\r\n");
            None
        }
    };
    match res {
        Some(Ok(resp)) => out.extend_from_slice(&resp),
        Some(Err(e)) => crate::connection::write_resp_err(&mut out, e),
        None => {}
    }
    crate::connection::CURRENT_DB.set(saved_db);
    router.local_db.borrow_mut().select_db(saved_db);
    out
}

/// How long a suspended script waits before it resumes: the shard's event
/// loop runs meanwhile (connections get -BUSY, SCRIPT KILL arrives).
const SCRIPT_YIELD_PAUSE: std::time::Duration = std::time::Duration::from_millis(1);

/// Runs `run` to its end, handing the shard's event loop a turn whenever
/// its hook suspends it (only past `busy-reply-threshold`). While it is
/// suspended the shard counts as busy with it ([`script_suspended`]): the
/// connections' -BUSY gate, the shard's mailbox and its cron hold off, so
/// the script stays atomic. The per-command thread state other tasks set
/// meanwhile is put back before it resumes.
async fn drive_script(
    mut run: ScriptRun,
    db: &Rc<RefCell<crate::shard::ShardDb>>,
) -> Result<Vec<u8>, String> {
    let mut suspended: Option<ShardSuspended> = None;
    loop {
        match run.step() {
            ScriptStep::Done(res) => {
                drop(suspended);
                return res;
            }
            ScriptStep::Yielded => {
                suspended.get_or_insert_with(ShardSuspended::enter);
                let state = ScriptThreadState::save(db);
                monoio::time::sleep(SCRIPT_YIELD_PAUSE).await;
                state.restore(db);
            }
        }
    }
}

fn prepare_eval(
    script_content: &str,
    keys: &[Bytes],
    args: &[Bytes],
    db: &Rc<RefCell<crate::shard::ShardDb>>,
    aof: Option<Rc<RefCell<crate::aof::AofWriter>>>,
    read_only: bool,
    can_yield: bool,
) -> Result<ScriptRun, String> {
    SCRIPT_RECORDED_ERROR.set(false);
    let mut effective_read_only = read_only;
    let mut allow_oom = false;
    let mut processed_script: Option<String> = None;
    // A script without a shebang may touch keys of any slot (Redis keeps
    // that for old scripts); one with a shebang must opt in.
    let mut cross_slot = true;
    let mut no_cluster = false;

    let first_line = script_content.lines().next().unwrap_or("");
    if first_line.trim_start().starts_with("#!") {
        let trimmed = first_line.trim();
        let after = trimmed[2..].trim();
        let mut parts = after.split_whitespace();
        let engine = parts.next().unwrap_or("");
        if !engine.eq_ignore_ascii_case("lua") {
            return Err("ERR Unexpected engine in script shebang".to_string());
        }
        cross_slot = false;
        for opt in parts {
            if let Some(pos) = opt.find('=') {
                let key = &opt[..pos];
                let val = opt[pos + 1..].trim_matches('"');
                if key != "flags" {
                    return Err(format!("ERR Unknown lua shebang option: '{}'", key));
                }
                for f in val.split(',') {
                    let f_trim = f.trim();
                    if f_trim == "no-writes" {
                        effective_read_only = true;
                    } else if f_trim == "allow-oom" {
                        allow_oom = true;
                    } else if f_trim == "allow-cross-slot-keys" {
                        cross_slot = true;
                    } else if f_trim == "no-cluster" {
                        no_cluster = true;
                    } else if f_trim == "allow-stale" {
                        // valid flags
                    } else {
                        return Err(format!(
                            "ERR Unexpected flag in script shebang: '{}'",
                            f_trim
                        ));
                    }
                }
            } else {
                return Err(format!("ERR Unknown lua shebang option: '{}'", opt));
            }
        }
        processed_script = Some(
            script_content
                .lines()
                .enumerate()
                .map(|(i, line)| {
                    if i == 0 {
                        format!("--{}", line)
                    } else {
                        line.to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join("\n"),
        );
    }

    let in_cluster = cluster_enabled(db.borrow().port);
    if no_cluster && in_cluster {
        return Err(SCRIPT_NO_CLUSTER_ERR.to_string());
    }
    let vm = ScriptVm::acquire(db, aof, effective_read_only, allow_oom)?;
    let lua = vm.lua.clone();
    let run = ScriptRunGuard::start(db.borrow().port, true, None);
    crate::slot_stats::script_begin(keys.first().map(|k| crate::router::key_slot(k)));
    if in_cluster && !cross_slot {
        run.pin_slot(keys);
    }
    let ctl = YieldControl::new(can_yield);
    install_script_hook(&lua, &run.0, &ctl)?;
    let (keys_tbl, argv_tbl) = keys_and_argv(&lua, keys, args)?;
    let real_g = vm.real_g()?;
    real_g
        .raw_set("KEYS", keys_tbl)
        .map_err(|e| e.to_string())?;
    real_g
        .raw_set("ARGV", argv_tbl)
        .map_err(|e| e.to_string())?;

    let chunk_func = vm.compiled_eval(script_content, processed_script.as_deref())?;
    let runner = vm.runner()?;
    let thread = lua.create_thread(runner).map_err(|e| e.to_string())?;
    ctl.main.set(thread.to_pointer());
    let first_args = chunk_func.into_lua_multi(&lua).map_err(|e| e.to_string())?;
    Ok(ScriptRun {
        thread,
        first_args: Some(first_args),
        resp_ver: vm.0.ctx.resp_ver.clone(),
        kind: ScriptKind::Eval(script_content.to_string()),
        ctl,
        run,
        vm,
        frozen: crate::clock::snapshot(),
        _blocked: crate::connection::BlockedServingPause::start(),
    })
}

/// The KEYS and ARGV tables of one script run.
fn keys_and_argv(
    lua: &Lua,
    keys: &[Bytes],
    args: &[Bytes],
) -> Result<(mlua::Table, mlua::Table), String> {
    let table = |items: &[Bytes]| -> mlua::Result<mlua::Table> {
        let t = lua.create_table_with_capacity(items.len(), 0)?;
        for (i, k) in items.iter().enumerate() {
            t.raw_set(i + 1, lua.create_string(k.as_ref())?)?;
        }
        Ok(t)
    };
    Ok((
        table(keys).map_err(|e| e.to_string())?,
        table(args).map_err(|e| e.to_string())?,
    ))
}

/// Runs an EVAL script to its end on this thread (AOF replay, scripts
/// another shard sent here): it never yields.
pub fn eval_script(
    script_content: &str,
    keys: &[Bytes],
    args: &[Bytes],
    db: &Rc<RefCell<crate::shard::ShardDb>>,
    aof: Option<Rc<RefCell<crate::aof::AofWriter>>>,
    read_only: bool,
) -> Result<Vec<u8>, String> {
    prepare_eval(script_content, keys, args, db, aof, read_only, false)?.run_to_end()
}

/// Runs an EVAL script for a connection: past `busy-reply-threshold` it
/// hands the shard's event loop a turn now and then (see [`drive_script`]).
pub async fn eval_script_yielding(
    script_content: &str,
    keys: &[Bytes],
    args: &[Bytes],
    db: &Rc<RefCell<crate::shard::ShardDb>>,
    aof: Option<Rc<RefCell<crate::aof::AofWriter>>>,
    read_only: bool,
) -> Result<Vec<u8>, String> {
    let run = prepare_eval(script_content, keys, args, db, aof, read_only, true)?;
    drive_script(run, db).await
}

fn setup_redis_lua_env(lua: &Lua, ctx: &Rc<ScriptCtx>) -> Result<(), String> {
    let real_g = lua.create_table().map_err(|e| e.to_string())?;

    let globals = lua.globals();
    for pair in globals.clone().pairs::<Value, Value>() {
        let (k, v) = pair.map_err(|e| e.to_string())?;
        real_g.set(k, v).map_err(|e| e.to_string())?;
    }

    static SEED_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let seed = nanos ^ SEED_COUNTER.fetch_add(1, atomic::Ordering::Relaxed);
    let _ = lua.load(format!("math.randomseed({})", seed)).exec();

    let table_mod: mlua::Table = real_g.get("table").map_err(|e| e.to_string())?;
    let unpack_fn: mlua::Function = table_mod.get("unpack").map_err(|e| e.to_string())?;
    real_g.set("unpack", unpack_fn).map_err(|e| e.to_string())?;

    // Wrap `load` to enforce text-only ("t") chunks so scripts cannot smuggle
    // precompiled Lua 5.4 binary bytecode (a classic VM sandbox escape vector).
    let orig_load: mlua::Function = real_g.get("load").map_err(|e| e.to_string())?;
    let safe_load = lua
        .create_function(
            move |_,
                  (chunk, chunkname, mode, env): (
                Value,
                Option<Value>,
                Option<String>,
                Option<Value>,
            )| {
                if let Some(ref m) = mode
                    && !m.contains('t')
                {
                    return Ok((
                        Value::Nil,
                        Some("attempt to load a binary chunk (mode is 't')".to_string()),
                    ));
                }
                let res: MultiValue = match env {
                    Some(e) => orig_load.call((chunk, chunkname, "t", e))?,
                    None => orig_load.call((chunk, chunkname, "t"))?,
                };
                let mut iter = res.into_iter();
                let first = iter.next().unwrap_or(Value::Nil);
                let second = iter.next().and_then(|v| match v {
                    Value::String(s) => Some(s.to_string_lossy()),
                    _ => None,
                });
                Ok((first, second))
            },
        )
        .map_err(|e| e.to_string())?;
    real_g.set("load", safe_load).map_err(|e| e.to_string())?;

    let loadstring_fn = lua
        .create_function(|lua, (code, name): (Value, Option<String>)| {
            let load_fn: mlua::Function = lua.globals().get("load")?;
            load_fn.call::<MultiValue>((code, name, "t"))
        })
        .map_err(|e| e.to_string())?;
    real_g
        .set("loadstring", loadstring_fn)
        .map_err(|e| e.to_string())?;

    // Defense in depth: ensure unsafe globals are nil even though IO/PACKAGE/DEBUG
    // are never loaded into the Lua state by `new_sandboxed_lua()`.
    for disallowed in [
        "dofile", "loadfile", "print", "io", "package", "require", "debug",
    ] {
        real_g
            .set(disallowed, Value::Nil)
            .map_err(|e| e.to_string())?;
    }

    if let Ok(os_tbl) = real_g.get::<mlua::Table>("os") {
        for pair in os_tbl.clone().pairs::<Value, Value>() {
            if let Ok((k, _)) = pair
                && let Value::String(s) = &k
                && s.as_bytes() != b"clock"
            {
                let _ = os_tbl.set(k, Value::Nil);
            }
        }
    }

    register_bit_module(lua, &real_g).map_err(|e| e.to_string())?;
    register_cjson_module(lua, &real_g).map_err(|e| e.to_string())?;
    register_cmsgpack_module(lua, &real_g).map_err(|e| e.to_string())?;

    let real_redis = register_redis_module(lua, &real_g, ctx).map_err(|e| e.to_string())?;
    lua.set_named_registry_value("__real_redis", real_redis)
        .map_err(|e| e.to_string())?;

    lua.set_named_registry_value("__real_G", real_g.clone())
        .map_err(|e| e.to_string())?;

    let setup_sandbox: mlua::Function = lua
        .load(
            r#"
        local real_g = ...
        local globals = _G
        local setmetatable = setmetatable
        local getmetatable = getmetatable
        local error = error
        local pairs = pairs
        local ipairs = ipairs
        local type = type
        local tostring = tostring

        -- Tables scripts must not change: the state is reused by every
        -- script on this thread, so a change would leak into the next.
        local protected = setmetatable({}, { __mode = "k" })
        local function readonly_error() error("Attempt to modify a readonly table", 2) end

        local str_proxy = {}
        local str_proxy_mt = {
            __index = real_g.string,
            __newindex = readonly_error
        }
        setmetatable(str_proxy, str_proxy_mt)

        local g_proxy = {}
        local g_proxy_mt = {
            __newindex = readonly_error
        }
        setmetatable(g_proxy, g_proxy_mt)

        local function readonly(tbl)
            local proxy = {}
            setmetatable(proxy, {
                __index = tbl,
                __newindex = readonly_error,
                __pairs = function() return pairs(tbl) end,
                __len = function() return #tbl end
            })
            return proxy
        end
        for _, name in ipairs({ "string", "table", "math", "os", "coroutine", "utf8" }) do
            if type(real_g[name]) == "table" then
                real_g[name] = readonly(real_g[name])
            end
        end
        for _, v in pairs(real_g) do
            if type(v) == "table" then protected[v] = true end
        end
        protected[globals] = true
        protected[str_proxy] = true
        protected[g_proxy] = true

        local orig_getmetatable = real_g.getmetatable
        local function safe_getmetatable(t)
            if t == globals or protected[t] then
                return g_proxy
            end
            if type(t) == "string" then
                return str_proxy
            end
            return orig_getmetatable(t)
        end
        real_g.getmetatable = safe_getmetatable

        local orig_setmetatable = real_g.setmetatable
        local function safe_setmetatable(t, mt)
            if t == globals or protected[t] then
                error("Attempt to modify a readonly table", 2)
            end
            return orig_setmetatable(t, mt)
        end
        real_g.setmetatable = safe_setmetatable

        local orig_rawset = real_g.rawset
        real_g.rawset = function(t, k, v)
            if t == globals or protected[t] then
                error("Attempt to modify a readonly table", 2)
            end
            return orig_rawset(t, k, v)
        end

        for k in pairs(globals) do
            globals[k] = nil
        end

        local g_mt = {
            __index = function(t, k)
                if k == "_G" then return globals end
                local v = real_g[k]
                if v ~= nil then return v end
                error(string.format("Script attempted to access nonexistent global variable '%s'", tostring(k)), 2)
            end,
            __newindex = function(t, k, v)
                error("Attempt to modify a readonly table", 2)
            end
        }
        local g_mt_meta = {
            __newindex = readonly_error
        }
        setmetatable(g_mt, g_mt_meta)
        setmetatable(globals, g_mt)
        "#,
        )
        .into_function()
        .map_err(|e| e.to_string())?;

    setup_sandbox
        .call::<()>(real_g)
        .map_err(|e| e.to_string())?;

    Ok(())
}

fn make_table_readonly_proxy(lua: &Lua, tbl: mlua::Table) -> mlua::Result<mlua::Table> {
    let make_fn: mlua::Function = lua
        .load(
            r#"
        local tbl = ...
        local proxy = {}
        local mt = {
            __index = tbl,
            __newindex = function() error("Attempt to modify a readonly table", 2) end,
            __pairs = function() return pairs(tbl) end,
            __len = function() return #tbl end
        }
        local mt_meta = {
            __newindex = function() error("Attempt to modify a readonly table", 2) end
        }
        setmetatable(mt, mt_meta)
        setmetatable(proxy, mt)
        return proxy
        "#,
        )
        .into_function()?;
    make_fn.call(tbl)
}

fn register_bit_module(lua: &Lua, real_g: &mlua::Table) -> mlua::Result<()> {
    let bit = lua.create_table()?;

    bit.set(
        "tobit",
        lua.create_function(|_lua, x: f64| Ok(x as i64 as i32))?,
    )?;

    bit.set(
        "tohex",
        lua.create_function(|_lua, (val, n): (i64, Option<i64>)| {
            let n = n.unwrap_or(8);
            let uval = (val as i32) as u32;
            let uppercase = n < 0;
            let abs_n = if n == i64::MIN || n <= -8 {
                8
            } else if n < 0 {
                (-n) as usize
            } else if n > 8 {
                8
            } else if n < 1 {
                1
            } else {
                n as usize
            };
            let mask = if abs_n == 8 {
                0xffff_ffff
            } else {
                (1u32 << (abs_n * 4)) - 1
            };
            let masked = uval & mask;
            if uppercase {
                Ok(format!("{:0width$X}", masked, width = abs_n))
            } else {
                Ok(format!("{:0width$x}", masked, width = abs_n))
            }
        })?,
    )?;

    bit.set(
        "bnot",
        lua.create_function(|_lua, v: Value| {
            let n = val_to_i32(&v).unwrap_or(0);
            Ok(!n)
        })?,
    )?;

    bit.set(
        "band",
        lua.create_function(|_lua, args: MultiValue| {
            let mut res = -1i32;
            for v in args {
                if let Some(n) = val_to_i32(&v) {
                    res &= n;
                }
            }
            Ok(res)
        })?,
    )?;

    bit.set(
        "bor",
        lua.create_function(|_lua, args: MultiValue| {
            let mut res = 0i32;
            for v in args {
                if let Some(n) = val_to_i32(&v) {
                    res |= n;
                }
            }
            Ok(res)
        })?,
    )?;

    bit.set(
        "bxor",
        lua.create_function(|_lua, args: MultiValue| {
            let mut res = 0i32;
            for v in args {
                if let Some(n) = val_to_i32(&v) {
                    res ^= n;
                }
            }
            Ok(res)
        })?,
    )?;

    bit.set(
        "lshift",
        lua.create_function(|_lua, (a, b): (i64, i64)| {
            let a = a as i32 as u32;
            let b = (b as u32) & 31;
            Ok((a.wrapping_shl(b)) as i32)
        })?,
    )?;

    bit.set(
        "rshift",
        lua.create_function(|_lua, (a, b): (i64, i64)| {
            let a = a as i32 as u32;
            let b = (b as u32) & 31;
            Ok((a.wrapping_shr(b)) as i32)
        })?,
    )?;

    bit.set(
        "arshift",
        lua.create_function(|_lua, (a, b): (i64, i64)| {
            let a = a as i32;
            let b = (b as u32) & 31;
            Ok(a.wrapping_shr(b))
        })?,
    )?;

    bit.set(
        "rol",
        lua.create_function(|_lua, (a, b): (i64, i64)| {
            let a = a as i32 as u32;
            let b = (b as u32) & 31;
            Ok(a.rotate_left(b) as i32)
        })?,
    )?;

    bit.set(
        "ror",
        lua.create_function(|_lua, (a, b): (i64, i64)| {
            let a = a as i32 as u32;
            let b = (b as u32) & 31;
            Ok(a.rotate_right(b) as i32)
        })?,
    )?;

    bit.set(
        "bswap",
        lua.create_function(|_lua, a: i64| {
            let a = (a as i32 as u32).swap_bytes();
            Ok(a as i32)
        })?,
    )?;

    let proxy = make_table_readonly_proxy(lua, bit)?;
    real_g.set("bit", proxy)?;
    Ok(())
}

fn val_to_i32(v: &Value) -> Option<i32> {
    match v {
        Value::Integer(i) => Some(*i as i32),
        Value::Number(n) => Some(*n as i64 as i32),
        _ => None,
    }
}

#[derive(Clone, Debug)]
struct CJsonConfig {
    decode_array_with_array_mt: bool,
    encode_invalid_numbers: bool,
    encode_max_depth: usize,
    decode_max_depth: usize,
}

impl Default for CJsonConfig {
    fn default() -> Self {
        Self {
            decode_array_with_array_mt: false,
            encode_invalid_numbers: false,
            encode_max_depth: 1000,
            decode_max_depth: 1000,
        }
    }
}

fn register_cjson_module(lua: &Lua, real_g: &mlua::Table) -> mlua::Result<()> {
    let cfg = Rc::new(RefCell::new(CJsonConfig::default()));
    let cjson = lua.create_table()?;

    // cjson.null
    let null_val = lua.create_table()?;
    let null_mt = lua.create_table()?;
    null_mt.set(
        "__tostring",
        lua.create_function(|_lua, ()| Ok("null".to_string()))?,
    )?;
    let _ = null_val.set_metatable(Some(null_mt));
    cjson.set("null", null_val.clone())?;

    // array metatable for decode_array_with_array_mt
    let array_mt = lua.create_table()?;
    let array_mt_meta = lua.create_table()?;
    let array_mt_index = lua.create_table()?;
    array_mt_index.set("__is_cjson_array", true)?;
    array_mt_meta.set("__index", array_mt_index)?;
    let err_fn: mlua::Function = lua
        .load("error('Attempt to modify a readonly table', 2)")
        .into_function()?;
    array_mt_meta.set("__newindex", err_fn)?;
    let _ = array_mt.set_metatable(Some(array_mt_meta));

    // cjson.decode
    let cfg_dec = cfg.clone();
    let null_dec = Value::Table(null_val.clone());
    let array_mt_dec = array_mt.clone();
    let decode_fn = lua.create_function(move |lua, json_str: mlua::LuaString| {
        let s = json_str.to_str()?;
        let parsed: serde_json::Value = serde_json::from_str(&s).map_err(|e| {
            mlua::Error::RuntimeError(format!("Expected value but found invalid token: {}", e))
        })?;
        json_val_to_lua(lua, parsed, &cfg_dec.borrow(), &null_dec, &array_mt_dec, 1)
    })?;
    cjson.set("decode", decode_fn)?;

    // cjson.encode
    let cfg_enc = cfg.clone();
    let null_enc = Value::Table(null_val.clone());
    let encode_fn = lua.create_function(move |_lua, val: Value| {
        lua_val_to_json_str(&val, &cfg_enc.borrow(), &null_enc, 1)
            .map_err(mlua::Error::RuntimeError)
    })?;
    cjson.set("encode", encode_fn)?;

    // cjson.decode_array_with_array_mt
    let cfg_mt = cfg.clone();
    cjson.set(
        "decode_array_with_array_mt",
        lua.create_function(move |_lua, enable: Option<bool>| {
            cfg_mt.borrow_mut().decode_array_with_array_mt = enable.unwrap_or(true);
            Ok(())
        })?,
    )?;

    // cjson.encode_keep_buffer
    cjson.set(
        "encode_keep_buffer",
        lua.create_function(|_lua, _enable: Option<bool>| Ok(()))?,
    )?;

    // cjson.encode_max_depth
    let cfg_emd = cfg.clone();
    cjson.set(
        "encode_max_depth",
        lua.create_function(move |_lua, depth: usize| {
            cfg_emd.borrow_mut().encode_max_depth = depth;
            Ok(())
        })?,
    )?;

    // cjson.decode_max_depth
    let cfg_dmd = cfg.clone();
    cjson.set(
        "decode_max_depth",
        lua.create_function(move |_lua, depth: usize| {
            cfg_dmd.borrow_mut().decode_max_depth = depth;
            Ok(())
        })?,
    )?;

    // cjson.encode_invalid_numbers
    let cfg_ein = cfg.clone();
    cjson.set(
        "encode_invalid_numbers",
        lua.create_function(move |_lua, enable: Option<bool>| {
            cfg_ein.borrow_mut().encode_invalid_numbers = enable.unwrap_or(true);
            Ok(())
        })?,
    )?;

    let proxy = make_table_readonly_proxy(lua, cjson)?;
    real_g.set("cjson", proxy)?;
    Ok(())
}

fn json_val_to_lua(
    lua: &Lua,
    val: serde_json::Value,
    cfg: &CJsonConfig,
    null_val: &Value,
    array_mt: &mlua::Table,
    depth: usize,
) -> mlua::Result<Value> {
    match val {
        serde_json::Value::Null => Ok(null_val.clone()),
        serde_json::Value::Bool(b) => Ok(Value::Boolean(b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Value::Integer(i))
            } else if let Some(u) = n.as_u64() {
                Ok(Value::Integer(u as i64))
            } else if let Some(f) = n.as_f64() {
                if f.fract() == 0.0 && f >= (i64::MIN as f64) && f <= (i64::MAX as f64) {
                    Ok(Value::Integer(f as i64))
                } else {
                    Ok(Value::Number(f))
                }
            } else {
                Ok(Value::Nil)
            }
        }
        serde_json::Value::String(s) => {
            let ls = lua.create_string(&s)?;
            Ok(Value::String(ls))
        }
        serde_json::Value::Array(arr) => {
            if depth > cfg.decode_max_depth {
                return Err(mlua::Error::RuntimeError(
                    "Cannot parse JSON: nesting too deep".to_string(),
                ));
            }
            let tbl = lua.create_table()?;
            if cfg.decode_array_with_array_mt {
                let _ = tbl.set_metatable(Some(array_mt.clone()));
            }
            for (i, elem) in arr.into_iter().enumerate() {
                let elem_depth = match &elem {
                    serde_json::Value::Array(_) | serde_json::Value::Object(_) => depth + 1,
                    _ => depth,
                };
                let lv = json_val_to_lua(lua, elem, cfg, null_val, array_mt, elem_depth)?;
                tbl.raw_set(i + 1, lv)?;
            }
            Ok(Value::Table(tbl))
        }
        serde_json::Value::Object(map) => {
            if depth > cfg.decode_max_depth {
                return Err(mlua::Error::RuntimeError(
                    "Cannot parse JSON: nesting too deep".to_string(),
                ));
            }
            let tbl = lua.create_table()?;
            for (k, v) in map {
                let val_depth = match &v {
                    serde_json::Value::Array(_) | serde_json::Value::Object(_) => depth + 1,
                    _ => depth,
                };
                let lv = json_val_to_lua(lua, v, cfg, null_val, array_mt, val_depth)?;
                tbl.raw_set(k, lv)?;
            }
            Ok(Value::Table(tbl))
        }
    }
}

fn lua_val_to_json_str(
    val: &Value,
    cfg: &CJsonConfig,
    null_val: &Value,
    depth: usize,
) -> Result<String, String> {
    match val {
        Value::Nil => Ok("null".to_string()),
        Value::Boolean(b) => Ok(if *b {
            "true".to_string()
        } else {
            "false".to_string()
        }),
        Value::Integer(i) => Ok(i.to_string()),
        Value::Number(n) => {
            if n.is_nan() || n.is_infinite() {
                if !cfg.encode_invalid_numbers {
                    return Err("Cannot serialise number: must not be NaN or Inf".to_string());
                }
                return Ok("null".to_string());
            }
            if n.fract() == 0.0 && *n >= (i64::MIN as f64) && *n <= (i64::MAX as f64) {
                Ok((*n as i64).to_string())
            } else {
                Ok(n.to_string())
            }
        }
        Value::String(s) => {
            let s_bytes = s.as_bytes();
            let s_str = String::from_utf8_lossy(&s_bytes);
            Ok(serde_json::to_string(&s_str).unwrap())
        }
        Value::Table(t) => {
            if val == null_val {
                return Ok("null".to_string());
            }
            if depth > cfg.encode_max_depth {
                return Err("Cannot serialise table: nesting too deep".to_string());
            }
            let is_array = if let Some(mt) = t.metatable() {
                mt.get::<bool>("__is_cjson_array").unwrap_or(false)
            } else {
                false
            };

            let mut pairs = Vec::new();
            for pair in t.clone().pairs::<Value, Value>() {
                let (k, v) = pair.map_err(|e| e.to_string())?;
                pairs.push((k, v));
            }

            if is_array {
                let mut items = Vec::new();
                for i in 1..=t.raw_len() {
                    let elem: Value = t.raw_get(i).unwrap_or(Value::Nil);
                    let elem_depth = match &elem {
                        Value::Table(_) => depth + 1,
                        _ => depth,
                    };
                    items.push(lua_val_to_json_str(&elem, cfg, null_val, elem_depth)?);
                }
                return Ok(format!("[{}]", items.join(",")));
            }

            for (k, _) in &pairs {
                match k {
                    Value::Integer(_) => {}
                    Value::Number(n) if n.fract() == 0.0 => {}
                    Value::String(_) => {}
                    _ => {
                        return Err("Cannot serialise table: invalid key type".to_string());
                    }
                }
            }

            let len = t.raw_len();
            let all_int = pairs.iter().all(|(k, _)| match k {
                Value::Integer(_) => true,
                Value::Number(n) if n.fract() == 0.0 => true,
                _ => false,
            });

            if len > 0 && all_int && pairs.len() == len {
                let mut items = Vec::new();
                for i in 1..=len {
                    let elem: Value = t.raw_get(i).unwrap_or(Value::Nil);
                    let elem_depth = match &elem {
                        Value::Table(_) => depth + 1,
                        _ => depth,
                    };
                    items.push(lua_val_to_json_str(&elem, cfg, null_val, elem_depth)?);
                }
                Ok(format!("[{}]", items.join(",")))
            } else if pairs.is_empty() {
                Ok("{}".to_string())
            } else {
                let mut entries = Vec::new();
                for (k, v) in pairs {
                    let key_str = match k {
                        Value::String(s) => s.to_str().map(|s| s.to_string()).unwrap_or_default(),
                        Value::Integer(i) => i.to_string(),
                        Value::Number(n) => (n as i64).to_string(),
                        _ => return Err("Cannot serialise table: invalid key type".to_string()),
                    };
                    let key_json = serde_json::to_string(&key_str).unwrap();
                    let val_depth = match &v {
                        Value::Table(_) => depth + 1,
                        _ => depth,
                    };
                    let val_json = lua_val_to_json_str(&v, cfg, null_val, val_depth)?;
                    entries.push(format!("{}:{}", key_json, val_json));
                }
                Ok(format!("{{{}}}", entries.join(",")))
            }
        }
        _ => Ok("null".to_string()),
    }
}

fn register_cmsgpack_module(lua: &Lua, real_g: &mlua::Table) -> mlua::Result<()> {
    let cmsgpack = lua.create_table()?;

    // pack
    cmsgpack.set(
        "pack",
        lua.create_function(|lua, margs: MultiValue| {
            let mut out = Vec::new();
            for v in margs {
                pack_lua_val(&v, &mut out, 1)?;
            }
            let s = lua.create_string(&out)?;
            Ok(Value::String(s))
        })?,
    )?;

    // unpack
    cmsgpack.set(
        "unpack",
        lua.create_function(|lua, data: mlua::LuaString| {
            let bytes = data.as_bytes();
            let mut off = 0;
            unpack_msgpack_val(lua, &bytes, &mut off)
        })?,
    )?;

    // unpack_one
    cmsgpack.set(
        "unpack_one",
        lua.create_function(|lua, (data, offset): (mlua::LuaString, usize)| {
            let bytes = data.as_bytes();
            let mut off = offset;
            let val = unpack_msgpack_val(lua, &bytes, &mut off)?;
            let next_off = if off >= bytes.len() { -1 } else { off as i64 };
            Ok((next_off, val))
        })?,
    )?;

    // unpack_limit
    cmsgpack.set(
        "unpack_limit",
        lua.create_function(
            |lua, (data, limit, offset): (mlua::LuaString, usize, usize)| {
                let bytes = data.as_bytes();
                let mut off = offset;
                let mut results = Vec::new();
                for _ in 0..limit {
                    if off >= bytes.len() {
                        break;
                    }
                    let val = unpack_msgpack_val(lua, &bytes, &mut off)?;
                    results.push(val);
                }
                let next_off = if off >= bytes.len() { -1 } else { off as i64 };
                let mut ret = Vec::with_capacity(results.len() + 1);
                ret.push(Value::Integer(next_off));
                ret.extend(results);
                Ok(MultiValue::from_vec(ret))
            },
        )?,
    )?;

    let proxy = make_table_readonly_proxy(lua, cmsgpack)?;
    real_g.set("cmsgpack", proxy)?;
    Ok(())
}

fn pack_lua_val(val: &Value, out: &mut Vec<u8>, depth: usize) -> mlua::Result<()> {
    match val {
        Value::Nil => out.push(0xc0),
        Value::Boolean(false) => out.push(0xc2),
        Value::Boolean(true) => out.push(0xc3),
        Value::Integer(i) => {
            pack_integer(*i, out);
        }
        Value::Number(n) => {
            if n.fract() == 0.0 && *n >= (i64::MIN as f64) && *n <= (u64::MAX as f64) {
                if *n >= 0.0 && *n > (i64::MAX as f64) {
                    out.push(0xcf);
                    out.extend_from_slice(&(*n as u64).to_be_bytes());
                } else {
                    pack_integer(*n as i64, out);
                }
            } else {
                out.push(0xcb);
                out.extend_from_slice(&n.to_be_bytes());
            }
        }
        Value::String(s) => {
            let bytes = s.as_bytes();
            let len = bytes.len();
            if len < 32 {
                out.push(0xa0 | (len as u8));
            } else if len <= 255 {
                out.push(0xd9);
                out.push(len as u8);
            } else if len <= 65535 {
                out.push(0xda);
                out.extend_from_slice(&(len as u16).to_be_bytes());
            } else {
                out.push(0xdb);
                out.extend_from_slice(&(len as u32).to_be_bytes());
            }
            out.extend_from_slice(&bytes);
        }
        Value::Table(t) => {
            if depth > 16 {
                out.push(0xc0);
                return Ok(());
            }
            let len = t.raw_len();
            let mut pairs = Vec::new();
            for p in t.clone().pairs::<Value, Value>() {
                pairs.push(p?);
            }
            if len > 0
                && pairs.len() == len
                && (1..=len).all(|i| t.raw_get::<Value>(i).is_ok_and(|v| v != Value::Nil))
            {
                if len <= 15 {
                    out.push(0x90 | (len as u8));
                } else if len <= 65535 {
                    out.push(0xdc);
                    out.extend_from_slice(&(len as u16).to_be_bytes());
                } else {
                    out.push(0xdd);
                    out.extend_from_slice(&(len as u32).to_be_bytes());
                }
                for i in 1..=len {
                    let elem: Value = t.raw_get(i).unwrap_or(Value::Nil);
                    let elem_depth = match &elem {
                        Value::Table(_) => depth + 1,
                        _ => depth,
                    };
                    pack_lua_val(&elem, out, elem_depth)?;
                }
            } else {
                let mlen = pairs.len();
                if mlen <= 15 {
                    out.push(0x80 | (mlen as u8));
                } else if mlen <= 65535 {
                    out.push(0xde);
                    out.extend_from_slice(&(mlen as u16).to_be_bytes());
                } else {
                    out.push(0xdf);
                    out.extend_from_slice(&(mlen as u32).to_be_bytes());
                }
                pairs.sort_by(|(k1, _), (k2, _)| {
                    let b1 = match k1 {
                        Value::String(s) => s.as_bytes(),
                        _ => return std::cmp::Ordering::Equal,
                    };
                    let b2 = match k2 {
                        Value::String(s) => s.as_bytes(),
                        _ => return std::cmp::Ordering::Equal,
                    };
                    b2.as_ref().cmp(b1.as_ref())
                });

                for (k, v) in pairs {
                    pack_lua_val(&k, out, depth)?;
                    let v_depth = match &v {
                        Value::Table(_) => depth + 1,
                        _ => depth,
                    };
                    pack_lua_val(&v, out, v_depth)?;
                }
            }
        }
        _ => out.push(0xc0),
    }
    Ok(())
}

fn pack_integer(i: i64, out: &mut Vec<u8>) {
    if (0..=127).contains(&i) {
        out.push(i as u8);
    } else if (-32..0).contains(&i) {
        out.push(i as i8 as u8);
    } else if (0..=255).contains(&i) {
        out.push(0xcc);
        out.push(i as u8);
    } else if (-128..0).contains(&i) {
        out.push(0xd0);
        out.push(i as i8 as u8);
    } else if (0..=65535).contains(&i) {
        out.push(0xcd);
        out.extend_from_slice(&(i as u16).to_be_bytes());
    } else if (-32768..0).contains(&i) {
        out.push(0xd1);
        out.extend_from_slice(&(i as i16).to_be_bytes());
    } else if i >= 0 && i <= u32::MAX as i64 {
        out.push(0xce);
        out.extend_from_slice(&(i as u32).to_be_bytes());
    } else if i >= i32::MIN as i64 && i < 0 {
        out.push(0xd2);
        out.extend_from_slice(&(i as i32).to_be_bytes());
    } else if i < 0 {
        out.push(0xd3);
        out.extend_from_slice(&i.to_be_bytes());
    } else {
        out.push(0xcf);
        out.extend_from_slice(&(i as u64).to_be_bytes());
    }
}

fn read_bytes<'a>(buf: &'a [u8], offset: &mut usize, len: usize) -> mlua::Result<&'a [u8]> {
    if *offset + len > buf.len() {
        return Err(mlua::Error::RuntimeError(
            "unexpected end of msgpack data".to_string(),
        ));
    }
    let slice = &buf[*offset..*offset + len];
    *offset += len;
    Ok(slice)
}

fn read_u8(buf: &[u8], offset: &mut usize) -> mlua::Result<u8> {
    Ok(read_bytes(buf, offset, 1)?[0])
}

fn read_u16(buf: &[u8], offset: &mut usize) -> mlua::Result<u16> {
    let b = read_bytes(buf, offset, 2)?;
    Ok(u16::from_be_bytes([b[0], b[1]]))
}

fn read_u32(buf: &[u8], offset: &mut usize) -> mlua::Result<u32> {
    let b = read_bytes(buf, offset, 4)?;
    Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
}

fn read_u64(buf: &[u8], offset: &mut usize) -> mlua::Result<u64> {
    let b = read_bytes(buf, offset, 8)?;
    Ok(u64::from_be_bytes([
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
    ]))
}

fn unpack_msgpack_raw(
    lua: &Lua,
    buf: &[u8],
    offset: &mut usize,
    len: usize,
) -> mlua::Result<Value> {
    let slice = read_bytes(buf, offset, len)?;
    let s = lua.create_string(slice)?;
    Ok(Value::String(s))
}

fn unpack_msgpack_array(
    lua: &Lua,
    buf: &[u8],
    offset: &mut usize,
    len: usize,
) -> mlua::Result<Value> {
    let tbl = lua.create_table()?;
    for i in 1..=len {
        let v = unpack_msgpack_val(lua, buf, offset)?;
        tbl.raw_set(i, v)?;
    }
    Ok(Value::Table(tbl))
}

fn unpack_msgpack_map(
    lua: &Lua,
    buf: &[u8],
    offset: &mut usize,
    len: usize,
) -> mlua::Result<Value> {
    let tbl = lua.create_table()?;
    for _ in 0..len {
        let k = unpack_msgpack_val(lua, buf, offset)?;
        let v = unpack_msgpack_val(lua, buf, offset)?;
        if k != Value::Nil {
            tbl.raw_set(k, v)?;
        }
    }
    Ok(Value::Table(tbl))
}

fn unpack_msgpack_val(lua: &Lua, buf: &[u8], offset: &mut usize) -> mlua::Result<Value> {
    if *offset >= buf.len() {
        return Err(mlua::Error::RuntimeError(
            "unexpected end of msgpack data".to_string(),
        ));
    }
    let b = buf[*offset];
    *offset += 1;
    match b {
        0x00..=0x7f => Ok(Value::Integer(b as i64)),
        0xe0..=0xff => Ok(Value::Integer((b as i8) as i64)),
        0xc0 => Ok(Value::Nil),
        0xc2 => Ok(Value::Boolean(false)),
        0xc3 => Ok(Value::Boolean(true)),
        0x80..=0x8f => {
            let len = (b & 0x0f) as usize;
            unpack_msgpack_map(lua, buf, offset, len)
        }
        0x90..=0x9f => {
            let len = (b & 0x0f) as usize;
            unpack_msgpack_array(lua, buf, offset, len)
        }
        0xa0..=0xbf => {
            let len = (b & 0x1f) as usize;
            unpack_msgpack_raw(lua, buf, offset, len)
        }
        0xcc => {
            let val = read_u8(buf, offset)?;
            Ok(Value::Integer(val as i64))
        }
        0xcd => {
            let val = read_u16(buf, offset)?;
            Ok(Value::Integer(val as i64))
        }
        0xce => {
            let val = read_u32(buf, offset)?;
            Ok(Value::Integer(val as i64))
        }
        0xcf => {
            let val = read_u64(buf, offset)?;
            Ok(Value::Integer(val as i64))
        }
        0xd0 => {
            let val = read_u8(buf, offset)? as i8;
            Ok(Value::Integer(val as i64))
        }
        0xd1 => {
            let val = read_u16(buf, offset)? as i16;
            Ok(Value::Integer(val as i64))
        }
        0xd2 => {
            let val = read_u32(buf, offset)? as i32;
            Ok(Value::Integer(val as i64))
        }
        0xd3 => {
            let val = read_u64(buf, offset)? as i64;
            Ok(Value::Integer(val))
        }
        0xca => {
            let val = f32::from_be_bytes(read_bytes(buf, offset, 4)?.try_into().unwrap());
            Ok(Value::Number(val as f64))
        }
        0xcb => {
            let val = f64::from_be_bytes(read_bytes(buf, offset, 8)?.try_into().unwrap());
            Ok(Value::Number(val))
        }
        0xd9 => {
            let len = read_u8(buf, offset)? as usize;
            unpack_msgpack_raw(lua, buf, offset, len)
        }
        0xda => {
            let len = read_u16(buf, offset)? as usize;
            unpack_msgpack_raw(lua, buf, offset, len)
        }
        0xdb => {
            let len = read_u32(buf, offset)? as usize;
            unpack_msgpack_raw(lua, buf, offset, len)
        }
        0xdc => {
            let len = read_u16(buf, offset)? as usize;
            unpack_msgpack_array(lua, buf, offset, len)
        }
        0xdd => {
            let len = read_u32(buf, offset)? as usize;
            unpack_msgpack_array(lua, buf, offset, len)
        }
        0xde => {
            let len = read_u16(buf, offset)? as usize;
            unpack_msgpack_map(lua, buf, offset, len)
        }
        0xdf => {
            let len = read_u32(buf, offset)? as usize;
            unpack_msgpack_map(lua, buf, offset, len)
        }
        _ => Ok(Value::Nil),
    }
}

fn register_redis_module(
    lua: &Lua,
    real_g: &mlua::Table,
    ctx: &Rc<ScriptCtx>,
) -> mlua::Result<mlua::Table> {
    let redis = lua.create_table()?;

    let srv_set = ctx.resp_ver.clone();
    redis.set(
        "setresp",
        lua.create_function(move |_lua, ver: u8| {
            *srv_set.borrow_mut() = ver;
            Ok(())
        })?,
    )?;

    let ctx_call = ctx.clone();
    let srv_call = ctx.resp_ver.clone();
    let call_fn = lua.create_function(move |lua, margs: MultiValue| {
        note_script_call();
        let (db_call, aof_call, read_only) = ctx_call.current()?;
        let port = db_call.borrow().port;
        let mut cmd_args = Vec::with_capacity(margs.len());
        for v in margs {
            match v {
                Value::String(s) => cmd_args.push(Bytes::copy_from_slice(&s.as_bytes())),
                Value::Integer(i) => cmd_args.push(Bytes::from(i.to_string())),
                Value::Number(n) => cmd_args.push(Bytes::from(n.to_string())),
                _ => {
                    return Err(mlua::Error::RuntimeError(
                        "ERR Lua redis lib command arguments must be strings or integers"
                            .to_string(),
                    ));
                }
            }
        }
        if cmd_args.is_empty() {
            return Err(mlua::Error::RuntimeError(
                "ERR Please specify at least one argument for redis.call()".to_string(),
            ));
        }
        // As the script passed them, for MONITOR (cloned only while one is
        // connected).
        let monitor_raw = crate::connection::has_monitor_clients()
            .then(|| crate::resp::RawArgv::Args(cmd_args.clone()));
        let cmd = match crate::resp::build_command(cmd_args) {
            Ok(Some(c)) => c,
            Ok(None) => {
                return Err(mlua::Error::RuntimeError(
                    "ERR Please specify at least one argument for redis.call()".to_string(),
                ));
            }
            Err(e) => {
                if e.contains("wrong number of arguments") {
                    return Err(mlua::Error::RuntimeError(
                        "ERR Wrong number of args calling Redis command from script".to_string(),
                    ));
                }
                return Err(mlua::Error::RuntimeError(format!("ERR {}", e)));
            }
        };
        if let Command::Unknown(_) = &cmd {
            return Err(mlua::Error::RuntimeError(
                "Unknown Redis command called from script".to_string(),
            ));
        }
        if let Some(err) = script_debug_denied(port, &cmd) {
            return Err(mlua::Error::RuntimeError(err));
        }
        if let Some(err) = script_acl_denied(port, &cmd) {
            crate::connection::record_rejected_stat(crate::connection::stat_cmd_name(&cmd));
            crate::connection::record_error_stat("NOPERM", None);
            SCRIPT_RECORDED_ERROR.set(true);
            return Err(mlua::Error::RuntimeError(err));
        }
        if script_redirects(&cmd) {
            return Err(mlua::Error::RuntimeError(
                crate::connection::SCRIPT_NON_LOCAL_KEY_ERR.to_string(),
            ));
        }
        if script_crosses_slot(&cmd) {
            crate::connection::record_rejected_stat(crate::connection::stat_cmd_name(&cmd));
            crate::connection::record_error_stat("ERR", None);
            SCRIPT_RECORDED_ERROR.set(true);
            return Err(mlua::Error::RuntimeError(SCRIPT_CROSS_SLOT_ERR.to_string()));
        }
        if crate::connection::script_touches_non_local_key(&cmd)
            && !cmd_covered_by_cross_shard_locks(&cmd)
        {
            crate::connection::record_rejected_stat(crate::connection::stat_cmd_name(&cmd));
            crate::connection::record_error_stat("ERR", None);
            SCRIPT_RECORDED_ERROR.set(true);
            return Err(mlua::Error::RuntimeError(
                crate::connection::SCRIPT_NON_LOCAL_KEY_ERR.to_string(),
            ));
        }
        if crate::connection::script_stale_refuses(port, &cmd) {
            crate::connection::record_rejected_stat(crate::connection::stat_cmd_name(&cmd));
            crate::connection::record_error_stat("ERR", None);
            SCRIPT_RECORDED_ERROR.set(true);
            return Err(mlua::Error::RuntimeError(
                crate::connection::SCRIPT_STALE_ERR.to_string(),
            ));
        }
        if script_denies(&cmd) {
            return Err(mlua::Error::RuntimeError(
                "ERR This Redis command is not allowed from script".to_string(),
            ));
        }
        if crate::connection::MIN_REPLICAS_TO_WRITE.load(atomic::Ordering::Relaxed) > 0
            && cmd.is_write_command()
            && crate::connection::not_enough_good_replicas(port)
        {
            return Err(mlua::Error::RuntimeError(
                "NOREPLICAS Not enough good replicas to write.".to_string(),
            ));
        }
        let cmd_name = crate::connection::stat_cmd_name(&cmd);
        if read_only
            && (cmd.is_write_command()
                || matches!(
                    cmd,
                    Command::Publish { .. } | Command::Spublish { .. } | Command::Pfcount { .. }
                ))
        {
            crate::connection::record_rejected_stat(cmd_name);
            crate::connection::record_error_stat("ERR", None);
            SCRIPT_RECORDED_ERROR.set(true);
            return Err(mlua::Error::RuntimeError(
                "ERR Write commands are not allowed from read-only scripts.".to_string(),
            ));
        }
        let max_mem = crate::tiering::get_max_memory(port);
        if max_mem > 0
            && crate::connection::get_max_memory_policy() == "noeviction"
            && cmd.is_write_command()
            && !cmd.allows_oom()
            && !ctx_call.allow_oom.get()
        {
            // Server-wide, by the allocator's count: other shards' published
            // usage plus ours.
            let stats = crate::tiering::get_tier_stats(port);
            let total = crate::router::local_real_used(&stats, &db_call.borrow())
                + stats.real_used_total(Some(crate::connection::current_shard_id()));
            if total > max_mem as i64 {
                crate::connection::record_rejected_stat(cmd_name);
                crate::connection::record_error_stat("OOM", None);
                SCRIPT_RECORDED_ERROR.set(true);
                return Err(mlua::Error::RuntimeError(
                    "OOM command not allowed when used memory > 'maxmemory'.".to_string(),
                ));
            }
        }

        crate::connection::record_cmd_stat(cmd_name);
        if cmd.is_write_command() {
            note_script_write();
        }
        if cmd.is_write_command() && !crate::connection::dirty_counted_on_change(&cmd) {
            crate::snapshot::note_write();
        }
        crate::connection::inc_active_client_tot_cmds(port);
        if let Some(raw) = monitor_raw {
            let monitor_argv = crate::connection::monitor_argv(Some(&raw), &cmd);
            crate::connection::broadcast_monitor(port, "lua", &monitor_argv);
        }
        let mut out = Vec::new();
        let aof_ref = aof_call.as_deref();
        // The reply is converted to Lua from RESP2, whatever the client
        // speaks (see `resp_bytes_to_lua`).
        let prev_resp3 = crate::connection::CURRENT_CLIENT_RESP3.replace(*srv_call.borrow() == 3);
        script_execute(&cmd, &db_call, &mut out, aof_ref);
        crate::connection::CURRENT_CLIENT_RESP3.set(prev_resp3);

        if out.starts_with(b"-") {
            crate::connection::record_failed_stat(cmd_name);
            let err_line = String::from_utf8_lossy(&out[1..out.len().saturating_sub(2)]);
            let end_idx = err_line.find([' ', '\r', '\n']).unwrap_or(err_line.len());
            let prefix = &err_line[..end_idx];
            crate::connection::record_error_stat(prefix, None);
            SCRIPT_RECORDED_ERROR.set(true);
            if err_line.contains("wrong number of arguments") {
                return Err(mlua::Error::RuntimeError(
                    "ERR Wrong number of args calling Redis command from script".to_string(),
                ));
            }
            return Err(mlua::Error::RuntimeError(err_line.to_string()));
        }

        if *srv_call.borrow() == 3 {
            return resp3_bytes_to_lua(lua, &out);
        }
        resp_bytes_to_lua(lua, &out, false)
    })?;
    redis.set("call", call_fn)?;

    let ctx_pcall = ctx.clone();
    let srv_pcall = ctx.resp_ver.clone();
    let pcall_fn = lua.create_function(move |lua, margs: MultiValue| {
        note_script_call();
        let (db_pcall, aof_pcall, read_only) = ctx_pcall.current()?;
        let port = db_pcall.borrow().port;
        let mut cmd_args = Vec::with_capacity(margs.len());
        for v in margs {
            match v {
                Value::String(s) => cmd_args.push(Bytes::copy_from_slice(&s.as_bytes())),
                Value::Integer(i) => cmd_args.push(Bytes::from(i.to_string())),
                Value::Number(n) => cmd_args.push(Bytes::from(n.to_string())),
                _ => {
                    let tbl = lua.create_table()?;
                    tbl.set(
                        "err",
                        "ERR Lua redis lib command arguments must be strings or integers",
                    )?;
                    return Ok(Value::Table(tbl));
                }
            }
        }
        if cmd_args.is_empty() {
            let tbl = lua.create_table()?;
            tbl.set(
                "err",
                "ERR Please specify at least one argument for redis.pcall()",
            )?;
            return Ok(Value::Table(tbl));
        }
        // As the script passed them, for MONITOR (cloned only while one is
        // connected).
        let monitor_raw = crate::connection::has_monitor_clients()
            .then(|| crate::resp::RawArgv::Args(cmd_args.clone()));
        let cmd = match crate::resp::build_command(cmd_args) {
            Ok(Some(c)) => c,
            Ok(None) => {
                let tbl = lua.create_table()?;
                tbl.set(
                    "err",
                    "ERR Please specify at least one argument for redis.pcall()",
                )?;
                return Ok(Value::Table(tbl));
            }
            Err(e) => {
                let tbl = lua.create_table()?;
                if e.contains("wrong number of arguments") {
                    tbl.set(
                        "err",
                        "ERR Wrong number of args calling Redis command from script",
                    )?;
                } else {
                    tbl.set("err", format!("ERR {}", e))?;
                }
                return Ok(Value::Table(tbl));
            }
        };
        if let Command::Unknown(_) = &cmd {
            let tbl = lua.create_table()?;
            tbl.set("err", "ERR Unknown Redis command called from script")?;
            return Ok(Value::Table(tbl));
        }
        if let Some(err) = script_debug_denied(port, &cmd) {
            let tbl = lua.create_table()?;
            tbl.set("err", err)?;
            return Ok(Value::Table(tbl));
        }
        if let Some(err) = script_acl_denied(port, &cmd) {
            crate::connection::record_rejected_stat(crate::connection::stat_cmd_name(&cmd));
            crate::connection::record_error_stat("NOPERM", None);
            SCRIPT_RECORDED_ERROR.set(true);
            let tbl = lua.create_table()?;
            tbl.set("err", err)?;
            return Ok(Value::Table(tbl));
        }
        if script_redirects(&cmd) {
            let tbl = lua.create_table()?;
            tbl.set("err", crate::connection::SCRIPT_NON_LOCAL_KEY_ERR)?;
            return Ok(Value::Table(tbl));
        }
        if script_crosses_slot(&cmd) {
            crate::connection::record_rejected_stat(crate::connection::stat_cmd_name(&cmd));
            crate::connection::record_error_stat("ERR", None);
            SCRIPT_RECORDED_ERROR.set(true);
            let tbl = lua.create_table()?;
            tbl.set("err", SCRIPT_CROSS_SLOT_ERR)?;
            return Ok(Value::Table(tbl));
        }
        if crate::connection::script_touches_non_local_key(&cmd)
            && !cmd_covered_by_cross_shard_locks(&cmd)
        {
            crate::connection::record_rejected_stat(crate::connection::stat_cmd_name(&cmd));
            crate::connection::record_error_stat("ERR", None);
            SCRIPT_RECORDED_ERROR.set(true);
            let tbl = lua.create_table()?;
            tbl.set("err", crate::connection::SCRIPT_NON_LOCAL_KEY_ERR)?;
            return Ok(Value::Table(tbl));
        }
        if crate::connection::script_stale_refuses(port, &cmd) {
            crate::connection::record_rejected_stat(crate::connection::stat_cmd_name(&cmd));
            crate::connection::record_error_stat("ERR", None);
            SCRIPT_RECORDED_ERROR.set(true);
            let tbl = lua.create_table()?;
            tbl.set("err", crate::connection::SCRIPT_STALE_ERR)?;
            return Ok(Value::Table(tbl));
        }
        if script_denies(&cmd) {
            let tbl = lua.create_table()?;
            tbl.set("err", "ERR This Redis command is not allowed from script")?;
            return Ok(Value::Table(tbl));
        }
        if crate::connection::MIN_REPLICAS_TO_WRITE.load(atomic::Ordering::Relaxed) > 0
            && cmd.is_write_command()
            && crate::connection::not_enough_good_replicas(port)
        {
            let tbl = lua.create_table()?;
            tbl.set("err", "NOREPLICAS Not enough good replicas to write.")?;
            return Ok(Value::Table(tbl));
        }
        let cmd_name = crate::connection::stat_cmd_name(&cmd);
        if read_only
            && (cmd.is_write_command()
                || matches!(
                    cmd,
                    Command::Publish { .. } | Command::Spublish { .. } | Command::Pfcount { .. }
                ))
        {
            crate::connection::record_rejected_stat(cmd_name);
            crate::connection::record_error_stat("ERR", None);
            SCRIPT_RECORDED_ERROR.set(true);
            let tbl = lua.create_table()?;
            tbl.set(
                "err",
                "ERR Write commands are not allowed from read-only scripts.",
            )?;
            return Ok(Value::Table(tbl));
        }
        let max_mem = crate::tiering::get_max_memory(port);
        if max_mem > 0
            && crate::connection::get_max_memory_policy() == "noeviction"
            && cmd.is_write_command()
            && !cmd.allows_oom()
            && !ctx_pcall.allow_oom.get()
        {
            // Server-wide, by the allocator's count: other shards' published
            // usage plus ours.
            let stats = crate::tiering::get_tier_stats(port);
            let total = crate::router::local_real_used(&stats, &db_pcall.borrow())
                + stats.real_used_total(Some(crate::connection::current_shard_id()));
            if total > max_mem as i64 {
                crate::connection::record_rejected_stat(cmd_name);
                crate::connection::record_error_stat("OOM", None);
                SCRIPT_RECORDED_ERROR.set(true);
                let tbl = lua.create_table()?;
                tbl.set(
                    "err",
                    "OOM command not allowed when used memory > 'maxmemory'.",
                )?;
                return Ok(Value::Table(tbl));
            }
        }

        crate::connection::record_cmd_stat(cmd_name);
        if cmd.is_write_command() {
            note_script_write();
        }
        if cmd.is_write_command() && !crate::connection::dirty_counted_on_change(&cmd) {
            crate::snapshot::note_write();
        }
        crate::connection::inc_active_client_tot_cmds(port);
        if let Some(raw) = monitor_raw {
            let monitor_argv = crate::connection::monitor_argv(Some(&raw), &cmd);
            crate::connection::broadcast_monitor(port, "lua", &monitor_argv);
        }
        let mut out = Vec::new();
        let aof_ref = aof_pcall.as_deref();
        // The reply is converted to Lua from RESP2, whatever the client
        // speaks (see `resp_bytes_to_lua`).
        let prev_resp3 = crate::connection::CURRENT_CLIENT_RESP3.replace(*srv_pcall.borrow() == 3);
        script_execute(&cmd, &db_pcall, &mut out, aof_ref);
        crate::connection::CURRENT_CLIENT_RESP3.set(prev_resp3);

        if out.starts_with(b"-") {
            crate::connection::record_failed_stat(cmd_name);
            let mut err_str =
                String::from_utf8_lossy(&out[1..out.len().saturating_sub(2)]).to_string();
            let end_idx = err_str.find([' ', '\r', '\n']).unwrap_or(err_str.len());
            let prefix = &err_str[..end_idx];
            crate::connection::record_error_stat(prefix, None);
            SCRIPT_RECORDED_ERROR.set(true);
            if err_str.contains("wrong number of arguments") {
                err_str = "ERR Wrong number of args calling Redis command from script".to_string();
            }
            let tbl = lua.create_table()?;
            tbl.set("err", err_str)?;
            Ok(Value::Table(tbl))
        } else {
            if *srv_pcall.borrow() == 3 {
                return resp3_bytes_to_lua(lua, &out);
            }
            resp_bytes_to_lua(lua, &out, false)
        }
    })?;
    redis.set("pcall", pcall_fn)?;

    let status_reply = lua.create_function(|lua, msg: String| {
        let tbl = lua.create_table()?;
        tbl.set("ok", msg)?;
        Ok(Value::Table(tbl))
    })?;
    redis.set("status_reply", status_reply)?;

    let error_reply = lua.create_function(|lua, msg: String| {
        let clean = msg.replace("\r\n", "  ").replace(['\r', '\n'], " ");
        let final_msg = if clean.is_empty() {
            "ERR".to_string()
        } else {
            clean
        };
        let tbl = lua.create_table()?;
        tbl.set("err", final_msg.clone())?;
        let mt = lua.create_table()?;
        let err_clone = final_msg;
        let tostring_fn = lua.create_function(move |_lua, ()| Ok(err_clone.clone()))?;
        mt.set("__tostring", tostring_fn)?;
        let _ = tbl.set_metatable(Some(mt));
        Ok(Value::Table(tbl))
    })?;
    redis.set("error_reply", error_reply)?;

    let sha1hex_fn = lua.create_function(|_lua, margs: MultiValue| {
        if margs.is_empty() {
            return Err(mlua::Error::RuntimeError(
                "ERR wrong number of arguments for redis.sha1hex()".to_string(),
            ));
        }
        match margs.into_iter().next() {
            Some(Value::String(s)) => Ok(sha1_hex(&s.as_bytes())),
            _ => Err(mlua::Error::RuntimeError(
                "ERR wrong number of arguments for redis.sha1hex()".to_string(),
            )),
        }
    })?;
    redis.set("sha1hex", sha1hex_fn)?;

    let log_fn = lua.create_function(|_lua, (_level, _msg): (i32, String)| Ok(()))?;
    redis.set("log", log_fn)?;
    redis.set("LOG_DEBUG", 0)?;
    redis.set("LOG_VERBOSE", 1)?;
    redis.set("LOG_NOTICE", 2)?;
    redis.set("LOG_WARNING", 3)?;
    // Effects replication is always on (Redis 7): kept for old scripts.
    redis.set("replicate_commands", lua.create_function(|_, ()| Ok(true))?)?;
    redis.set(
        "set_repl",
        lua.create_function(|_, flags: i64| {
            if !(0..=3).contains(&flags) {
                return Err(mlua::Error::RuntimeError(
                    "ERR Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE."
                        .to_string(),
                ));
            }
            crate::connection::SCRIPT_REPL_TARGETS.set(flags as u8);
            Ok(())
        })?,
    )?;
    redis.set("REPL_NONE", 0)?;
    redis.set("REPL_AOF", 1)?;
    redis.set("REPL_SLAVE", 2)?;
    redis.set("REPL_REPLICA", 2)?;
    redis.set("REPL_ALL", 3)?;
    // The script debugger (SCRIPT DEBUG) is not supported: no-ops.
    redis.set("breakpoint", lua.create_function(|_, ()| Ok(false))?)?;
    redis.set("debug", lua.create_function(|_, _: MultiValue| Ok(()))?)?;
    redis.set("REDIS_VERSION", "7.2.0")?;
    redis.set("REDIS_VERSION_NUM", 0x00070200i64)?;

    let ctx_acl = ctx.clone();
    let acl_check_fn = lua.create_function(move |_lua, margs: MultiValue| {
        let port = ctx_acl.current()?.0.borrow().port;
        let mut cmd_args = Vec::with_capacity(margs.len());
        for v in margs {
            match v {
                Value::String(s) => cmd_args.push(Bytes::copy_from_slice(&s.as_bytes())),
                Value::Integer(i) => cmd_args.push(Bytes::from(i.to_string())),
                Value::Number(n) => cmd_args.push(Bytes::from(n.to_string())),
                _ => {
                    return Err(mlua::Error::RuntimeError(
                        "ERR Lua redis lib command arguments must be strings or integers"
                            .to_string(),
                    ));
                }
            }
        }
        if cmd_args.is_empty() {
            return Err(mlua::Error::RuntimeError(
                "ERR Invalid command passed to redis.acl_check_cmd()".to_string(),
            ));
        }
        let cmd = match crate::resp::build_command(cmd_args) {
            Ok(Some(c)) => c,
            Err(e) if e.contains("wrong number of arguments") => {
                return Err(mlua::Error::RuntimeError(
                    "ERR Wrong number of args calling Redis command from script".to_string(),
                ));
            }
            _ => {
                return Err(mlua::Error::RuntimeError(
                    "ERR Invalid command passed to redis.acl_check_cmd()".to_string(),
                ));
            }
        };
        if let Command::Unknown(_) = &cmd {
            return Err(mlua::Error::RuntimeError(
                "ERR Invalid command passed to redis.acl_check_cmd()".to_string(),
            ));
        }

        if script_acl_denied(port, &cmd).is_none() {
            Ok(Value::Integer(1))
        } else {
            Ok(Value::Nil)
        }
    })?;
    redis.set("acl_check_cmd", acl_check_fn)?;

    let proxy = make_table_readonly_proxy(lua, redis.clone())?;
    real_g.set("redis", proxy)?;
    Ok(redis)
}

/// `enable-debug-command` for `redis.call('DEBUG', ...)`. A script has no
/// client address to judge `local` by, so only `yes` lets it run DEBUG.
fn script_debug_denied(port: u16, cmd: &Command) -> Option<String> {
    if !matches!(cmd, Command::Debug(_)) || crate::netsec::enable_debug_command(port).allows(None) {
        return None;
    }
    let msg = crate::netsec::DEBUG_COMMAND_NOT_ALLOWED;
    Some(String::from_utf8_lossy(&msg[1..msg.len() - 2]).into_owned())
}

/// ACL check for commands issued by a script (Redis scriptVerifyACL): they
/// run with the calling user's command, key and channel permissions. Returns
/// the NOPERM error if denied.
fn script_acl_denied(port: u16, cmd: &Command) -> Option<String> {
    let auth_user = crate::connection::CURRENT_AUTH_USER.with(|u| u.borrow().clone());
    let user_name = if auth_user.is_empty() {
        "default"
    } else {
        auth_user.as_str()
    };
    let reply =
        crate::connection::acl_denied_in_context(port, user_name, cmd, Some(("lua", "eval")))?;
    let s = String::from_utf8_lossy(&reply);
    Some(
        s.trim_start_matches('-')
            .trim_end_matches("\r\n")
            .to_string(),
    )
}

/// A command's RESP3 reply as the Lua value Redis gives a script that
/// called `redis.setresp(3)`: null is nil, booleans are booleans, and
/// doubles, big numbers, maps, sets and verbatim strings are tables
/// (`{double=}`, `{big_number=}`, `{map=}`, `{set=}`,
/// `{verbatim_string={format=, string=}}`). Attributes are skipped.
fn resp3_bytes_to_lua(lua: &Lua, out: &[u8]) -> mlua::Result<Value> {
    if out.first() == Some(&b'-') {
        let end = out.len().saturating_sub(2);
        return Err(mlua::Error::RuntimeError(
            String::from_utf8_lossy(&out[1..end]).into_owned(),
        ));
    }
    let mut pos = 0;
    parse_resp3_value(lua, out, &mut pos)
}

fn parse_resp3_value(lua: &Lua, buf: &[u8], pos: &mut usize) -> mlua::Result<Value> {
    let bad = || mlua::Error::RuntimeError("ERR bad reply from command".to_string());
    let Some(&tag) = buf.get(*pos) else {
        return Ok(Value::Nil);
    };
    let line_end = buf[*pos..]
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|p| *pos + p)
        .ok_or_else(bad)?;
    let line = &buf[*pos + 1..line_end];
    *pos = line_end + 2;
    let num = |line: &[u8]| -> mlua::Result<i64> {
        std::str::from_utf8(line)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(bad)
    };
    let blob = |len: i64, pos: &mut usize| -> mlua::Result<&[u8]> {
        let len = usize::try_from(len).map_err(|_| bad())?;
        let data = buf.get(*pos..*pos + len).ok_or_else(bad)?;
        *pos += len + 2;
        Ok(data)
    };
    let tagged = |key: &str, v: Value| -> mlua::Result<Value> {
        let t = lua.create_table()?;
        t.raw_set(key, v)?;
        Ok(Value::Table(t))
    };
    match tag {
        b'+' => tagged("ok", Value::String(lua.create_string(line)?)),
        b'-' => tagged("err", Value::String(lua.create_string(line)?)),
        b':' => Ok(Value::Integer(num(line)?)),
        b'_' => Ok(Value::Nil),
        b'#' => Ok(Value::Boolean(line == b"t")),
        b',' => {
            let s = std::str::from_utf8(line).map_err(|_| bad())?;
            let d = match s {
                "inf" => f64::INFINITY,
                "-inf" => f64::NEG_INFINITY,
                _ => s.parse().map_err(|_| bad())?,
            };
            tagged("double", Value::Number(d))
        }
        b'(' => tagged("big_number", Value::String(lua.create_string(line)?)),
        b'$' => {
            let len = num(line)?;
            if len < 0 {
                return Ok(Value::Nil);
            }
            Ok(Value::String(lua.create_string(blob(len, pos)?)?))
        }
        b'=' => {
            let data = blob(num(line)?, pos)?;
            let (fmt, text) = if data.len() >= 4 && data[3] == b':' {
                (&data[..3], &data[4..])
            } else {
                (&b"txt"[..], data)
            };
            let v = lua.create_table()?;
            v.raw_set("format", lua.create_string(fmt)?)?;
            v.raw_set("string", lua.create_string(text)?)?;
            tagged("verbatim_string", Value::Table(v))
        }
        b'*' | b'>' => {
            let n = num(line)?;
            if n < 0 {
                return Ok(Value::Nil);
            }
            let t = lua.create_table_with_capacity(n as usize, 0)?;
            for i in 0..n {
                t.raw_set(i + 1, parse_resp3_value(lua, buf, pos)?)?;
            }
            Ok(Value::Table(t))
        }
        b'%' => {
            let m = lua.create_table()?;
            for _ in 0..num(line)? {
                let k = parse_resp3_value(lua, buf, pos)?;
                let v = parse_resp3_value(lua, buf, pos)?;
                if k != Value::Nil {
                    m.raw_set(k, v)?;
                }
            }
            tagged("map", Value::Table(m))
        }
        b'~' => {
            let set = lua.create_table()?;
            for _ in 0..num(line)? {
                let k = parse_resp3_value(lua, buf, pos)?;
                if k != Value::Nil {
                    set.raw_set(k, true)?;
                }
            }
            tagged("set", Value::Table(set))
        }
        b'|' => {
            for _ in 0..num(line)? * 2 {
                parse_resp3_value(lua, buf, pos)?;
            }
            parse_resp3_value(lua, buf, pos)
        }
        _ => Err(bad()),
    }
}

fn resp_bytes_to_lua(lua: &Lua, out: &[u8], is_hgetall_map: bool) -> mlua::Result<Value> {
    if out.is_empty() {
        return Ok(Value::Nil);
    }
    match out[0] {
        b'+' => {
            let end = out.len().saturating_sub(2);
            let s = String::from_utf8_lossy(&out[1..end]);
            let tbl = lua.create_table()?;
            tbl.set("ok", s.to_string())?;
            Ok(Value::Table(tbl))
        }
        b'-' => {
            let end = out.len().saturating_sub(2);
            let s = String::from_utf8_lossy(&out[1..end]);
            let s = if s.contains("wrong number of arguments") {
                "ERR Wrong number of args calling Redis command from script".to_string()
            } else {
                s.to_string()
            };
            Err(mlua::Error::RuntimeError(s))
        }
        b':' => {
            let end = out.len().saturating_sub(2);
            let n = std::str::from_utf8(&out[1..end])
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            Ok(Value::Integer(n))
        }
        b'$' => {
            if out.starts_with(b"$-1") {
                Ok(Value::Boolean(false))
            } else {
                let first_crlf = out.iter().position(|&b| b == b'\r').unwrap_or(out.len());
                let data_start = first_crlf + 2;
                let data_end = out.len().saturating_sub(2);
                if data_start <= data_end {
                    let s = lua.create_string(&out[data_start..data_end])?;
                    Ok(Value::String(s))
                } else {
                    Ok(Value::String(lua.create_string(b"")?))
                }
            }
        }
        b'*' => {
            let mut cursor = bytes::BytesMut::from(out);
            if is_hgetall_map {
                parse_resp_array_to_map_lua(lua, &mut cursor)
            } else {
                parse_resp_array_to_lua(lua, &mut cursor)
            }
        }
        _ => Ok(Value::Nil),
    }
}

fn parse_resp_array_to_map_lua(lua: &Lua, buf: &mut bytes::BytesMut) -> mlua::Result<Value> {
    use bytes::Buf;
    if buf.is_empty() || buf[0] != b'*' {
        return Ok(Value::Nil);
    }
    let crlf = match buf.windows(2).position(|w| w == b"\r\n") {
        Some(pos) => pos,
        None => return Ok(Value::Nil),
    };
    let count: i64 = std::str::from_utf8(&buf[1..crlf])
        .unwrap_or("-1")
        .parse()
        .unwrap_or(-1);
    buf.advance(crlf + 2);
    if count < 0 {
        return Ok(Value::Boolean(false));
    }
    let map_tbl = lua.create_table()?;
    let mt = lua.create_table()?;
    mt.set("__redis_proto_type", "map")?;
    let _ = map_tbl.set_metatable(Some(mt));

    let pairs_count = count / 2;
    for _ in 0..pairs_count {
        if buf.is_empty() {
            break;
        }
        let k = parse_resp_element(lua, buf)?;
        let v = parse_resp_element(lua, buf)?;
        if k != Value::Nil {
            map_tbl.raw_set(k, v)?;
        }
    }
    Ok(Value::Table(map_tbl))
}

fn parse_resp_element(lua: &Lua, buf: &mut bytes::BytesMut) -> mlua::Result<Value> {
    use bytes::Buf;
    if buf.is_empty() {
        return Ok(Value::Nil);
    }
    match buf[0] {
        b'+' => {
            let c = buf
                .windows(2)
                .position(|w| w == b"\r\n")
                .unwrap_or(buf.len());
            let s = String::from_utf8_lossy(&buf[1..c]).to_string();
            buf.advance(c + 2);
            let st = lua.create_table()?;
            st.set("ok", s)?;
            Ok(Value::Table(st))
        }
        b'-' => {
            let c = buf
                .windows(2)
                .position(|w| w == b"\r\n")
                .unwrap_or(buf.len());
            let s = String::from_utf8_lossy(&buf[1..c]).to_string();
            buf.advance(c + 2);
            let et = lua.create_table()?;
            et.set("err", s)?;
            Ok(Value::Table(et))
        }
        b':' => {
            let c = buf
                .windows(2)
                .position(|w| w == b"\r\n")
                .unwrap_or(buf.len());
            let n: i64 = std::str::from_utf8(&buf[1..c])
                .unwrap_or("0")
                .parse()
                .unwrap_or(0);
            buf.advance(c + 2);
            Ok(Value::Integer(n))
        }
        b'$' => {
            let c = buf
                .windows(2)
                .position(|w| w == b"\r\n")
                .unwrap_or(buf.len());
            let len: i64 = std::str::from_utf8(&buf[1..c])
                .unwrap_or("-1")
                .parse()
                .unwrap_or(-1);
            buf.advance(c + 2);
            if len < 0 {
                Ok(Value::Boolean(false))
            } else {
                let ulen = len as usize;
                let s = lua.create_string(&buf[..ulen])?;
                buf.advance(ulen + 2);
                Ok(Value::String(s))
            }
        }
        b'*' => parse_resp_array_to_lua(lua, buf),
        _ => Ok(Value::Nil),
    }
}

fn parse_resp_array_to_lua(lua: &Lua, buf: &mut bytes::BytesMut) -> mlua::Result<Value> {
    use bytes::Buf;
    if buf.is_empty() || buf[0] != b'*' {
        return Ok(Value::Nil);
    }
    let crlf = match buf.windows(2).position(|w| w == b"\r\n") {
        Some(pos) => pos,
        None => return Ok(Value::Nil),
    };
    let count: i64 = std::str::from_utf8(&buf[1..crlf])
        .unwrap_or("-1")
        .parse()
        .unwrap_or(-1);
    buf.advance(crlf + 2);
    if count < 0 {
        return Ok(Value::Boolean(false));
    }
    let tbl = lua.create_table()?;
    for i in 1..=count {
        if buf.is_empty() {
            break;
        }
        let val = parse_resp_element(lua, buf)?;
        tbl.set(i, val)?;
    }
    Ok(Value::Table(tbl))
}

pub fn lua_val_to_resp(val: &Value, out: &mut Vec<u8>) -> Result<(), String> {
    lua_val_to_resp_with_depth(val, out, 0, 2)
}

fn lua_val_to_resp_with_depth(
    val: &Value,
    out: &mut Vec<u8>,
    depth: usize,
    script_resp_ver: u8,
) -> Result<(), String> {
    if depth > 1000 {
        return Err("reached lua stack limit".to_string());
    }
    match val {
        // Like Redis, nil, doubles, maps and sets take the client's
        // protocol; only booleans follow `redis.setresp`.
        Value::Nil => {
            crate::connection::write_resp_null(out);
            Ok(())
        }
        Value::Boolean(b) => {
            // A RESP3 script's booleans are RESP3 booleans, which a RESP2
            // client gets as :1 / :0; a RESP2 script's false is null.
            if script_resp_ver == 3 {
                let r: &[u8] = match (crate::connection::CURRENT_CLIENT_RESP3.get(), *b) {
                    (true, true) => b"#t\r\n",
                    (true, false) => b"#f\r\n",
                    (false, true) => b":1\r\n",
                    (false, false) => b":0\r\n",
                };
                out.extend_from_slice(r);
            } else if *b {
                out.extend_from_slice(b":1\r\n");
            } else {
                crate::connection::write_resp_null(out);
            }
            Ok(())
        }
        Value::Integer(i) => {
            out.extend_from_slice(format!(":{}\r\n", i).as_bytes());
            Ok(())
        }
        Value::Number(n) => {
            if crate::connection::CURRENT_CLIENT_RESP3.get() && script_resp_ver == 3 {
                out.extend_from_slice(format!(",{}\r\n", n).as_bytes());
            } else {
                crate::connection::write_resp_integer(out, *n as i64);
            }
            Ok(())
        }
        Value::String(s) => {
            let bytes = s.as_bytes();
            out.extend_from_slice(format!("${}\r\n", bytes.len()).as_bytes());
            out.extend_from_slice(&bytes);
            out.extend_from_slice(b"\r\n");
            Ok(())
        }
        Value::Table(t) => {
            if let Ok(ok_str) = t.raw_get::<String>("ok") {
                out.extend_from_slice(format!("+{}\r\n", ok_str).as_bytes());
                return Ok(());
            }
            if let Ok(err_str) = t.raw_get::<String>("err") {
                let sanitized = err_str.replace("\r\n", "  ").replace(['\r', '\n'], " ");
                let final_err = if sanitized.is_empty() || sanitized == "ERR" {
                    "ERR ".to_string()
                } else {
                    sanitized
                };
                out.extend_from_slice(format!("-{}\r\n", final_err).as_bytes());
                return Ok(());
            }
            // Redis' `{big_number = "..."}` (CR / LF become spaces).
            if let Ok(Value::String(n)) = t.raw_get::<Value>("big_number") {
                let n: Vec<u8> = n
                    .as_bytes()
                    .iter()
                    .map(|&b| if b == b'\r' || b == b'\n' { b' ' } else { b })
                    .collect();
                if crate::connection::CURRENT_CLIENT_RESP3.get() {
                    out.push(b'(');
                    out.extend_from_slice(&n);
                    out.extend_from_slice(b"\r\n");
                } else {
                    crate::connection::write_resp_bulk(out, &n);
                }
                return Ok(());
            }
            // Redis' `{verbatim_string = {format = "txt", string = "..."}}`.
            if let Ok(Value::Table(v)) = t.raw_get::<Value>("verbatim_string")
                && let (Ok(Value::String(fmt)), Ok(Value::String(text))) =
                    (v.raw_get::<Value>("format"), v.raw_get::<Value>("string"))
            {
                let text = text.as_bytes();
                if crate::connection::CURRENT_CLIENT_RESP3.get() {
                    let fmt = fmt.as_bytes();
                    out.extend_from_slice(format!("={}\r\n", text.len() + 4).as_bytes());
                    out.extend_from_slice(&fmt[..fmt.len().min(3)]);
                    out.push(b':');
                    out.extend_from_slice(&text);
                    out.extend_from_slice(b"\r\n");
                } else {
                    crate::connection::write_resp_bulk(out, &text);
                }
                return Ok(());
            }
            if let Ok(f) = t.raw_get::<f64>("double") {
                if crate::connection::CURRENT_CLIENT_RESP3.get() {
                    crate::connection::write_resp_score(out, f);
                } else {
                    crate::connection::write_resp_bulk(out, f.to_string().as_bytes());
                }
                return Ok(());
            }
            // Redis's `{set = {member = true, ...}}`.
            if let Ok(Value::Table(set)) = t.raw_get::<Value>("set") {
                let mut members = Vec::new();
                for pair in set.pairs::<Value, Value>() {
                    members.push(pair.map_err(|e| e.to_string())?.0);
                }
                let tag = if crate::connection::CURRENT_CLIENT_RESP3.get() {
                    '~'
                } else {
                    '*'
                };
                out.extend_from_slice(format!("{}{}\r\n", tag, members.len()).as_bytes());
                for m in members {
                    lua_val_to_resp_with_depth(&m, out, depth + 1, script_resp_ver)?;
                }
                return Ok(());
            }

            // Redis's `{map = {k = v, ...}}`, or a table marked as a map.
            let (is_resp3_map, map_table) = match t.raw_get::<Value>("map") {
                Ok(Value::Table(m)) => (true, m),
                _ => (
                    t.metatable().is_some_and(|mt| {
                        mt.get::<String>("__redis_proto_type").unwrap_or_default() == "map"
                    }),
                    t.clone(),
                ),
            };

            if is_resp3_map {
                let mut pairs = Vec::new();
                for pair in map_table.pairs::<Value, Value>() {
                    pairs.push(pair.map_err(|e| e.to_string())?);
                }
                if crate::connection::CURRENT_CLIENT_RESP3.get() {
                    out.extend_from_slice(format!("%{}\r\n", pairs.len()).as_bytes());
                    for (k, v) in pairs {
                        lua_val_to_resp_with_depth(&k, out, depth + 1, script_resp_ver)?;
                        lua_val_to_resp_with_depth(&v, out, depth + 1, script_resp_ver)?;
                    }
                } else {
                    crate::connection::write_resp_array_header(out, pairs.len() * 2);
                    for (k, v) in pairs {
                        lua_val_to_resp_with_depth(&k, out, depth + 1, script_resp_ver)?;
                        lua_val_to_resp_with_depth(&v, out, depth + 1, script_resp_ver)?;
                    }
                }
                return Ok(());
            }

            let len = t.raw_len();
            crate::connection::write_resp_array_header(out, len);
            for i in 1..=len {
                let elem: Value = t.raw_get(i).unwrap_or(Value::Nil);
                lua_val_to_resp_with_depth(&elem, out, depth + 1, script_resp_ver)?;
            }
            Ok(())
        }
        _ => {
            out.extend_from_slice(b"$-1\r\n");
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aof::AofWriter;
    use crate::shard::ShardDb;

    #[test]
    fn test_script_commands_are_subject_to_caller_acl() {
        let port = 65041;
        crate::acl::get_acl_for_port(port)
            .write()
            .set_user(
                "lua",
                &["on", "nopass", "-@all", "+eval", "+get", "~ok:*", "&news"].map(String::from),
            )
            .unwrap();
        let cmd = |args: &[&str]| {
            crate::resp::build_command(
                args.iter()
                    .map(|a| Bytes::copy_from_slice(a.as_bytes()))
                    .collect(),
            )
            .unwrap()
            .unwrap()
        };
        crate::connection::CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = "lua".to_string());
        assert_eq!(script_acl_denied(port, &cmd(&["GET", "ok:1"])), None);
        let e = script_acl_denied(port, &cmd(&["GET", "secret"])).unwrap();
        assert!(e.starts_with("NOPERM") && e.contains("keys"), "{e}");
        let e = script_acl_denied(port, &cmd(&["SET", "ok:1", "v"])).unwrap();
        assert!(
            e.starts_with("NOPERM") && e.contains("'set' command"),
            "{e}"
        );
        // An unrestricted caller is unaffected.
        crate::connection::CURRENT_AUTH_USER.with(|u| *u.borrow_mut() = "default".to_string());
        assert_eq!(script_acl_denied(port, &cmd(&["SET", "secret", "v"])), None);
        crate::connection::CURRENT_AUTH_USER.with(|u| u.borrow_mut().clear());
        // Surfaced to the client as NOPERM (not wrapped in ERR), like Redis.
        assert_eq!(
            format_eval_error("runtime error: NOPERM denied", "abc"),
            "NOPERM denied script: abc, on @user_script:1."
        );
    }

    #[test]
    fn test_script_debug_follows_enable_debug_command() {
        let cmd = |args: &[&str]| {
            crate::resp::build_command(
                args.iter()
                    .map(|a| Bytes::copy_from_slice(a.as_bytes()))
                    .collect(),
            )
            .unwrap()
            .unwrap()
        };
        let debug = cmd(&["DEBUG", "SLEEP", "0"]);
        let get = cmd(&["GET", "k"]);
        let (no, local, yes) = (65042, 65043, 65044);
        crate::netsec::set_enable_debug_command(local, crate::netsec::ProtectedAction::Local);
        crate::netsec::set_enable_debug_command(yes, crate::netsec::ProtectedAction::Yes);
        let e = script_debug_denied(no, &debug).unwrap();
        assert!(e.starts_with("ERR DEBUG command not allowed"), "{e}");
        assert!(!e.ends_with('\n'), "{e:?}");
        assert!(script_debug_denied(local, &debug).is_some());
        assert_eq!(script_debug_denied(yes, &debug), None);
        assert_eq!(script_debug_denied(no, &get), None);
    }

    #[test]
    fn test_eval_script_basic_types_and_redis_call() {
        let db = Rc::new(RefCell::new(ShardDb::new(6379)));

        let res = eval_script("return 10 + 20", &[], &[], &db, None, false).unwrap();
        assert_eq!(res, b":30\r\n");

        let res = eval_script("return 'rudis_script'", &[], &[], &db, None, false).unwrap();
        assert_eq!(res, b"$12\r\nrudis_script\r\n");

        let res_t = eval_script("return true", &[], &[], &db, None, false).unwrap();
        assert_eq!(res_t, b":1\r\n");
        let res_f = eval_script("return false", &[], &[], &db, None, false).unwrap();
        assert_eq!(res_f, b"$-1\r\n");

        let res_arr = eval_script("return {'x', 'y'}", &[], &[], &db, None, false).unwrap();
        assert_eq!(res_arr, b"*2\r\n$1\r\nx\r\n$1\r\ny\r\n");

        let res_call = eval_script(
            "redis.call('SET', KEYS[1], ARGV[1]); return redis.call('GET', KEYS[1]);",
            &[Bytes::from("k_eval")],
            &[Bytes::from("v_eval")],
            &db,
            None,
            false,
        )
        .unwrap();
        assert_eq!(res_call, b"$6\r\nv_eval\r\n");

        let err_syn = eval_script("this is invalid lua !!!", &[], &[], &db, None, false);
        assert!(err_syn.is_err());

        let err_rt = eval_script("error('custom lua panic')", &[], &[], &db, None, false);
        assert!(err_rt.is_err());
    }

    #[test]
    fn test_eval_sha_and_function_management() {
        let db = Rc::new(RefCell::new(ShardDb::new(6379)));
        let script = b"return redis.call('PING')";
        let sha = load_script(script);

        assert_eq!(script_exists(&[Bytes::from(sha.clone())]), vec![true]);
        assert_eq!(
            script_exists(&[Bytes::from("0000000000000000000000000000000000000000")]),
            vec![false]
        );

        let cached = get_script(&sha).expect("script should be in cache");
        let res = eval_script(&cached, &[], &[], &db, None, false).unwrap();
        assert_eq!(res, b"+PONG\r\n");

        flush_scripts();
        assert_eq!(script_exists(&[Bytes::from(sha.clone())]), vec![false]);

        let code = "#!lua name=mylib\nredis.register_function('greet', function(keys, args) return 'hello ' .. args[1] end)";
        let lib_name = load_function(code, true).unwrap();
        assert_eq!(lib_name, "mylib");

        let funcs = list_functions();
        assert!(funcs.iter().any(|f| f.name == "mylib"));

        let call_res =
            call_function("greet", &[], &[Bytes::from("world")], &db, None, false).unwrap();
        assert_eq!(call_res, b"$11\r\nhello world\r\n");

        assert!(load_function(code, false).is_err());
        assert!(load_function(code, true).is_ok());

        assert!(delete_function("mylib"));
        assert!(!delete_function("mylib"));
        assert!(!list_functions().iter().any(|f| f.name == "mylib"));
    }

    #[test]
    fn test_fcall_with_aof_writer() {
        let code = "#!lua name=testlib\nredis.register_function('test_set', function(keys, args) return redis.call('SET', keys[1], args[1]) end)";
        let lib_name = load_function(code, true).expect("function load should succeed");
        assert_eq!(lib_name, "testlib");

        let db = Rc::new(RefCell::new(ShardDb::new(6379)));
        let aof = Rc::new(RefCell::new(AofWriter::new_in_memory()));

        let res = call_function(
            "test_set",
            &[Bytes::from("test_key")],
            &[Bytes::from("test_val")],
            &db,
            Some(aof.clone()),
            false,
        );
        assert!(res.is_ok());
        assert_eq!(
            db.borrow_mut().get(b"test_key"),
            Some(Bytes::from("test_val"))
        );

        let buf = aof.borrow().buffer().to_vec();
        let aof_str = String::from_utf8_lossy(&buf);
        assert!(
            aof_str.contains("SET"),
            "AOF buffer must contain SET command"
        );
        assert!(
            aof_str.contains("test_key"),
            "AOF buffer must contain test_key"
        );
        assert!(
            aof_str.contains("test_val"),
            "AOF buffer must contain test_val"
        );
    }

    fn lib(name: &str, funcs: &[&str]) -> FunctionLib {
        FunctionLib {
            name: name.to_string(),
            engine: "LUA".to_string(),
            raw_code: String::new(),
            original_code: String::new(),
            functions: funcs
                .iter()
                .map(|f| FunctionDef {
                    name: f.to_string(),
                    description: String::new(),
                    flags: Vec::new(),
                })
                .collect(),
        }
    }

    #[test]
    fn test_merge_function_libs_policies() {
        let mut cache = HashMap::new();
        merge_function_libs(&mut cache, vec![lib("Lib", &["F"])], "FLUSH").unwrap();
        assert_eq!(
            merge_function_libs(&mut cache, vec![lib("lib", &["g"])], "APPEND"),
            Err("ERR Library lib already exists".to_string())
        );
        assert_eq!(
            merge_function_libs(&mut cache, vec![lib("other", &["f"])], "APPEND"),
            Err("ERR Function f already exists".to_string())
        );
        assert_eq!(
            merge_function_libs(&mut cache, vec![lib("other", &["f"])], "REPLACE"),
            Err("ERR Function f already exists".to_string())
        );
        // Replacing the library that owns a function frees its name.
        merge_function_libs(
            &mut cache,
            vec![lib("LIB", &["f"]), lib("x", &["g"])],
            "REPLACE",
        )
        .unwrap();
        let mut names: Vec<_> = cache.keys().cloned().collect();
        names.sort();
        assert_eq!(names, ["LIB", "x"]);
        merge_function_libs(&mut cache, vec![lib("y", &["h"])], "APPEND").unwrap();
        assert_eq!(cache.len(), 3);
    }

    /// FUNCTION RESTORE checks run under the global library lock, so they
    /// must stay linear in the payload size.
    #[test]
    fn test_merge_function_libs_scales_linearly() {
        let libs: Vec<FunctionLib> = (0..20_000)
            .map(|i| lib(&format!("lib{i}"), &[&format!("f{i}")]))
            .collect();
        let mut cache = HashMap::new();
        let start = std::time::Instant::now();
        merge_function_libs(&mut cache, libs.clone(), "FLUSH").unwrap();
        merge_function_libs(&mut cache, libs.clone(), "REPLACE").unwrap();
        assert!(merge_function_libs(&mut cache, libs, "APPEND").is_err());
        assert_eq!(cache.len(), 20_000);
        assert!(start.elapsed() < std::time::Duration::from_secs(10));
    }

    /// Runs `script` as EVAL on its own thread against a fresh shard of
    /// `port`, once that thread has registered it as running.
    fn spawn_script(
        port: u16,
        script: &'static str,
    ) -> std::thread::JoinHandle<Result<Vec<u8>, String>> {
        let handle = std::thread::spawn(move || {
            let db = Rc::new(RefCell::new(ShardDb::new(port)));
            eval_script(script, &[], &[], &db, None, false)
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !RUNNING_SCRIPTS.lock().iter().any(|r| r.port == port) {
            assert!(std::time::Instant::now() < deadline, "script never started");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        handle
    }

    #[test]
    fn test_script_kill_without_running_script_is_notbusy() {
        assert!(kill_running_script(64511, true).starts_with(b"-NOTBUSY"));
        assert!(kill_running_script(64511, false).starts_with(b"-NOTBUSY"));
        assert_eq!(busy_script_reply(64511), None);
    }

    #[test]
    fn test_script_kill_stops_an_endless_script() {
        let port = 64512;
        let handle = spawn_script(port, "while true do end");
        // FUNCTION KILL can't stop an EVAL script.
        let reply = kill_running_script(port, false);
        assert!(reply.starts_with(b"-BUSY") && reply.windows(11).any(|w| w == b"SCRIPT KILL"));
        assert_eq!(kill_running_script(port, true), b"+OK\r\n");
        let err = handle.join().unwrap().unwrap_err();
        assert!(err.contains("killed by user with SCRIPT KILL"), "{err}");
        assert!(!RUNNING_SCRIPTS.lock().iter().any(|r| r.port == port));
        assert!(kill_running_script(port, true).starts_with(b"-NOTBUSY"));
    }

    #[test]
    fn test_script_kill_is_not_swallowed_by_pcall() {
        let port = 64513;
        let handle = spawn_script(
            port,
            "local f = function() while true do end end while true do pcall(f) end",
        );
        assert_eq!(kill_running_script(port, true), b"+OK\r\n");
        let err = handle.join().unwrap().unwrap_err();
        assert!(err.contains("killed by user"), "{err}");
    }

    #[test]
    fn test_script_kill_stops_endless_coroutine() {
        let port = 64514;
        let handle = spawn_script(
            port,
            "local co = coroutine.wrap(function() while true do end end) co()",
        );
        assert_eq!(kill_running_script(port, true), b"+OK\r\n");
        let err = handle.join().unwrap().unwrap_err();
        assert!(err.contains("killed by user"), "{err}");
    }

    #[test]
    fn test_script_that_wrote_is_unkillable() {
        // A shutdown would end the script (it must run to completion here).
        let _no_shutdown = crate::shutdown::TEST_LOCK.lock();
        let port = 64515;
        let handle = spawn_script(
            port,
            "redis.call('SET', 'k', 'v') local n = 0 for i = 1, 30000000 do n = n + 1 end return n",
        );
        // Wait for the write, then try to kill.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !RUNNING_SCRIPTS
            .lock()
            .iter()
            .any(|r| r.port == port && r.wrote.load(atomic::Ordering::Relaxed))
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the script never wrote"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert!(kill_running_script(port, true).starts_with(b"-UNKILLABLE"));
        assert_eq!(handle.join().unwrap().unwrap(), b":30000000\r\n");
    }

    #[test]
    fn test_script_cache_evicts_when_over_budget() {
        let mut cache = ScriptCache::new();
        assert!(!cache.insert_bounded("sha1".into(), "return 1".into(), 2, 1024));
        assert!(!cache.insert_bounded("sha2".into(), "return 2".into(), 2, 1024));
        // Duplicate insert does not evict.
        assert!(!cache.insert_bounded("sha1".into(), "return 1".into(), 2, 1024));
        assert_eq!(cache.map.len(), 2);
        // 3rd distinct script evicts oldest ("sha1").
        assert!(cache.insert_bounded("sha3".into(), "return 3".into(), 2, 1024));
        assert_eq!(cache.map.len(), 2);
        assert!(!cache.map.contains_key("sha1"));
        assert!(cache.map.contains_key("sha2"));
        assert!(cache.map.contains_key("sha3"));
        // Byte budget eviction.
        assert!(cache.insert_bounded("sha4".into(), "x".repeat(20), 100, 24));
        assert_eq!(cache.map.len(), 1);
        assert!(cache.map.contains_key("sha4"));
    }
}
