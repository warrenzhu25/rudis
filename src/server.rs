#[path = "server_mailbox.rs"]
mod mailbox;

use std::cell::RefCell;
use std::future::Future;
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};

pub struct CatchUnwind<F> {
    // Boxed so the wrapper is `Unpin` and polling needs no unsafe pin
    // projection; one allocation per connection or worker task.
    inner: Pin<Box<F>>,
}

pub fn catch_unwind_async<F: Future>(f: F) -> CatchUnwind<F> {
    CatchUnwind { inner: Box::pin(f) }
}

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn std::any::Any + Send + 'static>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let inner = self.inner.as_mut();
        match std::panic::catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Ready(val)) => Poll::Ready(Ok(val)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

use crate::connection::handle_connection;
use crate::router::Router;
use crate::shard::{ShardDb, ShardMessage};

/// Runs one shard's worker to its end and reports whether its exit is fatal
/// for the process.
///
/// A shard that dies, by panicking or by returning while the server is not
/// shutting down, can't be replaced: its keys can't be served and requests
/// other shards send it get no answer. A process that keeps running in that
/// state looks healthy to its supervisor (systemd `Restart=`, Kubernetes),
/// so the caller should exit and let the supervisor restart the whole
/// server, which then recovers from the AOF/RDB.
pub fn supervise_shard(shard_id: usize, worker: impl FnOnce()) -> Result<(), String> {
    match std::panic::catch_unwind(AssertUnwindSafe(worker)) {
        Err(panic) => Err(format!(
            "shard {} panicked: {}",
            shard_id,
            crate::log::panic_message(&*panic)
        )),
        Ok(()) if !crate::shutdown::is_shutting_down() => Err(format!(
            "shard {} stopped while the server was not shutting down",
            shard_id
        )),
        Ok(()) => Ok(()),
    }
}

thread_local! {
    /// Client id sequence for connections adopted from another shard.
    ///
    /// Seeded in `run_shard_worker` with bit 47 set so adopted ids can never
    /// collide with the `(shard_id << 48) + n` ids minted by this shard's own
    /// accept loop.
    static ADOPTED_CLIENT_SEQ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// `max-new-conns-per-sec`: maximum new TCP connections admitted per second
/// across the process. `0` (default) means unlimited so existing benchmarks
/// and tests are unaffected.
pub static MAX_NEW_CONNS_PER_SEC: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Total number of new connection attempts throttled by `max-new-conns-per-sec`.
pub static CONN_STORM_THROTTLED_TOTAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

static CONN_RATE_EPOCH: std::sync::LazyLock<std::time::Instant> =
    std::sync::LazyLock::new(std::time::Instant::now);
static CONN_RATE_WINDOW_SEC: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static CONN_RATE_WINDOW_COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[inline]
pub fn max_new_conns_per_sec() -> u64 {
    MAX_NEW_CONNS_PER_SEC.load(Ordering::Relaxed)
}

#[inline]
pub fn set_max_new_conns_per_sec(limit: u64) {
    MAX_NEW_CONNS_PER_SEC.store(limit, Ordering::Relaxed);
}

#[inline]
pub fn conn_storm_throttled_total() -> u64 {
    CONN_STORM_THROTTLED_TOTAL.load(Ordering::Relaxed)
}

#[inline]
fn try_admit_new_connection_at(now_sec: u64, count_throttle: bool) -> bool {
    let limit = MAX_NEW_CONNS_PER_SEC.load(Ordering::Relaxed);
    if limit == 0 {
        return true;
    }
    let prev_sec = CONN_RATE_WINDOW_SEC.load(Ordering::Relaxed);
    if now_sec != prev_sec
        && CONN_RATE_WINDOW_SEC
            .compare_exchange(prev_sec, now_sec, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    {
        CONN_RATE_WINDOW_COUNT.store(1, Ordering::Relaxed);
        return true;
    }
    let count = CONN_RATE_WINDOW_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
    if count <= limit {
        true
    } else {
        if count_throttle {
            CONN_STORM_THROTTLED_TOTAL.fetch_add(1, Ordering::Relaxed);
        }
        false
    }
}

/// Attempts to admit one new connection under `max-new-conns-per-sec`.
/// Returns `true` if admitted (or if the limit is `0` / disabled), or `false`
/// (incrementing `CONN_STORM_THROTTLED_TOTAL`) if the per-second budget is
/// exhausted.
#[inline]
pub fn try_admit_new_connection() -> bool {
    let limit = MAX_NEW_CONNS_PER_SEC.load(Ordering::Relaxed);
    if limit == 0 {
        return true;
    }
    let now_sec = CONN_RATE_EPOCH.elapsed().as_secs() + 1;
    try_admit_new_connection_at(now_sec, true)
}

/// Grace-window retry after a 1ms backpressure sleep: does not double-count
/// `CONN_STORM_THROTTLED_TOTAL` if the window has not rolled over yet.
#[inline]
fn try_admit_new_connection_retry() -> bool {
    let limit = MAX_NEW_CONNS_PER_SEC.load(Ordering::Relaxed);
    if limit == 0 {
        return true;
    }
    let now_sec = CONN_RATE_EPOCH.elapsed().as_secs() + 1;
    try_admit_new_connection_at(now_sec, false)
}

/// Stack size for shard worker threads.
///
/// Shard threads run deeply nested async state machines plus the embedded Lua
/// VM; unoptimised (debug/coverage) builds overflow the 2 MiB std default.
/// Every spawner of `run_shard_worker` must use this so correctness does not
/// depend on the caller exporting `RUST_MIN_STACK`.
pub const SHARD_THREAD_STACK_SIZE: usize = 32 * 1024 * 1024;

/// Abort the whole process on an unrecoverable startup error (exit code 1),
/// like Redis does when it cannot load its data files. Serving an empty
/// dataset instead would let the next save overwrite the original files.
fn fatal_startup_error(shard_id: usize, msg: &str) -> ! {
    // One line, kept the last one logged (other shards still log while
    // their loader runs); "Fatal error loading" is Redis's wording, which
    // tooling looks for.
    crate::log::fatal_exit(
        format_args!(
            "[Shard {}] FATAL: Fatal error loading the DB: {}. Refusing to start so existing data files are not overwritten. Exiting.",
            shard_id, msg
        ),
        1,
    )
}

/// Startup loading of one server, summed over its shards so the summary
/// (Redis's "DB loaded from disk") is logged once, by the last shard.
struct StartupLoad {
    started: std::time::Instant,
    shards_done: usize,
    loaded: u64,
    /// Keys the RDB load dropped as already expired.
    expired: Vec<(usize, Vec<u8>)>,
    /// Empty collections the load skipped.
    empty_skipped: u64,
}

/// `rdb_last_load_keys_expired` of INFO persistence, by base port.
static LAST_LOAD_KEYS_EXPIRED: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashMap<u16, u64>>,
> = std::sync::LazyLock::new(Default::default);

/// Keys dropped as expired by the last RDB load of the server on `port`.
pub fn rdb_last_load_keys_expired(port: u16) -> u64 {
    LAST_LOAD_KEYS_EXPIRED
        .lock()
        .get(&port)
        .copied()
        .unwrap_or(0)
}

static STARTUP_LOADS: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashMap<(u16, bool), StartupLoad>>,
> = std::sync::LazyLock::new(Default::default);

/// `rdb_last_load_keys_loaded` of INFO persistence, by base port.
static LAST_LOAD_KEYS_LOADED: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashMap<u16, u64>>,
> = std::sync::LazyLock::new(Default::default);

/// Keys the last RDB load of the server on `port` restored: the startup
/// load, DEBUG RELOAD, or a replica's full sync (as in Redis).
pub fn rdb_last_load_keys_loaded(port: u16) -> u64 {
    LAST_LOAD_KEYS_LOADED
        .lock()
        .get(&port)
        .copied()
        .unwrap_or(0)
}

/// Records the keys an RDB load of the server on `port` restored.
pub fn set_rdb_last_load_keys_loaded(port: u16, loaded: u64) {
    LAST_LOAD_KEYS_LOADED.lock().insert(port, loaded);
}

/// Records that a shard of the server on `base_port` finished loading
/// `loaded` keys (RDB) or commands (AOF), having started at `started`.
fn note_startup_load(
    base_port: u16,
    num_shards: usize,
    aof: bool,
    started: std::time::Instant,
    loaded: u64,
    expired: Vec<(usize, Vec<u8>)>,
    empty_skipped: u64,
) {
    let mut loads = STARTUP_LOADS.lock();
    let entry = loads.entry((base_port, aof)).or_insert(StartupLoad {
        started,
        shards_done: 0,
        loaded: 0,
        expired: Vec::new(),
        empty_skipped: 0,
    });
    entry.started = entry.started.min(started);
    entry.shards_done += 1;
    entry.loaded += loaded;
    entry.expired.extend(expired);
    entry.empty_skipped += empty_skipped;
    if entry.shards_done < num_shards {
        return;
    }
    let StartupLoad {
        started,
        loaded,
        expired,
        empty_skipped,
        ..
    } = loads.remove(&(base_port, aof)).expect("entry just updated");
    drop(loads);
    let secs = started.elapsed().as_secs_f64();
    if aof {
        if loaded > 0 {
            crate::log_notice!("Done loading AOF, commands replayed: {}", loaded);
            crate::log_notice!("DB loaded from append only file: {:.3} seconds", secs);
        }
    } else {
        set_rdb_last_load_keys_loaded(base_port, loaded);
        if empty_skipped > 0 {
            crate::log_notice!(
                "Done loading RDB, keys loaded: {}, keys expired: {}, empty keys skipped: {}.",
                loaded,
                expired.len(),
                empty_skipped
            );
        } else {
            crate::log_notice!(
                "Done loading RDB, keys loaded: {}, keys expired: {}.",
                loaded,
                expired.len()
            );
        }
        crate::log_notice!("DB loaded from disk: {:.3} seconds", secs);
        LAST_LOAD_KEYS_EXPIRED
            .lock()
            .insert(base_port, expired.len() as u64);
        // Like Redis, a master tells its replicas (through the backlog they
        // continue from) about the keys it dropped as expired while loading.
        crate::replication::propagate_expired_on_load(base_port, &expired);
    }
}

/// A shard's dataset, built by its loader thread at startup and handed to
/// the shard thread.
struct LoadedDb(ShardDb);

// SAFETY: every field of `ShardDb` is `Send` except `tier_manager`, an
// `Rc` to the shard thread's tier manager, which a freshly built database
// doesn't have yet: `LoadedDb::new` checks it is `None`, and the loader
// thread never sets it. (The test `loaded_db_fields_are_send` checks the
// other fields' types.)
unsafe impl Send for LoadedDb {}

impl LoadedDb {
    fn new(db: ShardDb) -> Self {
        assert!(
            db.tier_manager.is_none(),
            "a loaded database has no tier manager yet"
        );
        LoadedDb(db)
    }
}

/// What a shard's startup load produced on its loader thread.
struct StartupLoaded {
    db: LoadedDb,
    /// Keys (RDB) or commands (AOF) loaded.
    loaded: u64,
    /// Keys the RDB load dropped as already expired.
    expired: Vec<(usize, Vec<u8>)>,
    empty_skipped: u64,
    /// Replication id and offset saved in the RDB, if any.
    repl_info: Option<(String, u64)>,
    /// Bytes the loader thread allocated and left allocated: the dataset,
    /// which the shard thread frees from now on.
    allocated: i64,
    started: std::time::Instant,
}

/// Whether the server's startup has a dataset to load, the same answer on
/// every shard: an RDB file (AOF off), or any shard's AOF (AOF on).
fn startup_has_dataset(
    aof_config: &crate::aof::AofConfig,
    base_port: u16,
    num_shards: usize,
) -> bool {
    if aof_config.enabled {
        (0..num_shards).any(|i| {
            std::fs::metadata(crate::aof::shard_aof_path(&aof_config.dir, i))
                .is_ok_and(|m| m.len() > 0)
        })
    } else {
        aof_config
            .dir
            .join(crate::config::dbfilename(base_port))
            .exists()
    }
}

/// Startups of a server whose shards haven't all loaded yet, by base port:
/// how many have.
static STARTUP_LOADS_DONE: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashMap<u16, usize>>,
> = std::sync::LazyLock::new(Default::default);

/// Records that a shard of the server on `base_port` loaded its part of
/// the dataset; returns true for the last one.
fn note_shard_loaded(base_port: u16, num_shards: usize) -> bool {
    let mut done = STARTUP_LOADS_DONE.lock();
    let n = done.entry(base_port).or_insert(0);
    *n += 1;
    if *n < num_shards {
        return false;
    }
    done.remove(&base_port);
    true
}

/// Loads this shard's part of the dataset (the RDB, or its AOF) on a
/// thread of its own, so the shard's event loop serves clients meanwhile
/// (`INFO` shows `loading:1`, data commands get `-LOADING`), as Redis
/// serves events between chunks of its load. The thread runs on the
/// shard's core, which is idle but for those replies. Exits the process on
/// a load error, like a load on the shard thread did.
fn spawn_startup_load(
    shard_id: usize,
    num_shards: usize,
    port: u16,
    base_port: u16,
    core_id: Option<core_affinity::CoreId>,
    aof_config: &crate::aof::AofConfig,
) -> flume::Receiver<StartupLoaded> {
    let (tx, rx) = flume::bounded(1);
    let aof_enabled = aof_config.enabled;
    let rdb_path = aof_config.dir.join(crate::config::dbfilename(base_port));
    let aof_path = crate::aof::shard_aof_path(&aof_config.dir, shard_id);
    std::thread::Builder::new()
        .name(format!("rudis-load-{}", shard_id))
        .stack_size(SHARD_THREAD_STACK_SIZE)
        .spawn(move || {
            if let Some(core) = core_id {
                core_affinity::set_for_current(core);
                crate::autoconfig::apply_numa_local_mempolicy(core.id);
            }
            let started = std::time::Instant::now();
            let before = crate::allocator::raw_thread_net_bytes();
            let mut db = ShardDb::new(port).with_shard(shard_id);
            let mut expired = Vec::new();
            let mut repl_info = None;
            let _ = crate::redis_rdb::take_empty_keys_skipped();
            let loaded = if !aof_enabled {
                let _ = crate::redis_rdb::take_loaded_repl_info();
                crate::redis_rdb::record_expired_on_load(true);
                let loaded = crate::table::load_rdb(&rdb_path, &mut db, shard_id, num_shards);
                expired = crate::redis_rdb::take_expired_on_load();
                match loaded {
                    Ok(n) => {
                        repl_info = crate::redis_rdb::take_loaded_repl_info();
                        if n > 0 {
                            crate::log_verbose!(
                                "[Shard {}/{}] Restored {} keys from {:?}",
                                shard_id,
                                num_shards,
                                n,
                                rdb_path
                            );
                        }
                        n as u64
                    }
                    Err(e) => fatal_startup_error(
                        shard_id,
                        &format!("failed to load RDB {:?}: {}", rdb_path, e),
                    ),
                }
            } else {
                match crate::aof::replay_aof(&aof_path, &mut db) {
                    Ok(n) => {
                        if n > 0 {
                            crate::log_verbose!(
                                "[Shard {}] Replayed {} commands from {:?}",
                                shard_id,
                                n,
                                aof_path
                            );
                        }
                        n as u64
                    }
                    Err(e) => fatal_startup_error(
                        shard_id,
                        &format!("failed to replay AOF {:?}: {}", aof_path, e),
                    ),
                }
            };
            let empty_skipped = crate::redis_rdb::take_empty_keys_skipped();
            let allocated = crate::allocator::raw_thread_net_bytes().wrapping_sub(before);
            let _ = tx.send(StartupLoaded {
                db: LoadedDb::new(db),
                loaded,
                expired,
                empty_skipped,
                repl_info,
                allocated,
                started,
            });
        })
        .expect("Failed to spawn the startup load thread");
    rx
}

/// Opens this shard's AOF for appending when AOF is on (exits the process
/// if it can't, like a failed load).
async fn open_aof_writer(
    aof_config: &crate::aof::AofConfig,
    shard_id: usize,
    base_port: u16,
) -> Option<Rc<RefCell<crate::aof::AofWriter>>> {
    if !aof_config.enabled {
        return None;
    }
    let aof_path = crate::aof::shard_aof_path(&aof_config.dir, shard_id);
    match crate::aof::AofWriter::open(aof_path).await {
        Ok(mut w) => {
            w.set_progress(crate::aof::aof_progress(base_port, shard_id));
            w.count_buffers_in(crate::tiering::get_tier_stats(base_port));
            Some(Rc::new(RefCell::new(w)))
        }
        Err(e) => fatal_startup_error(
            shard_id,
            &format!("failed to open AOF for appending: {}", e),
        ),
    }
}

/// Waits for this shard's loader thread ([`spawn_startup_load`]), then
/// swaps the loaded dataset in and opens the AOF; the last shard to get
/// there ends the `-LOADING` window. Returns once every shard has loaded.
#[allow(clippy::too_many_arguments)]
async fn finish_startup_load(
    rx: flume::Receiver<StartupLoaded>,
    router: &Router,
    aof_config: &crate::aof::AofConfig,
    aof_slot: &crate::aof::AofSlot,
    shard_id: usize,
    num_shards: usize,
    base_port: u16,
    shard_port: u16,
) {
    let Ok(l) = rx.recv_async().await else {
        // The loader exits the process on a load error, so it panicked.
        fatal_startup_error(shard_id, "the load thread died");
    };
    {
        let mut db = router.local_db.borrow_mut();
        let mut loaded = l.db.0;
        loaded.tier_manager = db.tier_manager.take();
        *db = loaded;
    }
    // This thread frees the dataset from now on: count it as its memory.
    crate::allocator::adopt_thread_bytes(l.allocated);
    // Like Redis, continue the replication history saved with the data
    // (PSYNC after a restart).
    if shard_id == 0
        && let Some((replid, offset)) = l.repl_info
    {
        crate::replication::get_replication_hub(shard_port).restore_saved_history(
            &replid,
            offset,
            crate::redis_rdb::last_rdb_repl_stream_db(),
            crate::replication::has_startup_replicaof(base_port),
        );
    }
    note_startup_load(
        base_port,
        num_shards,
        aof_config.enabled,
        l.started,
        l.loaded,
        l.expired,
        l.empty_skipped,
    );
    if let Some(w) = open_aof_writer(aof_config, shard_id, base_port).await {
        aof_slot.set(Some(w.clone()));
        spawn_aof_flusher(aof_slot.clone(), w, base_port);
    }
    // Keys of slots other nodes serve are scheduled for trimming before
    // this shard ends -LOADING, as Redis deletes them before it serves
    // (the cron's check would come 100 ms after the first commands). After
    // the AOF opens: the trim logs a TRIMSLOTS. A replica leaves them to
    // its master; the cron checks again if it is promoted.
    if !crate::replication::get_replication_hub(base_port).is_slave() {
        crate::asm::shard_cron(router, &router.local_db, shard_id, false);
    }
    router.publish_memory_state();
    if note_shard_loaded(base_port, num_shards) {
        // Every shard has adopted its loader's bytes and published them:
        // recount the memory no shard is charged for before commands come
        // in. Calibrated by the cron during the load, it still held the
        // dataset the loader threads allocated, now counted by the shards
        // too, and the first commands evicted keys of a dataset that fit
        // (up to 16% of it) until the cron recalibrated.
        router.calibrate_real_memory();
        // Every shard has its data: serve commands, and from now on a
        // shutdown signal takes the graceful path (writes may come in).
        crate::replication::end_startup_loading(base_port);
        crate::shutdown::end_startup_load();
    }
    // What the caller starts next (a `replicaof` full sync, the cluster
    // bus, the save schedule) acts on every shard: a shard still loading
    // would swap its old data in over a full sync's, so wait for them all.
    while crate::replication::is_startup_loading(base_port) {
        monoio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

/// io_uring settings for shard runtimes. With `COOP_TASKRUN` the kernel
/// runs a ring's completions when its thread next enters the kernel instead
/// of interrupting it, and `TASKRUN_FLAG` shows that some are pending, which
/// the runtime's idle poll (`idle-poll-us`) watches. Both need Linux 5.19;
/// older kernels get the default ring.
fn shard_uring_builder() -> io_uring::Builder {
    static SUPPORTED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let flags = |b: &mut io_uring::Builder| {
        b.setup_coop_taskrun().setup_taskrun_flag();
    };
    let supported = *SUPPORTED.get_or_init(|| {
        let mut b = io_uring::IoUring::builder();
        flags(&mut b);
        b.build(8).is_ok()
    });
    let mut b = io_uring::IoUring::builder();
    if supported {
        flags(&mut b);
    }
    b
}

pub fn run_shard_worker(
    shard_id: usize,
    num_shards: usize,
    port: u16,
    senders: Vec<crate::mailbox::ShardSender>,
    rx: crate::mailbox::ShardReceiver,
    core_id: Option<core_affinity::CoreId>,
    aof_config: crate::aof::AofConfig,
    tls_config: Option<crate::tls::TlsWorkerConfig>,
    cluster_enabled: bool,
) {
    // Fault injection for the dead-shard test: this shard dies on start.
    if std::env::var("RUDIS_FAILPOINT_SHARD_PANIC").ok().as_deref()
        == Some(shard_id.to_string().as_str())
    {
        panic!("RUDIS_FAILPOINT_SHARD_PANIC: shard {} panics", shard_id);
    }
    if let Some(core) = core_id {
        core_affinity::set_for_current(core);
        crate::autoconfig::apply_numa_local_mempolicy(core.id);
    }

    ADOPTED_CLIENT_SEQ.with(|s| s.set(((shard_id as u64) << 48) | (1u64 << 47) | 1));

    let mut rt = match monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_timer()
        .uring_builder(shard_uring_builder())
        .build()
    {
        Ok(rt) => rt,
        // io_uring is supported (monoio probed it) but this ring couldn't be
        // set up, typically ENOMEM from RLIMIT_MEMLOCK. Serving on epoll is
        // slower but beats a shard thread that never starts.
        Err(e) => {
            crate::connection::mark_shard_epoll_fallback();
            crate::log_warning!(
                "WARNING: shard {} could not set up io_uring ({}); falling back to the epoll driver, \
                 which is slower. Raise the locked-memory limit (ulimit -l / systemd \
                 LimitMEMLOCK=infinity / docker --ulimit memlock=-1) to use io_uring.",
                shard_id,
                e
            );
            monoio::RuntimeBuilder::<monoio::LegacyDriver>::new()
                .enable_timer()
                .build()
                .expect("Failed to initialize the Monoio epoll runtime")
                .into()
        }
    };

    rt.block_on(async move {
        let base_port = port;
        if shard_id == 0 {
            // Startup value of `appendfsync`; CONFIG SET may change it later.
            crate::aof::set_fsync_every_sec(base_port, aof_config.fsync_every_sec);
        }
        let shard_port = if cluster_enabled {
            base_port + shard_id as u16
        } else {
            base_port
        };
        // Users/requirepass are server-wide: every shard port uses one ACL table.
        crate::acl::share_acl_with_port(shard_port, base_port);
        crate::connection::set_node_port(shard_port, base_port);

        // 1. One SO_REUSEPORT listener per configured `bind` address, with
        // Linux SO_INCOMING_CPU steered to this shard's pinned physical core.
        let bind_addrs = crate::netsec::bind_addrs(base_port);
        let tcp_backlog = crate::autoconfig::recommended_tcp_backlog();
        let incoming_cpu = core_id.map(|c| c.id);
        let bound = crate::netsec::bind_all_on_cpu(&bind_addrs, shard_port, tcp_backlog, incoming_cpu)
            .unwrap_or_else(|e| panic!("[Shard {}] {}", shard_id, e));
        let listen_addrs: Vec<SocketAddr> = bound.iter().map(|(a, _)| *a).collect();
        let listeners: Vec<monoio::net::TcpListener> = bound
            .into_iter()
            .map(|(_, l)| {
                monoio::net::TcpListener::from_std(l)
                    .expect("Failed to convert socket into Monoio TcpListener")
            })
            .collect();

        let tls_listeners: Vec<monoio::net::TcpListener> = if let Some(ref tls_cfg) = tls_config {
            crate::netsec::bind_all_on_cpu(&bind_addrs, tls_cfg.tls_port, tcp_backlog, incoming_cpu)
                .unwrap_or_else(|e| panic!("[Shard {}] TLS: {}", shard_id, e))
                .into_iter()
                .map(|(_, l)| {
                    monoio::net::TcpListener::from_std(l)
                        .expect("Failed to convert TLS socket into Monoio TcpListener")
                })
                .collect()
        } else {
            Vec::new()
        };

        let kafka_port = crate::kafka::get_kafka_port(base_port);
        if kafka_port.is_some() {
            crate::kafka::log::recover_shard_wal_on_shard(base_port, shard_id);
        }
        if shard_id == 0 {
            let dir = crate::config::data_dir(base_port);
            crate::timeseries::enable_ts_wal(base_port, dir.clone());
            let recovered_ts = crate::timeseries::recover_ts_wal(base_port);
            if recovered_ts > 0 {
                crate::log_notice!(
                    "Recovered {} Gorilla time-series chunk(s) from TS WAL",
                    recovered_ts
                );
            }
            crate::observability::enable_obs_wal(base_port, dir);
            let (rec_spans, rec_logs) = crate::observability::recover_obs_wal(base_port);
            if rec_spans > 0 || rec_logs > 0 {
                crate::log_notice!(
                    "Recovered {} span(s) and {} log(s) from Observability WAL",
                    rec_spans,
                    rec_logs
                );
            }
        }
        let kafka_listeners: Vec<monoio::net::TcpListener> = if let Some(kp) = kafka_port {
            let bind_kp = if crate::kafka::is_kafka_per_shard_ports(base_port) && num_shards > 1 {
                kp + shard_id as u16
            } else {
                kp
            };
            crate::netsec::bind_all_on_cpu(&bind_addrs, bind_kp, tcp_backlog, incoming_cpu)
                .unwrap_or_else(|e| panic!("[Shard {}] Kafka (port {}): {}", shard_id, bind_kp, e))
                .into_iter()
                .map(|(_, l)| {
                    monoio::net::TcpListener::from_std(l)
                        .expect("Failed to convert Kafka socket into Monoio TcpListener")
                })
                .collect()
        } else {
            Vec::new()
        };

        // 2. Pure thread-local Shard DB (no Mutex, no Arc)
        let local_db = Rc::new(RefCell::new(ShardDb::new(port).with_shard(shard_id)));

        // 2.5 The dataset: the RDB, or with AOF on (authoritative, as in
        // Redis) this shard's AOF. A loader thread builds it while this
        // shard serves (`-LOADING` for data commands until every shard has
        // loaded); see `finish_startup_load`.
        let pending_load = if startup_has_dataset(&aof_config, base_port, num_shards) {
            crate::replication::begin_startup_loading(base_port);
            Some(spawn_startup_load(shard_id, num_shards, port, base_port, core_id, &aof_config))
        } else {
            // Nothing to load: this shard can accept writes at once, so a
            // shutdown signal must take the graceful path.
            crate::shutdown::end_startup_load();
            None
        };

        // 3. The AOF writer, once the AOF is loaded (it appends to the file
        // the loader reads).
        let aof_writer = if pending_load.is_none() {
            open_aof_writer(&aof_config, shard_id, base_port).await
        } else {
            None
        };
        // Everything on this shard appends to the writer in this slot,
        // which `CONFIG SET appendonly` can swap.
        let aof_slot = crate::aof::AofSlot::new(aof_writer.clone());
        if shard_id == 0 {
            crate::aof::set_aof_on(base_port, aof_config.enabled);
        }
        if let Some(w) = &aof_writer {
            spawn_aof_flusher(aof_slot.clone(), w.clone(), base_port);
        }
        // Expired keys are logged as DELs from wherever they expire.
        crate::replication::set_shard_log_context(base_port, shard_id, aof_slot.clone());

        // Initialize NVMe Tiered Storage Manager (io_uring)
        // Under `dir` by default, like the RDB and AOF: the system temp dir
        // is often tmpfs (RAM), which defeats tiering.
        let tier_dir = std::env::var("RUDIS_TIER_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|_| aof_config.dir.join(format!("rudis_tier_{}", port)));
        match crate::tiering::ShardTierManager::open(shard_id, port, &tier_dir).await {
            Ok(tm) => {
                local_db.borrow_mut().tier_manager = Some(Rc::new(tm));
                crate::tiering::get_tier_stats(port)
                    .tier_shards_open
                    .fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => {
                crate::log_warning!("[Shard {}] Failed to open Tier manager: {}", shard_id, e);
            }
        }

        let client_registry = Rc::new(RefCell::new(hashbrown::HashMap::<
            u64,
            crate::connection::ClientInfo,
        >::new()));
        let pubsub = Rc::new(RefCell::new(crate::pubsub::PubSubHub::new()));
        let mut r = Router::new(
            shard_id,
            num_shards,
            shard_port,
            local_db.clone(),
            senders,
            aof_slot.clone(),
            pubsub.clone(),
            aof_config.dir.clone(),
        );
        r.set_base_port(base_port);
        r.cluster_enabled = cluster_enabled;
        // Slots moved between this node's shards stay where the AOFs put
        // them. Without AOF the data comes from the RDB, which places every
        // key on its default shard, so the recorded moves no longer apply.
        if aof_config.enabled {
            if let Some(owners) =
                crate::router::load_slot_owner_overrides(&aof_config.dir, base_port, num_shards)
            {
                *r.slot_owners.borrow_mut() = owners;
            }
        } else if shard_id == 0 {
            let _ = std::fs::remove_file(crate::router::slot_owner_overrides_path(
                &aof_config.dir,
                base_port,
            ));
        }
        // Judge maxmemory by allocator counts (see TieringStats::shard_real).
        r.tier_stats
            .real_accounting
            .store(true, Ordering::Relaxed);
        let router = Rc::new(r);
        crate::connection::set_current_router(router.clone());
        crate::router::set_thread_slot_owners(router.slot_owners.clone());

        let _autotune_guard = if shard_id == 0 {
            crate::tiering::register_server();
            Some(crate::autotune::start_background_thread(
                base_port, num_shards,
            ))
        } else {
            None
        };
        router.publish_memory_state();

        // maxmemory-clients: every 100 ms, measure this shard's clients
        // (their memory lives here); shard 0 then evicts for the node.
        // Without a limit, measure each second, so a limit set later
        // (evicting at once on CONFIG SET) starts from recent readings.
        let mem_clients = client_registry.clone();
        let mem_clients_router = router.clone();
        monoio::spawn(async move {
            let mut tick: u32 = 0;
            loop {
                monoio::time::sleep(std::time::Duration::from_millis(100)).await;
                tick = tick.wrapping_add(1);
                let limit = crate::connection::maxmemory_clients_limit(base_port);
                if limit == 0 && !tick.is_multiple_of(10) {
                    continue;
                }
                crate::connection::measure_client_memory(
                    &mem_clients,
                    mem_clients_router.port,
                    &mem_clients_router.pubsub.borrow(),
                );
                if shard_id == 0 && limit > 0 {
                    crate::connection::evict_clients(base_port, limit);
                }
            }
        });

        // Active expiration cycle: run every 100ms
        let active_db = local_db.clone();
        let mem_router = router.clone();
        monoio::spawn(async move {
            let mut obs_gc_ticks: u64 = 0;
            loop {
                monoio::time::sleep(std::time::Duration::from_millis(100)).await;
                // A script suspended past its time limit must look atomic:
                // no expiry, eviction or compaction on its shard meanwhile.
                if crate::scripting::script_suspended() {
                    continue;
                }
                // Like Redis, a replica does not expire keys itself: it waits
                // for its master's DEL (its own expiry could race a PERSIST
                // or EXPIRE from the master and lose the key).
                let is_replica = crate::replication::get_replication_hub(base_port).is_slave();
                if !is_replica {
                    {
                        let mut db = active_db.borrow_mut();
                        db.active_expire_cycle();
                        // A promoted replica expires everything normally now.
                        db.replica_local_keys.clear();
                    }
                    purge_lost_slots(&mem_router, &active_db, base_port, shard_id);
                    crate::asm::shard_cron(&mem_router, &active_db, shard_id, false);
                } else {
                    crate::asm::shard_cron(&mem_router, &active_db, shard_id, true);
                    // Except keys clients wrote here, which no master expires.
                    active_db.borrow_mut().expire_replica_local_keys();
                }
                // Give back table segments emptied by deletes and expiry.
                // Not while a snapshot walks the segments: moving entries
                // would make it restart as one blocking pass.
                if !mem_router.is_saving.load(Ordering::Relaxed) {
                    let mut db = active_db.borrow_mut();
                    db.table.shrink_step(32);
                    // Compact arenas left part empty by deletes/eviction.
                    db.table.trim_arena_step(32);
                }
                // Recount part of the dataset estimate (values grown or shrunk
                // in place); read-only, so safe during a snapshot.
                active_db.borrow_mut().refresh_data_step(50_000);
                // Deletes, flushes and CONFIG SET maxmemory don't go through
                // the post-write check; publish this shard's usage here.
                mem_router.publish_memory_state();
                if shard_id == 0 {
                    mem_router.calibrate_real_memory();
                    mem_router
                        .tier_stats
                        .note_used_memory(mem_router.real_used_total() as u64);
                }
                // Rates for INFO instantaneous_*; extra calls are no-ops.
                crate::server_stats::sample();
                crate::connection::migrate_cache_prune();
                crate::router::flush_hot_slot_stats(&mem_router);
                if shard_id == 0 {
                    crate::router::hot_slot_rebalance_tick(&mem_router);
                    obs_gc_ticks = obs_gc_ticks.wrapping_add(1);
                    if obs_gc_ticks.is_multiple_of(600) {
                        let now_ns = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_nanos() as u64)
                            .unwrap_or(0);
                        crate::observability::evict_expired_for_port(base_port, now_ns);
                        crate::timeseries::evict_expired_idle_series_for_port(base_port);
                    }
                }
            }
        });

        if shard_id == 0
            && let Some(l) = crate::telemetry::take_metrics_listener(base_port)
        {
            let listener = monoio::net::TcpListener::from_std(l)
                .expect("Failed to convert metrics socket into Monoio TcpListener");
            monoio::spawn(crate::telemetry::serve_metrics(router.clone(), listener));
        }
        if shard_id == 0
            && let Some(l) = crate::observability::grpc::take_otlp_grpc_listener(base_port)
        {
            let listener = monoio::net::TcpListener::from_std(l)
                .expect("Failed to convert OTLP gRPC socket into Monoio TcpListener");
            monoio::spawn(crate::observability::grpc::serve_otlp_grpc(
                base_port, listener,
            ));
        }
        #[cfg(unix)]
        if shard_id == 0
            && let Some(l) = take_unix_listener(base_port)
        {
            let listener = monoio::net::UnixListener::from_std(l)
                .expect("Failed to convert unixsocket into Monoio UnixListener");
            let u_router = router.clone();
            let u_clients = client_registry.clone();
            monoio::spawn(async move {
                unix_accept_loop(listener, u_router, u_clients).await;
            });
        }

        // Background Tiered Storage Offload cycle: run every 20ms
        let offload_router = router.clone();
        monoio::spawn(async move {
            loop {
                monoio::time::sleep(std::time::Duration::from_millis(20)).await;
                if crate::scripting::script_suspended() {
                    continue;
                }
                offload_router.check_auto_tier_local().await;
            }
        });

        // Background Tiered Storage GC & Hole Punching: run every 2s
        let gc_router = router.clone();
        monoio::spawn(async move {
            loop {
                monoio::time::sleep(std::time::Duration::from_secs(2)).await;
                if crate::scripting::script_suspended() {
                    continue;
                }
                gc_router.gc_local();
            }
        });

        // Only with the xdp cargo feature.
        #[cfg(feature = "xdp")]
        {
        // 5. AF_XDP Kernel Bypass Ingress Loop: poll zero-copy Rx ring for packet descriptors
        let xdp_engine = crate::xdp::get_xdp_engine();
        let xdp_db = local_db.clone();
        let xdp_aof = aof_slot.clone();
        let xdp_router = router.clone();
        monoio::spawn(async move {
            let mut frames = Vec::new();
            loop {
                let xsk_opt = xdp_engine.get_socket(shard_port, shard_id as u32);
                let count = xsk_opt
                    .as_ref()
                    .map_or(0, |s| s.rx_burst(&mut frames, 32));
                if count > 0 {
                    for frame in frames.drain(..) {
                        let action = xdp_engine.process_packet(&frame);
                        if (action == crate::xdp::XdpAction::Pass
                            || action == crate::xdp::XdpAction::Redirect)
                            && let Some(cmd_payload) = crate::xdp::extract_transport_payload(&frame)
                        {
                            let mut b_mut = bytes::BytesMut::from(&cmd_payload[..]);
                            if let Ok(Some(cmd)) = crate::resp::parse_command(&mut b_mut) {
                                let target_sid = crate::connection::target_shard_of_cmd(&cmd, xdp_router.num_shards)
                                    .unwrap_or(xdp_router.shard_id);
                                let mut out = Vec::new();
                                if target_sid == xdp_router.shard_id {
                                    let mut db = xdp_db.borrow_mut();
                                    let _ = crate::connection::execute_local_command(
                                        &cmd,
                                        &mut db,
                                        &mut out,
                                        xdp_aof.get().as_deref(),
                                    );
                                } else {
                                    let resp = xdp_router.execute_remote(target_sid, cmd).await;
                                    out.extend_from_slice(&resp);
                                }
                                if !out.is_empty()
                                    && let Some(ref xsk_socket) = xsk_opt
                                {
                                    xsk_socket.tx_burst(&[&out]);
                                }
                            }
                        }
                    }
                } else {
                    // Packets only arrive through the experimental XDP.*
                    // commands; poll rarely while those are disabled.
                    let idle_ms = if crate::resp::experimental_commands_enabled() {
                        5
                    } else {
                        200
                    };
                    monoio::time::sleep(std::time::Duration::from_millis(idle_ms)).await;
                }
            }
        });
        }

        // 4. Spawn background worker to handle incoming cross-shard messages from peer cores
        if cluster_enabled {
            router.restore_slot_states_from_cluster();
        }
        crate::connection::SHARD_CLIENTS.with(|c| *c.borrow_mut() = Some(client_registry.clone()));
        mailbox::spawn_mailbox_worker(
            shard_id,
            num_shards,
            port,
            base_port,
            rx,
            local_db.clone(),
            router.clone(),
            client_registry.clone(),
            aof_slot.clone(),
            pubsub.clone(),
        );

        crate::log_verbose!(
            "[Shard {}/{}] Worker started and listening on {} via {}",
            shard_id,
            num_shards,
            listen_addrs
                .iter()
                .map(|a| a.to_string())
                .collect::<Vec<_>>()
                .join(", "),
            crate::connection::io_driver_name()
        );
        // 4.9 Spawn TLS Accept loop if enabled
        if !tls_listeners.is_empty()
            && let Some(tls_cfg) = tls_config
        {
            // Bit 46 keeps TLS ids apart from both the plain accept loop's
            // `(shard_id << 48) + n` and the adopted-connection range (bit 47).
            let next_tls_client_id = Rc::new(std::cell::Cell::new(
                ((shard_id as u64) << 48) | (1u64 << 46) | 1,
            ));
            for tls_listener in tls_listeners {
            let r = router.clone();
            let reg = client_registry.clone();
            let tls_cfg = tls_cfg.clone();
            let next_tls_client_id = next_tls_client_id.clone();
            monoio::spawn(async move {
                let _listening = crate::shutdown::ListeningSocket::register(
                    std::os::unix::io::AsRawFd::as_raw_fd(&tls_listener),
                );
                loop {
                    let Some(accept_res) = accept_until_shutdown(&tls_listener).await else {
                        break;
                    };
                    match accept_res {
                        Ok((mut stream, client_addr)) => {
                            if !try_admit_new_connection() {
                                monoio::time::sleep(std::time::Duration::from_millis(1)).await;
                                if !try_admit_new_connection_retry() {
                                    drop(stream);
                                    continue;
                                }
                            }
                            let _ = stream.set_nodelay(true);
                            crate::connection::apply_tcp_keepalive(
                                std::os::unix::io::AsRawFd::as_raw_fd(&stream),
                            );
                            let client_id = next_tls_client_id.get();
                            next_tls_client_id.set(client_id + 1);
                            let router_clone = r.clone();
                            let reg_clone = reg.clone();
                            let s_cfg =
                                crate::tls::active_tls_server_config(router_clone.base_port)
                                    .unwrap_or_else(|| tls_cfg.server_config.clone());
                            monoio::spawn(async move {
                                let res = catch_unwind_async(async move {
                                    let mut session = match crate::tls::TlsSession::new(s_cfg) {
                                        Ok(s) => s,
                                        Err(e) => {
                                            crate::log_warning!("[Shard {}] Failed to create TlsSession: {}", shard_id, e);
                                            return;
                                        }
                                    };
                                    match monoio::time::timeout(
                                        TLS_HANDSHAKE_TIMEOUT,
                                        session.handshake_monoio(&mut stream),
                                    )
                                    .await
                                    {
                                        Ok(Ok(())) => {}
                                        Ok(Err(e)) => {
                                            // Like Redis, failed handshakes are verbose: any
                                            // port scanner would flood the log otherwise.
                                            crate::log_verbose!("[Shard {}] TLS handshake error: {}", shard_id, e);
                                            return;
                                        }
                                        Err(_) => {
                                            crate::log_verbose!("[Shard {}] TLS handshake timed out", shard_id);
                                            return;
                                        }
                                    }
                                    let mut transport =
                                        crate::tls::TlsTransport::new(stream, session);
                                    if crate::netsec::protected_mode_denies(
                                        router_clone.base_port,
                                        client_addr.ip(),
                                    ) {
                                        let _ = crate::transport::ClientTransport::write_all(
                                            &mut transport,
                                            crate::netsec::PROTECTED_MODE_DENIED.to_vec(),
                                        )
                                        .await;
                                        return;
                                    }
                                    crate::connection::handle_client(
                                        transport,
                                        client_addr,
                                        client_id,
                                        reg_clone,
                                        router_clone,
                                    )
                                    .await;
                                })
                                .await;
                                if let Err(e) = res {
                                    crate::connection::inc_isolated_panics();
                                    crate::log_warning!(
                                        "Panic isolated in TLS client connection id={}: {}",
                                        client_id,
                                        crate::log::panic_message(&*e)
                                    );
                                }
                            });
                        }
                        Err(e) => {
                            crate::log_warning!("[Shard {}] TLS accept error: {}", shard_id, e);
                        }
                    }
                }
            });
            }
        }

        // 4.95 Spawn Kafka wire-protocol accept loop if `--kafka-port` is enabled
        if !kafka_listeners.is_empty()
            && let Some(kp) = kafka_port
        {
            for kafka_listener in kafka_listeners {
                let r = router.clone();
                monoio::spawn(async move {
                    let _listening = crate::shutdown::ListeningSocket::register(
                        std::os::unix::io::AsRawFd::as_raw_fd(&kafka_listener),
                    );
                    while let Some(res) = accept_until_shutdown(&kafka_listener).await {
                        match res {
                            Ok((stream, client_addr)) => {
                                let router_clone = r.clone();
                                monoio::spawn(async move {
                                    if let Err(payload) = catch_unwind_async(
                                        crate::kafka::handle_kafka_connection(
                                            stream,
                                            router_clone,
                                            client_addr,
                                            kp,
                                        ),
                                    )
                                    .await
                                    {
                                        crate::log_warning!(
                                            "[Shard {}] Kafka connection panicked: {}",
                                            shard_id,
                                            crate::log::panic_message(&payload)
                                        );
                                    }
                                });
                            }
                            Err(e) => {
                                if accept_error_ends_listener(&e) {
                                    break;
                                }
                                crate::log_warning!(
                                    "[Shard {}] Kafka accept error: {}",
                                    shard_id,
                                    e
                                );
                            }
                        }
                    }
                });
            }
        }

        // 5. Accept loops: one per bound address, sharing the client id sequence.
        let next_client_id = Rc::new(std::cell::Cell::new(((shard_id as u64) << 48) + 1));
        let mut listeners = listeners.into_iter();
        let primary = listeners.next().expect("bind_all returns at least one listener");
        for extra in listeners {
            monoio::spawn(accept_loop(
                extra,
                next_client_id.clone(),
                router.clone(),
                client_registry.clone(),
                shard_id,
                num_shards,
                cluster_enabled,
            ));
        }
        let primary_accept = monoio::spawn(accept_loop(
            primary,
            next_client_id,
            router.clone(),
            client_registry.clone(),
            shard_id,
            num_shards,
            cluster_enabled,
        ));

        // The loaded dataset replaces the empty one this shard served
        // `-LOADING` from meanwhile.
        if let Some(rx) = pending_load {
            finish_startup_load(
                rx,
                &router,
                &aof_config,
                &aof_slot,
                shard_id,
                num_shards,
                base_port,
                shard_port,
            )
            .await;
        }

        // 4. Background Cluster Bus & Gossip Engine (on Shard 0), cluster mode only.
        if shard_id == 0 && cluster_enabled {
            let (pub_tx, pub_rx) = flume::bounded::<(bool, bytes::Bytes, bytes::Bytes)>(4096);
            *crate::cluster::get_cluster_hub(port).pubsub_deliver.write() = Some(pub_tx);
            let pub_router = router.clone();
            monoio::spawn(async move {
                while let Ok((is_shard, channel, message)) = pub_rx.recv_async().await {
                    if is_shard {
                        let _ = pub_router.spublish(channel, message).await;
                    } else {
                        let _ = pub_router.publish(channel, message).await;
                    }
                }
            });
            crate::cluster::start_cluster_bus(port);
        }

        // Redis's readiness line (log scrapers, supervisors and the Redis
        // test harness wait for it), once every shard of this server is up.
        {
            static READY: std::sync::LazyLock<parking_lot::Mutex<std::collections::HashMap<u16, usize>>> =
                std::sync::LazyLock::new(Default::default);
            let mut ready = READY.lock();
            let n = ready.entry(base_port).or_insert(0);
            *n += 1;
            if *n == num_shards {
                ready.remove(&base_port);
                router.calibrate_real_memory();
                crate::log_notice!("Ready to accept connections tcp");
                let _ = crate::shutdown::sd_notify("READY=1\n");
            }
        }

        // 4.75 `replicaof` from the config file: start syncing once the
        // shards are up, as if REPLICAOF had been sent.
        if shard_id == 0
            && let Some((host, mport)) = crate::replication::take_startup_replicaof(base_port)
        {
            crate::replication::start_replica_sync(router.base_port, host, mport, (*router).clone());
        }

        // 4.76 A cluster master that lost all its slots to a newer master
        // (failed over while it was down) replicates that master.
        if shard_id == 0 && cluster_enabled {
            let r = router.clone();
            monoio::spawn(async move {
                let hub = crate::cluster::get_cluster_hub(r.base_port);
                while !crate::shutdown::is_shutting_down() {
                    monoio::time::sleep(std::time::Duration::from_millis(100)).await;
                    for ev in hub.take_switch_master_events() {
                        r.publish(
                            bytes::Bytes::from_static(b"+switch-master"),
                            bytes::Bytes::from(ev),
                        )
                        .await;
                    }
                    let Some((host, mport)) = hub.take_follow() else {
                        continue;
                    };
                    let repl = crate::replication::get_replication_hub(r.base_port);
                    if !repl.is_replicating_from(&host, mport) {
                        crate::log_notice!("Cluster: replicating my new master {}:{}", host, mport);
                        crate::replication::start_replica_sync(r.base_port, host, mport, (*r).clone());
                    }
                }
            });
        }

        // 4.8 `save <secs> <changes>` schedule (Redis serverCron).
        if shard_id == 0 {
            let r = router.clone();
            // Counts start now: data loaded at startup is not "changes".
            crate::snapshot::state(r.base_port);
            // The AOF as loaded is the base automatic rewrites grow from.
            let rewrite_state = crate::snapshot::aof_rewrite_state(r.base_port);
            if r.aof().is_some() {
                rewrite_state.set_base_size(crate::aof::aof_files_size(&r.db_dir, r.num_shards));
            }
            monoio::spawn(async move {
                let mut tick: u64 = 0;
                while !crate::shutdown::is_shutting_down() {
                    monoio::time::sleep(std::time::Duration::from_millis(100)).await;
                    tick += 1;
                    if tick.is_multiple_of(10) {
                        crate::replication::get_replication_hub(r.base_port).release_idle_backlog();
                    }
                    let snap = crate::snapshot::state(r.base_port);
                    // `in_progress` too: a save releases `is_saving` just
                    // before it records what it covered.
                    if r.is_saving.load(Ordering::SeqCst)
                        || snap.in_progress()
                        || rewrite_state.in_progress()
                    {
                        continue;
                    }
                    let now = crate::snapshot::unix_now();
                    let points = crate::config::save_points(r.base_port);
                    if !points.is_empty() && snap.save_due(&points, now) {
                        crate::log_notice!(
                            "{} changes in {} seconds. Saving...",
                            snap.changes_since_last_save(),
                            now.saturating_sub(snap.last_save_unix())
                        );
                        let _ = r.bgsave().await;
                        continue;
                    }
                    // `auto-aof-rewrite-*`, checked once a second (it stats
                    // every shard's file).
                    // Per check: CONFIG SET appendonly turns AOF on and off.
                    if r.aof().is_some()
                        && tick.is_multiple_of(10)
                        && !rewrite_state.auto_rewrite_limited(now)
                    {
                        let cfg = crate::aof::auto_rewrite_config(r.base_port);
                        if let Some(growth) = crate::aof::auto_rewrite_due(
                            cfg.percentage.load(Ordering::Relaxed),
                            cfg.min_size.load(Ordering::Relaxed),
                            crate::aof::aof_files_size(&r.db_dir, r.num_shards),
                            rewrite_state.base_size(),
                        ) {
                            crate::log_notice!(
                                "Starting automatic rewriting of AOF on {}% growth",
                                growth
                            );
                            let _ = r.bgrewriteaof().await;
                        }
                    }
                }
            });
        }

        // 4.9 SIGTERM/SIGINT: save like a plain SHUTDOWN, and stay up if that
        // fails (Redis logs "can't exit" and keeps serving).
        if shard_id == 0 {
            let r = router.clone();
            monoio::spawn(async move {
                while !crate::shutdown::is_shutting_down() {
                    monoio::time::sleep(std::time::Duration::from_millis(50)).await;
                    if crate::tls::take_reload_request() {
                        crate::tls::reload_all_tls_runtimes();
                    }
                    // A SHUTDOWN that completed meanwhile is already exiting:
                    // a signal arriving now must not wait for replicas and
                    // save again (it moved the offset the first save wrote).
                    if crate::shutdown::is_shutting_down() {
                        break;
                    }
                    // Nor while a SHUTDOWN is under way: the signal waits,
                    // and takes effect if that one fails or is aborted.
                    if crate::shutdown::shutdown_command_running() {
                        continue;
                    }
                    if !crate::shutdown::take_shutdown_signal() {
                        continue;
                    }
                    crate::log_warning!(
                        "Received {} scheduling shutdown...",
                        crate::shutdown::last_shutdown_signal_name()
                    );
                    if !crate::replication::wait_replicas_before_shutdown(r.base_port, r.num_shards).await {
                        continue;
                    }
                    if crate::aof::aof_enabling(r.base_port) {
                        crate::log_warning!(
                            "Writing initial AOF, can't exit. Send the signal again once it is written, or use SHUTDOWN FORCE."
                        );
                        continue;
                    }
                    match r.save_before_shutdown(None, 0).await {
                        Ok(()) => crate::shutdown::request_shutdown(),
                        Err(e) => crate::log_warning!(
                            "Error trying to save the DB, can't exit: {}. Fix the problem and send the signal again, or use SHUTDOWN NOSAVE.",
                            e
                        ),
                    }
                }
            });
        }

        // Until shutdown.
        let _ = primary_accept.await;

        // 6. Drain, then sync the AOF for the last time.
        drain_clients(&client_registry).await;
        if shard_id == 0 {
            crate::timeseries::flush_all_active_to_wal(base_port);
            crate::observability::flush_obs_wal(base_port);
        }
        crate::shutdown::mark_shard_drained();
        let deadline = std::time::Instant::now() + crate::shutdown::SHARD_BARRIER_TIMEOUT;
        while !crate::shutdown::all_shards_drained(num_shards)
            && std::time::Instant::now() < deadline
        {
            monoio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        if let Some(aof) = aof_slot.get() {
            let _ = crate::aof::AofWriter::sync_durable(&aof).await;
        }
    });
}

/// Turns shard `shard_id`'s AOF on or off at runtime (`CONFIG SET
/// appendonly`). On: a writer appending to an incremental file goes into
/// the slot (any old AOF of this shard is removed first: it is stale, and
/// must not be loaded if the server stops before the initial rewrite puts
/// a complete one in its place). Off: what was appended is made durable
/// and the writer leaves the slot. Doing what is already done is a no-op.
pub(crate) async fn set_shard_appendonly(
    slot: &crate::aof::AofSlot,
    dir: &std::path::Path,
    shard_id: usize,
    base_port: u16,
    on: bool,
) -> Result<(), String> {
    if on == slot.is_on() {
        return Ok(());
    }
    if on {
        crate::aof::drop_shard_aof(dir, shard_id)
            .map_err(|e| format!("shard {shard_id}: removing the stale AOF: {e}"))?;
        let target = crate::aof::shard_aof_path(dir, shard_id);
        let incr = crate::aof::shard_aof_incr_path(dir, shard_id);
        let mut w = crate::aof::AofWriter::open_incremental(target, incr)
            .await
            .map_err(|e| format!("shard {shard_id}: opening the AOF: {e}"))?;
        w.set_progress(crate::aof::aof_progress(base_port, shard_id));
        w.count_buffers_in(crate::tiering::get_tier_stats(base_port));
        let writer = Rc::new(RefCell::new(w));
        slot.set(Some(writer.clone()));
        spawn_aof_flusher(slot.clone(), writer, base_port);
    } else if let Some(writer) = slot.get() {
        // Out of the slot first: nothing appends any more, and a WAITAOF
        // waiting for this AOF fails rather than counting the final fsync.
        slot.set(None);
        let _ = crate::aof::AofWriter::write_through(&writer).await;
        let _ = crate::aof::AofWriter::sync_durable(&writer).await;
    }
    Ok(())
}

/// Starts the task that writes `writer`'s buffer every 5 ms (and fsyncs it
/// every second under `appendfsync everysec`) for as long as it is the
/// writer in `slot`.
pub(crate) fn spawn_aof_flusher(
    slot: crate::aof::AofSlot,
    writer: Rc<RefCell<crate::aof::AofWriter>>,
    base_port: u16,
) {
    let fsync_every_sec = crate::aof::fsync_every_sec_flag(base_port);
    monoio::spawn(async move {
        let mut ticker = 0u64;
        while slot.holds(&writer) {
            monoio::time::sleep(std::time::Duration::from_millis(5)).await;
            // Not under appendfsync always (whose fsync path writes chunks
            // asynchronously): a plain write, so replies' write-through
            // never waits on an in-flight chunk.
            if !crate::aof::appendfsync_is_always(base_port)
                && writer.borrow_mut().write_pending_sync().unwrap_or(false)
            {
                ticker += 1;
                if ticker.is_multiple_of(200) && fsync_every_sec.load(Ordering::Relaxed) {
                    everysec_fsync(&writer).await;
                }
                continue;
            }
            let flush_chunk = writer.borrow_mut().take_flush_chunk();
            if let Some((file, chunk, offset)) = flush_chunk {
                let (res, returned_chunk) = file.write_all_at(chunk, offset).await;
                writer
                    .borrow_mut()
                    .chunk_written(&res, returned_chunk, offset);
            }
            ticker += 1;
            if ticker.is_multiple_of(200) && fsync_every_sec.load(Ordering::Relaxed) {
                everysec_fsync(&writer).await;
            }
        }
    });
}

/// Deletes this shard's keys in slots the cluster says this master lost
/// to a newer claim (see `ClusterHub::take_slot_purges`), propagated to
/// replicas and the AOF like any delete. A slot this node owns again by
/// now is left alone.
fn purge_lost_slots(
    router: &crate::router::Router,
    db: &Rc<RefCell<crate::shard::ShardDb>>,
    base_port: u16,
    shard_id: usize,
) {
    if !crate::cluster::has_active_cluster(base_port) {
        return;
    }
    let hub = crate::cluster::get_cluster_hub(base_port);
    for slot in hub.take_slot_purges(shard_id) {
        if hub.owns_slot(slot) {
            continue;
        }
        let mut deleted = 0usize;
        loop {
            let keys = db.borrow_mut().get_keys_in_slot(slot, 1000);
            if keys.is_empty() {
                break;
            }
            for k in keys {
                deleted += usize::from(router.del_local(k));
            }
        }
        if deleted > 0 {
            crate::log_notice!(
                "Cluster: deleted {} keys of slot {}, now served by another node",
                deleted,
                slot
            );
        }
    }
}

/// The `appendfsync everysec` fsync: makes what is written so far durable
/// and records it, for WAITAOF.
async fn everysec_fsync(aof: &Rc<RefCell<crate::aof::AofWriter>>) {
    if crate::aof::should_skip_fsync_for_rewrite() {
        return;
    }
    let (file, upto) = {
        let w = aof.borrow();
        (w.get_file(), w.written_total())
    };
    if let Some(file) = file {
        let t0 = std::time::Instant::now();
        let ok = file.sync_data().await.is_ok();
        crate::aof::record_aof_fsync_us(t0.elapsed().as_micros() as u64);
        if ok {
            let w = aof.borrow();
            // Not if a rewrite swapped in another file meanwhile: this fsync
            // covered the old one, and the new one's last bytes may not be
            // synced yet (the next fsync covers them).
            if w.is_current_file(&file) {
                w.mark_fsynced(upto);
            }
        }
    }
}

/// A TLS client must finish its handshake within this time, so idle or
/// stalled sockets cannot pile up before they are ever counted as clients.
const TLS_HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Stops reading from this shard's clients and waits for them to finish.
///
/// `shutdown(SHUT_RD)` makes an idle client's pending read return EOF right
/// away, while a client in the middle of a command still runs it to the end
/// and writes the reply before its next read sees EOF. Repeated each round so
/// connections adopted from another shard meanwhile are drained too. Clients
/// that never get back to reading (blocked commands) are dropped at the
/// timeout.
async fn drain_clients(
    client_registry: &Rc<RefCell<hashbrown::HashMap<u64, crate::connection::ClientInfo>>>,
) {
    let deadline = std::time::Instant::now() + crate::shutdown::CLIENT_DRAIN_TIMEOUT;
    loop {
        let fds: Vec<_> = client_registry
            .borrow()
            .values()
            .map(|c| c.raw_fd)
            .collect();
        if fds.is_empty() || std::time::Instant::now() >= deadline {
            return;
        }
        for fd in fds {
            // SAFETY: shutdown(2) takes no pointers. The fds were collected from this
            // shard's registry with no await since, and the connection removes its registry entry (ClientCleanup / PubsubCleanup) before its socket is closed, so the fd is not a reused number.
            unsafe { libc::shutdown(fd, libc::SHUT_RD) };
        }
        monoio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// How often a listener waiting for a client re-checks for shutdown.
const ACCEPT_SHUTDOWN_POLL: std::time::Duration = std::time::Duration::from_millis(200);

type Accepted = std::io::Result<(monoio::net::TcpStream, std::net::SocketAddr)>;

/// Whether an accept error means the listening socket is unusable (shut
/// down, closed or not a listener): accepting again fails the same way at
/// once, so the accept loop must end rather than retry.
fn accept_error_ends_listener(e: &std::io::Error) -> bool {
    matches!(
        e.raw_os_error(),
        Some(libc::EINVAL | libc::EBADF | libc::ENOTSOCK)
    )
}

/// Waits for the next client on `listener`, or `None` once shutdown starts.
async fn accept_until_shutdown(listener: &monoio::net::TcpListener) -> Option<Accepted> {
    accept_polling(
        listener,
        ACCEPT_SHUTDOWN_POLL,
        crate::shutdown::is_shutting_down,
    )
    .await
}

/// Waits for the next client on `listener`, checking `stop` every `poll`.
///
/// The accept op is kept alive across those checks rather than wrapped in a
/// fresh `timeout(.., listener.accept())` each time: dropping an in-flight
/// io_uring accept only requests cancellation, and if the kernel has already
/// accepted a connection by then, monoio discards the completion. The
/// connection stays established, with its fd leaked and its requests unread,
/// and the client hangs on its first command.
async fn accept_polling(
    listener: &monoio::net::TcpListener,
    poll: std::time::Duration,
    stop: fn() -> bool,
) -> Option<Accepted> {
    let mut accept = std::pin::pin!(listener.accept());
    loop {
        if stop() {
            return None;
        }
        if let Ok(res) = monoio::time::timeout(poll, accept.as_mut()).await {
            return Some(res);
        }
    }
}

/// Accepts plain-TCP clients on one listener until shutdown.
async fn accept_loop(
    listener: monoio::net::TcpListener,
    next_client_id: Rc<std::cell::Cell<u64>>,
    router: Rc<Router>,
    client_registry: Rc<RefCell<hashbrown::HashMap<u64, crate::connection::ClientInfo>>>,
    shard_id: usize,
    num_shards: usize,
    cluster_enabled: bool,
) {
    let _listening = crate::shutdown::ListeningSocket::register(
        std::os::unix::io::AsRawFd::as_raw_fd(&listener),
    );
    loop {
        let Some(accept_res) = accept_until_shutdown(&listener).await else {
            break;
        };
        match accept_res {
            Ok((stream, client_addr)) => {
                if !try_admit_new_connection() {
                    // Brief backpressure so connection storms don't starve
                    // active connections; if the per-second budget is still
                    // exhausted after the grace delay, reject cleanly.
                    monoio::time::sleep(std::time::Duration::from_millis(1)).await;
                    if !try_admit_new_connection_retry() {
                        let raw_fd = std::os::unix::io::AsRawFd::as_raw_fd(&stream);
                        let msg = b"-ERR max new connections per second exceeded\r\n";
                        // SAFETY: `msg` is a 'static byte slice and `raw_fd` is
                        // `stream`'s open socket (dropped right below).
                        unsafe {
                            libc::send(
                                raw_fd,
                                msg.as_ptr() as *const libc::c_void,
                                msg.len(),
                                libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                            );
                        }
                        drop(stream);
                        continue;
                    }
                }
                let raw_fd = std::os::unix::io::AsRawFd::as_raw_fd(&stream);
                if crate::netsec::protected_mode_denies(router.base_port, client_addr.ip()) {
                    let msg = crate::netsec::PROTECTED_MODE_DENIED;
                    // SAFETY: `msg` is a 'static byte slice and the length matches; `raw_fd` is
                    // `stream`'s socket, which is still open (dropped below).
                    unsafe {
                        libc::send(
                            raw_fd,
                            msg.as_ptr() as *const libc::c_void,
                            msg.len(),
                            libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                        );
                    }
                    drop(stream);
                    continue;
                }
                let _ = stream.set_nodelay(true);
                crate::connection::apply_tcp_keepalive(raw_fd);
                // SAFETY: `yes` is a live c_int and optlen is its size; `raw_fd` belongs to
                // `stream`, which is alive here (`TCP_NODELAY` was already set via `set_nodelay`).
                unsafe {
                    let yes: libc::c_int = 1;
                    libc::setsockopt(
                        raw_fd,
                        libc::IPPROTO_TCP,
                        libc::TCP_QUICKACK,
                        &yes as *const _ as *const libc::c_void,
                        std::mem::size_of_val(&yes) as libc::socklen_t,
                    );
                }
                let r = router.clone();
                let client_id = next_client_id.get();
                next_client_id.set(client_id + 1);
                let reg = client_registry.clone();

                // SO_REUSEPORT picked this shard by hashing the 4-tuple,
                // which is badly uneven (see crate::conn_balance). If we
                // already hold more connections than the least loaded
                // shard, hand this one over instead of compounding the
                // imbalance.
                //
                // Cluster mode is exempt: there each shard binds its own
                // port (base_port + shard_id) and the client picks the
                // shard on purpose to reach the slots it owns. Moving the
                // connection elsewhere would answer from the wrong shard
                // and break MOVED redirection. It also has nothing to fix,
                // since the distribution is client-chosen, not hashed.
                let owner = if cluster_enabled {
                    crate::conn_balance::register_conn(shard_id);
                    shard_id
                } else {
                    crate::conn_balance::claim_owner(shard_id, num_shards)
                };
                if owner != shard_id {
                    // claim_owner already reserved the target's slot, so
                    // the target must not register again on arrival; it
                    // only unregisters when the connection ends.
                    //
                    // Release the fd without closing it; the target shard
                    // adopts it. into_raw_fd consumes the stream so no Drop
                    // runs and the fd stays valid.
                    let fd = std::os::unix::io::IntoRawFd::into_raw_fd(stream);
                    let handed = router.senders[owner]
                        .send(ShardMessage::AdoptConnection {
                            fd,
                            peer: client_addr,
                        })
                        .is_ok();
                    if !handed {
                        // Target mailbox is gone; we still own the fd, so
                        // close it rather than leak it, and give back the
                        // slot that was reserved for it.
                        crate::conn_balance::unregister_conn(owner);
                        // SAFETY: The message (and with it the fd) was not handed over, so we still
                        // own the fd from into_raw_fd and close it exactly once.
                        unsafe { libc::close(fd) };
                    }
                } else {
                    monoio::spawn(async move {
                        let res = catch_unwind_async(async move {
                            handle_connection(stream, client_addr, client_id, reg, r).await;
                        })
                        .await;
                        crate::conn_balance::unregister_conn(shard_id);
                        if let Err(e) = res {
                            crate::connection::inc_isolated_panics();
                            crate::log_warning!(
                                "Panic isolated in client connection id={}: {}",
                                client_id,
                                crate::log::panic_message(&*e)
                            );
                        }
                    });
                }
            }
            Err(e) => {
                if crate::shutdown::is_shutting_down() {
                    break;
                }
                // The listening socket is unusable (shut down or not a
                // listener any more): accepting again fails the same way at
                // once, a spin that logged millions of lines in CI. SHUTDOWN
                // shuts the listeners down (`stop_listening`) before the
                // shutdown flag is set, while it saves: end quietly then.
                if accept_error_ends_listener(&e) {
                    if !crate::shutdown::shutdown_command_running() {
                        crate::log_warning!(
                            "[Shard {}] Accept error: {}; this shard stops accepting connections",
                            shard_id,
                            e
                        );
                    }
                    break;
                }
                // Out of fds or memory (EMFILE, ENFILE, ENOBUFS, ...): wait
                // a little for some to be released, as Redis does, and log
                // at most once a second.
                static LOG_LIMIT: crate::log::RateLimit = crate::log::RateLimit::new();
                if LOG_LIMIT.allow(std::time::Duration::from_secs(1)) {
                    crate::log_warning!("[Shard {}] Accept error: {}", shard_id, e);
                }
                monoio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }
    }
}

/// After a run of mailbox messages: writes the AOF bytes they appended to
/// the kernel (not under `appendfsync always`, which syncs its own way), so
/// connections waiting to reply to those writes (`Router::write_aof_through`)
/// see them written without sending this shard a message.
#[inline]
fn aof_write_after_mailbox(
    aof: &Option<std::rc::Rc<std::cell::RefCell<crate::aof::AofWriter>>>,
    base_port: u16,
) {
    if let Some(aof) = aof
        && aof.borrow().has_pending()
        && !crate::aof::appendfsync_is_always(base_port)
    {
        let _ = aof.borrow_mut().write_pending_sync();
    }
}

#[cfg(unix)]
static UNIX_LISTENERS: parking_lot::Mutex<
    Option<std::collections::HashMap<u16, std::os::unix::net::UnixListener>>,
> = parking_lot::Mutex::new(None);

#[cfg(unix)]
static UNIX_SOCKET_PATHS: parking_lot::Mutex<
    Option<std::collections::HashMap<u16, std::path::PathBuf>>,
> = parking_lot::Mutex::new(None);

/// Binds a Unix domain socket listener for `port` at `path`, applying octal
/// `perm` when non-zero. Removes a stale socket file at `path` first.
#[cfg(unix)]
pub fn bind_unix_listener(port: u16, path: &std::path::Path, perm: u32) -> std::io::Result<()> {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if meta.file_type().is_socket() {
            let _ = std::fs::remove_file(path);
        } else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("{} exists and is not a socket", path.display()),
            ));
        }
    }
    let listener = match std::os::unix::net::UnixListener::bind(path) {
        Ok(l) => l,
        #[cfg(target_os = "linux")]
        Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => {
            // Linux `sockaddr_un.sun_path` is 108 bytes; when the full path is
            // longer (e.g. deep worktree/container paths), bind through the
            // open parent directory fd without changing process cwd.
            if let (Some(parent), Some(file_name)) = (path.parent(), path.file_name()) {
                let dir_fd = std::fs::File::open(parent)?;
                let via_fd = std::path::PathBuf::from(format!(
                    "/proc/self/fd/{}",
                    std::os::unix::io::AsRawFd::as_raw_fd(&dir_fd)
                ))
                .join(file_name);
                std::os::unix::net::UnixListener::bind(&via_fd)?
            } else {
                return Err(e);
            }
        }
        Err(e) => return Err(e),
    };
    listener.set_nonblocking(true)?;
    if perm != 0 {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(perm))?;
    }
    UNIX_LISTENERS
        .lock()
        .get_or_insert_with(Default::default)
        .insert(port, listener);
    UNIX_SOCKET_PATHS
        .lock()
        .get_or_insert_with(Default::default)
        .insert(port, path.to_path_buf());
    Ok(())
}

#[cfg(unix)]
fn take_unix_listener(port: u16) -> Option<std::os::unix::net::UnixListener> {
    UNIX_LISTENERS.lock().as_mut()?.remove(&port)
}

/// Removes the bound Unix socket file for `port` during shutdown.
#[cfg(unix)]
pub fn cleanup_unix_socket(port: u16) {
    if let Some(path) = UNIX_SOCKET_PATHS
        .lock()
        .as_mut()
        .and_then(|m| m.remove(&port))
    {
        let _ = std::fs::remove_file(path);
    }
}

#[cfg(unix)]
async fn unix_accept_loop(
    listener: monoio::net::UnixListener,
    router: Rc<Router>,
    client_registry: Rc<RefCell<hashbrown::HashMap<u64, crate::connection::ClientInfo>>>,
) {
    use std::os::unix::io::{AsRawFd, IntoRawFd};
    let _listening = crate::shutdown::ListeningSocket::register(listener.as_raw_fd());
    // Disjoint ID namespace (`1 << 45`) so Unix socket clients never collide with Shard 0 TCP IDs.
    let mut next_client_id: u64 = (1u64 << 45) | 1;
    let mut rr_shard: usize = 0;
    loop {
        if crate::shutdown::is_shutting_down() {
            break;
        }
        let Ok((stream, _)) = listener.accept().await else {
            if crate::shutdown::is_shutting_down() {
                break;
            }
            monoio::time::sleep(std::time::Duration::from_millis(20)).await;
            continue;
        };
        let target_shard = if router.num_shards > 1 {
            let s = rr_shard % router.num_shards;
            rr_shard = rr_shard.wrapping_add(1);
            s
        } else {
            0
        };
        if target_shard != router.shard_id {
            crate::conn_balance::register_conn(target_shard);
            let fd = stream.into_raw_fd();
            if router.senders[target_shard]
                .send(ShardMessage::AdoptUnixConnection { fd })
                .is_err()
            {
                crate::conn_balance::unregister_conn(target_shard);
                // SAFETY: `fd` was not handed off because send failed.
                unsafe {
                    libc::close(fd);
                }
            }
            continue;
        }
        let client_id = next_client_id;
        next_client_id = next_client_id.wrapping_add(1);
        let r = router.clone();
        let reg = client_registry.clone();
        crate::conn_balance::register_conn(router.shard_id);
        let owner_shard = r.shard_id;
        monoio::spawn(async move {
            let res = catch_unwind_async(async move {
                crate::connection::handle_unix_connection(stream, client_id, reg, r).await;
            })
            .await;
            crate::conn_balance::unregister_conn(owner_shard);
            if let Err(e) = res {
                crate::connection::inc_isolated_panics();
                crate::log_warning!(
                    "Panic isolated in unix connection id={}: {}",
                    client_id,
                    crate::log::panic_message(&*e)
                );
            }
        });
    }
}

/// Shard messages that don't read or change the shard's data, so they run
/// even while a script on the shard is suspended past its time limit.
fn runs_while_script_suspended(msg: &ShardMessage) -> bool {
    matches!(
        msg,
        ShardMessage::AdoptConnection { .. }
            | ShardMessage::AdoptKafkaConnection { .. }
            | ShardMessage::AdoptUnixConnection { .. }
            | ShardMessage::ClientList { .. }
            | ShardMessage::SetSlotState { .. }
            | ShardMessage::SetSlotOwner { .. }
            | ShardMessage::SlotBarrier { .. }
            | ShardMessage::FlushCommandStats { .. }
            | ShardMessage::ResetCommandStats { .. }
            | ShardMessage::KillRevokedSubscribers { .. }
            | ShardMessage::Publish { .. }
            | ShardMessage::Spublish { .. }
            | ShardMessage::Ssubscribe { .. }
            | ShardMessage::Sunsubscribe { .. }
            | ShardMessage::PubsubChannels { .. }
            | ShardMessage::PubsubShardchannels { .. }
            | ShardMessage::PubsubNumsub { .. }
            | ShardMessage::PubsubShardnumsub { .. }
            | ShardMessage::PubsubNumpat { .. }
            | ShardMessage::PubsubClientIds { .. }
            | ShardMessage::RemoveClientPubSub { .. }
    )
}

#[cfg(test)]
mod tests {
    /// rdb_last_load_keys_loaded is kept per server (base port): servers in
    /// one process (a master and its replica in tests) don't share it.
    #[test]
    fn test_rdb_last_load_keys_loaded_is_per_server() {
        let (a, b) = (61_001, 61_002);
        assert_eq!(super::rdb_last_load_keys_loaded(a), 0);
        super::set_rdb_last_load_keys_loaded(a, 7);
        super::set_rdb_last_load_keys_loaded(b, 3);
        assert_eq!(super::rdb_last_load_keys_loaded(a), 7);
        assert_eq!(super::rdb_last_load_keys_loaded(b), 3);
        super::set_rdb_last_load_keys_loaded(a, 0);
        assert_eq!(super::rdb_last_load_keys_loaded(a), 0);
    }

    use super::*;

    /// A listener that was shut down (what SHUTDOWN's `stop_listening`
    /// does) fails every accept at once: the accept loop must end, not retry.
    /// Running out of fds is transient and must be retried.
    #[test]
    fn test_accept_error_ends_listener_on_a_shut_down_listener() {
        use std::os::fd::AsRawFd;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        assert_eq!(
            // SAFETY: the fd is the listener's own, open for this whole call.
            unsafe { libc::shutdown(listener.as_raw_fd(), libc::SHUT_RDWR) },
            0
        );
        let e = listener.accept().unwrap_err();
        assert!(accept_error_ends_listener(&e), "{e:?}");
        for transient in [libc::EMFILE, libc::ENFILE, libc::ENOBUFS, libc::ENOMEM] {
            let e = std::io::Error::from_raw_os_error(transient);
            assert!(!accept_error_ends_listener(&e), "{e:?}");
        }
    }

    /// `LoadedDb` is `Send` on the grounds that every `ShardDb` field but
    /// `tier_manager` is. The pattern is exhaustive, so a new field fails to
    /// compile here until it is checked too.
    #[test]
    fn loaded_db_fields_are_send() {
        fn send<T: Send>(_: &T) {}
        let ShardDb {
            table,
            current_db,
            tables,
            port,
            shard_id,
            tier_manager: _,
            vector_indexes,
            semantic_caches,
            agent_memories,
            llm_quotas,
            agent_checkpoints,
            agent_tools,
            crdt_store,
            json_store,
            probabilistic_store,
            sticky_keys,
            replica_local_keys,
            search_indices,
        } = ShardDb::new(1).with_shard(0);
        send(&table);
        send(&current_db);
        send(&tables);
        send(&port);
        send(&shard_id);
        send(&vector_indexes);
        send(&semantic_caches);
        send(&agent_memories);
        send(&llm_quotas);
        send(&agent_checkpoints);
        send(&agent_tools);
        send(&crdt_store);
        send(&json_store);
        send(&probabilistic_store);
        send(&sticky_keys);
        send(&replica_local_keys);
        send(&search_indices);
    }

    /// Turning a shard's AOF on puts an incremental writer in the slot and
    /// removes a stale AOF (it must not be loaded before the initial
    /// rewrite replaces it); turning it off empties the slot after making
    /// what was appended durable. Repeating either is a no-op.
    #[test]
    fn test_set_shard_appendonly_swaps_the_writer() {
        let dir = std::env::temp_dir().join(format!("rudis-setaof-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("appendonly-0.aof"), b"stale").unwrap();
        let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let slot = crate::aof::AofSlot::default();
            set_shard_appendonly(&slot, &dir, 0, 41901, true)
                .await
                .unwrap();
            let w = slot.get().expect("on");
            assert!(w.borrow().is_incremental());
            assert!(!dir.join("appendonly-0.aof").exists(), "stale AOF kept");
            assert!(dir.join("appendonly-0.aof.incr").exists());
            set_shard_appendonly(&slot, &dir, 0, 41901, true)
                .await
                .unwrap();
            assert!(slot.holds(&w), "a second on replaced the writer");
            w.borrow_mut().append(b"*1\r\n$4\r\nPING\r\n");
            set_shard_appendonly(&slot, &dir, 0, 41901, false)
                .await
                .unwrap();
            assert!(!slot.is_on());
            assert_eq!(
                std::fs::read(dir.join("appendonly-0.aof.incr")).unwrap(),
                b"*1\r\n$4\r\nPING\r\n"
            );
            set_shard_appendonly(&slot, &dir, 0, 41901, false)
                .await
                .unwrap();
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_shard_thread_stack_size_supports_deep_frames() {
        const { assert!(SHARD_THREAD_STACK_SIZE >= 16 * 1024 * 1024) };
        // A frame far larger than the 2 MiB std default must fit.
        let h = std::thread::Builder::new()
            .stack_size(SHARD_THREAD_STACK_SIZE)
            .spawn(|| {
                let buf = [7u8; 8 * 1024 * 1024];
                std::hint::black_box(&buf)[buf.len() - 1]
            })
            .expect("spawn");
        assert_eq!(h.join().unwrap(), 7);
    }

    #[test]
    fn test_dead_shard_is_fatal_unless_shutting_down() {
        let _guard = crate::shutdown::TEST_LOCK.lock();
        crate::shutdown::reset_shutdown();
        let err = supervise_shard(3, || panic!("boom")).unwrap_err();
        assert!(err.contains("shard 3 panicked: boom"), "{err}");
        let err = supervise_shard(1, || {}).unwrap_err();
        assert!(err.contains("shard 1 stopped"), "{err}");
        crate::shutdown::request_shutdown();
        assert_eq!(supervise_shard(1, || {}), Ok(()));
        // A panic during shutdown is still reported.
        assert!(supervise_shard(2, || panic!("late")).is_err());
        crate::shutdown::reset_shutdown();
    }

    #[monoio::test]
    async fn test_catch_unwind_async_catches_panic() {
        let fut = catch_unwind_async(async {
            panic!("deliberate panic for test");
        });
        let res = fut.await;
        assert!(res.is_err());
    }

    #[monoio::test]
    async fn test_catch_unwind_async_success() {
        let fut = catch_unwind_async(async { 42 });
        let res = fut.await;
        assert_eq!(res.unwrap(), 42);
    }

    /// With a poll interval far shorter than a connect, nearly every accept
    /// races its timeout. Dropping the accept on each tick lost a connection
    /// within the first ~100 here; every client must get its byte.
    #[test]
    fn test_accept_polling_never_loses_a_connection() {
        const CONNS: usize = 2000;
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let addr = std_listener.local_addr().unwrap();
        let client = std::thread::spawn(move || {
            use std::io::Read;
            for i in 0..CONNS {
                let mut c = std::net::TcpStream::connect(addr).unwrap();
                c.set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let mut b = [0u8; 1];
                if let Err(e) = c.read_exact(&mut b) {
                    panic!("connection {i} was accepted but never served: {e}");
                }
            }
        });
        let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
            .enable_timer()
            .build()
            .unwrap();
        rt.block_on(async move {
            use monoio::io::AsyncWriteRentExt;
            let listener = monoio::net::TcpListener::from_std(std_listener).unwrap();
            // Bounded, so a lost connection fails via the client's panic
            // instead of leaving this loop waiting for it forever.
            let _ = monoio::time::timeout(std::time::Duration::from_secs(10), async {
                for _ in 0..CONNS {
                    let (mut stream, _) =
                        accept_polling(&listener, std::time::Duration::from_micros(10), || false)
                            .await
                            .unwrap()
                            .unwrap();
                    stream.write_all(b"y").await.0.unwrap();
                }
            })
            .await;
        });
        client.join().unwrap();
    }

    #[test]
    fn test_sadd_compact_resp_encoding() {
        assert_eq!(crate::shard::CompactResp::INT_1.as_slice(), b":1\r\n");
        assert_eq!(crate::shard::CompactResp::INT_0.as_slice(), b":0\r\n");
        assert_eq!(
            crate::shard::CompactResp::from_integer(42).as_slice(),
            b":42\r\n"
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_bind_and_cleanup_unix_listener() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("rudis-unix-bind-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("rudis.sock");
        let port = 64991;
        bind_unix_listener(port, &sock, 0o600).unwrap();
        let mode = std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        // Re-binding over a stale socket succeeds.
        let _ = take_unix_listener(port);
        bind_unix_listener(port, &sock, 0o700).unwrap();
        let mode2 = std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode2, 0o700);
        let _ = take_unix_listener(port);
        cleanup_unix_socket(port);
        assert!(!sock.exists());

        // Long path (> 108-byte SUN_LEN on Linux) binds cleanly via /proc/self/fd.
        #[cfg(target_os = "linux")]
        {
            let deep = dir.join("a".repeat(55)).join("b".repeat(55));
            std::fs::create_dir_all(&deep).unwrap();
            let long_sock = deep.join("socket");
            assert!(long_sock.as_os_str().len() > 108);
            bind_unix_listener(port, &long_sock, 0o600).unwrap();
            assert!(long_sock.exists());
            let _ = take_unix_listener(port);
            cleanup_unix_socket(port);
            assert!(!long_sock.exists());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_connection_storm_rate_limiter() {
        static TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
        let _guard = TEST_LOCK.lock();

        // Save and restore global state so other tests see defaults.
        let prev_limit = max_new_conns_per_sec();
        set_max_new_conns_per_sec(0);
        assert!(try_admit_new_connection(), "limit=0 must always admit");

        // Configure limit = 3 per second and test deterministic window ticks.
        set_max_new_conns_per_sec(3);
        let base_throttled = conn_storm_throttled_total();
        let sec = CONN_RATE_WINDOW_SEC
            .load(Ordering::Relaxed)
            .wrapping_add(100);
        assert!(try_admit_new_connection_at(sec, true));
        assert!(try_admit_new_connection_at(sec, true));
        assert!(try_admit_new_connection_at(sec, true));
        // 4th and 5th in the same second must be throttled.
        assert!(!try_admit_new_connection_at(sec, true));
        assert!(!try_admit_new_connection_at(sec, true));
        assert_eq!(conn_storm_throttled_total(), base_throttled + 2);

        // Next second rolls the window and admits again.
        assert!(try_admit_new_connection_at(sec + 1, true));
        assert!(try_admit_new_connection_at(sec + 1, true));
        assert!(try_admit_new_connection_at(sec + 1, true));
        assert!(!try_admit_new_connection_at(sec + 1, true));
        assert_eq!(conn_storm_throttled_total(), base_throttled + 3);

        // Retry helper does not double-count throttle metric.
        assert!(!try_admit_new_connection_at(sec + 1, false));
        assert_eq!(conn_storm_throttled_total(), base_throttled + 3);

        set_max_new_conns_per_sec(prev_limit);
    }
}
