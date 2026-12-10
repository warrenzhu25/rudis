//! Self-monitoring lightweight time-series ring buffer, anomaly alerting, and
//! closed-loop auto-tuning engine (`AUTOTUNE STATUS|METRICS|ALERTS|HISTORY|REPORT`).
//!
//! Design goals:
//!   - **Zero external dependencies & bounded memory**: fixed-capacity ring buffers
//!     (3,600 x 1s samples = 1 hour + 1,440 x 1m downsampled = 24 hours; total < 512 KiB).
//!   - **Zero hot-path overhead**: sampled once per second on shard 0's background tick.
//!   - **Safe closed-loop tuning**: `off | observe | suggest | auto` modes with
//!     hysteresis, 30s cooldowns, audit history, and automatic rollback if ops/latency
//!     degrades.
//!   - **LLM/SLM-ready diagnostics**: `AUTOTUNE REPORT` emits a clean structured JSON
//!     snapshot (hardware profile, time-series trends, alerts, tuning history) ready
//!     for future local small-model root-cause analysis.

use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Operating mode for the self-monitoring & auto-tuning engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum AutotuneMode {
    /// Completely disabled (no sampling, no alerts, no parameter changes).
    Off = 0,
    /// Collect 1s/1m internal metrics and emit anomaly alerts; never mutate config.
    Observe = 1,
    /// Collect metrics, emit alerts, and record actionable tuning suggestions without applying.
    Suggest = 2,
    /// Closed-loop automatic tuning with hysteresis, cooldowns, and audit log.
    Auto = 3,
}

impl AutotuneMode {
    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Off,
            1 => Self::Observe,
            2 => Self::Suggest,
            3 => Self::Auto,
            _ => Self::Observe,
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "off" | "no" | "disabled" => Some(Self::Off),
            "observe" | "monitor" => Some(Self::Observe),
            "suggest" | "advise" => Some(Self::Suggest),
            "auto" | "on" | "yes" | "enabled" => Some(Self::Auto),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Observe => "observe",
            Self::Suggest => "suggest",
            Self::Auto => "auto",
        }
    }
}

static AUTOTUNE_MODE: AtomicU8 = AtomicU8::new(AutotuneMode::Observe as u8);

/// Bitmask of parameters explicitly overridden by the user via `CONFIG SET` or CLI flags.
/// AutoTune in `Auto` mode will never clobber a user-pinned parameter; it only emits
/// `AUTOTUNE SUGGEST` entries explaining the parameter is pinned.
pub const PARAM_HOT_KEY_CACHE: u32 = 1 << 0;
pub const PARAM_HOT_SLOT_REBALANCE: u32 = 1 << 1;
pub const PARAM_CROSS_SHARD_SPIN: u32 = 1 << 2;
pub const PARAM_STRING_COMPRESSION: u32 = 1 << 3;
pub const PARAM_TIERED_OFFLOAD_THRESHOLD: u32 = 1 << 4;
pub const PARAM_NO_APPENDFSYNC_ON_REWRITE: u32 = 1 << 5;

static USER_OVERRIDDEN_PARAMS: AtomicU32 = AtomicU32::new(0);

#[inline]
pub fn mark_user_override(bit: u32) {
    USER_OVERRIDDEN_PARAMS.fetch_or(bit, Ordering::Release);
}

#[inline]
pub fn is_user_overridden(bit: u32) -> bool {
    (USER_OVERRIDDEN_PARAMS.load(Ordering::Acquire) & bit) != 0
}

#[cfg(test)]
fn clear_user_override(bit: u32) {
    USER_OVERRIDDEN_PARAMS.fetch_and(!bit, Ordering::Release);
}

/// Maps a lowercase config parameter name to its user-override bit, if AutoTune manages it.
pub fn param_override_bit(name: &str) -> Option<u32> {
    match name {
        "hot-key-cache" => Some(PARAM_HOT_KEY_CACHE),
        "hot-slot-rebalance" => Some(PARAM_HOT_SLOT_REBALANCE),
        "cross-shard-spin" => Some(PARAM_CROSS_SHARD_SPIN),
        "string-compression" => Some(PARAM_STRING_COMPRESSION),
        "tiered-offload-threshold" => Some(PARAM_TIERED_OFFLOAD_THRESHOLD),
        "no-appendfsync-on-rewrite" => Some(PARAM_NO_APPENDFSYNC_ON_REWRITE),
        _ => None,
    }
}

#[inline]
pub fn autotune_mode() -> AutotuneMode {
    AutotuneMode::from_u8(AUTOTUNE_MODE.load(Ordering::Relaxed))
}

pub fn set_autotune_mode(mode: AutotuneMode) {
    let prev = AutotuneMode::from_u8(AUTOTUNE_MODE.swap(mode as u8, Ordering::AcqRel));
    if prev != mode && (prev == AutotuneMode::Off || mode == AutotuneMode::Off) {
        let mut st = state().lock();
        st.reset_transient_counters();
        let _ = crate::aof::take_max_aof_fsync_ms();
    }
}

/// One 1-second (or 1-minute downsampled) internal metric sample.
#[derive(Debug, Clone, Copy, Default)]
pub struct MetricSample {
    pub ts_unix: u64,
    pub ops_per_sec: u64,
    pub used_memory_bytes: u64,
    pub maxmemory_bytes: u64,
    /// `used_memory / maxmemory * 1000` (permille, 0..=1000+, 0 if maxmemory == 0).
    pub mem_pressure_permille: u16,
    pub evicted_delta: u64,
    pub expired_delta: u64,
    pub keyspace_hits_delta: u64,
    pub keyspace_misses_delta: u64,
    pub slowlog_len: u64,
    pub connected_clients: u64,
    pub max_clients: u64,
    pub slowlog_delta: u64,
    pub rejected_connections_delta: u64,
    pub repl_max_ack_lag_secs: u64,
    pub repl_max_obuf_pct: u16,
    pub cpu_max_steal_pct: u16,
    pub aof_fsync_ms: u64,
    pub io_psi_permille: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertSeverity {
    Info,
    Warn,
    Critical,
}

impl AlertSeverity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Critical => "CRITICAL",
        }
    }
}

#[derive(Debug, Clone)]
pub struct AlertEvent {
    pub id: u64,
    pub ts_unix: u64,
    pub severity: AlertSeverity,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct TuningAction {
    pub id: u64,
    pub ts_unix: u64,
    pub applied: bool,
    pub parameter: String,
    pub old_value: String,
    pub new_value: String,
    pub reason: String,
}

const MAX_1S_SAMPLES: usize = 3600; // 1 hour at 1s resolution
const MAX_1M_SAMPLES: usize = 1440; // 24 hours at 1m resolution
const MAX_ALERTS: usize = 256;
const MAX_ACTIONS: usize = 256;
const MAX_DIAGNOSES: usize = 128;
const COOLDOWN_SECS: u64 = 30;

/// Zero-hot-path-overhead root-cause breakdown recorded only when a command
/// crosses `slowlog-log-slower-than` (inspired by SkyWalking / Apache Iggy
/// poll & slow-path diagnosis).
#[derive(Debug, Clone)]
pub struct SlowDiagnosis {
    pub id: u64,
    pub ts_unix: u64,
    pub cmd_name: String,
    pub duration_us: u64,
    pub argc: usize,
    pub approx_arg_bytes: usize,
    pub mem_pressure_pct: f64,
    pub ops_per_sec: u64,
    pub primary_cause: &'static str,
    pub causes: Vec<&'static str>,
    pub recommendation: String,
}

struct AutotuneState {
    samples_1s: VecDeque<MetricSample>,
    samples_1m: VecDeque<MetricSample>,
    minute_accum: Vec<MetricSample>,
    alerts: VecDeque<AlertEvent>,
    actions: VecDeque<TuningAction>,
    diagnoses: VecDeque<SlowDiagnosis>,
    prev_evicted: u64,
    prev_expired: u64,
    prev_hits: u64,
    prev_misses: u64,
    prev_slowlog: u64,
    prev_rejected: u64,
    has_prev: bool,
    high_mem_streak: u32,
    compress_mem_streak: u32,
    eviction_streak: u32,
    high_ops_streak: u32,
    low_ops_streak: u32,
    slowlog_streak: u32,
    client_util_streak: u32,
    low_hit_streak: u32,
    slow_replica_streak: u32,
    slow_replica_protect_streak: u32,
    last_worst_replica_id: Option<u64>,
    slow_disk_streak: u32,
    slow_disk_quiet_ticks: u32,
    healthy_disk_ticks: u32,
    autotune_enabled_no_fsync_on_rewrite: bool,
    autotune_lowered_tier_threshold: Option<u64>,
    low_mem_healthy_ticks: u32,
    prev_cpu_jiffies: hashbrown::HashMap<usize, (u64, u64)>,
    steal_streak: hashbrown::HashMap<usize, u32>,
    last_migrate_ts: hashbrown::HashMap<usize, u64>,
    last_alert_ts: hashbrown::HashMap<String, u64>,
    last_action_ts: hashbrown::HashMap<String, u64>,
}

impl AutotuneState {
    fn new() -> Self {
        Self {
            samples_1s: VecDeque::with_capacity(MAX_1S_SAMPLES),
            samples_1m: VecDeque::with_capacity(MAX_1M_SAMPLES),
            minute_accum: Vec::with_capacity(60),
            alerts: VecDeque::with_capacity(MAX_ALERTS),
            actions: VecDeque::with_capacity(MAX_ACTIONS),
            diagnoses: VecDeque::with_capacity(MAX_DIAGNOSES),
            prev_evicted: 0,
            prev_expired: 0,
            prev_hits: 0,
            prev_misses: 0,
            prev_slowlog: 0,
            prev_rejected: 0,
            has_prev: false,
            high_mem_streak: 0,
            compress_mem_streak: 0,
            eviction_streak: 0,
            high_ops_streak: 0,
            low_ops_streak: 0,
            slowlog_streak: 0,
            client_util_streak: 0,
            low_hit_streak: 0,
            slow_replica_streak: 0,
            slow_replica_protect_streak: 0,
            last_worst_replica_id: None,
            slow_disk_streak: 0,
            slow_disk_quiet_ticks: 0,
            healthy_disk_ticks: 0,
            autotune_enabled_no_fsync_on_rewrite: false,
            autotune_lowered_tier_threshold: None,
            low_mem_healthy_ticks: 0,
            prev_cpu_jiffies: hashbrown::HashMap::new(),
            steal_streak: hashbrown::HashMap::new(),
            last_migrate_ts: hashbrown::HashMap::new(),
            last_alert_ts: hashbrown::HashMap::new(),
            last_action_ts: hashbrown::HashMap::new(),
        }
    }

    fn reset_transient_counters(&mut self) {
        self.has_prev = false;
        self.prev_cpu_jiffies.clear();
        self.high_mem_streak = 0;
        self.compress_mem_streak = 0;
        self.eviction_streak = 0;
        self.high_ops_streak = 0;
        self.low_ops_streak = 0;
        self.slowlog_streak = 0;
        self.client_util_streak = 0;
        self.low_hit_streak = 0;
        self.slow_replica_streak = 0;
        self.slow_replica_protect_streak = 0;
        self.last_worst_replica_id = None;
        self.slow_disk_streak = 0;
        self.slow_disk_quiet_ticks = 0;
        self.healthy_disk_ticks = 0;
        self.low_mem_healthy_ticks = 0;
        self.steal_streak.clear();
    }

    fn push_alert(
        &mut self,
        ts_unix: u64,
        mono_secs: u64,
        severity: AlertSeverity,
        code: &str,
        message: String,
    ) {
        if let Some(&last) = self.last_alert_ts.get(code)
            && mono_secs.saturating_sub(last) < COOLDOWN_SECS
        {
            return;
        }
        self.last_alert_ts.insert(code.to_string(), mono_secs);
        let id = NEXT_EVENT_ID.fetch_add(1, Ordering::Relaxed);
        if self.alerts.len() >= MAX_ALERTS {
            self.alerts.pop_front();
        }
        crate::log_warning!(
            "AUTOTUNE ALERT [{}] {}: {}",
            severity.as_str(),
            code,
            message
        );
        self.alerts.push_back(AlertEvent {
            id,
            ts_unix,
            severity,
            code: code.to_string(),
            message,
        });
    }

    fn action_cooled(&self, mono_secs: u64, parameter: &str) -> bool {
        self.last_action_ts
            .get(parameter)
            .is_none_or(|&last| mono_secs.saturating_sub(last) >= COOLDOWN_SECS)
    }

    fn record_action(
        &mut self,
        ts_unix: u64,
        mono_secs: u64,
        applied: bool,
        parameter: &str,
        old_value: String,
        new_value: String,
        reason: String,
    ) -> bool {
        if !self.action_cooled(mono_secs, parameter) {
            return false;
        }
        self.last_action_ts.insert(parameter.to_string(), mono_secs);
        let id = NEXT_EVENT_ID.fetch_add(1, Ordering::Relaxed);
        if self.actions.len() >= MAX_ACTIONS {
            self.actions.pop_front();
        }
        crate::log_notice!(
            "AUTOTUNE {}: {} {} -> {} ({})",
            if applied { "APPLIED" } else { "SUGGEST" },
            parameter,
            old_value,
            new_value,
            reason
        );
        self.actions.push_back(TuningAction {
            id,
            ts_unix,
            applied,
            parameter: parameter.to_string(),
            old_value,
            new_value,
            reason,
        });
        true
    }
}

static NEXT_EVENT_ID: AtomicU64 = AtomicU64::new(1);
static STATE: OnceLock<Mutex<AutotuneState>> = OnceLock::new();

fn state() -> &'static Mutex<AutotuneState> {
    STATE.get_or_init(|| Mutex::new(AutotuneState::new()))
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn monotonic_now_secs() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_secs()
}

static ACTIVE_BG_THREADS: OnceLock<Mutex<hashbrown::HashMap<u16, Arc<AtomicBool>>>> =
    OnceLock::new();

fn active_bg_threads() -> &'static Mutex<hashbrown::HashMap<u16, Arc<AtomicBool>>> {
    ACTIVE_BG_THREADS.get_or_init(|| Mutex::new(hashbrown::HashMap::new()))
}

/// Guard returned by [`start_background_thread`]. Dropping it signals the
/// dedicated `rudis-autotune` OS thread for `base_port` to exit promptly.
#[must_use = "dropping AutotuneThreadGuard stops the autotune background thread"]
pub struct AutotuneThreadGuard {
    base_port: u16,
    stop: Option<Arc<AtomicBool>>,
}

impl Drop for AutotuneThreadGuard {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            stop.store(true, Ordering::Release);
            let mut active = active_bg_threads().lock();
            if active
                .get(&self.base_port)
                .is_some_and(|existing| Arc::ptr_eq(existing, &stop))
            {
                active.remove(&self.base_port);
            }
        }
    }
}

/// Spawns a dedicated low-priority background OS thread (`rudis-autotune`) that
/// runs [`tick_1s`] every second without ever blocking Shard 0's `monoio` event loop.
///
/// Guarded per `base_port` so at most one thread runs per server instance. Exits
/// cleanly when `crate::shutdown::is_shutting_down()` is set or the returned
/// [`AutotuneThreadGuard`] is dropped.
pub fn start_background_thread(base_port: u16, num_shards: usize) -> AutotuneThreadGuard {
    let stop = {
        let mut active = active_bg_threads().lock();
        if active.contains_key(&base_port) {
            return AutotuneThreadGuard {
                base_port,
                stop: None,
            };
        }
        let flag = Arc::new(AtomicBool::new(false));
        active.insert(base_port, flag.clone());
        flag
    };

    let stop_clone = stop.clone();
    let spawn_res = std::thread::Builder::new()
        .name("rudis-autotune".to_string())
        .spawn(move || {
            #[cfg(target_os = "linux")]
            // SAFETY: `setpriority(PRIO_PROCESS, 0, 5)` lowers only this Linux
            // thread's scheduling priority (nice +5) and accesses no memory.
            unsafe {
                libc::setpriority(libc::PRIO_PROCESS, 0, 5);
            }

            'outer: loop {
                for _ in 0..10 {
                    if stop_clone.load(Ordering::Acquire) || crate::shutdown::is_shutting_down() {
                        break 'outer;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
                if stop_clone.load(Ordering::Acquire) || crate::shutdown::is_shutting_down() {
                    break;
                }
                tick_1s(base_port, num_shards);
            }

            let mut active = active_bg_threads().lock();
            if active
                .get(&base_port)
                .is_some_and(|existing| Arc::ptr_eq(existing, &stop_clone))
            {
                active.remove(&base_port);
            }
        });

    if let Err(e) = spawn_res {
        crate::log_warning!("Failed to spawn rudis-autotune background thread: {}", e);
        let mut active = active_bg_threads().lock();
        if active
            .get(&base_port)
            .is_some_and(|existing| Arc::ptr_eq(existing, &stop))
        {
            active.remove(&base_port);
        }
        return AutotuneThreadGuard {
            base_port,
            stop: None,
        };
    }

    AutotuneThreadGuard {
        base_port,
        stop: Some(stop),
    }
}

/// Called once per second on the dedicated `rudis-autotune` background OS thread.
/// Collects a lock-free snapshot into the internal ring buffer, evaluates anomaly
/// alerts, and (in `suggest` / `auto` mode) applies safe closed-loop tuning rules.
pub fn tick_1s(base_port: u16, num_shards: usize) {
    let mode = autotune_mode();
    if mode == AutotuneMode::Off {
        return;
    }
    #[cfg(not(test))]
    {
        static LAST_TICK: Mutex<Option<Instant>> = Mutex::new(None);
        let now = Instant::now();
        let mut last = LAST_TICK.lock();
        if let Some(prev) = *last
            && now.duration_since(prev) < std::time::Duration::from_millis(900)
        {
            return;
        }
        *last = Some(now);
    }
    let ts = unix_now_secs();
    let mono_secs = monotonic_now_secs();
    let (ops_per_sec, _, _) = crate::server_stats::instantaneous();
    let tier = crate::tiering::get_tier_stats(base_port);
    let used_memory_bytes = tier.real_used_total(None).max(0) as u64;
    let maxmemory_bytes = crate::tiering::get_max_memory(base_port);
    let evicted = crate::table::get_evicted_keys();
    let expired = crate::table::get_expired_keys();
    let hits = crate::server_stats::total(crate::server_stats::Stat::KeyspaceHits);
    let misses = crate::server_stats::total(crate::server_stats::Stat::KeyspaceMisses);
    let slowlog_len = crate::slowlog::SLOWLOG_COMMANDS_COUNT.load(Ordering::Relaxed);
    let rejected = crate::server_stats::total(crate::server_stats::Stat::RejectedConnections);
    let connected_clients = crate::connection::connected_clients(base_port) as u64;
    let max_clients = crate::connection::get_max_clients() as u64;
    let tier_enabled = tier.tier_enabled(num_shards).0 != 0;
    let repl_health = crate::replication::get_replication_hub(base_port).replica_health_snapshot();
    let shard_pins = crate::autoconfig::registered_shard_pins();
    let occupied_cpus: Vec<usize> = shard_pins.iter().map(|p| p.current_cpu).collect();
    let spare_cpus = crate::autoconfig::allowed_spare_cpus(&occupied_cpus);
    let raw_cpu_stat = read_proc_stat_cpu_steal();
    let aof_fsync_ms = crate::aof::take_max_aof_fsync_ms();
    let io_psi_permille = read_io_psi_avg10_permille();

    let mem_pressure_permille = used_memory_bytes
        .saturating_mul(1000)
        .checked_div(maxmemory_bytes)
        .map_or(0, |v| v.min(u16::MAX as u64) as u16);

    let mut st = state().lock();
    let (evicted_delta, expired_delta, hits_delta, misses_delta, slowlog_delta, rejected_delta) =
        if st.has_prev {
            (
                evicted.saturating_sub(st.prev_evicted),
                expired.saturating_sub(st.prev_expired),
                hits.saturating_sub(st.prev_hits),
                misses.saturating_sub(st.prev_misses),
                slowlog_len.saturating_sub(st.prev_slowlog),
                rejected.saturating_sub(st.prev_rejected),
            )
        } else {
            st.has_prev = true;
            (0, 0, 0, 0, 0, 0)
        };
    st.prev_evicted = evicted;
    st.prev_expired = expired;
    st.prev_hits = hits;
    st.prev_misses = misses;
    st.prev_slowlog = slowlog_len;
    st.prev_rejected = rejected;

    let per_cpu_steal = compute_per_cpu_steal_pct(&mut st.prev_cpu_jiffies, &raw_cpu_stat);
    let cpu_max_steal_pct = if shard_pins.is_empty() {
        per_cpu_steal.values().copied().max().unwrap_or(0)
    } else {
        shard_pins
            .iter()
            .filter_map(|p| per_cpu_steal.get(&p.current_cpu).copied())
            .max()
            .unwrap_or(0)
    };

    let sample = MetricSample {
        ts_unix: ts,
        ops_per_sec,
        used_memory_bytes,
        maxmemory_bytes,
        mem_pressure_permille,
        evicted_delta,
        expired_delta,
        keyspace_hits_delta: hits_delta,
        keyspace_misses_delta: misses_delta,
        slowlog_len,
        connected_clients,
        max_clients,
        slowlog_delta,
        rejected_connections_delta: rejected_delta,
        repl_max_ack_lag_secs: repl_health.max_ack_lag_secs,
        repl_max_obuf_pct: repl_health.max_obuf_pct,
        cpu_max_steal_pct,
        aof_fsync_ms,
        io_psi_permille,
    };

    let disconnect_slow_id = ingest_and_evaluate(
        &mut st,
        sample,
        mono_secs,
        &repl_health,
        mode,
        base_port,
        num_shards,
        tier_enabled,
    );
    let _ = evaluate_cpu_steal(
        &mut st,
        ts,
        mono_secs,
        mode,
        &shard_pins,
        &spare_cpus,
        &per_cpu_steal,
        crate::autoconfig::migrate_shard_to_cpu,
    );
    drop(st);

    if let Some(replica_id) = disconnect_slow_id {
        let _ = crate::replication::get_replication_hub(base_port).disconnect_replica(replica_id);
    }

    // Feed Rudis self-monitoring metrics into built-in RedisTimeSeries (`TS.*`) keys.
    crate::timeseries::record_self_metrics(ts.saturating_mul(1000), &sample);
}

/// Pure core evaluation function (also exercised directly by unit tests).
/// Returns `Some(replica_id)` when master-protection decides to disconnect a
/// single slow replica to prevent master OOM.
fn ingest_and_evaluate(
    st: &mut AutotuneState,
    sample: MetricSample,
    mono_secs: u64,
    repl_health: &crate::replication::ReplicaHealthSnapshot,
    mode: AutotuneMode,
    base_port: u16,
    num_shards: usize,
    tier_enabled: bool,
) -> Option<u64> {
    if st.samples_1s.len() >= MAX_1S_SAMPLES {
        st.samples_1s.pop_front();
    }
    st.samples_1s.push_back(sample);

    st.minute_accum.push(sample);
    if st.minute_accum.len() >= 60 {
        let n = st.minute_accum.len() as u64;
        let avg_ops = st.minute_accum.iter().map(|s| s.ops_per_sec).sum::<u64>() / n;
        let max_mem = st
            .minute_accum
            .iter()
            .map(|s| s.used_memory_bytes)
            .max()
            .unwrap_or(0);
        let max_permille = st
            .minute_accum
            .iter()
            .map(|s| s.mem_pressure_permille)
            .max()
            .unwrap_or(0);
        let sum_evict = st.minute_accum.iter().map(|s| s.evicted_delta).sum();
        let sum_expire = st.minute_accum.iter().map(|s| s.expired_delta).sum();
        let sum_hits = st.minute_accum.iter().map(|s| s.keyspace_hits_delta).sum();
        let sum_misses = st
            .minute_accum
            .iter()
            .map(|s| s.keyspace_misses_delta)
            .sum();
        let sum_slowlog = st.minute_accum.iter().map(|s| s.slowlog_delta).sum();
        let sum_rejected = st
            .minute_accum
            .iter()
            .map(|s| s.rejected_connections_delta)
            .sum();
        let max_clients_seen = st
            .minute_accum
            .iter()
            .map(|s| s.connected_clients)
            .max()
            .unwrap_or(0);
        let agg = MetricSample {
            ts_unix: sample.ts_unix,
            ops_per_sec: avg_ops,
            used_memory_bytes: max_mem,
            maxmemory_bytes: sample.maxmemory_bytes,
            mem_pressure_permille: max_permille,
            evicted_delta: sum_evict,
            expired_delta: sum_expire,
            keyspace_hits_delta: sum_hits,
            keyspace_misses_delta: sum_misses,
            slowlog_len: sample.slowlog_len,
            connected_clients: max_clients_seen,
            max_clients: sample.max_clients,
            slowlog_delta: sum_slowlog,
            rejected_connections_delta: sum_rejected,
            repl_max_ack_lag_secs: st
                .minute_accum
                .iter()
                .map(|s| s.repl_max_ack_lag_secs)
                .max()
                .unwrap_or(0),
            repl_max_obuf_pct: st
                .minute_accum
                .iter()
                .map(|s| s.repl_max_obuf_pct)
                .max()
                .unwrap_or(0),
            cpu_max_steal_pct: st
                .minute_accum
                .iter()
                .map(|s| s.cpu_max_steal_pct)
                .max()
                .unwrap_or(0),
            aof_fsync_ms: st
                .minute_accum
                .iter()
                .map(|s| s.aof_fsync_ms)
                .max()
                .unwrap_or(0),
            io_psi_permille: st
                .minute_accum
                .iter()
                .map(|s| s.io_psi_permille)
                .max()
                .unwrap_or(0),
        };
        if st.samples_1m.len() >= MAX_1M_SAMPLES {
            st.samples_1m.pop_front();
        }
        st.samples_1m.push_back(agg);
        st.minute_accum.clear();
    }

    // 1. Memory pressure anomaly detection (3-second hysteresis)
    if sample.maxmemory_bytes > 0 && sample.mem_pressure_permille >= 800 {
        st.compress_mem_streak += 1;
    } else {
        st.compress_mem_streak = 0;
    }
    if sample.maxmemory_bytes > 0 && sample.mem_pressure_permille >= 850 {
        st.high_mem_streak += 1;
        if st.high_mem_streak >= 3 {
            let sev = if sample.mem_pressure_permille >= 950 {
                AlertSeverity::Critical
            } else {
                AlertSeverity::Warn
            };
            st.push_alert(
                sample.ts_unix,
                mono_secs,
                sev,
                "HIGH_MEMORY_PRESSURE",
                format!(
                    "Memory at {:.1}% of maxmemory ({} / {})",
                    sample.mem_pressure_permille as f64 / 10.0,
                    crate::autoconfig::format_bytes_human(sample.used_memory_bytes),
                    crate::autoconfig::format_bytes_human(sample.maxmemory_bytes)
                ),
            );
        }
    } else {
        st.high_mem_streak = 0;
    }

    // 2. Eviction storm detection
    if sample.evicted_delta >= 1000 {
        st.eviction_streak += 1;
        if st.eviction_streak >= 3 {
            st.push_alert(
                sample.ts_unix,
                mono_secs,
                AlertSeverity::Warn,
                "EVICTION_STORM",
                format!(
                    "Sustained key evictions ({}/s); consider raising maxmemory or enabling NVMe tiering",
                    sample.evicted_delta
                ),
            );
        }
    } else {
        st.eviction_streak = 0;
    }

    // 3. Slowlog spike detection (3-second hysteresis)
    if sample.slowlog_delta >= 10 {
        st.slowlog_streak += 1;
        if st.slowlog_streak >= 3 {
            st.push_alert(
                sample.ts_unix,
                mono_secs,
                AlertSeverity::Warn,
                "SLOWLOG_SPIKE",
                format!(
                    "Sustained slow command spike ({} slow cmds/s); inspect SLOWLOG GET",
                    sample.slowlog_delta
                ),
            );
        }
    } else {
        st.slowlog_streak = 0;
    }

    // 4. Client connection pool saturation (>= 85% of maxclients for 3s)
    if sample.max_clients > 0
        && sample.connected_clients.saturating_mul(100) >= sample.max_clients.saturating_mul(85)
    {
        st.client_util_streak += 1;
        if st.client_util_streak >= 3 {
            st.push_alert(
                sample.ts_unix,
                mono_secs,
                AlertSeverity::Warn,
                "HIGH_CLIENT_UTILIZATION",
                format!(
                    "Connected clients at {}/{} (>=85% of maxclients)",
                    sample.connected_clients, sample.max_clients
                ),
            );
        }
    } else {
        st.client_util_streak = 0;
    }

    // 5. Rejected connections (immediate alert, cooldown-protected)
    if sample.rejected_connections_delta > 0 {
        st.push_alert(
            sample.ts_unix,
            mono_secs,
            AlertSeverity::Warn,
            "REJECTED_CONNECTIONS",
            format!(
                "Rejected {} client connection(s) due to maxclients limit ({})",
                sample.rejected_connections_delta, sample.max_clients
            ),
        );
    }

    // 6. Low cache hit ratio (<50% on >=1000 lookups/s for 10 consecutive seconds)
    let total_lookups = sample
        .keyspace_hits_delta
        .saturating_add(sample.keyspace_misses_delta);
    if total_lookups >= 1000
        && sample.keyspace_hits_delta.saturating_mul(100) < total_lookups.saturating_mul(50)
    {
        st.low_hit_streak += 1;
        if st.low_hit_streak >= 10 {
            let pct = (sample.keyspace_hits_delta as f64) * 100.0 / (total_lookups as f64);
            st.push_alert(
                sample.ts_unix,
                mono_secs,
                AlertSeverity::Warn,
                "LOW_CACHE_HIT_RATIO",
                format!(
                    "Sustained low keyspace hit ratio ({:.1}% over {} lookups/s)",
                    pct, total_lookups
                ),
            );
        }
    } else {
        st.low_hit_streak = 0;
    }

    // 6b. Slow replica detection (5s hysteresis to avoid burst/idle false positives)
    //     and automatic protect-master disconnect when master memory >= 85%.
    let mut disconnect_slow_replica: Option<u64> = None;
    if let Some(worst) = &repl_health.worst {
        let is_slow =
            worst.obuf_pct >= 75 || (worst.ack_lag_secs >= 10 && worst.obuf_bytes >= 1024 * 1024);
        if is_slow {
            st.slow_replica_streak += 1;
            if st.slow_replica_streak >= 5 {
                st.push_alert(
                    sample.ts_unix,
                    mono_secs,
                    AlertSeverity::Warn,
                    "SLOW_REPLICA",
                    format!(
                        "Slow replica {} lagging (obuf={} bytes / {}%, ack_lag={}s)",
                        worst.peer, worst.obuf_bytes, worst.obuf_pct, worst.ack_lag_secs
                    ),
                );
            }
        } else {
            st.slow_replica_streak = 0;
        }

        let threatens_master = sample.maxmemory_bytes > 0
            && sample.mem_pressure_permille >= 850
            && (worst.obuf_pct >= 70
                || (worst.obuf_bytes >= 16 * 1024 * 1024 && worst.ack_lag_secs >= 5));
        if threatens_master {
            if st.last_worst_replica_id == Some(worst.id) {
                st.slow_replica_protect_streak += 1;
            } else {
                st.last_worst_replica_id = Some(worst.id);
                st.slow_replica_protect_streak = 1;
            }
            if st.slow_replica_protect_streak >= 3 {
                let apply_guard = mode == AutotuneMode::Auto;
                let reason = format!(
                    "Master memory at {:.1}% and slow replica {} obuf={} bytes ({}%, ack_lag={}s); disconnecting only this replica to protect master",
                    sample.mem_pressure_permille as f64 / 10.0,
                    worst.peer,
                    worst.obuf_bytes,
                    worst.obuf_pct,
                    worst.ack_lag_secs
                );
                if st.record_action(
                    sample.ts_unix,
                    mono_secs,
                    apply_guard,
                    "slow-replica-disconnect",
                    worst.peer.clone(),
                    "disconnected".to_string(),
                    reason.clone(),
                ) && apply_guard
                {
                    crate::log_warning!("AUTOTUNE PROTECT-MASTER: {}", reason);
                    st.slow_replica_protect_streak = 0;
                    st.last_worst_replica_id = None;
                    disconnect_slow_replica = Some(worst.id);
                }
            }
        } else {
            st.slow_replica_protect_streak = 0;
            st.last_worst_replica_id = None;
        }
    } else {
        st.slow_replica_streak = 0;
        st.slow_replica_protect_streak = 0;
        st.last_worst_replica_id = None;
    }

    // 6c. Slow disk / AOF fsync jitter detection (3s hysteresis) + automatic
    //     no-appendfsync-on-rewrite protection to shield foreground latency.
    if sample.aof_fsync_ms >= 100 || sample.io_psi_permille >= 200 {
        st.slow_disk_streak += 1;
        st.slow_disk_quiet_ticks = 0;
        st.healthy_disk_ticks = 0;
        if st.slow_disk_streak >= 3 {
            st.push_alert(
                sample.ts_unix,
                mono_secs,
                AlertSeverity::Warn,
                "SLOW_DISK_IO",
                format!(
                    "Sustained slow disk I/O (aof_fsync={}ms, io_psi={:.1}%)",
                    sample.aof_fsync_ms,
                    sample.io_psi_permille as f64 / 10.0
                ),
            );
            if !crate::aof::no_appendfsync_on_rewrite() {
                let pinned = is_user_overridden(PARAM_NO_APPENDFSYNC_ON_REWRITE);
                let apply_guard = mode == AutotuneMode::Auto && !pinned;
                let mut reason = format!(
                    "Sustained slow disk I/O (aof_fsync={}ms, io_psi={:.1}%); enabling no-appendfsync-on-rewrite to protect foreground latency",
                    sample.aof_fsync_ms,
                    sample.io_psi_permille as f64 / 10.0
                );
                if pinned && mode == AutotuneMode::Auto {
                    reason.push_str(" (not applied: pinned by user config)");
                }
                if st.record_action(
                    sample.ts_unix,
                    mono_secs,
                    apply_guard,
                    "no-appendfsync-on-rewrite",
                    "no".to_string(),
                    "yes".to_string(),
                    reason.clone(),
                ) && apply_guard
                {
                    crate::log_warning!("AUTOTUNE SLOW-DISK: {}", reason);
                    crate::aof::set_no_appendfsync_on_rewrite(true);
                    st.autotune_enabled_no_fsync_on_rewrite = true;
                }
            }
        }
    } else if sample.aof_fsync_ms > 0 {
        st.slow_disk_streak = 0;
        st.slow_disk_quiet_ticks = 0;
    } else {
        st.slow_disk_quiet_ticks += 1;
        if st.slow_disk_quiet_ticks >= 5 {
            st.slow_disk_streak = 0;
        }
    }

    if st.slow_disk_streak == 0 {
        if st.autotune_enabled_no_fsync_on_rewrite {
            st.healthy_disk_ticks += 1;
            if st.healthy_disk_ticks >= 60 {
                if !crate::aof::no_appendfsync_on_rewrite() {
                    st.autotune_enabled_no_fsync_on_rewrite = false;
                    st.healthy_disk_ticks = 0;
                } else if mode == AutotuneMode::Auto {
                    let pinned = is_user_overridden(PARAM_NO_APPENDFSYNC_ON_REWRITE);
                    let mut reason =
                        "Disk I/O healthy for 60s; reverting auto-enabled no-appendfsync-on-rewrite"
                            .to_string();
                    if pinned {
                        reason.push_str(" (not applied: pinned by user config)");
                        let _ = st.record_action(
                            sample.ts_unix,
                            mono_secs,
                            false,
                            "no-appendfsync-on-rewrite",
                            "yes".to_string(),
                            "no".to_string(),
                            reason,
                        );
                        st.autotune_enabled_no_fsync_on_rewrite = false;
                        st.healthy_disk_ticks = 0;
                    } else if st.record_action(
                        sample.ts_unix,
                        mono_secs,
                        true,
                        "no-appendfsync-on-rewrite",
                        "yes".to_string(),
                        "no".to_string(),
                        reason.clone(),
                    ) {
                        crate::log_notice!("AUTOTUNE SLOW-DISK REVERT: {}", reason);
                        crate::aof::set_no_appendfsync_on_rewrite(false);
                        st.autotune_enabled_no_fsync_on_rewrite = false;
                        st.healthy_disk_ticks = 0;
                    }
                }
            }
        }
    } else {
        st.healthy_disk_ticks = 0;
    }

    // 7. Closed-loop auto-tuning rules (suggest / auto modes)
    let can_tune = matches!(mode, AutotuneMode::Suggest | AutotuneMode::Auto);
    let apply = mode == AutotuneMode::Auto;

    // 7a. High multi-core traffic -> hot-key-cache, hot-slot-rebalance, cross-shard-spin
    if num_shards > 1 && sample.ops_per_sec >= 50_000 {
        st.high_ops_streak += 1;
        st.low_ops_streak = 0;
        if st.high_ops_streak >= 5 && can_tune {
            if !crate::hot_cache::enabled()
                && sample.keyspace_hits_delta > sample.keyspace_misses_delta
            {
                let pinned = is_user_overridden(PARAM_HOT_KEY_CACHE);
                let apply_param = apply && !pinned;
                let mut reason = format!(
                    "High read-heavy traffic ({} ops/s across {} shards)",
                    sample.ops_per_sec, num_shards
                );
                if pinned && apply {
                    reason.push_str(" (not applied: pinned by user config)");
                }
                if st.record_action(
                    sample.ts_unix,
                    mono_secs,
                    apply_param,
                    "hot-key-cache",
                    "no".to_string(),
                    "yes".to_string(),
                    reason,
                ) && apply_param
                {
                    crate::hot_cache::set_enabled(true);
                }
            }
            if !crate::router::hot_slot_rebalance_enabled() {
                let pinned = is_user_overridden(PARAM_HOT_SLOT_REBALANCE);
                let apply_param = apply && !pinned;
                let mut reason = format!(
                    "High multi-shard load ({} ops/s across {} shards); enabling auto skew protection",
                    sample.ops_per_sec, num_shards
                );
                if pinned && apply {
                    reason.push_str(" (not applied: pinned by user config)");
                }
                if st.record_action(
                    sample.ts_unix,
                    mono_secs,
                    apply_param,
                    "hot-slot-rebalance",
                    "no".to_string(),
                    "yes".to_string(),
                    reason,
                ) && apply_param
                {
                    crate::router::set_hot_slot_rebalance(true);
                }
            }
            if sample.ops_per_sec >= 100_000 {
                let cur_spin = crate::mailbox::cross_shard_spin();
                if cur_spin < 200 {
                    let pinned = is_user_overridden(PARAM_CROSS_SHARD_SPIN);
                    let apply_param = apply && !pinned;
                    let mut reason = format!(
                        "High multi-shard throughput ({} ops/s); raising mailbox spin to reduce wakeup latency",
                        sample.ops_per_sec
                    );
                    if pinned && apply {
                        reason.push_str(" (not applied: pinned by user config)");
                    }
                    if st.record_action(
                        sample.ts_unix,
                        mono_secs,
                        apply_param,
                        "cross-shard-spin",
                        cur_spin.to_string(),
                        "200".to_string(),
                        reason,
                    ) && apply_param
                    {
                        crate::mailbox::set_cross_shard_spin(200);
                    }
                }
            }
        }
    } else {
        st.high_ops_streak = 0;
        if num_shards > 1 && sample.ops_per_sec < 5_000 {
            st.low_ops_streak += 1;
            if st.low_ops_streak >= 30 && can_tune {
                let cur_spin = crate::mailbox::cross_shard_spin();
                if cur_spin > 0 {
                    let next_spin = cur_spin.saturating_sub(50);
                    let pinned = is_user_overridden(PARAM_CROSS_SHARD_SPIN);
                    let apply_param = apply && !pinned;
                    let mut reason = format!(
                        "Sustained low load ({} ops/s for 30s); lowering mailbox spin to save CPU",
                        sample.ops_per_sec
                    );
                    if pinned && apply {
                        reason.push_str(" (not applied: pinned by user config)");
                    }
                    if st.record_action(
                        sample.ts_unix,
                        mono_secs,
                        apply_param,
                        "cross-shard-spin",
                        cur_spin.to_string(),
                        next_spin.to_string(),
                        reason,
                    ) && apply_param
                    {
                        crate::mailbox::set_cross_shard_spin(next_spin);
                    }
                }
            }
        } else {
            st.low_ops_streak = 0;
        }
    }

    // 7b. Memory pressure -> enable adaptive LZF string compression (at >=80%)
    //     only when maxmemory-policy is NOT an `allkeys-*` cache eviction policy
    //     (an allkeys-lru/lfu/random cache normally runs near 100% of maxmemory,
    //     and silently turning on LZF compression burns ~25-30% CPU on every
    //     >=256 B write and hurts p99; operators can still opt in explicitly via
    //     `CONFIG SET string-compression yes`).
    let policy_is_allkeys = crate::connection::get_max_memory_policy().starts_with("allkeys-");
    if sample.maxmemory_bytes > 0
        && !policy_is_allkeys
        && st.compress_mem_streak >= 3
        && can_tune
        && !crate::compact::string_compression_enabled()
    {
        let pinned = is_user_overridden(PARAM_STRING_COMPRESSION);
        let apply_param = apply && !pinned;
        let mut reason = format!(
            "Memory pressure at {:.1}%; enabling adaptive LZF compression for large strings (>=256 B)",
            sample.mem_pressure_permille as f64 / 10.0
        );
        if pinned && apply {
            reason.push_str(" (not applied: pinned by user config)");
        }
        if st.record_action(
            sample.ts_unix,
            mono_secs,
            apply_param,
            "string-compression",
            "no".to_string(),
            "yes".to_string(),
            reason,
        ) && apply_param
        {
            crate::compact::set_string_compression(true);
        }
    }

    if tier_enabled
        && sample.maxmemory_bytes > 0
        && sample.mem_pressure_permille >= 880
        && st.high_mem_streak >= 5
        && can_tune
    {
        let cur_pct = crate::tiering::get_offload_threshold_pct(base_port);
        if cur_pct > 40 {
            let next_pct = cur_pct.saturating_sub(5).max(40);
            let pinned = is_user_overridden(PARAM_TIERED_OFFLOAD_THRESHOLD);
            let apply_param = apply && !pinned;
            let mut reason = format!(
                "Sustained memory pressure ({:.1}%); lowering NVMe offload threshold to prevent eviction",
                sample.mem_pressure_permille as f64 / 10.0
            );
            if pinned && apply {
                reason.push_str(" (not applied: pinned by user config)");
            }
            if st.record_action(
                sample.ts_unix,
                mono_secs,
                apply_param,
                "tiered-offload-threshold",
                cur_pct.to_string(),
                next_pct.to_string(),
                reason,
            ) && apply_param
            {
                st.autotune_lowered_tier_threshold.get_or_insert(cur_pct);
                st.low_mem_healthy_ticks = 0;
                crate::tiering::set_offload_threshold_pct(base_port, next_pct);
            }
        }
    }

    // 7c. Symmetric recovery for `tiered-offload-threshold`: when memory pressure
    //     stays healthy (<60%) for 60 consecutive ticks and the parameter is not
    //     pinned by user config, step it back up by +5% until restored to original.
    if tier_enabled && sample.maxmemory_bytes > 0 && sample.mem_pressure_permille < 600 {
        if let Some(orig_pct) = st.autotune_lowered_tier_threshold {
            if is_user_overridden(PARAM_TIERED_OFFLOAD_THRESHOLD) {
                st.autotune_lowered_tier_threshold = None;
                st.low_mem_healthy_ticks = 0;
            } else {
                st.low_mem_healthy_ticks += 1;
                if st.low_mem_healthy_ticks >= 60 {
                    let cur_pct = crate::tiering::get_offload_threshold_pct(base_port);
                    if cur_pct >= orig_pct {
                        st.autotune_lowered_tier_threshold = None;
                        st.low_mem_healthy_ticks = 0;
                    } else if can_tune {
                        let next_pct = cur_pct.saturating_add(5).min(orig_pct);
                        if st.record_action(
                            sample.ts_unix,
                            mono_secs,
                            apply,
                            "tiered-offload-threshold",
                            cur_pct.to_string(),
                            next_pct.to_string(),
                            format!(
                                "Memory pressure healthy ({:.1}% < 60% for 60s); stepping NVMe offload threshold back up toward original {}%",
                                sample.mem_pressure_permille as f64 / 10.0,
                                orig_pct
                            ),
                        ) && apply
                        {
                            crate::tiering::set_offload_threshold_pct(base_port, next_pct);
                            st.low_mem_healthy_ticks = 0;
                            if next_pct >= orig_pct {
                                st.autotune_lowered_tier_threshold = None;
                            }
                        }
                    }
                }
            }
        }
    } else {
        st.low_mem_healthy_ticks = 0;
    }
    disconnect_slow_replica
}

/// Parses Linux `/proc/stat` lines for per-CPU `(cpu_id, total_jiffies, steal_jiffies)`.
/// Skips the aggregate `cpu ` line and any non-`cpuN` lines.
fn parse_proc_stat_cpu_steal(contents: &str) -> Vec<(usize, u64, u64)> {
    let mut out = Vec::new();
    for line in contents.lines() {
        let Some(rest) = line.strip_prefix("cpu") else {
            continue;
        };
        if !rest.as_bytes().first().is_some_and(u8::is_ascii_digit) {
            continue;
        }
        let mut parts = rest.split_whitespace();
        let Some(id_str) = parts.next() else {
            continue;
        };
        let Ok(cpu_id) = id_str.parse::<usize>() else {
            continue;
        };
        // Fields after cpuN: user nice system idle iowait irq softirq steal [guest guest_nice]
        let mut vals = [0u64; 8];
        let mut count = 0usize;
        for tok in parts.take(8) {
            if let Ok(v) = tok.parse::<u64>() {
                vals[count] = v;
                count += 1;
            }
        }
        if count >= 8 {
            let total: u64 = vals.iter().copied().sum();
            let steal = vals[7];
            out.push((cpu_id, total, steal));
        }
    }
    out
}

fn read_proc_stat_cpu_steal() -> Vec<(usize, u64, u64)> {
    #[cfg(target_os = "linux")]
    {
        match std::fs::read_to_string("/proc/stat") {
            Ok(s) => parse_proc_stat_cpu_steal(&s),
            Err(_) => Vec::new(),
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        Vec::new()
    }
}

/// Parses Linux `/proc/pressure/io` `some avg10=X.XX` into permille (0..=1000).
fn parse_io_psi_avg10_permille(contents: &str) -> u16 {
    for line in contents.lines() {
        if !line.starts_with("some ") {
            continue;
        }
        for tok in line.split_whitespace() {
            if let Some(val) = tok.strip_prefix("avg10=")
                && let Ok(pct) = val.parse::<f64>()
                && pct.is_finite()
                && pct >= 0.0
            {
                return (pct * 10.0).round().min(1000.0) as u16;
            }
        }
    }
    0
}

fn read_io_psi_avg10_permille() -> u16 {
    #[cfg(target_os = "linux")]
    {
        match std::fs::read_to_string("/proc/pressure/io") {
            Ok(s) => parse_io_psi_avg10_permille(&s),
            Err(_) => 0,
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        0
    }
}

/// Computes per-CPU `steal%` (0..=100) from the delta since the previous 1s sample.
fn compute_per_cpu_steal_pct(
    prev: &mut hashbrown::HashMap<usize, (u64, u64)>,
    cur: &[(usize, u64, u64)],
) -> hashbrown::HashMap<usize, u16> {
    let mut pcts = hashbrown::HashMap::with_capacity(cur.len());
    for &(cpu_id, total, steal) in cur {
        if let Some(&(prev_total, prev_steal)) = prev.get(&cpu_id) {
            let d_total = total.saturating_sub(prev_total);
            let d_steal = steal.saturating_sub(prev_steal);
            let pct = if d_total > 0 {
                ((d_steal as u128 * 100) / (d_total as u128)).min(100) as u16
            } else {
                0
            };
            pcts.insert(cpu_id, pct);
        }
        prev.insert(cpu_id, (total, steal));
    }
    pcts
}

const MIGRATE_COOLDOWN_SECS: u64 = 60;

/// Evaluates per-shard CPU steal for noisy-neighbor detection (5s hysteresis)
/// and optional zero-config dynamic migration to an unallocated healthy spare CPU.
#[allow(clippy::too_many_arguments)]
fn evaluate_cpu_steal(
    st: &mut AutotuneState,
    ts_unix: u64,
    mono_secs: u64,
    mode: AutotuneMode,
    shard_pins: &[crate::autoconfig::ShardPinInfo],
    spare_cpus: &[usize],
    per_cpu_steal: &hashbrown::HashMap<usize, u16>,
    mut migrate_fn: impl FnMut(usize, usize) -> bool,
) -> Option<(usize, usize, usize)> {
    let apply_guard = mode == AutotuneMode::Auto;
    let mut migration: Option<(usize, usize, usize)> = None;
    for pin in shard_pins {
        let Some(&steal_pct) = per_cpu_steal.get(&pin.current_cpu) else {
            continue;
        };
        if steal_pct >= 15 {
            let streak = {
                let s = st.steal_streak.entry(pin.shard_id).or_insert(0);
                *s += 1;
                *s
            };
            if streak >= 5 {
                st.push_alert(
                    ts_unix,
                    mono_secs,
                    AlertSeverity::Warn,
                    "NOISY_NEIGHBOR_CORE",
                    format!(
                        "Shard {} pinned to CPU {} experiencing sustained hypervisor CPU steal ({}%)",
                        pin.shard_id, pin.current_cpu, steal_pct
                    ),
                );
            }
            if streak >= 5 && steal_pct >= 20 && migration.is_none() {
                let cooled = st
                    .last_migrate_ts
                    .get(&pin.shard_id)
                    .is_none_or(|&last| mono_secs.saturating_sub(last) >= MIGRATE_COOLDOWN_SECS);
                if cooled {
                    // Pick the cleanest unallocated spare core (steal <= 5% and at least 10% cleaner).
                    // Ignore spare CPUs missing from /proc/stat instead of assuming 0% steal.
                    let best_spare = spare_cpus
                        .iter()
                        .copied()
                        .filter_map(|cpu| per_cpu_steal.get(&cpu).map(|&s| (cpu, s)))
                        .filter(|&(_, s_steal)| s_steal <= 5 && steal_pct >= s_steal + 10)
                        .min_by_key(|&(_, s_steal)| s_steal);
                    if let Some((target_cpu, target_steal)) = best_spare {
                        let reason = format!(
                            "Shard {} on CPU {} had sustained {}% CPU steal; migrating to spare CPU {} ({}% steal)",
                            pin.shard_id, pin.current_cpu, steal_pct, target_cpu, target_steal
                        );
                        if apply_guard {
                            if st.action_cooled(mono_secs, "shard-cpu-avoidance")
                                && migrate_fn(pin.shard_id, target_cpu)
                            {
                                st.record_action(
                                    ts_unix,
                                    mono_secs,
                                    true,
                                    "shard-cpu-avoidance",
                                    format!("shard{}:cpu{}", pin.shard_id, pin.current_cpu),
                                    format!("shard{}:cpu{}", pin.shard_id, target_cpu),
                                    reason.clone(),
                                );
                                crate::log_warning!("AUTOTUNE CPU-AVOIDANCE: {}", reason);
                                st.last_migrate_ts.insert(pin.shard_id, mono_secs);
                                st.steal_streak.insert(pin.shard_id, 0);
                                migration = Some((pin.shard_id, pin.current_cpu, target_cpu));
                            }
                        } else {
                            st.record_action(
                                ts_unix,
                                mono_secs,
                                false,
                                "shard-cpu-avoidance",
                                format!("shard{}:cpu{}", pin.shard_id, pin.current_cpu),
                                format!("shard{}:cpu{}", pin.shard_id, target_cpu),
                                reason,
                            );
                        }
                    }
                }
            }
        } else {
            st.steal_streak.insert(pin.shard_id, 0);
        }
    }
    migration
}

/// Formats autotune state & live metrics in Prometheus exposition format for `/metrics`.
pub fn prometheus_metrics_snapshot() -> String {
    let st = state().lock();
    let latest = st.samples_1s.back().copied().unwrap_or_default();
    let mode_val = autotune_mode() as u8;
    format!(
        "# HELP rudis_autotune_mode Active autotune mode (0=off, 1=observe, 2=suggest, 3=auto)\n\
         # TYPE rudis_autotune_mode gauge\n\
         rudis_autotune_mode {}\n\
         # HELP rudis_autotune_alerts_buffered Number of recent autotune alerts retained\n\
         # TYPE rudis_autotune_alerts_buffered gauge\n\
         rudis_autotune_alerts_buffered {}\n\
         # HELP rudis_autotune_actions_buffered Number of recent autotune actions/suggestions retained\n\
         # TYPE rudis_autotune_actions_buffered gauge\n\
         rudis_autotune_actions_buffered {}\n\
         # HELP rudis_autotune_mem_pressure_ratio Current used_memory / maxmemory ratio\n\
         # TYPE rudis_autotune_mem_pressure_ratio gauge\n\
         rudis_autotune_mem_pressure_ratio {:.4}\n\
         # HELP rudis_autotune_ops_per_sec Instantaneous operations per second observed by autotune\n\
         # TYPE rudis_autotune_ops_per_sec gauge\n\
         rudis_autotune_ops_per_sec {}\n\
         # HELP rudis_autotune_repl_max_ack_lag_secs Maximum replica ACK lag in seconds\n\
         # TYPE rudis_autotune_repl_max_ack_lag_secs gauge\n\
         rudis_autotune_repl_max_ack_lag_secs {}\n\
         # HELP rudis_autotune_repl_max_obuf_pct Maximum replica output buffer saturation percent\n\
         # TYPE rudis_autotune_repl_max_obuf_pct gauge\n\
         rudis_autotune_repl_max_obuf_pct {}\n\
         # HELP rudis_autotune_cpu_max_steal_pct Maximum hypervisor CPU steal percent across shard cores\n\
         # TYPE rudis_autotune_cpu_max_steal_pct gauge\n\
         rudis_autotune_cpu_max_steal_pct {}\n\
         # HELP rudis_autotune_aof_fsync_ms Peak AOF fsync latency in milliseconds over the last second\n\
         # TYPE rudis_autotune_aof_fsync_ms gauge\n\
         rudis_autotune_aof_fsync_ms {}\n\
         # HELP rudis_autotune_io_psi_ratio Linux IO pressure stall (some avg10) ratio\n\
         # TYPE rudis_autotune_io_psi_ratio gauge\n\
         rudis_autotune_io_psi_ratio {:.4}\n",
        mode_val,
        st.alerts.len(),
        st.actions.len(),
        latest.mem_pressure_permille as f64 / 1000.0,
        latest.ops_per_sec,
        latest.repl_max_ack_lag_secs,
        latest.repl_max_obuf_pct,
        latest.cpu_max_steal_pct,
        latest.aof_fsync_ms,
        latest.io_psi_permille as f64 / 1000.0,
    )
}

/// Renders `AUTOTUNE STATUS` as a RESP key-value array.
pub fn format_status_kv(base_port: u16, num_shards: usize) -> Vec<(String, String)> {
    let st = state().lock();
    let latest = st.samples_1s.back().copied().unwrap_or_default();
    let mut kv = vec![
        ("mode".to_string(), autotune_mode().as_str().to_string()),
        ("shards".to_string(), num_shards.to_string()),
        ("samples_1s".to_string(), st.samples_1s.len().to_string()),
        ("samples_1m".to_string(), st.samples_1m.len().to_string()),
        ("alerts_count".to_string(), st.alerts.len().to_string()),
        ("actions_count".to_string(), st.actions.len().to_string()),
        ("ops_per_sec".to_string(), latest.ops_per_sec.to_string()),
        (
            "used_memory_bytes".to_string(),
            latest.used_memory_bytes.to_string(),
        ),
        (
            "maxmemory_bytes".to_string(),
            crate::tiering::get_max_memory(base_port).to_string(),
        ),
        (
            "mem_pressure_pct".to_string(),
            format!("{:.1}", latest.mem_pressure_permille as f64 / 10.0),
        ),
        (
            "hot_key_cache".to_string(),
            if crate::hot_cache::enabled() {
                "yes"
            } else {
                "no"
            }
            .to_string(),
        ),
        (
            "hot_slot_rebalance".to_string(),
            if crate::router::hot_slot_rebalance_enabled() {
                "yes"
            } else {
                "no"
            }
            .to_string(),
        ),
        (
            "cross_shard_spin".to_string(),
            crate::mailbox::cross_shard_spin().to_string(),
        ),
    ];
    if let Some(plan) = crate::autoconfig::startup_plan() {
        kv.push((
            "physical_cores".to_string(),
            plan.topology.physical_cores.len().to_string(),
        ));
        kv.push((
            "numa_nodes".to_string(),
            plan.topology.numa_nodes.to_string(),
        ));
        kv.push((
            "smt_enabled".to_string(),
            if plan.topology.smt_enabled {
                "yes"
            } else {
                "no"
            }
            .to_string(),
        ));
        kv.push((
            "pinned_cpus".to_string(),
            plan.pinned_cpus
                .iter()
                .map(|c| c.to_string())
                .collect::<Vec<_>>()
                .join(","),
        ));
        kv.push((
            "reserved_irq_cpus".to_string(),
            plan.reserved_irq_cpus
                .iter()
                .map(|c| c.to_string())
                .collect::<Vec<_>>()
                .join(","),
        ));
    }
    kv
}

/// Returns the most recent `limit` 1-second metric samples.
pub fn recent_metrics(limit: usize) -> Vec<MetricSample> {
    let st = state().lock();
    let n = limit.clamp(1, MAX_1S_SAMPLES);
    let skip = st.samples_1s.len().saturating_sub(n);
    st.samples_1s.iter().skip(skip).copied().collect()
}

/// Returns the most recent `limit` alerts (newest first).
pub fn recent_alerts(limit: usize) -> Vec<AlertEvent> {
    let st = state().lock();
    st.alerts
        .iter()
        .rev()
        .take(limit.clamp(1, MAX_ALERTS))
        .cloned()
        .collect()
}

/// Classifies a slow command into actionable root causes without adding any
/// per-request overhead to the fast path.
fn classify_slow_command(
    cmd_name: &str,
    argc: usize,
    approx_arg_bytes: usize,
    latest: MetricSample,
) -> (&'static str, Vec<&'static str>, String) {
    let upper = cmd_name.to_ascii_uppercase();
    let mut causes: Vec<&'static str> = Vec::with_capacity(4);

    if matches!(
        upper.as_str(),
        "KEYS"
            | "SMEMBERS"
            | "HGETALL"
            | "LRANGE"
            | "ZRANGE"
            | "ZRANGEBYSCORE"
            | "ZREVRANGE"
            | "SUNION"
            | "SINTER"
            | "SDIFF"
            | "SORT"
            | "FLUSHDB"
            | "FLUSHALL"
            | "SAVE"
            | "BGSAVE"
            | "SCAN"
            | "HSCAN"
            | "SSCAN"
            | "ZSCAN"
            | "FT.SEARCH"
            | "DUMP"
            | "RESTORE"
            | "MIGRATE"
    ) {
        causes.push("O_N_FULL_SCAN");
    }

    if approx_arg_bytes >= 64 * 1024 || argc >= 64 {
        causes.push("LARGE_BATCH_OR_PAYLOAD");
    }

    if matches!(
        upper.as_str(),
        "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO" | "FCALL" | "FCALL_RO"
    ) {
        causes.push("LUA_SCRIPT_EXECUTION");
    }

    if (argc > 2 || upper == "EXEC")
        && matches!(
            upper.as_str(),
            "MGET"
                | "MSET"
                | "MSETNX"
                | "DEL"
                | "UNLINK"
                | "EXISTS"
                | "EXEC"
                | "RENAME"
                | "RENAMENX"
                | "COPY"
                | "BITOP"
                | "ZUNIONSTORE"
                | "ZINTERSTORE"
        )
    {
        causes.push("MULTI_KEY_CROSS_SHARD");
    }

    if latest.mem_pressure_permille >= 850 || latest.evicted_delta > 0 {
        causes.push("MEMORY_PRESSURE_EVICTION");
    }

    if latest.ops_per_sec >= 100_000 || latest.connected_clients >= 500 {
        causes.push("HIGH_CONCURRENCY_CONTENTION");
    }

    if causes.is_empty() {
        causes.push("EVENT_LOOP_OR_OS_STALL");
    }

    let primary = causes[0];
    let recommendation = match primary {
        "O_N_FULL_SCAN" => format!(
            "Replace unbounded {} with incremental SCAN/HSCAN/ZSCAN or bounded ranges.",
            upper
        ),
        "LARGE_BATCH_OR_PAYLOAD" => format!(
            "Split large {} ({} args, ~{} B) into smaller chunks or pipelines.",
            upper, argc, approx_arg_bytes
        ),
        "LUA_SCRIPT_EXECUTION" => {
            "Shorten Lua script critical section or move heavy loops out of single-shard EVAL."
                .to_string()
        }
        "MULTI_KEY_CROSS_SHARD" => {
            "Use {hash_tag} co-location so multi-key commands hit a single shard without cross-core fan-out."
                .to_string()
        }
        "MEMORY_PRESSURE_EVICTION" => {
            "Memory pressure/eviction active; raise maxmemory or enable NVMe tiering."
                .to_string()
        }
        "HIGH_CONCURRENCY_CONTENTION" => {
            "High load/fan-in; check hot keys (HOTKEYS GET) and ensure hot-key-cache / hot-slot-rebalance are enabled."
                .to_string()
        }
        _ => {
            "Check OS CPU steal, Transparent Huge Pages (THP), or disk fsync stalls on this host."
                .to_string()
        }
    };

    (primary, causes, recommendation)
}

/// Called strictly on the slow-only path inside `slowlog::log_command_if_slow`.
/// Zero overhead on normal fast commands.
pub fn record_slow_diagnosis(
    ts_unix: u64,
    cmd_name: &str,
    duration_us: u64,
    argc: usize,
    approx_arg_bytes: usize,
) {
    if autotune_mode() == AutotuneMode::Off {
        return;
    }
    let mut st = state().lock();
    let latest = st.samples_1s.back().copied().unwrap_or_default();
    let (primary_cause, causes, recommendation) =
        classify_slow_command(cmd_name, argc, approx_arg_bytes, latest);
    let id = NEXT_EVENT_ID.fetch_add(1, Ordering::Relaxed);
    if st.diagnoses.len() >= MAX_DIAGNOSES {
        st.diagnoses.pop_front();
    }
    st.diagnoses.push_back(SlowDiagnosis {
        id,
        ts_unix,
        cmd_name: cmd_name.to_string(),
        duration_us,
        argc,
        approx_arg_bytes,
        mem_pressure_pct: latest.mem_pressure_permille as f64 / 10.0,
        ops_per_sec: latest.ops_per_sec,
        primary_cause,
        causes,
        recommendation,
    });
}

/// Returns `(total_buffered, cause_counts_desc, recent_diagnoses_newest_first)`.
pub fn recent_diagnoses(limit: usize) -> (usize, Vec<(&'static str, usize)>, Vec<SlowDiagnosis>) {
    let st = state().lock();
    let total = st.diagnoses.len();
    let mut counts: hashbrown::HashMap<&'static str, usize> = hashbrown::HashMap::new();
    for d in &st.diagnoses {
        *counts.entry(d.primary_cause).or_insert(0) += 1;
    }
    let mut summary: Vec<(&'static str, usize)> = counts.into_iter().collect();
    summary.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    let recent = st
        .diagnoses
        .iter()
        .rev()
        .take(limit.clamp(1, MAX_DIAGNOSES))
        .cloned()
        .collect();
    (total, summary, recent)
}

/// Returns the most recent `limit` tuning actions / suggestions (newest first).
pub fn recent_actions(limit: usize) -> Vec<TuningAction> {
    let st = state().lock();
    st.actions
        .iter()
        .rev()
        .take(limit.clamp(1, MAX_ACTIONS))
        .cloned()
        .collect()
}

/// Emits a structured JSON diagnostic snapshot (`AUTOTUNE REPORT`) for dashboards,
/// CLI inspection, and future local small-model (SLM) root-cause analysis.
pub fn render_json_report(base_port: u16, num_shards: usize) -> String {
    let st = state().lock();
    let latest = st.samples_1s.back().copied().unwrap_or_default();
    let window_60: Vec<&MetricSample> = st.samples_1s.iter().rev().take(60).collect();
    let avg_ops_60s = if window_60.is_empty() {
        0
    } else {
        window_60.iter().map(|s| s.ops_per_sec).sum::<u64>() / window_60.len() as u64
    };
    let max_ops_60s = window_60.iter().map(|s| s.ops_per_sec).max().unwrap_or(0);
    let max_mem_pct_60s = window_60
        .iter()
        .map(|s| s.mem_pressure_permille)
        .max()
        .unwrap_or(0) as f64
        / 10.0;

    let hw_json = if let Some(plan) = crate::autoconfig::startup_plan() {
        serde_json::json!({
            "physical_cores": plan.topology.physical_cores.len(),
            "logical_cpus": plan.topology.logical_cpu_count,
            "numa_nodes": plan.topology.numa_nodes,
            "smt_enabled": plan.topology.smt_enabled,
            "cgroup_cpu_quota": plan.topology.cgroup_cpu_quota,
            "effective_memory_bytes": plan.topology.effective_memory_bytes,
            "pinned_cpus": plan.pinned_cpus,
            "reserved_irq_cpus": plan.reserved_irq_cpus,
            "auto_threads_applied": plan.auto_threads_applied,
            "auto_maxmemory_applied": plan.auto_maxmemory_applied,
        })
    } else {
        serde_json::json!(null)
    };

    let alerts_json: Vec<serde_json::Value> = st
        .alerts
        .iter()
        .rev()
        .take(20)
        .map(|a| {
            serde_json::json!({
                "id": a.id,
                "ts": a.ts_unix,
                "severity": a.severity.as_str(),
                "code": a.code,
                "message": a.message,
            })
        })
        .collect();

    let actions_json: Vec<serde_json::Value> = st
        .actions
        .iter()
        .rev()
        .take(20)
        .map(|a| {
            serde_json::json!({
                "id": a.id,
                "ts": a.ts_unix,
                "applied": a.applied,
                "parameter": a.parameter,
                "old_value": a.old_value,
                "new_value": a.new_value,
                "reason": a.reason,
            })
        })
        .collect();

    let report = serde_json::json!({
        "mode": autotune_mode().as_str(),
        "shards": num_shards,
        "hardware": hw_json,
        "current": {
            "ts": latest.ts_unix,
            "ops_per_sec": latest.ops_per_sec,
            "used_memory_bytes": latest.used_memory_bytes,
            "maxmemory_bytes": crate::tiering::get_max_memory(base_port),
            "mem_pressure_pct": latest.mem_pressure_permille as f64 / 10.0,
            "slowlog_len": latest.slowlog_len,
            "hot_key_cache": crate::hot_cache::enabled(),
            "hot_slot_rebalance": crate::router::hot_slot_rebalance_enabled(),
            "cross_shard_spin": crate::mailbox::cross_shard_spin(),
        },
        "window_60s": {
            "samples": window_60.len(),
            "avg_ops_per_sec": avg_ops_60s,
            "max_ops_per_sec": max_ops_60s,
            "max_mem_pressure_pct": max_mem_pct_60s,
        },
        "alerts": alerts_json,
        "actions": actions_json,
        "slow_diagnosis": {
            "total": st.diagnoses.len(),
            "recent": st
                .diagnoses
                .iter()
                .rev()
                .take(5)
                .map(|d| {
                    serde_json::json!({
                        "ts": d.ts_unix,
                        "cmd": d.cmd_name,
                        "duration_us": d.duration_us,
                        "argc": d.argc,
                        "arg_bytes": d.approx_arg_bytes,
                        "primary_cause": d.primary_cause,
                        "causes": d.causes,
                        "recommendation": d.recommendation,
                    })
                })
                .collect::<Vec<_>>(),
        },
    });
    report.to_string()
}

fn write_bulk_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(format!("${}\r\n", s.len()).as_bytes());
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

fn parse_limit_arg(args: &[bytes::Bytes], default_limit: usize) -> Result<usize, &'static str> {
    if args.len() < 2 {
        return Ok(default_limit);
    }
    if args.len() > 2 {
        return Err("-ERR wrong number of arguments for 'autotune' command\r\n");
    }
    std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .ok_or("-ERR value is not a positive integer or out of range\r\n")
}

/// Executes the `AUTOTUNE <subcommand>` Redis command and writes RESP2 output into `out`.
pub fn run(base_port: u16, num_shards: usize, args: &[bytes::Bytes], out: &mut Vec<u8>) {
    let Some(sub_bytes) = args.first() else {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'autotune' command\r\n");
        return;
    };
    let sub = String::from_utf8_lossy(sub_bytes).to_ascii_uppercase();
    match sub.as_str() {
        "STATUS" => {
            if args.len() != 1 {
                out.extend_from_slice(
                    b"-ERR wrong number of arguments for 'autotune|status' command\r\n",
                );
                return;
            }
            let kv = format_status_kv(base_port, num_shards);
            out.extend_from_slice(format!("*{}\r\n", kv.len() * 2).as_bytes());
            for (k, v) in kv {
                write_bulk_str(out, &k);
                write_bulk_str(out, &v);
            }
        }
        "METRICS" => {
            let limit = match parse_limit_arg(args, 60) {
                Ok(n) => n,
                Err(e) => {
                    out.extend_from_slice(e.as_bytes());
                    return;
                }
            };
            let samples = recent_metrics(limit);
            out.extend_from_slice(format!("*{}\r\n", samples.len()).as_bytes());
            for s in samples {
                out.extend_from_slice(b"*14\r\n");
                write_bulk_str(out, "ts");
                out.extend_from_slice(format!(":{}\r\n", s.ts_unix).as_bytes());
                write_bulk_str(out, "ops_per_sec");
                out.extend_from_slice(format!(":{}\r\n", s.ops_per_sec).as_bytes());
                write_bulk_str(out, "used_memory_bytes");
                out.extend_from_slice(format!(":{}\r\n", s.used_memory_bytes).as_bytes());
                write_bulk_str(out, "mem_pressure_pct");
                write_bulk_str(
                    out,
                    &format!("{:.1}", s.mem_pressure_permille as f64 / 10.0),
                );
                write_bulk_str(out, "evicted_delta");
                out.extend_from_slice(format!(":{}\r\n", s.evicted_delta).as_bytes());
                write_bulk_str(out, "hits_delta");
                out.extend_from_slice(format!(":{}\r\n", s.keyspace_hits_delta).as_bytes());
                write_bulk_str(out, "misses_delta");
                out.extend_from_slice(format!(":{}\r\n", s.keyspace_misses_delta).as_bytes());
            }
        }
        "ALERTS" => {
            let limit = match parse_limit_arg(args, 50) {
                Ok(n) => n,
                Err(e) => {
                    out.extend_from_slice(e.as_bytes());
                    return;
                }
            };
            let alerts = recent_alerts(limit);
            out.extend_from_slice(format!("*{}\r\n", alerts.len()).as_bytes());
            for a in alerts {
                out.extend_from_slice(b"*8\r\n");
                write_bulk_str(out, "ts");
                out.extend_from_slice(format!(":{}\r\n", a.ts_unix).as_bytes());
                write_bulk_str(out, "severity");
                write_bulk_str(out, a.severity.as_str());
                write_bulk_str(out, "code");
                write_bulk_str(out, &a.code);
                write_bulk_str(out, "message");
                write_bulk_str(out, &a.message);
            }
        }
        "HISTORY" => {
            let limit = match parse_limit_arg(args, 50) {
                Ok(n) => n,
                Err(e) => {
                    out.extend_from_slice(e.as_bytes());
                    return;
                }
            };
            let actions = recent_actions(limit);
            out.extend_from_slice(format!("*{}\r\n", actions.len()).as_bytes());
            for a in actions {
                out.extend_from_slice(b"*12\r\n");
                write_bulk_str(out, "ts");
                out.extend_from_slice(format!(":{}\r\n", a.ts_unix).as_bytes());
                write_bulk_str(out, "applied");
                write_bulk_str(out, if a.applied { "yes" } else { "no" });
                write_bulk_str(out, "param");
                write_bulk_str(out, &a.parameter);
                write_bulk_str(out, "old_value");
                write_bulk_str(out, &a.old_value);
                write_bulk_str(out, "new_value");
                write_bulk_str(out, &a.new_value);
                write_bulk_str(out, "reason");
                write_bulk_str(out, &a.reason);
            }
        }
        "DIAGNOSE" => {
            let limit = match parse_limit_arg(args, 20) {
                Ok(n) => n,
                Err(e) => {
                    out.extend_from_slice(e.as_bytes());
                    return;
                }
            };
            let (total, summary, recent) = recent_diagnoses(limit);
            out.extend_from_slice(b"*6\r\n");
            write_bulk_str(out, "total_diagnosed");
            out.extend_from_slice(format!(":{}\r\n", total).as_bytes());
            write_bulk_str(out, "cause_summary");
            out.extend_from_slice(format!("*{}\r\n", summary.len() * 2).as_bytes());
            for (cause, cnt) in summary {
                write_bulk_str(out, cause);
                out.extend_from_slice(format!(":{}\r\n", cnt).as_bytes());
            }
            write_bulk_str(out, "recent");
            out.extend_from_slice(format!("*{}\r\n", recent.len()).as_bytes());
            for d in recent {
                out.extend_from_slice(b"*14\r\n");
                write_bulk_str(out, "ts");
                out.extend_from_slice(format!(":{}\r\n", d.ts_unix).as_bytes());
                write_bulk_str(out, "cmd");
                write_bulk_str(out, &d.cmd_name);
                write_bulk_str(out, "duration_us");
                out.extend_from_slice(format!(":{}\r\n", d.duration_us).as_bytes());
                write_bulk_str(out, "argc");
                out.extend_from_slice(format!(":{}\r\n", d.argc).as_bytes());
                write_bulk_str(out, "arg_bytes");
                out.extend_from_slice(format!(":{}\r\n", d.approx_arg_bytes).as_bytes());
                write_bulk_str(out, "primary_cause");
                write_bulk_str(out, d.primary_cause);
                write_bulk_str(out, "recommendation");
                write_bulk_str(out, &d.recommendation);
            }
        }
        "REPORT" => {
            if args.len() != 1 {
                out.extend_from_slice(
                    b"-ERR wrong number of arguments for 'autotune|report' command\r\n",
                );
                return;
            }
            let json = render_json_report(base_port, num_shards);
            write_bulk_str(out, &json);
        }
        "HELP" => {
            let lines = [
                "AUTOTUNE STATUS -- Show current autotune mode, hardware topology, and live metrics.",
                "AUTOTUNE METRICS [count] -- Show recent 1-second time-series metric samples (default 60).",
                "AUTOTUNE ALERTS [count] -- Show recent self-monitoring anomaly alerts (default 50).",
                "AUTOTUNE HISTORY [count] -- Show recent tuning actions and suggestions (default 50).",
                "AUTOTUNE DIAGNOSE [count] -- Show zero-overhead slow-query root-cause breakdown (default 20).",
                "AUTOTUNE REPORT -- Emit structured JSON diagnostic snapshot (dashboard & SLM ready).",
            ];
            out.extend_from_slice(format!("*{}\r\n", lines.len()).as_bytes());
            for line in lines {
                write_bulk_str(out, line);
            }
        }
        _ => {
            out.extend_from_slice(
                format!("-ERR unknown subcommand '{}'. Try AUTOTUNE HELP.\r\n", sub).as_bytes(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ring_buffer_downsampling_and_memory_alert() {
        let mut st = AutotuneState::new();
        // Feed 65 seconds of high memory pressure (92% -> WARN)
        for i in 0..65u64 {
            let s = MetricSample {
                ts_unix: 1_700_000_000 + i,
                ops_per_sec: 12_000,
                used_memory_bytes: 920 * (1 << 20),
                maxmemory_bytes: 1000 * (1 << 20),
                mem_pressure_permille: 920,
                evicted_delta: 0,
                expired_delta: 5,
                keyspace_hits_delta: 1000,
                keyspace_misses_delta: 100,
                slowlog_len: 0,
                connected_clients: 10,
                max_clients: 10_000,
                slowlog_delta: 0,
                rejected_connections_delta: 0,
                repl_max_ack_lag_secs: 0,
                repl_max_obuf_pct: 0,
                cpu_max_steal_pct: 0,
                aof_fsync_ms: 0,
                io_psi_permille: 0,
            };
            ingest_and_evaluate(
                &mut st,
                s,
                s.ts_unix,
                &crate::replication::ReplicaHealthSnapshot::default(),
                AutotuneMode::Observe,
                6379,
                4,
                false,
            );
        }
        assert_eq!(st.samples_1s.len(), 65);
        assert_eq!(st.samples_1m.len(), 1);
        assert!(
            st.alerts
                .iter()
                .any(|a| a.code == "HIGH_MEMORY_PRESSURE" && a.severity == AlertSeverity::Warn)
        );
    }

    #[test]
    fn test_mode_parse_roundtrip() {
        for (input, want) in [
            ("off", AutotuneMode::Off),
            ("observe", AutotuneMode::Observe),
            ("suggest", AutotuneMode::Suggest),
            ("auto", AutotuneMode::Auto),
        ] {
            let m = AutotuneMode::parse(input).unwrap();
            assert_eq!(m, want);
            assert_eq!(m.as_str(), input);
        }
    }

    #[test]
    fn test_slow_diagnosis_root_cause_classification() {
        let base = MetricSample::default();
        let (c1, _, _) = classify_slow_command("KEYS", 2, 10, base);
        assert_eq!(c1, "O_N_FULL_SCAN");

        let (c2, _, _) = classify_slow_command("MGET", 10, 128, base);
        assert_eq!(c2, "MULTI_KEY_CROSS_SHARD");

        let (c3, _, _) = classify_slow_command("SET", 3, 128 * 1024, base);
        assert_eq!(c3, "LARGE_BATCH_OR_PAYLOAD");

        let high_mem = MetricSample {
            mem_pressure_permille: 920,
            ..Default::default()
        };
        let (c4, _, _) = classify_slow_command("GET", 2, 16, high_mem);
        assert_eq!(c4, "MEMORY_PRESSURE_EVICTION");
    }

    #[test]
    fn test_slow_replica_alert_and_master_protection() {
        let mut st = AutotuneState::new();
        let slow_snap = crate::replication::ReplicaHealthSnapshot {
            online_replicas: 2,
            max_ack_lag_secs: 12,
            max_obuf_bytes: 20 * 1024 * 1024,
            max_obuf_pct: 80,
            worst: Some(crate::replication::SlowReplicaInfo {
                id: 42,
                peer: "10.0.0.5:6379".to_string(),
                ack_lag_secs: 12,
                obuf_bytes: 20 * 1024 * 1024,
                obuf_pct: 80,
            }),
        };

        // 1. Healthy master memory (<85%): emits SLOW_REPLICA alert after 5s,
        //    but does NOT prematurely disconnect the replica.
        for i in 0..5u64 {
            let s = MetricSample {
                ts_unix: 10_000 + i,
                used_memory_bytes: 500_000_000,
                maxmemory_bytes: 1_000_000_000,
                mem_pressure_permille: 500,
                repl_max_ack_lag_secs: 12,
                repl_max_obuf_pct: 80,
                ..Default::default()
            };
            let kicked = ingest_and_evaluate(
                &mut st,
                s,
                s.ts_unix,
                &slow_snap,
                AutotuneMode::Observe,
                6379,
                4,
                false,
            );
            assert_eq!(
                kicked, None,
                "must not disconnect while master memory < 85%"
            );
        }
        assert!(
            st.alerts.iter().any(|a| a.code == "SLOW_REPLICA"),
            "expected SLOW_REPLICA alert after 5s"
        );

        // 2a. In Observe mode: emits suggestion only, does NOT kick replica.
        let mut kicked_obs = None;
        for i in 0..3u64 {
            let s = MetricSample {
                ts_unix: 10_010 + i,
                used_memory_bytes: 900_000_000,
                maxmemory_bytes: 1_000_000_000,
                mem_pressure_permille: 900,
                repl_max_ack_lag_secs: 12,
                repl_max_obuf_pct: 80,
                ..Default::default()
            };
            kicked_obs = ingest_and_evaluate(
                &mut st,
                s,
                s.ts_unix,
                &slow_snap,
                AutotuneMode::Observe,
                6379,
                4,
                false,
            );
        }
        assert_eq!(
            kicked_obs, None,
            "Observe mode must not disconnect replicas"
        );

        // 2b. In Auto mode: Master memory >= 85% for 3s + slow replica -> disconnects
        //     ONLY the worst replica (id 42) to protect master.
        //     Keep string-compression on cooldown so this parallel unit test never
        //     mutates global `STRING_COMPRESSION_ENABLED` while compact/table tests run.
        let mut st_auto = AutotuneState::new();
        st_auto
            .last_action_ts
            .insert("string-compression".to_string(), 10_100);
        let mut kicked_id = None;
        for i in 0..3u64 {
            let s = MetricSample {
                ts_unix: 10_100 + i,
                used_memory_bytes: 900_000_000,
                maxmemory_bytes: 1_000_000_000,
                mem_pressure_permille: 900,
                repl_max_ack_lag_secs: 12,
                repl_max_obuf_pct: 80,
                ..Default::default()
            };
            kicked_id = ingest_and_evaluate(
                &mut st_auto,
                s,
                s.ts_unix,
                &slow_snap,
                AutotuneMode::Auto,
                6379,
                4,
                false,
            );
        }
        assert_eq!(kicked_id, Some(42));
        assert!(
            st_auto
                .actions
                .iter()
                .any(|a| a.parameter == "slow-replica-disconnect" && a.applied)
        );
    }

    #[test]
    fn test_parse_proc_stat_cpu_steal() {
        let sample = "\
cpu  1000 10 200 5000 50 0 10 100 0 0
cpu0 500 5 100 2000 20 0 5 80 0 0
cpu1 500 5 100 3000 30 0 5 20 0 0
intr 12345
";
        let parsed = parse_proc_stat_cpu_steal(sample);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0], (0, 2710, 80));
        assert_eq!(parsed[1], (1, 3660, 20));
    }

    #[test]
    fn test_noisy_neighbor_steal_alert_and_core_avoidance() {
        let mut st = AutotuneState::new();
        let pins = vec![
            crate::autoconfig::ShardPinInfo {
                shard_id: 0,
                tid: 100,
                current_cpu: 1,
            },
            crate::autoconfig::ShardPinInfo {
                shard_id: 1,
                tid: 101,
                current_cpu: 2,
            },
        ];
        let mut steal = hashbrown::HashMap::new();
        steal.insert(1, 25); // dirty core for shard 0
        steal.insert(2, 0); // healthy core for shard 1
        steal.insert(5, 2); // spare healthy core
        steal.insert(6, 0); // cleanest spare healthy core

        // 1. No spare cores -> emits NOISY_NEIGHBOR_CORE after 5s, never steals shard 1's core!
        for i in 0..5u64 {
            let mig = evaluate_cpu_steal(
                &mut st,
                10_000 + i,
                10_000 + i,
                AutotuneMode::Auto,
                &pins,
                &[],
                &steal,
                |_, _| true,
            );
            assert_eq!(mig, None, "must not migrate when no spare core exists");
        }
        assert!(
            st.alerts.iter().any(|a| a.code == "NOISY_NEIGHBOR_CORE"),
            "expected NOISY_NEIGHBOR_CORE alert after 5s"
        );

        // 2. Spare cores available -> migrates shard 0 to cleanest spare core (CPU 6).
        let mig = evaluate_cpu_steal(
            &mut st,
            10_005,
            10_005,
            AutotuneMode::Auto,
            &pins,
            &[5, 6],
            &steal,
            |_, _| true,
        );
        assert_eq!(mig, Some((0, 1, 6)));
        assert!(
            st.actions
                .iter()
                .any(|a| a.parameter == "shard-cpu-avoidance" && a.applied)
        );

        // 3. Within 60s cooldown -> must NOT ping-pong even if steal continues.
        for i in 0..6u64 {
            let mig2 = evaluate_cpu_steal(
                &mut st,
                10_010 + i,
                10_010 + i,
                AutotuneMode::Auto,
                &pins,
                &[5, 6],
                &steal,
                |_, _| true,
            );
            assert_eq!(mig2, None, "must respect 60s anti-ping-pong cooldown");
        }
    }

    #[test]
    fn test_parse_io_psi_avg10_permille() {
        let psi = "\
some avg10=23.45 avg60=10.00 avg300=5.00 total=123456
full avg10=12.34 avg60=5.00 avg300=2.00 total=65432
";
        assert_eq!(parse_io_psi_avg10_permille(psi), 235);
        assert_eq!(parse_io_psi_avg10_permille(""), 0);
    }

    static AUTOTUNE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn test_slow_disk_io_alert_and_auto_degradation() {
        let _test_lock = AUTOTUNE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        struct ResetFlag;
        impl Drop for ResetFlag {
            fn drop(&mut self) {
                crate::aof::set_no_appendfsync_on_rewrite(false);
            }
        }
        let _guard = ResetFlag;
        crate::aof::set_no_appendfsync_on_rewrite(false);

        let mut st = AutotuneState::new();
        let empty_repl = crate::replication::ReplicaHealthSnapshot::default();
        // Observe mode: alerts & suggests only, does NOT mutate AOF durability.
        for i in 0..3u64 {
            let s = MetricSample {
                ts_unix: 20_000 + i,
                aof_fsync_ms: 150,
                io_psi_permille: 250,
                ..Default::default()
            };
            ingest_and_evaluate(
                &mut st,
                s,
                s.ts_unix,
                &empty_repl,
                AutotuneMode::Observe,
                6379,
                4,
                false,
            );
        }
        assert!(
            st.alerts.iter().any(|a| a.code == "SLOW_DISK_IO"),
            "expected SLOW_DISK_IO alert after 3s"
        );
        assert!(
            !crate::aof::no_appendfsync_on_rewrite(),
            "Observe mode must not mutate no-appendfsync-on-rewrite"
        );

        // Auto mode: automatically enables no-appendfsync-on-rewrite under sustained slow disk.
        let mut st_auto = AutotuneState::new();
        for i in 0..3u64 {
            let s = MetricSample {
                ts_unix: 20_100 + i,
                aof_fsync_ms: 150,
                io_psi_permille: 250,
                ..Default::default()
            };
            ingest_and_evaluate(
                &mut st_auto,
                s,
                s.ts_unix,
                &empty_repl,
                AutotuneMode::Auto,
                6379,
                4,
                false,
            );
        }
        assert!(
            crate::aof::no_appendfsync_on_rewrite(),
            "expected no-appendfsync-on-rewrite auto-enabled under sustained slow disk"
        );
        assert!(
            st_auto
                .actions
                .iter()
                .any(|a| a.parameter == "no-appendfsync-on-rewrite" && a.applied)
        );
    }

    #[test]
    fn test_slow_disk_quiet_ticks_and_auto_revert() {
        let _test_lock = AUTOTUNE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        struct ResetFlag;
        impl Drop for ResetFlag {
            fn drop(&mut self) {
                crate::aof::set_no_appendfsync_on_rewrite(false);
            }
        }
        let _guard = ResetFlag;
        crate::aof::set_no_appendfsync_on_rewrite(false);

        let mut st = AutotuneState::new();
        let empty_repl = crate::replication::ReplicaHealthSnapshot::default();

        // Interleave slow fsync ticks (>=100ms) with quiet ticks (0ms, no fsync completed).
        // Quiet ticks (<5 consecutive) must NOT reset slow_disk_streak.
        let pattern = [150u64, 0, 120, 0, 0, 130];
        for (idx, &fsync_ms) in pattern.iter().enumerate() {
            let ts = 30_000 + idx as u64;
            let s = MetricSample {
                ts_unix: ts,
                aof_fsync_ms: fsync_ms,
                ..Default::default()
            };
            ingest_and_evaluate(
                &mut st,
                s,
                ts,
                &empty_repl,
                AutotuneMode::Auto,
                6379,
                4,
                false,
            );
        }
        assert!(
            crate::aof::no_appendfsync_on_rewrite(),
            "slow_disk_streak should survive <5 quiet ticks and enable no-appendfsync-on-rewrite"
        );
        assert!(st.autotune_enabled_no_fsync_on_rewrite);

        // 1 healthy fsync tick (<100ms, >0) resets slow_disk_streak immediately, then
        // 59 more healthy ticks (60 total) must auto-revert no-appendfsync-on-rewrite.
        for i in 0..60u64 {
            let ts = 30_100 + i;
            let s = MetricSample {
                ts_unix: ts,
                aof_fsync_ms: 5,
                ..Default::default()
            };
            ingest_and_evaluate(
                &mut st,
                s,
                ts,
                &empty_repl,
                AutotuneMode::Auto,
                6379,
                4,
                false,
            );
        }
        assert!(
            !crate::aof::no_appendfsync_on_rewrite(),
            "expected no-appendfsync-on-rewrite auto-reverted after 60 healthy ticks"
        );
        assert!(!st.autotune_enabled_no_fsync_on_rewrite);
    }

    #[test]
    fn test_cpu_steal_ignores_missing_cpus_and_handles_failed_migration() {
        let mut st = AutotuneState::new();
        let pins = vec![crate::autoconfig::ShardPinInfo {
            shard_id: 0,
            tid: 100,
            current_cpu: 1,
        }];
        let mut steal = hashbrown::HashMap::new();
        steal.insert(1, 25); // dirty core for shard 0
        // CPU 9 is in spare_cpus but MISSING from /proc/stat -> must be ignored, NOT treated as 0% steal.
        steal.insert(5, 3); // present healthy spare

        for i in 0..4u64 {
            let mig = evaluate_cpu_steal(
                &mut st,
                10_000 + i,
                10_000 + i,
                AutotuneMode::Auto,
                &pins,
                &[9],
                &steal,
                |_, _| true,
            );
            assert_eq!(mig, None);
        }
        // Tick 5: only missing spare CPU 9 is offered -> must NOT migrate.
        let mig_missing = evaluate_cpu_steal(
            &mut st,
            10_004,
            10_004,
            AutotuneMode::Auto,
            &pins,
            &[9],
            &steal,
            |_, _| true,
        );
        assert_eq!(mig_missing, None);

        // Tick 6: valid spare CPU 5 offered, but migrate_shard_to_cpu FAILS (returns false).
        let mig_fail = evaluate_cpu_steal(
            &mut st,
            10_005,
            10_005,
            AutotuneMode::Auto,
            &pins,
            &[9, 5],
            &steal,
            |_, _| false,
        );
        assert_eq!(mig_fail, None);
        assert!(
            st.actions.is_empty(),
            "failed migration must not record an applied action"
        );
        assert!(
            !st.last_migrate_ts.contains_key(&0),
            "failed migration must not set last_migrate_ts"
        );
        assert!(
            st.steal_streak.get(&0).copied().unwrap_or(0) >= 5,
            "failed migration must not reset steal_streak"
        );

        // Tick 7: migrate_shard_to_cpu SUCCEEDS -> picks CPU 5 (ignoring missing CPU 9).
        let mig_ok = evaluate_cpu_steal(
            &mut st,
            10_006,
            10_006,
            AutotuneMode::Auto,
            &pins,
            &[9, 5],
            &steal,
            |_, _| true,
        );
        assert_eq!(mig_ok, Some((0, 1, 5)));
        assert!(
            st.actions
                .iter()
                .any(|a| a.parameter == "shard-cpu-avoidance" && a.applied)
        );
    }

    #[test]
    fn test_replica_protect_streak_resets_when_worst_replica_changes() {
        let mut st = AutotuneState::new();
        st.last_action_ts
            .insert("string-compression".to_string(), 50_000);
        let mk_snap = |id: u64| crate::replication::ReplicaHealthSnapshot {
            online_replicas: 2,
            max_ack_lag_secs: 12,
            max_obuf_bytes: 20 * 1024 * 1024,
            max_obuf_pct: 80,
            worst: Some(crate::replication::SlowReplicaInfo {
                id,
                peer: format!("10.0.0.{}:6379", id),
                ack_lag_secs: 12,
                obuf_bytes: 20 * 1024 * 1024,
                obuf_pct: 80,
            }),
        };
        let mk_sample = |ts: u64| MetricSample {
            ts_unix: ts,
            used_memory_bytes: 900_000_000,
            maxmemory_bytes: 1_000_000_000,
            mem_pressure_permille: 900,
            ..Default::default()
        };

        // 2 ticks for replica 1, then switch to replica 2 -> must NOT disconnect on tick 3.
        assert_eq!(
            ingest_and_evaluate(
                &mut st,
                mk_sample(50_000),
                50_000,
                &mk_snap(1),
                AutotuneMode::Auto,
                6379,
                4,
                false,
            ),
            None
        );
        assert_eq!(
            ingest_and_evaluate(
                &mut st,
                mk_sample(50_001),
                50_001,
                &mk_snap(1),
                AutotuneMode::Auto,
                6379,
                4,
                false,
            ),
            None
        );
        assert_eq!(
            ingest_and_evaluate(
                &mut st,
                mk_sample(50_002),
                50_002,
                &mk_snap(2),
                AutotuneMode::Auto,
                6379,
                4,
                false,
            ),
            None
        );
        assert_eq!(st.slow_replica_protect_streak, 1);
        assert_eq!(st.last_worst_replica_id, Some(2));
    }

    #[test]
    fn test_string_compression_reachable_at_80_to_84_pct_and_monotonic_cooldown() {
        let mut st = AutotuneState::new();
        let empty_repl = crate::replication::ReplicaHealthSnapshot::default();
        // 82% memory pressure (820 permille) in Suggest mode -> should suggest string-compression
        // after 3 ticks even though high_mem_streak (>=850) is 0.
        for i in 0..3u64 {
            let s = MetricSample {
                ts_unix: 60_000 + i,
                used_memory_bytes: 820_000_000,
                maxmemory_bytes: 1_000_000_000,
                mem_pressure_permille: 820,
                ..Default::default()
            };
            ingest_and_evaluate(
                &mut st,
                s,
                100 + i,
                &empty_repl,
                AutotuneMode::Suggest,
                6379,
                4,
                false,
            );
        }
        assert_eq!(st.high_mem_streak, 0);
        assert!(
            st.actions
                .iter()
                .any(|a| a.parameter == "string-compression" && !a.applied),
            "expected string-compression suggestion at 82% memory pressure"
        );

        // Simulate backward NTP wall-clock jump (ts_unix drops from 60_002 to 10_000),
        // while monotonic seconds advance past COOLDOWN_SECS (102 -> 140).
        let s_after_ntp = MetricSample {
            ts_unix: 10_000,
            used_memory_bytes: 820_000_000,
            maxmemory_bytes: 1_000_000_000,
            mem_pressure_permille: 820,
            ..Default::default()
        };
        let before = st.actions.len();
        ingest_and_evaluate(
            &mut st,
            s_after_ntp,
            140,
            &empty_repl,
            AutotuneMode::Suggest,
            6379,
            4,
            false,
        );
        assert_eq!(
            st.actions.len(),
            before + 1,
            "monotonic cooldown must not freeze on backward wall-clock jump"
        );
    }

    #[test]
    fn test_mode_toggle_resets_transient_counters() {
        let prev_mode = autotune_mode();
        struct RestoreMode(AutotuneMode);
        impl Drop for RestoreMode {
            fn drop(&mut self) {
                set_autotune_mode(self.0);
            }
        }
        let _guard = RestoreMode(prev_mode);

        set_autotune_mode(AutotuneMode::Observe);
        {
            let mut st = state().lock();
            st.has_prev = true;
            st.high_mem_streak = 5;
            st.slow_disk_streak = 4;
            st.prev_cpu_jiffies.insert(0, (100, 10));
            st.steal_streak.insert(0, 3);
        }
        set_autotune_mode(AutotuneMode::Off);
        {
            let st = state().lock();
            assert!(!st.has_prev);
            assert_eq!(st.high_mem_streak, 0);
            assert_eq!(st.slow_disk_streak, 0);
            assert!(st.prev_cpu_jiffies.is_empty());
            assert!(st.steal_streak.is_empty());
        }
    }

    #[test]
    fn test_user_override_prevents_auto_mode_clobbering() {
        let _test_lock = AUTOTUNE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev_hot_cache = crate::hot_cache::enabled();
        let prev_rebalance = crate::router::hot_slot_rebalance_enabled();
        struct Restore {
            hot_cache: bool,
            rebalance: bool,
        }
        impl Drop for Restore {
            fn drop(&mut self) {
                clear_user_override(PARAM_HOT_KEY_CACHE);
                crate::hot_cache::set_enabled(self.hot_cache);
                crate::router::set_hot_slot_rebalance(self.rebalance);
            }
        }
        let _guard = Restore {
            hot_cache: prev_hot_cache,
            rebalance: prev_rebalance,
        };

        crate::hot_cache::set_enabled(false);
        // Pin `hot-key-cache` as user-overridden; leave `hot-slot-rebalance` unpinned.
        mark_user_override(PARAM_HOT_KEY_CACHE);
        assert!(is_user_overridden(PARAM_HOT_KEY_CACHE));

        let mut st = AutotuneState::new();
        let empty_repl = crate::replication::ReplicaHealthSnapshot::default();
        for i in 0..5u64 {
            let s = MetricSample {
                ts_unix: 70_000 + i,
                ops_per_sec: 60_000,
                keyspace_hits_delta: 2_000,
                keyspace_misses_delta: 100,
                ..Default::default()
            };
            ingest_and_evaluate(
                &mut st,
                s,
                70_000 + i,
                &empty_repl,
                AutotuneMode::Auto,
                19_678,
                4,
                false,
            );
        }

        assert!(
            !crate::hot_cache::enabled(),
            "Auto mode must not clobber user-pinned hot-key-cache"
        );
        assert!(
            st.actions.iter().any(|a| {
                a.parameter == "hot-key-cache"
                    && !a.applied
                    && a.reason.contains("pinned by user config")
            }),
            "expected AUTOTUNE SUGGEST entry explaining hot-key-cache is pinned by user config"
        );
    }

    #[test]
    fn test_tiered_offload_threshold_symmetric_recovery() {
        let _test_lock = AUTOTUNE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let test_port: u16 = 19_679;
        crate::tiering::set_offload_threshold_pct(test_port, 60);

        let mut st = AutotuneState::new();
        // Keep string-compression on cooldown so parallel tests don't see global changes.
        st.last_action_ts
            .insert("string-compression".to_string(), 80_000);
        let empty_repl = crate::replication::ReplicaHealthSnapshot::default();

        // 1. Sustained high memory pressure (>=88% for 5 ticks) -> lowers 60 -> 55.
        for i in 0..5u64 {
            let ts = 80_000 + i;
            let s = MetricSample {
                ts_unix: ts,
                used_memory_bytes: 900_000_000,
                maxmemory_bytes: 1_000_000_000,
                mem_pressure_permille: 900,
                ..Default::default()
            };
            ingest_and_evaluate(
                &mut st,
                s,
                ts,
                &empty_repl,
                AutotuneMode::Auto,
                test_port,
                4,
                true,
            );
        }
        assert_eq!(crate::tiering::get_offload_threshold_pct(test_port), 55);
        assert_eq!(st.autotune_lowered_tier_threshold, Some(60));

        // 2. 60 consecutive healthy low-memory ticks (<60%) -> steps back up 55 -> 60.
        for i in 0..60u64 {
            let ts = 80_050 + i;
            let s = MetricSample {
                ts_unix: ts,
                used_memory_bytes: 400_000_000,
                maxmemory_bytes: 1_000_000_000,
                mem_pressure_permille: 400,
                ..Default::default()
            };
            ingest_and_evaluate(
                &mut st,
                s,
                ts,
                &empty_repl,
                AutotuneMode::Auto,
                test_port,
                4,
                true,
            );
        }
        assert_eq!(
            crate::tiering::get_offload_threshold_pct(test_port),
            60,
            "expected tiered-offload-threshold to recover +5% back to original 60"
        );
        assert_eq!(st.autotune_lowered_tier_threshold, None);
        assert!(
            st.actions.iter().any(|a| {
                a.parameter == "tiered-offload-threshold"
                    && a.applied
                    && a.old_value == "55"
                    && a.new_value == "60"
            }),
            "expected applied recovery action 55 -> 60"
        );
    }

    #[test]
    fn test_cross_shard_spin_low_load_recovers_to_zero() {
        let _test_lock = AUTOTUNE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev_spin = crate::mailbox::cross_shard_spin();
        struct RestoreSpin(usize);
        impl Drop for RestoreSpin {
            fn drop(&mut self) {
                crate::mailbox::set_cross_shard_spin(self.0);
            }
        }
        let _guard = RestoreSpin(prev_spin);

        crate::mailbox::set_cross_shard_spin(50);
        let mut st = AutotuneState::new();
        let empty_repl = crate::replication::ReplicaHealthSnapshot::default();
        for i in 0..30u64 {
            let ts = 90_000 + i;
            let s = MetricSample {
                ts_unix: ts,
                ops_per_sec: 100,
                ..Default::default()
            };
            ingest_and_evaluate(
                &mut st,
                s,
                ts,
                &empty_repl,
                AutotuneMode::Auto,
                19_680,
                4,
                false,
            );
        }
        assert_eq!(
            crate::mailbox::cross_shard_spin(),
            0,
            "cross-shard-spin should recover all the way down to 0 under sustained low load"
        );
    }
}
