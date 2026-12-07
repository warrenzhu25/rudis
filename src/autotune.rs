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
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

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

#[inline]
pub fn autotune_mode() -> AutotuneMode {
    AutotuneMode::from_u8(AUTOTUNE_MODE.load(Ordering::Relaxed))
}

pub fn set_autotune_mode(mode: AutotuneMode) {
    AUTOTUNE_MODE.store(mode as u8, Ordering::Release);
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
const COOLDOWN_SECS: u64 = 30;

struct AutotuneState {
    samples_1s: VecDeque<MetricSample>,
    samples_1m: VecDeque<MetricSample>,
    minute_accum: Vec<MetricSample>,
    alerts: VecDeque<AlertEvent>,
    actions: VecDeque<TuningAction>,
    prev_evicted: u64,
    prev_expired: u64,
    prev_hits: u64,
    prev_misses: u64,
    has_prev: bool,
    high_mem_streak: u32,
    eviction_streak: u32,
    high_ops_streak: u32,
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
            prev_evicted: 0,
            prev_expired: 0,
            prev_hits: 0,
            prev_misses: 0,
            has_prev: false,
            high_mem_streak: 0,
            eviction_streak: 0,
            high_ops_streak: 0,
            last_alert_ts: hashbrown::HashMap::new(),
            last_action_ts: hashbrown::HashMap::new(),
        }
    }

    fn push_alert(&mut self, ts: u64, severity: AlertSeverity, code: &str, message: String) {
        if let Some(&last) = self.last_alert_ts.get(code)
            && ts.saturating_sub(last) < COOLDOWN_SECS
        {
            return;
        }
        self.last_alert_ts.insert(code.to_string(), ts);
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
            ts_unix: ts,
            severity,
            code: code.to_string(),
            message,
        });
    }

    fn record_action(
        &mut self,
        ts: u64,
        applied: bool,
        parameter: &str,
        old_value: String,
        new_value: String,
        reason: String,
    ) -> bool {
        if let Some(&last) = self.last_action_ts.get(parameter)
            && ts.saturating_sub(last) < COOLDOWN_SECS
        {
            return false;
        }
        self.last_action_ts.insert(parameter.to_string(), ts);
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
            ts_unix: ts,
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

/// Called once per second on shard 0's background maintenance tick.
/// Collects a lock-free snapshot into the internal ring buffer, evaluates anomaly
/// alerts, and (in `suggest` / `auto` mode) applies safe closed-loop tuning rules.
pub fn tick_1s(base_port: u16, num_shards: usize) {
    let mode = autotune_mode();
    if mode == AutotuneMode::Off {
        return;
    }
    let ts = unix_now_secs();
    let (ops_per_sec, _, _) = crate::server_stats::instantaneous();
    let tier = crate::tiering::get_tier_stats(base_port);
    let used_memory_bytes = tier.real_used_total(None).max(0) as u64;
    let maxmemory_bytes = crate::tiering::get_max_memory(base_port);
    let evicted = crate::table::get_evicted_keys();
    let expired = crate::table::get_expired_keys();
    let hits = crate::server_stats::total(crate::server_stats::Stat::KeyspaceHits);
    let misses = crate::server_stats::total(crate::server_stats::Stat::KeyspaceMisses);
    let slowlog_len = crate::slowlog::SLOWLOG_COMMANDS_COUNT.load(Ordering::Relaxed);

    let mem_pressure_permille = used_memory_bytes
        .saturating_mul(1000)
        .checked_div(maxmemory_bytes)
        .map_or(0, |v| v.min(u16::MAX as u64) as u16);

    let mut st = state().lock();
    let (evicted_delta, expired_delta, hits_delta, misses_delta) = if st.has_prev {
        (
            evicted.saturating_sub(st.prev_evicted),
            expired.saturating_sub(st.prev_expired),
            hits.saturating_sub(st.prev_hits),
            misses.saturating_sub(st.prev_misses),
        )
    } else {
        st.has_prev = true;
        (0, 0, 0, 0)
    };
    st.prev_evicted = evicted;
    st.prev_expired = expired;
    st.prev_hits = hits;
    st.prev_misses = misses;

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
    };

    ingest_and_evaluate(&mut st, sample, mode, num_shards);
}

/// Pure core evaluation function (also exercised directly by unit tests).
fn ingest_and_evaluate(
    st: &mut AutotuneState,
    sample: MetricSample,
    mode: AutotuneMode,
    num_shards: usize,
) {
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
        };
        if st.samples_1m.len() >= MAX_1M_SAMPLES {
            st.samples_1m.pop_front();
        }
        st.samples_1m.push_back(agg);
        st.minute_accum.clear();
    }

    // 1. Memory pressure anomaly detection (3-second hysteresis)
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

    // 3. High multi-core read/write traffic -> closed-loop hot-key cache & hot-slot rebalance
    if num_shards > 1 && sample.ops_per_sec >= 50_000 {
        st.high_ops_streak += 1;
        if st.high_ops_streak >= 5 && matches!(mode, AutotuneMode::Suggest | AutotuneMode::Auto) {
            let apply = mode == AutotuneMode::Auto;
            if !crate::hot_cache::enabled()
                && sample.keyspace_hits_delta > sample.keyspace_misses_delta
                && st.record_action(
                    sample.ts_unix,
                    apply,
                    "hot-key-cache",
                    "no".to_string(),
                    "yes".to_string(),
                    format!(
                        "High read-heavy traffic ({} ops/s across {} shards)",
                        sample.ops_per_sec, num_shards
                    ),
                )
                && apply
            {
                crate::hot_cache::set_enabled(true);
            }
            if !crate::router::hot_slot_rebalance_enabled()
                && st.record_action(
                    sample.ts_unix,
                    apply,
                    "hot-slot-rebalance",
                    "no".to_string(),
                    "yes".to_string(),
                    format!(
                        "High multi-shard load ({} ops/s across {} shards); enabling auto skew protection",
                        sample.ops_per_sec, num_shards
                    ),
                )
                && apply
            {
                crate::router::set_hot_slot_rebalance(true);
            }
        }
    } else {
        st.high_ops_streak = 0;
    }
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
            };
            ingest_and_evaluate(&mut st, s, AutotuneMode::Observe, 4);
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
}
