//! Unified Real-Time Observability Engine (Metrics + Logs + Traces) for Rudis.
//!
//! Partitioning design (Direction 1 — pure native, zero external OLAP runtime):
//! - **Traces + `trace_id`-tagged Logs**: sharded together by `hash(trace_id) % 32`
//!   so fetching a trace's full span tree + every correlated log is a single-shard,
//!   zero-cross-shard local lookup, while random UUID `trace_id`s distribute load
//!   uniformly with zero service hotspots.
//! - **Untagged Logs**: sharded by `hash(service) % 32`.
//! - **Metrics**: stored in `crate::timeseries` (32-shard Gorilla-compressed TSDB +
//!   Inverted Label Index) and correlated in ~70µs by `(service, [start_ts, end_ts])`.

pub mod grpc;
pub mod http;

use parking_lot::RwLock;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

const OBS_SHARDS: usize = 32;
const DEFAULT_MAX_LOGS_PER_SHARD: usize = 32_768;
const DEFAULT_MAX_TRACES_PER_SHARD: usize = 8_192;
const MAX_COLD_TRACE_INDEX_PER_SHARD: usize = 131_072;
const COLD_PARQUET_FLUSH_BATCH_SIZE: usize = 128;
const MAX_COLD_PARQUET_SEGMENTS: usize = 1024;
const DEFAULT_OBS_RETENTION_SECS: u64 = 86_400; // 24 hours
const OBS_WAL_SPAN_MAGIC: &[u8; 4] = b"OBSS";
const OBS_WAL_LOG_MAGIC: &[u8; 4] = b"OBSL";
const OBS_BUNDLE_MAGIC: &[u8; 4] = b"OBSB";
pub(crate) const MAX_OBS_DECOMPRESSED: usize = 32 * 1024 * 1024;

pub static OBS_SPANS_INGESTED_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_LOGS_INGESTED_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_CORRELATE_QUERIES_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_EVICTED_TRACES_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_EVICTED_LOGS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_S3_ARCHIVED_TRACES_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_S3_COLD_READS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_COLD_PARQUET_FLUSHES_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_COLD_PARQUET_READS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_COLD_SPAN_PARQUET_FLUSHES_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_COLD_SPAN_PARQUET_READS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_TRACES_SAMPLED_KEPT: AtomicU64 = AtomicU64::new(0);
pub static OBS_TRACES_SAMPLED_DROPPED: AtomicU64 = AtomicU64::new(0);

const DEFAULT_OBS_TAIL_SAMPLE_RATE_PCT: u32 = 100;
const DEFAULT_OBS_TAIL_SLOW_THRESHOLD_MS: u64 = 500;
const UNSET_U32: u32 = u32::MAX;
const UNSET_U64: u64 = u64::MAX;

static OBS_RETENTION_SECS: AtomicU64 = AtomicU64::new(0);
static OBS_MAX_TRACES_PER_SHARD: AtomicU64 = AtomicU64::new(0);
static OBS_MAX_LOGS_PER_SHARD: AtomicU64 = AtomicU64::new(0);
static OBS_TAIL_SAMPLE_RATE_PCT: AtomicU32 = AtomicU32::new(UNSET_U32);
static OBS_TAIL_SLOW_THRESHOLD_MS: AtomicU64 = AtomicU64::new(UNSET_U64);

/// Returns the active retention window in seconds (env `RUDIS_OBS_RETENTION_SECS`, default 24h).
pub fn obs_retention_secs() -> u64 {
    let v = OBS_RETENTION_SECS.load(Ordering::Relaxed);
    if v > 0 {
        return v;
    }
    std::env::var("RUDIS_OBS_RETENTION_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_OBS_RETENTION_SECS)
}

pub fn set_obs_retention_secs(secs: u64) {
    OBS_RETENTION_SECS.store(secs, Ordering::Relaxed);
}

fn max_traces_per_shard() -> usize {
    let v = OBS_MAX_TRACES_PER_SHARD.load(Ordering::Relaxed) as usize;
    if v > 0 {
        return v;
    }
    static ENV_DEFAULT: OnceLock<usize> = OnceLock::new();
    *ENV_DEFAULT.get_or_init(|| {
        std::env::var("RUDIS_OBS_MAX_TRACES_PER_SHARD")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_TRACES_PER_SHARD)
    })
}

pub fn set_obs_max_traces_per_shard(n: usize) {
    OBS_MAX_TRACES_PER_SHARD.store(n as u64, Ordering::Relaxed);
}

fn max_logs_per_shard() -> usize {
    let v = OBS_MAX_LOGS_PER_SHARD.load(Ordering::Relaxed) as usize;
    if v > 0 {
        return v;
    }
    static ENV_DEFAULT: OnceLock<usize> = OnceLock::new();
    *ENV_DEFAULT.get_or_init(|| {
        std::env::var("RUDIS_OBS_MAX_LOGS_PER_SHARD")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_LOGS_PER_SHARD)
    })
}

pub fn set_obs_max_logs_per_shard(n: usize) {
    OBS_MAX_LOGS_PER_SHARD.store(n as u64, Ordering::Relaxed);
}

/// Returns the active tail-based trace sample rate percentage `[0..=100]`
/// (env `RUDIS_OBS_TAIL_SAMPLE_RATE_PCT`, default `100` = keep all traces).
pub fn obs_tail_sample_rate_pct() -> u32 {
    let v = OBS_TAIL_SAMPLE_RATE_PCT.load(Ordering::Relaxed);
    if v != UNSET_U32 {
        return v.min(100);
    }
    static ENV_DEFAULT: OnceLock<u32> = OnceLock::new();
    *ENV_DEFAULT.get_or_init(|| {
        std::env::var("RUDIS_OBS_TAIL_SAMPLE_RATE_PCT")
            .ok()
            .and_then(|s| s.parse::<u32>().ok())
            .map(|n| n.min(100))
            .unwrap_or(DEFAULT_OBS_TAIL_SAMPLE_RATE_PCT)
    })
}

/// Sets the runtime tail-based trace sample rate percentage (clamped to `0..=100`).
pub fn set_obs_tail_sample_rate_pct(pct: u32) {
    OBS_TAIL_SAMPLE_RATE_PCT.store(pct.min(100), Ordering::Relaxed);
}

/// Returns the slow-trace latency threshold in milliseconds for tail-based sampling
/// (env `RUDIS_OBS_TAIL_SLOW_THRESHOLD_MS`, default `500` ms).
pub fn obs_tail_slow_threshold_ms() -> u64 {
    let v = OBS_TAIL_SLOW_THRESHOLD_MS.load(Ordering::Relaxed);
    if v != UNSET_U64 {
        return v;
    }
    static ENV_DEFAULT: OnceLock<u64> = OnceLock::new();
    *ENV_DEFAULT.get_or_init(|| {
        std::env::var("RUDIS_OBS_TAIL_SLOW_THRESHOLD_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(DEFAULT_OBS_TAIL_SLOW_THRESHOLD_MS)
    })
}

/// Sets the runtime slow-trace latency threshold in milliseconds for tail-based sampling.
pub fn set_obs_tail_slow_threshold_ms(ms: u64) {
    OBS_TAIL_SLOW_THRESHOLD_MS.store(ms, Ordering::Relaxed);
}

/// Returns `(rate_pct, slow_threshold_ms, kept, dropped)` for tail-based trace sampling.
pub fn tail_sampling_stats() -> (u32, u64, u64, u64) {
    (
        obs_tail_sample_rate_pct(),
        obs_tail_slow_threshold_ms(),
        OBS_TRACES_SAMPLED_KEPT.load(Ordering::Relaxed),
        OBS_TRACES_SAMPLED_DROPPED.load(Ordering::Relaxed),
    )
}

/// Tail-based trace sampling decision:
/// - If `rate_pct >= 100`, always keeps the trace.
/// - If ANY span has `status == "ERROR"` (case-insensitive) or duration `>= slow_threshold_ms`
///   (or the overall trace duration is `>= slow_threshold_ms`), ALWAYS keeps the trace (100% retention).
/// - Otherwise deterministically hashes `trace_id` (`xxh3_64(trace_id) % 100 < rate_pct`)
///   so every span of the same trace makes the exact same keep/drop decision.
pub fn should_keep_trace_tail(trace_id: &str, spans: &[SpanRecord]) -> bool {
    let rate_pct = obs_tail_sample_rate_pct();
    if rate_pct >= 100 {
        return true;
    }
    let slow_threshold_ns = obs_tail_slow_threshold_ms().saturating_mul(1_000_000);
    let mut min_start = u64::MAX;
    let mut max_end = 0u64;
    for s in spans {
        if s.status.eq_ignore_ascii_case("ERROR") {
            return true;
        }
        if s.duration_ns() >= slow_threshold_ns {
            return true;
        }
        if s.start_ns > 0 {
            min_start = min_start.min(s.start_ns);
        }
        max_end = max_end.max(s.end_ns);
    }
    if min_start != u64::MAX && max_end.saturating_sub(min_start) >= slow_threshold_ns {
        return true;
    }
    if rate_pct == 0 {
        return false;
    }
    (xxhash_rust::xxh3::xxh3_64(trace_id.as_bytes()) % 100) < rate_pct as u64
}

#[derive(Debug, Clone)]
pub struct SpanRecord {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub service: String,
    pub operation: String,
    pub start_ns: u64,
    pub end_ns: u64,
    pub status: String,
    pub attrs: BTreeMap<String, String>,
}

impl SpanRecord {
    #[inline]
    pub fn duration_ns(&self) -> u64 {
        self.end_ns.saturating_sub(self.start_ns)
    }
}

#[derive(Debug, Clone)]
pub struct LogRecord {
    pub ts_ns: u64,
    pub service: String,
    pub severity: String,
    pub trace_id: String,
    pub span_id: String,
    pub body: String,
    pub attrs: BTreeMap<String, String>,
}

/// Metadata manifest for a cold GZIP-compressed Parquet log segment on disk,
/// with time bounds, service set, and a 512-bit 2-hash token bloom filter for zero-I/O pruning.
#[derive(Debug, Clone)]
pub struct ColdParquetLogSegment {
    pub path: PathBuf,
    pub min_ts_ns: u64,
    pub max_ts_ns: u64,
    pub row_count: usize,
    pub services: HashSet<String>,
    pub token_bloom: [u64; 8],
}

/// Metadata manifest for a cold GZIP-compressed Parquet span segment on disk,
/// with time bounds, compressed size, and 512-bit 2-hash `trace_id` & `service` bloom filters
/// for zero-I/O segment pruning.
#[derive(Debug, Clone)]
pub struct ColdParquetSpanSegment {
    pub path: PathBuf,
    pub min_ts_ns: u64,
    pub max_ts_ns: u64,
    pub span_count: usize,
    pub compressed_bytes: usize,
    pub trace_id_bloom: [u64; 8],
    pub service_bloom: [u64; 8],
}

#[inline]
fn bloom_bit_positions(token: &str) -> (usize, usize) {
    let mut stack = [0u8; 64];
    let h128 = if token.len() <= stack.len() {
        for (dst, &b) in stack.iter_mut().zip(token.as_bytes()) {
            *dst = b.to_ascii_lowercase();
        }
        xxhash_rust::xxh3::xxh3_128(&stack[..token.len()])
    } else {
        let lower = token.to_ascii_lowercase();
        xxhash_rust::xxh3::xxh3_128(lower.as_bytes())
    };
    let b1 = (h128 as usize) & 511;
    let b2 = ((h128 >> 64) as usize) & 511;
    (b1, b2)
}

/// Inserts `token` (case-insensitively) into a 512-bit 2-hash xxh3 bloom filter.
pub fn bloom_insert(bloom: &mut [u64; 8], token: &str) {
    let (b1, b2) = bloom_bit_positions(token);
    bloom[b1 >> 6] |= 1u64 << (b1 & 63);
    bloom[b2 >> 6] |= 1u64 << (b2 & 63);
}

/// Returns `true` if `token` (case-insensitively) may be present in the 512-bit bloom filter.
pub fn bloom_may_contain(bloom: &[u64; 8], token: &str) -> bool {
    let (b1, b2) = bloom_bit_positions(token);
    (bloom[b1 >> 6] & (1u64 << (b1 & 63))) != 0 && (bloom[b2 >> 6] & (1u64 << (b2 & 63))) != 0
}

struct ObsShard {
    /// `trace_id -> Vec<SpanRecord>`
    traces: HashMap<String, Vec<SpanRecord>>,
    trace_order: VecDeque<String>,
    /// `trace_id -> Vec<LogRecord>` (colocated on the exact same shard as `traces`!)
    trace_logs: HashMap<String, Vec<LogRecord>>,
    trace_logs_order: VecDeque<String>,
    /// Bounded recent log ring for Loki / keyword queries: `(seq, LogRecord)`.
    recent_logs: VecDeque<(u64, LogRecord)>,
    next_log_seq: u64,
    log_evictions_since_prune: usize,
    /// Full-text token inverted index (`lowercase_token -> posting list of log seqs`).
    token_index: HashMap<String, VecDeque<u64>>,
    /// Cold-archived traces stored in S3: `trace_id -> full S3 object key`.
    cold_trace_index: HashMap<String, String>,
    cold_trace_order: VecDeque<String>,
    /// Traces already evaluated and kept by tail-based sampling (avoids double-counting).
    sampled_kept: HashSet<String>,
}

fn is_safe_trace_id(tid: &str) -> bool {
    !tid.is_empty()
        && tid.len() <= 128
        && tid
            .bytes()
            .all(|b| b.is_ascii_hexdigit() || b == b'_' || b == b'-')
}

fn extract_log_tokens(body: &str) -> Vec<String> {
    let mut seen = BTreeSet::new();
    for tok in body.split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-') {
        if tok.len() >= 3 && tok.len() <= 64 {
            seen.insert(tok.to_ascii_lowercase());
            if seen.len() >= 32 {
                break;
            }
        }
    }
    seen.into_iter().collect()
}

impl ObsShard {
    fn new() -> Self {
        Self {
            traces: HashMap::new(),
            trace_order: VecDeque::new(),
            trace_logs: HashMap::new(),
            trace_logs_order: VecDeque::new(),
            recent_logs: VecDeque::new(),
            next_log_seq: 1,
            log_evictions_since_prune: 0,
            token_index: HashMap::new(),
            cold_trace_index: HashMap::new(),
            cold_trace_order: VecDeque::new(),
            sampled_kept: HashSet::new(),
        }
    }

    fn prune_token_index(&mut self) {
        if let Some(&(min_seq, _)) = self.recent_logs.front() {
            self.token_index.retain(|_, list| {
                while list.front().is_some_and(|&s| s < min_seq) {
                    list.pop_front();
                }
                !list.is_empty()
            });
        } else {
            self.token_index.clear();
        }
    }

    fn record_cold_trace(&mut self, tid: String, s3_key: String) {
        if !self.cold_trace_index.contains_key(&tid) {
            self.cold_trace_order.push_back(tid.clone());
            while self.cold_trace_order.len() > MAX_COLD_TRACE_INDEX_PER_SHARD {
                if let Some(oldest) = self.cold_trace_order.pop_front() {
                    self.cold_trace_index.remove(&oldest);
                }
            }
        }
        self.cold_trace_index.insert(tid, s3_key);
    }

    fn evict_trace_and_archive(&mut self, base_port: u16, old_tid: String) -> Vec<SpanRecord> {
        let was_already_kept = self.sampled_kept.remove(&old_tid);
        let spans = self.traces.remove(&old_tid).unwrap_or_default();
        let logs = self.trace_logs.remove(&old_tid).unwrap_or_default();
        if spans.is_empty() && logs.is_empty() {
            return Vec::new();
        }
        OBS_EVICTED_TRACES_TOTAL.fetch_add(1, Ordering::Relaxed);
        if !spans.is_empty() && obs_tail_sample_rate_pct() < 100 {
            if !should_keep_trace_tail(&old_tid, &spans) {
                OBS_TRACES_SAMPLED_DROPPED.fetch_add(1, Ordering::Relaxed);
                return Vec::new();
            } else if !was_already_kept {
                OBS_TRACES_SAMPLED_KEPT.fetch_add(1, Ordering::Relaxed);
            }
        }
        if base_port > 0
            && is_safe_trace_id(&old_tid)
            && crate::s3::get_s3_config(base_port).is_some()
        {
            let payload = encode_trace_bundle(&spans, &logs);
            let rel_key = format!("obs/traces/{}.bin", old_tid);
            if let Some(full_key) = crate::s3::enqueue_obs_upload(base_port, &rel_key, payload) {
                OBS_S3_ARCHIVED_TRACES_TOTAL.fetch_add(1, Ordering::Relaxed);
                self.record_cold_trace(old_tid, full_key);
            }
        }
        spans
    }

    /// Applies tail-based sampling across all hot traces in this shard, keeping 100% of
    /// `ERROR` and slow (`>= slow_threshold_ms`) traces and deterministically sampling
    /// fast healthy traces by `xxh3_64(trace_id) % 100 < rate_pct`.
    /// Returns `(newly_kept, dropped)`.
    fn apply_tail_sampling(&mut self) -> (usize, usize) {
        if obs_tail_sample_rate_pct() >= 100 {
            return (0, 0);
        }
        let mut to_drop = Vec::new();
        let mut newly_kept = 0usize;
        for (tid, spans) in &self.traces {
            if should_keep_trace_tail(tid, spans) {
                if self.sampled_kept.insert(tid.clone()) {
                    newly_kept += 1;
                }
            } else {
                to_drop.push(tid.clone());
            }
        }
        let dropped = to_drop.len();
        if !to_drop.is_empty() {
            let drop_set: HashSet<&str> = to_drop.iter().map(String::as_str).collect();
            self.trace_order.retain(|t| !drop_set.contains(t.as_str()));
            for tid in &to_drop {
                self.traces.remove(tid);
                self.sampled_kept.remove(tid);
            }
        }
        (newly_kept, dropped)
    }

    fn insert_span(
        &mut self,
        base_port: u16,
        span: SpanRecord,
    ) -> (Vec<(String, String)>, Vec<SpanRecord>) {
        let tid = span.trace_id.clone();
        let max_traces = max_traces_per_shard();
        let mut evicted_spans = Vec::new();
        if !self.traces.contains_key(&tid) {
            self.trace_order.push_back(tid.clone());
            while self.trace_order.len() > max_traces {
                if let Some(old_tid) = self.trace_order.pop_front() {
                    evicted_spans.extend(self.evict_trace_and_archive(base_port, old_tid));
                }
            }
        }
        // Check existing spans on this shard for Service Graph edge detection
        // (both parent-arrived-first and child-arrived-before-parent orders).
        let mut sg_edges = Vec::new();
        if let Some(existing) = self.traces.get(&tid) {
            if !span.parent_span_id.is_empty()
                && let Some(p) = existing
                    .iter()
                    .find(|p| p.span_id == span.parent_span_id && p.service != span.service)
            {
                sg_edges.push((p.service.clone(), span.service.clone()));
            }
            if !span.span_id.is_empty() {
                for c in existing {
                    if c.parent_span_id == span.span_id && c.service != span.service {
                        sg_edges.push((span.service.clone(), c.service.clone()));
                    }
                }
            }
        }
        self.traces.entry(tid).or_default().push(span);
        (sg_edges, evicted_spans)
    }

    fn insert_log(&mut self, log: LogRecord) -> Vec<LogRecord> {
        if !log.trace_id.is_empty() {
            let is_new = !self.trace_logs.contains_key(&log.trace_id);
            let entry = self.trace_logs.entry(log.trace_id.clone()).or_default();
            if entry.len() < 4096 {
                entry.push(log.clone());
            }
            if is_new {
                self.trace_logs_order.push_back(log.trace_id.clone());
                let max_trace_logs = max_traces_per_shard().saturating_mul(2).max(16);
                while self.trace_logs.len() > max_trace_logs {
                    let Some(old_tid) = self.trace_logs_order.pop_front() else {
                        break;
                    };
                    if !self.traces.contains_key(&old_tid) {
                        self.trace_logs.remove(&old_tid);
                    }
                }
            }
        }
        let seq = self.next_log_seq;
        self.next_log_seq = self.next_log_seq.wrapping_add(1).max(1);
        for tok in extract_log_tokens(&log.body) {
            let list = self.token_index.entry(tok).or_default();
            list.push_back(seq);
            if list.len() > 4096 {
                list.pop_front();
            }
        }
        let max_logs = max_logs_per_shard();
        self.recent_logs.push_back((seq, log));
        let mut evicted = Vec::new();
        while self.recent_logs.len() > max_logs {
            if let Some((_, old_log)) = self.recent_logs.pop_front() {
                evicted.push(old_log);
            }
            OBS_EVICTED_LOGS_TOTAL.fetch_add(1, Ordering::Relaxed);
            self.log_evictions_since_prune += 1;
        }
        if self.log_evictions_since_prune >= 1024 {
            self.log_evictions_since_prune = 0;
            self.prune_token_index();
        }
        evicted
    }

    fn evict_expired(&mut self, base_port: u16, cutoff_ns: u64) -> (usize, usize) {
        let mut expired_tids = Vec::new();
        for (tid, spans) in &self.traces {
            let latest = spans
                .iter()
                .map(|s| s.end_ns.max(s.start_ns))
                .max()
                .unwrap_or(0);
            if latest > 0 && latest < cutoff_ns {
                expired_tids.push(tid.clone());
            }
        }
        let evicted_traces = expired_tids.len();
        if !expired_tids.is_empty() {
            let expired_set: BTreeSet<&str> = expired_tids.iter().map(String::as_str).collect();
            self.trace_order
                .retain(|t| !expired_set.contains(t.as_str()));
            for tid in expired_tids {
                let _ = self.evict_trace_and_archive(base_port, tid);
            }
        }

        // Prune orphan trace_logs (not in self.traces and older than cutoff_ns).
        let traces = &self.traces;
        self.trace_logs.retain(|tid, logs| {
            if traces.contains_key(tid) {
                return true;
            }
            if logs.is_empty() {
                return false;
            }
            let latest = logs.iter().map(|l| l.ts_ns).max().unwrap_or(0);
            latest == 0 || latest >= cutoff_ns
        });
        let trace_logs = &self.trace_logs;
        self.trace_logs_order
            .retain(|tid| trace_logs.contains_key(tid));

        let before_logs = self.recent_logs.len();
        self.recent_logs
            .retain(|(_, l)| l.ts_ns == 0 || l.ts_ns >= cutoff_ns);
        let evicted_logs = before_logs.saturating_sub(self.recent_logs.len());
        if evicted_logs > 0 {
            OBS_EVICTED_LOGS_TOTAL.fetch_add(evicted_logs as u64, Ordering::Relaxed);
        }
        self.log_evictions_since_prune = 0;
        self.prune_token_index();
        (evicted_traces, evicted_logs)
    }
}

struct ObsEngine {
    shards: [RwLock<ObsShard>; OBS_SHARDS],
    cold_log_segments: RwLock<Vec<ColdParquetLogSegment>>,
    cold_span_segments: RwLock<Vec<ColdParquetSpanSegment>>,
    cold_parquet_dir: RwLock<Option<PathBuf>>,
    cold_parquet_dirs_by_port: RwLock<HashMap<u16, PathBuf>>,
    pending_cold_logs: parking_lot::Mutex<Vec<LogRecord>>,
    pending_cold_spans: parking_lot::Mutex<Vec<SpanRecord>>,
    next_cold_seg_id: AtomicU64,
}

impl ObsEngine {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| RwLock::new(ObsShard::new())),
            cold_log_segments: RwLock::new(Vec::new()),
            cold_span_segments: RwLock::new(Vec::new()),
            cold_parquet_dir: RwLock::new(None),
            cold_parquet_dirs_by_port: RwLock::new(HashMap::new()),
            pending_cold_logs: parking_lot::Mutex::new(Vec::new()),
            pending_cold_spans: parking_lot::Mutex::new(Vec::new()),
            next_cold_seg_id: AtomicU64::new(1),
        }
    }

    #[inline]
    fn shard_idx(key: &str) -> usize {
        (crate::table::hash_key(key.as_bytes()) as usize) & (OBS_SHARDS - 1)
    }
}

static OBS_ENGINE: OnceLock<ObsEngine> = OnceLock::new();

fn obs_engine() -> &'static ObsEngine {
    OBS_ENGINE.get_or_init(ObsEngine::new)
}

/// Configures the directory where evicted logs are automatically flushed as GZIP-compressed
/// Apache Parquet v1 segments. Pass `None` to disable cold Parquet tiering for `port`.
pub fn set_obs_parquet_dir(port: u16, dir: Option<PathBuf>) {
    let eng = obs_engine();
    if port > 0 {
        let mut map = eng.cold_parquet_dirs_by_port.write();
        match dir {
            Some(d) => {
                map.insert(port, d);
            }
            None => {
                map.remove(&port);
            }
        }
    } else {
        *eng.cold_parquet_dir.write() = dir;
    }
}

fn resolve_cold_parquet_dir(port: u16) -> Option<PathBuf> {
    let eng = obs_engine();
    if port > 0
        && let Some(d) = eng.cold_parquet_dirs_by_port.read().get(&port).cloned()
    {
        return Some(d);
    }
    if let Some(d) = eng.cold_parquet_dir.read().clone() {
        return Some(d);
    }
    if port > 0
        && let Some(h) = obs_wals().lock().get(&port)
        && let Some(parent) = h.path.parent()
    {
        return Some(parent.join("obs_parquet").join(port.to_string()));
    }
    None
}

fn flush_batch_to_parquet(dir: PathBuf, batch: Vec<LogRecord>) -> Option<ColdParquetLogSegment> {
    if batch.is_empty() {
        return None;
    }
    if std::fs::create_dir_all(&dir).is_err() {
        return None;
    }
    let mut min_ts_ns = u64::MAX;
    let mut max_ts_ns = 0u64;
    let mut services = HashSet::new();
    let mut token_bloom = [0u64; 8];
    for l in &batch {
        min_ts_ns = min_ts_ns.min(l.ts_ns);
        max_ts_ns = max_ts_ns.max(l.ts_ns);
        if !l.service.is_empty() {
            services.insert(l.service.clone());
        }
        for tok in extract_log_tokens(&l.body) {
            bloom_insert(&mut token_bloom, &tok);
            if tok.contains('_') || tok.contains('-') {
                for sub in tok.split(['_', '-']) {
                    if sub.len() >= 3 {
                        bloom_insert(&mut token_bloom, sub);
                    }
                }
            }
        }
    }
    if min_ts_ns == u64::MAX {
        min_ts_ns = 0;
    }
    let parquet_bytes = crate::parquet_export::export_logs_to_parquet_gzip(&batch);
    let eng = obs_engine();
    let seg_id = eng.next_cold_seg_id.fetch_add(1, Ordering::Relaxed);
    let final_path = dir.join(format!("logs_{}.parquet", seg_id));
    let tmp_path = dir.join(format!("logs_{}.parquet.tmp", seg_id));
    if std::fs::write(&tmp_path, &parquet_bytes).is_err() {
        let _ = std::fs::remove_file(&tmp_path);
        return None;
    }
    if std::fs::rename(&tmp_path, &final_path).is_err() {
        let _ = std::fs::remove_file(&tmp_path);
        return None;
    }
    OBS_COLD_PARQUET_FLUSHES_TOTAL.fetch_add(1, Ordering::Relaxed);
    let seg = ColdParquetLogSegment {
        path: final_path,
        min_ts_ns,
        max_ts_ns,
        row_count: batch.len(),
        services,
        token_bloom,
    };
    let mut segs = eng.cold_log_segments.write();
    segs.push(seg.clone());
    while segs.len() > MAX_COLD_PARQUET_SEGMENTS {
        let removed = segs.remove(0);
        let _ = std::fs::remove_file(&removed.path);
    }
    Some(seg)
}

fn enqueue_evicted_logs_for_parquet(base_port: u16, evicted: Vec<LogRecord>) {
    let Some(dir) = resolve_cold_parquet_dir(base_port) else {
        return;
    };
    let eng = obs_engine();
    let batch_to_flush = {
        let mut pending = eng.pending_cold_logs.lock();
        pending.extend(evicted);
        if pending.len() >= COLD_PARQUET_FLUSH_BATCH_SIZE {
            Some(std::mem::take(&mut *pending))
        } else {
            None
        }
    };
    if let Some(batch) = batch_to_flush {
        std::thread::spawn(move || {
            let _ = flush_batch_to_parquet(dir, batch);
        });
    }
}

/// Synchronously flushes any buffered evicted logs to a GZIP-compressed Parquet segment for `port`.
pub fn flush_cold_logs_to_parquet_for_port(port: u16) -> Option<ColdParquetLogSegment> {
    let dir = resolve_cold_parquet_dir(port)?;
    let batch = {
        let mut pending = obs_engine().pending_cold_logs.lock();
        if pending.is_empty() {
            return None;
        }
        std::mem::take(&mut *pending)
    };
    flush_batch_to_parquet(dir, batch)
}

/// Returns a snapshot of all active cold Parquet log segments in the manifest.
pub fn cold_log_segments_snapshot() -> Vec<ColdParquetLogSegment> {
    obs_engine().cold_log_segments.read().clone()
}

/// Clears the cold Parquet log segment manifest and pending buffer (primarily for tests).
pub fn clear_cold_log_segments() {
    let eng = obs_engine();
    eng.pending_cold_logs.lock().clear();
    eng.cold_log_segments.write().clear();
}

fn flush_span_batch_to_parquet(
    dir: PathBuf,
    batch: Vec<SpanRecord>,
) -> Option<ColdParquetSpanSegment> {
    if batch.is_empty() {
        return None;
    }
    if std::fs::create_dir_all(&dir).is_err() {
        return None;
    }
    let mut min_ts_ns = u64::MAX;
    let mut max_ts_ns = 0u64;
    let mut trace_id_bloom = [0u64; 8];
    let mut service_bloom = [0u64; 8];
    for s in &batch {
        let s_min = if s.start_ns > 0 { s.start_ns } else { s.end_ns };
        let s_max = s.end_ns.max(s.start_ns);
        min_ts_ns = min_ts_ns.min(s_min);
        max_ts_ns = max_ts_ns.max(s_max);
        if !s.trace_id.is_empty() {
            bloom_insert(&mut trace_id_bloom, &s.trace_id);
        }
        if !s.service.is_empty() {
            bloom_insert(&mut service_bloom, &s.service);
        }
    }
    if min_ts_ns == u64::MAX {
        min_ts_ns = 0;
    }
    let parquet_bytes = crate::parquet_export::export_spans_to_parquet_gzip(&batch);
    let compressed_bytes = parquet_bytes.len();
    let eng = obs_engine();
    let seg_id = eng.next_cold_seg_id.fetch_add(1, Ordering::Relaxed);
    let final_path = dir.join(format!("spans_{}.parquet", seg_id));
    let tmp_path = dir.join(format!("spans_{}.parquet.tmp", seg_id));
    if std::fs::write(&tmp_path, &parquet_bytes).is_err() {
        let _ = std::fs::remove_file(&tmp_path);
        return None;
    }
    if std::fs::rename(&tmp_path, &final_path).is_err() {
        let _ = std::fs::remove_file(&tmp_path);
        return None;
    }
    OBS_COLD_SPAN_PARQUET_FLUSHES_TOTAL.fetch_add(1, Ordering::Relaxed);
    let seg = ColdParquetSpanSegment {
        path: final_path,
        min_ts_ns,
        max_ts_ns,
        span_count: batch.len(),
        compressed_bytes,
        trace_id_bloom,
        service_bloom,
    };
    let mut segs = eng.cold_span_segments.write();
    segs.push(seg.clone());
    while segs.len() > MAX_COLD_PARQUET_SEGMENTS {
        let removed = segs.remove(0);
        let _ = std::fs::remove_file(&removed.path);
    }
    Some(seg)
}

fn enqueue_evicted_spans_for_parquet(base_port: u16, evicted: Vec<SpanRecord>) {
    let Some(dir) = resolve_cold_parquet_dir(base_port) else {
        return;
    };
    let eng = obs_engine();
    let batch_to_flush = {
        let mut pending = eng.pending_cold_spans.lock();
        pending.extend(evicted);
        if pending.len() >= COLD_PARQUET_FLUSH_BATCH_SIZE {
            Some(std::mem::take(&mut *pending))
        } else {
            None
        }
    };
    if let Some(batch) = batch_to_flush {
        std::thread::spawn(move || {
            let _ = flush_span_batch_to_parquet(dir, batch);
        });
    }
}

/// Synchronously flushes any buffered evicted spans to a GZIP-compressed Parquet segment for `port`.
pub fn flush_cold_spans_to_parquet_for_port(port: u16) -> Option<ColdParquetSpanSegment> {
    let dir = resolve_cold_parquet_dir(port)?;
    let batch = {
        let mut pending = obs_engine().pending_cold_spans.lock();
        if pending.is_empty() {
            return None;
        }
        std::mem::take(&mut *pending)
    };
    flush_span_batch_to_parquet(dir, batch)
}

/// Returns a snapshot of all active cold Parquet span segments in the manifest.
pub fn cold_span_segments_snapshot() -> Vec<ColdParquetSpanSegment> {
    obs_engine().cold_span_segments.read().clone()
}

/// Clears the cold Parquet span segment manifest and pending buffer (primarily for tests).
pub fn clear_cold_span_segments() {
    let eng = obs_engine();
    eng.pending_cold_spans.lock().clear();
    eng.cold_span_segments.write().clear();
}

/// Returns the total number of log records currently resident in hot RAM across all 32 shards.
pub fn hot_log_count() -> usize {
    obs_engine()
        .shards
        .iter()
        .map(|s| s.read().recent_logs.len())
        .sum()
}

struct ObsWalHandle {
    path: PathBuf,
    writer: Option<BufWriter<File>>,
}

static OBS_WALS: OnceLock<parking_lot::Mutex<HashMap<u16, ObsWalHandle>>> = OnceLock::new();

fn obs_wals() -> &'static parking_lot::Mutex<HashMap<u16, ObsWalHandle>> {
    OBS_WALS.get_or_init(|| parking_lot::Mutex::new(HashMap::new()))
}

pub fn enable_obs_wal(base_port: u16, dir: PathBuf) {
    let path = dir.join(format!("rudis_obs_wal_{}.log", base_port));
    obs_wals()
        .lock()
        .insert(base_port, ObsWalHandle { path, writer: None });
}

fn append_obs_wal_record(base_port: u16, rec: &[u8]) {
    if base_port == 0 {
        return;
    }
    let mut map = obs_wals().lock();
    let Some(h) = map.get_mut(&base_port) else {
        return;
    };
    if h.writer.is_none()
        && let Ok(f) = OpenOptions::new().create(true).append(true).open(&h.path)
    {
        h.writer = Some(BufWriter::with_capacity(64 * 1024, f));
    }
    if let Some(ref mut w) = h.writer {
        let _ = w.write_all(rec);
    }
}

/// Flushes buffered Observability WAL bytes to the OS (called on graceful shutdown).
pub fn flush_obs_wal(base_port: u16) {
    if let Some(h) = obs_wals().lock().get_mut(&base_port)
        && let Some(ref mut w) = h.writer
    {
        let _ = w.flush();
    }
}

fn write_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

fn read_str(data: &[u8], pos: &mut usize) -> Option<String> {
    if *pos + 4 > data.len() {
        return None;
    }
    let len = u32::from_le_bytes(data[*pos..*pos + 4].try_into().ok()?) as usize;
    *pos += 4;
    if *pos + len > data.len() {
        return None;
    }
    let s = String::from_utf8_lossy(&data[*pos..*pos + len]).to_string();
    *pos += len;
    Some(s)
}

fn read_u64(data: &[u8], pos: &mut usize) -> Option<u64> {
    if *pos + 8 > data.len() {
        return None;
    }
    let v = u64::from_le_bytes(data[*pos..*pos + 8].try_into().ok()?);
    *pos += 8;
    Some(v)
}

fn read_u32(data: &[u8], pos: &mut usize) -> Option<u32> {
    if *pos + 4 > data.len() {
        return None;
    }
    let v = u32::from_le_bytes(data[*pos..*pos + 4].try_into().ok()?);
    *pos += 4;
    Some(v)
}

fn encode_span_fields(buf: &mut Vec<u8>, s: &SpanRecord) {
    write_str(buf, &s.trace_id);
    write_str(buf, &s.span_id);
    write_str(buf, &s.parent_span_id);
    write_str(buf, &s.service);
    write_str(buf, &s.operation);
    buf.extend_from_slice(&s.start_ns.to_le_bytes());
    buf.extend_from_slice(&s.end_ns.to_le_bytes());
    write_str(buf, &s.status);
    buf.extend_from_slice(&(s.attrs.len() as u32).to_le_bytes());
    for (k, v) in &s.attrs {
        write_str(buf, k);
        write_str(buf, v);
    }
}

fn decode_span_fields(data: &[u8], p: &mut usize) -> Option<SpanRecord> {
    let trace_id = read_str(data, p)?;
    let span_id = read_str(data, p)?;
    let parent_span_id = read_str(data, p)?;
    let service = read_str(data, p)?;
    let operation = read_str(data, p)?;
    let start_ns = read_u64(data, p)?;
    let end_ns = read_u64(data, p)?;
    let status = read_str(data, p)?;
    let acnt = read_u32(data, p)?;
    let mut attrs = BTreeMap::new();
    for _ in 0..acnt {
        let k = read_str(data, p)?;
        let v = read_str(data, p)?;
        attrs.insert(k, v);
    }
    Some(SpanRecord {
        trace_id,
        span_id,
        parent_span_id,
        service,
        operation,
        start_ns,
        end_ns,
        status,
        attrs,
    })
}

fn encode_log_fields(buf: &mut Vec<u8>, l: &LogRecord) {
    buf.extend_from_slice(&l.ts_ns.to_le_bytes());
    write_str(buf, &l.service);
    write_str(buf, &l.severity);
    write_str(buf, &l.trace_id);
    write_str(buf, &l.span_id);
    write_str(buf, &l.body);
    buf.extend_from_slice(&(l.attrs.len() as u32).to_le_bytes());
    for (k, v) in &l.attrs {
        write_str(buf, k);
        write_str(buf, v);
    }
}

fn decode_log_fields(data: &[u8], p: &mut usize) -> Option<LogRecord> {
    let ts_ns = read_u64(data, p)?;
    let service = read_str(data, p)?;
    let severity = read_str(data, p)?;
    let trace_id = read_str(data, p)?;
    let span_id = read_str(data, p)?;
    let body = read_str(data, p)?;
    let acnt = read_u32(data, p)?;
    let mut attrs = BTreeMap::new();
    for _ in 0..acnt {
        let k = read_str(data, p)?;
        let v = read_str(data, p)?;
        attrs.insert(k, v);
    }
    Some(LogRecord {
        ts_ns,
        service,
        severity,
        trace_id,
        span_id,
        body,
        attrs,
    })
}

/// Encodes a trace's spans + colocated logs into a compact binary bundle for S3 cold archival.
pub fn encode_trace_bundle(spans: &[SpanRecord], logs: &[LogRecord]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(256 + spans.len() * 128 + logs.len() * 128);
    buf.extend_from_slice(OBS_BUNDLE_MAGIC);
    buf.extend_from_slice(&(spans.len() as u32).to_le_bytes());
    for s in spans {
        encode_span_fields(&mut buf, s);
    }
    buf.extend_from_slice(&(logs.len() as u32).to_le_bytes());
    for l in logs {
        encode_log_fields(&mut buf, l);
    }
    buf
}

/// Decodes a cold-archived S3 trace bundle back into `(spans, logs)`.
pub fn decode_trace_bundle(data: &[u8]) -> Option<(Vec<SpanRecord>, Vec<LogRecord>)> {
    if data.len() < 8 || &data[0..4] != OBS_BUNDLE_MAGIC {
        return None;
    }
    let mut p = 4usize;
    let scnt = read_u32(data, &mut p)? as usize;
    let mut spans = Vec::with_capacity(scnt.min(1024));
    for _ in 0..scnt {
        spans.push(decode_span_fields(data, &mut p)?);
    }
    let lcnt = read_u32(data, &mut p)? as usize;
    let mut logs = Vec::with_capacity(lcnt.min(1024));
    for _ in 0..lcnt {
        logs.push(decode_log_fields(data, &mut p)?);
    }
    Some((spans, logs))
}

fn persist_span_wal(base_port: u16, s: &SpanRecord) {
    if base_port == 0 {
        return;
    }
    let mut payload = Vec::with_capacity(128);
    encode_span_fields(&mut payload, s);
    let mut rec = Vec::with_capacity(8 + payload.len());
    rec.extend_from_slice(OBS_WAL_SPAN_MAGIC);
    rec.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    rec.extend_from_slice(&payload);
    append_obs_wal_record(base_port, &rec);
}

fn persist_log_wal(base_port: u16, l: &LogRecord) {
    if base_port == 0 {
        return;
    }
    let mut payload = Vec::with_capacity(128 + l.body.len());
    encode_log_fields(&mut payload, l);
    let mut rec = Vec::with_capacity(8 + payload.len());
    rec.extend_from_slice(OBS_WAL_LOG_MAGIC);
    rec.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    rec.extend_from_slice(&payload);
    append_obs_wal_record(base_port, &rec);
}

/// Replays `rudis_obs_wal_{base_port}.log` on startup, restoring all persisted Spans and Logs
/// (safely ignoring any torn tail record left by an abrupt crash).
pub fn recover_obs_wal(base_port: u16) -> (usize, usize) {
    let path = {
        let map = obs_wals().lock();
        let Some(h) = map.get(&base_port) else {
            return (0, 0);
        };
        h.path.clone()
    };
    let Ok(mut f) = File::open(&path) else {
        return (0, 0);
    };
    let mut data = Vec::new();
    if f.read_to_end(&mut data).is_err() {
        return (0, 0);
    }
    let (mut pos, mut spans_n, mut logs_n) = (0usize, 0usize, 0usize);
    while pos + 8 <= data.len() {
        let magic = &data[pos..pos + 4];
        let plen = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap()) as usize;
        pos += 8;
        if pos + plen > data.len() {
            break; // Torn tail record
        }
        let slice = &data[pos..pos + plen];
        pos += plen;
        let mut p = 0usize;
        if magic == OBS_WAL_SPAN_MAGIC {
            let (
                Some(trace_id),
                Some(span_id),
                Some(parent_span_id),
                Some(service),
                Some(operation),
                Some(start_ns),
                Some(end_ns),
                Some(status),
                Some(acnt),
            ) = (
                read_str(slice, &mut p),
                read_str(slice, &mut p),
                read_str(slice, &mut p),
                read_str(slice, &mut p),
                read_str(slice, &mut p),
                read_u64(slice, &mut p),
                read_u64(slice, &mut p),
                read_str(slice, &mut p),
                read_u32(slice, &mut p),
            )
            else {
                break;
            };
            let mut attrs = BTreeMap::new();
            for _ in 0..acnt {
                let (Some(k), Some(v)) = (read_str(slice, &mut p), read_str(slice, &mut p)) else {
                    break;
                };
                attrs.insert(k, v);
            }
            ingest_span_inner(
                0,
                SpanRecord {
                    trace_id,
                    span_id,
                    parent_span_id,
                    service,
                    operation,
                    start_ns,
                    end_ns,
                    status,
                    attrs,
                },
            );
            spans_n += 1;
        } else if magic == OBS_WAL_LOG_MAGIC {
            let (
                Some(ts_ns),
                Some(service),
                Some(severity),
                Some(trace_id),
                Some(span_id),
                Some(body),
                Some(acnt),
            ) = (
                read_u64(slice, &mut p),
                read_str(slice, &mut p),
                read_str(slice, &mut p),
                read_str(slice, &mut p),
                read_str(slice, &mut p),
                read_str(slice, &mut p),
                read_u32(slice, &mut p),
            )
            else {
                break;
            };
            let mut attrs = BTreeMap::new();
            for _ in 0..acnt {
                let (Some(k), Some(v)) = (read_str(slice, &mut p), read_str(slice, &mut p)) else {
                    break;
                };
                attrs.insert(k, v);
            }
            ingest_log_inner(
                0,
                LogRecord {
                    ts_ns,
                    service,
                    severity,
                    trace_id,
                    span_id,
                    body,
                    attrs,
                },
            );
            logs_n += 1;
        } else {
            break;
        }
    }
    (spans_n, logs_n)
}

/// Ingests one Span into the shard determined by `hash(trace_id)` and persists to OBS WAL.
pub fn ingest_span_for_port(base_port: u16, span: SpanRecord) {
    ingest_span_inner(base_port, span);
}

pub fn ingest_span(span: SpanRecord) {
    ingest_span_inner(0, span);
}

static RED_COUNTERS: OnceLock<parking_lot::Mutex<HashMap<String, u64>>> = OnceLock::new();

fn inc_red_counter(key: &str) -> u64 {
    let map = RED_COUNTERS.get_or_init(|| parking_lot::Mutex::new(HashMap::new()));
    let mut g = map.lock();
    let e = g.entry(key.to_string()).or_insert(0);
    *e += 1;
    *e
}

fn record_span_red_metrics(base_port: u16, span: &SpanRecord, sg_edges: &[(String, String)]) {
    const BUCKETS_MS: &[f64] = &[5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 5000.0];
    let ts_ms = (span.end_ns.max(span.start_ns) / 1_000_000).max(1);
    let dur_ms = (span.duration_ns() as f64) / 1_000_000.0;
    let svc = if span.service.is_empty() {
        "unknown"
    } else {
        span.service.as_str()
    };
    let op = if span.operation.is_empty() {
        "unknown"
    } else {
        span.operation.as_str()
    };
    let status = if span.status.is_empty() {
        "OK"
    } else {
        span.status.as_str()
    };

    // 1. RED Calls counter: traces_spanmetrics_calls_total
    let call_key = format!("traces_spanmetrics_calls_total|{}|{}|{}", svc, op, status);
    let call_val = inc_red_counter(&call_key) as f64;
    let mut call_labels = BTreeMap::new();
    call_labels.insert(
        "__name__".to_string(),
        "traces_spanmetrics_calls_total".to_string(),
    );
    call_labels.insert("service".to_string(), svc.to_string());
    call_labels.insert("operation".to_string(), op.to_string());
    call_labels.insert("status_code".to_string(), status.to_string());
    crate::timeseries::ingest_labeled_sample(
        base_port,
        &call_key,
        ts_ms,
        call_val,
        0,
        &call_labels,
    );

    // 2. RED Latency histogram buckets: traces_spanmetrics_duration_milliseconds_bucket
    for &b in BUCKETS_MS {
        let le_str = format!("{}", b as u64);
        let bkey = format!(
            "traces_spanmetrics_duration_milliseconds_bucket|{}|{}|{}",
            svc, op, le_str
        );
        let bval = if dur_ms <= b {
            inc_red_counter(&bkey) as f64
        } else {
            let map = RED_COUNTERS.get_or_init(|| parking_lot::Mutex::new(HashMap::new()));
            *map.lock().get(&bkey).unwrap_or(&0) as f64
        };
        let mut blabels = BTreeMap::new();
        blabels.insert(
            "__name__".to_string(),
            "traces_spanmetrics_duration_milliseconds_bucket".to_string(),
        );
        blabels.insert("service".to_string(), svc.to_string());
        blabels.insert("operation".to_string(), op.to_string());
        blabels.insert("le".to_string(), le_str);
        crate::timeseries::ingest_labeled_sample(base_port, &bkey, ts_ms, bval, 0, &blabels);
    }
    let inf_key = format!(
        "traces_spanmetrics_duration_milliseconds_bucket|{}|{}|+Inf",
        svc, op
    );
    let inf_val = inc_red_counter(&inf_key) as f64;
    let mut inf_labels = BTreeMap::new();
    inf_labels.insert(
        "__name__".to_string(),
        "traces_spanmetrics_duration_milliseconds_bucket".to_string(),
    );
    inf_labels.insert("service".to_string(), svc.to_string());
    inf_labels.insert("operation".to_string(), op.to_string());
    inf_labels.insert("le".to_string(), "+Inf".to_string());
    crate::timeseries::ingest_labeled_sample(base_port, &inf_key, ts_ms, inf_val, 0, &inf_labels);

    // 3. Service Graph edge metric: traces_service_graph_request_total{client, server}
    for (client_svc, server_svc) in sg_edges {
        let c_svc = if client_svc.is_empty() {
            "unknown"
        } else {
            client_svc.as_str()
        };
        let s_svc = if server_svc.is_empty() {
            "unknown"
        } else {
            server_svc.as_str()
        };
        let sg_key = format!("traces_service_graph_request_total|{}|{}", c_svc, s_svc);
        let sg_val = inc_red_counter(&sg_key) as f64;
        let mut sg_labels = BTreeMap::new();
        sg_labels.insert(
            "__name__".to_string(),
            "traces_service_graph_request_total".to_string(),
        );
        sg_labels.insert("client".to_string(), c_svc.to_string());
        sg_labels.insert("server".to_string(), s_svc.to_string());
        crate::timeseries::ingest_labeled_sample(base_port, &sg_key, ts_ms, sg_val, 0, &sg_labels);
    }
}

fn ingest_span_inner(base_port: u16, span: SpanRecord) {
    if span.trace_id.is_empty() {
        return;
    }
    if base_port > 0 {
        persist_span_wal(base_port, &span);
    }
    OBS_SPANS_INGESTED_TOTAL.fetch_add(1, Ordering::Relaxed);
    let idx = ObsEngine::shard_idx(&span.trace_id);
    let span_for_red = if base_port > 0 {
        Some(span.clone())
    } else {
        None
    };
    let (sg_edges, evicted_spans) = obs_engine().shards[idx]
        .write()
        .insert_span(base_port, span);
    if !evicted_spans.is_empty() {
        enqueue_evicted_spans_for_parquet(base_port, evicted_spans);
    }
    if let Some(s) = span_for_red {
        record_span_red_metrics(base_port, &s, &sg_edges);
    }
}

/// Ingests one Log record: colocated on `hash(trace_id)` when `trace_id` is present,
/// otherwise distributed by `hash(service)`, and persists to OBS WAL.
pub fn ingest_log_for_port(base_port: u16, log: LogRecord) {
    ingest_log_inner(base_port, log);
}

pub fn ingest_log(log: LogRecord) {
    ingest_log_inner(0, log);
}

fn ingest_log_inner(base_port: u16, log: LogRecord) {
    if base_port > 0 {
        persist_log_wal(base_port, &log);
    }
    OBS_LOGS_INGESTED_TOTAL.fetch_add(1, Ordering::Relaxed);
    let key = if !log.trace_id.is_empty() {
        log.trace_id.as_str()
    } else if !log.service.is_empty() {
        log.service.as_str()
    } else {
        "default"
    };
    let idx = ObsEngine::shard_idx(key);
    let evicted = obs_engine().shards[idx].write().insert_log(log);
    if !evicted.is_empty() {
        enqueue_evicted_logs_for_parquet(base_port, evicted);
    }
}

/// Applies tail-based sampling across all 32 shards, dropping non-error fast traces
/// whose deterministic `xxh3_64(trace_id) % 100 >= rate_pct` while retaining 100% of
/// `ERROR` and slow (`>= obs_tail_slow_threshold_ms()`) traces.
/// Returns `(newly_kept, dropped)`.
pub fn apply_tail_sampling_for_port(_base_port: u16) -> (usize, usize) {
    if obs_tail_sample_rate_pct() >= 100 {
        return (0, 0);
    }
    let eng = obs_engine();
    let (mut total_kept, mut total_dropped) = (0usize, 0usize);
    for shard in &eng.shards {
        let (k, d) = shard.write().apply_tail_sampling();
        total_kept += k;
        total_dropped += d;
    }
    if total_kept > 0 {
        OBS_TRACES_SAMPLED_KEPT.fetch_add(total_kept as u64, Ordering::Relaxed);
    }
    if total_dropped > 0 {
        OBS_TRACES_SAMPLED_DROPPED.fetch_add(total_dropped as u64, Ordering::Relaxed);
    }
    (total_kept, total_dropped)
}

/// Returns a lightweight JSON health summary of the unified observability engine
/// (used by Ops MCP `rudis_diagnose_all` and HTTP diagnostics).
pub fn obs_health_summary_for_port(_port: u16) -> serde_json::Value {
    let eng = obs_engine();
    let mut traces_in_ram = 0usize;
    let mut logs_in_ram = 0usize;
    let mut recent_error_traces = 0usize;
    for shard in &eng.shards {
        let sh = shard.read();
        traces_in_ram += sh.traces.len();
        logs_in_ram += sh.recent_logs.len();
        for spans in sh.traces.values() {
            if spans.iter().any(|s| s.status.eq_ignore_ascii_case("ERROR")) {
                recent_error_traces += 1;
            }
        }
    }
    let cold_parquet_segments = eng.cold_log_segments.read().len();
    let cold_parquet_reads = OBS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
    let (cold_span_segments, cold_span_bytes) = {
        let segs = eng.cold_span_segments.read();
        let bytes: usize = segs.iter().map(|s| s.compressed_bytes).sum();
        (segs.len(), bytes)
    };
    let cold_span_bloom_pruned = OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL.load(Ordering::Relaxed);
    let cold_span_reads = OBS_COLD_SPAN_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
    let tail_sample_rate_pct = obs_tail_sample_rate_pct();
    let tail_sampled_dropped = OBS_TRACES_SAMPLED_DROPPED.load(Ordering::Relaxed);
    serde_json::json!({
        "traces_in_ram": traces_in_ram,
        "logs_in_ram": logs_in_ram,
        "cold_parquet_segments": cold_parquet_segments,
        "cold_parquet_reads": cold_parquet_reads,
        "cold_span_segments": cold_span_segments,
        "cold_span_bytes": cold_span_bytes,
        "cold_span_bloom_pruned": cold_span_bloom_pruned,
        "cold_span_reads": cold_span_reads,
        "tail_sample_rate_pct": tail_sample_rate_pct,
        "tail_sampled_dropped": tail_sampled_dropped,
        "recent_error_traces": recent_error_traces,
    })
}

/// Evicts traces and logs older than `obs_retention_secs()` across all 32 shards.
/// When S3 is configured for `base_port`, evicted trace bundles (`spans + logs`)
/// are archived asynchronously to S3 before being dropped from hot RAM.
/// Also applies tail-based trace sampling (when `rate_pct < 100`) and prunes expired
/// cold Parquet log segments whose `max_ts_ns < cutoff_ns`.
pub fn evict_expired_for_port(base_port: u16, now_ns: u64) -> (usize, usize) {
    let retention_ns = obs_retention_secs().saturating_mul(1_000_000_000);
    let cutoff_ns = now_ns.saturating_sub(retention_ns);
    if cutoff_ns == 0 {
        let _ = apply_tail_sampling_for_port(base_port);
        return (0, 0);
    }
    let (mut total_traces, mut total_logs) = (0usize, 0usize);
    let eng = obs_engine();
    for shard in &eng.shards {
        let (t, l) = shard.write().evict_expired(base_port, cutoff_ns);
        total_traces += t;
        total_logs += l;
    }
    let _ = apply_tail_sampling_for_port(base_port);
    {
        let mut segs = eng.cold_log_segments.write();
        segs.retain(|seg| {
            if seg.max_ts_ns > 0 && seg.max_ts_ns < cutoff_ns {
                let _ = std::fs::remove_file(&seg.path);
                false
            } else {
                true
            }
        });
    }
    {
        let mut segs = eng.cold_span_segments.write();
        segs.retain(|seg| {
            if seg.max_ts_ns > 0 && seg.max_ts_ns < cutoff_ns {
                let _ = std::fs::remove_file(&seg.path);
                false
            } else {
                true
            }
        });
    }
    (total_traces, total_logs)
}

fn fetch_cold_trace_from_s3(
    base_port: u16,
    trace_id: &str,
    indexed_key: Option<String>,
) -> Option<(Vec<SpanRecord>, Vec<LogRecord>)> {
    if base_port == 0 || !is_safe_trace_id(trace_id) {
        return None;
    }
    let s3_key = match indexed_key {
        Some(k) => k,
        None => {
            let cfg = crate::s3::get_s3_config(base_port)?;
            cfg.full_key(&format!("obs/traces/{}.bin", trace_id))
        }
    };
    match crate::s3::get_chunk_from_s3(base_port, &s3_key) {
        Ok(Some(bytes)) => match decode_trace_bundle(&bytes) {
            Some(bundle) => {
                OBS_S3_COLD_READS_TOTAL.fetch_add(1, Ordering::Relaxed);
                return Some(bundle);
            }
            None => {
                crate::log_warning!(
                    "Observability S3 cold-read decode failed for trace '{}' (key '{}', {} bytes)",
                    trace_id,
                    s3_key,
                    bytes.len()
                );
            }
        },
        Ok(None) => {}
        Err(e) => {
            crate::log_warning!(
                "Observability S3 cold-read failed for trace '{}' (key '{}'): {}",
                trace_id,
                s3_key,
                e
            );
        }
    }
    None
}

/// Offloads a blocking S3 cold-trace read to a background OS thread so Shard 0's
/// `monoio` event loop never blocks on S3 network I/O.
pub async fn fetch_cold_trace_from_s3_async(
    base_port: u16,
    trace_id: &str,
    indexed_key: Option<String>,
) -> Option<(Vec<SpanRecord>, Vec<LogRecord>)> {
    if base_port == 0 || !is_safe_trace_id(trace_id) {
        return None;
    }
    if indexed_key.is_none() && crate::s3::get_s3_config(base_port).is_none() {
        return None;
    }
    let tid = trace_id.to_string();
    let (tx, rx) = flume::bounded(1);
    std::thread::spawn(move || {
        let res = fetch_cold_trace_from_s3(base_port, &tid, indexed_key);
        let _ = tx.send(res);
    });
    match rx.recv_async().await {
        Ok(res) => res,
        Err(e) => {
            crate::log_warning!(
                "Observability async S3 cold-read channel failed for trace '{}': {}",
                trace_id,
                e
            );
            None
        }
    }
}

fn append_matching_cold_spans_for_trace(
    eng: &ObsEngine,
    trace_id: &str,
    out: &mut Vec<SpanRecord>,
) {
    let mut seen_span_ids: HashSet<String> = out
        .iter()
        .filter(|s| !s.span_id.is_empty())
        .map(|s| s.span_id.clone())
        .collect();

    // 1. Check any evicted spans still buffered in `pending_cold_spans` (zero visibility gap).
    {
        let pending = eng.pending_cold_spans.lock();
        if !pending.is_empty() {
            for s in pending.iter() {
                if s.trace_id == trace_id
                    && (s.span_id.is_empty() || seen_span_ids.insert(s.span_id.clone()))
                {
                    out.push(s.clone());
                }
            }
        }
    }

    // 2. Prune `cold_span_segments` by 512-bit `trace_id_bloom` before touching disk.
    let matching_paths: Vec<PathBuf> = {
        let segs = eng.cold_span_segments.read();
        if segs.is_empty() {
            return;
        }
        let mut paths = Vec::new();
        for seg in segs.iter() {
            if !bloom_may_contain(&seg.trace_id_bloom, trace_id) {
                OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            paths.push(seg.path.clone());
        }
        paths
    };

    for path in matching_paths {
        let Ok(raw) = std::fs::read(&path) else {
            continue;
        };
        OBS_COLD_SPAN_PARQUET_READS_TOTAL.fetch_add(1, Ordering::Relaxed);
        let Ok(decoded) = crate::parquet_export::read_spans_from_parquet(&raw) else {
            continue;
        };
        for s in decoded {
            if s.trace_id == trace_id
                && (s.span_id.is_empty() || seen_span_ids.insert(s.span_id.clone()))
            {
                out.push(s);
            }
        }
    }
}

/// Single-shard lookup of all Spans for a `trace_id` (hot RAM + cold GZIP Parquet).
pub fn get_trace_spans(trace_id: &str) -> Vec<SpanRecord> {
    get_trace_spans_for_port(0, trace_id)
}

/// Single-shard lookup of all Spans for a `trace_id`, transparently merging hot RAM +
/// cold GZIP Parquet segments (pruned by `trace_id` bloom filter) and falling back to S3.
pub fn get_trace_spans_for_port(base_port: u16, trace_id: &str) -> Vec<SpanRecord> {
    let eng = obs_engine();
    let idx = ObsEngine::shard_idx(trace_id);
    let (mut spans, cold_key) = {
        let sh = eng.shards[idx].read();
        (
            sh.traces.get(trace_id).cloned().unwrap_or_default(),
            sh.cold_trace_index.get(trace_id).cloned(),
        )
    };
    append_matching_cold_spans_for_trace(eng, trace_id, &mut spans);
    if !spans.is_empty() {
        return spans;
    }
    fetch_cold_trace_from_s3(base_port, trace_id, cold_key)
        .map(|(s, _)| s)
        .unwrap_or_default()
}

/// Async single-shard lookup of all Spans for a `trace_id`, merging hot RAM + cold Parquet
/// and offloading any S3 cold-storage fallback to a background OS thread so the caller's
/// `monoio` loop never blocks.
pub async fn get_trace_spans_for_port_async(base_port: u16, trace_id: &str) -> Vec<SpanRecord> {
    let eng = obs_engine();
    let idx = ObsEngine::shard_idx(trace_id);
    let (mut spans, cold_key) = {
        let sh = eng.shards[idx].read();
        (
            sh.traces.get(trace_id).cloned().unwrap_or_default(),
            sh.cold_trace_index.get(trace_id).cloned(),
        )
    };
    append_matching_cold_spans_for_trace(eng, trace_id, &mut spans);
    if !spans.is_empty() {
        return spans;
    }
    fetch_cold_trace_from_s3_async(base_port, trace_id, cold_key)
        .await
        .map(|(s, _)| s)
        .unwrap_or_default()
}

/// Single-shard lookup of BOTH Spans AND correlated Logs for a `trace_id` (hot RAM + cold Parquet).
pub fn get_trace_and_logs(trace_id: &str) -> (Vec<SpanRecord>, Vec<LogRecord>) {
    get_trace_and_logs_for_port(0, trace_id)
}

/// Single-shard lookup of BOTH Spans AND correlated Logs, transparently merging hot RAM +
/// cold GZIP Parquet segments and falling back to S3 cold storage.
pub fn get_trace_and_logs_for_port(
    base_port: u16,
    trace_id: &str,
) -> (Vec<SpanRecord>, Vec<LogRecord>) {
    let eng = obs_engine();
    let idx = ObsEngine::shard_idx(trace_id);
    let (mut spans, logs, cold_key) = {
        let sh = eng.shards[idx].read();
        (
            sh.traces.get(trace_id).cloned().unwrap_or_default(),
            sh.trace_logs.get(trace_id).cloned().unwrap_or_default(),
            sh.cold_trace_index.get(trace_id).cloned(),
        )
    };
    append_matching_cold_spans_for_trace(eng, trace_id, &mut spans);
    if !spans.is_empty() || !logs.is_empty() {
        return (spans, logs);
    }
    fetch_cold_trace_from_s3(base_port, trace_id, cold_key).unwrap_or_default()
}

/// Async single-shard lookup of BOTH Spans AND correlated Logs, merging hot RAM + cold Parquet
/// and offloading any S3 cold-storage fallback to a background OS thread so the caller's
/// `monoio` loop never blocks.
pub async fn get_trace_and_logs_for_port_async(
    base_port: u16,
    trace_id: &str,
) -> (Vec<SpanRecord>, Vec<LogRecord>) {
    let eng = obs_engine();
    let idx = ObsEngine::shard_idx(trace_id);
    let (mut spans, logs, cold_key) = {
        let sh = eng.shards[idx].read();
        (
            sh.traces.get(trace_id).cloned().unwrap_or_default(),
            sh.trace_logs.get(trace_id).cloned().unwrap_or_default(),
            sh.cold_trace_index.get(trace_id).cloned(),
        )
    };
    append_matching_cold_spans_for_trace(eng, trace_id, &mut spans);
    if !spans.is_empty() || !logs.is_empty() {
        return (spans, logs);
    }
    fetch_cold_trace_from_s3_async(base_port, trace_id, cold_key)
        .await
        .unwrap_or_default()
}

#[derive(Debug, Default, Clone)]
pub struct TraceQlFilter {
    pub service: Option<String>,
    pub operation: Option<String>,
    pub status: Option<String>,
    pub neq_service: Vec<String>,
    pub neq_operation: Vec<String>,
    pub neq_status: Vec<String>,
    pub min_duration_ns: u64,
    pub max_duration_ns: Option<u64>,
    pub attrs: Vec<(String, String, bool)>, // (key, value, is_neq)
}

fn trace_matches_filter(spans: &[SpanRecord], filter: &TraceQlFilter) -> Option<u64> {
    if spans.is_empty() {
        return None;
    }
    if let Some(ref svc) = filter.service
        && !spans.iter().any(|s| s.service == *svc)
    {
        return None;
    }
    if let Some(ref op) = filter.operation
        && !spans.iter().any(|s| s.operation == *op)
    {
        return None;
    }
    if let Some(ref st) = filter.status
        && !spans.iter().any(|s| s.status.eq_ignore_ascii_case(st))
    {
        return None;
    }
    if filter
        .neq_service
        .iter()
        .any(|svc| spans.iter().any(|s| s.service == *svc))
    {
        return None;
    }
    if filter
        .neq_operation
        .iter()
        .any(|op| spans.iter().any(|s| s.operation == *op))
    {
        return None;
    }
    if filter
        .neq_status
        .iter()
        .any(|st| spans.iter().any(|s| s.status.eq_ignore_ascii_case(st)))
    {
        return None;
    }
    if !filter.attrs.is_empty() {
        let attrs_ok = filter.attrs.iter().all(|(k, v, is_neq)| {
            if *is_neq {
                spans
                    .iter()
                    .all(|s| s.attrs.get(k).map(String::as_str) != Some(v.as_str()))
            } else {
                spans
                    .iter()
                    .any(|s| s.attrs.get(k).map(String::as_str) == Some(v.as_str()))
            }
        });
        if !attrs_ok {
            return None;
        }
    }
    let min_start = spans.iter().map(|s| s.start_ns).min().unwrap_or(0);
    let max_end = spans.iter().map(|s| s.end_ns).max().unwrap_or(0);
    let dur = max_end.saturating_sub(min_start);
    if dur < filter.min_duration_ns {
        return None;
    }
    if let Some(max_d) = filter.max_duration_ns
        && dur > max_d
    {
        return None;
    }
    Some(dur)
}

/// Searches traces across hot RAM (32 shards) and transparently across cold GZIP-compressed
/// Parquet span segments (pruned by `service_bloom`, deduplicated by `span_id`) using structured
/// TraceQL predicates.
pub fn search_traces_traceql(
    filter: &TraceQlFilter,
    limit: usize,
) -> Vec<(String, Vec<SpanRecord>)> {
    let eng = obs_engine();

    // Gather any cold spans (pending RAM batch + bloom-pruned cold Parquet segments).
    let mut cold_by_trace: HashMap<String, Vec<SpanRecord>> = HashMap::new();
    {
        let pending = eng.pending_cold_spans.lock();
        for s in pending.iter() {
            cold_by_trace
                .entry(s.trace_id.clone())
                .or_default()
                .push(s.clone());
        }
    }
    let matching_paths: Vec<PathBuf> = {
        let segs = eng.cold_span_segments.read();
        let mut paths = Vec::new();
        for seg in segs.iter() {
            if let Some(ref svc) = filter.service
                && !bloom_may_contain(&seg.service_bloom, svc)
            {
                OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            paths.push(seg.path.clone());
        }
        paths
    };
    for path in matching_paths {
        let Ok(raw) = std::fs::read(&path) else {
            continue;
        };
        OBS_COLD_SPAN_PARQUET_READS_TOTAL.fetch_add(1, Ordering::Relaxed);
        let Ok(decoded) = crate::parquet_export::read_spans_from_parquet(&raw) else {
            continue;
        };
        for s in decoded {
            cold_by_trace.entry(s.trace_id.clone()).or_default().push(s);
        }
    }

    let mut matched = Vec::new();
    let has_cold = !cold_by_trace.is_empty();
    for shard in &eng.shards {
        let sh = shard.read();
        for (tid, hot_spans) in &sh.traces {
            if has_cold && let Some(cold_spans) = cold_by_trace.remove(tid) {
                let mut merged = hot_spans.clone();
                let mut seen: HashSet<String> = merged
                    .iter()
                    .filter(|s| !s.span_id.is_empty())
                    .map(|s| s.span_id.clone())
                    .collect();
                for cs in cold_spans {
                    if cs.span_id.is_empty() || seen.insert(cs.span_id.clone()) {
                        merged.push(cs);
                    }
                }
                if let Some(dur) = trace_matches_filter(&merged, filter) {
                    matched.push((dur, tid.clone(), merged));
                }
            } else if let Some(dur) = trace_matches_filter(hot_spans, filter) {
                matched.push((dur, tid.clone(), hot_spans.clone()));
            }
        }
    }
    for (tid, cold_spans) in cold_by_trace {
        let mut deduped = Vec::with_capacity(cold_spans.len());
        let mut seen = HashSet::new();
        for cs in cold_spans {
            if cs.span_id.is_empty() || seen.insert(cs.span_id.clone()) {
                deduped.push(cs);
            }
        }
        if let Some(dur) = trace_matches_filter(&deduped, filter) {
            matched.push((dur, tid, deduped));
        }
    }

    matched.sort_by_key(|a| std::cmp::Reverse(a.0));
    matched.truncate(limit.max(1));
    matched.into_iter().map(|(_, tid, s)| (tid, s)).collect()
}

/// Transparent hybrid Hot-RAM + Cold-Parquet span query with `trace_id_bloom`, `service_bloom`,
/// and `[start_ns, end_ns]` segment pruning plus `span_id` deduplication.
pub fn query_spans(
    service: Option<&str>,
    trace_id: Option<&str>,
    start_ns: u64,
    end_ns: u64,
    limit: usize,
) -> Vec<SpanRecord> {
    let eng = obs_engine();
    let mut out = Vec::new();
    let mut seen_span_ids: HashSet<String> = HashSet::new();

    let span_matches = |s: &SpanRecord| -> bool {
        let s_min = if s.start_ns > 0 { s.start_ns } else { s.end_ns };
        let s_max = s.end_ns.max(s.start_ns);
        if s_max < start_ns || s_min > end_ns {
            return false;
        }
        if let Some(svc) = service
            && s.service != svc
        {
            return false;
        }
        if let Some(tid) = trace_id
            && s.trace_id != tid
        {
            return false;
        }
        true
    };

    // 1. Hot RAM lookup (single-shard fast path when `trace_id` is specified).
    if let Some(tid) = trace_id {
        let idx = ObsEngine::shard_idx(tid);
        let sh = eng.shards[idx].read();
        if let Some(spans) = sh.traces.get(tid) {
            for s in spans {
                if span_matches(s)
                    && (s.span_id.is_empty() || seen_span_ids.insert(s.span_id.clone()))
                {
                    out.push(s.clone());
                }
            }
        }
    } else {
        for shard in &eng.shards {
            let sh = shard.read();
            for spans in sh.traces.values() {
                for s in spans {
                    if span_matches(s)
                        && (s.span_id.is_empty() || seen_span_ids.insert(s.span_id.clone()))
                    {
                        out.push(s.clone());
                    }
                }
            }
        }
    }

    // 2. Pending cold spans in RAM (zero visibility gap).
    {
        let pending = eng.pending_cold_spans.lock();
        for s in pending.iter() {
            if span_matches(s) && (s.span_id.is_empty() || seen_span_ids.insert(s.span_id.clone()))
            {
                out.push(s.clone());
            }
        }
    }

    // 3. Cold GZIP Parquet span segments pruned by `[start_ns, end_ns]`, `trace_id_bloom`, and `service_bloom`.
    let matching_paths: Vec<PathBuf> = {
        let segs = eng.cold_span_segments.read();
        let mut paths = Vec::new();
        for seg in segs.iter() {
            if seg.max_ts_ns < start_ns || seg.min_ts_ns > end_ns {
                continue;
            }
            if let Some(tid) = trace_id
                && !bloom_may_contain(&seg.trace_id_bloom, tid)
            {
                OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            if let Some(svc) = service
                && !bloom_may_contain(&seg.service_bloom, svc)
            {
                OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            paths.push(seg.path.clone());
        }
        paths
    };

    for path in matching_paths {
        let Ok(raw) = std::fs::read(&path) else {
            continue;
        };
        OBS_COLD_SPAN_PARQUET_READS_TOTAL.fetch_add(1, Ordering::Relaxed);
        let Ok(decoded) = crate::parquet_export::read_spans_from_parquet(&raw) else {
            continue;
        };
        for s in decoded {
            if span_matches(&s) && (s.span_id.is_empty() || seen_span_ids.insert(s.span_id.clone()))
            {
                out.push(s);
            }
        }
    }

    out.sort_by_key(|s| s.start_ns);
    out.truncate(limit.max(1));
    out
}

/// Searches traces across shards by optional `service`, `min_duration_ns`, and `limit`.
pub fn search_traces(
    service: Option<&str>,
    min_duration_ns: u64,
    limit: usize,
) -> Vec<(String, Vec<SpanRecord>)> {
    search_traces_traceql(
        &TraceQlFilter {
            service: service.map(str::to_string),
            min_duration_ns,
            ..Default::default()
        },
        limit,
    )
}

/// Searches logs across hot RAM (32 shards) and transparently across cold GZIP-compressed
/// Parquet segments on disk (pruned by time range, service set, and 512-bit token bloom filter).
pub fn query_logs(
    filters: &[(String, String, bool)], // (key, value, is_neq)
    contains: Option<&str>,
    start_ns: u64,
    end_ns: u64,
    limit: usize,
) -> Vec<LogRecord> {
    query_logs_for_port(0, filters, contains, start_ns, end_ns, limit)
}

/// Port-aware transparent hybrid Hot-RAM + Cold-Parquet log query.
pub fn query_logs_for_port(
    _base_port: u16,
    filters: &[(String, String, bool)], // (key, value, is_neq)
    contains: Option<&str>,
    start_ns: u64,
    end_ns: u64,
    limit: usize,
) -> Vec<LogRecord> {
    let needle = contains.map(|s| s.to_ascii_lowercase());
    let mut out = Vec::new();
    let eng = obs_engine();

    // Optional token inverted-index & bloom-filter acceleration when `contains` is a single clean token.
    let index_tok = needle.as_deref().filter(|n| {
        n.len() >= 3
            && n.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    });

    // Fast path: if filtering by exact `trace_id`, hit ONLY its single owning shard!
    if let Some((_, tid, _)) = filters
        .iter()
        .find(|(k, _, is_neq)| k == "trace_id" && !*is_neq)
    {
        let idx = ObsEngine::shard_idx(tid);
        let sh = eng.shards[idx].read();
        if let Some(logs) = sh.trace_logs.get(tid) {
            for l in logs {
                if log_matches(l, filters, needle.as_deref(), start_ns, end_ns) {
                    out.push(l.clone());
                }
            }
        }
        drop(sh);
        if out.is_empty() {
            append_matching_cold_logs(
                eng,
                filters,
                needle.as_deref(),
                index_tok,
                start_ns,
                end_ns,
                &mut out,
            );
        }
        out.sort_by_key(|l| l.ts_ns);
        out.truncate(limit.max(1));
        return out;
    }

    let per_shard_limit = limit.max(1);
    for shard in &eng.shards {
        let sh = shard.read();
        let mut shard_hits = 0usize;
        if let Some(tok) = index_tok {
            let Some(postings) = sh.token_index.get(tok) else {
                continue;
            };
            let Some(&(first_seq, _)) = sh.recent_logs.front() else {
                continue;
            };
            for &seq in postings.iter().rev() {
                if seq < first_seq {
                    break;
                }
                if let Ok(idx) = sh.recent_logs.binary_search_by_key(&seq, |&(s, _)| s)
                    && let Some((_, l)) = sh.recent_logs.get(idx)
                    && log_matches(l, filters, needle.as_deref(), start_ns, end_ns)
                {
                    out.push(l.clone());
                    shard_hits += 1;
                    if shard_hits >= per_shard_limit {
                        break;
                    }
                }
            }
            continue;
        }
        for (_, l) in sh.recent_logs.iter().rev() {
            if log_matches(l, filters, needle.as_deref(), start_ns, end_ns) {
                out.push(l.clone());
                shard_hits += 1;
                if shard_hits >= per_shard_limit {
                    break;
                }
            }
        }
    }

    // Transparently merge any matching evicted logs (pending RAM batch + cold Parquet segments).
    append_matching_cold_logs(
        eng,
        filters,
        needle.as_deref(),
        index_tok,
        start_ns,
        end_ns,
        &mut out,
    );

    out.sort_by_key(|l| l.ts_ns);
    if out.len() > limit.max(1) {
        let drop_n = out.len() - limit.max(1);
        out.drain(0..drop_n);
    }
    out
}

fn append_matching_cold_logs(
    eng: &ObsEngine,
    filters: &[(String, String, bool)],
    needle_lower: Option<&str>,
    index_tok: Option<&str>,
    start_ns: u64,
    end_ns: u64,
    out: &mut Vec<LogRecord>,
) {
    // 1. Check any evicted logs still buffered in `pending_cold_logs` (zero visibility gap).
    {
        let pending = eng.pending_cold_logs.lock();
        if !pending.is_empty() {
            for l in pending.iter() {
                if log_matches(l, filters, needle_lower, start_ns, end_ns) {
                    out.push(l.clone());
                }
            }
        }
    }

    // 2. Prune `cold_log_segments` by [start_ns, end_ns], service set, and 512-bit token bloom filter.
    let req_service = filters
        .iter()
        .find(|(k, _, is_neq)| (k == "service" || k == "service_name") && !*is_neq)
        .map(|(_, v, _)| v.as_str());

    let matching_paths: Vec<PathBuf> = {
        let segs = eng.cold_log_segments.read();
        if segs.is_empty() {
            return;
        }
        segs.iter()
            .filter(|seg| {
                if seg.max_ts_ns < start_ns || seg.min_ts_ns > end_ns {
                    return false;
                }
                if let Some(svc) = req_service
                    && !seg.services.contains(svc)
                {
                    return false;
                }
                if let Some(tok) = index_tok
                    && !bloom_may_contain(&seg.token_bloom, tok)
                {
                    return false;
                }
                true
            })
            .map(|seg| seg.path.clone())
            .collect()
    };

    for path in matching_paths {
        let Ok(raw) = std::fs::read(&path) else {
            continue;
        };
        OBS_COLD_PARQUET_READS_TOTAL.fetch_add(1, Ordering::Relaxed);
        let Ok(decoded) = crate::parquet_export::read_logs_from_parquet(&raw) else {
            continue;
        };
        for l in decoded {
            if log_matches(&l, filters, needle_lower, start_ns, end_ns) {
                out.push(l);
            }
        }
    }
}

fn log_matches(
    l: &LogRecord,
    filters: &[(String, String, bool)],
    needle_lower: Option<&str>,
    start_ns: u64,
    end_ns: u64,
) -> bool {
    if l.ts_ns < start_ns || l.ts_ns > end_ns {
        return false;
    }
    for (k, v, is_neq) in filters {
        let actual: Option<&str> = match k.as_str() {
            "service" | "service_name" => Some(l.service.as_str()),
            "severity" | "level" => Some(l.severity.as_str()),
            "trace_id" => Some(l.trace_id.as_str()),
            "span_id" => Some(l.span_id.as_str()),
            other => l.attrs.get(other).map(String::as_str),
        };
        let eq = actual == Some(v.as_str());
        if (*is_neq && eq) || (!*is_neq && !eq) {
            return false;
        }
    }
    if let Some(n) = needle_lower
        && !l.body.to_ascii_lowercase().contains(n)
    {
        return false;
    }
    true
}

/// Unified 3-in-1 Correlation result: Spans + Logs (single-shard zero-hop) + Metrics (TSDB inverted index).
pub struct CorrelatedTrace {
    pub trace_id: String,
    pub services: Vec<String>,
    pub start_ms: u64,
    pub end_ms: u64,
    pub duration_ms: f64,
    pub spans: Vec<SpanRecord>,
    pub logs: Vec<LogRecord>,
    pub metrics: Vec<(
        String,
        BTreeMap<String, String>,
        Vec<crate::timeseries::Sample>,
    )>,
}

pub fn correlate_by_trace_id(trace_id: &str, metric_window_pad_ms: u64) -> CorrelatedTrace {
    correlate_by_trace_id_for_port(0, trace_id, metric_window_pad_ms)
}

pub fn correlate_by_trace_id_for_port(
    base_port: u16,
    trace_id: &str,
    metric_window_pad_ms: u64,
) -> CorrelatedTrace {
    OBS_CORRELATE_QUERIES_TOTAL.fetch_add(1, Ordering::Relaxed);
    let (spans, logs) = get_trace_and_logs_for_port(base_port, trace_id);
    build_correlated_trace(trace_id, spans, logs, metric_window_pad_ms)
}

pub async fn correlate_by_trace_id_for_port_async(
    base_port: u16,
    trace_id: &str,
    metric_window_pad_ms: u64,
) -> CorrelatedTrace {
    OBS_CORRELATE_QUERIES_TOTAL.fetch_add(1, Ordering::Relaxed);
    let (spans, logs) = get_trace_and_logs_for_port_async(base_port, trace_id).await;
    build_correlated_trace(trace_id, spans, logs, metric_window_pad_ms)
}

fn build_correlated_trace(
    trace_id: &str,
    spans: Vec<SpanRecord>,
    logs: Vec<LogRecord>,
    metric_window_pad_ms: u64,
) -> CorrelatedTrace {
    let mut services_set = BTreeSet::new();
    let mut min_ns = u64::MAX;
    let mut max_ns = 0u64;
    for s in &spans {
        if !s.service.is_empty() {
            services_set.insert(s.service.clone());
        }
        if s.start_ns > 0 {
            min_ns = min_ns.min(s.start_ns);
        }
        max_ns = max_ns.max(s.end_ns);
    }
    for l in &logs {
        if !l.service.is_empty() {
            services_set.insert(l.service.clone());
        }
        if l.ts_ns > 0 {
            min_ns = min_ns.min(l.ts_ns);
        }
        max_ns = max_ns.max(l.ts_ns);
    }
    let start_ms = if min_ns == u64::MAX {
        0
    } else {
        min_ns / 1_000_000
    };
    let end_ms = max_ns / 1_000_000;
    let duration_ms = if min_ns == u64::MAX {
        0.0
    } else {
        (max_ns.saturating_sub(min_ns) as f64) / 1_000_000.0
    };

    let from_ms = start_ms.saturating_sub(metric_window_pad_ms);
    let to_ms = end_ms.saturating_add(metric_window_pad_ms);
    let mut metrics = Vec::new();
    let mut seen_keys = BTreeSet::new();
    for svc in &services_set {
        let filters = vec![crate::timeseries::LabelFilter::Eq(
            "service".to_string(),
            svc.clone(),
        )];
        for row in crate::timeseries::query_matching_series(&filters, from_ms, to_ms, None) {
            if seen_keys.insert(row.0.clone()) {
                metrics.push(row);
            }
        }
    }

    CorrelatedTrace {
        trace_id: trace_id.to_string(),
        services: services_set.into_iter().collect(),
        start_ms,
        end_ms,
        duration_ms,
        spans,
        logs,
        metrics,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bloom_filter_insert_and_lookup() {
        let mut bloom = [0u64; 8];
        bloom_insert(&mut bloom, "TimeoutException");
        bloom_insert(&mut bloom, "payment-gateway");
        assert!(bloom_may_contain(&bloom, "timeoutexception"));
        assert!(bloom_may_contain(&bloom, "TIMEOUTEXCEPTION"));
        assert!(bloom_may_contain(&bloom, "payment-gateway"));
        // Very low false positive rate on a 512-bit bloom with only 2 entries:
        let mut misses = 0usize;
        for i in 0..100 {
            if !bloom_may_contain(&bloom, &format!("unrelated-token-{}", i)) {
                misses += 1;
            }
        }
        assert!(
            misses >= 95,
            "expected >= 95% negative rejection on 2-item 512-bit bloom, got {}",
            misses
        );
    }

    #[test]
    fn test_cold_parquet_bloom_time_and_service_pruning() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "rudis_obs_cold_unit_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).unwrap();

        let port = 17891;
        set_obs_parquet_dir(port, Some(tmp_dir.clone()));
        let old_max = OBS_MAX_LOGS_PER_SHARD.load(Ordering::Relaxed);
        set_obs_max_logs_per_shard(4);

        // Ingest 10 logs on one service so 6 are evicted into pending_cold_logs.
        let base_ts: u64 = 1_750_000_000_000_000_000;
        for i in 0..10u64 {
            ingest_log_for_port(
                port,
                LogRecord {
                    ts_ns: base_ts + i * 1_000_000_000,
                    service: "unit-cold-svc".to_string(),
                    severity: "INFO".to_string(),
                    trace_id: String::new(),
                    span_id: String::new(),
                    body: format!("unitcoldtoken{} payload seq={}", i, i),
                    attrs: BTreeMap::new(),
                },
            );
        }

        // Explicitly flush buffered evicted logs to a GZIP Parquet segment.
        let seg = flush_cold_logs_to_parquet_for_port(port)
            .expect("expected evicted logs to flush to parquet");
        assert!(seg.path.exists());
        assert_eq!(seg.row_count, 6);
        assert!(seg.services.contains("unit-cold-svc"));
        assert!(bloom_may_contain(&seg.token_bloom, "unitcoldtoken0"));

        // 1. Time-range pruning: querying strictly after seg.max_ts_ns opens ZERO Parquet files!
        let reads_before = OBS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
        let hot_only = query_logs_for_port(
            port,
            &[("service".to_string(), "unit-cold-svc".to_string(), false)],
            None,
            seg.max_ts_ns + 1,
            u64::MAX,
            100,
        );
        assert_eq!(
            OBS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed),
            reads_before,
            "hot-only time range should not open any cold Parquet files"
        );
        assert_eq!(hot_only.len(), 4);

        // 2. Service pruning: querying another service opens ZERO Parquet files!
        let reads_before = OBS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
        let _ = query_logs_for_port(
            port,
            &[(
                "service".to_string(),
                "other-svc-never-flushed".to_string(),
                false,
            )],
            None,
            0,
            u64::MAX,
            100,
        );
        assert_eq!(
            OBS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed),
            reads_before,
            "non-matching service should prune cold Parquet segment"
        );

        // 3. Bloom filter pruning: querying an absent token opens ZERO Parquet files!
        let reads_before = OBS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
        let _ = query_logs_for_port(
            port,
            &[("service".to_string(), "unit-cold-svc".to_string(), false)],
            Some("definitelyabsentxyz987654"),
            0,
            u64::MAX,
            100,
        );
        assert_eq!(
            OBS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed),
            reads_before,
            "absent token should be pruned by 512-bit bloom filter"
        );

        // 4. Cold token query transparently opens Parquet and returns the evicted record!
        let reads_before = OBS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
        let cold_hits = query_logs_for_port(
            port,
            &[("service".to_string(), "unit-cold-svc".to_string(), false)],
            Some("unitcoldtoken0"),
            0,
            u64::MAX,
            100,
        );
        assert!(
            OBS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed) > reads_before,
            "expected cold Parquet read for evicted token"
        );
        assert_eq!(cold_hits.len(), 1);
        assert!(cold_hits[0].body.contains("unitcoldtoken0"));

        // Cleanup & restore defaults.
        set_obs_max_logs_per_shard(old_max as usize);
        set_obs_parquet_dir(port, None);
        clear_cold_log_segments();
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    static TAIL_SAMPLE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct TailSamplingRestoreGuard;
    impl Drop for TailSamplingRestoreGuard {
        fn drop(&mut self) {
            set_obs_tail_sample_rate_pct(DEFAULT_OBS_TAIL_SAMPLE_RATE_PCT);
            set_obs_tail_slow_threshold_ms(DEFAULT_OBS_TAIL_SLOW_THRESHOLD_MS);
        }
    }

    fn make_span(tid: &str, sid: &str, dur_ms: u64, status: &str) -> SpanRecord {
        let start = 1_770_000_000_000_000_000u64;
        SpanRecord {
            trace_id: tid.to_string(),
            span_id: sid.to_string(),
            parent_span_id: String::new(),
            service: "tail-svc".to_string(),
            operation: "GET /op".to_string(),
            start_ns: start,
            end_ns: start + dur_ms * 1_000_000,
            status: status.to_string(),
            attrs: BTreeMap::new(),
        }
    }

    #[test]
    fn test_tail_sampling_zero_rate_keeps_errors_and_slow_traces() {
        let _lock = TAIL_SAMPLE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _restore = TailSamplingRestoreGuard;

        set_obs_tail_sample_rate_pct(0);
        set_obs_tail_slow_threshold_ms(500);
        assert_eq!(obs_tail_sample_rate_pct(), 0);
        assert_eq!(obs_tail_slow_threshold_ms(), 500);

        let err_tid = "tail-err-trace-001";
        let slow_tid = "tail-slow-trace-001";
        let fast_ok_tid = "tail-fast-ok-trace-001";

        let err_spans = vec![
            make_span(err_tid, "s1", 10, "OK"),
            make_span(err_tid, "s2", 15, "ERROR"),
        ];
        let slow_spans = vec![make_span(slow_tid, "s1", 500, "OK")];
        let fast_ok_spans = vec![make_span(fast_ok_tid, "s1", 25, "OK")];

        assert!(
            should_keep_trace_tail(err_tid, &err_spans),
            "ERROR trace must always be kept even at rate_pct=0"
        );
        assert!(
            should_keep_trace_tail(slow_tid, &slow_spans),
            "slow trace (>= slow_threshold_ms) must always be kept even at rate_pct=0"
        );
        assert!(
            !should_keep_trace_tail(fast_ok_tid, &fast_ok_spans),
            "fast OK trace must be dropped at rate_pct=0"
        );

        // Ingest all three and run apply_tail_sampling_for_port.
        for s in err_spans {
            ingest_span(s);
        }
        for s in slow_spans {
            ingest_span(s);
        }
        for s in fast_ok_spans {
            ingest_span(s);
        }

        let (_kept, dropped) = apply_tail_sampling_for_port(0);
        assert!(dropped >= 1, "expected fast OK trace to be dropped");
        assert_eq!(
            get_trace_spans(err_tid).len(),
            2,
            "ERROR trace must remain in RAM"
        );
        assert_eq!(
            get_trace_spans(slow_tid).len(),
            1,
            "slow trace must remain in RAM"
        );
        assert!(
            get_trace_spans(fast_ok_tid).is_empty(),
            "fast OK trace must be evicted by tail sampling"
        );
    }

    #[test]
    fn test_tail_sampling_ten_percent_deterministic_and_counters() {
        let _lock = TAIL_SAMPLE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _restore = TailSamplingRestoreGuard;

        set_obs_tail_sample_rate_pct(10);
        set_obs_tail_slow_threshold_ms(500);

        let dropped_before = OBS_TRACES_SAMPLED_DROPPED.load(Ordering::Relaxed);
        let total_fast = 200usize;
        let mut expected_kept = 0usize;

        for i in 0..total_fast {
            let tid = format!("tail-det-fast-trace-{:04}", i);
            let span = make_span(&tid, "root", 20, "OK");
            let dec1 = should_keep_trace_tail(&tid, std::slice::from_ref(&span));
            let dec2 = should_keep_trace_tail(&tid, std::slice::from_ref(&span));
            assert_eq!(dec1, dec2, "decision must be deterministic for {}", tid);
            if dec1 {
                expected_kept += 1;
            }
            ingest_span(span);
        }

        let (_kept, dropped) = apply_tail_sampling_for_port(0);
        let expected_dropped = total_fast - expected_kept;

        // Verify ~90% dropped (allow wide statistical bounds for 200 hashes: 150..=195 dropped).
        assert!(
            (150..=195).contains(&expected_dropped),
            "expected ~90% of 200 traces dropped at 10% rate, got {} dropped ({} kept)",
            expected_dropped,
            expected_kept
        );
        assert!(
            dropped >= expected_dropped,
            "expected at least {} dropped, got {}",
            expected_dropped,
            dropped
        );
        let dropped_after = OBS_TRACES_SAMPLED_DROPPED.load(Ordering::Relaxed);
        assert!(
            dropped_after >= dropped_before + expected_dropped as u64,
            "OBS_TRACES_SAMPLED_DROPPED did not increment as expected"
        );

        // Verify kept traces are still readable and dropped traces are gone.
        let mut actually_present = 0usize;
        for i in 0..total_fast {
            let tid = format!("tail-det-fast-trace-{:04}", i);
            let span = make_span(&tid, "root", 20, "OK");
            let should_keep = should_keep_trace_tail(&tid, &[span]);
            let present = !get_trace_spans(&tid).is_empty();
            assert_eq!(present, should_keep, "mismatch for {}", tid);
            if present {
                actually_present += 1;
            }
        }
        assert_eq!(actually_present, expected_kept);

        let (rate_pct, slow_ms, _k, d) = tail_sampling_stats();
        assert_eq!(rate_pct, 10);
        assert_eq!(slow_ms, 500);
        assert_eq!(d, dropped_after);
    }

    #[test]
    fn test_obs_health_summary_for_port_counts() {
        let _lock = TAIL_SAMPLE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _restore = TailSamplingRestoreGuard;

        set_obs_tail_sample_rate_pct(25);
        let before = obs_health_summary_for_port(17899);
        let traces_before = before["traces_in_ram"].as_u64().unwrap();
        let logs_before = before["logs_in_ram"].as_u64().unwrap();
        let err_before = before["recent_error_traces"].as_u64().unwrap();

        let err_tid = "health-summary-err-trace-999";
        let ok_tid = "health-summary-ok-trace-999";
        ingest_span(make_span(err_tid, "e1", 10, "ERROR"));
        ingest_span(make_span(ok_tid, "o1", 10, "OK"));
        ingest_log(LogRecord {
            ts_ns: 1_770_000_000_000_000_000,
            service: "health-svc".to_string(),
            severity: "ERROR".to_string(),
            trace_id: err_tid.to_string(),
            span_id: "e1".to_string(),
            body: "health summary test log".to_string(),
            attrs: BTreeMap::new(),
        });

        let after = obs_health_summary_for_port(17899);
        assert_eq!(after["traces_in_ram"].as_u64().unwrap(), traces_before + 2);
        assert!(after["logs_in_ram"].as_u64().unwrap() > logs_before);
        assert_eq!(
            after["recent_error_traces"].as_u64().unwrap(),
            err_before + 1
        );
        assert_eq!(after["tail_sample_rate_pct"].as_u64().unwrap(), 25);
        assert!(after.get("cold_parquet_segments").is_some());
        assert!(after.get("cold_parquet_reads").is_some());
        assert!(after.get("cold_span_segments").is_some());
        assert!(after.get("cold_span_bytes").is_some());
        assert!(after.get("cold_span_bloom_pruned").is_some());
        assert!(after.get("tail_sampled_dropped").is_some());
    }

    #[test]
    fn test_cold_span_parquet_eviction_bloom_pruning_and_hybrid_merge() {
        let _lock = TAIL_SAMPLE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _restore = TailSamplingRestoreGuard;

        let tmp_dir = std::env::temp_dir().join(format!(
            "rudis_obs_cold_spans_unit_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).unwrap();

        struct SpanColdRestore {
            port: u16,
            old_max_traces: usize,
            tmp_dir: PathBuf,
        }
        impl Drop for SpanColdRestore {
            fn drop(&mut self) {
                set_obs_max_traces_per_shard(self.old_max_traces);
                set_obs_parquet_dir(self.port, None);
                clear_cold_span_segments();
                let _ = std::fs::remove_dir_all(&self.tmp_dir);
            }
        }

        let port = 17892;
        let old_max_traces = OBS_MAX_TRACES_PER_SHARD.load(Ordering::Relaxed) as usize;
        let _guard = SpanColdRestore {
            port,
            old_max_traces,
            tmp_dir: tmp_dir.clone(),
        };

        clear_cold_span_segments();
        set_obs_parquet_dir(port, Some(tmp_dir.clone()));
        set_obs_max_traces_per_shard(2);

        // Pick a target shard and generate 6 distinct trace IDs that all map to the same shard
        // so that 4 traces are evicted into `pending_cold_spans` while 2 remain hot in RAM.
        let target_shard = ObsEngine::shard_idx("0000-cold-span-trace");
        let mut same_shard_tids = Vec::new();
        for n in 0..10_000usize {
            let candidate = format!("{:04}-cold-span-trace", n);
            if ObsEngine::shard_idx(&candidate) == target_shard {
                same_shard_tids.push(candidate);
                if same_shard_tids.len() == 6 {
                    break;
                }
            }
        }
        assert_eq!(same_shard_tids.len(), 6);

        let base_ts: u64 = 1_765_000_000_000_000_000;
        for (i, tid) in same_shard_tids.iter().enumerate() {
            ingest_span_for_port(
                port,
                SpanRecord {
                    trace_id: tid.clone(),
                    span_id: format!("span-cold-{}", i),
                    parent_span_id: String::new(),
                    service: "cold-trace-svc".to_string(),
                    operation: format!("OP /step/{}", i),
                    start_ns: base_ts + (i as u64) * 1_000_000_000,
                    end_ns: base_ts + (i as u64) * 1_000_000_000 + 50_000_000,
                    status: "OK".to_string(),
                    attrs: BTreeMap::new(),
                },
            );
        }

        // Flush evicted spans to GZIP Parquet segment.
        let seg = flush_cold_spans_to_parquet_for_port(port)
            .expect("expected evicted spans to flush to parquet");
        assert!(seg.path.exists());
        assert!(seg.span_count >= 4);
        assert!(seg.compressed_bytes > 0);
        assert!(bloom_may_contain(&seg.trace_id_bloom, &same_shard_tids[0]));
        assert!(bloom_may_contain(&seg.service_bloom, "cold-trace-svc"));

        // Verify health summary reports cold_span_segments & cold_span_bytes.
        let summary = obs_health_summary_for_port(port);
        assert!(summary["cold_span_segments"].as_u64().unwrap() >= 1);
        assert!(summary["cold_span_bytes"].as_u64().unwrap() >= seg.compressed_bytes as u64);

        // 1. Bloom pruning on absent trace_id opens ZERO cold Parquet files.
        let reads_before = OBS_COLD_SPAN_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
        let pruned_before = OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL.load(Ordering::Relaxed);
        let absent = get_trace_spans_for_port(port, "definitely-absent-trace-xyz-999999");
        assert!(absent.is_empty());
        assert_eq!(
            OBS_COLD_SPAN_PARQUET_READS_TOTAL.load(Ordering::Relaxed),
            reads_before,
            "absent trace_id should be pruned by 512-bit trace_id_bloom"
        );
        assert!(
            OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL.load(Ordering::Relaxed) > pruned_before,
            "expected cold_span_bloom_pruned counter to increment"
        );

        // 2. Bloom pruning on absent service in `search_traces` opens ZERO cold Parquet files.
        let reads_before = OBS_COLD_SPAN_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
        let absent_svc = search_traces(Some("nonexistent-service-xyz-999"), 0, 50);
        assert!(absent_svc.is_empty());
        assert_eq!(
            OBS_COLD_SPAN_PARQUET_READS_TOTAL.load(Ordering::Relaxed),
            reads_before,
            "absent service should be pruned by 512-bit service_bloom"
        );

        // 3. Time-range pruning in `query_spans` opens ZERO cold Parquet files.
        let reads_before = OBS_COLD_SPAN_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
        let _ = query_spans(
            Some("cold-trace-svc"),
            None,
            seg.max_ts_ns + 1_000_000_000,
            u64::MAX,
            50,
        );
        assert_eq!(
            OBS_COLD_SPAN_PARQUET_READS_TOTAL.load(Ordering::Relaxed),
            reads_before,
            "out-of-range query_spans should open zero cold Parquet files"
        );

        // 4. Hybrid merge + span_id dedup: re-ingest a new child span AND a duplicate span_id
        //    into hot RAM for the evicted trace `same_shard_tids[0]`, then fetch via `get_trace_spans`.
        ingest_span_for_port(
            port,
            SpanRecord {
                trace_id: same_shard_tids[0].clone(),
                span_id: "span-hot-child".to_string(),
                parent_span_id: "span-cold-0".to_string(),
                service: "cold-trace-svc".to_string(),
                operation: "OP /hot-child".to_string(),
                start_ns: base_ts + 10_000_000,
                end_ns: base_ts + 40_000_000,
                status: "OK".to_string(),
                attrs: BTreeMap::new(),
            },
        );
        ingest_span_for_port(
            port,
            SpanRecord {
                trace_id: same_shard_tids[0].clone(),
                span_id: "span-cold-0".to_string(), // duplicate of cold span_id
                parent_span_id: String::new(),
                service: "cold-trace-svc".to_string(),
                operation: "OP /step/0-hot-override".to_string(),
                start_ns: base_ts,
                end_ns: base_ts + 50_000_000,
                status: "OK".to_string(),
                attrs: BTreeMap::new(),
            },
        );
        let merged = get_trace_spans_for_port(port, &same_shard_tids[0]);
        assert_eq!(
            merged.len(),
            2,
            "expected hot+cold merged spans deduplicated by span_id, got {:?}",
            merged
        );
        assert!(merged.iter().any(|s| s.span_id == "span-hot-child"));
        assert!(
            merged
                .iter()
                .any(|s| s.span_id == "span-cold-0" && s.operation == "OP /step/0-hot-override")
        );

        // 5. Cold-only trace lookup (evicted `same_shard_tids[1]`) succeeds transparently!
        let cold_only = get_trace_spans_for_port(port, &same_shard_tids[1]);
        assert_eq!(cold_only.len(), 1);
        assert_eq!(cold_only[0].span_id, "span-cold-1");

        // 6. `search_traces` transparently finds cold-only traces too!
        let searched = search_traces(Some("cold-trace-svc"), 0, 50);
        assert!(
            searched.iter().any(|(tid, _)| tid == &same_shard_tids[1]),
            "expected search_traces to return cold evicted trace"
        );
    }
}
