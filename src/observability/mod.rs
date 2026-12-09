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

pub mod http;

use parking_lot::RwLock;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::OnceLock;

const OBS_SHARDS: usize = 32;
const MAX_LOGS_PER_SHARD: usize = 32_768;
const MAX_TRACES_PER_SHARD: usize = 8_192;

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

struct ObsShard {
    /// `trace_id -> Vec<SpanRecord>`
    traces: HashMap<String, Vec<SpanRecord>>,
    trace_order: VecDeque<String>,
    /// `trace_id -> Vec<LogRecord>` (colocated on the exact same shard as `traces`!)
    trace_logs: HashMap<String, Vec<LogRecord>>,
    /// Bounded recent log ring for Loki / keyword queries.
    recent_logs: VecDeque<LogRecord>,
}

impl ObsShard {
    fn new() -> Self {
        Self {
            traces: HashMap::new(),
            trace_order: VecDeque::new(),
            trace_logs: HashMap::new(),
            recent_logs: VecDeque::new(),
        }
    }

    fn insert_span(&mut self, span: SpanRecord) {
        let tid = span.trace_id.clone();
        if !self.traces.contains_key(&tid) {
            self.trace_order.push_back(tid.clone());
            while self.trace_order.len() > MAX_TRACES_PER_SHARD {
                if let Some(old_tid) = self.trace_order.pop_front() {
                    self.traces.remove(&old_tid);
                    self.trace_logs.remove(&old_tid);
                }
            }
        }
        self.traces.entry(tid).or_default().push(span);
    }

    fn insert_log(&mut self, log: LogRecord) {
        if !log.trace_id.is_empty() {
            self.trace_logs
                .entry(log.trace_id.clone())
                .or_default()
                .push(log.clone());
        }
        self.recent_logs.push_back(log);
        while self.recent_logs.len() > MAX_LOGS_PER_SHARD {
            self.recent_logs.pop_front();
        }
    }
}

struct ObsEngine {
    shards: [RwLock<ObsShard>; OBS_SHARDS],
}

impl ObsEngine {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| RwLock::new(ObsShard::new())),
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

/// Ingests one Span into the shard determined by `hash(trace_id)`.
pub fn ingest_span(span: SpanRecord) {
    if span.trace_id.is_empty() {
        return;
    }
    let idx = ObsEngine::shard_idx(&span.trace_id);
    obs_engine().shards[idx].write().insert_span(span);
}

/// Ingests one Log record: colocated on `hash(trace_id)` when `trace_id` is present,
/// otherwise distributed by `hash(service)`.
pub fn ingest_log(log: LogRecord) {
    let key = if !log.trace_id.is_empty() {
        log.trace_id.as_str()
    } else if !log.service.is_empty() {
        log.service.as_str()
    } else {
        "default"
    };
    let idx = ObsEngine::shard_idx(key);
    obs_engine().shards[idx].write().insert_log(log);
}

/// Single-shard zero-hop lookup of all Spans for a `trace_id`.
pub fn get_trace_spans(trace_id: &str) -> Vec<SpanRecord> {
    let idx = ObsEngine::shard_idx(trace_id);
    obs_engine().shards[idx]
        .read()
        .traces
        .get(trace_id)
        .cloned()
        .unwrap_or_default()
}

/// Single-shard zero-hop lookup of BOTH Spans AND correlated Logs for a `trace_id`.
pub fn get_trace_and_logs(trace_id: &str) -> (Vec<SpanRecord>, Vec<LogRecord>) {
    let idx = ObsEngine::shard_idx(trace_id);
    let sh = obs_engine().shards[idx].read();
    let spans = sh.traces.get(trace_id).cloned().unwrap_or_default();
    let logs = sh.trace_logs.get(trace_id).cloned().unwrap_or_default();
    (spans, logs)
}

/// Searches traces across shards by optional `service`, `min_duration_ns`, and `limit`.
pub fn search_traces(
    service: Option<&str>,
    min_duration_ns: u64,
    limit: usize,
) -> Vec<(String, Vec<SpanRecord>)> {
    let mut matched = Vec::new();
    let eng = obs_engine();
    for shard in &eng.shards {
        let sh = shard.read();
        for (tid, spans) in &sh.traces {
            if spans.is_empty() {
                continue;
            }
            if let Some(svc) = service
                && !spans.iter().any(|s| s.service == svc)
            {
                continue;
            }
            let min_start = spans.iter().map(|s| s.start_ns).min().unwrap_or(0);
            let max_end = spans.iter().map(|s| s.end_ns).max().unwrap_or(0);
            let dur = max_end.saturating_sub(min_start);
            if dur < min_duration_ns {
                continue;
            }
            matched.push((dur, tid.clone(), spans.clone()));
        }
    }
    matched.sort_by_key(|a| std::cmp::Reverse(a.0));
    matched.truncate(limit.max(1));
    matched.into_iter().map(|(_, tid, s)| (tid, s)).collect()
}

/// Searches logs across shards by label filters (`service`, `severity`, `trace_id`, attrs)
/// and optional case-insensitive substring filter (`contains`) within `[start_ns, end_ns]`.
pub fn query_logs(
    filters: &[(String, String, bool)], // (key, value, is_neq)
    contains: Option<&str>,
    start_ns: u64,
    end_ns: u64,
    limit: usize,
) -> Vec<LogRecord> {
    let needle = contains.map(|s| s.to_ascii_lowercase());
    let mut out = Vec::new();
    let eng = obs_engine();

    // Fast path: if filtering by exact `trace_id`, hit ONLY its single owning shard!
    if let Some((_, tid, _)) = filters.iter().find(|(k, _, is_neq)| k == "trace_id" && !*is_neq) {
        let idx = ObsEngine::shard_idx(tid);
        let sh = eng.shards[idx].read();
        if let Some(logs) = sh.trace_logs.get(tid) {
            for l in logs {
                if log_matches(l, filters, needle.as_deref(), start_ns, end_ns) {
                    out.push(l.clone());
                }
            }
        }
        out.sort_by_key(|l| l.ts_ns);
        out.truncate(limit.max(1));
        return out;
    }

    for shard in &eng.shards {
        let sh = shard.read();
        for l in sh.recent_logs.iter().rev() {
            if log_matches(l, filters, needle.as_deref(), start_ns, end_ns) {
                out.push(l.clone());
                if out.len() >= limit.max(1) {
                    break;
                }
            }
        }
    }
    out.sort_by_key(|l| l.ts_ns);
    if out.len() > limit.max(1) {
        let drop_n = out.len() - limit.max(1);
        out.drain(0..drop_n);
    }
    out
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
    pub metrics: Vec<(String, BTreeMap<String, String>, Vec<crate::timeseries::Sample>)>,
}

pub fn correlate_by_trace_id(trace_id: &str, metric_window_pad_ms: u64) -> CorrelatedTrace {
    let (spans, logs) = get_trace_and_logs(trace_id);
    let mut services_set = BTreeSet::new();
    let mut min_ns = u64::MAX;
    let mut max_ns = 0u64;
    for s in &spans {
        if !s.service.is_empty() {
            services_set.insert(s.service.clone());
        }
        min_ns = min_ns.min(s.start_ns);
        max_ns = max_ns.max(s.end_ns);
    }
    for l in &logs {
        if !l.service.is_empty() {
            services_set.insert(l.service.clone());
        }
        if min_ns == u64::MAX {
            min_ns = l.ts_ns;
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
