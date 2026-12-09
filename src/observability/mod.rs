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
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

const OBS_SHARDS: usize = 32;
const MAX_LOGS_PER_SHARD: usize = 32_768;
const MAX_TRACES_PER_SHARD: usize = 8_192;
const OBS_WAL_SPAN_MAGIC: &[u8; 4] = b"OBSS";
const OBS_WAL_LOG_MAGIC: &[u8; 4] = b"OBSL";

pub static OBS_SPANS_INGESTED_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_LOGS_INGESTED_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static OBS_CORRELATE_QUERIES_TOTAL: AtomicU64 = AtomicU64::new(0);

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
    obs_wals().lock().insert(
        base_port,
        ObsWalHandle {
            path,
            writer: None,
        },
    );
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

fn persist_span_wal(base_port: u16, s: &SpanRecord) {
    if base_port == 0 {
        return;
    }
    let mut payload = Vec::with_capacity(128);
    write_str(&mut payload, &s.trace_id);
    write_str(&mut payload, &s.span_id);
    write_str(&mut payload, &s.parent_span_id);
    write_str(&mut payload, &s.service);
    write_str(&mut payload, &s.operation);
    payload.extend_from_slice(&s.start_ns.to_le_bytes());
    payload.extend_from_slice(&s.end_ns.to_le_bytes());
    write_str(&mut payload, &s.status);
    payload.extend_from_slice(&(s.attrs.len() as u32).to_le_bytes());
    for (k, v) in &s.attrs {
        write_str(&mut payload, k);
        write_str(&mut payload, v);
    }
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
    payload.extend_from_slice(&l.ts_ns.to_le_bytes());
    write_str(&mut payload, &l.service);
    write_str(&mut payload, &l.severity);
    write_str(&mut payload, &l.trace_id);
    write_str(&mut payload, &l.span_id);
    write_str(&mut payload, &l.body);
    payload.extend_from_slice(&(l.attrs.len() as u32).to_le_bytes());
    for (k, v) in &l.attrs {
        write_str(&mut payload, k);
        write_str(&mut payload, v);
    }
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
                if let (Some(k), Some(v)) = (read_str(slice, &mut p), read_str(slice, &mut p)) {
                    attrs.insert(k, v);
                }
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
                if let (Some(k), Some(v)) = (read_str(slice, &mut p), read_str(slice, &mut p)) {
                    attrs.insert(k, v);
                }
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

fn ingest_span_inner(base_port: u16, span: SpanRecord) {
    if span.trace_id.is_empty() {
        return;
    }
    if base_port > 0 {
        persist_span_wal(base_port, &span);
    }
    OBS_SPANS_INGESTED_TOTAL.fetch_add(1, Ordering::Relaxed);
    let idx = ObsEngine::shard_idx(&span.trace_id);
    obs_engine().shards[idx].write().insert_span(span);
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
    OBS_CORRELATE_QUERIES_TOTAL.fetch_add(1, Ordering::Relaxed);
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
