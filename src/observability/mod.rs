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
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

const OBS_SHARDS: usize = 32;
const DEFAULT_MAX_LOGS_PER_SHARD: usize = 32_768;
const DEFAULT_MAX_TRACES_PER_SHARD: usize = 8_192;
const MAX_COLD_TRACE_INDEX_PER_SHARD: usize = 131_072;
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

static OBS_RETENTION_SECS: AtomicU64 = AtomicU64::new(0);
static OBS_MAX_TRACES_PER_SHARD: AtomicU64 = AtomicU64::new(0);
static OBS_MAX_LOGS_PER_SHARD: AtomicU64 = AtomicU64::new(0);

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

    fn evict_trace_and_archive(&mut self, base_port: u16, old_tid: String) {
        let spans = self.traces.remove(&old_tid).unwrap_or_default();
        let logs = self.trace_logs.remove(&old_tid).unwrap_or_default();
        if spans.is_empty() && logs.is_empty() {
            return;
        }
        OBS_EVICTED_TRACES_TOTAL.fetch_add(1, Ordering::Relaxed);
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
    }

    fn insert_span(&mut self, base_port: u16, span: SpanRecord) -> Vec<(String, String)> {
        let tid = span.trace_id.clone();
        let max_traces = max_traces_per_shard();
        if !self.traces.contains_key(&tid) {
            self.trace_order.push_back(tid.clone());
            while self.trace_order.len() > max_traces {
                if let Some(old_tid) = self.trace_order.pop_front() {
                    self.evict_trace_and_archive(base_port, old_tid);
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
        sg_edges
    }

    fn insert_log(&mut self, log: LogRecord) {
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
        while self.recent_logs.len() > max_logs {
            self.recent_logs.pop_front();
            OBS_EVICTED_LOGS_TOTAL.fetch_add(1, Ordering::Relaxed);
            self.log_evictions_since_prune += 1;
        }
        if self.log_evictions_since_prune >= 1024 {
            self.log_evictions_since_prune = 0;
            self.prune_token_index();
        }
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
                self.evict_trace_and_archive(base_port, tid);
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
    let sg_edges = obs_engine().shards[idx]
        .write()
        .insert_span(base_port, span);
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
    obs_engine().shards[idx].write().insert_log(log);
}

/// Evicts traces and logs older than `obs_retention_secs()` across all 32 shards.
/// When S3 is configured for `base_port`, evicted trace bundles (`spans + logs`)
/// are archived asynchronously to S3 before being dropped from hot RAM.
pub fn evict_expired_for_port(base_port: u16, now_ns: u64) -> (usize, usize) {
    let retention_ns = obs_retention_secs().saturating_mul(1_000_000_000);
    let cutoff_ns = now_ns.saturating_sub(retention_ns);
    if cutoff_ns == 0 {
        return (0, 0);
    }
    let (mut total_traces, mut total_logs) = (0usize, 0usize);
    let eng = obs_engine();
    for shard in &eng.shards {
        let (t, l) = shard.write().evict_expired(base_port, cutoff_ns);
        total_traces += t;
        total_logs += l;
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

/// Single-shard zero-hop lookup of all Spans for a `trace_id` (hot RAM only).
pub fn get_trace_spans(trace_id: &str) -> Vec<SpanRecord> {
    get_trace_spans_for_port(0, trace_id)
}

/// Single-shard lookup of all Spans for a `trace_id`, transparently falling back to S3 cold storage.
pub fn get_trace_spans_for_port(base_port: u16, trace_id: &str) -> Vec<SpanRecord> {
    let idx = ObsEngine::shard_idx(trace_id);
    let (spans, cold_key) = {
        let sh = obs_engine().shards[idx].read();
        (
            sh.traces.get(trace_id).cloned().unwrap_or_default(),
            sh.cold_trace_index.get(trace_id).cloned(),
        )
    };
    if !spans.is_empty() {
        return spans;
    }
    fetch_cold_trace_from_s3(base_port, trace_id, cold_key)
        .map(|(s, _)| s)
        .unwrap_or_default()
}

/// Async single-shard lookup of all Spans for a `trace_id`, offloading any S3 cold-storage
/// fallback to a background OS thread so the caller's `monoio` loop never blocks.
pub async fn get_trace_spans_for_port_async(base_port: u16, trace_id: &str) -> Vec<SpanRecord> {
    let idx = ObsEngine::shard_idx(trace_id);
    let (spans, cold_key) = {
        let sh = obs_engine().shards[idx].read();
        (
            sh.traces.get(trace_id).cloned().unwrap_or_default(),
            sh.cold_trace_index.get(trace_id).cloned(),
        )
    };
    if !spans.is_empty() {
        return spans;
    }
    fetch_cold_trace_from_s3_async(base_port, trace_id, cold_key)
        .await
        .map(|(s, _)| s)
        .unwrap_or_default()
}

/// Single-shard zero-hop lookup of BOTH Spans AND correlated Logs for a `trace_id` (hot RAM only).
pub fn get_trace_and_logs(trace_id: &str) -> (Vec<SpanRecord>, Vec<LogRecord>) {
    get_trace_and_logs_for_port(0, trace_id)
}

/// Single-shard lookup of BOTH Spans AND correlated Logs, transparently falling back to S3 cold storage.
pub fn get_trace_and_logs_for_port(
    base_port: u16,
    trace_id: &str,
) -> (Vec<SpanRecord>, Vec<LogRecord>) {
    let idx = ObsEngine::shard_idx(trace_id);
    let (spans, logs, cold_key) = {
        let sh = obs_engine().shards[idx].read();
        (
            sh.traces.get(trace_id).cloned().unwrap_or_default(),
            sh.trace_logs.get(trace_id).cloned().unwrap_or_default(),
            sh.cold_trace_index.get(trace_id).cloned(),
        )
    };
    if !spans.is_empty() || !logs.is_empty() {
        return (spans, logs);
    }
    fetch_cold_trace_from_s3(base_port, trace_id, cold_key).unwrap_or_default()
}

/// Async single-shard lookup of BOTH Spans AND correlated Logs, offloading any S3 cold-storage
/// fallback to a background OS thread so the caller's `monoio` loop never blocks.
pub async fn get_trace_and_logs_for_port_async(
    base_port: u16,
    trace_id: &str,
) -> (Vec<SpanRecord>, Vec<LogRecord>) {
    let idx = ObsEngine::shard_idx(trace_id);
    let (spans, logs, cold_key) = {
        let sh = obs_engine().shards[idx].read();
        (
            sh.traces.get(trace_id).cloned().unwrap_or_default(),
            sh.trace_logs.get(trace_id).cloned().unwrap_or_default(),
            sh.cold_trace_index.get(trace_id).cloned(),
        )
    };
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

/// Searches traces across shards using structured TraceQL predicates.
pub fn search_traces_traceql(
    filter: &TraceQlFilter,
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
            if let Some(ref svc) = filter.service
                && !spans.iter().any(|s| s.service == *svc)
            {
                continue;
            }
            if let Some(ref op) = filter.operation
                && !spans.iter().any(|s| s.operation == *op)
            {
                continue;
            }
            if let Some(ref st) = filter.status
                && !spans.iter().any(|s| s.status.eq_ignore_ascii_case(st))
            {
                continue;
            }
            if filter
                .neq_service
                .iter()
                .any(|svc| spans.iter().any(|s| s.service == *svc))
            {
                continue;
            }
            if filter
                .neq_operation
                .iter()
                .any(|op| spans.iter().any(|s| s.operation == *op))
            {
                continue;
            }
            if filter
                .neq_status
                .iter()
                .any(|st| spans.iter().any(|s| s.status.eq_ignore_ascii_case(st)))
            {
                continue;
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
                    continue;
                }
            }
            let min_start = spans.iter().map(|s| s.start_ns).min().unwrap_or(0);
            let max_end = spans.iter().map(|s| s.end_ns).max().unwrap_or(0);
            let dur = max_end.saturating_sub(min_start);
            if dur < filter.min_duration_ns {
                continue;
            }
            if let Some(max_d) = filter.max_duration_ns
                && dur > max_d
            {
                continue;
            }
            matched.push((dur, tid.clone(), spans.clone()));
        }
    }
    matched.sort_by_key(|a| std::cmp::Reverse(a.0));
    matched.truncate(limit.max(1));
    matched.into_iter().map(|(_, tid, s)| (tid, s)).collect()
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
        out.sort_by_key(|l| l.ts_ns);
        out.truncate(limit.max(1));
        return out;
    }

    // Optional token inverted-index acceleration when `contains` is a single clean token.
    let index_tok = needle.as_deref().filter(|n| {
        n.len() >= 3
            && n.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    });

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
