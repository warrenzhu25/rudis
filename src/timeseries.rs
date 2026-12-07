//! RedisTimeSeries-compatible (`TS.*`) in-memory time-series engine and
//! built-in self-monitoring metrics store.
//!
//! Rudis feeds its own 1-second self-monitoring metrics (OPS, memory pressure,
//! evictions, hit ratio, clients, slowlog spikes, rejected connections) directly
//! into labeled time series (`rudis:metrics:*`, labels `source=rudis`,
//! `category=self_metrics`, `metric=<name>`). This enables:
//!   - Self-contained observability via standard RedisTimeSeries commands
//!     (`TS.GET`, `TS.RANGE`, `TS.REVRANGE`, `TS.MGET`, `TS.MRANGE`,
//!     `TS.QUERYINDEX`, `TS.INFO`),
//!   - Seamless integration with Grafana Redis Data Source & external exporters,
//!   - User-defined time series via `TS.CREATE` and `TS.ADD`.

use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::{BTreeMap, VecDeque};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_SAMPLES_PER_SERIES: usize = 65_536;
const SELF_METRICS_RETENTION_MS: u64 = 3_600_000; // 1 hour at 1s resolution

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    pub ts_ms: u64,
    pub value: f64,
}

#[derive(Debug, Clone)]
pub struct Series {
    pub retention_ms: u64, // 0 = no time-based retention (still bounded by MAX_SAMPLES_PER_SERIES)
    pub labels: BTreeMap<String, String>,
    pub samples: VecDeque<Sample>,
}

impl Series {
    fn new(retention_ms: u64, labels: BTreeMap<String, String>) -> Self {
        Self {
            retention_ms,
            labels,
            samples: VecDeque::with_capacity(256),
        }
    }

    fn push(&mut self, ts_ms: u64, value: f64) {
        if let Some(last) = self.samples.back_mut() {
            if ts_ms == last.ts_ms {
                last.value = value;
                return;
            }
            if ts_ms < last.ts_ms {
                // Out-of-order insert: keep sorted by timestamp.
                match self.samples.binary_search_by_key(&ts_ms, |s| s.ts_ms) {
                    Ok(idx) => self.samples[idx].value = value,
                    Err(idx) => self.samples.insert(idx, Sample { ts_ms, value }),
                }
            } else {
                self.samples.push_back(Sample { ts_ms, value });
            }
        } else {
            self.samples.push_back(Sample { ts_ms, value });
        }

        if self.retention_ms > 0
            && let Some(newest) = self.samples.back().map(|s| s.ts_ms)
        {
            let cutoff = newest.saturating_sub(self.retention_ms);
            while let Some(front) = self.samples.front() {
                if front.ts_ms < cutoff {
                    self.samples.pop_front();
                } else {
                    break;
                }
            }
        }
        while self.samples.len() > MAX_SAMPLES_PER_SERIES {
            self.samples.pop_front();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Aggregation {
    Avg,
    Sum,
    Min,
    Max,
    First,
    Last,
    Count,
}

impl Aggregation {
    fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "avg" => Some(Self::Avg),
            "sum" => Some(Self::Sum),
            "min" => Some(Self::Min),
            "max" => Some(Self::Max),
            "first" => Some(Self::First),
            "last" => Some(Self::Last),
            "count" => Some(Self::Count),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
enum LabelFilter {
    Eq(String, String),
    Neq(String, String),
    Exists(String),
    NotExists(String),
}

impl LabelFilter {
    fn parse(expr: &str) -> Result<Self, String> {
        if let Some((k, v)) = expr.split_once("!=") {
            if k.is_empty() {
                return Err("ERR TSDB: invalid filter".to_string());
            }
            if v.is_empty() {
                Ok(Self::Exists(k.to_string()))
            } else {
                Ok(Self::Neq(k.to_string(), v.to_string()))
            }
        } else if let Some((k, v)) = expr.split_once('=') {
            if k.is_empty() {
                return Err("ERR TSDB: invalid filter".to_string());
            }
            if v.is_empty() {
                Ok(Self::NotExists(k.to_string()))
            } else {
                Ok(Self::Eq(k.to_string(), v.to_string()))
            }
        } else {
            Err(format!("ERR TSDB: invalid filter '{}'", expr))
        }
    }

    fn matches(&self, labels: &BTreeMap<String, String>) -> bool {
        match self {
            Self::Eq(k, v) => labels.get(k).is_some_and(|val| val == v),
            Self::Neq(k, v) => labels.get(k).is_none_or(|val| val != v),
            Self::Exists(k) => labels.contains_key(k),
            Self::NotExists(k) => !labels.contains_key(k),
        }
    }
}

struct TsStore {
    series: BTreeMap<String, Series>,
}

impl TsStore {
    fn new() -> Self {
        Self {
            series: BTreeMap::new(),
        }
    }

    fn upsert_sample(
        &mut self,
        key: &str,
        ts_ms: u64,
        value: f64,
        retention_ms: u64,
        labels: &[(&str, &str)],
    ) {
        let s = self.series.entry(key.to_string()).or_insert_with(|| {
            let mut map = BTreeMap::new();
            for (k, v) in labels {
                map.insert((*k).to_string(), (*v).to_string());
            }
            Series::new(retention_ms, map)
        });
        s.push(ts_ms, value);
    }
}

static STORE: OnceLock<RwLock<TsStore>> = OnceLock::new();

fn store() -> &'static RwLock<TsStore> {
    STORE.get_or_init(|| RwLock::new(TsStore::new()))
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Feeds one 1-second Rudis self-monitoring snapshot into built-in labeled
/// RedisTimeSeries keys (`rudis:metrics:*`).
pub fn record_self_metrics(ts_ms: u64, sample: &crate::autotune::MetricSample) {
    let total_lookups = sample
        .keyspace_hits_delta
        .saturating_add(sample.keyspace_misses_delta);
    let hit_ratio_pct = if total_lookups > 0 {
        (sample.keyspace_hits_delta as f64) * 100.0 / (total_lookups as f64)
    } else {
        100.0
    };

    let mut st = store().write();
    let entries: [(&str, &str, f64); 15] = [
        (
            "rudis:metrics:ops_per_sec",
            "ops_per_sec",
            sample.ops_per_sec as f64,
        ),
        (
            "rudis:metrics:used_memory_bytes",
            "used_memory_bytes",
            sample.used_memory_bytes as f64,
        ),
        (
            "rudis:metrics:maxmemory_bytes",
            "maxmemory_bytes",
            sample.maxmemory_bytes as f64,
        ),
        (
            "rudis:metrics:mem_pressure_pct",
            "mem_pressure_pct",
            sample.mem_pressure_permille as f64 / 10.0,
        ),
        (
            "rudis:metrics:evicted_per_sec",
            "evicted_per_sec",
            sample.evicted_delta as f64,
        ),
        (
            "rudis:metrics:expired_per_sec",
            "expired_per_sec",
            sample.expired_delta as f64,
        ),
        (
            "rudis:metrics:hit_ratio_pct",
            "hit_ratio_pct",
            hit_ratio_pct,
        ),
        (
            "rudis:metrics:connected_clients",
            "connected_clients",
            sample.connected_clients as f64,
        ),
        (
            "rudis:metrics:slowlog_delta",
            "slowlog_delta",
            sample.slowlog_delta as f64,
        ),
        (
            "rudis:metrics:rejected_connections_delta",
            "rejected_connections_delta",
            sample.rejected_connections_delta as f64,
        ),
        (
            "rudis:metrics:repl_max_ack_lag_s",
            "repl_max_ack_lag_s",
            sample.repl_max_ack_lag_secs as f64,
        ),
        (
            "rudis:metrics:repl_max_obuf_pct",
            "repl_max_obuf_pct",
            sample.repl_max_obuf_pct as f64,
        ),
        (
            "rudis:metrics:cpu_max_steal_pct",
            "cpu_max_steal_pct",
            sample.cpu_max_steal_pct as f64,
        ),
        (
            "rudis:metrics:aof_fsync_ms",
            "aof_fsync_ms",
            sample.aof_fsync_ms as f64,
        ),
        (
            "rudis:metrics:io_psi_pct",
            "io_psi_pct",
            sample.io_psi_permille as f64 / 10.0,
        ),
    ];

    for (key, metric_name, val) in entries {
        st.upsert_sample(
            key,
            ts_ms,
            val,
            SELF_METRICS_RETENTION_MS,
            &[
                ("source", "rudis"),
                ("category", "self_metrics"),
                ("metric", metric_name),
            ],
        );
    }
}

fn query_range_samples(
    series: &Series,
    from_ms: u64,
    to_ms: u64,
    agg: Option<(Aggregation, u64)>,
    count: Option<usize>,
    reverse: bool,
) -> Vec<Sample> {
    let mut raw: Vec<Sample> = series
        .samples
        .iter()
        .copied()
        .filter(|s| s.ts_ms >= from_ms && s.ts_ms <= to_ms)
        .collect();

    if let Some((agg_kind, bucket_ms)) = agg
        && bucket_ms > 0
        && !raw.is_empty()
    {
        let mut buckets: BTreeMap<u64, Vec<f64>> = BTreeMap::new();
        for s in raw {
            let bucket_ts = (s.ts_ms / bucket_ms) * bucket_ms;
            buckets.entry(bucket_ts).or_default().push(s.value);
        }
        raw = buckets
            .into_iter()
            .filter_map(|(ts_ms, vals)| {
                if vals.is_empty() {
                    return None;
                }
                let value = match agg_kind {
                    Aggregation::Avg => vals.iter().sum::<f64>() / vals.len() as f64,
                    Aggregation::Sum => vals.iter().sum(),
                    Aggregation::Min => vals.iter().copied().fold(f64::INFINITY, f64::min),
                    Aggregation::Max => vals.iter().copied().fold(f64::NEG_INFINITY, f64::max),
                    Aggregation::First => vals[0],
                    Aggregation::Last => *vals.last().unwrap(),
                    Aggregation::Count => vals.len() as f64,
                };
                Some(Sample { ts_ms, value })
            })
            .collect();
    }

    if reverse {
        raw.reverse();
    }
    if let Some(n) = count {
        raw.truncate(n);
    }
    raw
}

fn parse_ts_bound(arg: &Bytes, is_end: bool) -> Result<u64, String> {
    let s = std::str::from_utf8(arg).map_err(|_| "ERR TSDB: invalid timestamp".to_string())?;
    if s == "-" && !is_end {
        return Ok(0);
    }
    if s == "+" && is_end {
        return Ok(u64::MAX);
    }
    s.parse::<u64>()
        .map_err(|_| "ERR TSDB: invalid timestamp".to_string())
}

fn write_bulk_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(format!("${}\r\n", s.len()).as_bytes());
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

fn format_f64(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        format!("{:.6}", v)
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_string()
    }
}

fn write_sample(out: &mut Vec<u8>, s: Sample) {
    out.extend_from_slice(b"*2\r\n");
    out.extend_from_slice(format!(":{}\r\n", s.ts_ms).as_bytes());
    write_bulk_str(out, &format_f64(s.value));
}

fn write_labels(out: &mut Vec<u8>, labels: &BTreeMap<String, String>) {
    out.extend_from_slice(format!("*{}\r\n", labels.len()).as_bytes());
    for (k, v) in labels {
        out.extend_from_slice(b"*2\r\n");
        write_bulk_str(out, k);
        write_bulk_str(out, v);
    }
}

/// Executes RedisTimeSeries-compatible `TS.*` commands.
/// `cmd_name` is the uppercase command name (e.g. `"TS.RANGE"`, `"TS.ADD"`),
/// and `args` are the arguments following the command name.
pub fn run(cmd_name: &str, args: &[Bytes], out: &mut Vec<u8>) {
    match cmd_name {
        "TS.CREATE" => exec_create(args, out),
        "TS.ADD" => exec_add(args, out),
        "TS.GET" => exec_get(args, out),
        "TS.RANGE" => exec_range(args, false, out),
        "TS.REVRANGE" => exec_range(args, true, out),
        "TS.MGET" => exec_mget(args, out),
        "TS.MRANGE" => exec_mrange(args, out),
        "TS.QUERYINDEX" => exec_queryindex(args, out),
        "TS.INFO" => exec_info(args, out),
        _ => out.extend_from_slice(
            format!("-ERR unknown TimeSeries command '{}'\r\n", cmd_name).as_bytes(),
        ),
    }
}

fn parse_create_options(
    args: &[Bytes],
    mut idx: usize,
) -> Result<(u64, BTreeMap<String, String>), String> {
    let mut retention_ms = 0u64;
    let mut labels = BTreeMap::new();
    while idx < args.len() {
        let tok = String::from_utf8_lossy(&args[idx]).to_ascii_uppercase();
        match tok.as_str() {
            "RETENTION" => {
                idx += 1;
                if idx >= args.len() {
                    return Err("ERR TSDB: missing RETENTION value".to_string());
                }
                retention_ms = std::str::from_utf8(&args[idx])
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| "ERR TSDB: invalid RETENTION value".to_string())?;
                idx += 1;
            }
            "LABELS" => {
                idx += 1;
                while idx + 1 < args.len() {
                    let k = String::from_utf8_lossy(&args[idx]).to_string();
                    let v = String::from_utf8_lossy(&args[idx + 1]).to_string();
                    labels.insert(k, v);
                    idx += 2;
                }
                if idx < args.len() {
                    return Err("ERR TSDB: odd number of LABELS arguments".to_string());
                }
            }
            "DUPLICATE_POLICY" | "ENCODING" | "CHUNK_SIZE" => {
                // Accept standard RedisTimeSeries options gracefully.
                idx += 2;
            }
            _ => {
                return Err(format!("ERR TSDB: unknown option '{}'", tok));
            }
        }
    }
    Ok((retention_ms, labels))
}

fn exec_create(args: &[Bytes], out: &mut Vec<u8>) {
    if args.is_empty() {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.create' command\r\n");
        return;
    }
    let key = String::from_utf8_lossy(&args[0]).to_string();
    let (retention_ms, labels) = match parse_create_options(args, 1) {
        Ok(v) => v,
        Err(e) => {
            out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
            return;
        }
    };
    let mut st = store().write();
    if st.series.contains_key(&key) {
        out.extend_from_slice(b"-ERR TSDB: key already exists\r\n");
        return;
    }
    st.series.insert(key, Series::new(retention_ms, labels));
    out.extend_from_slice(b"+OK\r\n");
}

fn exec_add(args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() < 3 {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.add' command\r\n");
        return;
    }
    let key = String::from_utf8_lossy(&args[0]).to_string();
    let ts_str = String::from_utf8_lossy(&args[1]);
    let ts_ms = if ts_str == "*" {
        unix_now_ms()
    } else {
        match ts_str.parse::<u64>() {
            Ok(v) => v,
            Err(_) => {
                out.extend_from_slice(b"-ERR TSDB: invalid timestamp\r\n");
                return;
            }
        }
    };
    let value: f64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|v| v.is_finite())
    {
        Some(v) => v,
        None => {
            out.extend_from_slice(b"-ERR TSDB: invalid value\r\n");
            return;
        }
    };
    let (retention_ms, labels) = match parse_create_options(args, 3) {
        Ok(v) => v,
        Err(e) => {
            out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
            return;
        }
    };

    let mut st = store().write();
    let s = st
        .series
        .entry(key)
        .or_insert_with(|| Series::new(retention_ms, labels));
    s.push(ts_ms, value);
    out.extend_from_slice(format!(":{}\r\n", ts_ms).as_bytes());
}

fn exec_get(args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() != 1 {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.get' command\r\n");
        return;
    }
    let key = String::from_utf8_lossy(&args[0]);
    let st = store().read();
    let Some(s) = st.series.get(key.as_ref()) else {
        out.extend_from_slice(b"-ERR TSDB: the key does not exist\r\n");
        return;
    };
    if let Some(&last) = s.samples.back() {
        write_sample(out, last);
    } else {
        out.extend_from_slice(b"*0\r\n");
    }
}

fn parse_range_modifiers(
    args: &[Bytes],
    mut idx: usize,
) -> Result<
    (
        Option<(Aggregation, u64)>,
        Option<usize>,
        bool,
        Vec<LabelFilter>,
    ),
    String,
> {
    let mut agg = None;
    let mut count = None;
    let mut with_labels = false;
    let mut filters = Vec::new();

    while idx < args.len() {
        let tok = String::from_utf8_lossy(&args[idx]).to_ascii_uppercase();
        match tok.as_str() {
            "AGGREGATION" => {
                if idx + 2 >= args.len() {
                    return Err(
                        "ERR TSDB: AGGREGATION requires type and bucketDuration".to_string()
                    );
                }
                let kind_str = String::from_utf8_lossy(&args[idx + 1]);
                let kind = Aggregation::parse(&kind_str)
                    .ok_or_else(|| format!("ERR TSDB: unknown aggregation '{}'", kind_str))?;
                let bucket_ms = std::str::from_utf8(&args[idx + 2])
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .filter(|&b| b > 0)
                    .ok_or_else(|| "ERR TSDB: invalid bucketDuration".to_string())?;
                agg = Some((kind, bucket_ms));
                idx += 3;
            }
            "COUNT" => {
                if idx + 1 >= args.len() {
                    return Err("ERR TSDB: COUNT requires a number".to_string());
                }
                let n = std::str::from_utf8(&args[idx + 1])
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                    .ok_or_else(|| "ERR TSDB: invalid COUNT".to_string())?;
                count = Some(n);
                idx += 2;
            }
            "WITHLABELS" => {
                with_labels = true;
                idx += 1;
            }
            "FILTER" => {
                idx += 1;
                while idx < args.len() {
                    let expr = String::from_utf8_lossy(&args[idx]);
                    filters.push(LabelFilter::parse(&expr)?);
                    idx += 1;
                }
            }
            _ => {
                return Err(format!("ERR TSDB: unexpected argument '{}'", tok));
            }
        }
    }
    Ok((agg, count, with_labels, filters))
}

fn exec_range(args: &[Bytes], reverse: bool, out: &mut Vec<u8>) {
    if args.len() < 3 {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.range' command\r\n");
        return;
    }
    let key = String::from_utf8_lossy(&args[0]);
    let from_ms = match parse_ts_bound(&args[1], false) {
        Ok(v) => v,
        Err(e) => {
            out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
            return;
        }
    };
    let to_ms = match parse_ts_bound(&args[2], true) {
        Ok(v) => v,
        Err(e) => {
            out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
            return;
        }
    };
    let (agg, count, _, _) = match parse_range_modifiers(args, 3) {
        Ok(v) => v,
        Err(e) => {
            out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
            return;
        }
    };
    let st = store().read();
    let Some(s) = st.series.get(key.as_ref()) else {
        out.extend_from_slice(b"-ERR TSDB: the key does not exist\r\n");
        return;
    };
    let samples = query_range_samples(s, from_ms, to_ms, agg, count, reverse);
    out.extend_from_slice(format!("*{}\r\n", samples.len()).as_bytes());
    for smp in samples {
        write_sample(out, smp);
    }
}

fn exec_mget(args: &[Bytes], out: &mut Vec<u8>) {
    let (_, _, with_labels, filters) = match parse_range_modifiers(args, 0) {
        Ok(v) => v,
        Err(e) => {
            out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
            return;
        }
    };
    if filters.is_empty() {
        out.extend_from_slice(b"-ERR TSDB: MGET requires FILTER\r\n");
        return;
    }
    let st = store().read();
    let matched: Vec<(&String, &Series)> = st
        .series
        .iter()
        .filter(|(_, s)| filters.iter().all(|f| f.matches(&s.labels)))
        .collect();
    out.extend_from_slice(format!("*{}\r\n", matched.len()).as_bytes());
    for (k, s) in matched {
        out.extend_from_slice(b"*3\r\n");
        write_bulk_str(out, k);
        if with_labels {
            write_labels(out, &s.labels);
        } else {
            out.extend_from_slice(b"*0\r\n");
        }
        if let Some(&last) = s.samples.back() {
            write_sample(out, last);
        } else {
            out.extend_from_slice(b"*0\r\n");
        }
    }
}

fn exec_mrange(args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() < 4 {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.mrange' command\r\n");
        return;
    }
    let from_ms = match parse_ts_bound(&args[0], false) {
        Ok(v) => v,
        Err(e) => {
            out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
            return;
        }
    };
    let to_ms = match parse_ts_bound(&args[1], true) {
        Ok(v) => v,
        Err(e) => {
            out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
            return;
        }
    };
    let (agg, count, with_labels, filters) = match parse_range_modifiers(args, 2) {
        Ok(v) => v,
        Err(e) => {
            out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
            return;
        }
    };
    if filters.is_empty() {
        out.extend_from_slice(b"-ERR TSDB: MRANGE requires FILTER\r\n");
        return;
    }
    let st = store().read();
    let matched: Vec<(&String, &Series)> = st
        .series
        .iter()
        .filter(|(_, s)| filters.iter().all(|f| f.matches(&s.labels)))
        .collect();
    out.extend_from_slice(format!("*{}\r\n", matched.len()).as_bytes());
    for (k, s) in matched {
        let samples = query_range_samples(s, from_ms, to_ms, agg, count, false);
        out.extend_from_slice(b"*3\r\n");
        write_bulk_str(out, k);
        if with_labels {
            write_labels(out, &s.labels);
        } else {
            out.extend_from_slice(b"*0\r\n");
        }
        out.extend_from_slice(format!("*{}\r\n", samples.len()).as_bytes());
        for smp in samples {
            write_sample(out, smp);
        }
    }
}

fn exec_queryindex(args: &[Bytes], out: &mut Vec<u8>) {
    if args.is_empty() {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.queryindex' command\r\n");
        return;
    }
    let mut filters = Vec::with_capacity(args.len());
    for a in args {
        let expr = String::from_utf8_lossy(a);
        match LabelFilter::parse(&expr) {
            Ok(f) => filters.push(f),
            Err(e) => {
                out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
                return;
            }
        }
    }
    let st = store().read();
    let keys: Vec<&String> = st
        .series
        .iter()
        .filter(|(_, s)| filters.iter().all(|f| f.matches(&s.labels)))
        .map(|(k, _)| k)
        .collect();
    out.extend_from_slice(format!("*{}\r\n", keys.len()).as_bytes());
    for k in keys {
        write_bulk_str(out, k);
    }
}

fn exec_info(args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() != 1 {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.info' command\r\n");
        return;
    }
    let key = String::from_utf8_lossy(&args[0]);
    let st = store().read();
    let Some(s) = st.series.get(key.as_ref()) else {
        out.extend_from_slice(b"-ERR TSDB: the key does not exist\r\n");
        return;
    };
    let first_ts = s.samples.front().map(|x| x.ts_ms).unwrap_or(0);
    let last_ts = s.samples.back().map(|x| x.ts_ms).unwrap_or(0);
    out.extend_from_slice(b"*10\r\n");
    write_bulk_str(out, "totalSamples");
    out.extend_from_slice(format!(":{}\r\n", s.samples.len()).as_bytes());
    write_bulk_str(out, "firstTimestamp");
    out.extend_from_slice(format!(":{}\r\n", first_ts).as_bytes());
    write_bulk_str(out, "lastTimestamp");
    out.extend_from_slice(format!(":{}\r\n", last_ts).as_bytes());
    write_bulk_str(out, "retentionTime");
    out.extend_from_slice(format!(":{}\r\n", s.retention_ms).as_bytes());
    write_bulk_str(out, "labels");
    write_labels(out, &s.labels);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_series_retention_and_aggregation() {
        let mut s = Series::new(10_000, BTreeMap::new());
        for i in 0..15u64 {
            s.push(1_000 + i * 1_000, (i * 10) as f64);
        }
        // Retention 10s trims samples older than newest(15_000) - 10_000 = 5_000
        assert_eq!(s.samples.front().unwrap().ts_ms, 5_000);
        assert_eq!(s.samples.back().unwrap().ts_ms, 15_000);

        let agg = query_range_samples(
            &s,
            5_000,
            15_000,
            Some((Aggregation::Avg, 5_000)),
            None,
            false,
        );
        assert_eq!(agg.len(), 3); // buckets 5_000, 10_000, 15_000
        assert!((agg[0].value - 60.0).abs() < 1e-6); // avg(40,50,60,70,80) -> wait 50..90? ts 5000 is i=4 -> 40,50,60,70,80 => avg 60
    }

    #[test]
    fn test_self_metrics_ingestion_and_queryindex() {
        let sample = crate::autotune::MetricSample {
            ts_unix: 1_700_000_010,
            ops_per_sec: 123_456,
            used_memory_bytes: 512 * (1 << 20),
            maxmemory_bytes: 1024 * (1 << 20),
            mem_pressure_permille: 500,
            evicted_delta: 0,
            expired_delta: 12,
            keyspace_hits_delta: 900,
            keyspace_misses_delta: 100,
            slowlog_len: 1,
            connected_clients: 42,
            max_clients: 10_000,
            slowlog_delta: 0,
            rejected_connections_delta: 0,
            repl_max_ack_lag_secs: 0,
            repl_max_obuf_pct: 0,
            cpu_max_steal_pct: 0,
            aof_fsync_ms: 0,
            io_psi_permille: 0,
        };
        record_self_metrics(sample.ts_unix * 1000, &sample);

        let mut out = Vec::new();
        run(
            "TS.QUERYINDEX",
            &[Bytes::from_static(b"source=rudis")],
            &mut out,
        );
        let resp = String::from_utf8(out).unwrap();
        assert!(resp.contains("rudis:metrics:ops_per_sec"));
        assert!(resp.contains("rudis:metrics:mem_pressure_pct"));
        assert!(resp.contains("rudis:metrics:hit_ratio_pct"));
    }
}
