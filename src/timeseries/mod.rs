//! Sharded, Gorilla-compressed, persistent Time-Series engine (`TS.*`) +
//! built-in self-monitoring metrics store + Prometheus/InfluxDB HTTP adapters.
//!
//! Architecture:
//! - **32 lock-striped shards** (`TS_SHARDS = 32`) hashed by series key for
//!   concurrent multi-core writes without a single global write lock.
//! - **Gorilla compression** (Delta-of-Delta timestamps + XOR IEEE-754 `f64`)
//!   sealing every 256 samples into immutable compressed chunks (~1.3–2.2 B/sample,
//!   8×–12× smaller than raw 16 B/sample).
//! - **Inverted Label Index** (2-level `label_name -> label_value -> BTreeSet<String>`) for
//!   O(matched) `TS.MGET` / `TS.MRANGE` / `TS.QUERYINDEX` / PromQL queries.
//! - **Streaming Compaction Rules** (`TS.CREATERULE` / `TS.DELETERULE`) for
//!   automatic downsampling into rollup series.
//! - **Chunked Binary WAL Persistence** (`rudis_ts_wal_{port}.log`) + startup
//!   recovery (`recover_ts_wal`) + optional S3 cold chunk archival.

pub mod gorilla;
pub mod http;

use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const TS_SHARDS: usize = 32;
const CHUNK_SAMPLES: usize = 256;
const MAX_CHUNKS_PER_SERIES: usize = 4_096; // >1M compressed samples per series in RAM
const MAX_COLD_TS_PARQUET_SEGMENTS: usize = 1024;
const TS_COLD_PARQUET_FLUSH_BATCH_SIZE: usize = 256;
const SELF_METRICS_RETENTION_MS: u64 = 3_600_000; // 1 hour at 1s resolution
const TS_WAL_MAGIC: &[u8; 4] = b"TSCH";
const DEFAULT_MAX_SERIES: usize = 100_000;
const DEFAULT_MAX_LABELS_PER_SERIES: usize = 64;

pub static TS_SAMPLES_INGESTED_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static TS_CHUNKS_SEALED_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static TS_S3_COLD_READS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static TS_COLD_PARQUET_FLUSHES_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static TS_COLD_PARQUET_READS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static TS_COLD_PARQUET_BLOOM_PRUNED_TOTAL: AtomicU64 = AtomicU64::new(0);

static TS_MAX_SERIES: OnceLock<AtomicUsize> = OnceLock::new();
static TS_MAX_LABELS_PER_SERIES: OnceLock<AtomicUsize> = OnceLock::new();
static TS_MAX_CHUNKS_PER_SERIES: AtomicUsize = AtomicUsize::new(0);

pub fn max_chunks_per_series() -> usize {
    let v = TS_MAX_CHUNKS_PER_SERIES.load(Ordering::Relaxed);
    if v > 0 { v } else { MAX_CHUNKS_PER_SERIES }
}

pub fn set_ts_max_chunks_per_series(limit: usize) {
    TS_MAX_CHUNKS_PER_SERIES.store(limit, Ordering::Relaxed);
}

fn max_series_cell() -> &'static AtomicUsize {
    TS_MAX_SERIES.get_or_init(|| {
        let v = std::env::var("RUDIS_TS_MAX_SERIES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(DEFAULT_MAX_SERIES);
        AtomicUsize::new(v)
    })
}

pub fn max_series() -> usize {
    max_series_cell().load(Ordering::Relaxed)
}

pub fn set_ts_max_series(limit: usize) {
    max_series_cell().store(limit, Ordering::Relaxed);
}

fn max_labels_per_series_cell() -> &'static AtomicUsize {
    TS_MAX_LABELS_PER_SERIES.get_or_init(|| {
        let v = std::env::var("RUDIS_TS_MAX_LABELS_PER_SERIES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(DEFAULT_MAX_LABELS_PER_SERIES);
        AtomicUsize::new(v)
    })
}

pub fn max_labels_per_series() -> usize {
    max_labels_per_series_cell().load(Ordering::Relaxed)
}

pub fn set_ts_max_labels_per_series(limit: usize) {
    max_labels_per_series_cell().store(limit, Ordering::Relaxed);
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    pub ts_ms: u64,
    pub value: f64,
}

/// Metadata manifest for a cold GZIP-compressed Parquet TSDB segment on disk,
/// with time bounds, compressed size, and a 512-bit 2-hash `series_key` bloom filter
/// for zero-I/O segment pruning.
#[derive(Debug, Clone)]
pub struct ColdParquetTsSegment {
    pub path: PathBuf,
    pub min_ts_ms: u64,
    pub max_ts_ms: u64,
    pub sample_count: usize,
    pub compressed_bytes: usize,
    pub series_bloom: [u64; 8],
}

#[derive(Debug, Clone)]
pub struct SealedTsChunk {
    pub min_ts: u64,
    pub max_ts: u64,
    pub count: usize,
    pub bytes: Vec<u8>,
    /// Optional S3 object key when archived to object storage (enables transparent cold read).
    pub s3_key: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CompactionRule {
    pub dest_key: String,
    pub agg: Aggregation,
    pub bucket_ms: u64,
    // Running accumulator for the current open bucket.
    pub cur_bucket_ts: Option<u64>,
    pub cur_sum: f64,
    pub cur_min: f64,
    pub cur_max: f64,
    pub cur_first: f64,
    pub cur_last: f64,
    pub cur_count: u64,
}

impl CompactionRule {
    fn new(dest_key: String, agg: Aggregation, bucket_ms: u64) -> Self {
        Self {
            dest_key,
            agg,
            bucket_ms,
            cur_bucket_ts: None,
            cur_sum: 0.0,
            cur_min: f64::INFINITY,
            cur_max: f64::NEG_INFINITY,
            cur_first: 0.0,
            cur_last: 0.0,
            cur_count: 0,
        }
    }

    /// Feeds one sample; returns `Some((bucket_ts, aggregated_value))` whenever a bucket closes
    /// (plus updates the running bucket).
    fn observe(&mut self, ts_ms: u64, value: f64) -> Option<(u64, f64)> {
        let bucket_ts = (ts_ms / self.bucket_ms) * self.bucket_ms;
        match self.cur_bucket_ts {
            Some(prev_b) if bucket_ts > prev_b && self.cur_count > 0 => {
                let val = self.current_value();
                self.reset_bucket(bucket_ts, value);
                Some((prev_b, val))
            }
            Some(prev_b) if bucket_ts == prev_b => {
                self.cur_sum += value;
                self.cur_min = self.cur_min.min(value);
                self.cur_max = self.cur_max.max(value);
                self.cur_last = value;
                self.cur_count += 1;
                None
            }
            None => {
                self.reset_bucket(bucket_ts, value);
                None
            }
            Some(_) => None, // Out-of-order older than active bucket: ignore in streaming rule
        }
    }

    fn reset_bucket(&mut self, bucket_ts: u64, value: f64) {
        self.cur_bucket_ts = Some(bucket_ts);
        self.cur_sum = value;
        self.cur_min = value;
        self.cur_max = value;
        self.cur_first = value;
        self.cur_last = value;
        self.cur_count = 1;
    }

    fn current_value(&self) -> f64 {
        match self.agg {
            Aggregation::Avg => self.cur_sum / (self.cur_count.max(1) as f64),
            Aggregation::Sum => self.cur_sum,
            Aggregation::Min => self.cur_min,
            Aggregation::Max => self.cur_max,
            Aggregation::First => self.cur_first,
            Aggregation::Last => self.cur_last,
            Aggregation::Count => self.cur_count as f64,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Series {
    pub retention_ms: u64,
    pub labels: BTreeMap<String, String>,
    pub sealed_chunks: VecDeque<SealedTsChunk>,
    pub active: Vec<Sample>,
    pub total_samples: usize,
    pub rules: Vec<CompactionRule>,
}

impl Series {
    pub fn new(retention_ms: u64, labels: BTreeMap<String, String>) -> Self {
        Self {
            retention_ms,
            labels,
            sealed_chunks: VecDeque::new(),
            active: Vec::with_capacity(64),
            total_samples: 0,
            rules: Vec::new(),
        }
    }

    pub fn first_ts(&self) -> Option<u64> {
        self.sealed_chunks
            .front()
            .map(|c| c.min_ts)
            .or_else(|| self.active.first().map(|s| s.ts_ms))
    }

    pub fn last_ts(&self) -> Option<u64> {
        self.active
            .last()
            .map(|s| s.ts_ms)
            .or_else(|| self.sealed_chunks.back().map(|c| c.max_ts))
    }

    pub fn last_sample(&self) -> Option<Sample> {
        if let Some(&last) = self.active.last() {
            return Some(last);
        }
        let chunk = self.sealed_chunks.back()?;
        gorilla::decode_chunk(&chunk.bytes)?.into_iter().last()
    }

    /// Returns the latest sample with `ts_ms <= target_ts`, scanning in reverse from
    /// `active` then `sealed_chunks` so at most one Gorilla chunk is decoded.
    pub fn sample_at_or_before(&self, target_ts: u64) -> Option<Sample> {
        if let Some(&s) = self.active.iter().rev().find(|s| s.ts_ms <= target_ts) {
            return Some(s);
        }
        for chunk in self.sealed_chunks.iter().rev() {
            if chunk.min_ts > target_ts {
                continue;
            }
            if let Some(decoded) = gorilla::decode_chunk(&chunk.bytes)
                && let Some(s) = decoded.into_iter().rev().find(|s| s.ts_ms <= target_ts)
            {
                return Some(s);
            }
        }
        None
    }

    pub fn memory_bytes(&self) -> usize {
        let sealed: usize = self.sealed_chunks.iter().map(|c| c.bytes.len() + 32).sum();
        sealed + self.active.len() * std::mem::size_of::<Sample>()
    }

    /// Appends a sample (preserving timestamp order), seals a Gorilla chunk when `active`
    /// hits `CHUNK_SAMPLES`, applies retention trimming, and returns any newly sealed chunk
    /// plus any compaction rule rollups to propagate.
    pub fn push(
        &mut self,
        ts_ms: u64,
        value: f64,
    ) -> (Option<SealedTsChunk>, Vec<(String, u64, f64)>) {
        let (sealed, rollups, _evicted) = self.push_with_evicted(ts_ms, value);
        (sealed, rollups)
    }

    fn push_with_evicted(
        &mut self,
        ts_ms: u64,
        value: f64,
    ) -> (
        Option<SealedTsChunk>,
        Vec<(String, u64, f64)>,
        Vec<SealedTsChunk>,
    ) {
        // Insert into active buffer (or update if duplicate timestamp).
        let mut is_duplicate = false;
        if let Some(last) = self.active.last_mut() {
            if ts_ms == last.ts_ms {
                last.value = value;
                is_duplicate = true;
            } else if ts_ms < last.ts_ms {
                match self.active.binary_search_by_key(&ts_ms, |s| s.ts_ms) {
                    Ok(idx) => {
                        self.active[idx].value = value;
                        is_duplicate = true;
                    }
                    Err(idx) => {
                        self.active.insert(idx, Sample { ts_ms, value });
                        self.total_samples += 1;
                    }
                }
            } else {
                self.active.push(Sample { ts_ms, value });
                self.total_samples += 1;
            }
        } else {
            self.active.push(Sample { ts_ms, value });
            self.total_samples += 1;
        }

        // Evaluate streaming compaction rules (skip when overwriting a duplicate timestamp).
        let mut rollups = Vec::new();
        if !is_duplicate {
            for rule in &mut self.rules {
                if let Some((b_ts, b_val)) = rule.observe(ts_ms, value) {
                    rollups.push((rule.dest_key.clone(), b_ts, b_val));
                }
            }
        }

        // Seal active buffer into a Gorilla-compressed chunk once it reaches CHUNK_SAMPLES.
        let mut newly_sealed = None;
        if self.active.len() >= CHUNK_SAMPLES {
            let encoded = gorilla::encode_chunk(&self.active);
            let chunk = SealedTsChunk {
                min_ts: self.active.first().unwrap().ts_ms,
                max_ts: self.active.last().unwrap().ts_ms,
                count: self.active.len(),
                bytes: encoded,
                s3_key: None,
            };
            TS_CHUNKS_SEALED_TOTAL.fetch_add(1, Ordering::Relaxed);
            self.sealed_chunks.push_back(chunk.clone());
            self.active.clear();
            newly_sealed = Some(chunk);
        }

        // Retention trimming.
        if self.retention_ms > 0
            && let Some(newest) = self
                .active
                .last()
                .map(|s| s.ts_ms)
                .or_else(|| self.sealed_chunks.back().map(|c| c.max_ts))
        {
            let cutoff = newest.saturating_sub(self.retention_ms);
            while let Some(front) = self.sealed_chunks.front() {
                if front.max_ts < cutoff {
                    let removed = self.sealed_chunks.pop_front().unwrap();
                    self.total_samples = self.total_samples.saturating_sub(removed.count);
                } else {
                    break;
                }
            }
            if !self.active.is_empty() && self.active[0].ts_ms < cutoff {
                let before = self.active.len();
                self.active.retain(|s| s.ts_ms >= cutoff);
                self.total_samples = self
                    .total_samples
                    .saturating_sub(before - self.active.len());
            }
        }
        let max_chunks = max_chunks_per_series();
        let mut evicted_chunks = Vec::new();
        while self.sealed_chunks.len() > max_chunks {
            if let Some(removed) = self.sealed_chunks.pop_front() {
                self.total_samples = self.total_samples.saturating_sub(removed.count);
                evicted_chunks.push(removed);
            }
        }

        (newly_sealed, rollups, evicted_chunks)
    }

    pub fn collect_range(&self, from_ms: u64, to_ms: u64) -> Vec<Sample> {
        self.collect_range_with_port(0, from_ms, to_ms)
    }

    pub fn collect_range_with_port(&self, base_port: u16, from_ms: u64, to_ms: u64) -> Vec<Sample> {
        let mut out = Vec::new();
        for chunk in &self.sealed_chunks {
            if chunk.max_ts < from_ms || chunk.min_ts > to_ms {
                continue;
            }
            let s3_owned;
            let raw_bytes: &[u8] = if !chunk.bytes.is_empty() {
                &chunk.bytes
            } else if base_port > 0
                && let Some(ref s3k) = chunk.s3_key
                && let Ok(Some(fetched)) = crate::s3::get_chunk_from_s3(base_port, s3k)
            {
                TS_S3_COLD_READS_TOTAL.fetch_add(1, Ordering::Relaxed);
                s3_owned = fetched;
                &s3_owned
            } else {
                continue;
            };
            if let Some(decoded) = gorilla::decode_chunk(raw_bytes) {
                for s in decoded {
                    if s.ts_ms >= from_ms && s.ts_ms <= to_ms {
                        out.push(s);
                    }
                }
            }
        }
        for &s in &self.active {
            if s.ts_ms >= from_ms && s.ts_ms <= to_ms {
                out.push(s);
            }
        }
        out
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
    pub fn parse(s: &str) -> Option<Self> {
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

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Avg => "avg",
            Self::Sum => "sum",
            Self::Min => "min",
            Self::Max => "max",
            Self::First => "first",
            Self::Last => "last",
            Self::Count => "count",
        }
    }
}

#[derive(Debug, Clone)]
pub enum LabelFilter {
    Eq(String, String),
    Neq(String, String),
    RegexMatch(String, String),
    RegexNotMatch(String, String),
    Exists(String),
    NotExists(String),
}

/// Lightweight zero-dependency PromQL regex matcher supporting `|` alternation,
/// `^`/`$` anchors, `.*` / `.+` / `.` wildcards (anchored full-string per PromQL spec).
pub fn prom_regex_matches(pattern: &str, text: &str) -> bool {
    for alt in pattern.split('|') {
        let p = alt.trim_start_matches('^').trim_end_matches('$');
        if glob_wildcard_match(p.as_bytes(), text.as_bytes()) {
            return true;
        }
    }
    false
}

fn glob_wildcard_match(pat: &[u8], text: &[u8]) -> bool {
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;
    while ti < text.len() {
        if pi + 1 < pat.len() && pat[pi] == b'.' && (pat[pi + 1] == b'*' || pat[pi + 1] == b'+') {
            if pat[pi + 1] == b'+' {
                ti += 1;
            }
            pi += 2;
            star_pi = Some(pi);
            star_ti = ti;
        } else if pi < pat.len() && (pat[pi] == b'.' || pat[pi] == text[ti]) {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            star_ti += 1;
            ti = star_ti;
            pi = sp;
        } else {
            return false;
        }
    }
    while pi + 1 < pat.len() && pat[pi] == b'.' && pat[pi + 1] == b'*' {
        pi += 2;
    }
    pi == pat.len()
}

impl LabelFilter {
    pub fn parse(expr: &str) -> Result<Self, String> {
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

    pub fn matches(&self, labels: &BTreeMap<String, String>) -> bool {
        match self {
            Self::Eq(k, v) => labels.get(k).is_some_and(|val| val == v),
            Self::Neq(k, v) => labels.get(k).is_none_or(|val| val != v),
            Self::RegexMatch(k, pat) => labels
                .get(k)
                .is_some_and(|val| prom_regex_matches(pat, val)),
            Self::RegexNotMatch(k, pat) => labels
                .get(k)
                .is_none_or(|val| !prom_regex_matches(pat, val)),
            Self::Exists(k) => labels.contains_key(k),
            Self::NotExists(k) => !labels.contains_key(k),
        }
    }
}

// ---------------------------------------------------------------------------
// 32-Shard Striped Store + Inverted Label Index
// ---------------------------------------------------------------------------

struct TsShard {
    series: HashMap<String, Series>,
}

impl TsShard {
    fn new() -> Self {
        Self {
            series: HashMap::new(),
        }
    }
}

#[derive(Default)]
struct InvertedLabelIndex {
    all_keys: BTreeSet<String>,
    by_pair: HashMap<String, HashMap<String, BTreeSet<String>>>,
    by_key: HashMap<String, BTreeSet<String>>,
}

impl InvertedLabelIndex {
    fn index_series(&mut self, key: &str, labels: &BTreeMap<String, String>) {
        self.all_keys.insert(key.to_string());
        for (k, v) in labels {
            self.by_pair
                .entry(k.clone())
                .or_default()
                .entry(v.clone())
                .or_default()
                .insert(key.to_string());
            self.by_key
                .entry(k.clone())
                .or_default()
                .insert(key.to_string());
        }
    }

    fn remove_series(&mut self, key: &str, labels: &BTreeMap<String, String>) {
        self.all_keys.remove(key);
        for (k, v) in labels {
            if let Some(vals_map) = self.by_pair.get_mut(k) {
                if let Some(set) = vals_map.get_mut(v) {
                    set.remove(key);
                    if set.is_empty() {
                        vals_map.remove(v);
                    }
                }
                if vals_map.is_empty() {
                    self.by_pair.remove(k);
                }
            }
            if let Some(set) = self.by_key.get_mut(k) {
                set.remove(key);
                if set.is_empty() {
                    self.by_key.remove(k);
                }
            }
        }
    }

    fn update_labels(
        &mut self,
        key: &str,
        old_labels: &BTreeMap<String, String>,
        new_labels: &BTreeMap<String, String>,
    ) {
        self.remove_series(key, old_labels);
        self.index_series(key, new_labels);
    }

    /// Returns candidate series keys matching positive filters via posting-list intersection,
    /// then applies negative & regex filters (`Neq`, `NotExists`, `RegexMatch`, `RegexNotMatch`).
    fn query(&self, filters: &[LabelFilter]) -> Vec<String> {
        let mut positive: Option<BTreeSet<String>> = None;
        for f in filters {
            let set_opt = match f {
                LabelFilter::Eq(k, v) => self.by_pair.get(k).and_then(|vals| vals.get(v)),
                LabelFilter::Exists(k) | LabelFilter::RegexMatch(k, _) => self.by_key.get(k),
                LabelFilter::Neq(_, _)
                | LabelFilter::NotExists(_)
                | LabelFilter::RegexNotMatch(_, _) => continue,
            };
            let Some(set) = set_opt else {
                return Vec::new();
            };
            positive = Some(match positive {
                None => set.clone(),
                Some(cur) => cur.intersection(set).cloned().collect(),
            });
            if positive.as_ref().is_some_and(|s| s.is_empty()) {
                return Vec::new();
            }
        }

        let mut candidates = positive.unwrap_or_else(|| self.all_keys.clone());
        for f in filters {
            match f {
                LabelFilter::Neq(k, v) => {
                    if let Some(excluded) = self.by_pair.get(k).and_then(|vals| vals.get(v)) {
                        candidates.retain(|key| !excluded.contains(key));
                    }
                }
                LabelFilter::NotExists(k) => {
                    if let Some(excluded) = self.by_key.get(k) {
                        candidates.retain(|key| !excluded.contains(key));
                    }
                }
                LabelFilter::RegexMatch(k, pat) => {
                    let mut matched = BTreeSet::new();
                    if let Some(vals_map) = self.by_pair.get(k) {
                        for (lv, keys) in vals_map {
                            if prom_regex_matches(pat, lv) {
                                matched.extend(keys.iter().cloned());
                            }
                        }
                    }
                    candidates.retain(|key| matched.contains(key));
                }
                LabelFilter::RegexNotMatch(k, pat) => {
                    let mut excluded = BTreeSet::new();
                    if let Some(vals_map) = self.by_pair.get(k) {
                        for (lv, keys) in vals_map {
                            if prom_regex_matches(pat, lv) {
                                excluded.extend(keys.iter().cloned());
                            }
                        }
                    }
                    candidates.retain(|key| !excluded.contains(key));
                }
                LabelFilter::Eq(_, _) | LabelFilter::Exists(_) => {}
            }
        }
        candidates.into_iter().collect()
    }

    fn label_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.by_key.keys().cloned().collect();
        names.sort();
        names
    }

    fn label_values(&self, name: &str) -> Vec<String> {
        let mut vals: Vec<String> = self
            .by_pair
            .get(name)
            .map(|vals_map| vals_map.keys().cloned().collect())
            .unwrap_or_default();
        vals.sort();
        vals
    }
}

struct TsEngine {
    shards: [RwLock<TsShard>; TS_SHARDS],
    label_index: RwLock<InvertedLabelIndex>,
    total_series: AtomicUsize,
    cold_ts_segments: RwLock<Vec<ColdParquetTsSegment>>,
    cold_parquet_dir: RwLock<Option<PathBuf>>,
    cold_parquet_dirs_by_port: RwLock<HashMap<u16, PathBuf>>,
    pending_cold_samples: parking_lot::Mutex<Vec<crate::parquet_export::TsColdSample>>,
    next_cold_seg_id: AtomicU64,
}

impl TsEngine {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| RwLock::new(TsShard::new())),
            label_index: RwLock::new(InvertedLabelIndex::default()),
            total_series: AtomicUsize::new(0),
            cold_ts_segments: RwLock::new(Vec::new()),
            cold_parquet_dir: RwLock::new(None),
            cold_parquet_dirs_by_port: RwLock::new(HashMap::new()),
            pending_cold_samples: parking_lot::Mutex::new(Vec::new()),
            next_cold_seg_id: AtomicU64::new(1),
        }
    }

    #[inline]
    fn shard_idx(key: &str) -> usize {
        (crate::table::hash_key(key.as_bytes()) as usize) & (TS_SHARDS - 1)
    }

    fn try_reserve_series_slot(&self) -> Result<(), String> {
        let limit = max_series();
        self.total_series
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if cur < limit { Some(cur + 1) } else { None }
            })
            .map(|_| ())
            .map_err(|_| "ERR TSDB: max series limit reached".to_string())
    }

    fn upsert_sample(
        &self,
        base_port: u16,
        key: &str,
        ts_ms: u64,
        value: f64,
        retention_ms: u64,
        labels: &BTreeMap<String, String>,
    ) -> Result<(), String> {
        if labels.len() > max_labels_per_series() {
            return Err("ERR TSDB: max labels per series exceeded".to_string());
        }
        let idx = Self::shard_idx(key);
        let (newly_sealed, rollups, evicted_chunks, series_labels, series_ret) = {
            let mut sh = self.shards[idx].write();
            let is_new = !sh.series.contains_key(key);
            if is_new {
                self.try_reserve_series_slot()?;
            }
            let s = sh
                .series
                .entry(key.to_string())
                .or_insert_with(|| Series::new(retention_ms, labels.clone()));
            let (sealed, rollups, evicted_chunks) = s.push_with_evicted(ts_ms, value);
            let sl = if sealed.is_some() {
                Some(s.labels.clone())
            } else {
                None
            };
            let ret = s.retention_ms;
            if is_new {
                self.label_index.write().index_series(key, labels);
            }
            (sealed, rollups, evicted_chunks, sl, ret)
        };
        TS_SAMPLES_INGESTED_TOTAL.fetch_add(1, Ordering::Relaxed);

        if !evicted_chunks.is_empty() && self.resolve_cold_parquet_dir(base_port).is_some() {
            let mut cold_samples = Vec::new();
            for chunk in evicted_chunks {
                if let Some(decoded) = gorilla::decode_chunk(&chunk.bytes) {
                    for smp in decoded {
                        cold_samples.push(crate::parquet_export::TsColdSample {
                            series_key: key.to_string(),
                            ts_ms: smp.ts_ms as i64,
                            value: smp.value,
                        });
                    }
                }
            }
            if !cold_samples.is_empty() {
                self.enqueue_cold_ts_samples(base_port, cold_samples);
            }
        }

        if let Some(chunk) = newly_sealed
            && base_port > 0
        {
            let lbls = series_labels.unwrap_or_default();
            persist_sealed_chunk(base_port, key, series_ret, &lbls, &chunk);
        }

        for (dest_key, b_ts, b_val) in rollups {
            let empty = BTreeMap::new();
            let _ = self.upsert_sample(base_port, &dest_key, b_ts, b_val, 0, &empty);
        }
        Ok(())
    }

    /// Trims expired samples across all shards for series with `retention_ms > 0`,
    /// and evicts any series that becomes empty, removing its labels from the inverted index.
    /// Lock ordering: shard write lock -> `label_index.write()` (consistent with `upsert_sample` / `exec_alter`).
    fn evict_expired_idle_series(&self, now_ms: u64) -> usize {
        let mut evicted_total = 0usize;
        for shard in &self.shards {
            let mut sh = shard.write();
            let mut empty_keys = Vec::new();
            for (key, s) in sh.series.iter_mut() {
                if s.retention_ms == 0 {
                    continue;
                }
                let cutoff = now_ms.saturating_sub(s.retention_ms);
                while let Some(front) = s.sealed_chunks.front() {
                    if front.max_ts < cutoff {
                        let removed = s.sealed_chunks.pop_front().unwrap();
                        s.total_samples = s.total_samples.saturating_sub(removed.count);
                    } else {
                        break;
                    }
                }
                if !s.active.is_empty() && s.active[0].ts_ms < cutoff {
                    let before = s.active.len();
                    s.active.retain(|smp| smp.ts_ms >= cutoff);
                    s.total_samples = s.total_samples.saturating_sub(before - s.active.len());
                }
                if s.sealed_chunks.is_empty() && s.active.is_empty() {
                    empty_keys.push(key.clone());
                }
            }
            if !empty_keys.is_empty() {
                let mut removed_series = Vec::with_capacity(empty_keys.len());
                for k in empty_keys {
                    if let Some(s) = sh.series.remove(&k) {
                        removed_series.push((k, s.labels));
                    }
                }
                let removed_count = removed_series.len();
                if removed_count > 0 {
                    let mut idx = self.label_index.write();
                    for (k, labels) in &removed_series {
                        idx.remove_series(k, labels);
                    }
                    self.total_series.fetch_sub(removed_count, Ordering::AcqRel);
                    evicted_total += removed_count;
                }
            }
        }
        evicted_total
    }

    fn resolve_cold_parquet_dir(&self, port: u16) -> Option<PathBuf> {
        if port > 0
            && let Some(d) = self.cold_parquet_dirs_by_port.read().get(&port).cloned()
        {
            return Some(d);
        }
        if let Some(d) = self.cold_parquet_dir.read().clone() {
            return Some(d);
        }
        if port > 0
            && let Some(wal_path) = wal_path_for(port)
            && let Some(parent) = wal_path.parent()
        {
            return Some(parent.join("ts_parquet").join(port.to_string()));
        }
        None
    }

    fn flush_ts_batch_to_parquet(
        &self,
        dir: PathBuf,
        batch: Vec<crate::parquet_export::TsColdSample>,
    ) -> Option<ColdParquetTsSegment> {
        if batch.is_empty() {
            return None;
        }
        if std::fs::create_dir_all(&dir).is_err() {
            return None;
        }
        let mut min_ts_ms = u64::MAX;
        let mut max_ts_ms = 0u64;
        let mut series_bloom = [0u64; 8];
        for s in &batch {
            let ts = s.ts_ms.max(0) as u64;
            min_ts_ms = min_ts_ms.min(ts);
            max_ts_ms = max_ts_ms.max(ts);
            if !s.series_key.is_empty() {
                crate::observability::bloom_insert(&mut series_bloom, &s.series_key);
            }
        }
        if min_ts_ms == u64::MAX {
            min_ts_ms = 0;
        }
        let parquet_bytes = crate::parquet_export::write_ts_samples_to_parquet_gzip(&batch);
        let compressed_bytes = parquet_bytes.len();
        let seg_id = self.next_cold_seg_id.fetch_add(1, Ordering::Relaxed);
        let final_path = dir.join(format!("ts_{}.parquet", seg_id));
        let tmp_path = dir.join(format!("ts_{}.parquet.tmp", seg_id));
        if std::fs::write(&tmp_path, &parquet_bytes).is_err() {
            let _ = std::fs::remove_file(&tmp_path);
            return None;
        }
        if std::fs::rename(&tmp_path, &final_path).is_err() {
            let _ = std::fs::remove_file(&tmp_path);
            return None;
        }
        TS_COLD_PARQUET_FLUSHES_TOTAL.fetch_add(1, Ordering::Relaxed);
        let seg = ColdParquetTsSegment {
            path: final_path,
            min_ts_ms,
            max_ts_ms,
            sample_count: batch.len(),
            compressed_bytes,
            series_bloom,
        };
        let mut segs = self.cold_ts_segments.write();
        segs.push(seg.clone());
        while segs.len() > MAX_COLD_TS_PARQUET_SEGMENTS {
            let removed = segs.remove(0);
            let _ = std::fs::remove_file(&removed.path);
        }
        Some(seg)
    }

    fn enqueue_cold_ts_samples(
        &self,
        base_port: u16,
        samples: Vec<crate::parquet_export::TsColdSample>,
    ) {
        let Some(dir) = self.resolve_cold_parquet_dir(base_port) else {
            return;
        };
        let batch_to_flush = {
            let mut pending = self.pending_cold_samples.lock();
            pending.extend(samples);
            if pending.len() >= TS_COLD_PARQUET_FLUSH_BATCH_SIZE {
                Some(std::mem::take(&mut *pending))
            } else {
                None
            }
        };
        if let Some(batch) = batch_to_flush {
            if std::ptr::eq(self, engine()) {
                std::thread::spawn(move || {
                    let _ = engine().flush_ts_batch_to_parquet(dir, batch);
                });
            } else {
                let _ = self.flush_ts_batch_to_parquet(dir, batch);
            }
        }
    }

    fn collect_cold_samples(&self, series_key: &str, from_ms: u64, to_ms: u64) -> Vec<Sample> {
        let mut out = Vec::new();
        // 1. Check any pending cold samples still buffered in RAM (zero visibility gap).
        {
            let pending = self.pending_cold_samples.lock();
            for s in pending.iter() {
                if s.series_key == series_key {
                    let ts = s.ts_ms.max(0) as u64;
                    if ts >= from_ms && ts <= to_ms {
                        out.push(Sample {
                            ts_ms: ts,
                            value: s.value,
                        });
                    }
                }
            }
        }

        // 2. Prune `cold_ts_segments` by [from_ms, to_ms] and 512-bit `series_bloom`.
        let matching_paths: Vec<PathBuf> = {
            let segs = self.cold_ts_segments.read();
            if segs.is_empty() {
                return out;
            }
            let mut paths = Vec::new();
            for seg in segs.iter() {
                if seg.max_ts_ms < from_ms || seg.min_ts_ms > to_ms {
                    continue;
                }
                if !crate::observability::bloom_may_contain(&seg.series_bloom, series_key) {
                    TS_COLD_PARQUET_BLOOM_PRUNED_TOTAL.fetch_add(1, Ordering::Relaxed);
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
            TS_COLD_PARQUET_READS_TOTAL.fetch_add(1, Ordering::Relaxed);
            let Ok(decoded) = crate::parquet_export::read_ts_samples_from_parquet(&raw) else {
                continue;
            };
            for s in decoded {
                if s.series_key == series_key {
                    let ts = s.ts_ms.max(0) as u64;
                    if ts >= from_ms && ts <= to_ms {
                        out.push(Sample {
                            ts_ms: ts,
                            value: s.value,
                        });
                    }
                }
            }
        }
        out
    }

    fn flush_cold_samples_before(
        &self,
        port: u16,
        cutoff_ts_ms: u64,
    ) -> Option<ColdParquetTsSegment> {
        let dir = self.resolve_cold_parquet_dir(port)?;
        let mut batch = {
            let mut pending = self.pending_cold_samples.lock();
            std::mem::take(&mut *pending)
        };

        for shard in &self.shards {
            let mut sh = shard.write();
            for (key, s) in sh.series.iter_mut() {
                // Pop sealed chunks strictly older than cutoff_ts_ms.
                while let Some(front) = s.sealed_chunks.front() {
                    if front.max_ts < cutoff_ts_ms {
                        let removed = s.sealed_chunks.pop_front().unwrap();
                        s.total_samples = s.total_samples.saturating_sub(removed.count);
                        if let Some(decoded) = gorilla::decode_chunk(&removed.bytes) {
                            for smp in decoded {
                                batch.push(crate::parquet_export::TsColdSample {
                                    series_key: key.clone(),
                                    ts_ms: smp.ts_ms as i64,
                                    value: smp.value,
                                });
                            }
                        }
                    } else if front.min_ts < cutoff_ts_ms {
                        // Chunk straddles cutoff_ts_ms: split into cold (< cutoff) and hot (>= cutoff).
                        let removed = s.sealed_chunks.pop_front().unwrap();
                        s.total_samples = s.total_samples.saturating_sub(removed.count);
                        if let Some(decoded) = gorilla::decode_chunk(&removed.bytes) {
                            let mut keep = Vec::new();
                            for smp in decoded {
                                if smp.ts_ms < cutoff_ts_ms {
                                    batch.push(crate::parquet_export::TsColdSample {
                                        series_key: key.clone(),
                                        ts_ms: smp.ts_ms as i64,
                                        value: smp.value,
                                    });
                                } else {
                                    keep.push(smp);
                                }
                            }
                            if !keep.is_empty() {
                                let encoded = gorilla::encode_chunk(&keep);
                                let kept_chunk = SealedTsChunk {
                                    min_ts: keep.first().unwrap().ts_ms,
                                    max_ts: keep.last().unwrap().ts_ms,
                                    count: keep.len(),
                                    bytes: encoded,
                                    s3_key: None,
                                };
                                s.total_samples += kept_chunk.count;
                                s.sealed_chunks.push_front(kept_chunk);
                            }
                        }
                        break;
                    } else {
                        break;
                    }
                }

                // Extract active samples older than cutoff_ts_ms.
                if !s.active.is_empty() && s.active[0].ts_ms < cutoff_ts_ms {
                    let mut keep = Vec::with_capacity(s.active.len());
                    let mut moved = 0usize;
                    for smp in s.active.drain(..) {
                        if smp.ts_ms < cutoff_ts_ms {
                            batch.push(crate::parquet_export::TsColdSample {
                                series_key: key.clone(),
                                ts_ms: smp.ts_ms as i64,
                                value: smp.value,
                            });
                            moved += 1;
                        } else {
                            keep.push(smp);
                        }
                    }
                    s.active = keep;
                    s.total_samples = s.total_samples.saturating_sub(moved);
                }
            }
        }

        self.flush_ts_batch_to_parquet(dir, batch)
    }
}

/// Configures the directory where cold TSDB samples are flushed as GZIP-compressed
/// Apache Parquet v1 segments. Pass `None` to disable cold Parquet tiering for `port`.
pub fn set_ts_parquet_dir(port: u16, dir: Option<PathBuf>) {
    let eng = engine();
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

/// Flushes all in-memory TSDB samples with `ts_ms < cutoff_ts_ms` (plus any pending
/// spilled samples) into a GZIP-compressed Parquet segment indexed by `(min_ts_ms, max_ts_ms)`
/// and a 512-bit `series_key` bloom filter.
pub fn flush_cold_samples_before(port: u16, cutoff_ts_ms: u64) -> Option<ColdParquetTsSegment> {
    engine().flush_cold_samples_before(port, cutoff_ts_ms)
}

/// Synchronously flushes any buffered spilled TSDB samples to a GZIP-compressed Parquet segment.
pub fn flush_pending_cold_ts_samples_for_port(port: u16) -> Option<ColdParquetTsSegment> {
    let eng = engine();
    let dir = eng.resolve_cold_parquet_dir(port)?;
    let batch = {
        let mut pending = eng.pending_cold_samples.lock();
        if pending.is_empty() {
            return None;
        }
        std::mem::take(&mut *pending)
    };
    eng.flush_ts_batch_to_parquet(dir, batch)
}

/// Returns a snapshot of all active cold Parquet TSDB segments in the manifest.
pub fn cold_ts_segments_snapshot() -> Vec<ColdParquetTsSegment> {
    engine().cold_ts_segments.read().clone()
}

/// Clears the cold Parquet TSDB segment manifest and pending buffer (primarily for tests).
pub fn clear_cold_ts_segments() {
    let eng = engine();
    eng.pending_cold_samples.lock().clear();
    eng.cold_ts_segments.write().clear();
}

static ENGINE: OnceLock<TsEngine> = OnceLock::new();

fn engine() -> &'static TsEngine {
    ENGINE.get_or_init(TsEngine::new)
}

// ---------------------------------------------------------------------------
// Chunked Binary WAL Persistence + Startup Recovery + Optional S3 Archive
// ---------------------------------------------------------------------------

static TS_WAL_FILES: OnceLock<RwLock<HashMap<u16, PathBuf>>> = OnceLock::new();
static TS_WAL_WRITE_LOCK: OnceLock<parking_lot::Mutex<()>> = OnceLock::new();

pub fn enable_ts_wal(base_port: u16, dir: PathBuf) {
    let path = dir.join(format!("rudis_ts_wal_{}.log", base_port));
    TS_WAL_FILES
        .get_or_init(|| RwLock::new(HashMap::new()))
        .write()
        .insert(base_port, path);
}

fn wal_path_for(base_port: u16) -> Option<PathBuf> {
    TS_WAL_FILES
        .get()
        .and_then(|m| m.read().get(&base_port).cloned())
}

fn encode_wal_record(
    key: &str,
    retention_ms: u64,
    labels: &BTreeMap<String, String>,
    chunk: &SealedTsChunk,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64 + key.len() + chunk.bytes.len());
    buf.extend_from_slice(TS_WAL_MAGIC);
    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
    buf.extend_from_slice(key.as_bytes());
    buf.extend_from_slice(&retention_ms.to_le_bytes());
    buf.extend_from_slice(&(labels.len() as u32).to_le_bytes());
    for (k, v) in labels {
        buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
        buf.extend_from_slice(k.as_bytes());
        buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
        buf.extend_from_slice(v.as_bytes());
    }
    buf.extend_from_slice(&chunk.min_ts.to_le_bytes());
    buf.extend_from_slice(&chunk.max_ts.to_le_bytes());
    buf.extend_from_slice(&(chunk.count as u32).to_le_bytes());
    buf.extend_from_slice(&(chunk.bytes.len() as u32).to_le_bytes());
    buf.extend_from_slice(&chunk.bytes);
    buf
}

fn persist_sealed_chunk(
    base_port: u16,
    key: &str,
    retention_ms: u64,
    labels: &BTreeMap<String, String>,
    chunk: &SealedTsChunk,
) {
    if let Some(path) = wal_path_for(base_port) {
        let rec = encode_wal_record(key, retention_ms, labels, chunk);
        let _guard = TS_WAL_WRITE_LOCK
            .get_or_init(|| parking_lot::Mutex::new(()))
            .lock();
        if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(&path) {
            let _ = f.write_all(&rec);
        }
    }
    // Non-blocking background S3 cold archive if `--s3-snapshot-uri` is configured.
    let _ = crate::s3::enqueue_chunk_upload(
        base_port,
        &format!("ts_{}", key),
        chunk.min_ts,
        chunk.bytes.clone(),
    );
}

/// Flushes all active in-memory sample buffers into the TS WAL file (e.g. on shutdown or explicit flush).
pub fn flush_all_active_to_wal(base_port: u16) -> usize {
    let Some(path) = wal_path_for(base_port) else {
        return 0;
    };
    let mut records = Vec::new();
    let mut flushed = 0usize;
    let eng = engine();
    for shard in &eng.shards {
        let sh = shard.read();
        for (key, s) in &sh.series {
            if s.active.is_empty() {
                continue;
            }
            let encoded = gorilla::encode_chunk(&s.active);
            let chunk = SealedTsChunk {
                min_ts: s.active.first().unwrap().ts_ms,
                max_ts: s.active.last().unwrap().ts_ms,
                count: s.active.len(),
                bytes: encoded,
                s3_key: None,
            };
            records.extend_from_slice(&encode_wal_record(key, s.retention_ms, &s.labels, &chunk));
            flushed += s.active.len();
        }
    }
    if !records.is_empty() {
        let _guard = TS_WAL_WRITE_LOCK
            .get_or_init(|| parking_lot::Mutex::new(()))
            .lock();
        if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(&path) {
            let _ = f.write_all(&records);
            let _ = f.sync_data();
        }
    }
    flushed
}

/// Replays `rudis_ts_wal_{base_port}.log` on startup, restoring all persisted Gorilla chunks.
pub fn recover_ts_wal(base_port: u16) -> usize {
    let Some(path) = wal_path_for(base_port) else {
        return 0;
    };
    let Ok(mut f) = File::open(&path) else {
        return 0;
    };
    let mut data = Vec::new();
    if f.read_to_end(&mut data).is_err() {
        return 0;
    }

    let mut pos = 0usize;
    let mut recovered_chunks = 0usize;
    let eng = engine();

    while pos + 8 <= data.len() {
        if &data[pos..pos + 4] != TS_WAL_MAGIC {
            break;
        }
        pos += 4;
        let read_u32 = |d: &[u8], p: &mut usize| -> Option<u32> {
            if *p + 4 > d.len() {
                return None;
            }
            let v = u32::from_le_bytes(d[*p..*p + 4].try_into().ok()?);
            *p += 4;
            Some(v)
        };
        let read_u64 = |d: &[u8], p: &mut usize| -> Option<u64> {
            if *p + 8 > d.len() {
                return None;
            }
            let v = u64::from_le_bytes(d[*p..*p + 8].try_into().ok()?);
            *p += 8;
            Some(v)
        };
        let Some(klen) = read_u32(&data, &mut pos) else {
            break;
        };
        if pos + klen as usize > data.len() {
            break;
        }
        let key = String::from_utf8_lossy(&data[pos..pos + klen as usize]).to_string();
        pos += klen as usize;

        let Some(retention_ms) = read_u64(&data, &mut pos) else {
            break;
        };
        let Some(label_cnt) = read_u32(&data, &mut pos) else {
            break;
        };
        let mut labels = BTreeMap::new();
        let mut ok = true;
        for _ in 0..label_cnt {
            let (Some(lk), Some(lv)) = (
                read_u32(&data, &mut pos).and_then(|l| {
                    let end = pos + l as usize;
                    if end > data.len() {
                        return None;
                    }
                    let s = String::from_utf8_lossy(&data[pos..end]).to_string();
                    pos = end;
                    Some(s)
                }),
                read_u32(&data, &mut pos).and_then(|l| {
                    let end = pos + l as usize;
                    if end > data.len() {
                        return None;
                    }
                    let s = String::from_utf8_lossy(&data[pos..end]).to_string();
                    pos = end;
                    Some(s)
                }),
            ) else {
                ok = false;
                break;
            };
            labels.insert(lk, lv);
        }
        if !ok {
            break;
        }
        let (Some(min_ts), Some(max_ts), Some(count), Some(blen)) = (
            read_u64(&data, &mut pos),
            read_u64(&data, &mut pos),
            read_u32(&data, &mut pos),
            read_u32(&data, &mut pos),
        ) else {
            break;
        };
        if pos + blen as usize > data.len() {
            break;
        }
        let bytes = data[pos..pos + blen as usize].to_vec();
        pos += blen as usize;

        let idx = TsEngine::shard_idx(&key);
        let is_new = {
            let mut sh = eng.shards[idx].write();
            let is_new = !sh.series.contains_key(&key);
            let s = sh
                .series
                .entry(key.clone())
                .or_insert_with(|| Series::new(retention_ms, labels.clone()));
            s.sealed_chunks.push_back(SealedTsChunk {
                min_ts,
                max_ts,
                count: count as usize,
                bytes,
                s3_key: None,
            });
            s.total_samples += count as usize;
            is_new
        };
        if is_new {
            eng.total_series.fetch_add(1, Ordering::Relaxed);
            eng.label_index.write().index_series(&key, &labels);
        }
        recovered_chunks += 1;
    }

    recovered_chunks
}

pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TsCardinalityReport {
    pub total_series: usize,
    pub max_series: usize,
    pub max_labels_per_series: usize,
    pub top_metrics: Vec<(String, usize)>,
    pub top_labels: Vec<(String, usize)>,
}

impl TsEngine {
    fn cardinality_report(&self, top_k: usize) -> TsCardinalityReport {
        let total_series = self.total_series.load(Ordering::Relaxed);
        let idx = self.label_index.read();

        let mut top_metrics: Vec<(String, usize)> = idx
            .by_pair
            .get("__name__")
            .map(|val_map| {
                val_map
                    .iter()
                    .map(|(metric, series_set)| (metric.clone(), series_set.len()))
                    .collect()
            })
            .unwrap_or_default();
        top_metrics.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        top_metrics.truncate(top_k);

        let mut top_labels: Vec<(String, usize)> = idx
            .by_pair
            .iter()
            .map(|(label, val_map)| (label.clone(), val_map.len()))
            .collect();
        top_labels.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        top_labels.truncate(top_k);

        TsCardinalityReport {
            total_series,
            max_series: max_series(),
            max_labels_per_series: max_labels_per_series(),
            top_metrics,
            top_labels,
        }
    }
}

pub fn total_series() -> usize {
    engine().total_series.load(Ordering::Relaxed)
}

pub fn cardinality_report_for_port(_port: u16, top_k: usize) -> TsCardinalityReport {
    match ENGINE.get() {
        Some(eng) => eng.cardinality_report(top_k),
        None => TsCardinalityReport {
            total_series: 0,
            max_series: max_series(),
            max_labels_per_series: max_labels_per_series(),
            top_metrics: Vec::new(),
            top_labels: Vec::new(),
        },
    }
}

pub fn evict_expired_idle_series_for_port(_port: u16) -> usize {
    engine().evict_expired_idle_series(unix_now_ms())
}

pub fn try_ingest_labeled_sample(
    base_port: u16,
    key: &str,
    ts_ms: u64,
    value: f64,
    retention_ms: u64,
    labels: &BTreeMap<String, String>,
) -> Result<(), String> {
    engine().upsert_sample(base_port, key, ts_ms, value, retention_ms, labels)
}

pub fn ingest_labeled_sample(
    base_port: u16,
    key: &str,
    ts_ms: u64,
    value: f64,
    retention_ms: u64,
    labels: &BTreeMap<String, String>,
) {
    let _ = engine().upsert_sample(base_port, key, ts_ms, value, retention_ms, labels);
}

pub fn list_label_names() -> Vec<String> {
    engine().label_index.read().label_names()
}

pub fn list_label_values(name: &str) -> Vec<String> {
    engine().label_index.read().label_values(name)
}

pub fn query_matching_labels(filters: &[LabelFilter]) -> Vec<BTreeMap<String, String>> {
    let eng = engine();
    let keys = eng.label_index.read().query(filters);
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        let idx = TsEngine::shard_idx(&key);
        let sh = eng.shards[idx].read();
        if let Some(s) = sh.series.get(&key) {
            out.push(s.labels.clone());
        }
    }
    out
}

pub fn latest_ts_matching(filters: &[LabelFilter]) -> Option<u64> {
    let eng = engine();
    let keys = eng.label_index.read().query(filters);
    let mut max_ts: Option<u64> = None;
    for key in keys {
        let idx = TsEngine::shard_idx(&key);
        let sh = eng.shards[idx].read();
        if let Some(ts) = sh.series.get(&key).and_then(Series::last_ts) {
            max_ts = Some(max_ts.map_or(ts, |m| m.max(ts)));
        }
    }
    max_ts
}

pub fn query_matching_sample_at_or_before(
    filters: &[LabelFilter],
    target_ts: u64,
) -> Vec<(BTreeMap<String, String>, Sample)> {
    let eng = engine();
    let keys = eng.label_index.read().query(filters);
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        let idx = TsEngine::shard_idx(&key);
        let entry = {
            let sh = eng.shards[idx].read();
            sh.series
                .get(&key)
                .map(|s| (s.labels.clone(), s.sample_at_or_before(target_ts)))
        };
        let Some((labels, hot_smp)) = entry else {
            continue;
        };
        let best = match hot_smp {
            Some(hs) if hs.ts_ms == target_ts => Some(hs),
            Some(hs) => {
                let cold = eng.collect_cold_samples(&key, hs.ts_ms.saturating_add(1), target_ts);
                let cold_best = cold.into_iter().max_by_key(|s| s.ts_ms);
                match cold_best {
                    Some(cs) if cs.ts_ms > hs.ts_ms => Some(cs),
                    _ => Some(hs),
                }
            }
            None => eng
                .collect_cold_samples(&key, 0, target_ts)
                .into_iter()
                .max_by_key(|s| s.ts_ms),
        };
        if let Some(smp) = best {
            out.push((labels, smp));
        }
    }
    out
}

pub fn query_matching_series(
    filters: &[LabelFilter],
    from_ms: u64,
    to_ms: u64,
    agg: Option<(Aggregation, u64)>,
) -> Vec<(String, BTreeMap<String, String>, Vec<Sample>)> {
    let eng = engine();
    let keys = eng.label_index.read().query(filters);
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        let idx = TsEngine::shard_idx(&key);
        let hot_and_labels = {
            let sh = eng.shards[idx].read();
            sh.series
                .get(&key)
                .map(|s| (s.labels.clone(), s.collect_range(from_ms, to_ms)))
        };
        if let Some((labels, hot)) = hot_and_labels {
            let cold = eng.collect_cold_samples(&key, from_ms, to_ms);
            let merged = merge_hot_and_cold_samples(hot, cold);
            let samples = apply_range_modifiers(merged, agg, None, false);
            out.push((key, labels, samples));
        }
    }
    out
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

    let eng = engine();
    for (key, metric_name, val) in entries {
        let mut labels = BTreeMap::new();
        labels.insert("__name__".to_string(), format!("rudis_{}", metric_name));
        labels.insert("source".to_string(), "rudis".to_string());
        labels.insert("category".to_string(), "self_metrics".to_string());
        labels.insert("metric".to_string(), metric_name.to_string());
        let _ = eng.upsert_sample(0, key, ts_ms, val, SELF_METRICS_RETENTION_MS, &labels);
    }
}

/// Merges hot-RAM and cold-Parquet samples in ascending timestamp order,
/// deduplicating equal timestamps in favor of hot RAM.
fn merge_hot_and_cold_samples(hot: Vec<Sample>, cold: Vec<Sample>) -> Vec<Sample> {
    if cold.is_empty() {
        return hot;
    }
    let mut merged: BTreeMap<u64, f64> = BTreeMap::new();
    for s in cold {
        merged.insert(s.ts_ms, s.value);
    }
    for s in hot {
        merged.insert(s.ts_ms, s.value);
    }
    merged
        .into_iter()
        .map(|(ts_ms, value)| Sample { ts_ms, value })
        .collect()
}

fn apply_range_modifiers(
    mut raw: Vec<Sample>,
    agg: Option<(Aggregation, u64)>,
    count: Option<usize>,
    reverse: bool,
) -> Vec<Sample> {
    if let Some((agg_kind, bucket_ms)) = agg
        && bucket_ms > 0
        && !raw.is_empty()
    {
        struct BucketAcc {
            sum: f64,
            min: f64,
            max: f64,
            first: f64,
            last: f64,
            count: u64,
        }
        impl BucketAcc {
            fn new(v: f64) -> Self {
                Self {
                    sum: v,
                    min: v,
                    max: v,
                    first: v,
                    last: v,
                    count: 1,
                }
            }
            fn push(&mut self, v: f64) {
                self.sum += v;
                self.min = self.min.min(v);
                self.max = self.max.max(v);
                self.last = v;
                self.count += 1;
            }
            fn finalize(&self, agg: Aggregation) -> f64 {
                match agg {
                    Aggregation::Avg => self.sum / (self.count as f64),
                    Aggregation::Sum => self.sum,
                    Aggregation::Min => self.min,
                    Aggregation::Max => self.max,
                    Aggregation::First => self.first,
                    Aggregation::Last => self.last,
                    Aggregation::Count => self.count as f64,
                }
            }
        }
        let mut buckets: BTreeMap<u64, BucketAcc> = BTreeMap::new();
        for s in raw {
            let bucket_ts = (s.ts_ms / bucket_ms) * bucket_ms;
            buckets
                .entry(bucket_ts)
                .and_modify(|acc| acc.push(s.value))
                .or_insert_with(|| BucketAcc::new(s.value));
        }
        raw = buckets
            .into_iter()
            .map(|(ts_ms, acc)| Sample {
                ts_ms,
                value: acc.finalize(agg_kind),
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

pub fn query_range_samples(
    series: &Series,
    from_ms: u64,
    to_ms: u64,
    agg: Option<(Aggregation, u64)>,
    count: Option<usize>,
    reverse: bool,
) -> Vec<Sample> {
    let raw = series.collect_range(from_ms, to_ms);
    apply_range_modifiers(raw, agg, count, reverse)
}

/// Transparent hybrid Hot-RAM + Cold-Parquet range query for a single series key.
/// Prunes cold GZIP Parquet segments via `series_bloom` + `[min_ts_ms, max_ts_ms]`,
/// merges and sorts by timestamp, and deduplicates equal timestamps in favor of hot RAM.
pub fn range_query(
    key: &str,
    from_ms: u64,
    to_ms: u64,
    agg: Option<(Aggregation, u64)>,
    count: Option<usize>,
    reverse: bool,
) -> Option<Vec<Sample>> {
    let eng = engine();
    let idx = TsEngine::shard_idx(key);
    let hot_opt = {
        let sh = eng.shards[idx].read();
        sh.series.get(key).map(|s| s.collect_range(from_ms, to_ms))
    };
    let cold = eng.collect_cold_samples(key, from_ms, to_ms);
    if hot_opt.is_none() && cold.is_empty() {
        return None;
    }
    let merged = merge_hot_and_cold_samples(hot_opt.unwrap_or_default(), cold);
    Some(apply_range_modifiers(merged, agg, count, reverse))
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

pub fn format_f64(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else if v.abs() < 1e-4 && v != 0.0 {
        format!("{}", v)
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
pub fn run(cmd_name: &str, args: &[Bytes], out: &mut Vec<u8>) {
    run_for_port(0, cmd_name, args, out);
}

pub fn run_for_port(base_port: u16, cmd_name: &str, args: &[Bytes], out: &mut Vec<u8>) {
    match cmd_name {
        "TS.CREATE" => exec_create(args, out),
        "TS.ALTER" => exec_alter(args, out),
        "TS.ADD" => exec_add(base_port, args, out),
        "TS.MADD" => exec_madd(base_port, args, out),
        "TS.CREATERULE" => exec_createrule(args, out),
        "TS.DELETERULE" => exec_deleterule(args, out),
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
    if labels.len() > max_labels_per_series() {
        out.extend_from_slice(b"-ERR TSDB: max labels per series exceeded\r\n");
        return;
    }
    let eng = engine();
    let idx = TsEngine::shard_idx(&key);
    {
        let mut sh = eng.shards[idx].write();
        if sh.series.contains_key(&key) {
            out.extend_from_slice(b"-ERR TSDB: key already exists\r\n");
            return;
        }
        if let Err(e) = eng.try_reserve_series_slot() {
            out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
            return;
        }
        sh.series
            .insert(key.clone(), Series::new(retention_ms, labels.clone()));
        eng.label_index.write().index_series(&key, &labels);
    }
    out.extend_from_slice(b"+OK\r\n");
}

fn exec_alter(args: &[Bytes], out: &mut Vec<u8>) {
    if args.is_empty() {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.alter' command\r\n");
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
    if labels.len() > max_labels_per_series() {
        out.extend_from_slice(b"-ERR TSDB: max labels per series exceeded\r\n");
        return;
    }
    let eng = engine();
    let idx = TsEngine::shard_idx(&key);
    {
        let mut sh = eng.shards[idx].write();
        let Some(s) = sh.series.get_mut(&key) else {
            out.extend_from_slice(b"-ERR TSDB: the key does not exist\r\n");
            return;
        };
        if retention_ms > 0 {
            s.retention_ms = retention_ms;
        }
        if !labels.is_empty() {
            let old = std::mem::replace(&mut s.labels, labels.clone());
            eng.label_index.write().update_labels(&key, &old, &labels);
        }
    }
    out.extend_from_slice(b"+OK\r\n");
}

fn exec_add(base_port: u16, args: &[Bytes], out: &mut Vec<u8>) {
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

    match engine().upsert_sample(base_port, &key, ts_ms, value, retention_ms, &labels) {
        Ok(()) => out.extend_from_slice(format!(":{}\r\n", ts_ms).as_bytes()),
        Err(e) => out.extend_from_slice(format!("-{}\r\n", e).as_bytes()),
    }
}

fn exec_madd(base_port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    if args.is_empty() || !args.len().is_multiple_of(3) {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.madd' command\r\n");
        return;
    }
    let count = args.len() / 3;
    out.extend_from_slice(format!("*{}\r\n", count).as_bytes());
    let empty = BTreeMap::new();
    let eng = engine();
    for chunk in args.as_chunks::<3>().0 {
        let key = String::from_utf8_lossy(&chunk[0]);
        let ts_str = String::from_utf8_lossy(&chunk[1]);
        let ts_ms = if ts_str == "*" {
            unix_now_ms()
        } else {
            match ts_str.parse::<u64>() {
                Ok(v) => v,
                Err(_) => {
                    out.extend_from_slice(b"-ERR TSDB: invalid timestamp\r\n");
                    continue;
                }
            }
        };
        let Some(value) = std::str::from_utf8(&chunk[2])
            .ok()
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite())
        else {
            out.extend_from_slice(b"-ERR TSDB: invalid value\r\n");
            continue;
        };
        match eng.upsert_sample(base_port, &key, ts_ms, value, 0, &empty) {
            Ok(()) => out.extend_from_slice(format!(":{}\r\n", ts_ms).as_bytes()),
            Err(e) => out.extend_from_slice(format!("-{}\r\n", e).as_bytes()),
        }
    }
}

fn exec_createrule(args: &[Bytes], out: &mut Vec<u8>) {
    // TS.CREATERULE sourceKey destKey AGGREGATION aggregationType bucketDuration
    if args.len() < 5 {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.createrule' command\r\n");
        return;
    }
    let src = String::from_utf8_lossy(&args[0]).to_string();
    let dst = String::from_utf8_lossy(&args[1]).to_string();
    if !String::from_utf8_lossy(&args[2]).eq_ignore_ascii_case("AGGREGATION") {
        out.extend_from_slice(b"-ERR TSDB: expected AGGREGATION keyword\r\n");
        return;
    }
    let agg_str = String::from_utf8_lossy(&args[3]);
    let Some(agg) = Aggregation::parse(&agg_str) else {
        out.extend_from_slice(
            format!("-ERR TSDB: unknown aggregation '{}'\r\n", agg_str).as_bytes(),
        );
        return;
    };
    let Some(bucket_ms) = std::str::from_utf8(&args[4])
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&b| b > 0)
    else {
        out.extend_from_slice(b"-ERR TSDB: invalid bucketDuration\r\n");
        return;
    };
    let eng = engine();
    let dst_idx = TsEngine::shard_idx(&dst);
    if !eng.shards[dst_idx].read().series.contains_key(&dst) {
        out.extend_from_slice(b"-ERR TSDB: destination key does not exist\r\n");
        return;
    }
    let src_idx = TsEngine::shard_idx(&src);
    let mut sh = eng.shards[src_idx].write();
    let Some(s) = sh.series.get_mut(&src) else {
        out.extend_from_slice(b"-ERR TSDB: source key does not exist\r\n");
        return;
    };
    if s.rules.iter().any(|r| r.dest_key == dst) {
        out.extend_from_slice(b"-ERR TSDB: compaction rule already exists\r\n");
        return;
    }
    s.rules.push(CompactionRule::new(dst, agg, bucket_ms));
    out.extend_from_slice(b"+OK\r\n");
}

fn exec_deleterule(args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() != 2 {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.deleterule' command\r\n");
        return;
    }
    let src = String::from_utf8_lossy(&args[0]);
    let dst = String::from_utf8_lossy(&args[1]);
    let eng = engine();
    let src_idx = TsEngine::shard_idx(&src);
    let mut sh = eng.shards[src_idx].write();
    let Some(s) = sh.series.get_mut(src.as_ref()) else {
        out.extend_from_slice(b"-ERR TSDB: the key does not exist\r\n");
        return;
    };
    let before = s.rules.len();
    s.rules.retain(|r| r.dest_key != dst.as_ref());
    if s.rules.len() == before {
        out.extend_from_slice(b"-ERR TSDB: compaction rule does not exist\r\n");
    } else {
        out.extend_from_slice(b"+OK\r\n");
    }
}

fn exec_get(args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() != 1 {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.get' command\r\n");
        return;
    }
    let key = String::from_utf8_lossy(&args[0]);
    let eng = engine();
    let idx = TsEngine::shard_idx(&key);
    let sh = eng.shards[idx].read();
    let Some(s) = sh.series.get(key.as_ref()) else {
        out.extend_from_slice(b"-ERR TSDB: the key does not exist\r\n");
        return;
    };
    if let Some(last) = s.last_sample() {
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
    let Some(samples) = range_query(key.as_ref(), from_ms, to_ms, agg, count, reverse) else {
        out.extend_from_slice(b"-ERR TSDB: the key does not exist\r\n");
        return;
    };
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
    let eng = engine();
    let keys = eng.label_index.read().query(&filters);
    let mut rows = Vec::with_capacity(keys.len());
    for k in keys {
        let idx = TsEngine::shard_idx(&k);
        let sh = eng.shards[idx].read();
        if let Some(s) = sh.series.get(&k) {
            rows.push((k, s.labels.clone(), s.last_sample()));
        }
    }
    out.extend_from_slice(format!("*{}\r\n", rows.len()).as_bytes());
    for (k, labels, last) in rows {
        out.extend_from_slice(b"*3\r\n");
        write_bulk_str(out, &k);
        if with_labels {
            write_labels(out, &labels);
        } else {
            out.extend_from_slice(b"*0\r\n");
        }
        if let Some(smp) = last {
            write_sample(out, smp);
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
    let eng = engine();
    let keys = eng.label_index.read().query(&filters);
    let mut rows = Vec::with_capacity(keys.len());
    for k in keys {
        let idx = TsEngine::shard_idx(&k);
        let hot_and_labels = {
            let sh = eng.shards[idx].read();
            sh.series
                .get(&k)
                .map(|s| (s.labels.clone(), s.collect_range(from_ms, to_ms)))
        };
        if let Some((labels, hot)) = hot_and_labels {
            let cold = eng.collect_cold_samples(&k, from_ms, to_ms);
            let merged = merge_hot_and_cold_samples(hot, cold);
            let samples = apply_range_modifiers(merged, agg, count, false);
            rows.push((k, labels, samples));
        }
    }
    out.extend_from_slice(format!("*{}\r\n", rows.len()).as_bytes());
    for (k, labels, samples) in rows {
        out.extend_from_slice(b"*3\r\n");
        write_bulk_str(out, &k);
        if with_labels {
            write_labels(out, &labels);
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
    let keys = engine().label_index.read().query(&filters);
    out.extend_from_slice(format!("*{}\r\n", keys.len()).as_bytes());
    for k in keys {
        write_bulk_str(out, &k);
    }
}

fn exec_info(args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() != 1 {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'ts.info' command\r\n");
        return;
    }
    let key = String::from_utf8_lossy(&args[0]);
    let eng = engine();
    let idx = TsEngine::shard_idx(&key);
    let sh = eng.shards[idx].read();
    let Some(s) = sh.series.get(key.as_ref()) else {
        out.extend_from_slice(b"-ERR TSDB: the key does not exist\r\n");
        return;
    };
    let first_ts = s.first_ts().unwrap_or(0);
    let last_ts = s.last_sample().map(|x| x.ts_ms).unwrap_or(0);
    let chunk_count = s.sealed_chunks.len() + usize::from(!s.active.is_empty());
    out.extend_from_slice(b"*16\r\n");
    write_bulk_str(out, "totalSamples");
    out.extend_from_slice(format!(":{}\r\n", s.total_samples).as_bytes());
    write_bulk_str(out, "memoryUsage");
    out.extend_from_slice(format!(":{}\r\n", s.memory_bytes()).as_bytes());
    write_bulk_str(out, "firstTimestamp");
    out.extend_from_slice(format!(":{}\r\n", first_ts).as_bytes());
    write_bulk_str(out, "lastTimestamp");
    out.extend_from_slice(format!(":{}\r\n", last_ts).as_bytes());
    write_bulk_str(out, "retentionTime");
    out.extend_from_slice(format!(":{}\r\n", s.retention_ms).as_bytes());
    write_bulk_str(out, "chunkCount");
    out.extend_from_slice(format!(":{}\r\n", chunk_count).as_bytes());
    write_bulk_str(out, "labels");
    write_labels(out, &s.labels);
    write_bulk_str(out, "rules");
    out.extend_from_slice(format!("*{}\r\n", s.rules.len()).as_bytes());
    for r in &s.rules {
        out.extend_from_slice(b"*3\r\n");
        write_bulk_str(out, &r.dest_key);
        out.extend_from_slice(format!(":{}\r\n", r.bucket_ms).as_bytes());
        write_bulk_str(out, r.agg.as_str());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::RwLock as StdRwLock;

    static TEST_LIMIT_LOCK: StdRwLock<()> = StdRwLock::new(());

    struct RestoreLimits {
        orig_series: usize,
        orig_labels: usize,
    }

    impl Drop for RestoreLimits {
        fn drop(&mut self) {
            set_ts_max_series(self.orig_series);
            set_ts_max_labels_per_series(self.orig_labels);
        }
    }

    #[test]
    fn test_series_retention_and_aggregation() {
        let _guard = TEST_LIMIT_LOCK.read().unwrap();
        let mut s = Series::new(10_000, BTreeMap::new());
        for i in 0..15u64 {
            s.push(1_000 + i * 1_000, (i * 10) as f64);
        }
        assert_eq!(s.first_ts().unwrap(), 5_000);
        assert_eq!(s.last_sample().unwrap().ts_ms, 15_000);

        let agg = query_range_samples(
            &s,
            5_000,
            15_000,
            Some((Aggregation::Avg, 5_000)),
            None,
            false,
        );
        assert_eq!(agg.len(), 3);
        assert!((agg[0].value - 60.0).abs() < 1e-6);
    }

    #[test]
    fn test_self_metrics_ingestion_and_queryindex() {
        let _guard = TEST_LIMIT_LOCK.read().unwrap();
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

    #[test]
    fn test_compaction_rule_and_madd() {
        let _guard = TEST_LIMIT_LOCK.read().unwrap();
        let mut out = Vec::new();
        run("TS.CREATE", &[Bytes::from_static(b"ts_rule_src")], &mut out);
        out.clear();
        run("TS.CREATE", &[Bytes::from_static(b"ts_rule_dst")], &mut out);
        out.clear();
        run(
            "TS.CREATERULE",
            &[
                Bytes::from_static(b"ts_rule_src"),
                Bytes::from_static(b"ts_rule_dst"),
                Bytes::from_static(b"AGGREGATION"),
                Bytes::from_static(b"avg"),
                Bytes::from_static(b"10000"),
            ],
            &mut out,
        );
        assert_eq!(out, b"+OK\r\n");

        // Feed 3 samples in bucket 10_000 (10, 20, 30 -> avg 20) + 1 sample in bucket 20_000 to close bucket 10_000.
        out.clear();
        run(
            "TS.MADD",
            &[
                Bytes::from_static(b"ts_rule_src"),
                Bytes::from_static(b"10000"),
                Bytes::from_static(b"10"),
                Bytes::from_static(b"ts_rule_src"),
                Bytes::from_static(b"12000"),
                Bytes::from_static(b"20"),
                Bytes::from_static(b"ts_rule_src"),
                Bytes::from_static(b"15000"),
                Bytes::from_static(b"30"),
                Bytes::from_static(b"ts_rule_src"),
                Bytes::from_static(b"20000"),
                Bytes::from_static(b"99"),
            ],
            &mut out,
        );
        assert!(
            String::from_utf8(out.clone())
                .unwrap()
                .starts_with("*4\r\n")
        );

        out.clear();
        run("TS.GET", &[Bytes::from_static(b"ts_rule_dst")], &mut out);
        let resp = String::from_utf8(out).unwrap();
        assert!(resp.contains(":10000\r\n"));
        assert!(resp.contains("$2\r\n20\r\n"));
    }

    #[test]
    fn test_prometheus_remote_write_and_influx_line_protocol() {
        let _guard = TEST_LIMIT_LOCK.read().unwrap();
        // Build a minimal Prometheus WriteRequest protobuf:
        // TimeSeries { Label(__name__=cpu_usage), Label(host=node1), Sample(value=72.5, ts=1700000000000) }
        fn pb_varint(out: &mut Vec<u8>, mut v: u64) {
            loop {
                let mut b = (v & 0x7f) as u8;
                v >>= 7;
                if v != 0 {
                    b |= 0x80;
                }
                out.push(b);
                if v == 0 {
                    break;
                }
            }
        }
        fn pb_bytes(out: &mut Vec<u8>, field: u64, data: &[u8]) {
            pb_varint(out, (field << 3) | 2);
            pb_varint(out, data.len() as u64);
            out.extend_from_slice(data);
        }
        let mut lbl1 = Vec::new();
        pb_bytes(&mut lbl1, 1, b"__name__");
        pb_bytes(&mut lbl1, 2, b"prom_cpu_test");
        let mut lbl2 = Vec::new();
        pb_bytes(&mut lbl2, 1, b"host");
        pb_bytes(&mut lbl2, 2, b"web1");
        let mut smp = Vec::new();
        pb_varint(&mut smp, (1 << 3) | 1);
        smp.extend_from_slice(&72.5f64.to_bits().to_le_bytes());
        pb_varint(&mut smp, 2 << 3);
        pb_varint(&mut smp, 1_700_000_000_000);
        let mut ts = Vec::new();
        pb_bytes(&mut ts, 1, &lbl1);
        pb_bytes(&mut ts, 1, &lbl2);
        pb_bytes(&mut ts, 2, &smp);
        let mut req = Vec::new();
        pb_bytes(&mut req, 1, &ts);

        let compressed = http::snappy_compress_literals(&req);
        let n = http::ingest_prometheus_remote_write(&compressed, true, 0).unwrap();
        assert_eq!(n, 1);

        let json =
            http::handle_prom_query_http("/api/v1/query?query=prom_cpu_test{host=\"web1\"}", false)
                .unwrap();
        assert!(json.contains("\"72.5\""));

        // InfluxDB Line Protocol test
        let line = "influx_mem,region=us-east used_mb=512.5,free_mb=128i 1700000005000\n";
        let m = http::ingest_influx_line_protocol(line, "ms", 0).unwrap();
        assert_eq!(m, 2);
        let json2 = http::handle_prom_query_http(
            "/api/v1/query?query=influx_mem_used_mb{region=\"us-east\"}",
            false,
        )
        .unwrap();
        assert!(json2.contains("\"512.5\""));
    }

    #[test]
    fn test_two_level_inverted_label_index() {
        let mut idx = InvertedLabelIndex::default();
        let mut l1 = BTreeMap::new();
        l1.insert("env".into(), "prod".into());
        l1.insert("host".into(), "web-1".into());
        l1.insert("only_one".into(), "v1".into());

        let mut l2 = BTreeMap::new();
        l2.insert("env".into(), "prod".into());
        l2.insert("host".into(), "web-2".into());

        let mut l3 = BTreeMap::new();
        l3.insert("env".into(), "staging".into());
        l3.insert("host".into(), "api-1".into());

        idx.index_series("s1", &l1);
        idx.index_series("s2", &l2);
        idx.index_series("s3", &l3);

        assert_eq!(idx.label_values("env"), vec!["prod", "staging"]);
        assert_eq!(idx.label_values("host"), vec!["api-1", "web-1", "web-2"]);
        assert!(idx.label_values("missing").is_empty());

        // Eq + RegexMatch
        assert_eq!(
            idx.query(&[
                LabelFilter::Eq("env".into(), "prod".into()),
                LabelFilter::RegexMatch("host".into(), "web-.*".into()),
            ]),
            vec!["s1", "s2"]
        );

        // RegexNotMatch + Neq
        assert_eq!(
            idx.query(&[LabelFilter::RegexNotMatch("host".into(), "web-.*".into())]),
            vec!["s3"]
        );
        assert_eq!(
            idx.query(&[LabelFilter::Neq("env".into(), "prod".into())]),
            vec!["s3"]
        );

        // update_labels prunes empty inner value sets AND empty outer label maps
        let mut l1_new = BTreeMap::new();
        l1_new.insert("env".into(), "canary".into());
        l1_new.insert("host".into(), "web-1".into());
        idx.update_labels("s1", &l1, &l1_new);
        assert!(
            !idx.by_pair.contains_key("only_one"),
            "empty outer label map should be pruned"
        );
        assert!(!idx.by_key.contains_key("only_one"));
        assert_eq!(idx.label_values("env"), vec!["canary", "prod", "staging"]);

        // remove_series prunes both inner and outer maps
        idx.remove_series("s3", &l3);
        assert!(
            !idx.by_pair["env"].contains_key("staging"),
            "empty inner value set should be pruned"
        );
        assert_eq!(idx.label_values("env"), vec!["canary", "prod"]);
        assert_eq!(idx.label_values("host"), vec!["web-1", "web-2"]);
    }

    #[test]
    fn test_idle_series_eviction_and_label_cleanup() {
        let _guard = TEST_LIMIT_LOCK.read().unwrap();
        let eng = TsEngine::new();

        let mut lbl_idle = BTreeMap::new();
        lbl_idle.insert("env".into(), "ephemeral".into());
        lbl_idle.insert("unique_idle".into(), "gone".into());
        eng.upsert_sample(0, "idle_active", 1_000, 1.0, 10_000, &lbl_idle)
            .unwrap();

        // Series with sealed Gorilla chunk (>256 samples) that also expires completely
        let mut lbl_sealed = BTreeMap::new();
        lbl_sealed.insert("env".into(), "ephemeral_sealed".into());
        for i in 0..260u64 {
            eng.upsert_sample(0, "idle_sealed", 1_000 + i, i as f64, 10_000, &lbl_sealed)
                .unwrap();
        }

        // Series with both expired and fresh samples -> trimmed, NOT evicted
        let mut lbl_partial = BTreeMap::new();
        lbl_partial.insert("env".into(), "active".into());
        eng.upsert_sample(0, "partial", 1_000, 1.0, 10_000, &lbl_partial)
            .unwrap();
        eng.upsert_sample(0, "partial", 50_000, 2.0, 10_000, &lbl_partial)
            .unwrap();

        // Series with retention_ms == 0 -> never evicted
        let mut lbl_forever = BTreeMap::new();
        lbl_forever.insert("env".into(), "forever".into());
        eng.upsert_sample(0, "forever", 1_000, 3.0, 0, &lbl_forever)
            .unwrap();

        assert_eq!(eng.total_series.load(Ordering::Relaxed), 4);

        let evicted = eng.evict_expired_idle_series(55_000);
        assert_eq!(evicted, 2);
        assert_eq!(eng.total_series.load(Ordering::Relaxed), 2);

        let idx = eng.label_index.read();
        assert_eq!(idx.label_values("env"), vec!["active", "forever"]);
        assert!(idx.label_values("unique_idle").is_empty());
        assert!(!idx.label_names().contains(&"unique_idle".to_string()));
    }

    #[test]
    fn test_cardinality_limits_max_series_and_max_labels() {
        let _guard = TEST_LIMIT_LOCK.write().unwrap();
        let _restore = RestoreLimits {
            orig_series: max_series(),
            orig_labels: max_labels_per_series(),
        };

        // 1. Test max_labels_per_series on isolated TsEngine and TS.CREATE / TS.ALTER
        set_ts_max_labels_per_series(2);
        let eng = TsEngine::new();
        let mut ok_labels = BTreeMap::new();
        ok_labels.insert("a".into(), "1".into());
        ok_labels.insert("b".into(), "2".into());
        assert!(
            eng.upsert_sample(0, "s_ok", 1_000, 1.0, 0, &ok_labels)
                .is_ok()
        );

        let mut too_many = ok_labels.clone();
        too_many.insert("c".into(), "3".into());
        let err = eng
            .upsert_sample(0, "s_bad", 1_000, 1.0, 0, &too_many)
            .unwrap_err();
        assert_eq!(err, "ERR TSDB: max labels per series exceeded");
        assert_eq!(eng.total_series.load(Ordering::Relaxed), 1);

        // TS.CREATE & TS.ALTER via global command runner
        let mut out = Vec::new();
        run(
            "TS.CREATE",
            &[
                Bytes::from_static(b"card_lbl_ok"),
                Bytes::from_static(b"LABELS"),
                Bytes::from_static(b"k1"),
                Bytes::from_static(b"v1"),
            ],
            &mut out,
        );
        assert_eq!(out, b"+OK\r\n");

        out.clear();
        run(
            "TS.CREATE",
            &[
                Bytes::from_static(b"card_lbl_fail"),
                Bytes::from_static(b"LABELS"),
                Bytes::from_static(b"k1"),
                Bytes::from_static(b"v1"),
                Bytes::from_static(b"k2"),
                Bytes::from_static(b"v2"),
                Bytes::from_static(b"k3"),
                Bytes::from_static(b"v3"),
            ],
            &mut out,
        );
        assert_eq!(out, b"-ERR TSDB: max labels per series exceeded\r\n");

        out.clear();
        run(
            "TS.ALTER",
            &[
                Bytes::from_static(b"card_lbl_ok"),
                Bytes::from_static(b"LABELS"),
                Bytes::from_static(b"k1"),
                Bytes::from_static(b"v1"),
                Bytes::from_static(b"k2"),
                Bytes::from_static(b"v2"),
                Bytes::from_static(b"k3"),
                Bytes::from_static(b"v3"),
            ],
            &mut out,
        );
        assert_eq!(out, b"-ERR TSDB: max labels per series exceeded\r\n");

        // 2. Test max_series on isolated TsEngine
        set_ts_max_series(2);
        assert!(
            eng.upsert_sample(0, "s_ok_2", 1_000, 2.0, 0, &ok_labels)
                .is_ok()
        );
        assert_eq!(eng.total_series.load(Ordering::Relaxed), 2);
        // Existing series still accepts updates at capacity
        assert!(
            eng.upsert_sample(0, "s_ok_2", 2_000, 3.0, 0, &ok_labels)
                .is_ok()
        );
        // New series is rejected
        let err = eng
            .upsert_sample(0, "s_over", 1_000, 4.0, 0, &ok_labels)
            .unwrap_err();
        assert_eq!(err, "ERR TSDB: max series limit reached");
        assert_eq!(eng.total_series.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_cardinality_report_top_k_culprits() {
        let _guard = TEST_LIMIT_LOCK.read().unwrap();

        // Use an isolated TsEngine so parallel observability tests sharing the global
        // engine cannot inject unrelated spanmetrics series into the Top-K ranking.
        let eng = TsEngine::new();

        // Populate a high-cardinality metric (30 series) with a high-cardinality label (30 distinct values)
        // and a lower-cardinality metric (5 series) with a low-cardinality label (2 distinct values).
        for i in 0..30usize {
            let mut labels = BTreeMap::new();
            labels.insert("__name__".to_string(), "diag_high_card_metric".to_string());
            labels.insert("diag_high_card_user_id".to_string(), format!("user_{}", i));
            labels.insert("diag_tier".to_string(), "prod".to_string());
            eng.upsert_sample(
                0,
                &format!("diag:high_card:{}", i),
                1_700_000_000_000 + i as u64,
                i as f64,
                0,
                &labels,
            )
            .unwrap();
        }
        for i in 0..5usize {
            let mut labels = BTreeMap::new();
            labels.insert("__name__".to_string(), "diag_low_card_metric".to_string());
            labels.insert(
                "diag_tier".to_string(),
                if i % 2 == 0 { "prod" } else { "staging" }.to_string(),
            );
            eng.upsert_sample(
                0,
                &format!("diag:low_card:{}", i),
                1_700_000_001_000 + i as u64,
                i as f64,
                0,
                &labels,
            )
            .unwrap();
        }

        let report = eng.cardinality_report(2);
        assert_eq!(report.total_series, 35);
        assert_eq!(report.max_series, max_series());
        assert_eq!(report.max_labels_per_series, max_labels_per_series());

        assert_eq!(report.top_metrics.len(), 2);
        assert_eq!(
            report.top_metrics[0],
            ("diag_high_card_metric".to_string(), 30)
        );
        assert_eq!(
            report.top_metrics[1],
            ("diag_low_card_metric".to_string(), 5)
        );

        assert_eq!(report.top_labels.len(), 2);
        assert_eq!(
            report.top_labels[0],
            ("diag_high_card_user_id".to_string(), 30)
        );
        assert!(report.top_labels[0].1 >= report.top_labels[1].1);

        // Smoke-check the global port helper as well.
        let global_report = cardinality_report_for_port(6379, 2);
        assert_eq!(global_report.max_series, max_series());
    }

    #[test]
    fn test_tsdb_cold_parquet_flush_bloom_pruning_and_hybrid_range() {
        let _guard = TEST_LIMIT_LOCK.write().unwrap();

        let tmp_dir = std::env::temp_dir().join(format!(
            "rudis_ts_cold_parquet_unit_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).unwrap();

        struct TsColdRestore {
            port: u16,
            tmp_dir: PathBuf,
        }
        impl Drop for TsColdRestore {
            fn drop(&mut self) {
                set_ts_max_chunks_per_series(0);
                set_ts_parquet_dir(self.port, None);
                clear_cold_ts_segments();
                let _ = std::fs::remove_dir_all(&self.tmp_dir);
            }
        }

        let port = 17911;
        let _restore = TsColdRestore {
            port,
            tmp_dir: tmp_dir.clone(),
        };

        clear_cold_ts_segments();
        set_ts_parquet_dir(port, Some(tmp_dir.clone()));

        let series_key = "cold_ts_unit:cpu:node1";
        let mut labels = BTreeMap::new();
        labels.insert("__name__".to_string(), "cold_ts_unit_cpu".to_string());
        labels.insert("host".to_string(), "node1".to_string());

        // Ingest 10 samples: ts = 10_000..=19_000
        for i in 0..10u64 {
            try_ingest_labeled_sample(
                port,
                series_key,
                10_000 + i * 1_000,
                (i as f64) * 10.0,
                0,
                &labels,
            )
            .unwrap();
        }

        // Flush samples strictly before 15_000 (ts 10_000..=14_000) to cold GZIP Parquet.
        let seg = flush_cold_samples_before(port, 15_000)
            .expect("expected cold samples to flush to parquet");
        assert!(seg.path.exists());
        assert!(seg.sample_count >= 5);
        assert!(seg.compressed_bytes > 0);
        assert!(crate::observability::bloom_may_contain(
            &seg.series_bloom,
            series_key
        ));

        // 1. Time-range pruning: querying strictly after seg.max_ts_ms opens ZERO Parquet files.
        let reads_before = TS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
        let hot_only = range_query(series_key, 15_000, 19_000, None, None, false).unwrap();
        assert_eq!(
            TS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed),
            reads_before,
            "hot-only range should not open cold Parquet files"
        );
        assert_eq!(hot_only.len(), 5);
        assert_eq!(hot_only[0].ts_ms, 15_000);

        // 2. Bloom pruning: querying an absent series key opens ZERO Parquet files.
        let reads_before = TS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
        let pruned_before = TS_COLD_PARQUET_BLOOM_PRUNED_TOTAL.load(Ordering::Relaxed);
        assert!(
            range_query(
                "definitely_absent_series_xyz_999",
                0,
                u64::MAX,
                None,
                None,
                false
            )
            .is_none()
        );
        assert_eq!(
            TS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed),
            reads_before,
            "absent series key should be pruned by 512-bit series_bloom"
        );
        assert!(
            TS_COLD_PARQUET_BLOOM_PRUNED_TOTAL.load(Ordering::Relaxed) > pruned_before,
            "expected TS_COLD_PARQUET_BLOOM_PRUNED_TOTAL to increment"
        );

        // 3. Re-ingest an updated value at cold timestamp 12_000 in hot RAM -> hot RAM must win!
        try_ingest_labeled_sample(port, series_key, 12_000, 999.5, 0, &labels).unwrap();

        // 4. Hybrid range query across [10_000, 19_000] merges cold Parquet + hot RAM in sorted order.
        let reads_before = TS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed);
        let merged = range_query(series_key, 10_000, 19_000, None, None, false).unwrap();
        assert!(
            TS_COLD_PARQUET_READS_TOTAL.load(Ordering::Relaxed) > reads_before,
            "expected cold Parquet read during hybrid range query"
        );
        assert_eq!(merged.len(), 10);
        for (i, smp) in merged.iter().enumerate() {
            assert_eq!(smp.ts_ms, 10_000 + (i as u64) * 1_000);
        }
        assert!((merged[0].value - 0.0).abs() < 1e-9);
        assert!(
            (merged[2].value - 999.5).abs() < 1e-9,
            "hot RAM sample must win on duplicate timestamp 12_000, got {}",
            merged[2].value
        );
        assert!((merged[9].value - 90.0).abs() < 1e-9);

        // 5. Verify `TS.RANGE` Redis command returns the exact same hybrid merged result!
        let mut out = Vec::new();
        run(
            "TS.RANGE",
            &[
                Bytes::from(series_key.as_bytes().to_vec()),
                Bytes::from_static(b"10000"),
                Bytes::from_static(b"19000"),
            ],
            &mut out,
        );
        let resp = String::from_utf8(out).unwrap();
        assert!(resp.starts_with("*10\r\n"), "TS.RANGE response: {}", resp);
        assert!(resp.contains(":10000\r\n"));
        assert!(resp.contains("999.5"));
        assert!(resp.contains(":19000\r\n"));
    }

    #[test]
    fn test_tsdb_automatic_chunk_cap_spill_to_cold_parquet() {
        let _guard = TEST_LIMIT_LOCK.write().unwrap();

        let tmp_dir = std::env::temp_dir().join(format!(
            "rudis_ts_auto_spill_unit_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).unwrap();

        struct SpillRestore {
            tmp_dir: PathBuf,
        }
        impl Drop for SpillRestore {
            fn drop(&mut self) {
                set_ts_max_chunks_per_series(0);
                let _ = std::fs::remove_dir_all(&self.tmp_dir);
            }
        }
        let _restore = SpillRestore {
            tmp_dir: tmp_dir.clone(),
        };

        set_ts_max_chunks_per_series(1);
        let eng = TsEngine::new();
        *eng.cold_parquet_dir.write() = Some(tmp_dir.clone());

        let key = "auto_spill_series";
        let labels = BTreeMap::new();
        // Ingest 2 * CHUNK_SAMPLES + 10 = 522 samples -> seals 2 chunks, exceeds cap of 1,
        // automatically spills the first 256-sample chunk to a cold GZIP Parquet segment!
        for i in 0..522u64 {
            eng.upsert_sample(0, key, 100_000 + i * 10, i as f64, 0, &labels)
                .unwrap();
        }

        let segs = eng.cold_ts_segments.read().clone();
        assert_eq!(
            segs.len(),
            1,
            "expected 1 auto-spilled cold Parquet segment"
        );
        assert_eq!(segs[0].sample_count, CHUNK_SAMPLES);
        assert!(segs[0].path.exists());

        // Hot RAM retains only 1 sealed chunk (256) + 10 active = 266 samples;
        // hybrid query transparently returns all 522 samples in sorted order!
        let idx = TsEngine::shard_idx(key);
        let hot = {
            let sh = eng.shards[idx].read();
            let s = sh.series.get(key).unwrap();
            assert_eq!(s.sealed_chunks.len(), 1);
            s.collect_range(0, u64::MAX)
        };
        assert_eq!(hot.len(), 266);
        let cold = eng.collect_cold_samples(key, 0, u64::MAX);
        assert_eq!(cold.len(), 256);
        let merged = merge_hot_and_cold_samples(hot, cold);
        assert_eq!(merged.len(), 522);
        assert_eq!(merged.first().unwrap().ts_ms, 100_000);
        assert_eq!(merged.last().unwrap().ts_ms, 100_000 + 521 * 10);
    }
}
