//! High-performance Raw RecordBatch v2 Pass-Through Partition Log for Rudis Kafka.
//!
//! Design:
//! 1. **Zero-deserialization Pass-Through**: Validates RecordBatch v2 header + SSE4.2
//!    hardware CRC32C once on `Produce`, patches `base_offset` at `[0..8]` in-place
//!    (outside the CRC-covered `[21..]` region per Kafka v2 spec!), and stores the
//!    raw RecordBatch v2 bytes directly.
//! 2. **Zero-copy `Fetch`**: Returns raw RecordBatch v2 bytes directly to the socket
//!    without decoding/re-encoding records or recomputing CRC32C.
//! 3. **Per-Shard WAL (`--kafka-wal-sync none|write|fsync`)**: Appends every batch
//!    sequentially to a per-shard WAL file before acknowledging `Produce`, matching
//!    Apache Iggy's WAL-first durability model when enabled.
//! 4. **Immutable NVMe Segment Offload + 16 MiB/shard Raw `Bytes` Page Cache**:
//!    Seals hot batches to `ShardTierManager` (`O_DIRECT` NVMe + optional async S3)
//!    when `hot_bytes >= chunk_threshold`, and caches cold segments as zero-copy
//!    `Bytes` slices (up to 16 MiB per shard) for high-fanout consumers.
//! 5. **On-Demand Redis Stream Interop**: `XLEN` and `XRANGE` decode raw batches
//!    on demand with zero cost on the Kafka hot path.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{IoSlice, Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use bytes::{Bytes, BytesMut};
use parking_lot::RwLock;

use crate::kafka::protocol::{
    ERR_CORRUPT_MESSAGE, ERR_INVALID_PRODUCER_EPOCH, ERR_INVALID_REQUEST,
    ERR_OUT_OF_ORDER_SEQUENCE_NUMBER, KafkaRecord, crc32c, decode_record_batches,
    decode_record_batches_zero_copy, encode_record_batch,
};
use crate::table::{StreamId, TIER_TYPE_STREAM_CHUNK, TieredPointer};
use crate::tiering::ShardTierManager;

/// Per-shard raw segment byte cache budget (16 MiB).
const RAW_CACHE_BUDGET_BYTES: usize = 16 * 1024 * 1024;
/// Default rolling WAL segment size (64 MiB) before sealing & rotating to a new segment.
pub const DEFAULT_WAL_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

// Production Prometheus telemetry counters for the Kafka gateway.
pub static KAFKA_PRODUCE_BATCHES_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static KAFKA_FETCH_REQUESTS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static KAFKA_IDEMPOTENT_DEDUPS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static KAFKA_REPLICATION_TIMEOUTS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static KAFKA_COMPACTIONS_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Transaction batch visibility status for Kafka EOS (`READ_COMMITTED`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnBatchStatus {
    Pending,
    Committed,
    Aborted,
}

/// Ledger entry tracking one transactional RecordBatch v2 produced to a partition.
#[derive(Debug, Clone, Copy)]
pub struct TxnBatchEntry {
    pub base_offset: u64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub status: TxnBatchStatus,
}

static HAS_TXN_BATCHES: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static TXN_LEDGER: std::sync::OnceLock<RwLock<HashMap<(u16, Bytes), Vec<TxnBatchEntry>>>> =
    std::sync::OnceLock::new();

/// Maximum number of `Aborted` transaction batch entries retained per partition
/// in `TXN_LEDGER` to bound memory growth.
const MAX_ABORTED_TXN_ENTRIES_PER_PARTITION: usize = 4096;

/// Records a newly produced transactional batch (`attributes & 0x0010 != 0`) as `Pending`.
pub fn record_txn_batch(
    base_port: u16,
    stream_key: &Bytes,
    base_offset: u64,
    producer_id: i64,
    producer_epoch: i16,
) {
    let map = TXN_LEDGER.get_or_init(|| RwLock::new(HashMap::new()));
    let mut g = map.write();
    g.entry((base_port, stream_key.clone()))
        .or_default()
        .push(TxnBatchEntry {
            base_offset,
            producer_id,
            producer_epoch,
            status: TxnBatchStatus::Pending,
        });
    HAS_TXN_BATCHES.store(true, Ordering::Release);
}

/// Transitions all `Pending` transactional batches for `(base_port, producer_id, producer_epoch)`
/// to finalized state:
/// - `committed == true`: prunes finalized `Committed` entries from `TXN_LEDGER` so committed
///   history does not grow unboundedly.
/// - `committed == false`: marks them `Aborted` and bounds retained `Aborted` entries per partition.
///
/// Returns the stream keys whose pending batches were finalized so callers can wake waiters.
pub fn finalize_txn_batches(
    base_port: u16,
    producer_id: i64,
    producer_epoch: i16,
    committed: bool,
) -> Vec<Bytes> {
    if !HAS_TXN_BATCHES.load(Ordering::Acquire) {
        return Vec::new();
    }
    let Some(map_lock) = TXN_LEDGER.get() else {
        return Vec::new();
    };
    let mut map = map_lock.write();
    let mut affected_keys = Vec::new();
    let mut empty_keys = Vec::new();
    for ((port, key), entries) in map.iter_mut() {
        if *port != base_port {
            continue;
        }
        let mut touched = false;
        if committed {
            let before = entries.len();
            entries.retain(|entry| {
                !(entry.producer_id == producer_id
                    && entry.producer_epoch == producer_epoch
                    && entry.status == TxnBatchStatus::Pending)
            });
            if entries.len() != before {
                touched = true;
            }
        } else {
            for entry in entries.iter_mut() {
                if entry.producer_id == producer_id
                    && entry.producer_epoch == producer_epoch
                    && entry.status == TxnBatchStatus::Pending
                {
                    entry.status = TxnBatchStatus::Aborted;
                    touched = true;
                }
            }
            let aborted_count = entries
                .iter()
                .filter(|e| e.status == TxnBatchStatus::Aborted)
                .count();
            if aborted_count > MAX_ABORTED_TXN_ENTRIES_PER_PARTITION {
                let mut to_drop = aborted_count - MAX_ABORTED_TXN_ENTRIES_PER_PARTITION;
                entries.retain(|e| {
                    if to_drop > 0 && e.status == TxnBatchStatus::Aborted {
                        to_drop -= 1;
                        false
                    } else {
                        true
                    }
                });
            }
        }
        if touched {
            affected_keys.push(key.clone());
        }
        if entries.is_empty() {
            empty_keys.push((*port, key.clone()));
        }
    }
    for k in empty_keys {
        map.remove(&k);
    }
    if map.is_empty() {
        HAS_TXN_BATCHES.store(false, Ordering::Release);
    }
    affected_keys
}

/// Transitions `Pending` transactional batches for `(base_port, key, producer_id, producer_epoch)`
/// to finalized state (used when replaying `KTXN` WAL markers for a specific partition).
fn finalize_txn_batches_for_key(
    base_port: u16,
    stream_key: &Bytes,
    producer_id: i64,
    producer_epoch: i16,
    committed: bool,
) -> bool {
    if !HAS_TXN_BATCHES.load(Ordering::Acquire) {
        return false;
    }
    let Some(map_lock) = TXN_LEDGER.get() else {
        return false;
    };
    let mut map = map_lock.write();
    let k = (base_port, stream_key.clone());
    let mut touched = false;
    let mut should_remove = false;
    if let Some(entries) = map.get_mut(&k) {
        if committed {
            let before = entries.len();
            entries.retain(|entry| {
                !(entry.producer_id == producer_id
                    && entry.producer_epoch == producer_epoch
                    && entry.status == TxnBatchStatus::Pending)
            });
            if entries.len() != before {
                touched = true;
            }
        } else {
            for entry in entries.iter_mut() {
                if entry.producer_id == producer_id
                    && entry.producer_epoch == producer_epoch
                    && entry.status == TxnBatchStatus::Pending
                {
                    entry.status = TxnBatchStatus::Aborted;
                    touched = true;
                }
            }
            let aborted_count = entries
                .iter()
                .filter(|e| e.status == TxnBatchStatus::Aborted)
                .count();
            if aborted_count > MAX_ABORTED_TXN_ENTRIES_PER_PARTITION {
                let mut to_drop = aborted_count - MAX_ABORTED_TXN_ENTRIES_PER_PARTITION;
                entries.retain(|e| {
                    if to_drop > 0 && e.status == TxnBatchStatus::Aborted {
                        to_drop -= 1;
                        false
                    } else {
                        true
                    }
                });
            }
        }
        if entries.is_empty() {
            should_remove = true;
        }
    }
    if should_remove {
        map.remove(&k);
    }
    if map.is_empty() {
        HAS_TXN_BATCHES.store(false, Ordering::Release);
    }
    touched
}

/// Returns the partition's Last Stable Offset (LSO): the minimum `base_offset`
/// of any `Pending` transactional batch on `(base_port, key)`, or `hwm` if none.
pub fn partition_lso(base_port: u16, key: &str, hwm: u64) -> u64 {
    if !HAS_TXN_BATCHES.load(Ordering::Acquire) {
        return hwm;
    }
    let Some(map_lock) = TXN_LEDGER.get() else {
        return hwm;
    };
    let map = map_lock.read();
    let Some(entries) = map.get(&(base_port, Bytes::copy_from_slice(key.as_bytes()))) else {
        return hwm;
    };
    entries
        .iter()
        .filter(|e| e.status == TxnBatchStatus::Pending)
        .map(|e| e.base_offset)
        .min()
        .map_or(hwm, |m| m.min(hwm))
}

/// Returns `(producer_id, first_offset)` for all `Aborted` transactional batches
/// on `(base_port, key)` in `[fetch_offset, lso)`, sorted by `first_offset`.
pub fn aborted_txn_ranges(
    base_port: u16,
    key: &str,
    fetch_offset: u64,
    lso: u64,
) -> Vec<(i64, i64)> {
    if fetch_offset >= lso || !HAS_TXN_BATCHES.load(Ordering::Acquire) {
        return Vec::new();
    }
    let Some(map_lock) = TXN_LEDGER.get() else {
        return Vec::new();
    };
    let map = map_lock.read();
    let Some(entries) = map.get(&(base_port, Bytes::copy_from_slice(key.as_bytes()))) else {
        return Vec::new();
    };
    let mut out: Vec<(i64, i64)> = entries
        .iter()
        .filter(|e| {
            e.status == TxnBatchStatus::Aborted
                && e.base_offset >= fetch_offset
                && e.base_offset < lso
        })
        .map(|e| (e.producer_id, e.base_offset as i64))
        .collect();
    out.sort_by_key(|&(_, first_offset)| first_offset);
    out
}

fn is_txn_batch_aborted(base_port: u16, stream_key: &Bytes, base_offset: u64) -> bool {
    if !HAS_TXN_BATCHES.load(Ordering::Acquire) {
        return false;
    }
    let Some(map_lock) = TXN_LEDGER.get() else {
        return false;
    };
    let map = map_lock.read();
    map.get(&(base_port, stream_key.clone()))
        .is_some_and(|list| {
            list.iter()
                .any(|e| e.base_offset == base_offset && e.status == TxnBatchStatus::Aborted)
        })
}

fn prune_aborted_txn_entries_below(base_port: u16, stream_key: &Bytes, lso: u64) {
    if !HAS_TXN_BATCHES.load(Ordering::Acquire) {
        return;
    }
    let Some(map_lock) = TXN_LEDGER.get() else {
        return;
    };
    let mut map = map_lock.write();
    let k = (base_port, stream_key.clone());
    let mut should_remove = false;
    if let Some(entries) = map.get_mut(&k) {
        entries.retain(|e| !(e.status == TxnBatchStatus::Aborted && e.base_offset < lso));
        if entries.is_empty() {
            should_remove = true;
        }
    }
    if should_remove {
        map.remove(&k);
    }
    if map.is_empty() {
        HAS_TXN_BATCHES.store(false, Ordering::Release);
    }
}

/// Filters concatenated RecordBatch v2 frames for `isolation_level == 1` (`READ_COMMITTED`):
/// enforces the real Kafka LSO barrier (stopping before any batch with `base_offset >= lso`),
/// and drops any `Aborted` (or `Pending`) transactional batch (`attributes & 0x0010 != 0`)
/// while preserving all `Committed` transactional batches and non-transactional batches `< lso`.
pub fn filter_read_committed_batches_with_lso(
    base_port: u16,
    stream_key: &Bytes,
    raw_batches: Vec<u8>,
    lso: u64,
) -> Vec<u8> {
    if raw_batches.is_empty() || !HAS_TXN_BATCHES.load(Ordering::Acquire) {
        return raw_batches;
    }
    let Some(map_lock) = TXN_LEDGER.get() else {
        return raw_batches;
    };
    let map = map_lock.read();
    let entries = map.get(&(base_port, stream_key.clone()));

    let mut out = Vec::with_capacity(raw_batches.len());
    let mut pos = 0usize;
    while pos + 61 <= raw_batches.len() {
        let blen_i32 = i32::from_be_bytes(raw_batches[pos + 8..pos + 12].try_into().unwrap());
        if blen_i32 < 49 {
            break;
        }
        let blen = blen_i32 as usize;
        let Some(frame_end) = pos.checked_add(12).and_then(|v| v.checked_add(blen)) else {
            break;
        };
        if frame_end > raw_batches.len() {
            break;
        }
        let base_off = i64::from_be_bytes(raw_batches[pos..pos + 8].try_into().unwrap()) as u64;
        if base_off >= lso {
            break;
        }
        let attrs = i16::from_be_bytes(raw_batches[pos + 21..pos + 23].try_into().unwrap());
        let include = if (attrs & 0x0010) == 0 {
            true
        } else {
            !entries.is_some_and(|list| {
                list.iter().any(|e| {
                    e.base_offset == base_off
                        && matches!(e.status, TxnBatchStatus::Pending | TxnBatchStatus::Aborted)
                })
            })
        };
        if include {
            out.extend_from_slice(&raw_batches[pos..frame_end]);
        }
        pos = frame_end;
    }
    out
}

/// Filters concatenated RecordBatch v2 frames for `isolation_level == 1` (`READ_COMMITTED`),
/// automatically computing the partition's LSO from `TXN_LEDGER`.
pub fn filter_read_committed_batches(
    base_port: u16,
    stream_key: &Bytes,
    raw_batches: Vec<u8>,
) -> Vec<u8> {
    let key_str = std::str::from_utf8(stream_key).unwrap_or("");
    let lso = partition_lso(base_port, key_str, u64::MAX);
    filter_read_committed_batches_with_lso(base_port, stream_key, raw_batches, lso)
}

fn clear_txn_ledger_for_key(base_port: u16, key: &[u8]) {
    if let Some(map) = TXN_LEDGER.get() {
        let mut g = map.write();
        g.remove(&(base_port, Bytes::copy_from_slice(key)));
        if g.is_empty() {
            HAS_TXN_BATCHES.store(false, Ordering::Release);
        }
    }
}

/// Default dirty-batch threshold before automatic log compaction runs on a compacted partition.
pub const DEFAULT_COMPACTION_BATCH_THRESHOLD: usize = 64;
/// Default tombstone grace period (`delete.retention.ms` = 24 hours) before compacted tombstones
/// are purged, giving lagging compacted consumers time to observe deletions.
pub const DEFAULT_COMPACTION_DELETE_RETENTION_MS: u64 = 86_400_000;

static COMPACTED_TOPICS: std::sync::OnceLock<RwLock<HashMap<(u16, String), bool>>> =
    std::sync::OnceLock::new();
static ENV_COMPACT_TOPICS: std::sync::OnceLock<HashSet<String>> = std::sync::OnceLock::new();
static COMPACTION_BATCH_THRESHOLD: std::sync::OnceLock<RwLock<HashMap<u16, usize>>> =
    std::sync::OnceLock::new();
static COMPACTION_DELETE_RETENTION_MS: std::sync::OnceLock<AtomicU64> = std::sync::OnceLock::new();
static LAST_COMPACTION_STATS: std::sync::OnceLock<RwLock<HashMap<(u16, String), (usize, usize)>>> =
    std::sync::OnceLock::new();

fn compaction_delete_retention_ms_cell() -> &'static AtomicU64 {
    COMPACTION_DELETE_RETENTION_MS.get_or_init(|| {
        let initial = std::env::var("RUDIS_KAFKA_DELETE_RETENTION_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_COMPACTION_DELETE_RETENTION_MS);
        AtomicU64::new(initial)
    })
}

/// Returns the configured tombstone grace period (`delete.retention.ms`, default 24h,
/// overridable via `RUDIS_KAFKA_DELETE_RETENTION_MS`).
pub fn get_compaction_delete_retention_ms() -> u64 {
    compaction_delete_retention_ms_cell().load(Ordering::Acquire)
}

/// Updates the compaction tombstone grace period (`delete.retention.ms`) dynamically.
/// Setting `0` purges tombstones immediately on the next compaction pass.
pub fn set_compaction_delete_retention_ms(ms: u64) {
    compaction_delete_retention_ms_cell().store(ms, Ordering::Release);
}

fn env_compact_topics() -> &'static HashSet<String> {
    ENV_COMPACT_TOPICS.get_or_init(|| {
        std::env::var("RUDIS_KAFKA_COMPACT_TOPICS")
            .unwrap_or_default()
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    })
}

/// Sets per-`(base_port, topic)` log compaction policy (`cleanup.policy=compact`).
pub fn set_topic_compacted(base_port: u16, topic: &str, compacted: bool) {
    let map = COMPACTED_TOPICS.get_or_init(|| RwLock::new(HashMap::new()));
    map.write()
        .insert((base_port, topic.to_string()), compacted);
}

/// Clears any explicit compaction policy entry for `(base_port, topic)` (e.g., on `DeleteTopics`).
pub fn clear_topic_compacted(base_port: u16, topic: &str) {
    if let Some(map) = COMPACTED_TOPICS.get() {
        map.write().remove(&(base_port, topic.to_string()));
    }
}

/// Returns `true` if `topic` on `base_port` has log compaction enabled via topic config,
/// `set_topic_compacted`, or the `RUDIS_KAFKA_COMPACT_TOPICS` operational env override.
pub fn is_topic_compacted(base_port: u16, topic: &str) -> bool {
    if let Some(map) = COMPACTED_TOPICS.get()
        && let Some(&flag) = map.read().get(&(base_port, topic.to_string()))
    {
        return flag;
    }
    env_compact_topics().contains(topic)
}

/// Configures how many batches are appended to a compacted partition before automatic
/// `compact_partition_on_shard` triggers (0 disables automatic threshold compaction).
pub fn set_compaction_batch_threshold(base_port: u16, batches: usize) {
    let map = COMPACTION_BATCH_THRESHOLD.get_or_init(|| RwLock::new(HashMap::new()));
    map.write().insert(base_port, batches);
}

pub fn get_compaction_batch_threshold(base_port: u16) -> usize {
    COMPACTION_BATCH_THRESHOLD
        .get()
        .and_then(|m| m.read().get(&base_port).copied())
        .unwrap_or(DEFAULT_COMPACTION_BATCH_THRESHOLD)
}

fn record_last_compaction_stats(
    base_port: u16,
    stream_key: &str,
    records_before: usize,
    records_after: usize,
) {
    let map = LAST_COMPACTION_STATS.get_or_init(|| RwLock::new(HashMap::new()));
    map.write().insert(
        (base_port, stream_key.to_string()),
        (records_before, records_after),
    );
}

/// Returns the `(records_before, records_after)` from the most recent compaction of `stream_key`.
pub fn last_compaction_stats(base_port: u16, stream_key: &str) -> Option<(usize, usize)> {
    LAST_COMPACTION_STATS
        .get()
        .and_then(|m| m.read().get(&(base_port, stream_key.to_string())).copied())
}

fn topic_from_stream_key(stream_key: &str) -> Option<&str> {
    let rest = stream_key.strip_prefix("__kafka:")?;
    let (topic, _part) = rest.rsplit_once(':')?;
    Some(topic)
}

static WAL_SEGMENT_BYTES: std::sync::OnceLock<RwLock<HashMap<u16, u64>>> =
    std::sync::OnceLock::new();

static LOCAL_WAL_RETENTION_SEGS: std::sync::OnceLock<RwLock<HashMap<u16, usize>>> =
    std::sync::OnceLock::new();

/// Configures how many rolled immutable WAL segments stay on local NVMe once archived to S3
/// (0 = unlimited local retention, the default). Excess archived segments are unlinked from
/// local NVMe while keeping `sealed_s3_keys` for transparent S3 cold reads (KIP-405 style).
pub fn set_local_wal_retention_segments(base_port: u16, max_local_segs: usize) {
    let map = LOCAL_WAL_RETENTION_SEGS.get_or_init(|| RwLock::new(HashMap::new()));
    let mut g = map.write();
    if max_local_segs == 0 {
        g.remove(&base_port);
    } else {
        g.insert(base_port, max_local_segs);
    }
}

fn get_local_wal_retention_segments(base_port: u16) -> usize {
    LOCAL_WAL_RETENTION_SEGS
        .get()
        .and_then(|m| m.read().get(&base_port).copied())
        .unwrap_or(0)
}

thread_local! {
    /// Per-shard 4-entry LRU cache of cold WAL segments downloaded from S3 on demand,
    /// avoiding repeated S3 GETs across sequential batches inside the same archived segment.
    static S3_WAL_SEG_CACHE: RefCell<VecDeque<(String, Vec<u8>)>> = const { RefCell::new(VecDeque::new()) };
}

fn load_s3_wal_segment_cached(port: u16, s3_key: &str) -> Option<Vec<u8>> {
    if let Some(hit) = S3_WAL_SEG_CACHE.with(|c| {
        let mut cache = c.borrow_mut();
        if let Some(pos) = cache.iter().position(|(k, _)| k == s3_key) {
            let entry = cache.remove(pos).unwrap();
            let bytes = entry.1.clone();
            cache.push_back(entry);
            Some(bytes)
        } else {
            None
        }
    }) {
        return Some(hit);
    }
    let bytes = crate::s3::get_chunk_from_s3(port, s3_key).ok().flatten()?;
    S3_WAL_SEG_CACHE.with(|c| {
        let mut cache = c.borrow_mut();
        if cache.len() >= 4 {
            cache.pop_front();
        }
        cache.push_back((s3_key.to_string(), bytes.clone()));
    });
    Some(bytes)
}

pub fn set_wal_segment_bytes(base_port: u16, bytes: u64) {
    let map = WAL_SEGMENT_BYTES.get_or_init(|| RwLock::new(HashMap::new()));
    map.write().insert(base_port, bytes.max(4096));
}

pub fn get_wal_segment_bytes(base_port: u16) -> u64 {
    WAL_SEGMENT_BYTES
        .get()
        .and_then(|m| m.read().get(&base_port).copied())
        .unwrap_or(DEFAULT_WAL_SEGMENT_BYTES)
}

/// WAL durability mode for Kafka `Produce` (`--kafka-wal-sync`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KafkaWalSync {
    /// Hot tail in RAM + async NVMe chunk offload (default, fastest).
    #[default]
    None,
    /// Sequential `write()` to per-shard WAL file on every `Produce` (OS page-cache durable).
    Write,
    /// Sequential `write()` + `fdatasync()` on every `Produce` (crash-safe / power-loss durable).
    Fsync,
}

impl KafkaWalSync {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "none" | "off" | "no" => Ok(Self::None),
            "write" | "os" | "everysec" => Ok(Self::Write),
            "fsync" | "always" | "sync" => Ok(Self::Fsync),
            other => Err(format!(
                "invalid kafka-wal-sync '{}' (expected none|write|fsync)",
                other
            )),
        }
    }
}

static WAL_SYNC_MODES: std::sync::OnceLock<RwLock<HashMap<u16, KafkaWalSync>>> =
    std::sync::OnceLock::new();
static WAL_SYNC_GEN: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static TLS_WAL_SYNC: Cell<(u64, u16, KafkaWalSync)> = const { Cell::new((0, 0, KafkaWalSync::None)) };
}

pub fn set_kafka_wal_sync(base_port: u16, mode: KafkaWalSync) {
    let map = WAL_SYNC_MODES.get_or_init(|| RwLock::new(HashMap::new()));
    map.write().insert(base_port, mode);
    WAL_SYNC_GEN.fetch_add(1, Ordering::Release);
}

#[inline]
pub fn get_kafka_wal_sync(base_port: u16) -> KafkaWalSync {
    let epoch = WAL_SYNC_GEN.load(Ordering::Acquire);
    let cached = TLS_WAL_SYNC.get();
    if cached.0 == epoch && cached.1 == base_port {
        return cached.2;
    }
    let mode = WAL_SYNC_MODES
        .get()
        .and_then(|m| m.read().get(&base_port).copied())
        .unwrap_or(KafkaWalSync::None);
    TLS_WAL_SYNC.set((epoch, base_port, mode));
    mode
}

// ---------------------------------------------------------------------------
// Per-shard Rolling WAL writer (thread-local, zero locks, S3 cold-manifest!)
// ---------------------------------------------------------------------------

fn wal_segment_path(dir: &Path, port: u16, shard_id: usize, seg_id: u64) -> PathBuf {
    dir.join(format!(
        "rudis_kafka_wal_{}_s{}_seg{:08}.log",
        port, shard_id, seg_id
    ))
}

fn parse_wal_segment_id(file_name: &str, port: u16, shard_id: usize) -> Option<u64> {
    let prefix = format!("rudis_kafka_wal_{}_s{}_seg", port, shard_id);
    let rest = file_name.strip_prefix(&prefix)?;
    let num = rest.strip_suffix(".log")?;
    num.parse::<u64>().ok()
}

struct ShardWal {
    dir: PathBuf,
    port: u16,
    shard_id: usize,
    active_seg_id: u64,
    file: File,
    write_pos: u64,
    /// Open read-only handles for rolled immutable segments (`seg_id < active_seg_id`).
    sealed_files: HashMap<u64, File>,
    /// Optional S3 object keys for immutable rolled segments archived to object storage.
    sealed_s3_keys: HashMap<u64, String>,
}

impl ShardWal {
    fn open(dir: &Path, port: u16, shard_id: usize) -> std::io::Result<Self> {
        let _ = std::fs::create_dir_all(dir);
        let path = wal_segment_path(dir, port, shard_id, 0);
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(path)?;
        let write_pos = file.metadata()?.len();
        Ok(Self {
            dir: dir.to_path_buf(),
            port,
            shard_id,
            active_seg_id: 0,
            file,
            write_pos,
            sealed_files: HashMap::new(),
            sealed_s3_keys: HashMap::new(),
        })
    }

    fn write_all_vectored(file: &mut File, slices: &mut [IoSlice<'_>]) -> std::io::Result<usize> {
        let total: usize = slices.iter().map(|s| s.len()).sum();
        let mut total_left = total;
        let mut idx = 0usize;
        while total_left > 0 {
            let n = file.write_vectored(&slices[idx..])?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "short writev to kafka wal",
                ));
            }
            total_left -= n;
            let mut rem = n;
            while idx < slices.len() && rem > 0 {
                let len = slices[idx].len();
                if rem >= len {
                    rem -= len;
                    idx += 1;
                } else {
                    slices[idx].advance(rem);
                    rem = 0;
                }
            }
        }
        Ok(total)
    }

    /// Seals the active WAL segment, archives it asynchronously to S3 if configured,
    /// and opens the next sequential segment file.
    fn roll_segment(&mut self) -> std::io::Result<()> {
        let old_id = self.active_seg_id;
        let new_id = old_id + 1;
        let new_path = wal_segment_path(&self.dir, self.port, self.shard_id, new_id);
        let new_file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(new_path)?;
        let old_file = std::mem::replace(&mut self.file, new_file);
        self.sealed_files.insert(old_id, old_file);
        self.active_seg_id = new_id;
        self.write_pos = 0;

        // If S3 archival is enabled, upload the immutable rolled WAL segment asynchronously
        // and persist a lightweight cold-segment manifest for instant node handoff.
        if crate::s3::get_s3_config(self.port).is_some() {
            let old_path = wal_segment_path(&self.dir, self.port, self.shard_id, old_id);
            if let Ok(seg_bytes) = std::fs::read(&old_path) {
                let prefix = format!("kafka_wal_s{}", self.shard_id);
                if let Some(s3_key) =
                    crate::s3::enqueue_chunk_upload(self.port, &prefix, old_id, seg_bytes)
                {
                    self.sealed_s3_keys.insert(old_id, s3_key);
                    self.persist_s3_manifest();
                }
            }
        }
        Ok(())
    }

    fn persist_s3_manifest(&self) {
        if self.sealed_s3_keys.is_empty() {
            return;
        }
        let manifest_path = self.dir.join(format!(
            "rudis_kafka_manifest_{}_s{}.json",
            self.port, self.shard_id
        ));
        let mut entries: Vec<(u64, &String)> =
            self.sealed_s3_keys.iter().map(|(&k, v)| (k, v)).collect();
        entries.sort_by_key(|(k, _)| *k);
        let mut body = String::from("{\"segments\":[");
        for (i, (seg_id, s3_key)) in entries.iter().enumerate() {
            if i > 0 {
                body.push(',');
            }
            body.push_str(&format!(
                "{{\"seg_id\":{},\"s3_key\":\"{}\"}}",
                seg_id, s3_key
            ));
        }
        body.push_str("]}\n");
        let _ = std::fs::write(manifest_path, body);
    }

    /// Appends one `KWAL` frame using a single `writev()` syscall (rolling to a new
    /// segment when `write_pos >= max_seg_bytes`) and returns `(seg_id, batch_file_offset)`.
    fn append(
        &mut self,
        key: &[u8],
        base_offset: u64,
        raw_batch: &[u8],
        fsync: bool,
    ) -> std::io::Result<(u64, u64)> {
        let max_seg = get_wal_segment_bytes(self.port);
        if max_seg > 0 && self.write_pos >= max_seg && self.write_pos > 0 {
            self.roll_segment()?;
            let max_local = get_local_wal_retention_segments(self.port);
            if max_local > 0 {
                self.reclaim_local_archived_segments(max_local);
            }
        }
        let mut hdr = [0u8; 20];
        hdr[0..4].copy_from_slice(b"KWAL");
        hdr[4..8].copy_from_slice(&(key.len() as u32).to_le_bytes());
        hdr[8..12].copy_from_slice(&(raw_batch.len() as u32).to_le_bytes());
        hdr[12..20].copy_from_slice(&base_offset.to_le_bytes());
        let batch_file_offset = self.write_pos + 20 + key.len() as u64;
        let mut slices = [
            IoSlice::new(&hdr),
            IoSlice::new(key),
            IoSlice::new(raw_batch),
        ];
        let frame_len = Self::write_all_vectored(&mut self.file, &mut slices)?;
        self.write_pos += frame_len as u64;
        if fsync {
            self.file.sync_data()?;
        }
        Ok((self.active_seg_id, batch_file_offset))
    }

    /// Appends a `KDEL` tombstone frame so deleted topics/partitions never resurrect on restart.
    fn append_tombstone(&mut self, key: &[u8], fsync: bool) -> std::io::Result<()> {
        let mut hdr = [0u8; 8];
        hdr[0..4].copy_from_slice(b"KDEL");
        hdr[4..8].copy_from_slice(&(key.len() as u32).to_le_bytes());
        let mut slices = [IoSlice::new(&hdr), IoSlice::new(key)];
        let frame_len = Self::write_all_vectored(&mut self.file, &mut slices)?;
        self.write_pos += frame_len as u64;
        if fsync {
            self.file.sync_data()?;
        }
        Ok(())
    }

    /// Appends a single atomic `KCMP` compaction frame carrying
    /// `(key, next_offset: u64, batch_count: u32, [batch_len: u32, batch_bytes]...)` + CRC32C footer.
    /// Returns `(active_seg_id, batch_file_offsets)` so callers can index each compacted batch directly.
    fn append_compaction(
        &mut self,
        key: &[u8],
        next_offset: u64,
        batches: &[(u64, u32, i64, Bytes)],
        fsync: bool,
    ) -> std::io::Result<(u64, Vec<u64>)> {
        let total_batch_bytes: usize = batches.iter().map(|(_, _, _, b)| 4 + b.len()).sum();
        let total_len = 20 + key.len() + total_batch_bytes + 4;
        let mut buf = Vec::with_capacity(total_len);
        buf.extend_from_slice(b"KCMP");
        buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
        buf.extend_from_slice(&next_offset.to_le_bytes());
        buf.extend_from_slice(&(batches.len() as u32).to_le_bytes());
        buf.extend_from_slice(key);

        let frame_start = self.write_pos;
        let mut batch_file_offsets = Vec::with_capacity(batches.len());
        for (_, _, _, raw) in batches {
            buf.extend_from_slice(&(raw.len() as u32).to_le_bytes());
            let batch_file_offset = frame_start + buf.len() as u64;
            batch_file_offsets.push(batch_file_offset);
            buf.extend_from_slice(raw);
        }
        let crc = crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());

        self.file.write_all(&buf)?;
        self.write_pos += buf.len() as u64;
        if fsync {
            self.file.sync_data()?;
        }
        Ok((self.active_seg_id, batch_file_offsets))
    }

    /// Appends a `KTXN` transactional commit/abort marker frame carrying
    /// `(key, producer_id: i64, producer_epoch: i16, committed: u8)` + CRC32C footer.
    fn append_txn_marker(
        &mut self,
        key: &[u8],
        producer_id: i64,
        producer_epoch: i16,
        committed: bool,
        fsync: bool,
    ) -> std::io::Result<()> {
        let mut buf = Vec::with_capacity(23 + key.len());
        buf.extend_from_slice(b"KTXN");
        buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
        buf.extend_from_slice(&producer_id.to_le_bytes());
        buf.extend_from_slice(&producer_epoch.to_le_bytes());
        buf.push(if committed { 1 } else { 0 });
        buf.extend_from_slice(key);
        let crc = crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());

        self.file.write_all(&buf)?;
        self.write_pos += buf.len() as u64;
        if fsync {
            self.file.sync_data()?;
        }
        Ok(())
    }

    /// Unlinks any rolled immutable segment (`seg_id < active_seg_id`) with zero live
    /// references across all partitions on this shard, reclaiming disk & S3 space cleanly.
    fn gc_unreferenced_segments(&mut self, live_seg_ids: &HashSet<u64>) -> usize {
        let dead: Vec<u64> = self
            .sealed_files
            .keys()
            .copied()
            .filter(|id| *id < self.active_seg_id && !live_seg_ids.contains(id))
            .collect();
        let mut removed = 0usize;
        for seg_id in dead {
            self.sealed_files.remove(&seg_id);
            let path = wal_segment_path(&self.dir, self.port, self.shard_id, seg_id);
            if std::fs::remove_file(&path).is_ok() {
                removed += 1;
            }
            if let Some(s3k) = self.sealed_s3_keys.remove(&seg_id) {
                crate::s3::enqueue_chunk_delete(self.port, s3k);
            }
        }
        if removed > 0 {
            self.persist_s3_manifest();
        }
        removed
    }

    /// Unlinks local `.log` files for rolled segments that have already been archived to S3
    /// when local rolled segment count exceeds `max_local_segs`, while preserving
    /// `sealed_s3_keys` so `pread_into()` serves historical fetches transparently from S3.
    fn reclaim_local_archived_segments(&mut self, max_local_segs: usize) -> usize {
        if max_local_segs == 0 {
            return 0;
        }
        let mut archived_local: Vec<u64> = self
            .sealed_files
            .keys()
            .copied()
            .filter(|id| *id < self.active_seg_id && self.sealed_s3_keys.contains_key(id))
            .collect();
        archived_local.sort_unstable();
        let excess = archived_local.len().saturating_sub(max_local_segs);
        let mut reclaimed = 0usize;
        for seg_id in archived_local.into_iter().take(excess) {
            self.sealed_files.remove(&seg_id);
            let path = wal_segment_path(&self.dir, self.port, self.shard_id, seg_id);
            if std::fs::remove_file(&path).is_ok() {
                reclaimed += 1;
            }
        }
        reclaimed
    }

    #[cfg(unix)]
    fn pread_into(&self, seg_id: u64, offset: u64, dst: &mut [u8]) -> std::io::Result<()> {
        if seg_id == self.active_seg_id {
            self.file.read_exact_at(dst, offset)
        } else if let Some(f) = self.sealed_files.get(&seg_id) {
            f.read_exact_at(dst, offset)
        } else if let Some(s3_key) = self.sealed_s3_keys.get(&seg_id) {
            // Transparent S3 cold-segment fallback (cached per-shard) when local segment was reclaimed!
            let seg_bytes = load_s3_wal_segment_cached(self.port, s3_key).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::NotFound, "s3 segment missing")
            })?;
            let start = offset as usize;
            let end = start + dst.len();
            if end > seg_bytes.len() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "s3 segment truncated",
                ));
            }
            dst.copy_from_slice(&seg_bytes[start..end]);
            Ok(())
        } else {
            Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "wal segment not open",
            ))
        }
    }

    #[cfg(not(unix))]
    fn pread_into(&mut self, seg_id: u64, offset: u64, dst: &mut [u8]) -> std::io::Result<()> {
        let target = if seg_id == self.active_seg_id {
            &mut self.file
        } else if let Some(f) = self.sealed_files.get_mut(&seg_id) {
            f
        } else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "wal segment not open",
            ));
        };
        target.seek(SeekFrom::Start(offset))?;
        target.read_exact(dst)
    }
}

/// Immutable snapshot of a partition's already-rolled WAL batches (`seg_id < active_seg_id`)
/// published for lock-free cross-shard direct `pread` (1-writer N-reader read-hotspot fanout!).
#[derive(Debug, Clone)]
pub struct ColdWalSnapshot {
    pub owner_shard: usize,
    pub active_seg_id: u64,
    pub high_watermark: i64,
    pub log_start_offset: i64,
    pub batches: Arc<Vec<WalBatchRef>>,
}

static COLD_WAL_SNAPSHOTS: std::sync::OnceLock<RwLock<HashMap<(u16, Bytes), ColdWalSnapshot>>> =
    std::sync::OnceLock::new();

fn cold_wal_snapshots() -> &'static RwLock<HashMap<(u16, Bytes), ColdWalSnapshot>> {
    COLD_WAL_SNAPSHOTS.get_or_init(|| RwLock::new(HashMap::new()))
}

fn publish_cold_wal_snapshot(
    base_port: u16,
    shard_id: usize,
    key: &Bytes,
    active_seg_id: u64,
    log: &KafkaPartitionLog,
) {
    let immutable: Vec<WalBatchRef> = log
        .wal_batches
        .iter()
        .copied()
        .filter(|b| b.seg_id < active_seg_id)
        .collect();
    let mut map = cold_wal_snapshots().write();
    if immutable.is_empty() {
        map.remove(&(base_port, key.clone()));
    } else {
        map.insert(
            (base_port, key.clone()),
            ColdWalSnapshot {
                owner_shard: shard_id,
                active_seg_id,
                high_watermark: log.next_offset as i64,
                log_start_offset: log.log_start_offset as i64,
                batches: Arc::new(immutable),
            },
        );
    }
}

fn remove_cold_wal_snapshot(base_port: u16, key: &[u8]) {
    if let Some(m) = COLD_WAL_SNAPSHOTS.get() {
        m.write().remove(&(base_port, Bytes::copy_from_slice(key)));
    }
}

thread_local! {
    /// Per-shard read-only fd cache for lock-free direct `pread` of other shards'
    /// immutable rolled WAL segments (eliminates reader contention on the writer shard!).
    static COLD_READ_FDS: RefCell<HashMap<(u16, usize, u64), File>> = RefCell::new(HashMap::new());
}

/// Attempts to serve a Kafka `Fetch` for `fetch_offset` directly on the caller's shard
/// from an immutable rolled WAL segment (`seg_id < active_seg_id`), avoiding any
/// cross-shard mailbox hop to the partition's writer core!
pub fn try_fetch_cold_direct(
    base_port: u16,
    key: &Bytes,
    fetch_offset: u64,
    max_bytes: usize,
) -> Option<(Vec<u8>, i64, i64)> {
    let snap = {
        let map = COLD_WAL_SNAPSHOTS.get()?.read();
        map.get(&(base_port, key.clone()))?.clone()
    };
    let idx = snap
        .batches
        .partition_point(|b| b.first_offset + b.record_count as u64 <= fetch_offset);
    if idx >= snap.batches.len() {
        return None;
    }

    let budget = max_bytes.max(1024);
    let mut out = Vec::with_capacity(budget.min(64 * 1024));
    let dir = crate::config::data_dir(base_port);

    for wref in &snap.batches[idx..] {
        if wref.seg_id >= snap.active_seg_id {
            break;
        }
        let blen = wref.byte_len as usize;
        if !out.is_empty() && out.len() + blen > budget {
            break;
        }
        let old_len = out.len();
        out.resize(old_len + blen, 0);
        let ok = COLD_READ_FDS.with(|cell| {
            let mut fds = cell.borrow_mut();
            let fk = (base_port, snap.owner_shard, wref.seg_id);
            if !fds.contains_key(&fk) {
                let path = wal_segment_path(&dir, base_port, snap.owner_shard, wref.seg_id);
                let Ok(f) = OpenOptions::new().read(true).open(path) else {
                    return false;
                };
                if fds.len() >= 64 {
                    fds.clear();
                }
                fds.insert(fk, f);
            }
            let Some(file) = fds.get_mut(&fk) else {
                return false;
            };
            #[cfg(unix)]
            {
                file.read_exact_at(&mut out[old_len..], wref.file_offset)
                    .is_ok()
            }
            #[cfg(not(unix))]
            {
                file.seek(SeekFrom::Start(wref.file_offset)).is_ok()
                    && file.read_exact(&mut out[old_len..]).is_ok()
            }
        });
        if !ok {
            out.truncate(old_len);
            if out.is_empty() {
                return None;
            }
            break;
        }
    }

    if out.is_empty() {
        None
    } else {
        Some((out, snap.high_watermark, snap.log_start_offset))
    }
}

/// Bounded per-partition cross-shard snapshot of recent raw RecordBatch v2 frames so
/// Shard 0's HTTP Parquet exporter can read freshly produced in-memory batches from
/// any shard without touching another shard's thread-local `RAW_PARTITION_LOGS`.
const MAX_PARQUET_SNAPSHOT_BATCHES_PER_PARTITION: usize = 256;
const MAX_PARQUET_SNAPSHOT_BYTES_PER_PARTITION: usize = 4 * 1024 * 1024;

#[derive(Debug, Default)]
struct PartitionParquetSnapshot {
    batches: VecDeque<(u64, Bytes)>,
    total_bytes: usize,
}

static GLOBAL_PARQUET_BATCH_SNAPSHOTS: std::sync::OnceLock<
    RwLock<HashMap<(u16, Bytes), PartitionParquetSnapshot>>,
> = std::sync::OnceLock::new();

fn parquet_batch_snapshots() -> &'static RwLock<HashMap<(u16, Bytes), PartitionParquetSnapshot>> {
    GLOBAL_PARQUET_BATCH_SNAPSHOTS.get_or_init(|| RwLock::new(HashMap::new()))
}

fn record_parquet_batch_snapshot(base_port: u16, key: &Bytes, first_offset: u64, raw: Bytes) {
    let mut map = parquet_batch_snapshots().write();
    let snap = map.entry((base_port, key.clone())).or_default();
    snap.total_bytes += raw.len();
    snap.batches.push_back((first_offset, raw));
    while snap.batches.len() > MAX_PARQUET_SNAPSHOT_BATCHES_PER_PARTITION
        || (snap.total_bytes > MAX_PARQUET_SNAPSHOT_BYTES_PER_PARTITION && snap.batches.len() > 1)
    {
        if let Some((_, old)) = snap.batches.pop_front() {
            snap.total_bytes = snap.total_bytes.saturating_sub(old.len());
        } else {
            break;
        }
    }
}

fn replace_parquet_batch_snapshot(
    base_port: u16,
    key: &Bytes,
    batches: impl IntoIterator<Item = (u64, Bytes)>,
) {
    let mut snap = PartitionParquetSnapshot::default();
    for (first_offset, raw) in batches {
        snap.total_bytes += raw.len();
        snap.batches.push_back((first_offset, raw));
        while snap.batches.len() > MAX_PARQUET_SNAPSHOT_BATCHES_PER_PARTITION
            || (snap.total_bytes > MAX_PARQUET_SNAPSHOT_BYTES_PER_PARTITION
                && snap.batches.len() > 1)
        {
            if let Some((_, old)) = snap.batches.pop_front() {
                snap.total_bytes = snap.total_bytes.saturating_sub(old.len());
            } else {
                break;
            }
        }
    }
    let mut map = parquet_batch_snapshots().write();
    if snap.batches.is_empty() {
        map.remove(&(base_port, key.clone()));
    } else {
        map.insert((base_port, key.clone()), snap);
    }
}

fn remove_parquet_batch_snapshot(base_port: u16, key: &[u8]) {
    if let Some(m) = GLOBAL_PARQUET_BATCH_SNAPSHOTS.get() {
        m.write().remove(&(base_port, Bytes::copy_from_slice(key)));
    }
}

/// Reads up to `limit` decoded Kafka records `(offset, timestamp_ms, key, value)` for
/// `(base_port, topic, partition)` safely from any thread (including Shard 0's HTTP handler),
/// combining immutable rolled WAL batches from `COLD_WAL_SNAPSHOTS` with freshly produced
/// in-memory batches from `GLOBAL_PARQUET_BATCH_SNAPSHOTS`.
pub fn read_partition_records_for_parquet(
    base_port: u16,
    topic: &str,
    partition: i32,
    limit: usize,
) -> Vec<(i64, i64, Vec<u8>, Vec<u8>)> {
    if limit == 0 || topic.is_empty() || partition < 0 {
        return Vec::new();
    }
    let key = crate::kafka::kafka_stream_key(topic, partition);
    let mut out: Vec<(i64, i64, Vec<u8>, Vec<u8>)> = Vec::with_capacity(limit.min(1024));
    let mut last_offset: Option<i64> = None;

    let mut append_decoded = |raw: &Bytes| -> bool {
        if let Ok(recs) = decode_record_batches_zero_copy(raw, Some(raw)) {
            for rec in recs {
                if last_offset.is_some_and(|lo| rec.offset <= lo) {
                    continue;
                }
                last_offset = Some(rec.offset);
                out.push((
                    rec.offset,
                    rec.timestamp_ms,
                    rec.key.map(|b| b.to_vec()).unwrap_or_default(),
                    rec.value.map(|b| b.to_vec()).unwrap_or_default(),
                ));
                if out.len() >= limit {
                    return true;
                }
            }
        }
        false
    };

    // 1. Read immutable rolled WAL batches (if any) via lock-free read-only pread.
    let cold_snap = COLD_WAL_SNAPSHOTS
        .get()
        .and_then(|m| m.read().get(&(base_port, key.clone())).cloned());
    if let Some(snap) = cold_snap {
        let dir = crate::config::data_dir(base_port);
        let mut open_segs: HashMap<u64, File> = HashMap::new();
        for wref in snap.batches.iter() {
            if wref.seg_id >= snap.active_seg_id {
                break;
            }
            if let std::collections::hash_map::Entry::Vacant(e) = open_segs.entry(wref.seg_id) {
                let path = wal_segment_path(&dir, base_port, snap.owner_shard, wref.seg_id);
                if let Ok(f) = OpenOptions::new().read(true).open(path) {
                    e.insert(f);
                }
            }
            let Some(file) = open_segs.get_mut(&wref.seg_id) else {
                continue;
            };
            let mut buf = vec![0u8; wref.byte_len as usize];
            #[cfg(unix)]
            let read_ok = file.read_exact_at(&mut buf, wref.file_offset).is_ok();
            #[cfg(not(unix))]
            let read_ok = file.seek(SeekFrom::Start(wref.file_offset)).is_ok()
                && file.read_exact(&mut buf).is_ok();
            if read_ok && append_decoded(&Bytes::from(buf)) {
                return out;
            }
        }
    }

    // 2. Read freshly produced in-memory batches from the cross-shard Parquet snapshot.
    let hot_batches: Vec<(u64, Bytes)> = GLOBAL_PARQUET_BATCH_SNAPSHOTS
        .get()
        .and_then(|m| {
            m.read()
                .get(&(base_port, key.clone()))
                .map(|s| s.batches.iter().cloned().collect())
        })
        .unwrap_or_default();
    for (_first_off, raw) in hot_batches {
        if append_decoded(&raw) {
            return out;
        }
    }

    out
}

type SharedShardWal = Arc<parking_lot::Mutex<ShardWal>>;

static GLOBAL_SHARD_WALS: std::sync::OnceLock<RwLock<HashMap<(u16, usize), SharedShardWal>>> =
    std::sync::OnceLock::new();

fn global_shard_wals() -> &'static RwLock<HashMap<(u16, usize), SharedShardWal>> {
    GLOBAL_SHARD_WALS.get_or_init(|| RwLock::new(HashMap::new()))
}

thread_local! {
    static SHARD_WALS: RefCell<HashMap<(u16, usize), SharedShardWal>> = RefCell::new(HashMap::new());
}

fn get_or_open_shard_wal_global(port: u16, shard_id: usize) -> std::io::Result<SharedShardWal> {
    if let Some(w) = global_shard_wals().read().get(&(port, shard_id)).cloned() {
        return Ok(w);
    }
    let mut g = global_shard_wals().write();
    if let Some(w) = g.get(&(port, shard_id)).cloned() {
        return Ok(w);
    }
    let dir = crate::config::data_dir(port);
    let wal = Arc::new(parking_lot::Mutex::new(ShardWal::open(
        &dir, port, shard_id,
    )?));
    g.insert((port, shard_id), wal.clone());
    Ok(wal)
}

fn get_or_open_shard_wal(port: u16, shard_id: usize) -> std::io::Result<SharedShardWal> {
    if let Some(w) = SHARD_WALS.with(|cell| cell.borrow().get(&(port, shard_id)).cloned()) {
        return Ok(w);
    }
    let w = get_or_open_shard_wal_global(port, shard_id)?;
    SHARD_WALS.with(|cell| {
        cell.borrow_mut().insert((port, shard_id), w.clone());
    });
    Ok(w)
}

fn append_shard_wal(
    port: u16,
    shard_id: usize,
    key: &[u8],
    base_offset: u64,
    raw_batch: &[u8],
    mode: KafkaWalSync,
) -> Result<Option<(u64, u64)>, String> {
    if mode == KafkaWalSync::None {
        return Ok(None);
    }
    let wal =
        get_or_open_shard_wal(port, shard_id).map_err(|err| format!("open kafka wal: {}", err))?;
    let mut g = wal.lock();
    let loc = g
        .append(key, base_offset, raw_batch, mode == KafkaWalSync::Fsync)
        .map_err(|e| format!("write kafka wal: {}", e))?;
    Ok(Some(loc))
}

fn append_shard_wal_tombstone(port: u16, shard_id: usize, key: &[u8], mode: KafkaWalSync) {
    if mode == KafkaWalSync::None {
        return;
    }
    if let Ok(wal) = get_or_open_shard_wal(port, shard_id) {
        let mut g = wal.lock();
        let _ = g.append_tombstone(key, mode == KafkaWalSync::Fsync);
    }
}

/// Persists a `KTXN` commit/abort marker frame into `shard_id`'s WAL (when WAL is active)
/// so committed vs aborted transactional visibility survives broker restarts.
pub fn append_shard_wal_txn_marker(
    port: u16,
    shard_id: usize,
    key: &[u8],
    producer_id: i64,
    producer_epoch: i16,
    committed: bool,
) {
    let mode = get_kafka_wal_sync(port);
    if mode == KafkaWalSync::None {
        return;
    }
    if let Ok(wal) = get_or_open_shard_wal_global(port, shard_id) {
        let mut g = wal.lock();
        let _ = g.append_txn_marker(
            key,
            producer_id,
            producer_epoch,
            committed,
            mode == KafkaWalSync::Fsync,
        );
    }
}

fn gc_shard_wal_segments(port: u16, shard_id: usize, live_seg_ids: &HashSet<u64>) {
    if let Some(wal) = SHARD_WALS.with(|cell| cell.borrow().get(&(port, shard_id)).cloned()) {
        wal.lock().gc_unreferenced_segments(live_seg_ids);
    }
}

fn read_wal_batch_into(
    port: u16,
    shard_id: usize,
    seg_id: u64,
    file_offset: u64,
    dst: &mut [u8],
) -> bool {
    let Ok(wal) = get_or_open_shard_wal(port, shard_id) else {
        return false;
    };
    let g = wal.lock();
    #[cfg(unix)]
    {
        g.pread_into(seg_id, file_offset, dst).is_ok()
    }
    #[cfg(not(unix))]
    {
        let mut g = g;
        g.pread_into(seg_id, file_offset, dst).is_ok()
    }
}

/// Startup crash recovery: discovers all rolling WAL segments (`rudis_kafka_wal_{port}_s{shard_id}_seg*.log`
/// plus legacy `rudis_kafka_wal_{port}_s{shard_id}.log`) sorted by segment ID, replays `KWAL`
/// batches and `KDEL` deletion tombstones, truncates any torn tail frame from an abrupt crash,
/// registers surviving topics, and opens the newest segment for seamless appending.
pub fn recover_shard_wal_on_shard(base_port: u16, shard_id: usize) -> usize {
    let dir = crate::config::data_dir(base_port);
    let mut seg_files: Vec<(u64, PathBuf)> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if let Some(seg_id) = parse_wal_segment_id(&name, base_port, shard_id) {
                seg_files.push((seg_id, entry.path()));
            }
        }
    }
    // Backward compatibility with legacy single-file WAL name (`rudis_kafka_wal_{port}_s{shard_id}.log`).
    let legacy_path = dir.join(format!("rudis_kafka_wal_{}_s{}.log", base_port, shard_id));
    if seg_files.is_empty() && legacy_path.exists() {
        let migrated = wal_segment_path(&dir, base_port, shard_id, 0);
        if std::fs::rename(&legacy_path, &migrated).is_ok() {
            seg_files.push((0, migrated));
        } else {
            seg_files.push((0, legacy_path));
        }
    }
    if seg_files.is_empty() {
        return 0;
    }
    seg_files.sort_by_key(|(id, _)| *id);

    let mut recovered_batches = 0usize;
    let mut sealed_files: HashMap<u64, File> = HashMap::new();
    let last_idx = seg_files.len() - 1;
    let mut active_seg_id = seg_files[last_idx].0;
    let mut active_write_pos = 0u64;

    for (idx, (seg_id, path)) in seg_files.iter().enumerate() {
        let Ok(mut file) = OpenOptions::new().read(true).write(true).open(path) else {
            continue;
        };
        let Ok(file_len) = file.metadata().map(|m| m.len()) else {
            continue;
        };
        let mut pos = 0u64;
        let mut magic4 = [0u8; 4];

        while pos + 8 <= file_len {
            if file.seek(SeekFrom::Start(pos)).is_err() || file.read_exact(&mut magic4).is_err() {
                break;
            }
            if &magic4 == b"KDEL" {
                let mut klen_buf = [0u8; 4];
                if file.read_exact(&mut klen_buf).is_err() {
                    break;
                }
                let key_len = u32::from_le_bytes(klen_buf) as usize;
                let next_pos = pos + 8 + key_len as u64;
                if key_len == 0 || next_pos > file_len {
                    break;
                }
                let mut key_buf = vec![0u8; key_len];
                if file.read_exact(&mut key_buf).is_err() {
                    break;
                }
                clear_txn_ledger_for_key(base_port, &key_buf);
                remove_parquet_batch_snapshot(base_port, &key_buf);
                RAW_PARTITION_LOGS.with(|cell| {
                    cell.borrow_mut().remove(&(base_port, Bytes::from(key_buf)));
                });
                pos = next_pos;
                continue;
            }
            if &magic4 == b"KTXN" {
                if pos + 19 > file_len {
                    break;
                }
                let mut rest_hdr = [0u8; 15];
                if file.read_exact(&mut rest_hdr).is_err() {
                    break;
                }
                let key_len = u32::from_le_bytes(rest_hdr[0..4].try_into().unwrap()) as usize;
                let producer_id = i64::from_le_bytes(rest_hdr[4..12].try_into().unwrap());
                let producer_epoch = i16::from_le_bytes(rest_hdr[12..14].try_into().unwrap());
                let committed_byte = rest_hdr[14];
                let next_pos = pos + 23 + key_len as u64;
                if key_len == 0 || committed_byte > 1 || next_pos > file_len {
                    break;
                }
                let mut key_buf = vec![0u8; key_len];
                let mut crc_buf = [0u8; 4];
                if file.read_exact(&mut key_buf).is_err() || file.read_exact(&mut crc_buf).is_err()
                {
                    break;
                }
                let mut crc_data = Vec::with_capacity(19 + key_len);
                crc_data.extend_from_slice(&magic4);
                crc_data.extend_from_slice(&rest_hdr);
                crc_data.extend_from_slice(&key_buf);
                let expected_crc = u32::from_le_bytes(crc_buf);
                if crc32c(&crc_data) != expected_crc {
                    break;
                }
                let key_bytes = Bytes::from(key_buf);
                finalize_txn_batches_for_key(
                    base_port,
                    &key_bytes,
                    producer_id,
                    producer_epoch,
                    committed_byte != 0,
                );
                pos = next_pos;
                continue;
            }
            if &magic4 == b"KCMP" {
                if pos + 20 > file_len {
                    break;
                }
                let mut rest_hdr = [0u8; 16];
                if file.read_exact(&mut rest_hdr).is_err() {
                    break;
                }
                let key_len = u32::from_le_bytes(rest_hdr[0..4].try_into().unwrap()) as usize;
                let kcmp_next_offset = u64::from_le_bytes(rest_hdr[4..12].try_into().unwrap());
                let batch_count = u32::from_le_bytes(rest_hdr[12..16].try_into().unwrap()) as usize;
                if key_len == 0 || pos + 20 + key_len as u64 + 4 > file_len {
                    break;
                }
                let mut key_buf = vec![0u8; key_len];
                if file.read_exact(&mut key_buf).is_err() {
                    break;
                }
                let mut crc_data = Vec::with_capacity(20 + key_len);
                crc_data.extend_from_slice(&magic4);
                crc_data.extend_from_slice(&rest_hdr);
                crc_data.extend_from_slice(&key_buf);

                let mut cur_pos = pos + 20 + key_len as u64;
                let mut new_wal_refs = Vec::with_capacity(batch_count.min(1024));
                let mut frame_valid = true;

                for _ in 0..batch_count {
                    if cur_pos + 8 > file_len {
                        frame_valid = false;
                        break;
                    }
                    let mut blen_buf = [0u8; 4];
                    if file.read_exact(&mut blen_buf).is_err() {
                        frame_valid = false;
                        break;
                    }
                    let batch_len = u32::from_le_bytes(blen_buf) as usize;
                    if batch_len < 61 || cur_pos + 4 + batch_len as u64 + 4 > file_len {
                        frame_valid = false;
                        break;
                    }
                    let mut batch_buf = vec![0u8; batch_len];
                    if file.read_exact(&mut batch_buf).is_err() {
                        frame_valid = false;
                        break;
                    }
                    let batch_file_offset = cur_pos + 4;
                    crc_data.extend_from_slice(&blen_buf);
                    crc_data.extend_from_slice(&batch_buf);

                    let mut bpos = 0usize;
                    let mut total_records = 0u32;
                    let mut total_offset_span = 0u32;
                    let mut first_batch_offset = None;
                    let mut max_ts = -1i64;
                    while bpos < batch_buf.len() {
                        if batch_buf.len() - bpos < 61 {
                            frame_valid = false;
                            break;
                        }
                        let blen_i32 =
                            i32::from_be_bytes(batch_buf[bpos + 8..bpos + 12].try_into().unwrap());
                        if blen_i32 < 49 {
                            frame_valid = false;
                            break;
                        }
                        let blen = blen_i32 as usize;
                        let Some(frame_end) =
                            bpos.checked_add(12).and_then(|v| v.checked_add(blen))
                        else {
                            frame_valid = false;
                            break;
                        };
                        if frame_end > batch_buf.len() {
                            frame_valid = false;
                            break;
                        }
                        let magic = batch_buf[bpos + 16] as i8;
                        let expected_crc =
                            u32::from_be_bytes(batch_buf[bpos + 17..bpos + 21].try_into().unwrap());
                        let actual_crc = crc32c(&batch_buf[bpos + 21..frame_end]);
                        if magic != 2 || actual_crc != expected_crc {
                            frame_valid = false;
                            break;
                        }
                        let b_off =
                            i64::from_be_bytes(batch_buf[bpos..bpos + 8].try_into().unwrap())
                                as u64;
                        if first_batch_offset.is_none() {
                            first_batch_offset = Some(b_off);
                        }
                        let last_off_delta =
                            i32::from_be_bytes(batch_buf[bpos + 23..bpos + 27].try_into().unwrap());
                        let b_max_ts =
                            i64::from_be_bytes(batch_buf[bpos + 35..bpos + 43].try_into().unwrap());
                        if b_max_ts > max_ts {
                            max_ts = b_max_ts;
                        }
                        let recs =
                            i32::from_be_bytes(batch_buf[bpos + 57..bpos + 61].try_into().unwrap());
                        if recs <= 0 {
                            frame_valid = false;
                            break;
                        }
                        let span = if last_off_delta >= 0 {
                            (last_off_delta as u32).saturating_add(1).max(recs as u32)
                        } else {
                            recs as u32
                        };
                        total_records += recs as u32;
                        total_offset_span += span;
                        bpos = frame_end;
                    }
                    if !frame_valid || total_records == 0 {
                        frame_valid = false;
                        break;
                    }
                    new_wal_refs.push(WalBatchRef {
                        seg_id: *seg_id,
                        first_offset: first_batch_offset.unwrap_or(0),
                        record_count: total_offset_span,
                        max_timestamp: max_ts,
                        file_offset: batch_file_offset,
                        byte_len: batch_len as u32,
                    });
                    cur_pos += 4 + batch_len as u64;
                }
                if !frame_valid || cur_pos + 4 > file_len {
                    break;
                }
                let mut crc_buf = [0u8; 4];
                if file.read_exact(&mut crc_buf).is_err() {
                    break;
                }
                if crc32c(&crc_data) != u32::from_le_bytes(crc_buf) {
                    break;
                }

                let key_bytes = Bytes::from(key_buf);
                clear_txn_ledger_for_key(base_port, &key_bytes);
                remove_parquet_batch_snapshot(base_port, &key_bytes);
                RAW_PARTITION_LOGS.with(|cell| {
                    let mut logs = cell.borrow_mut();
                    let log = logs.entry((base_port, key_bytes)).or_default();
                    log.wal_batches = new_wal_refs;
                    log.hot_batches.clear();
                    log.hot_bytes = 0;
                    let max_end = log
                        .wal_batches
                        .last()
                        .map(|w| w.first_offset + w.record_count as u64)
                        .unwrap_or(0);
                    log.next_offset = log.next_offset.max(kcmp_next_offset).max(max_end);
                    log.log_start_offset = log
                        .wal_batches
                        .first()
                        .map(|w| w.first_offset)
                        .unwrap_or(log.next_offset);
                });
                pos = cur_pos + 4;
                recovered_batches += batch_count.max(1);
                continue;
            }
            if &magic4 != b"KWAL" || pos + 20 > file_len {
                break;
            }
            let mut rest_hdr = [0u8; 16];
            if file.read_exact(&mut rest_hdr).is_err() {
                break;
            }
            let key_len = u32::from_le_bytes(rest_hdr[0..4].try_into().unwrap()) as usize;
            let batch_len = u32::from_le_bytes(rest_hdr[4..8].try_into().unwrap()) as usize;
            let base_offset = u64::from_le_bytes(rest_hdr[8..16].try_into().unwrap());
            let batch_file_offset = pos + 20 + key_len as u64;
            let next_pos = batch_file_offset + batch_len as u64;
            if key_len == 0 || batch_len < 61 || next_pos > file_len {
                break;
            }

            let mut key_buf = vec![0u8; key_len];
            let mut batch_buf = vec![0u8; batch_len];
            if file.read_exact(&mut key_buf).is_err() || file.read_exact(&mut batch_buf).is_err() {
                break;
            }

            // Validate every concatenated RecordBatch v2 inside this WAL frame.
            let mut bpos = 0usize;
            let mut total_records = 0u32;
            let mut total_offset_span = 0u32;
            let mut frame_valid = true;
            let mut recovered_txn_frames: Vec<(u64, i64, i16)> = Vec::new();
            while bpos < batch_buf.len() {
                if batch_buf.len() - bpos < 61 {
                    frame_valid = false;
                    break;
                }
                let blen_i32 =
                    i32::from_be_bytes(batch_buf[bpos + 8..bpos + 12].try_into().unwrap());
                if blen_i32 < 49 {
                    frame_valid = false;
                    break;
                }
                let blen = blen_i32 as usize;
                let Some(frame_end) = bpos.checked_add(12).and_then(|v| v.checked_add(blen)) else {
                    frame_valid = false;
                    break;
                };
                if frame_end > batch_buf.len() {
                    frame_valid = false;
                    break;
                }
                let magic = batch_buf[bpos + 16] as i8;
                let expected_crc =
                    u32::from_be_bytes(batch_buf[bpos + 17..bpos + 21].try_into().unwrap());
                let actual_crc = crc32c(&batch_buf[bpos + 21..frame_end]);
                if magic != 2 || actual_crc != expected_crc {
                    frame_valid = false;
                    break;
                }
                let attrs = i16::from_be_bytes(batch_buf[bpos + 21..bpos + 23].try_into().unwrap());
                if (attrs & 0x0010) != 0 {
                    let frame_base_off =
                        i64::from_be_bytes(batch_buf[bpos..bpos + 8].try_into().unwrap()) as u64;
                    let pid =
                        i64::from_be_bytes(batch_buf[bpos + 43..bpos + 51].try_into().unwrap());
                    let epoch =
                        i16::from_be_bytes(batch_buf[bpos + 51..bpos + 53].try_into().unwrap());
                    recovered_txn_frames.push((frame_base_off, pid, epoch));
                }
                let last_off_delta =
                    i32::from_be_bytes(batch_buf[bpos + 23..bpos + 27].try_into().unwrap());
                let recs = i32::from_be_bytes(batch_buf[bpos + 57..bpos + 61].try_into().unwrap());
                if recs <= 0 {
                    frame_valid = false;
                    break;
                }
                let span = if last_off_delta >= 0 {
                    (last_off_delta as u32).saturating_add(1).max(recs as u32)
                } else {
                    recs as u32
                };
                total_records += recs as u32;
                total_offset_span += span;
                bpos += 12 + blen;
            }
            if !frame_valid || total_records == 0 {
                break;
            }

            let key_bytes = Bytes::from(key_buf);
            for (frame_base_off, pid, epoch) in recovered_txn_frames {
                record_txn_batch(base_port, &key_bytes, frame_base_off, pid, epoch);
            }
            let recovered_max_ts = if batch_buf.len() >= 43 {
                i64::from_be_bytes(batch_buf[35..43].try_into().unwrap())
            } else {
                -1
            };
            // Restore idempotent producer sequence state across broker restarts!
            let recovered_prod = if batch_buf.len() >= 61 {
                let pid = i64::from_be_bytes(batch_buf[43..51].try_into().unwrap());
                let epoch = i16::from_be_bytes(batch_buf[51..53].try_into().unwrap());
                let base_seq = i32::from_be_bytes(batch_buf[53..57].try_into().unwrap());
                if pid >= 0 && base_seq >= 0 {
                    Some((pid, epoch, base_seq))
                } else {
                    None
                }
            } else {
                None
            };
            record_parquet_batch_snapshot(
                base_port,
                &key_bytes,
                base_offset,
                Bytes::from(batch_buf),
            );
            RAW_PARTITION_LOGS.with(|cell| {
                let mut logs = cell.borrow_mut();
                let log = logs.entry((base_port, key_bytes)).or_default();
                log.wal_batches.push(WalBatchRef {
                    seg_id: *seg_id,
                    first_offset: base_offset,
                    record_count: total_offset_span,
                    max_timestamp: recovered_max_ts,
                    file_offset: batch_file_offset,
                    byte_len: batch_len as u32,
                });
                log.next_offset = log.next_offset.max(base_offset + total_offset_span as u64);
                if let Some((pid, epoch, base_seq)) = recovered_prod {
                    log.producer_states.insert(
                        pid,
                        ProducerSeqState {
                            epoch,
                            last_base_seq: base_seq,
                            last_end_seq: base_seq
                                .wrapping_add((total_records as i32).saturating_sub(1)),
                            last_base_offset: base_offset,
                        },
                    );
                }
            });

            pos = next_pos;
            recovered_batches += 1;
        }

        // Truncate any torn tail frame left behind by a crash.
        if pos < file_len {
            let _ = file.set_len(pos);
            let _ = file.sync_data();
        }

        if idx < last_idx {
            sealed_files.insert(*seg_id, file);
        } else {
            active_seg_id = *seg_id;
            active_write_pos = pos;
        }
    }

    // Register surviving topics/partitions in TOPIC_REGISTRIES (skipping deleted ones!).
    RAW_PARTITION_LOGS.with(|cell| {
        for (p, key_bytes) in cell.borrow().keys() {
            if *p == base_port
                && let Ok(key_str) = std::str::from_utf8(key_bytes)
                && let Some(rest) = key_str.strip_prefix("__kafka:")
                && let Some((topic, part_str)) = rest.rsplit_once(':')
                && let Ok(part) = part_str.parse::<i32>()
            {
                crate::kafka::get_or_create_topic(base_port, topic, part + 1);
            }
        }
    });

    // Install the open WAL handle in append mode at `active_write_pos`.
    let active_path = &seg_files[last_idx].1;
    if let Ok(append_file) = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(active_path)
    {
        let shared = Arc::new(parking_lot::Mutex::new(ShardWal {
            dir,
            port: base_port,
            shard_id,
            active_seg_id,
            file: append_file,
            write_pos: active_write_pos,
            sealed_files,
            sealed_s3_keys: HashMap::new(),
        }));
        global_shard_wals()
            .write()
            .insert((base_port, shard_id), shared.clone());
        SHARD_WALS.with(|cell| {
            cell.borrow_mut().insert((base_port, shard_id), shared);
        });
    }

    if recovered_batches > 0 {
        crate::log_notice!(
            "[Shard {}] Recovered {} Kafka WAL batches across {} segment(s)",
            shard_id,
            recovered_batches,
            seg_files.len(),
        );
    }
    recovered_batches
}

// ---------------------------------------------------------------------------
// Per-shard 16 MiB byte-budgeted Raw `Bytes` LRU cache for cold NVMe segments
// ---------------------------------------------------------------------------

struct RawSegmentCache {
    entries: VecDeque<(TieredPointer, Bytes)>,
    total_bytes: usize,
}

impl RawSegmentCache {
    const fn new() -> Self {
        Self {
            entries: VecDeque::new(),
            total_bytes: 0,
        }
    }

    fn get(&mut self, ptr: TieredPointer) -> Option<Bytes> {
        let pos = self.entries.iter().position(|(p, _)| *p == ptr)?;
        let (p, b) = self.entries.remove(pos)?;
        let cloned = b.clone();
        self.entries.push_back((p, b));
        Some(cloned)
    }

    fn insert(&mut self, ptr: TieredPointer, data: Bytes) {
        let sz = data.len();
        if sz > RAW_CACHE_BUDGET_BYTES {
            return;
        }
        while self.total_bytes + sz > RAW_CACHE_BUDGET_BYTES {
            if let Some((_, old)) = self.entries.pop_front() {
                self.total_bytes = self.total_bytes.saturating_sub(old.len());
            } else {
                break;
            }
        }
        self.total_bytes += sz;
        self.entries.push_back((ptr, data));
    }
}

thread_local! {
    static RAW_SEG_CACHE: RefCell<RawSegmentCache> = const { RefCell::new(RawSegmentCache::new()) };
    /// Thread-local per-shard raw partition logs keyed by `(port, stream_key)`.
    static RAW_PARTITION_LOGS: RefCell<HashMap<(u16, Bytes), KafkaPartitionLog>> =
        RefCell::new(HashMap::new());
}

// ---------------------------------------------------------------------------
// Raw RecordBatch v2 validation & in-place `base_offset` patching
// ---------------------------------------------------------------------------

/// Validates one or more concatenated RecordBatch v2 blobs with hardware SSE4.2
/// CRC32C, patches each batch's `base_offset` sequentially starting from
/// `assign_base_offset` (outside the CRC-covered `[21..]` region!), and returns
/// `(total_records_count, patched_raw_bytes)`.
///
/// Uses `Bytes::try_into_mut()` to patch truly in-place with zero heap allocation
/// and zero `memcpy` whenever the caller holds the unique reference!
pub fn validate_and_patch_raw_batches(
    raw: Bytes,
    assign_base_offset: u64,
) -> Result<(u32, Bytes), i16> {
    if raw.len() < 61 {
        return Err(ERR_CORRUPT_MESSAGE);
    }
    let mut owned = match raw.try_into_mut() {
        Ok(m) => m,
        Err(b) => BytesMut::from(b.as_ref()),
    };
    let mut pos = 0usize;
    let mut cur_offset = assign_base_offset;
    let mut total_records = 0u32;

    while pos < owned.len() {
        if owned.len() - pos < 61 {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let batch_len_i32 = i32::from_be_bytes(owned[pos + 8..pos + 12].try_into().unwrap());
        if batch_len_i32 < 49 {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let batch_length = batch_len_i32 as usize;
        let Some(frame_end) = pos
            .checked_add(12)
            .and_then(|v| v.checked_add(batch_length))
        else {
            return Err(ERR_CORRUPT_MESSAGE);
        };
        if frame_end > owned.len() {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let magic = owned[pos + 16] as i8;
        if magic != 2 {
            return Err(ERR_INVALID_REQUEST);
        }
        let expected_crc = u32::from_be_bytes(owned[pos + 17..pos + 21].try_into().unwrap());
        let actual_crc = crc32c(&owned[pos + 21..frame_end]);
        if actual_crc != expected_crc {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let records_count = i32::from_be_bytes(owned[pos + 57..pos + 61].try_into().unwrap());
        if records_count <= 0 {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        // Patch `base_offset` at `[pos..pos+8]` in-place (not covered by CRC32C!).
        owned[pos..pos + 8].copy_from_slice(&(cur_offset as i64).to_be_bytes());
        cur_offset += records_count as u64;
        total_records += records_count as u32;
        pos = frame_end;
    }

    Ok((total_records, owned.freeze()))
}

// ---------------------------------------------------------------------------
// Per-partition raw log (hot RAM tail + sealed NVMe/S3 raw segments)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct RawBatchEntry {
    pub first_offset: u64,
    pub record_count: u32,
    pub max_timestamp: i64,
    pub raw_bytes: Bytes,
    /// `(seg_id, file_offset)` inside the per-shard rolling WAL when `--kafka-wal-sync` is active.
    pub wal_loc: Option<(u64, u64)>,
}

/// Lightweight cold index entry pointing directly into a per-shard WAL segment
/// with both `first_offset` and `max_timestamp` for O(log N) binary-search seeks!
#[derive(Debug, Clone, Copy)]
pub struct WalBatchRef {
    pub seg_id: u64,
    pub first_offset: u64,
    pub record_count: u32,
    pub max_timestamp: i64,
    pub file_offset: u64,
    pub byte_len: u32,
}

#[derive(Debug, Clone)]
pub struct SealedRawSegment {
    pub first_offset: u64,
    pub record_count: u64,
    pub byte_len: usize,
    pub ptr: TieredPointer,
    pub s3_key: Option<String>,
}

/// Idempotent producer tracking state per `(partition, producer_id)`.
#[derive(Debug, Clone, Copy)]
pub struct ProducerSeqState {
    pub epoch: i16,
    pub last_base_seq: i32,
    pub last_end_seq: i32,
    pub last_base_offset: u64,
}

#[derive(Debug, Default)]
pub struct KafkaPartitionLog {
    pub hot_batches: VecDeque<RawBatchEntry>,
    pub hot_bytes: usize,
    pub wal_batches: Vec<WalBatchRef>,
    pub sealed_segments: Vec<SealedRawSegment>,
    pub next_offset: u64,
    pub log_start_offset: u64,
    /// Number of uncompacted batches appended since the last compaction pass.
    pub dirty_batches: usize,
    /// True while a background async compaction pass is in flight for this partition.
    pub compacting: bool,
    /// Monotonic generation counter incremented when starting a compaction pass,
    /// guarding Phase 3 apply against stale results after partition delete/recreate.
    pub compaction_epoch: u64,
    /// Idempotent producer deduplication table: `producer_id -> ProducerSeqState`.
    pub producer_states: HashMap<i64, ProducerSeqState>,
    /// Last active WAL segment ID published to `COLD_WAL_SNAPSHOTS`.
    pub last_published_wal_seg: u64,
}

pub struct PendingRawSeal {
    pub first_offset: u64,
    pub record_count: u64,
    pub payload: Vec<u8>,
}

/// Appends a raw Kafka RecordBatch v2 directly to this shard's `KafkaPartitionLog`
/// (with optional WAL persistence) and returns a `PendingRawSeal` if the hot tail
/// exceeds `chunk_threshold`.
pub fn produce_raw_on_shard(
    base_port: u16,
    shard_id: usize,
    key: &Bytes,
    raw_batch: Bytes,
    has_tier: bool,
) -> Result<(i64, i64, Option<PendingRawSeal>), i16> {
    drain_completed_compactions_on_shard(base_port, shard_id);

    let wal_mode = get_kafka_wal_sync(base_port);
    let chunk_threshold = crate::kafka::get_stream_chunk_bytes(base_port);
    let compact_threshold = get_compaction_batch_threshold(base_port);
    let key_str_opt = std::str::from_utf8(key).ok();
    let topic_compacted = key_str_opt
        .and_then(topic_from_stream_key)
        .is_some_and(|topic| is_topic_compacted(base_port, topic));

    let (result, should_auto_compact) = RAW_PARTITION_LOGS.with(|cell| {
        let mut logs = cell.borrow_mut();
        let log = logs.entry((base_port, key.clone())).or_default();
        let base_offset = log.next_offset;

        // Zero-decode Idempotent Producer header inspection (`producer_id` @ 43..51,
        // `producer_epoch` @ 51..53, `base_sequence` @ 53..57, `max_timestamp` @ 35..43).
        let (max_ts, prod_meta) = if raw_batch.len() >= 61 {
            let max_ts = i64::from_be_bytes(raw_batch[35..43].try_into().unwrap());
            let pid = i64::from_be_bytes(raw_batch[43..51].try_into().unwrap());
            let epoch = i16::from_be_bytes(raw_batch[51..53].try_into().unwrap());
            let base_seq = i32::from_be_bytes(raw_batch[53..57].try_into().unwrap());
            (
                max_ts,
                if pid >= 0 && base_seq >= 0 {
                    Some((pid, epoch, base_seq))
                } else {
                    None
                },
            )
        } else {
            (-1, None)
        };

        if let Some((pid, epoch, base_seq)) = prod_meta
            && let Some(&prev) = log.producer_states.get(&pid)
        {
            if epoch < prev.epoch {
                return (Err(ERR_INVALID_PRODUCER_EPOCH), false);
            }
            if epoch == prev.epoch {
                if base_seq <= prev.last_end_seq {
                    // Idempotent duplicate retry: return original assigned base_offset without re-appending!
                    KAFKA_IDEMPOTENT_DEDUPS_TOTAL.fetch_add(1, Ordering::Relaxed);
                    return (
                        Ok((
                            prev.last_base_offset as i64,
                            log.log_start_offset as i64,
                            None,
                        )),
                        false,
                    );
                }
                let expected_next = prev.last_end_seq.wrapping_add(1);
                if base_seq > expected_next {
                    return (Err(ERR_OUT_OF_ORDER_SEQUENCE_NUMBER), false);
                }
            }
        }

        let (rec_count, patched) = match validate_and_patch_raw_batches(raw_batch, base_offset) {
            Ok(v) => v,
            Err(e) => return (Err(e), false),
        };

        // Validate transactional batches (`attributes & 0x0010 != 0`) against TXN_COORDINATOR
        // for zombie producer fencing BEFORE recording in the EOS ledger or appending to WAL.
        let mut pending_txn_frames: Vec<(u64, i64, i16)> = Vec::new();
        if patched.len() >= 61 {
            let mut pos = 0usize;
            while pos + 61 <= patched.len() {
                let blen_i32 = i32::from_be_bytes(patched[pos + 8..pos + 12].try_into().unwrap());
                if blen_i32 < 49 {
                    break;
                }
                let frame_end = pos + 12 + blen_i32 as usize;
                if frame_end > patched.len() {
                    break;
                }
                let attrs = i16::from_be_bytes(patched[pos + 21..pos + 23].try_into().unwrap());
                if (attrs & 0x0010) != 0 {
                    let frame_base_off =
                        i64::from_be_bytes(patched[pos..pos + 8].try_into().unwrap()) as u64;
                    let pid = i64::from_be_bytes(patched[pos + 43..pos + 51].try_into().unwrap());
                    let epoch = i16::from_be_bytes(patched[pos + 51..pos + 53].try_into().unwrap());
                    if let Err(code) =
                        crate::kafka::validate_txn_producer_epoch(base_port, None, pid, epoch)
                    {
                        return (Err(code), false);
                    }
                    pending_txn_frames.push((frame_base_off, pid, epoch));
                }
                pos = frame_end;
            }
        }
        for (frame_base_off, pid, epoch) in pending_txn_frames {
            record_txn_batch(base_port, key, frame_base_off, pid, epoch);
        }

        let wal_loc = if wal_mode != KafkaWalSync::None {
            match append_shard_wal(base_port, shard_id, key, base_offset, &patched, wal_mode) {
                Ok(loc) => loc,
                Err(_) => return (Err(ERR_INVALID_REQUEST), false),
            }
        } else {
            None
        };

        if let Some((pid, epoch, base_seq)) = prod_meta {
            log.producer_states.insert(
                pid,
                ProducerSeqState {
                    epoch,
                    last_base_seq: base_seq,
                    last_end_seq: base_seq.wrapping_add((rec_count as i32).saturating_sub(1)),
                    last_base_offset: base_offset,
                },
            );
        }

        // P1-1: Replicate raw Kafka batch to connected PSYNC2 replicas (1 relaxed atomic check when standalone).
        if crate::replication::is_replication_active(base_port) {
            let off_str = base_offset.to_string();
            let mut frame = Vec::with_capacity(64 + key.len() + off_str.len() + patched.len());
            frame.extend_from_slice(b"*4\r\n$15\r\nKAFKA.REPLICATE\r\n");
            frame.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
            frame.extend_from_slice(key);
            frame.extend_from_slice(b"\r\n");
            frame.extend_from_slice(format!("${}\r\n{}\r\n", off_str.len(), off_str).as_bytes());
            frame.extend_from_slice(format!("${}\r\n", patched.len()).as_bytes());
            frame.extend_from_slice(&patched);
            frame.extend_from_slice(b"\r\n");
            crate::replication::propagate_shard_bytes(base_port, shard_id, &frame);
        }

        KAFKA_PRODUCE_BATCHES_TOTAL.fetch_add(1, Ordering::Relaxed);
        let batch_len = patched.len();
        record_parquet_batch_snapshot(base_port, key, base_offset, patched.clone());
        log.hot_batches.push_back(RawBatchEntry {
            first_offset: base_offset,
            record_count: rec_count,
            max_timestamp: max_ts,
            raw_bytes: patched,
            wal_loc,
        });
        log.hot_bytes += batch_len;
        log.next_offset += rec_count as u64;
        log.dirty_batches += 1;
        crate::kafka::governance::record_produce_for_key(
            key,
            rec_count as u64,
            batch_len as u64,
            log.next_offset,
            0,
        );
        let trigger_compact = topic_compacted
            && compact_threshold > 0
            && !log.compacting
            && log.dirty_batches >= compact_threshold;

        // WAL-as-Segment fast path: when WAL is enabled, data is ALREADY durably
        // on disk at `wal_loc`. Evict oldest hot RAM entries directly into
        // lightweight `WalBatchRef` pointers with ZERO second disk write, and enforce
        // `retention_bytes` GC to unlink fully expired rolled WAL segments!
        if wal_mode != KafkaWalSync::None {
            let mut drained_any = false;
            let hot_cap = chunk_threshold.max(1024 * 1024);
            if log.hot_bytes >= hot_cap && log.hot_batches.len() > 1 {
                let keep = (log.hot_batches.len() / 4).clamp(1, 4);
                let drain_n = log.hot_batches.len() - keep;
                for _ in 0..drain_n {
                    if let Some(b) = log.hot_batches.pop_front() {
                        log.hot_bytes = log.hot_bytes.saturating_sub(b.raw_bytes.len());
                        if let Some((seg_id, foff)) = b.wal_loc {
                            log.wal_batches.push(WalBatchRef {
                                seg_id,
                                first_offset: b.first_offset,
                                record_count: b.record_count,
                                max_timestamp: b.max_timestamp,
                                file_offset: foff,
                                byte_len: b.raw_bytes.len() as u32,
                            });
                            drained_any = true;
                        }
                    }
                }
            }
            let retention = crate::kafka::get_stream_retention_bytes(base_port);
            let mut evicted_any = false;
            if retention > 0 {
                let mut total_wal: usize =
                    log.wal_batches.iter().map(|w| w.byte_len as usize).sum();
                while total_wal > retention && log.wal_batches.len() > 1 {
                    let old = log.wal_batches.remove(0);
                    total_wal = total_wal.saturating_sub(old.byte_len as usize);
                    log.log_start_offset = old.first_offset + old.record_count as u64;
                    evicted_any = true;
                }
            }
            let ret = (base_offset as i64, log.log_start_offset as i64, None);
            if let Some((active_seg, _)) = wal_loc
                && active_seg > 0
                && !log.wal_batches.is_empty()
                && (active_seg != log.last_published_wal_seg || drained_any || evicted_any)
            {
                publish_cold_wal_snapshot(base_port, shard_id, key, active_seg, log);
                log.last_published_wal_seg = active_seg;
            }
            if evicted_any {
                let any_compacting = logs
                    .iter()
                    .any(|((p, _), l)| *p == base_port && l.compacting);
                if !any_compacting {
                    let mut live_segs = HashSet::new();
                    for ((p, _), l) in logs.iter() {
                        if *p == base_port {
                            for w in &l.wal_batches {
                                live_segs.insert(w.seg_id);
                            }
                            for h in &l.hot_batches {
                                if let Some((sid, _)) = h.wal_loc {
                                    live_segs.insert(sid);
                                }
                            }
                        }
                    }
                    gc_shard_wal_segments(base_port, shard_id, &live_segs);
                }
            }
            return (Ok(ret), trigger_compact);
        }

        // Non-WAL (`wal=none`) path: seal oldest hot batches into O_DIRECT NVMe segments.
        let effective_threshold = if batch_len >= 64 * 1024 {
            chunk_threshold.max(1024 * 1024)
        } else {
            chunk_threshold
        };
        let pending = if has_tier
            && chunk_threshold > 0
            && log.hot_bytes >= effective_threshold
            && log.hot_batches.len() > 1
        {
            let keep = (log.hot_batches.len() / 4).clamp(1, 4);
            let drain_n = log.hot_batches.len() - keep;
            let mut first_off = 0u64;
            let mut total_recs = 0u64;
            let mut payload = Vec::with_capacity(log.hot_bytes);
            for i in 0..drain_n {
                if let Some(b) = log.hot_batches.pop_front() {
                    if i == 0 {
                        first_off = b.first_offset;
                    }
                    total_recs += b.record_count as u64;
                    log.hot_bytes = log.hot_bytes.saturating_sub(b.raw_bytes.len());
                    payload.extend_from_slice(&b.raw_bytes);
                }
            }
            if !payload.is_empty() {
                Some(PendingRawSeal {
                    first_offset: first_off,
                    record_count: total_recs,
                    payload,
                })
            } else {
                None
            }
        } else {
            None
        };

        (
            Ok((base_offset as i64, log.log_start_offset as i64, pending)),
            trigger_compact,
        )
    });

    if should_auto_compact && let Some(stream_key) = key_str_opt {
        let _ = spawn_background_compaction_on_shard(base_port, shard_id, stream_key);
    }

    result
}

// ---------------------------------------------------------------------------
// 3-Phase Background Async Log Compaction (Snapshot -> OS Thread -> Apply)
// ---------------------------------------------------------------------------

struct CompactionSnapshot {
    base_port: u16,
    shard_id: usize,
    stream_key: String,
    key_bytes: Bytes,
    compaction_epoch: u64,
    compact_upto_offset: u64,
    delete_retention_ms: u64,
    wal_dir: PathBuf,
    wal_refs: Vec<WalBatchRef>,
    sealed_s3_keys: HashMap<u64, String>,
    hot_raws: Vec<Bytes>,
    has_wal_locs: bool,
}

struct CompactionOutput {
    records_before: usize,
    records_after: usize,
    /// Compacted pre-LSO batches: `(first_offset, offset_span, max_timestamp, raw_bytes)`.
    compacted_batches: Vec<(u64, u32, i64, Bytes)>,
}

struct CompactionResult {
    base_port: u16,
    shard_id: usize,
    stream_key: String,
    key_bytes: Bytes,
    compaction_epoch: u64,
    compact_upto_offset: u64,
    has_wal_locs: bool,
    outcome: Result<CompactionOutput, String>,
}

struct ShardCompactionInbox {
    has_ready: AtomicBool,
    results: parking_lot::Mutex<Vec<CompactionResult>>,
}

impl ShardCompactionInbox {
    fn new() -> Self {
        Self {
            has_ready: AtomicBool::new(false),
            results: parking_lot::Mutex::new(Vec::new()),
        }
    }

    fn push(&self, res: CompactionResult) {
        let mut g = self.results.lock();
        g.push(res);
        PENDING_COMPACTION_RESULTS.fetch_add(1, Ordering::Release);
        self.has_ready.store(true, Ordering::Release);
    }

    fn drain_if_ready(&self) -> Vec<CompactionResult> {
        if !self.has_ready.load(Ordering::Acquire) {
            return Vec::new();
        }
        let mut g = self.results.lock();
        let out = std::mem::take(&mut *g);
        self.has_ready.store(false, Ordering::Release);
        if !out.is_empty() {
            PENDING_COMPACTION_RESULTS.fetch_sub(out.len(), Ordering::AcqRel);
        }
        out
    }
}

static PENDING_COMPACTION_RESULTS: AtomicUsize = AtomicUsize::new(0);
static GLOBAL_COMPACTION_INBOXES: std::sync::OnceLock<
    RwLock<HashMap<(u16, usize), Arc<ShardCompactionInbox>>>,
> = std::sync::OnceLock::new();

thread_local! {
    static TLS_COMPACTION_INBOXES: RefCell<HashMap<(u16, usize), Arc<ShardCompactionInbox>>> =
        RefCell::new(HashMap::new());
}

fn global_compaction_inboxes() -> &'static RwLock<HashMap<(u16, usize), Arc<ShardCompactionInbox>>>
{
    GLOBAL_COMPACTION_INBOXES.get_or_init(|| RwLock::new(HashMap::new()))
}

fn get_or_create_shard_compaction_inbox(
    base_port: u16,
    shard_id: usize,
) -> Arc<ShardCompactionInbox> {
    if let Some(inbox) =
        TLS_COMPACTION_INBOXES.with(|cell| cell.borrow().get(&(base_port, shard_id)).cloned())
    {
        return inbox;
    }
    let inbox = {
        let mut g = global_compaction_inboxes().write();
        g.entry((base_port, shard_id))
            .or_insert_with(|| Arc::new(ShardCompactionInbox::new()))
            .clone()
    };
    TLS_COMPACTION_INBOXES.with(|cell| {
        cell.borrow_mut()
            .insert((base_port, shard_id), inbox.clone());
    });
    inbox
}

fn get_shard_compaction_inbox_if_exists(
    base_port: u16,
    shard_id: usize,
) -> Option<Arc<ShardCompactionInbox>> {
    if let Some(inbox) =
        TLS_COMPACTION_INBOXES.with(|cell| cell.borrow().get(&(base_port, shard_id)).cloned())
    {
        return Some(inbox);
    }
    let inbox = GLOBAL_COMPACTION_INBOXES
        .get()?
        .read()
        .get(&(base_port, shard_id))
        .cloned()?;
    TLS_COMPACTION_INBOXES.with(|cell| {
        cell.borrow_mut()
            .insert((base_port, shard_id), inbox.clone());
    });
    Some(inbox)
}

fn clear_compacting_flag(base_port: u16, key_bytes: &Bytes, compaction_epoch: u64) {
    RAW_PARTITION_LOGS.with(|cell| {
        let mut logs = cell.borrow_mut();
        if let Some(log) = logs.get_mut(&(base_port, key_bytes.clone()))
            && log.compaction_epoch == compaction_epoch
        {
            log.compacting = false;
        }
    });
}

/// Phase 1 (fast shard-thread snapshot): captures `compacting = true`, pre-LSO `wal_batches`
/// and `hot_batches` descriptors/bytes, `compact_upto_offset`, and `delete_retention_ms`.
fn snapshot_partition_for_compaction(
    base_port: u16,
    shard_id: usize,
    stream_key: &str,
) -> Result<Option<CompactionSnapshot>, String> {
    let key_bytes = Bytes::copy_from_slice(stream_key.as_bytes());
    let snap_inner = RAW_PARTITION_LOGS.with(|cell| {
        let mut logs = cell.borrow_mut();
        let Some(log) = logs.get_mut(&(base_port, key_bytes.clone())) else {
            return Err(format!(
                "partition '{}' not found on shard {}",
                stream_key, shard_id
            ));
        };
        if log.compacting {
            return Ok(None);
        }
        let hwm = log.next_offset;
        // Stop compaction strictly before LSO so `Pending` transactional batches (and any
        // batches at or beyond LSO) are preserved raw and never compacted into committed records.
        let mut compact_upto_offset = partition_lso(base_port, stream_key, hwm);
        if compact_upto_offset == 0 {
            return Ok(None);
        }

        // Align `compact_upto_offset` to batch boundaries so every batch is cleanly
        // either strictly before `compact_upto_offset` or at/beyond it.
        for w in &log.wal_batches {
            if w.first_offset < compact_upto_offset
                && w.first_offset + w.record_count as u64 > compact_upto_offset
            {
                compact_upto_offset = w.first_offset;
            }
        }
        for h in &log.hot_batches {
            if h.first_offset < compact_upto_offset
                && h.first_offset + h.record_count as u64 > compact_upto_offset
            {
                compact_upto_offset = h.first_offset;
            }
        }
        if compact_upto_offset == 0 {
            return Ok(None);
        }

        let wal_refs: Vec<WalBatchRef> = log
            .wal_batches
            .iter()
            .copied()
            .filter(|b| b.first_offset < compact_upto_offset)
            .collect();
        let hot_raws: Vec<Bytes> = log
            .hot_batches
            .iter()
            .filter(|b| b.first_offset < compact_upto_offset)
            .map(|b| b.raw_bytes.clone())
            .collect();
        let has_wal_locs =
            !log.wal_batches.is_empty() || log.hot_batches.iter().any(|b| b.wal_loc.is_some());

        log.compacting = true;
        log.compaction_epoch = log.compaction_epoch.wrapping_add(1);
        let compaction_epoch = log.compaction_epoch;

        Ok(Some((
            compaction_epoch,
            compact_upto_offset,
            wal_refs,
            hot_raws,
            has_wal_locs,
        )))
    })?;

    let Some((compaction_epoch, compact_upto_offset, wal_refs, hot_raws, has_wal_locs)) =
        snap_inner
    else {
        return Ok(None);
    };

    let wal_dir = crate::config::data_dir(base_port);
    let sealed_s3_keys = if !wal_refs.is_empty() {
        SHARD_WALS
            .with(|cell| cell.borrow().get(&(base_port, shard_id)).cloned())
            .map(|w| w.lock().sealed_s3_keys.clone())
            .unwrap_or_default()
    } else {
        HashMap::new()
    };

    Ok(Some(CompactionSnapshot {
        base_port,
        shard_id,
        stream_key: stream_key.to_string(),
        key_bytes,
        compaction_epoch,
        compact_upto_offset,
        delete_retention_ms: get_compaction_delete_retention_ms(),
        wal_dir,
        wal_refs,
        sealed_s3_keys,
        hot_raws,
        has_wal_locs,
    }))
}

/// Phase 2 (pure compute + lock-free read-only `pread`, safe to run on a background OS thread):
/// reads snapshotted WAL/hot batches, decodes zero-copy, deduplicates by key with
/// `delete.retention.ms` tombstone grace period, and re-encodes into bounded RecordBatch v2 chunks.
fn run_compaction_compute(snap: &CompactionSnapshot) -> Result<CompactionOutput, String> {
    const MAX_COMPACTED_BATCH_BYTES: usize = 1024 * 1024;
    const MAX_OFFSET_DELTA: i64 = i32::MAX as i64;

    let mut all_records: Vec<KafkaRecord> = Vec::new();
    let mut process_raw_blob = |raw: &Bytes| -> Result<(), String> {
        let mut pos = 0usize;
        while pos + 61 <= raw.len() {
            let blen_i32 = i32::from_be_bytes(raw[pos + 8..pos + 12].try_into().unwrap());
            if blen_i32 < 49 {
                return Err("corrupt RecordBatch v2 length during compaction".to_string());
            }
            let blen = blen_i32 as usize;
            let Some(frame_end) = pos.checked_add(12).and_then(|v| v.checked_add(blen)) else {
                return Err("RecordBatch v2 frame overflow during compaction".to_string());
            };
            if frame_end > raw.len() {
                return Err("truncated RecordBatch v2 during compaction".to_string());
            }
            let frame_slice = &raw[pos..frame_end];
            let frame_base_off = i64::from_be_bytes(frame_slice[0..8].try_into().unwrap()) as u64;
            let attrs = i16::from_be_bytes(frame_slice[21..23].try_into().unwrap());
            if frame_base_off >= snap.compact_upto_offset {
                // Strictly stop at `compact_upto_offset`; post-LSO frames remain untouched in log.
            } else if (attrs & 0x0010) != 0
                && is_txn_batch_aborted(snap.base_port, &snap.key_bytes, frame_base_off)
            {
                // Skip Aborted transactional batches during compaction!
            } else {
                let recs =
                    decode_record_batches_zero_copy(frame_slice, Some(raw)).map_err(|code| {
                        format!(
                            "failed to decode RecordBatch v2 during compaction (err={})",
                            code
                        )
                    })?;
                all_records.extend(recs);
            }
            pos = frame_end;
        }
        Ok(())
    };

    // Read snapshotted WAL batches using independent read-only File handles (never locking ShardWal).
    let mut open_segs: HashMap<u64, File> = HashMap::new();
    let mut s3_seg_cache: HashMap<u64, Vec<u8>> = HashMap::new();
    for wref in &snap.wal_refs {
        let mut buf = vec![0u8; wref.byte_len as usize];
        let read_ok = {
            if let std::collections::hash_map::Entry::Vacant(e) = open_segs.entry(wref.seg_id) {
                let path =
                    wal_segment_path(&snap.wal_dir, snap.base_port, snap.shard_id, wref.seg_id);
                if let Ok(f) = OpenOptions::new().read(true).open(path) {
                    e.insert(f);
                }
            }
            if let Some(f) = open_segs.get_mut(&wref.seg_id) {
                #[cfg(unix)]
                {
                    f.read_exact_at(&mut buf, wref.file_offset).is_ok()
                }
                #[cfg(not(unix))]
                {
                    f.seek(SeekFrom::Start(wref.file_offset)).is_ok()
                        && f.read_exact(&mut buf).is_ok()
                }
            } else if let Some(s3_key) = snap.sealed_s3_keys.get(&wref.seg_id) {
                if !s3_seg_cache.contains_key(&wref.seg_id)
                    && let Ok(Some(seg_bytes)) =
                        crate::s3::get_chunk_from_s3(snap.base_port, s3_key)
                {
                    s3_seg_cache.insert(wref.seg_id, seg_bytes);
                }
                if let Some(seg_bytes) = s3_seg_cache.get(&wref.seg_id) {
                    let start = wref.file_offset as usize;
                    let end = start + buf.len();
                    if end <= seg_bytes.len() {
                        buf.copy_from_slice(&seg_bytes[start..end]);
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            }
        };
        if !read_ok {
            return Err(format!(
                "failed to read WAL segment {} at offset {} for '{}'",
                wref.seg_id, wref.file_offset, snap.stream_key
            ));
        }
        let raw_bytes = Bytes::from(buf);
        process_raw_blob(&raw_bytes)?;
    }
    for raw in &snap.hot_raws {
        process_raw_blob(raw)?;
    }

    let records_before = all_records.len();
    all_records.sort_by_key(|r| r.offset);

    // Track (highest_offset, is_tombstone, timestamp_ms) for every non-empty key.
    let mut latest_by_key: HashMap<Bytes, (i64, bool, i64)> = HashMap::new();
    for rec in &all_records {
        if let Some(ref k) = rec.key
            && !k.is_empty()
        {
            match latest_by_key.get_mut(k) {
                Some((off, is_tomb, ts_ms)) => {
                    if rec.offset >= *off {
                        *off = rec.offset;
                        *is_tomb = rec.value.is_none();
                        *ts_ms = rec.timestamp_ms;
                    }
                }
                None => {
                    latest_by_key.insert(
                        k.clone(),
                        (rec.offset, rec.value.is_none(), rec.timestamp_ms),
                    );
                }
            }
        }
    }

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    let mut surviving: Vec<KafkaRecord> = Vec::with_capacity(all_records.len());
    for rec in all_records {
        match &rec.key {
            Some(k) if !k.is_empty() => {
                if let Some(&(latest_off, is_tomb, latest_ts)) = latest_by_key.get(k)
                    && rec.offset == latest_off
                {
                    if !is_tomb {
                        surviving.push(rec);
                    } else {
                        let ts_ms = if latest_ts >= 0 { latest_ts as u64 } else { 0 };
                        let purge = snap.delete_retention_ms == 0
                            || now_ms.saturating_sub(ts_ms) >= snap.delete_retention_ms;
                        if !purge {
                            surviving.push(rec);
                        }
                    }
                }
            }
            _ => surviving.push(rec),
        }
    }
    let records_after = surviving.len();

    // Chunk surviving records into bounded RecordBatch v2 frames (<= 1 MiB and
    // `last_offset - first_offset <= i32::MAX`) instead of one monolithic batch.
    let mut compacted_batches: Vec<(u64, u32, i64, Bytes)> = Vec::new();
    let mut chunk_start = 0usize;
    while chunk_start < surviving.len() {
        let first_off = surviving[chunk_start].offset;
        let mut chunk_end = chunk_start;
        let mut approx_bytes = 64usize;
        while chunk_end < surviving.len() {
            let rec = &surviving[chunk_end];
            let rec_bytes = 32
                + rec.key.as_ref().map_or(0, |k| k.len())
                + rec.value.as_ref().map_or(0, |v| v.len());
            if chunk_end > chunk_start
                && (rec.offset.saturating_sub(first_off) > MAX_OFFSET_DELTA
                    || approx_bytes + rec_bytes > MAX_COMPACTED_BATCH_BYTES)
            {
                break;
            }
            approx_bytes += rec_bytes;
            chunk_end += 1;
        }
        let slice = &surviving[chunk_start..chunk_end];
        let first_offset = slice[0].offset as u64;
        let last_offset = slice[slice.len() - 1].offset as u64;
        let offset_span = (last_offset.saturating_sub(first_offset) + 1) as u32;
        let max_ts = slice.iter().map(|r| r.timestamp_ms).max().unwrap_or(-1);
        let encoded = Bytes::from(encode_record_batch(slice));
        compacted_batches.push((first_offset, offset_span, max_ts, encoded));
        chunk_start = chunk_end;
    }

    Ok(CompactionOutput {
        records_before,
        records_after,
        compacted_batches,
    })
}

/// Phase 3 (fast shard-thread apply): atomically splices the compacted prefix with any
/// concurrent/post-LSO tail batches appended while compaction ran, writes the atomic `KCMP`
/// WAL frame (plus tail batches), updates `publish_cold_wal_snapshot`, and clears `compacting`.
fn apply_compaction_result_on_shard(res: CompactionResult) -> Result<(usize, usize), String> {
    let output = match res.outcome {
        Ok(out) => out,
        Err(e) => {
            clear_compacting_flag(res.base_port, &res.key_bytes, res.compaction_epoch);
            return Err(e);
        }
    };

    // Inspect current partition state on this shard and collect any tail batches >= compact_upto_offset.
    let current_state = RAW_PARTITION_LOGS.with(|cell| {
        let logs = cell.borrow();
        let log = logs.get(&(res.base_port, res.key_bytes.clone()))?;
        if !log.compacting || log.compaction_epoch != res.compaction_epoch {
            return None;
        }
        let tail_wal_refs: Vec<WalBatchRef> = log
            .wal_batches
            .iter()
            .copied()
            .filter(|w| w.first_offset >= res.compact_upto_offset)
            .collect();
        let tail_hot_entries: Vec<RawBatchEntry> = log
            .hot_batches
            .iter()
            .filter(|h| h.first_offset >= res.compact_upto_offset)
            .cloned()
            .collect();
        Some((tail_wal_refs, tail_hot_entries, log.next_offset))
    });

    let Some((tail_wal_refs, tail_hot_entries, current_hwm)) = current_state else {
        // Partition was deleted or recreated while compaction was in flight; discard stale result.
        return Ok((0, 0));
    };

    let wal_mode = get_kafka_wal_sync(res.base_port);
    let use_wal = wal_mode != KafkaWalSync::None || res.has_wal_locs;
    let fsync = wal_mode == KafkaWalSync::Fsync;
    let mut new_wal_refs: Vec<WalBatchRef> = Vec::new();
    let mut active_seg_id = 0u64;
    let tail_count = tail_wal_refs.len() + tail_hot_entries.len();

    if use_wal {
        let mut tail_raw_batches: Vec<(u64, u32, i64, Bytes)> = Vec::with_capacity(tail_count);
        for wref in &tail_wal_refs {
            let mut buf = vec![0u8; wref.byte_len as usize];
            if !read_wal_batch_into(
                res.base_port,
                res.shard_id,
                wref.seg_id,
                wref.file_offset,
                &mut buf,
            ) {
                clear_compacting_flag(res.base_port, &res.key_bytes, res.compaction_epoch);
                return Err(format!(
                    "failed to read tail WAL segment {} at offset {} for '{}'",
                    wref.seg_id, wref.file_offset, res.stream_key
                ));
            }
            tail_raw_batches.push((
                wref.first_offset,
                wref.record_count,
                wref.max_timestamp,
                Bytes::from(buf),
            ));
        }
        for h in &tail_hot_entries {
            tail_raw_batches.push((
                h.first_offset,
                h.record_count,
                h.max_timestamp,
                h.raw_bytes.clone(),
            ));
        }

        let wal_arc = match get_or_open_shard_wal(res.base_port, res.shard_id) {
            Ok(w) => w,
            Err(err) => {
                clear_compacting_flag(res.base_port, &res.key_bytes, res.compaction_epoch);
                return Err(format!("open kafka wal for compaction: {}", err));
            }
        };
        let mut wal = wal_arc.lock();
        if wal.write_pos > 0
            && let Err(e) = wal.roll_segment()
        {
            drop(wal);
            clear_compacting_flag(res.base_port, &res.key_bytes, res.compaction_epoch);
            return Err(format!("roll wal segment for compaction: {}", e));
        }
        // Single atomic KCMP frame replacing prior WAL entries while preserving `next_offset`!
        let (seg_id, batch_file_offsets) = match wal.append_compaction(
            &res.key_bytes,
            current_hwm,
            &output.compacted_batches,
            fsync,
        ) {
            Ok(v) => v,
            Err(e) => {
                drop(wal);
                clear_compacting_flag(res.base_port, &res.key_bytes, res.compaction_epoch);
                return Err(format!("write atomic KCMP compaction frame: {}", e));
            }
        };
        for ((first_offset, offset_span, max_ts, encoded), file_offset) in
            output.compacted_batches.iter().zip(batch_file_offsets)
        {
            new_wal_refs.push(WalBatchRef {
                seg_id,
                first_offset: *first_offset,
                record_count: *offset_span,
                max_timestamp: *max_ts,
                file_offset,
                byte_len: encoded.len() as u32,
            });
        }
        // Preserve any untouched post-LSO or concurrently appended tail batches raw after KCMP.
        for (first_offset, offset_span, max_ts, raw_bytes) in &tail_raw_batches {
            let (tail_seg_id, file_offset) =
                match wal.append(&res.key_bytes, *first_offset, raw_bytes, fsync) {
                    Ok(v) => v,
                    Err(e) => {
                        drop(wal);
                        clear_compacting_flag(res.base_port, &res.key_bytes, res.compaction_epoch);
                        return Err(format!("write post-LSO tail batch to wal: {}", e));
                    }
                };
            new_wal_refs.push(WalBatchRef {
                seg_id: tail_seg_id,
                first_offset: *first_offset,
                record_count: *offset_span,
                max_timestamp: *max_ts,
                file_offset,
                byte_len: raw_bytes.len() as u32,
            });
        }
        active_seg_id = wal.active_seg_id;
    }

    let snapshot_compacted: Vec<(u64, Bytes)> = output
        .compacted_batches
        .iter()
        .map(|(off, _, _, raw)| (*off, raw.clone()))
        .chain(
            tail_hot_entries
                .iter()
                .map(|h| (h.first_offset, h.raw_bytes.clone())),
        )
        .collect();
    replace_parquet_batch_snapshot(res.base_port, &res.key_bytes, snapshot_compacted);

    RAW_PARTITION_LOGS.with(|cell| {
        let mut logs = cell.borrow_mut();
        if let Some(log) = logs.get_mut(&(res.base_port, res.key_bytes.clone())) {
            log.wal_batches.clear();
            log.hot_batches.clear();
            log.hot_bytes = 0;
            log.dirty_batches = tail_count;
            log.compacting = false;
            if use_wal {
                log.log_start_offset = new_wal_refs
                    .first()
                    .map(|w| w.first_offset)
                    .unwrap_or(log.next_offset);
                log.wal_batches = new_wal_refs;
                publish_cold_wal_snapshot(
                    res.base_port,
                    res.shard_id,
                    &res.key_bytes,
                    active_seg_id,
                    log,
                );
                log.last_published_wal_seg = active_seg_id;
            } else {
                for (first_offset, offset_span, max_ts, encoded) in output.compacted_batches {
                    log.hot_bytes += encoded.len();
                    log.hot_batches.push_back(RawBatchEntry {
                        first_offset,
                        record_count: offset_span,
                        max_timestamp: max_ts,
                        raw_bytes: encoded,
                        wal_loc: None,
                    });
                }
                for h in tail_hot_entries {
                    log.hot_bytes += h.raw_bytes.len();
                    log.hot_batches.push_back(h);
                }
                log.log_start_offset = log
                    .hot_batches
                    .front()
                    .map(|b| b.first_offset)
                    .unwrap_or(log.next_offset);
            }
        }

        if use_wal {
            let any_other_compacting = logs
                .iter()
                .any(|((p, _), l)| *p == res.base_port && l.compacting);
            if !any_other_compacting {
                let mut live_segs = HashSet::new();
                for ((p, _), l) in logs.iter() {
                    if *p == res.base_port {
                        for w in &l.wal_batches {
                            live_segs.insert(w.seg_id);
                        }
                        for h in &l.hot_batches {
                            if let Some((sid, _)) = h.wal_loc {
                                live_segs.insert(sid);
                            }
                        }
                    }
                }
                gc_shard_wal_segments(res.base_port, res.shard_id, &live_segs);
            }
        }
    });

    prune_aborted_txn_entries_below(res.base_port, &res.key_bytes, res.compact_upto_offset);

    KAFKA_COMPACTIONS_TOTAL.fetch_add(1, Ordering::Relaxed);
    record_last_compaction_stats(
        res.base_port,
        &res.stream_key,
        output.records_before,
        output.records_after,
    );
    Ok((output.records_before, output.records_after))
}

/// Drains and applies any completed background async compactions queued for `(base_port, shard_id)`.
/// Fast-path cost when no background compaction is ready is a single `AtomicUsize` load.
pub fn drain_completed_compactions_on_shard(base_port: u16, shard_id: usize) -> usize {
    if PENDING_COMPACTION_RESULTS.load(Ordering::Acquire) == 0 {
        return 0;
    }
    let Some(inbox) = get_shard_compaction_inbox_if_exists(base_port, shard_id) else {
        return 0;
    };
    let ready = inbox.drain_if_ready();
    let count = ready.len();
    for res in ready {
        let _ = apply_compaction_result_on_shard(res);
    }
    count
}

/// Starts a background async compaction pass for `stream_key` on a dedicated OS thread
/// (`rudis-kafka-compact`), returning `true` if a compaction pass was launched or `false`
/// if one is already in flight / nothing to compact.
pub fn spawn_background_compaction_on_shard(
    base_port: u16,
    shard_id: usize,
    stream_key: &str,
) -> bool {
    let Ok(Some(snap)) = snapshot_partition_for_compaction(base_port, shard_id, stream_key) else {
        return false;
    };
    let inbox = get_or_create_shard_compaction_inbox(base_port, shard_id);
    let base_port = snap.base_port;
    let shard_id = snap.shard_id;
    let stream_key = snap.stream_key.clone();
    let key_bytes = snap.key_bytes.clone();
    let key_bytes_err = key_bytes.clone();
    let compaction_epoch = snap.compaction_epoch;
    let compact_upto_offset = snap.compact_upto_offset;
    let has_wal_locs = snap.has_wal_locs;

    let spawned = std::thread::Builder::new()
        .name("rudis-kafka-compact".into())
        .spawn(move || {
            let outcome = run_compaction_compute(&snap);
            inbox.push(CompactionResult {
                base_port,
                shard_id,
                stream_key,
                key_bytes,
                compaction_epoch,
                compact_upto_offset,
                has_wal_locs,
                outcome,
            });
        });

    if spawned.is_err() {
        clear_compacting_flag(base_port, &key_bytes_err, compaction_epoch);
        return false;
    }
    true
}

/// Performs standard Kafka key-based log compaction (`cleanup.policy=compact`) synchronously
/// on a single partition owned by this shard:
/// - Decodes all raw RecordBatch v2 entries (both `wal_batches` and `hot_batches`) for `stream_key`.
/// - For records with a non-empty `key`: keeps ONLY the record with the highest offset.
/// - If the latest record for a key is a tombstone (`value.is_none()`), purges it once
///   `delete.retention.ms` has elapsed (or immediately when `delete.retention.ms == 0`),
///   otherwise retains the tombstone for lagging compacted consumers.
/// - Unkeyed records (`key.is_none()` or empty key) are preserved as-is.
/// - Re-encodes surviving records (preserving original offsets & timestamps in ascending order)
///   into bounded compacted RecordBatch v2 frames, writes them atomically as a `KCMP` WAL frame
///   (when WAL is active), replaces the partition's index entries, and reclaims obsolete WAL segments.
/// - Returns `(records_before, records_after)`.
pub fn compact_partition_on_shard(
    base_port: u16,
    shard_id: usize,
    stream_key: &str,
) -> Result<(usize, usize), String> {
    drain_completed_compactions_on_shard(base_port, shard_id);
    let Some(snap) = snapshot_partition_for_compaction(base_port, shard_id, stream_key)? else {
        return Ok((0, 0));
    };
    let outcome = run_compaction_compute(&snap);
    apply_compaction_result_on_shard(CompactionResult {
        base_port: snap.base_port,
        shard_id: snap.shard_id,
        stream_key: snap.stream_key,
        key_bytes: snap.key_bytes,
        compaction_epoch: snap.compaction_epoch,
        compact_upto_offset: snap.compact_upto_offset,
        has_wal_locs: snap.has_wal_locs,
        outcome,
    })
}

/// Completes async `O_DIRECT` NVMe offload + optional S3 upload for a sealed raw segment.
pub async fn finish_raw_seal_async(
    base_port: u16,
    key: &Bytes,
    pending: PendingRawSeal,
    tm: &Rc<ShardTierManager>,
) {
    let seg_key = Bytes::from(format!(
        "{}:rawseg:{}",
        String::from_utf8_lossy(key),
        pending.first_offset
    ));
    let byte_len = pending.payload.len();
    match tm
        .stash_record(&seg_key, &pending.payload, TIER_TYPE_STREAM_CHUNK)
        .await
    {
        Ok(ptr) => {
            let s3_key = crate::s3::enqueue_chunk_upload(
                base_port,
                &String::from_utf8_lossy(key),
                pending.first_offset,
                pending.payload,
            );
            RAW_PARTITION_LOGS.with(|cell| {
                let mut logs = cell.borrow_mut();
                if let Some(log) = logs.get_mut(&(base_port, key.clone())) {
                    log.sealed_segments.push(SealedRawSegment {
                        first_offset: pending.first_offset,
                        record_count: pending.record_count,
                        byte_len,
                        ptr,
                        s3_key,
                    });
                    // Enforce retention_bytes GC across NVMe + S3.
                    let retention = crate::kafka::get_stream_retention_bytes(base_port);
                    if retention > 0 {
                        let mut total_sealed: usize =
                            log.sealed_segments.iter().map(|s| s.byte_len).sum();
                        while total_sealed > retention && log.sealed_segments.len() > 1 {
                            let old = log.sealed_segments.remove(0);
                            total_sealed = total_sealed.saturating_sub(old.byte_len);
                            log.log_start_offset = old.first_offset + old.record_count;
                            tm.on_key_deleted(old.ptr);
                            if let Some(s3k) = old.s3_key {
                                crate::s3::enqueue_chunk_delete(base_port, s3k);
                            }
                        }
                    }
                }
            });
        }
        Err(e) => {
            // Keep bytes in RAM if NVMe stash fails transiently.
            RAW_PARTITION_LOGS.with(|cell| {
                let mut logs = cell.borrow_mut();
                if let Some(log) = logs.get_mut(&(base_port, key.clone())) {
                    log.hot_bytes += byte_len;
                    log.hot_batches.push_front(RawBatchEntry {
                        first_offset: pending.first_offset,
                        record_count: pending.record_count as u32,
                        max_timestamp: -1,
                        raw_bytes: Bytes::from(pending.payload),
                        wal_loc: None,
                    });
                }
            });
            crate::log_warning!("Raw Kafka segment NVMe seal failed (kept in RAM): {}", e);
        }
    }
}

fn load_raw_segment_cached(
    tm: Option<&Rc<ShardTierManager>>,
    port: u16,
    seg: &SealedRawSegment,
) -> Option<Bytes> {
    if let Some(hit) = RAW_SEG_CACHE.with(|c| c.borrow_mut().get(seg.ptr)) {
        return Some(hit);
    }
    let bytes = tm
        .and_then(|t| t.read_ptr_sync(seg.ptr).ok().map(|(_, p)| Bytes::from(p)))
        .or_else(|| {
            seg.s3_key
                .as_deref()
                .and_then(|k| crate::s3::get_chunk_from_s3(port, k).ok().flatten())
                .map(Bytes::from)
        })?;
    RAW_SEG_CACHE.with(|c| c.borrow_mut().insert(seg.ptr, bytes.clone()));
    Some(bytes)
}

/// Zero-deserialization Fetch directly from `KafkaPartitionLog`: returns
/// `(raw_record_batches_bytes, high_watermark, log_start_offset)`.
pub fn fetch_raw_on_shard(
    base_port: u16,
    shard_id: usize,
    key: &Bytes,
    fetch_offset: u64,
    max_bytes: usize,
    tm: Option<&Rc<ShardTierManager>>,
) -> Option<(Vec<u8>, i64, i64)> {
    drain_completed_compactions_on_shard(base_port, shard_id);

    RAW_PARTITION_LOGS.with(|cell| {
        let logs = cell.borrow();
        let log = logs.get(&(base_port, key.clone()))?;
        let hwm = log.next_offset as i64;
        let start_off = log.log_start_offset as i64;
        if fetch_offset >= log.next_offset {
            return Some((Vec::new(), hwm, start_off));
        }

        let budget = max_bytes.max(1024);
        let mut out = Vec::with_capacity(budget.min(64 * 1024));
        let mut hit_budget = false;

        // 0. Serve overlapping WAL-as-Segment batches via direct pread (zero double-write!).
        if !log.wal_batches.is_empty() {
            let idx = log
                .wal_batches
                .partition_point(|b| b.first_offset + b.record_count as u64 <= fetch_offset);
            for wref in &log.wal_batches[idx..] {
                let blen = wref.byte_len as usize;
                if !out.is_empty() && out.len() + blen > budget {
                    hit_budget = true;
                    break;
                }
                let old_len = out.len();
                out.resize(old_len + blen, 0);
                if !read_wal_batch_into(
                    base_port,
                    shard_id,
                    wref.seg_id,
                    wref.file_offset,
                    &mut out[old_len..],
                ) {
                    out.truncate(old_len);
                    break;
                }
            }
        }

        // 1. Serve overlapping sealed NVMe/S3 raw segments (zero deserialization!).
        if !hit_budget && !log.sealed_segments.is_empty() {
            let idx = log
                .sealed_segments
                .partition_point(|s| s.first_offset + s.record_count <= fetch_offset);
            for seg in &log.sealed_segments[idx..] {
                if let Some(raw_seg) = load_raw_segment_cached(tm, base_port, seg) {
                    // Walk concatenated RecordBatch v2 frames inside the segment and copy matching batches.
                    let mut pos = 0usize;
                    while pos + 12 <= raw_seg.len() {
                        let b_off =
                            i64::from_be_bytes(raw_seg[pos..pos + 8].try_into().unwrap()) as u64;
                        let b_len_i32 =
                            i32::from_be_bytes(raw_seg[pos + 8..pos + 12].try_into().unwrap());
                        if b_len_i32 < 49 {
                            break;
                        }
                        let b_len = b_len_i32 as usize;
                        let Some(frame_end) =
                            pos.checked_add(12).and_then(|v| v.checked_add(b_len))
                        else {
                            break;
                        };
                        if frame_end > raw_seg.len() {
                            break;
                        }
                        let last_off_delta =
                            i32::from_be_bytes(raw_seg[pos + 23..pos + 27].try_into().unwrap())
                                .max(0) as u64;
                        let recs =
                            i32::from_be_bytes(raw_seg[pos + 57..pos + 61].try_into().unwrap())
                                .max(0) as u64;
                        let span = (last_off_delta + 1).max(recs);
                        if b_off + span > fetch_offset {
                            if !out.is_empty() && out.len() + (frame_end - pos) > budget {
                                hit_budget = true;
                                break;
                            }
                            out.extend_from_slice(&raw_seg[pos..frame_end]);
                        }
                        pos = frame_end;
                    }
                }
                if hit_budget {
                    break;
                }
            }
        }

        // 2. Serve hot in-memory raw batches (zero deserialization!).
        if !hit_budget {
            let start_idx = log
                .hot_batches
                .partition_point(|b| b.first_offset + b.record_count as u64 <= fetch_offset);
            for b in log.hot_batches.iter().skip(start_idx) {
                if !out.is_empty() && out.len() + b.raw_bytes.len() > budget {
                    break;
                }
                out.extend_from_slice(&b.raw_bytes);
            }
        }

        Some((out, hwm, start_off))
    })
}

/// P1-1: Applies a replicated raw RecordBatch v2 received over the `PSYNC2` stream
/// directly into this replica shard's `KafkaPartitionLog` (and local WAL if enabled).
pub fn apply_replicated_raw_batch_on_shard(
    base_port: u16,
    shard_id: usize,
    key: &Bytes,
    base_offset: u64,
    raw_batch: Bytes,
) {
    if raw_batch.len() < 61 {
        return;
    }
    let wal_mode = get_kafka_wal_sync(base_port);
    let max_ts = i64::from_be_bytes(raw_batch[35..43].try_into().unwrap());
    let Ok((rec_count, patched)) = validate_and_patch_raw_batches(raw_batch, base_offset) else {
        return;
    };
    let wal_loc = if wal_mode != KafkaWalSync::None {
        append_shard_wal(base_port, shard_id, key, base_offset, &patched, wal_mode)
            .ok()
            .flatten()
    } else {
        None
    };

    if let Ok(key_str) = std::str::from_utf8(key)
        && let Some(rest) = key_str.strip_prefix("__kafka:")
        && let Some((topic, part_str)) = rest.rsplit_once(':')
        && let Ok(part) = part_str.parse::<i32>()
    {
        crate::kafka::get_or_create_topic(base_port, topic, part + 1);
    }

    RAW_PARTITION_LOGS.with(|cell| {
        let mut logs = cell.borrow_mut();
        let log = logs.entry((base_port, key.clone())).or_default();
        // Idempotent guard: skip if already applied at or past `base_offset`.
        if base_offset < log.next_offset {
            return;
        }
        let blen = patched.len();
        record_parquet_batch_snapshot(base_port, key, base_offset, patched.clone());
        log.hot_batches.push_back(RawBatchEntry {
            first_offset: base_offset,
            record_count: rec_count,
            max_timestamp: max_ts,
            raw_bytes: patched,
            wal_loc,
        });
        log.hot_bytes += blen;
        log.next_offset = base_offset + rec_count as u64;
    });
}

/// P1-2: Explicitly reclaims local disk files for S3-archived rolled WAL segments on this shard
/// (keeping `sealed_s3_keys` intact for transparent S3 cold reads).
pub fn reclaim_archived_wal_segments_on_shard(
    base_port: u16,
    shard_id: usize,
    keep_local: usize,
) -> usize {
    SHARD_WALS.with(|cell| {
        cell.borrow()
            .get(&(base_port, shard_id))
            .map(|w| w.lock().reclaim_local_archived_segments(keep_local))
            .unwrap_or(0)
    })
}

/// O(log N) binary-search timestamp lookup across both rolled WAL batches and hot RAM batches.
/// Returns `Some((timestamp_ms, offset))` for the first batch whose `max_timestamp >= target_ts_ms`.
pub fn find_offset_by_timestamp_on_shard(
    base_port: u16,
    key: &Bytes,
    target_ts_ms: i64,
) -> Option<(i64, i64)> {
    RAW_PARTITION_LOGS.with(|cell| {
        let logs = cell.borrow();
        let log = logs.get(&(base_port, key.clone()))?;
        if !log.wal_batches.is_empty() {
            let idx = log
                .wal_batches
                .partition_point(|b| b.max_timestamp < target_ts_ms);
            if idx < log.wal_batches.len() {
                let b = &log.wal_batches[idx];
                return Some((b.max_timestamp, b.first_offset as i64));
            }
        }
        if !log.hot_batches.is_empty() {
            let idx = log
                .hot_batches
                .partition_point(|b| b.max_timestamp < target_ts_ms);
            if idx < log.hot_batches.len() {
                let b = &log.hot_batches[idx];
                return Some((b.max_timestamp, b.first_offset as i64));
            }
        }
        Some((-1, log.next_offset as i64))
    })
}

pub fn list_raw_offsets_on_shard(base_port: u16, key: &Bytes) -> Option<(i64, i64)> {
    RAW_PARTITION_LOGS.with(|cell| {
        let logs = cell.borrow();
        let log = logs.get(&(base_port, key.clone()))?;
        Some((log.log_start_offset as i64, log.next_offset as i64))
    })
}

pub fn delete_raw_log_on_shard(
    base_port: u16,
    shard_id: usize,
    key: &[u8],
    tm: Option<&Rc<ShardTierManager>>,
) -> bool {
    let wal_mode = get_kafka_wal_sync(base_port);
    RAW_PARTITION_LOGS.with(|cell| {
        let mut logs = cell.borrow_mut();
        let Some(log) = logs.remove(&(base_port, Bytes::copy_from_slice(key))) else {
            return false;
        };
        clear_txn_ledger_for_key(base_port, key);
        remove_parquet_batch_snapshot(base_port, key);
        for seg in log.sealed_segments {
            if let Some(tm) = tm {
                tm.on_key_deleted(seg.ptr);
            }
            if let Some(s3k) = seg.s3_key {
                crate::s3::enqueue_chunk_delete(base_port, s3k);
            }
        }
        if wal_mode != KafkaWalSync::None {
            remove_cold_wal_snapshot(base_port, key);
            append_shard_wal_tombstone(base_port, shard_id, key, wal_mode);
            let any_compacting = logs
                .iter()
                .any(|((p, _), l)| *p == base_port && l.compacting);
            if !any_compacting {
                let mut live_segs = HashSet::new();
                for ((p, _), l) in logs.iter() {
                    if *p == base_port {
                        for w in &l.wal_batches {
                            live_segs.insert(w.seg_id);
                        }
                        for h in &l.hot_batches {
                            if let Some((sid, _)) = h.wal_loc {
                                live_segs.insert(sid);
                            }
                        }
                    }
                }
                gc_shard_wal_segments(base_port, shard_id, &live_segs);
            }
        }
        true
    })
}

/// On-demand Redis `XLEN` for raw Kafka partitions (zero hot-path cost!).
pub fn raw_log_len_on_shard(base_port: u16, key: &[u8]) -> Option<usize> {
    RAW_PARTITION_LOGS.with(|cell| {
        let logs = cell.borrow();
        let log = logs.get(&(base_port, Bytes::copy_from_slice(key)))?;
        Some((log.next_offset.saturating_sub(log.log_start_offset)) as usize)
    })
}

/// On-demand Redis `XRANGE` decoding for raw Kafka partitions (zero hot-path cost!).
pub fn raw_log_xrange_on_shard(
    base_port: u16,
    shard_id: usize,
    key: &[u8],
    start: &str,
    end: &str,
    count: Option<usize>,
    tm: Option<&Rc<ShardTierManager>>,
) -> Option<Vec<(StreamId, Vec<(Bytes, Bytes)>)>> {
    let key_bytes = Bytes::copy_from_slice(key);
    let (raw_bytes, _, _) =
        fetch_raw_on_shard(base_port, shard_id, &key_bytes, 0, 16 * 1024 * 1024, tm)?;
    let records: Vec<KafkaRecord> = decode_record_batches(&raw_bytes).ok()?;
    let mut out = Vec::with_capacity(records.len());
    for rec in records {
        let id = StreamId {
            ms: 0,
            seq: (rec.offset as u64).saturating_add(1),
        };
        if start != "-"
            && let Ok(sid) = StreamId::parse_exact(start)
            && id < sid
        {
            continue;
        }
        if end != "+"
            && let Ok(eid) = StreamId::parse_exact(end)
            && id > eid
        {
            continue;
        }
        let mut fields = Vec::with_capacity(3);
        if let Some(k) = rec.key {
            fields.push((Bytes::from_static(b"key"), k));
        }
        if let Some(v) = rec.value {
            fields.push((Bytes::from_static(b"value"), v));
        }
        fields.push((
            Bytes::from_static(b"ts"),
            Bytes::from(rec.timestamp_ms.to_string()),
        ));
        out.push((id, fields));
        if let Some(lim) = count
            && out.len() >= lim
        {
            break;
        }
    }
    Some(out)
}
