//! Kafka wire-protocol gateway for Rudis.
//!
//! Maps each `(topic, partition)` deterministically to a Rudis Stream key
//! `__kafka:{topic}:{partition}`, pinning every partition to a single shard
//! (thread-per-core, zero cross-core lock contention) while remaining 100%
//! interoperable with Redis Streams (`XREAD`, `XRANGE`, `XLEN`) and Rudis
//! persistence (AOF / RDB / replication).

pub mod governance;
pub mod log;
pub mod protocol;

pub use governance::{CoalescedProduceBatch, coalesce_produce_batches, hot_partitions_report};
pub use log::{
    get_compaction_delete_retention_ms, is_topic_compacted, set_compaction_delete_retention_ms,
    set_topic_compacted,
};

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use monoio::buf::IoBufMut;
use monoio::io::{AsyncReadRentExt, AsyncWriteRentExt};
use parking_lot::RwLock;

use crate::router::Router;
use crate::shard::ShardDb;
use crate::table::{
    SealedStreamChunk, StreamId, TIER_TYPE_STREAM_CHUNK, decode_stream_chunk, encode_stream_chunk,
};
use protocol::{
    API_ADD_OFFSETS_TO_TXN, API_ADD_PARTITIONS_TO_TXN, API_API_VERSIONS,
    API_CONSUMER_GROUP_HEARTBEAT, API_CREATE_TOPICS, API_DELETE_TOPICS, API_END_TXN, API_FETCH,
    API_FIND_COORDINATOR, API_HEARTBEAT, API_INIT_PRODUCER_ID, API_JOIN_GROUP, API_LEAVE_GROUP,
    API_LIST_OFFSETS, API_METADATA, API_OFFSET_COMMIT, API_OFFSET_FETCH, API_PRODUCE,
    API_SYNC_GROUP, API_TXN_OFFSET_COMMIT, ERR_CORRUPT_MESSAGE, ERR_FENCED_MEMBER_EPOCH,
    ERR_ILLEGAL_GENERATION, ERR_INVALID_PARTITIONS, ERR_INVALID_PRODUCER_EPOCH,
    ERR_INVALID_REQUEST, ERR_INVALID_TXN_STATE, ERR_NONE, ERR_REQUEST_TIMED_OUT,
    ERR_TOPIC_ALREADY_EXISTS, ERR_UNKNOWN_MEMBER_ID, ERR_UNKNOWN_TOPIC_OR_PARTITION,
    ERR_UNSUPPORTED_VERSION, KafkaReader, KafkaRecord, KafkaWriter, RequestHeader, SUPPORTED_APIS,
    decode_record_batches_zero_copy, encode_record_batch, is_flexible, write_response_header,
};

const MAX_KAFKA_FRAME_SIZE: usize = 64 * 1024 * 1024;
static NEXT_KAFKA_WAITER_ID: AtomicU64 = AtomicU64::new(1 << 60);
static NEXT_PRODUCER_ID: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(1);

type DecodedChunkEntries = Vec<(StreamId, Vec<(Bytes, Bytes)>)>;

thread_local! {
    /// Per-shard 4-entry LRU cache of decoded cold NVMe stream chunks.
    /// Eliminates redundant NVMe pread + decode when sequential Kafka `Fetch`
    /// calls walk across offsets inside the same 256 KB sealed chunk.
    static CHUNK_READ_CACHE: RefCell<Vec<(crate::table::TieredPointer, Rc<DecodedChunkEntries>)>> =
        const { RefCell::new(Vec::new()) };
    /// Tracks target shard for the currently executing Kafka frame on this shard
    /// (`None` = no partition op, `Some(usize::MAX)` = multi-shard frame, `Some(s)` = single target shard).
    static LAST_KAFKA_FRAME_SHARD: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

#[inline]
pub fn note_kafka_frame_target_shard(target: usize) {
    LAST_KAFKA_FRAME_SHARD.with(|c| match c.get() {
        None => c.set(Some(target)),
        Some(prev) if prev == target => {}
        Some(_) => c.set(Some(usize::MAX)),
    });
}

fn load_chunk_cached(
    tm: Option<&Rc<crate::tiering::ShardTierManager>>,
    port: u16,
    chunk: &SealedStreamChunk,
) -> Option<Rc<DecodedChunkEntries>> {
    let cached = CHUNK_READ_CACHE.with(|c| {
        let mut cache = c.borrow_mut();
        if let Some(pos) = cache.iter().position(|(p, _)| *p == chunk.ptr) {
            let entry = cache.remove(pos);
            let val = entry.1.clone();
            cache.push(entry);
            Some(val)
        } else {
            None
        }
    });
    if cached.is_some() {
        return cached;
    }

    let chunk_bytes = tm
        .and_then(|t| t.read_ptr_sync(chunk.ptr).ok().map(|(_, p)| p))
        .or_else(|| {
            chunk
                .s3_key
                .as_deref()
                .and_then(|k| crate::s3::get_chunk_from_s3(port, k).ok().flatten())
        })?;
    let decoded = Rc::new(decode_stream_chunk(&chunk_bytes).ok()?);
    CHUNK_READ_CACHE.with(|c| {
        let mut cache = c.borrow_mut();
        if cache.len() >= 4 {
            cache.remove(0);
        }
        cache.push((chunk.ptr, decoded.clone()));
    });
    Some(decoded)
}

// ---------------------------------------------------------------------------
// Per-port topic metadata registry
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct TopicMeta {
    pub partitions: i32,
}

static TOPIC_REGISTRIES: std::sync::OnceLock<RwLock<HashMap<u16, HashMap<String, TopicMeta>>>> =
    std::sync::OnceLock::new();
static TOPICS_GEN: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static TLS_KNOWN_TOPICS: RefCell<(u64, HashMap<(u16, String), i32>)> =
        RefCell::new((0, HashMap::new()));
}

static KAFKA_PORTS: std::sync::OnceLock<RwLock<HashMap<u16, u16>>> = std::sync::OnceLock::new();
static KAFKA_ADVERTISE_HOSTS: std::sync::OnceLock<RwLock<HashMap<u16, String>>> =
    std::sync::OnceLock::new();
static KAFKA_PER_SHARD_PORTS: std::sync::OnceLock<RwLock<HashMap<u16, bool>>> =
    std::sync::OnceLock::new();

pub fn set_kafka_per_shard_ports(base_port: u16, enabled: bool) {
    let map = KAFKA_PER_SHARD_PORTS.get_or_init(|| RwLock::new(HashMap::new()));
    let mut guard = map.write();
    if enabled {
        guard.insert(base_port, true);
    } else {
        guard.remove(&base_port);
    }
}

pub fn is_kafka_per_shard_ports(base_port: u16) -> bool {
    KAFKA_PER_SHARD_PORTS
        .get()
        .and_then(|m| m.read().get(&base_port).copied())
        .unwrap_or(false)
}

pub fn set_kafka_advertise_host(base_port: u16, host: Option<String>) {
    let map = KAFKA_ADVERTISE_HOSTS.get_or_init(|| RwLock::new(HashMap::new()));
    let mut guard = map.write();
    match host {
        Some(h) if !h.is_empty() => {
            guard.insert(base_port, h);
        }
        _ => {
            guard.remove(&base_port);
        }
    }
}

pub fn get_kafka_advertise_host(base_port: u16) -> Option<String> {
    KAFKA_ADVERTISE_HOSTS
        .get()
        .and_then(|m| m.read().get(&base_port).cloned())
}
static STREAM_CHUNK_BYTES: std::sync::OnceLock<RwLock<HashMap<u16, usize>>> =
    std::sync::OnceLock::new();
static STREAM_CHUNK_GEN: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static TLS_STREAM_CHUNK: std::cell::Cell<(u64, u16, usize)> =
        const { std::cell::Cell::new((0, 0, DEFAULT_STREAM_CHUNK_BYTES)) };
    static TLS_STREAM_KEYS: RefCell<HashMap<(String, i32), Bytes>> =
        RefCell::new(HashMap::new());
}
static STREAM_RETENTION_BYTES: std::sync::OnceLock<RwLock<HashMap<u16, usize>>> =
    std::sync::OnceLock::new();
static DURABLE_PUBSUB_PREFIX: std::sync::OnceLock<RwLock<HashMap<u16, String>>> =
    std::sync::OnceLock::new();
static HAS_DURABLE_PUBSUB: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn set_durable_pubsub_prefix(base_port: u16, prefix: Option<String>) {
    let map = DURABLE_PUBSUB_PREFIX.get_or_init(|| RwLock::new(HashMap::new()));
    let mut guard = map.write();
    match prefix {
        Some(p) if !p.is_empty() => {
            guard.insert(base_port, p);
            HAS_DURABLE_PUBSUB.store(true, Ordering::Release);
        }
        _ => {
            guard.remove(&base_port);
            if guard.is_empty() {
                HAS_DURABLE_PUBSUB.store(false, Ordering::Release);
            }
        }
    }
}

/// Fast check (1 relaxed atomic load when disabled) for whether `channel` is a
/// durable Pub/Sub channel that should also persist into chunked NVMe/S3 streams.
#[inline]
pub fn durable_pubsub_stream_key(base_port: u16, channel: &[u8]) -> Option<Bytes> {
    if !HAS_DURABLE_PUBSUB.load(Ordering::Relaxed) {
        return None;
    }
    let ch_str = std::str::from_utf8(channel).ok()?;
    let guard = DURABLE_PUBSUB_PREFIX.get()?.read();
    let prefix = guard.get(&base_port)?;
    if ch_str.starts_with(prefix.as_str()) {
        let mut buf = Vec::with_capacity(17 + ch_str.len());
        buf.extend_from_slice(b"__kafka:pubsub_");
        buf.extend_from_slice(ch_str.as_bytes());
        buf.extend_from_slice(b":0");
        Some(Bytes::from(buf))
    } else {
        None
    }
}

/// Default threshold (256 KB) before sealing an immutable stream chunk to NVMe.
pub const DEFAULT_STREAM_CHUNK_BYTES: usize = 256 * 1024;

pub fn set_stream_chunk_bytes(base_port: u16, bytes: usize) {
    let map = STREAM_CHUNK_BYTES.get_or_init(|| RwLock::new(HashMap::new()));
    map.write().insert(base_port, bytes);
    STREAM_CHUNK_GEN.fetch_add(1, Ordering::Release);
}

#[inline]
pub fn get_stream_chunk_bytes(base_port: u16) -> usize {
    let epoch = STREAM_CHUNK_GEN.load(Ordering::Acquire);
    let cached = TLS_STREAM_CHUNK.get();
    if cached.0 == epoch && cached.1 == base_port {
        return cached.2;
    }
    let val = STREAM_CHUNK_BYTES
        .get()
        .and_then(|m| m.read().get(&base_port).copied())
        .unwrap_or(DEFAULT_STREAM_CHUNK_BYTES);
    TLS_STREAM_CHUNK.set((epoch, base_port, val));
    val
}

/// Sets per-partition sealed-chunk retention limit in bytes (0 = unlimited).
pub fn set_stream_retention_bytes(base_port: u16, bytes: usize) {
    let map = STREAM_RETENTION_BYTES.get_or_init(|| RwLock::new(HashMap::new()));
    map.write().insert(base_port, bytes);
}

pub fn get_stream_retention_bytes(base_port: u16) -> usize {
    STREAM_RETENTION_BYTES
        .get()
        .and_then(|m| m.read().get(&base_port).copied())
        .unwrap_or(0)
}

pub fn set_kafka_port(base_port: u16, kafka_port: Option<u16>) {
    let map = KAFKA_PORTS.get_or_init(|| RwLock::new(HashMap::new()));
    let mut guard = map.write();
    match kafka_port {
        Some(p) if p > 0 => {
            guard.insert(base_port, p);
        }
        _ => {
            guard.remove(&base_port);
        }
    }
}

pub fn get_kafka_port(base_port: u16) -> Option<u16> {
    KAFKA_PORTS
        .get()
        .and_then(|m| m.read().get(&base_port).copied())
}

fn registries() -> &'static RwLock<HashMap<u16, HashMap<String, TopicMeta>>> {
    TOPIC_REGISTRIES.get_or_init(|| RwLock::new(HashMap::new()))
}

pub fn kafka_stream_key(topic: &str, partition: i32) -> Bytes {
    TLS_STREAM_KEYS.with(|cell| {
        let mut cache = cell.borrow_mut();
        if let Some(b) = cache.get(&(topic.to_string(), partition)) {
            return b.clone();
        }
        let b = Bytes::from(format!("__kafka:{}:{}", topic, partition));
        if cache.len() < 256 {
            cache.insert((topic.to_string(), partition), b.clone());
        }
        b
    })
}

pub fn get_or_create_topic(port: u16, topic: &str, default_partitions: i32) -> i32 {
    let epoch = TOPICS_GEN.load(Ordering::Acquire);
    let tls_hit = TLS_KNOWN_TOPICS.with(|cell| {
        let mut st = cell.borrow_mut();
        if st.0 != epoch {
            st.1.clear();
            st.0 = epoch;
            return None;
        }
        st.1.get(&(port, topic.to_string())).copied()
    });
    if let Some(p) = tls_hit
        && p >= default_partitions
    {
        return p;
    }
    {
        let guard = registries().read();
        if let Some(m) = guard.get(&port).and_then(|t| t.get(topic))
            && m.partitions >= default_partitions
        {
            let p = m.partitions;
            TLS_KNOWN_TOPICS.with(|cell| {
                let mut st = cell.borrow_mut();
                if st.1.len() < 256 {
                    st.1.insert((port, topic.to_string()), p);
                }
            });
            return p;
        }
    }
    let mut guard = registries().write();
    let entry = guard.entry(port).or_default();
    let meta = entry.entry(topic.to_string()).or_insert(TopicMeta {
        partitions: default_partitions.max(1),
    });
    if default_partitions > meta.partitions {
        meta.partitions = default_partitions;
    }
    let p = meta.partitions;
    TOPICS_GEN.fetch_add(1, Ordering::Release);
    p
}

pub fn create_topic(port: u16, topic: &str, partitions: i32) -> Result<(), i16> {
    if partitions <= 0 {
        return Err(ERR_INVALID_PARTITIONS);
    }
    let mut guard = registries().write();
    let entry = guard.entry(port).or_default();
    if entry.contains_key(topic) {
        return Err(ERR_TOPIC_ALREADY_EXISTS);
    }
    entry.insert(topic.to_string(), TopicMeta { partitions });
    TOPICS_GEN.fetch_add(1, Ordering::Release);
    Ok(())
}

pub fn delete_topic(port: u16, topic: &str) -> Result<i32, i16> {
    let mut guard = registries().write();
    let Some(entry) = guard.get_mut(&port) else {
        return Err(ERR_UNKNOWN_TOPIC_OR_PARTITION);
    };
    match entry.remove(topic) {
        Some(meta) => {
            log::clear_topic_compacted(port, topic);
            TOPICS_GEN.fetch_add(1, Ordering::Release);
            Ok(meta.partitions)
        }
        None => Err(ERR_UNKNOWN_TOPIC_OR_PARTITION),
    }
}

pub fn list_topics(port: u16) -> Vec<(String, i32)> {
    let guard = registries().read();
    let Some(entry) = guard.get(&port) else {
        return Vec::new();
    };
    let mut out: Vec<(String, i32)> = entry
        .iter()
        .map(|(k, v)| (k.clone(), v.partitions))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

pub fn get_topic_partitions(port: u16, topic: &str) -> Option<i32> {
    let guard = registries().read();
    guard
        .get(&port)
        .and_then(|m| m.get(topic))
        .map(|t| t.partitions)
}

// ---------------------------------------------------------------------------
// Per-shard storage operations (backed by RudisStream)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct KafkaProduceOutcome {
    pub base_offset: i64,
    pub log_append_time_ms: i64,
    pub log_start_offset: i64,
}

#[derive(Debug, Clone)]
pub struct KafkaFetchOutcome {
    pub records: Vec<KafkaRecord>,
    pub high_watermark: i64,
    pub log_start_offset: i64,
}

#[derive(Debug, Clone)]
pub struct KafkaRawFetchOutcome {
    pub raw_batches: Vec<u8>,
    pub high_watermark: i64,
    pub log_start_offset: i64,
}

#[derive(Debug, Clone)]
pub struct KafkaOffsetsOutcome {
    pub earliest_offset: i64,
    pub latest_offset: i64,
    /// When `ListOffsets` requests a specific timestamp (`>= 0`), `resolved_offset`
    /// holds the O(log N) binary-searched offset and `resolved_timestamp` its batch timestamp.
    pub resolved_timestamp: i64,
    pub resolved_offset: Option<i64>,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn entry_fields_to_record(offset: i64, id: StreamId, fields: &[(Bytes, Bytes)]) -> KafkaRecord {
    let mut key = None;
    let mut value = None;
    let mut ts = if id.ms > 0 { id.ms as i64 } else { 0 };
    for (fk, fv) in fields {
        match fk.as_ref() {
            b"key" => key = Some(fv.clone()),
            b"value" => value = Some(fv.clone()),
            b"ts" => {
                if let Ok(s) = std::str::from_utf8(fv)
                    && let Ok(parsed) = s.parse::<i64>()
                {
                    ts = parsed;
                }
            }
            _ => {}
        }
    }
    // Fallback for Redis-originated streams with arbitrary field names.
    if value.is_none() && !fields.is_empty() && fields[0].0.as_ref() != b"key" {
        value = Some(fields[0].1.clone());
    }
    KafkaRecord {
        offset,
        timestamp_ms: ts,
        key,
        value,
    }
}

/// Chunk drained from a stream's active RAM tail, ready to be stashed to NVMe.
#[derive(Debug)]
pub struct PendingChunkSeal {
    pub first_id: StreamId,
    pub last_id: StreamId,
    pub first_offset: u64,
    pub count: usize,
    pub raw_bytes: usize,
    pub payload: Vec<u8>,
}

/// Appends a batch of Kafka records to a partition's `RudisStream` on its owning shard.
/// If the active in-memory tail exceeds `stream_chunk_bytes` and NVMe tiering is open,
/// drains the oldest entries into a `PendingChunkSeal` for async `O_DIRECT` offload.
pub fn produce_on_shard(
    db: &mut ShardDb,
    key: &Bytes,
    records: Vec<KafkaRecord>,
    base_port: u16,
) -> Result<(KafkaProduceOutcome, Option<PendingChunkSeal>), String> {
    let append_ts = now_ms();
    if records.is_empty() {
        let offsets = list_offsets_on_shard(db, key, -1)?;
        return Ok((
            KafkaProduceOutcome {
                base_offset: offsets.latest_offset,
                log_append_time_ms: append_ts,
                log_start_offset: offsets.earliest_offset,
            },
            None,
        ));
    }

    let has_tier = db.tier_manager.is_some();
    let chunk_threshold = get_stream_chunk_bytes(base_port);

    let stream = db
        .table
        .get_or_create_stream_mut(key)
        .map_err(|e| e.to_string())?;

    let base_offset = stream.entries_added as i64;
    let log_start_offset = stream
        .sealed_chunks
        .first()
        .map(|c| c.first_offset as i64)
        .or_else(|| {
            stream.entries.keys().next().map(|id| {
                if id.ms == 0 {
                    id.seq.saturating_sub(1) as i64
                } else {
                    0
                }
            })
        })
        .unwrap_or(base_offset);

    let mut added_bytes = 0usize;
    let default_ts_bytes = Bytes::from(append_ts.to_string());
    let mut cached_ts: (i64, Bytes) = (append_ts, default_ts_bytes);
    for (i, rec) in records.into_iter().enumerate() {
        let offset = (base_offset + i as i64) as u64;
        let id = if stream.last_id.ms == 0 {
            StreamId {
                ms: 0,
                seq: offset + 1,
            }
        } else {
            StreamId {
                ms: stream.last_id.ms,
                seq: stream.last_id.seq.saturating_add(1),
            }
        };
        let ts = if rec.timestamp_ms > 0 {
            rec.timestamp_ms
        } else {
            append_ts
        };
        let ts_bytes = if ts == cached_ts.0 {
            cached_ts.1.clone()
        } else {
            let b = Bytes::from(ts.to_string());
            cached_ts = (ts, b.clone());
            b
        };
        let mut fields = Vec::with_capacity(3);
        if let Some(k) = rec.key {
            added_bytes += 3 + k.len();
            fields.push((Bytes::from_static(b"key"), k));
        }
        if let Some(v) = rec.value {
            added_bytes += 5 + v.len();
            fields.push((Bytes::from_static(b"value"), v));
        }
        added_bytes += 2 + ts_bytes.len();
        fields.push((Bytes::from_static(b"ts"), ts_bytes));

        stream.entries.insert(id, fields);
        stream.last_id = id;
        stream.entries_added += 1;
        added_bytes += 48;
    }

    stream.active_bytes += added_bytes;

    // Seal oldest entries into an immutable NVMe chunk when active tail exceeds threshold.
    let pending = if has_tier
        && chunk_threshold > 0
        && stream.active_bytes >= chunk_threshold
        && stream.entries.len() > 1
    {
        let keep_tail = (stream.entries.len() / 4).clamp(1, 8);
        let drain_count = stream.entries.len() - keep_tail;
        let mut drained = Vec::with_capacity(drain_count);
        for _ in 0..drain_count {
            if let Some((id, fields)) = stream.entries.pop_first() {
                drained.push((id, fields));
            }
        }
        if !drained.is_empty() {
            let first_id = drained.first().unwrap().0;
            let last_id = drained.last().unwrap().0;
            let first_offset = if first_id.ms == 0 {
                first_id.seq.saturating_sub(1)
            } else {
                stream.sealed_entries_count as u64
            };
            let payload = encode_stream_chunk(&drained);
            let raw_bytes = payload.len();
            let count = drained.len();
            stream.active_bytes = stream.active_bytes.saturating_sub(raw_bytes);
            Some(PendingChunkSeal {
                first_id,
                last_id,
                first_offset,
                count,
                raw_bytes,
                payload,
            })
        } else {
            None
        }
    } else {
        None
    };

    crate::connection::notify_stream_or_defer(db, key);

    Ok((
        KafkaProduceOutcome {
            base_offset,
            log_append_time_ms: append_ts,
            log_start_offset,
        },
        pending,
    ))
}

/// Async shard helper: appends Kafka records and, if a chunk was sealed,
/// offloads it to `ShardTierManager` (`io_uring` `O_DIRECT`) without blocking the shard.
pub async fn produce_and_seal_async(
    db_cell: &Rc<RefCell<ShardDb>>,
    key: &Bytes,
    records: Vec<KafkaRecord>,
    base_port: u16,
) -> Result<KafkaProduceOutcome, String> {
    let (outcome, pending, tm) = {
        let mut db = db_cell.borrow_mut();
        db.select_db(0);
        let (outcome, pending) = produce_on_shard(&mut db, key, records, base_port)?;
        let tm = db.tier_manager.clone();
        (outcome, pending, tm)
    };

    if let (Some(chunk), Some(tm)) = (pending, tm) {
        let chunk_key = Bytes::from(format!(
            "{}:chunk:{}",
            String::from_utf8_lossy(key),
            chunk.first_offset
        ));
        match tm
            .stash_record(&chunk_key, &chunk.payload, TIER_TYPE_STREAM_CHUNK)
            .await
        {
            Ok(ptr) => {
                // If S3 object storage is configured for this port, also archive the
                // immutable chunk asynchronously without blocking this shard.
                let s3_key = crate::s3::enqueue_chunk_upload(
                    base_port,
                    &String::from_utf8_lossy(key),
                    chunk.first_offset,
                    chunk.payload,
                );
                let mut db = db_cell.borrow_mut();
                db.select_db(0);
                if let Ok(Some(_)) = db.table.get_stream(key)
                    && let Ok(stream) = db.table.get_or_create_stream_mut(key)
                {
                    let sealed = SealedStreamChunk {
                        first_id: chunk.first_id,
                        last_id: chunk.last_id,
                        first_offset: chunk.first_offset,
                        count: chunk.count,
                        raw_bytes: chunk.raw_bytes,
                        ptr,
                        s3_key,
                    };
                    stream.sealed_chunks.push(sealed);
                    stream.sealed_entries_count += chunk.count;

                    // Enforce per-partition retention_bytes GC across NVMe + S3.
                    let retention = get_stream_retention_bytes(base_port);
                    if retention > 0 {
                        let mut total_sealed: usize =
                            stream.sealed_chunks.iter().map(|c| c.raw_bytes).sum();
                        while total_sealed > retention && stream.sealed_chunks.len() > 1 {
                            let old = stream.sealed_chunks.remove(0);
                            total_sealed = total_sealed.saturating_sub(old.raw_bytes);
                            stream.sealed_entries_count =
                                stream.sealed_entries_count.saturating_sub(old.count);
                            tm.on_key_deleted(old.ptr);
                            if let Some(s3k) = old.s3_key {
                                crate::s3::enqueue_chunk_delete(base_port, s3k);
                            }
                        }
                    }
                }
            }
            Err(e) => {
                // On transient NVMe error, restore entries back into RAM so zero data is lost.
                if let Ok(restored) = decode_stream_chunk(&chunk.payload) {
                    let mut db = db_cell.borrow_mut();
                    db.select_db(0);
                    if let Ok(stream) = db.table.get_or_create_stream_mut(key) {
                        for (id, fields) in restored {
                            stream.entries.insert(id, fields);
                        }
                        stream.active_bytes += chunk.raw_bytes;
                    }
                }
                crate::log_warning!("Stream chunk NVMe seal failed (kept in RAM): {}", e);
            }
        }
    }

    Ok(outcome)
}

/// Reads Kafka records starting at `fetch_offset` up to `max_bytes` from a partition's stream,
/// transparently spanning sealed NVMe-tiered cold chunks and the active in-memory tail.
pub fn fetch_on_shard(
    db: &mut ShardDb,
    key: &Bytes,
    fetch_offset: u64,
    max_bytes: usize,
) -> Result<KafkaFetchOutcome, String> {
    let tm = db.tier_manager.clone();
    let Some(stream) = db.table.get_stream(key).map_err(|e| e.to_string())? else {
        return Ok(KafkaFetchOutcome {
            records: Vec::new(),
            high_watermark: 0,
            log_start_offset: 0,
        });
    };

    let high_watermark = stream.entries_added as i64;
    let log_start_offset = stream
        .sealed_chunks
        .first()
        .map(|c| c.first_offset as i64)
        .or_else(|| {
            stream.entries.keys().next().map(|id| {
                if id.ms == 0 {
                    id.seq.saturating_sub(1) as i64
                } else {
                    0
                }
            })
        })
        .unwrap_or(high_watermark);

    let budget = max_bytes.max(1024);
    let mut records = Vec::new();
    let mut approx_bytes = 0usize;
    let mut hit_budget = false;

    // 1. Read any overlapping sealed cold chunks from NVMe (with S3 fallback).
    if !stream.sealed_chunks.is_empty() {
        let start_chunk = stream
            .sealed_chunks
            .partition_point(|c| c.first_offset + c.count as u64 <= fetch_offset);
        for chunk in &stream.sealed_chunks[start_chunk..] {
            if let Some(entries) = load_chunk_cached(tm.as_ref(), db.port, chunk) {
                for (i, (id, fields)) in entries.iter().enumerate() {
                    let offset = if id.ms == 0 {
                        id.seq.saturating_sub(1)
                    } else {
                        chunk.first_offset + i as u64
                    };
                    if offset < fetch_offset {
                        continue;
                    }
                    let rec = entry_fields_to_record(offset as i64, *id, fields);
                    let rec_size = 32
                        + rec.key.as_ref().map(|k| k.len()).unwrap_or(0)
                        + rec.value.as_ref().map(|v| v.len()).unwrap_or(0);
                    if !records.is_empty() && approx_bytes + rec_size > budget {
                        hit_budget = true;
                        break;
                    }
                    approx_bytes += rec_size;
                    records.push(rec);
                }
            }
            if hit_budget {
                break;
            }
        }
    }

    // 2. Continue reading from the active in-memory tail if budget remains.
    if !hit_budget {
        let next_wanted = records
            .last()
            .map(|r| (r.offset + 1) as u64)
            .unwrap_or(fetch_offset);
        if stream.last_id.ms == 0 {
            let start_id = StreamId {
                ms: 0,
                seq: next_wanted.saturating_add(1),
            };
            for (&id, fields) in stream.entries.range(start_id..) {
                let offset = id.seq.saturating_sub(1) as i64;
                let rec = entry_fields_to_record(offset, id, fields);
                let rec_size = 32
                    + rec.key.as_ref().map(|k| k.len()).unwrap_or(0)
                    + rec.value.as_ref().map(|v| v.len()).unwrap_or(0);
                if !records.is_empty() && approx_bytes + rec_size > budget {
                    break;
                }
                approx_bytes += rec_size;
                records.push(rec);
            }
        } else {
            let mem_base = stream.sealed_entries_count as u64;
            for (idx, (&id, fields)) in stream.entries.iter().enumerate() {
                let offset = mem_base + idx as u64;
                if offset < next_wanted {
                    continue;
                }
                let rec = entry_fields_to_record(offset as i64, id, fields);
                let rec_size = 32
                    + rec.key.as_ref().map(|k| k.len()).unwrap_or(0)
                    + rec.value.as_ref().map(|v| v.len()).unwrap_or(0);
                if !records.is_empty() && approx_bytes + rec_size > budget {
                    break;
                }
                approx_bytes += rec_size;
                records.push(rec);
            }
        }
    }

    Ok(KafkaFetchOutcome {
        records,
        high_watermark,
        log_start_offset,
    })
}

/// Fast-path raw RecordBatch v2 Produce: validates CRC32C once with SSE4.2,
/// patches `base_offset` in-place, optionally persists to per-shard WAL,
/// wakes `BlockHub` long-poll consumers, propagates to connected replicas
/// (zero overhead when no replicas are attached), and seals cold segments to NVMe/S3.
pub async fn produce_raw_and_seal_async(
    db_cell: &Rc<RefCell<ShardDb>>,
    shard_id: usize,
    key: &Bytes,
    raw_batch: Bytes,
    base_port: u16,
) -> Result<KafkaProduceOutcome, i16> {
    // If this key already exists as a Redis Stream (e.g. XADD / Durable Pub/Sub),
    // preserve full interoperability by appending through the RudisStream path.
    let is_existing_stream = {
        let mut db = db_cell.borrow_mut();
        db.select_db(0);
        matches!(db.table.get_stream(key), Ok(Some(_)))
    };
    if is_existing_stream {
        let records = decode_record_batches_zero_copy(&raw_batch, Some(&raw_batch))?;
        return produce_and_seal_async(db_cell, key, records, base_port)
            .await
            .map_err(|_| ERR_INVALID_REQUEST);
    }

    let append_ts = now_ms();
    let (has_tier, tm) = {
        let db = db_cell.borrow();
        (db.tier_manager.is_some(), db.tier_manager.clone())
    };

    let has_replicas = crate::replication::has_connected_replicas(base_port);
    let repl_copy = if has_replicas {
        Some(raw_batch.clone())
    } else {
        None
    };

    let (base_offset, log_start_offset, pending) =
        log::produce_raw_on_shard(base_port, shard_id, key, raw_batch, has_tier)?;

    // Wake any Kafka Fetch / Redis XREAD waiters registered on this partition key.
    {
        let mut db = db_cell.borrow_mut();
        crate::connection::notify_stream_or_defer(&mut db, key);
    }

    // Replicate to connected replicas as standard Redis `XADD` commands (zero cost
    // when no replicas are connected).
    if let Some(raw_for_repl) = repl_copy
        && let Ok(records) = decode_record_batches_zero_copy(&raw_for_repl, Some(&raw_for_repl))
    {
        let mut resp = Vec::with_capacity(256);
        for (i, rec) in records.into_iter().enumerate() {
            let off = (base_offset as u64).saturating_add(i as u64);
            let id_str = format!("0-{}", off + 1);
            let ts_str = if rec.timestamp_ms > 0 {
                rec.timestamp_ms.to_string()
            } else {
                append_ts.to_string()
            };
            let mut argc = 5usize; // XADD key id ts <ts>
            if rec.key.is_some() {
                argc += 2;
            }
            if rec.value.is_some() {
                argc += 2;
            }
            resp.clear();
            let push_bulk = |buf: &mut Vec<u8>, b: &[u8]| {
                use std::io::Write;
                let _ = write!(buf, "${}\r\n", b.len());
                buf.extend_from_slice(b);
                buf.extend_from_slice(b"\r\n");
            };
            {
                use std::io::Write;
                let _ = write!(resp, "*{}\r\n", argc);
            }
            push_bulk(&mut resp, b"XADD");
            push_bulk(&mut resp, key);
            push_bulk(&mut resp, id_str.as_bytes());
            if let Some(ref k) = rec.key {
                push_bulk(&mut resp, b"key");
                push_bulk(&mut resp, k);
            }
            if let Some(ref v) = rec.value {
                push_bulk(&mut resp, b"value");
                push_bulk(&mut resp, v);
            }
            push_bulk(&mut resp, b"ts");
            push_bulk(&mut resp, ts_str.as_bytes());
            crate::replication::propagate_bytes(base_port, &resp);
        }
    }

    if let (Some(seal), Some(tm)) = (pending, tm) {
        log::finish_raw_seal_async(base_port, key, seal, &tm).await;
    }

    Ok(KafkaProduceOutcome {
        base_offset,
        log_append_time_ms: append_ts,
        log_start_offset,
    })
}

/// Fast-path zero-deserialization Fetch: serves raw RecordBatch v2 bytes directly
/// from `KafkaPartitionLog` (RAM tail + 16 MiB raw NVMe/S3 cache), falling back
/// to `RudisStream` encoding for Redis-originated `XADD` / Durable Pub/Sub streams.
pub fn fetch_raw_or_stream_on_shard(
    db: &mut ShardDb,
    key: &Bytes,
    fetch_offset: u64,
    max_bytes: usize,
) -> Result<KafkaRawFetchOutcome, String> {
    if let Some((raw_batches, high_watermark, log_start_offset)) = log::fetch_raw_on_shard(
        db.port,
        db.shard_id,
        key,
        fetch_offset,
        max_bytes,
        db.tier_manager.as_ref(),
    ) {
        return Ok(KafkaRawFetchOutcome {
            raw_batches,
            high_watermark,
            log_start_offset,
        });
    }
    let outcome = fetch_on_shard(db, key, fetch_offset, max_bytes)?;
    let raw_batches = encode_record_batch(&outcome.records);
    Ok(KafkaRawFetchOutcome {
        raw_batches,
        high_watermark: outcome.high_watermark,
        log_start_offset: outcome.log_start_offset,
    })
}

/// Returns `(earliest_offset, latest_offset)` plus optional O(log N) timestamp lookup.
pub fn list_offsets_on_shard(
    db: &mut ShardDb,
    key: &Bytes,
    timestamp_ms: i64,
) -> Result<KafkaOffsetsOutcome, String> {
    if let Some((earliest_offset, latest_offset)) = log::list_raw_offsets_on_shard(db.port, key) {
        let (resolved_timestamp, resolved_offset) = if timestamp_ms >= 0 {
            if let Some((ts, off)) =
                log::find_offset_by_timestamp_on_shard(db.port, key, timestamp_ms)
            {
                (ts, Some(off))
            } else {
                (-1, Some(latest_offset))
            }
        } else {
            (-1, None)
        };
        return Ok(KafkaOffsetsOutcome {
            earliest_offset,
            latest_offset,
            resolved_timestamp,
            resolved_offset,
        });
    }
    let Some(stream) = db.table.get_stream(key).map_err(|e| e.to_string())? else {
        return Ok(KafkaOffsetsOutcome {
            earliest_offset: 0,
            latest_offset: 0,
            resolved_timestamp: -1,
            resolved_offset: None,
        });
    };
    let latest_offset = stream.entries_added as i64;
    let earliest_offset = stream
        .sealed_chunks
        .first()
        .map(|c| c.first_offset as i64)
        .or_else(|| {
            stream.entries.keys().next().map(|id| {
                if id.ms == 0 {
                    id.seq.saturating_sub(1) as i64
                } else {
                    0
                }
            })
        })
        .unwrap_or(latest_offset);
    Ok(KafkaOffsetsOutcome {
        earliest_offset,
        latest_offset,
        resolved_timestamp: -1,
        resolved_offset: None,
    })
}

// ---------------------------------------------------------------------------
// Connection loop & API dispatch
// ---------------------------------------------------------------------------

pub async fn handle_kafka_connection(
    mut stream: monoio::net::TcpStream,
    router: Rc<Router>,
    peer_addr: SocketAddr,
    kafka_port: u16,
) {
    let _ = stream.set_nodelay(true);
    let advertise_host = get_kafka_advertise_host(router.base_port()).unwrap_or_else(|| {
        stream
            .local_addr()
            .map(|a| a.ip().to_string())
            .unwrap_or_else(|_| match peer_addr {
                SocketAddr::V4(_) => "127.0.0.1".to_string(),
                SocketAddr::V6(_) => "::1".to_string(),
            })
    });

    let mut len_buf = vec![0u8; 4];
    // P2-1: Reusable per-connection read buffer to eliminate per-frame heap allocation on Fetch/control APIs.
    let mut read_buf = Vec::with_capacity(4096);
    // P2-2: Single-port sticky connection migration (`(remote_shard, consecutive_hits)`).
    let allow_sticky_migrate =
        !is_kafka_per_shard_ports(router.base_port()) && router.num_shards > 1;
    let mut sticky_remote: Option<(usize, u8)> = None;

    loop {
        if crate::shutdown::is_shutting_down() {
            break;
        }
        let (res, lb) = stream.read_exact(len_buf).await;
        len_buf = lb;
        if res.is_err() {
            break;
        }
        let frame_len = i32::from_be_bytes([len_buf[0], len_buf[1], len_buf[2], len_buf[3]]);
        if frame_len <= 0 || (frame_len as usize) > MAX_KAFKA_FRAME_SIZE {
            break;
        }
        let flen = frame_len as usize;
        // `monoio::read_exact` reads up to `bytes_total()` (= capacity for Vec<u8>).
        // Slicing `0..flen` bounds the read to exact `flen` bytes while reusing the allocation
        // without even zero-initializing the buffer!
        if read_buf.capacity() < flen {
            read_buf = Vec::with_capacity(flen);
        }
        read_buf.clear();
        let (res, slice) = stream.read_exact(read_buf.slice_mut(0..flen)).await;
        read_buf = slice.into_inner();
        if res.is_err() {
            break;
        }

        LAST_KAFKA_FRAME_SHARD.with(|c| c.set(None));
        let dispatch_res =
            if flen >= 2 && i16::from_be_bytes([read_buf[0], read_buf[1]]) == API_PRODUCE {
                let frame_bytes =
                    Bytes::from(std::mem::replace(&mut read_buf, Vec::with_capacity(4096)));
                dispatch_produce_frame(frame_bytes, &router).await
            } else {
                dispatch_non_produce_frame(&read_buf[..flen], &router, &advertise_host, kafka_port)
                    .await
            };
        let target_hint = LAST_KAFKA_FRAME_SHARD.with(|c| c.get());

        // Prevent a single oversized frame from pinning a large buffer forever.
        if read_buf.capacity() > 256 * 1024 {
            read_buf = Vec::with_capacity(4096);
        }

        match dispatch_res {
            Ok(Some(resp)) => {
                let (wres, _) = stream.write_all(resp).await;
                if wres.is_err() {
                    break;
                }
            }
            Ok(None) => {
                // acks == 0 Produce: Kafka spec sends no response.
            }
            Err(_) => {
                break;
            }
        }

        #[cfg(unix)]
        if allow_sticky_migrate && let Some(target_shard) = target_hint {
            if target_shard != usize::MAX && target_shard != router.shard_id {
                let next_streak = match sticky_remote {
                    Some((prev, s)) if prev == target_shard => s.saturating_add(1),
                    _ => 1,
                };
                if next_streak >= 3 {
                    let fd = std::os::unix::io::IntoRawFd::into_raw_fd(stream);
                    let handed = router.senders[target_shard]
                        .send(crate::shard::ShardMessage::AdoptKafkaConnection {
                            fd,
                            peer: peer_addr,
                            kafka_port,
                        })
                        .is_ok();
                    if !handed {
                        // SAFETY: Hand-off failed, so we still own `fd` and close it once.
                        unsafe { libc::close(fd) };
                    }
                    return;
                }
                sticky_remote = Some((target_shard, next_streak));
            } else {
                sticky_remote = None;
            }
        }
    }
}

async fn dispatch_produce_frame(frame: Bytes, router: &Router) -> Result<Option<Vec<u8>>, String> {
    let (hdr, body_offset) = {
        let mut r = KafkaReader::new(&frame);
        let hdr = RequestHeader::decode(&mut r)?;
        (hdr, frame.len() - r.remaining())
    };
    handle_produce(&hdr, body_offset, frame, router).await
}

async fn dispatch_non_produce_frame(
    frame: &[u8],
    router: &Router,
    advertise_host: &str,
    kafka_port: u16,
) -> Result<Option<Vec<u8>>, String> {
    let (hdr, body_offset) = {
        let mut r = KafkaReader::new(frame);
        let hdr = RequestHeader::decode(&mut r)?;
        (hdr, frame.len() - r.remaining())
    };
    let mut r = KafkaReader::new(&frame[body_offset..]);
    match hdr.api_key {
        API_API_VERSIONS => Ok(Some(handle_api_versions(&hdr))),
        API_METADATA => Ok(Some(handle_metadata(
            &hdr,
            &mut r,
            router,
            advertise_host,
            kafka_port,
        )?)),
        API_FETCH => Ok(Some(handle_fetch(&hdr, &mut r, router).await?)),
        API_LIST_OFFSETS => Ok(Some(handle_list_offsets(&hdr, &mut r, router).await?)),
        API_FIND_COORDINATOR => Ok(Some(handle_find_coordinator(
            &hdr,
            &mut r,
            advertise_host,
            kafka_port,
        )?)),
        API_JOIN_GROUP => Ok(Some(handle_join_group(&hdr, &mut r, router.base_port())?)),
        API_SYNC_GROUP => Ok(Some(handle_sync_group(&hdr, &mut r, router.base_port())?)),
        API_HEARTBEAT => Ok(Some(handle_heartbeat(&hdr, &mut r, router.base_port())?)),
        API_LEAVE_GROUP => Ok(Some(handle_leave_group(&hdr, &mut r, router.base_port())?)),
        API_OFFSET_COMMIT => Ok(Some(handle_offset_commit(&hdr, &mut r, router).await?)),
        API_OFFSET_FETCH => Ok(Some(handle_offset_fetch(&hdr, &mut r, router).await?)),
        API_CREATE_TOPICS => Ok(Some(handle_create_topics(
            &hdr,
            &mut r,
            router.base_port(),
        )?)),
        API_DELETE_TOPICS => Ok(Some(handle_delete_topics(&hdr, &mut r, router).await?)),
        API_INIT_PRODUCER_ID => Ok(Some(handle_init_producer_id(&hdr, &mut r, router)?)),
        API_ADD_PARTITIONS_TO_TXN => Ok(Some(handle_add_partitions_to_txn(
            &hdr,
            &mut r,
            router.base_port(),
        )?)),
        API_ADD_OFFSETS_TO_TXN => Ok(Some(handle_add_offsets_to_txn(
            &hdr,
            &mut r,
            router.base_port(),
        )?)),
        API_END_TXN => Ok(Some(handle_end_txn(&hdr, &mut r, router).await?)),
        API_TXN_OFFSET_COMMIT => Ok(Some(handle_txn_offset_commit(
            &hdr,
            &mut r,
            router.base_port(),
        )?)),
        API_CONSUMER_GROUP_HEARTBEAT => Ok(Some(handle_consumer_group_heartbeat(
            &hdr,
            &mut r,
            router.base_port(),
        )?)),
        _ => {
            // Return minimal unsupported error frame for unknown API keys.
            let mut w = KafkaWriter::with_capacity(16);
            write_response_header(&mut w, hdr.api_key, hdr.api_version, hdr.correlation_id);
            w.write_i16(ERR_UNSUPPORTED_VERSION);
            Ok(Some(w.into_framed()))
        }
    }
}

// ---------------------------------------------------------------------------
// 1. ApiVersions (18) v0..=v3
// ---------------------------------------------------------------------------

/// Allocates a framed `KafkaWriter`, writes the response header, and writes
/// `throttle_time_ms = 0` when `hdr.api_version >= throttle_from_ver`.
fn begin_kafka_response(
    api_key: i16,
    hdr: &RequestHeader,
    cap: usize,
    throttle_from_ver: i16,
) -> (KafkaWriter, bool) {
    let v = hdr.api_version;
    let flex = is_flexible(api_key, v);
    let mut w = KafkaWriter::new_framed(cap);
    write_response_header(&mut w, api_key, v, hdr.correlation_id);
    if v >= throttle_from_ver {
        w.write_i32(0); // throttle_time_ms
    }
    (w, flex)
}

#[inline]
fn finish_kafka_response(mut w: KafkaWriter, flex: bool) -> Vec<u8> {
    w.write_empty_tagged_fields(flex);
    w.finish_framed()
}

// ---------------------------------------------------------------------------
// Transaction Coordinator State (Kafka Exactly-Once Semantics / EOS)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxnStatus {
    Empty,
    Ongoing,
    Committed,
    Aborted,
}

#[derive(Debug, Clone)]
struct TxnState {
    producer_id: i64,
    producer_epoch: i16,
    state: TxnStatus,
    partitions: BTreeSet<(String, i32)>,
    /// Staged `(group_id, topic, partition, offset)` commits from `TxnOffsetCommit`,
    /// written atomically to Rudis KV on `EndTxn(committed=true)` or discarded on abort.
    pending_offsets: Vec<(String, String, i32, i64)>,
}

static TXN_COORDINATOR: std::sync::OnceLock<RwLock<HashMap<(u16, String), TxnState>>> =
    std::sync::OnceLock::new();

fn txn_coordinator() -> &'static RwLock<HashMap<(u16, String), TxnState>> {
    TXN_COORDINATOR.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Validates a transactional batch's `(producer_id, producer_epoch)` against `TXN_COORDINATOR`.
/// Rejects with `ERR_INVALID_PRODUCER_EPOCH` if `transactional_id` does not match the registered
/// `(producer_id, producer_epoch)` or if `producer_id` is registered with a higher epoch (zombie fencing).
pub(crate) fn validate_txn_producer_epoch(
    base_port: u16,
    transactional_id: Option<&str>,
    producer_id: i64,
    producer_epoch: i16,
) -> Result<(), i16> {
    let Some(map_lock) = TXN_COORDINATOR.get() else {
        return if transactional_id.is_some() {
            Err(ERR_INVALID_PRODUCER_EPOCH)
        } else {
            Ok(())
        };
    };
    let map = map_lock.read();
    if let Some(tid) = transactional_id {
        match map.get(&(base_port, tid.to_string())) {
            Some(entry)
                if entry.producer_id == producer_id && entry.producer_epoch == producer_epoch =>
            {
                return Ok(());
            }
            _ => return Err(ERR_INVALID_PRODUCER_EPOCH),
        }
    }
    for ((port, _), entry) in map.iter() {
        if *port == base_port
            && entry.producer_id == producer_id
            && entry.producer_epoch > producer_epoch
        {
            return Err(ERR_INVALID_PRODUCER_EPOCH);
        }
    }
    Ok(())
}

/// Scans concatenated RecordBatch v2 frames and validates any transactional batch
/// (`attributes & 0x0010 != 0`) against `TXN_COORDINATOR`.
fn validate_txn_batch_frames(
    base_port: u16,
    transactional_id: Option<&str>,
    raw_batch: &[u8],
) -> Result<(), i16> {
    let mut pos = 0usize;
    while pos + 61 <= raw_batch.len() {
        let blen_i32 = i32::from_be_bytes(raw_batch[pos + 8..pos + 12].try_into().unwrap());
        if blen_i32 < 49 {
            break;
        }
        let Some(frame_end) = pos
            .checked_add(12)
            .and_then(|v| v.checked_add(blen_i32 as usize))
        else {
            break;
        };
        if frame_end > raw_batch.len() {
            break;
        }
        let attrs = i16::from_be_bytes(raw_batch[pos + 21..pos + 23].try_into().unwrap());
        if (attrs & 0x0010) != 0 {
            let pid = i64::from_be_bytes(raw_batch[pos + 43..pos + 51].try_into().unwrap());
            let epoch = i16::from_be_bytes(raw_batch[pos + 51..pos + 53].try_into().unwrap());
            validate_txn_producer_epoch(base_port, transactional_id, pid, epoch)?;
        }
        pos = frame_end;
    }
    Ok(())
}

fn handle_init_producer_id(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    router: &Router,
) -> Result<Vec<u8>, String> {
    let base_port = router.base_port();
    let v = hdr.api_version;
    let flex = is_flexible(API_INIT_PRODUCER_ID, v);

    let transactional_id = if r.remaining() > 0 {
        r.read_nullable_string(flex)?
    } else {
        None
    };
    if r.remaining() >= 4 {
        let _transaction_timeout_ms = r.read_i32()?;
    }
    if v >= 3 && r.remaining() >= 10 {
        let _req_pid = r.read_i64()?;
        let _req_epoch = r.read_i16()?;
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let (pid, epoch, stale_abort) = match transactional_id {
        Some(tid) => {
            let mut map = txn_coordinator().write();
            if let Some(entry) = map.get_mut(&(base_port, tid.clone())) {
                let old_pid = entry.producer_id;
                let old_epoch = entry.producer_epoch;
                let had_ongoing = entry.state == TxnStatus::Ongoing;
                if entry.producer_epoch == i16::MAX {
                    entry.producer_id = NEXT_PRODUCER_ID.fetch_add(1, Ordering::Relaxed);
                    entry.producer_epoch = 0;
                } else {
                    entry.producer_epoch += 1;
                }
                entry.partitions.clear();
                entry.pending_offsets.clear();
                entry.state = TxnStatus::Empty;
                (
                    entry.producer_id,
                    entry.producer_epoch,
                    if had_ongoing {
                        Some((old_pid, old_epoch))
                    } else {
                        None
                    },
                )
            } else {
                let new_pid = NEXT_PRODUCER_ID.fetch_add(1, Ordering::Relaxed);
                map.insert(
                    (base_port, tid),
                    TxnState {
                        producer_id: new_pid,
                        producer_epoch: 0,
                        state: TxnStatus::Empty,
                        partitions: BTreeSet::new(),
                        pending_offsets: Vec::new(),
                    },
                );
                (new_pid, 0, None)
            }
        }
        None => (NEXT_PRODUCER_ID.fetch_add(1, Ordering::Relaxed), 0, None),
    };

    if let Some((old_pid, old_epoch)) = stale_abort {
        let affected = log::finalize_txn_batches(base_port, old_pid, old_epoch, false);
        if log::get_kafka_wal_sync(base_port) != log::KafkaWalSync::None {
            for key in &affected {
                let target_shard = router.target_shard(key);
                log::append_shard_wal_txn_marker(
                    base_port,
                    target_shard,
                    key,
                    old_pid,
                    old_epoch,
                    false,
                );
            }
        }
    }

    let (mut w, flex) = begin_kafka_response(API_INIT_PRODUCER_ID, hdr, 32, 0);
    w.write_i16(ERR_NONE); // error_code
    w.write_i64(pid); // producer_id
    w.write_i16(epoch); // producer_epoch
    Ok(finish_kafka_response(w, flex))
}

fn handle_add_partitions_to_txn(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    base_port: u16,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_ADD_PARTITIONS_TO_TXN, v);

    let transactional_id = r.read_string(flex)?;
    let producer_id = r.read_i64()?;
    let producer_epoch = r.read_i16()?;
    let topic_count = r.read_array_len(flex)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let topic = r.read_string(flex)?;
        let part_count = r.read_array_len(flex)?.unwrap_or(0);
        let mut parts = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            parts.push(r.read_i32()?);
        }
        if flex {
            r.skip_tagged_fields()?;
        }
        topics.push((topic, parts));
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let err_code = {
        let mut map = txn_coordinator().write();
        match map.get_mut(&(base_port, transactional_id)) {
            Some(entry)
                if entry.producer_id == producer_id && entry.producer_epoch == producer_epoch =>
            {
                entry.state = TxnStatus::Ongoing;
                for (topic, parts) in &topics {
                    for &p in parts {
                        entry.partitions.insert((topic.clone(), p));
                    }
                }
                ERR_NONE
            }
            _ => ERR_INVALID_PRODUCER_EPOCH,
        }
    };

    let (mut w, flex) = begin_kafka_response(API_ADD_PARTITIONS_TO_TXN, hdr, 128, 0);
    w.write_array_len(topics.len(), flex);
    for (topic, parts) in topics {
        w.write_string(&topic, flex);
        w.write_array_len(parts.len(), flex);
        for p in parts {
            w.write_i32(p);
            w.write_i16(err_code);
            w.write_empty_tagged_fields(flex);
        }
        w.write_empty_tagged_fields(flex);
    }
    Ok(finish_kafka_response(w, flex))
}

fn handle_add_offsets_to_txn(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    base_port: u16,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_ADD_OFFSETS_TO_TXN, v);

    let transactional_id = r.read_string(flex)?;
    let producer_id = r.read_i64()?;
    let producer_epoch = r.read_i16()?;
    let _group_id = r.read_string(flex)?;
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let err_code = {
        let mut map = txn_coordinator().write();
        match map.get_mut(&(base_port, transactional_id)) {
            Some(entry)
                if entry.producer_id == producer_id && entry.producer_epoch == producer_epoch =>
            {
                entry.state = TxnStatus::Ongoing;
                ERR_NONE
            }
            _ => ERR_INVALID_PRODUCER_EPOCH,
        }
    };

    let (mut w, flex) = begin_kafka_response(API_ADD_OFFSETS_TO_TXN, hdr, 32, 0);
    w.write_i16(err_code);
    Ok(finish_kafka_response(w, flex))
}

fn handle_txn_offset_commit(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    base_port: u16,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_TXN_OFFSET_COMMIT, v);

    let transactional_id = r.read_string(flex)?;
    let group_id = r.read_string(flex)?;
    let producer_id = r.read_i64()?;
    let producer_epoch = r.read_i16()?;
    if v >= 3 {
        let _generation_id = r.read_i32()?;
        let _member_id = r.read_string(flex)?;
        let _group_instance_id = r.read_nullable_string(flex)?;
    }

    let topic_count = r.read_array_len(flex)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let topic = r.read_string(flex)?;
        let part_count = r.read_array_len(flex)?.unwrap_or(0);
        let mut parts = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let partition = r.read_i32()?;
            let committed_offset = r.read_i64()?;
            if v >= 2 {
                let _committed_leader_epoch = r.read_i32()?;
            }
            let _committed_metadata = r.read_nullable_string(flex)?;
            if flex {
                r.skip_tagged_fields()?;
            }
            parts.push((partition, committed_offset));
        }
        if flex {
            r.skip_tagged_fields()?;
        }
        topics.push((topic, parts));
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let err_code = {
        let mut map = txn_coordinator().write();
        match map.get_mut(&(base_port, transactional_id)) {
            Some(entry)
                if entry.producer_id == producer_id && entry.producer_epoch == producer_epoch =>
            {
                entry.state = TxnStatus::Ongoing;
                for (topic, parts) in &topics {
                    for &(partition, offset) in parts {
                        entry.pending_offsets.push((
                            group_id.clone(),
                            topic.clone(),
                            partition,
                            offset,
                        ));
                    }
                }
                ERR_NONE
            }
            _ => ERR_INVALID_PRODUCER_EPOCH,
        }
    };

    let (mut w, flex) = begin_kafka_response(API_TXN_OFFSET_COMMIT, hdr, 128, 0);
    w.write_array_len(topics.len(), flex);
    for (topic, parts) in topics {
        w.write_string(&topic, flex);
        w.write_array_len(parts.len(), flex);
        for (partition, _) in parts {
            w.write_i32(partition);
            w.write_i16(err_code);
            w.write_empty_tagged_fields(flex);
        }
        w.write_empty_tagged_fields(flex);
    }
    Ok(finish_kafka_response(w, flex))
}

async fn handle_end_txn(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    router: &Router,
) -> Result<Vec<u8>, String> {
    let base_port = router.base_port();
    let v = hdr.api_version;
    let flex = is_flexible(API_END_TXN, v);

    let transactional_id = r.read_string(flex)?;
    let producer_id = r.read_i64()?;
    let producer_epoch = r.read_i16()?;
    let committed = r.read_bool()?;
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let outcome: Result<(BTreeSet<(String, i32)>, Vec<(String, String, i32, i64)>), i16> = {
        let mut map = txn_coordinator().write();
        match map.get_mut(&(base_port, transactional_id)) {
            Some(entry)
                if entry.producer_id == producer_id && entry.producer_epoch == producer_epoch =>
            {
                if entry.state != TxnStatus::Ongoing && entry.state != TxnStatus::Empty {
                    Err(ERR_INVALID_TXN_STATE)
                } else {
                    let partitions = std::mem::take(&mut entry.partitions);
                    let pending = std::mem::take(&mut entry.pending_offsets);
                    entry.state = if committed {
                        TxnStatus::Committed
                    } else {
                        TxnStatus::Aborted
                    };
                    Ok((partitions, pending))
                }
            }
            _ => Err(ERR_INVALID_PRODUCER_EPOCH),
        }
    };

    let err_code = match outcome {
        Ok((partitions, pending_offsets)) => {
            let finalized_keys =
                log::finalize_txn_batches(base_port, producer_id, producer_epoch, committed);
            if committed {
                for (group_id, topic, partition, offset) in pending_offsets {
                    let key = kafka_offset_key(&group_id, &topic, partition);
                    router.set(key, Bytes::from(offset.to_string()), None).await;
                }
            }
            // Wake any READ_COMMITTED long-poll Fetch waiters on the affected topic-partitions
            // and persist durable `KTXN` commit/abort markers into each partition's WAL.
            let mut wake_keys: BTreeSet<Bytes> = finalized_keys.into_iter().collect();
            for (topic, partition) in partitions {
                wake_keys.insert(kafka_stream_key(&topic, partition));
            }
            if !wake_keys.is_empty() {
                if log::get_kafka_wal_sync(base_port) != log::KafkaWalSync::None {
                    for key in &wake_keys {
                        let target_shard = router.target_shard(key);
                        log::append_shard_wal_txn_marker(
                            base_port,
                            target_shard,
                            key,
                            producer_id,
                            producer_epoch,
                            committed,
                        );
                    }
                }
                let mut db = router.local_db.borrow_mut();
                for key in &wake_keys {
                    crate::connection::notify_stream_or_defer(&mut db, key);
                }
            }
            ERR_NONE
        }
        Err(code) => code,
    };

    let (mut w, flex) = begin_kafka_response(API_END_TXN, hdr, 32, 0);
    w.write_i16(err_code);
    Ok(finish_kafka_response(w, flex))
}

fn handle_api_versions(hdr: &RequestHeader) -> Vec<u8> {
    let v = hdr.api_version;
    let supported = (0..=3).contains(&v);
    let flex = supported && is_flexible(API_API_VERSIONS, v);

    let mut w = KafkaWriter::with_capacity(128);
    // ApiVersions always uses Response Header v0!
    write_response_header(&mut w, API_API_VERSIONS, v, hdr.correlation_id);
    if !supported {
        // Per KIP-511, UNSUPPORTED_VERSION must return a valid v0 ApiVersionsResponse
        // containing `error_code = 35` and the broker's supported ApiVersions range.
        w.write_i16(ERR_UNSUPPORTED_VERSION);
        w.write_array_len(1, false);
        w.write_i16(API_API_VERSIONS);
        w.write_i16(0);
        w.write_i16(3);
        return w.into_framed();
    }
    w.write_i16(ERR_NONE);
    w.write_array_len(SUPPORTED_APIS.len(), flex);
    for &(api_key, min_v, max_v) in SUPPORTED_APIS {
        w.write_i16(api_key);
        w.write_i16(min_v);
        w.write_i16(max_v);
        w.write_empty_tagged_fields(flex);
    }
    if v >= 1 {
        w.write_i32(0); // throttle_time_ms
    }
    w.write_empty_tagged_fields(flex);
    w.into_framed()
}

// ---------------------------------------------------------------------------
// 2. Metadata (3) v0..=v9
// ---------------------------------------------------------------------------

fn handle_metadata(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    router: &Router,
    advertise_host: &str,
    kafka_port: u16,
) -> Result<Vec<u8>, String> {
    let base_port = router.base_port();
    let per_shard = is_kafka_per_shard_ports(base_port) && router.num_shards > 1;
    let v = hdr.api_version;
    let flex = is_flexible(API_METADATA, v);

    let requested_topics: Option<Vec<String>> = match r.read_array_len(flex)? {
        None => None,
        Some(n) => {
            let mut names = Vec::with_capacity(n);
            for _ in 0..n {
                let name = r.read_string(flex)?;
                if flex {
                    r.skip_tagged_fields()?;
                }
                names.push(name);
            }
            Some(names)
        }
    };

    let allow_auto_create = if v >= 4 && r.remaining() > 0 {
        r.read_bool()?
    } else {
        true
    };
    if v >= 8 && r.remaining() > 0 {
        let _include_cluster_auth = r.read_bool()?;
        let _include_topic_auth = r.read_bool()?;
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let topics_to_return: Vec<(String, i16, i32)> = match requested_topics {
        None => list_topics(base_port)
            .into_iter()
            .map(|(n, p)| (n, ERR_NONE, p))
            .collect(),
        Some(names) if names.is_empty() && v == 0 => list_topics(base_port)
            .into_iter()
            .map(|(n, p)| (n, ERR_NONE, p))
            .collect(),
        Some(names) => names
            .into_iter()
            .map(|name| {
                if let Some(p) = get_topic_partitions(base_port, &name) {
                    (name, ERR_NONE, p)
                } else if allow_auto_create {
                    let p = get_or_create_topic(base_port, &name, 1);
                    (name, ERR_NONE, p)
                } else {
                    (name, ERR_UNKNOWN_TOPIC_OR_PARTITION, 0)
                }
            })
            .collect(),
    };

    let mut w = KafkaWriter::with_capacity(256);
    write_response_header(&mut w, API_METADATA, v, hdr.correlation_id);
    if v >= 3 {
        w.write_i32(0); // throttle_time_ms
    }

    // Brokers array: either N virtual brokers (one per shard on `kafka_port + shard_id`)
    // for zero-hop partition-leader direct routing, or a single shared broker (`node_id = 0`).
    let broker_count = if per_shard { router.num_shards } else { 1 };
    w.write_array_len(broker_count, flex);
    for shard_idx in 0..broker_count {
        w.write_i32(shard_idx as i32); // node_id
        w.write_string(advertise_host, flex);
        w.write_i32((kafka_port + shard_idx as u16) as i32);
        if v >= 1 {
            w.write_nullable_string(None, flex); // rack
        }
        w.write_empty_tagged_fields(flex);
    }

    if v >= 2 {
        w.write_nullable_string(Some("rudis-kafka"), flex); // cluster_id
    }
    if v >= 1 {
        w.write_i32(0); // controller_id
    }

    // Topics array
    w.write_array_len(topics_to_return.len(), flex);
    for (name, err_code, num_partitions) in topics_to_return {
        w.write_i16(err_code);
        w.write_string(&name, flex);
        if v >= 1 {
            w.write_bool(false); // is_internal
        }
        w.write_array_len(num_partitions.max(0) as usize, flex);
        for p in 0..num_partitions {
            let leader_id = if per_shard {
                let key = kafka_stream_key(&name, p);
                router.target_shard(&key) as i32
            } else {
                0
            };
            w.write_i16(ERR_NONE); // partition error_code
            w.write_i32(p); // partition_index
            w.write_i32(leader_id); // leader_id
            if v >= 7 {
                w.write_i32(0); // leader_epoch
            }
            // replica_nodes: [leader_id]
            w.write_array_len(1, flex);
            w.write_i32(leader_id);
            // isr_nodes: [leader_id]
            w.write_array_len(1, flex);
            w.write_i32(leader_id);
            if v >= 5 {
                // offline_replicas: []
                w.write_array_len(0, flex);
            }
            w.write_empty_tagged_fields(flex);
        }
        if v >= 8 {
            w.write_i32(-2_147_483_648); // topic_authorized_operations
        }
        w.write_empty_tagged_fields(flex);
    }

    if v >= 8 {
        w.write_i32(-2_147_483_648); // cluster_authorized_operations
    }
    w.write_empty_tagged_fields(flex);
    Ok(w.into_framed())
}

// ---------------------------------------------------------------------------
// 3. Produce (0) v0..=v9
// ---------------------------------------------------------------------------

async fn handle_produce(
    hdr: &RequestHeader,
    body_offset: usize,
    frame: Bytes,
    router: &Router,
) -> Result<Option<Vec<u8>>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_PRODUCE, v);

    // Parse byte ranges while borrowing `&frame`, then consume `frame` so
    // single-partition Produce holds refcount == 1 and patches `base_offset`
    // in-place via `Bytes::try_into_mut()` with zero allocation/memcpy!
    let base_ptr = frame.as_ptr() as usize;
    let (transactional_id, acks, timeout_ms, parsed_topics) = {
        let mut r = KafkaReader::new(&frame[body_offset..]);
        let transactional_id = if v >= 3 {
            r.read_nullable_string(flex)?
        } else {
            None
        };
        let acks = r.read_i16()?;
        let timeout_ms = r.read_i32()?;

        let topic_count = r.read_array_len(flex)?.unwrap_or(0);
        let mut topics = Vec::with_capacity(topic_count);
        for _ in 0..topic_count {
            let topic_name = r.read_string(flex)?;
            let part_count = r.read_array_len(flex)?.unwrap_or(0);
            let mut parts = Vec::with_capacity(part_count);
            for _ in 0..part_count {
                let partition = r.read_i32()?;
                let range = r.read_nullable_bytes(flex)?.map(|raw| {
                    let start = raw.as_ptr() as usize - base_ptr;
                    (start, start + raw.len())
                });
                if flex {
                    r.skip_tagged_fields()?;
                }
                parts.push((partition, range));
            }
            if flex {
                r.skip_tagged_fields()?;
            }
            topics.push((topic_name, parts));
        }
        if flex && r.remaining() > 0 {
            r.skip_tagged_fields()?;
        }
        (transactional_id, acks, timeout_ms, topics)
    };

    let total_non_empty: usize = parsed_topics
        .iter()
        .flat_map(|(_, ps)| ps.iter())
        .filter(|(_, r)| r.is_some())
        .count();
    let mut frame_opt = Some(frame);
    let mut topic_responses = Vec::with_capacity(parsed_topics.len());

    if total_non_empty <= 1 {
        // Single-partition zero-copy fast path (frame consumed directly -> try_into_mut succeeds!).
        for (topic_name, parts) in parsed_topics {
            let mut part_responses = Vec::with_capacity(parts.len());
            for (partition, range_opt) in parts {
                let _ = get_or_create_topic(router.base_port(), &topic_name, partition + 1);
                if partition < 0 {
                    part_responses.push((partition, ERR_UNKNOWN_TOPIC_OR_PARTITION, -1, -1, -1));
                    continue;
                }
                let Some((start, end)) = range_opt else {
                    part_responses.push((partition, ERR_NONE, 0, -1, 0));
                    continue;
                };
                let raw_slice = frame_opt.take().unwrap().slice(start..end);
                if let Err(code) = validate_txn_batch_frames(
                    router.base_port(),
                    transactional_id.as_deref(),
                    &raw_slice,
                ) {
                    part_responses.push((partition, code, -1, -1, -1));
                    continue;
                }
                let raw_slice = if governance::has_multiple_frames(&raw_slice) {
                    match governance::coalesce_produce_batches(&[raw_slice]) {
                        Ok(coalesced) => {
                            if coalesced.input_batches > 1 {
                                governance::record_coalesced_batches(
                                    &topic_name,
                                    partition,
                                    (coalesced.input_batches - 1) as u64,
                                );
                            }
                            coalesced.payload
                        }
                        Err(code) => {
                            part_responses.push((partition, code, -1, -1, -1));
                            continue;
                        }
                    }
                } else {
                    raw_slice
                };
                let key = kafka_stream_key(&topic_name, partition);
                match router.kafka_produce_raw(key, raw_slice).await {
                    Ok(outcome) => part_responses.push((
                        partition,
                        ERR_NONE,
                        outcome.base_offset,
                        outcome.log_append_time_ms,
                        outcome.log_start_offset,
                    )),
                    Err(code) => part_responses.push((partition, code, -1, -1, -1)),
                }
            }
            topic_responses.push((topic_name, part_responses));
        }
    } else {
        // Multi-partition parallel cross-shard fan-out with per-(topic, partition)
        // micro-batch coalescing: merge multiple batches targeting the same
        // (topic, partition) into a single contiguous append/replication frame, then
        // dispatch all remote shard messages concurrently (O(1) cross-shard RTT!).
        enum PendingSlot {
            Ready(i32, i16, i64, i64, i64),
            Dispatched {
                partition: i32,
                dispatch_idx: usize,
                rel_offset: u64,
            },
        }
        enum DispatchOp {
            Local(Bytes, Bytes),
            Remote(flume::Receiver<Result<KafkaProduceOutcome, i16>>),
            Failed(i16),
        }
        struct GroupedPartition {
            topic: String,
            partition: i32,
            slices: Vec<Bytes>,
            slots: Vec<(usize, usize)>, // (topic_idx, part_idx)
        }

        let frame_ref = frame_opt.as_ref().unwrap();
        let mut slot_matrix: Vec<(String, Vec<PendingSlot>)> =
            Vec::with_capacity(parsed_topics.len());
        let mut group_index: HashMap<(String, i32), usize> = HashMap::new();
        let mut groups: Vec<GroupedPartition> = Vec::new();

        for (t_idx, (topic_name, parts)) in parsed_topics.into_iter().enumerate() {
            let mut p_slots = Vec::with_capacity(parts.len());
            for (p_idx, (partition, range_opt)) in parts.into_iter().enumerate() {
                let _ = get_or_create_topic(router.base_port(), &topic_name, partition + 1);
                if partition < 0 {
                    p_slots.push(PendingSlot::Ready(
                        partition,
                        ERR_UNKNOWN_TOPIC_OR_PARTITION,
                        -1,
                        -1,
                        -1,
                    ));
                    continue;
                }
                let Some((start, end)) = range_opt else {
                    p_slots.push(PendingSlot::Ready(partition, ERR_NONE, 0, -1, 0));
                    continue;
                };
                let raw_slice = frame_ref.slice(start..end);
                if let Err(code) = validate_txn_batch_frames(
                    router.base_port(),
                    transactional_id.as_deref(),
                    &raw_slice,
                ) {
                    p_slots.push(PendingSlot::Ready(partition, code, -1, -1, -1));
                    continue;
                }
                let g_idx =
                    if let Some(&existing) = group_index.get(&(topic_name.clone(), partition)) {
                        existing
                    } else {
                        let idx = groups.len();
                        group_index.insert((topic_name.clone(), partition), idx);
                        groups.push(GroupedPartition {
                            topic: topic_name.clone(),
                            partition,
                            slices: Vec::with_capacity(1),
                            slots: Vec::with_capacity(1),
                        });
                        idx
                    };
                groups[g_idx].slices.push(raw_slice);
                groups[g_idx].slots.push((t_idx, p_idx));
                p_slots.push(PendingSlot::Dispatched {
                    partition,
                    dispatch_idx: g_idx,
                    rel_offset: 0,
                });
            }
            slot_matrix.push((topic_name, p_slots));
        }
        drop(frame_opt);

        let mut dispatch_ops: Vec<DispatchOp> = Vec::with_capacity(groups.len());
        for (g_idx, group) in groups.into_iter().enumerate() {
            let needs_coalesce = group.slices.len() > 1
                || group
                    .slices
                    .first()
                    .is_some_and(|s| governance::has_multiple_frames(s));
            let payload = if needs_coalesce {
                match governance::coalesce_produce_batches(&group.slices) {
                    Ok(coalesced) => {
                        if coalesced.input_batches > 1 {
                            governance::record_coalesced_batches(
                                &group.topic,
                                group.partition,
                                (coalesced.input_batches - 1) as u64,
                            );
                        }
                        for ((t_idx, p_idx), rel_off) in group
                            .slots
                            .iter()
                            .zip(coalesced.entry_record_offsets.iter())
                        {
                            if let PendingSlot::Dispatched { rel_offset, .. } =
                                &mut slot_matrix[*t_idx].1[*p_idx]
                            {
                                *rel_offset = *rel_off;
                            }
                        }
                        coalesced.payload
                    }
                    Err(code) => {
                        dispatch_ops.push(DispatchOp::Failed(code));
                        continue;
                    }
                }
            } else {
                group.slices.into_iter().next().unwrap()
            };

            let key = kafka_stream_key(&group.topic, group.partition);
            let _ = g_idx;
            match router.try_dispatch_kafka_produce_raw_remote(key.clone(), payload.clone()) {
                Ok(Some(rx)) => dispatch_ops.push(DispatchOp::Remote(rx)),
                Ok(None) => dispatch_ops.push(DispatchOp::Local(key, payload)),
                Err(code) => dispatch_ops.push(DispatchOp::Failed(code)),
            }
        }

        let mut dispatch_results: Vec<Result<KafkaProduceOutcome, i16>> =
            Vec::with_capacity(dispatch_ops.len());
        for op in dispatch_ops {
            match op {
                DispatchOp::Local(key, payload) => {
                    dispatch_results.push(router.kafka_produce_raw(key, payload).await);
                }
                DispatchOp::Remote(rx) => match rx.recv_async().await {
                    Ok(res) => dispatch_results.push(res),
                    Err(_) => dispatch_results.push(Err(ERR_INVALID_REQUEST)),
                },
                DispatchOp::Failed(code) => dispatch_results.push(Err(code)),
            }
        }

        for (topic_name, p_slots) in slot_matrix {
            let mut part_responses = Vec::with_capacity(p_slots.len());
            for slot in p_slots {
                match slot {
                    PendingSlot::Ready(p, e, b, t, s) => part_responses.push((p, e, b, t, s)),
                    PendingSlot::Dispatched {
                        partition,
                        dispatch_idx,
                        rel_offset,
                    } => match &dispatch_results[dispatch_idx] {
                        Ok(o) => part_responses.push((
                            partition,
                            ERR_NONE,
                            o.base_offset.saturating_add(rel_offset as i64),
                            o.log_append_time_ms,
                            o.log_start_offset,
                        )),
                        Err(c) => part_responses.push((partition, *c, -1, -1, -1)),
                    },
                }
            }
            topic_responses.push((topic_name, part_responses));
        }
    }

    if acks == 0 {
        return Ok(None);
    }

    // P1-1: Multi-replica HA durability for `acks == -1` (Kafka `acks=all`):
    // wait for at least 1 PSYNC2 replica to ACK the replicated offset before returning.
    // If timed out with 0 ACKs, propagate `ERR_REQUEST_TIMED_OUT (7)` so clients retry safely.
    if acks == -1 && crate::replication::is_replication_active(router.base_port()) {
        let wait_ms = timeout_ms.clamp(100, 30_000) as u64;
        let acked = crate::replication::wait_replicas(router.base_port(), 1, wait_ms).await;
        if acked == 0 {
            log::KAFKA_REPLICATION_TIMEOUTS_TOTAL.fetch_add(1, Ordering::Relaxed);
            for (_, parts) in &mut topic_responses {
                for (_, err_code, _, _, _) in parts {
                    if *err_code == ERR_NONE {
                        *err_code = ERR_REQUEST_TIMED_OUT;
                    }
                }
            }
        }
    }

    let mut w = KafkaWriter::new_framed(256);
    write_response_header(&mut w, API_PRODUCE, v, hdr.correlation_id);
    w.write_array_len(topic_responses.len(), flex);
    for (topic_name, parts) in topic_responses {
        w.write_string(&topic_name, flex);
        w.write_array_len(parts.len(), flex);
        for (partition, err_code, base_offset, log_append_time, log_start_offset) in parts {
            w.write_i32(partition);
            w.write_i16(err_code);
            w.write_i64(base_offset);
            if v >= 2 {
                w.write_i64(log_append_time);
            }
            if v >= 5 {
                w.write_i64(log_start_offset);
            }
            if v >= 8 {
                w.write_array_len(0, flex); // record_errors
                w.write_nullable_string(None, flex); // error_message
            }
            w.write_empty_tagged_fields(flex);
        }
        w.write_empty_tagged_fields(flex);
    }
    if v >= 1 {
        w.write_i32(0); // throttle_time_ms
    }
    w.write_empty_tagged_fields(flex);
    Ok(Some(w.finish_framed()))
}

// ---------------------------------------------------------------------------
// 4. Fetch (1) v4..=v12 (with BlockingHub long-poll on max_wait_ms)
// ---------------------------------------------------------------------------

struct FetchPartReq {
    partition: i32,
    fetch_offset: i64,
    partition_max_bytes: i32,
}

struct FetchTopicReq {
    topic: String,
    partitions: Vec<FetchPartReq>,
}

async fn handle_fetch(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    router: &Router,
) -> Result<Vec<u8>, String> {
    log::KAFKA_FETCH_REQUESTS_TOTAL.fetch_add(1, Ordering::Relaxed);
    let v = hdr.api_version;
    let flex = is_flexible(API_FETCH, v);

    let _replica_id = r.read_i32()?;
    let max_wait_ms = r.read_i32()?.max(0) as u64;
    let min_bytes = r.read_i32()?.max(0) as usize;
    let max_bytes = if v >= 3 {
        r.read_i32()?.max(1024) as usize
    } else {
        1024 * 1024
    };
    let isolation_level = if v >= 4 { r.read_i8()? } else { 0 };
    if v >= 7 {
        let _session_id = r.read_i32()?;
        let _session_epoch = r.read_i32()?;
    }

    let topic_count = r.read_array_len(flex)?.unwrap_or(0);
    let mut topic_reqs = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let topic = r.read_string(flex)?;
        let part_count = r.read_array_len(flex)?.unwrap_or(0);
        let mut parts = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let partition = r.read_i32()?;
            if v >= 9 {
                let _current_leader_epoch = r.read_i32()?;
            }
            let fetch_offset = r.read_i64()?;
            if v >= 12 {
                let _last_fetched_epoch = r.read_i32()?;
            }
            if v >= 5 {
                let _log_start_offset = r.read_i64()?;
            }
            let partition_max_bytes = r.read_i32()?;
            if flex {
                r.skip_tagged_fields()?;
            }
            parts.push(FetchPartReq {
                partition,
                fetch_offset,
                partition_max_bytes,
            });
        }
        if flex {
            r.skip_tagged_fields()?;
        }
        topic_reqs.push(FetchTopicReq {
            topic,
            partitions: parts,
        });
    }

    // Read forgotten_topics_data (v7+) and rack_id (v11+) if present.
    if v >= 7 && r.remaining() > 0 {
        let forgotten = r.read_array_len(flex)?.unwrap_or(0);
        for _ in 0..forgotten {
            let _t = r.read_string(flex)?;
            let ps = r.read_array_len(flex)?.unwrap_or(0);
            for _ in 0..ps {
                let _p = r.read_i32()?;
            }
            if flex {
                r.skip_tagged_fields()?;
            }
        }
    }
    if v >= 11 && r.remaining() > 0 {
        let _rack_id = r.read_string(flex)?;
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    // First attempt to fetch immediately.
    let (mut results, mut total_bytes) =
        execute_fetch_pass(router, &topic_reqs, max_bytes, isolation_level).await;

    // Long-poll via Rudis BlockHub if no records yet and max_wait_ms > 0.
    if total_bytes < min_bytes.max(1) && max_wait_ms > 0 && !topic_reqs.is_empty() {
        let waiter_id = NEXT_KAFKA_WAITER_ID.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = flume::bounded(1);
        let hub = crate::block::get_block_hub_for_port(router.base_port());
        let mut registered_keys = Vec::new();
        {
            let mut h = hub.lock();
            for tr in &topic_reqs {
                for pr in &tr.partitions {
                    let key = kafka_stream_key(&tr.topic, pr.partition);
                    h.register_stream_waiter(
                        waiter_id,
                        key.clone(),
                        crate::resp::Command::Ping(None),
                        false,
                        true,
                        tx.clone(),
                    );
                    registered_keys.push(key);
                }
            }
        }

        // Re-check once after registering to close the race between pass 1 and registration.
        let (r2, b2) = execute_fetch_pass(router, &topic_reqs, max_bytes, isolation_level).await;
        if b2 > 0 {
            results = r2;
        } else {
            let _ =
                monoio::time::timeout(Duration::from_millis(max_wait_ms), rx.recv_async()).await;
            let (r3, b3) =
                execute_fetch_pass(router, &topic_reqs, max_bytes, isolation_level).await;
            results = r3;
            total_bytes = b3;
            let _ = total_bytes;
        }

        // Unregister waiter cleanly.
        {
            let mut h = hub.lock();
            h.remove_waiters_for_client(waiter_id);
        }
    }

    // Encode FetchResponse directly into a length-prefixed buffer (zero extra copy).
    let est_size: usize = 128
        + results
            .iter()
            .flat_map(|(_, ps)| ps.iter())
            .map(|p| p.batch_bytes.len() + p.aborted_txns.len() * 20 + 64)
            .sum::<usize>();
    let mut w = KafkaWriter::new_framed(est_size);
    write_response_header(&mut w, API_FETCH, v, hdr.correlation_id);
    if v >= 1 {
        w.write_i32(0); // throttle_time_ms
    }
    if v >= 7 {
        w.write_i16(ERR_NONE); // error_code
        w.write_i32(0); // session_id
    }
    w.write_array_len(results.len(), flex);
    for (topic, parts) in results {
        w.write_string(&topic, flex);
        w.write_array_len(parts.len(), flex);
        for p in parts {
            w.write_i32(p.partition);
            w.write_i16(p.err_code);
            w.write_i64(p.hwm);
            if v >= 4 {
                w.write_i64(p.lso); // last_stable_offset
            }
            if v >= 5 {
                w.write_i64(p.log_start);
            }
            if v >= 4 {
                w.write_array_len(p.aborted_txns.len(), flex); // aborted_transactions
                for (producer_id, first_offset) in p.aborted_txns {
                    w.write_i64(producer_id);
                    w.write_i64(first_offset);
                    w.write_empty_tagged_fields(flex);
                }
            }
            if v >= 11 {
                w.write_i32(-1); // preferred_read_replica
            }
            if p.batch_bytes.is_empty() {
                w.write_nullable_bytes(Some(&[]), flex);
            } else {
                w.write_nullable_bytes(Some(&p.batch_bytes), flex);
            }
            w.write_empty_tagged_fields(flex);
        }
        w.write_empty_tagged_fields(flex);
    }
    w.write_empty_tagged_fields(flex);
    Ok(w.finish_framed())
}

struct FetchPartResult {
    partition: i32,
    err_code: i16,
    hwm: i64,
    lso: i64,
    log_start: i64,
    aborted_txns: Vec<(i64, i64)>,
    batch_bytes: Vec<u8>,
}

impl FetchPartResult {
    fn error(partition: i32, err_code: i16) -> Self {
        Self {
            partition,
            err_code,
            hwm: 0,
            lso: 0,
            log_start: 0,
            aborted_txns: Vec::new(),
            batch_bytes: Vec::new(),
        }
    }

    fn from_outcome(
        base_port: u16,
        partition: i32,
        key: &Bytes,
        fetch_offset: u64,
        isolation_level: i8,
        outcome: KafkaRawFetchOutcome,
    ) -> Self {
        let (lso, aborted_txns, batch_bytes) = if isolation_level == 1 {
            let hwm_u64 = outcome.high_watermark.max(0) as u64;
            let key_str = std::str::from_utf8(key).unwrap_or("");
            let lso_u64 = log::partition_lso(base_port, key_str, hwm_u64);
            let aborted = log::aborted_txn_ranges(base_port, key_str, fetch_offset, lso_u64);
            let filtered = log::filter_read_committed_batches_with_lso(
                base_port,
                key,
                outcome.raw_batches,
                lso_u64,
            );
            (lso_u64 as i64, aborted, filtered)
        } else {
            (outcome.high_watermark, Vec::new(), outcome.raw_batches)
        };
        Self {
            partition,
            err_code: ERR_NONE,
            hwm: outcome.high_watermark,
            lso,
            log_start: outcome.log_start_offset,
            aborted_txns,
            batch_bytes,
        }
    }
}

async fn execute_fetch_pass(
    router: &Router,
    topic_reqs: &[FetchTopicReq],
    max_bytes: usize,
    isolation_level: i8,
) -> (Vec<(String, Vec<FetchPartResult>)>, usize) {
    let total_parts: usize = topic_reqs.iter().map(|t| t.partitions.len()).sum();
    let mut out = Vec::with_capacity(topic_reqs.len());
    let mut total_bytes = 0usize;

    if total_parts <= 1 {
        let mut remaining_budget = max_bytes;
        for tr in topic_reqs {
            let mut part_out = Vec::with_capacity(tr.partitions.len());
            for pr in &tr.partitions {
                if pr.fetch_offset < 0 {
                    part_out.push(FetchPartResult::error(
                        pr.partition,
                        protocol::ERR_OFFSET_OUT_OF_RANGE,
                    ));
                    continue;
                }
                let fetch_off = pr.fetch_offset as u64;
                let part_budget =
                    (pr.partition_max_bytes.max(1024) as usize).min(remaining_budget.max(1024));
                let key = kafka_stream_key(&tr.topic, pr.partition);
                match router
                    .kafka_fetch_raw(key.clone(), fetch_off, part_budget)
                    .await
                {
                    Ok(outcome) => {
                        let res = FetchPartResult::from_outcome(
                            router.base_port(),
                            pr.partition,
                            &key,
                            fetch_off,
                            isolation_level,
                            outcome,
                        );
                        governance::record_fetch(
                            &tr.topic,
                            pr.partition,
                            fetch_off,
                            res.batch_bytes.len() as u64,
                            res.hwm.max(0) as u64,
                        );
                        total_bytes += res.batch_bytes.len();
                        remaining_budget = remaining_budget.saturating_sub(res.batch_bytes.len());
                        part_out.push(res);
                    }
                    Err(_) => {
                        part_out.push(FetchPartResult::error(pr.partition, ERR_CORRUPT_MESSAGE));
                    }
                }
            }
            out.push((tr.topic.clone(), part_out));
        }
        return (out, total_bytes);
    }

    // Multi-partition parallel cross-shard fan-out: dispatch all remote shard fetches
    // concurrently first, run local shard fetches, then collect all responses (O(1) RTT!).
    enum PendingFetch {
        Ready(FetchPartResult),
        Local(i32, Bytes, u64, usize),
        Remote(
            i32,
            Bytes,
            u64,
            flume::Receiver<Result<KafkaRawFetchOutcome, String>>,
        ),
    }
    let per_part_cap = (max_bytes / total_parts.max(1)).max(4096);
    let mut dispatched = Vec::with_capacity(topic_reqs.len());
    for tr in topic_reqs {
        let mut p_items = Vec::with_capacity(tr.partitions.len());
        for pr in &tr.partitions {
            if pr.fetch_offset < 0 {
                p_items.push(PendingFetch::Ready(FetchPartResult::error(
                    pr.partition,
                    protocol::ERR_OFFSET_OUT_OF_RANGE,
                )));
                continue;
            }
            let fetch_off = pr.fetch_offset as u64;
            let part_budget = (pr.partition_max_bytes.max(1024) as usize).min(per_part_cap);
            let key = kafka_stream_key(&tr.topic, pr.partition);
            match router.try_dispatch_kafka_fetch_raw_remote(key.clone(), fetch_off, part_budget) {
                Ok(Some(rx)) => {
                    p_items.push(PendingFetch::Remote(pr.partition, key, fetch_off, rx))
                }
                Ok(None) => p_items.push(PendingFetch::Local(
                    pr.partition,
                    key,
                    fetch_off,
                    part_budget,
                )),
                Err(_) => p_items.push(PendingFetch::Ready(FetchPartResult::error(
                    pr.partition,
                    ERR_CORRUPT_MESSAGE,
                ))),
            }
        }
        dispatched.push((tr.topic.clone(), p_items));
    }

    for (topic, p_items) in dispatched {
        let mut part_out = Vec::with_capacity(p_items.len());
        for item in p_items {
            match item {
                PendingFetch::Ready(r) => part_out.push(r),
                PendingFetch::Local(p, key, off, budget) => {
                    match router.kafka_fetch_raw(key.clone(), off, budget).await {
                        Ok(o) => {
                            let res = FetchPartResult::from_outcome(
                                router.base_port(),
                                p,
                                &key,
                                off,
                                isolation_level,
                                o,
                            );
                            governance::record_fetch(
                                &topic,
                                p,
                                off,
                                res.batch_bytes.len() as u64,
                                res.hwm.max(0) as u64,
                            );
                            total_bytes += res.batch_bytes.len();
                            part_out.push(res);
                        }
                        Err(_) => part_out.push(FetchPartResult::error(p, ERR_CORRUPT_MESSAGE)),
                    }
                }
                PendingFetch::Remote(p, key, off, rx) => match rx.recv_async().await {
                    Ok(Ok(o)) => {
                        let res = FetchPartResult::from_outcome(
                            router.base_port(),
                            p,
                            &key,
                            off,
                            isolation_level,
                            o,
                        );
                        governance::record_fetch(
                            &topic,
                            p,
                            off,
                            res.batch_bytes.len() as u64,
                            res.hwm.max(0) as u64,
                        );
                        total_bytes += res.batch_bytes.len();
                        part_out.push(res);
                    }
                    _ => part_out.push(FetchPartResult::error(p, ERR_CORRUPT_MESSAGE)),
                },
            }
        }
        out.push((topic, part_out));
    }
    (out, total_bytes)
}

// ---------------------------------------------------------------------------
// 5. ListOffsets (2) v1..=v7
// ---------------------------------------------------------------------------

async fn handle_list_offsets(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    router: &Router,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_LIST_OFFSETS, v);

    let _replica_id = r.read_i32()?;
    if v >= 2 {
        let _isolation_level = r.read_i8()?;
    }

    let topic_count = r.read_array_len(flex)?.unwrap_or(0);
    let mut topic_responses = Vec::with_capacity(topic_count);

    for _ in 0..topic_count {
        let topic = r.read_string(flex)?;
        let part_count = r.read_array_len(flex)?.unwrap_or(0);
        let mut part_responses = Vec::with_capacity(part_count);

        for _ in 0..part_count {
            let partition = r.read_i32()?;
            if v >= 4 {
                let _current_leader_epoch = r.read_i32()?;
            }
            let timestamp = r.read_i64()?;
            if flex {
                r.skip_tagged_fields()?;
            }

            let key = kafka_stream_key(&topic, partition);
            match router.kafka_list_offsets(key, timestamp).await {
                Ok(offsets) => {
                    let (res_ts, resolved) = if timestamp == -2 {
                        (-1i64, offsets.earliest_offset)
                    } else if timestamp >= 0 {
                        (
                            offsets.resolved_timestamp,
                            offsets.resolved_offset.unwrap_or(offsets.latest_offset),
                        )
                    } else {
                        (-1i64, offsets.latest_offset)
                    };
                    part_responses.push((partition, ERR_NONE, res_ts, resolved));
                }
                Err(_) => {
                    part_responses.push((partition, ERR_UNKNOWN_TOPIC_OR_PARTITION, -1, -1));
                }
            }
        }
        if flex {
            r.skip_tagged_fields()?;
        }
        topic_responses.push((topic, part_responses));
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let (mut w, flex) = begin_kafka_response(API_LIST_OFFSETS, hdr, 128, 2);
    w.write_array_len(topic_responses.len(), flex);
    for (topic, parts) in topic_responses {
        w.write_string(&topic, flex);
        w.write_array_len(parts.len(), flex);
        for (partition, err_code, ts, offset) in parts {
            w.write_i32(partition);
            w.write_i16(err_code);
            w.write_i64(ts);
            w.write_i64(offset);
            if v >= 4 {
                w.write_i32(0); // leader_epoch
            }
            w.write_empty_tagged_fields(flex);
        }
        w.write_empty_tagged_fields(flex);
    }
    Ok(finish_kafka_response(w, flex))
}

// ---------------------------------------------------------------------------
// 6. CreateTopics (19) v0..=v5
// ---------------------------------------------------------------------------

fn handle_create_topics(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    base_port: u16,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_CREATE_TOPICS, v);

    let count = r.read_array_len(flex)?.unwrap_or(0);
    let mut results = Vec::with_capacity(count);

    for _ in 0..count {
        let name = r.read_string(flex)?;
        let num_partitions = r.read_i32()?;
        let _replication_factor = r.read_i16()?;

        // Skip assignments
        let assign_n = r.read_array_len(flex)?.unwrap_or(0);
        for _ in 0..assign_n {
            let _part_idx = r.read_i32()?;
            let brokers_n = r.read_array_len(flex)?.unwrap_or(0);
            for _ in 0..brokers_n {
                let _b = r.read_i32()?;
            }
            if flex {
                r.skip_tagged_fields()?;
            }
        }
        // Parse topic configs (e.g. `cleanup.policy=compact` or `cleanup.policy=compact,delete`).
        let mut is_compacted = false;
        let cfg_n = r.read_array_len(flex)?.unwrap_or(0);
        for _ in 0..cfg_n {
            let k = r.read_string(flex)?;
            let val = r.read_nullable_string(flex)?;
            if k.eq_ignore_ascii_case("cleanup.policy")
                && let Some(ref v) = val
                && v.split(',')
                    .any(|p| p.trim().eq_ignore_ascii_case("compact"))
            {
                is_compacted = true;
            }
            if flex {
                r.skip_tagged_fields()?;
            }
        }
        if flex {
            r.skip_tagged_fields()?;
        }

        let parts = if num_partitions <= 0 {
            1
        } else {
            num_partitions
        };
        let err = match create_topic(base_port, &name, parts) {
            Ok(()) => {
                if is_compacted {
                    set_topic_compacted(base_port, &name, true);
                }
                ERR_NONE
            }
            Err(code) => code,
        };
        results.push((name, err, parts));
    }

    let _timeout_ms = r.read_i32()?;
    if v >= 1 && r.remaining() > 0 {
        let _validate_only = r.read_bool()?;
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let mut w = KafkaWriter::with_capacity(128);
    write_response_header(&mut w, API_CREATE_TOPICS, v, hdr.correlation_id);
    if v >= 2 {
        w.write_i32(0); // throttle_time_ms
    }
    w.write_array_len(results.len(), flex);
    for (name, err_code, parts) in results {
        w.write_string(&name, flex);
        w.write_i16(err_code);
        if v >= 1 {
            w.write_nullable_string(None, flex); // error_message
        }
        if v >= 5 {
            w.write_i32(parts); // num_partitions
            w.write_i16(1); // replication_factor
            w.write_array_len(0, flex); // configs
        }
        w.write_empty_tagged_fields(flex);
    }
    w.write_empty_tagged_fields(flex);
    Ok(w.into_framed())
}

// ---------------------------------------------------------------------------
// 7. DeleteTopics (20) v0..=v4
// ---------------------------------------------------------------------------

async fn handle_delete_topics(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    router: &Router,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_DELETE_TOPICS, v);

    let count = r.read_array_len(flex)?.unwrap_or(0);
    let mut names = Vec::with_capacity(count);
    for _ in 0..count {
        names.push(r.read_string(flex)?);
    }
    let _timeout_ms = r.read_i32()?;
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let mut results = Vec::with_capacity(names.len());
    for name in names {
        match delete_topic(router.base_port(), &name) {
            Ok(parts) => {
                for p in 0..parts {
                    let key = kafka_stream_key(&name, p);
                    router.del(key).await;
                }
                results.push((name, ERR_NONE));
            }
            Err(code) => {
                results.push((name, code));
            }
        }
    }

    let (mut w, flex) = begin_kafka_response(API_DELETE_TOPICS, hdr, 128, 1);
    w.write_array_len(results.len(), flex);
    for (name, err_code) in results {
        w.write_string(&name, flex);
        w.write_i16(err_code);
        w.write_empty_tagged_fields(flex);
    }
    Ok(finish_kafka_response(w, flex))
}

// ---------------------------------------------------------------------------
// 8. Consumer Group Coordination (FindCoordinator, Join/Sync/Heartbeat/Leave,
//    OffsetCommit, OffsetFetch) — offsets persisted in Rudis KV!
// ---------------------------------------------------------------------------

type TopicPartMap = std::collections::BTreeMap<[u8; 16], std::collections::BTreeSet<i32>>;

#[derive(Debug, Clone, Default)]
struct Kip848MemberState {
    subscribed_topics: Vec<String>,
    /// Partitions the client currently reports owning in `ConsumerGroupHeartbeat`.
    owned_partitions: TopicPartMap,
    /// Server-side Sticky Assignor target assignment for this member.
    target_assignment: TopicPartMap,
    /// Reconciled assignment actually granted to this member (two-phase safe).
    current_assignment: TopicPartMap,
    member_epoch: i32,
    rebalance_timeout_ms: u64,
    last_heartbeat_ms: u64,
    assignor: String,
}

#[derive(Debug, Clone, Default)]
struct ConsumerGroupState {
    generation_id: i32,
    protocol_type: String,
    protocol_name: String,
    leader: String,
    members: HashMap<String, Vec<u8>>,     // member_id -> metadata
    assignments: HashMap<String, Vec<u8>>, // member_id -> assignment
    /// KIP-345 static membership: `group_instance_id -> member_id` (avoids rebalance
    /// storms on rolling restarts within `session_timeout_ms`).
    static_members: HashMap<String, String>,
    /// Reverse index `member_id -> group_instance_id`.
    member_instances: HashMap<String, String>,
    /// KIP-848 server-side incremental rebalance member state table.
    kip848_members: HashMap<String, Kip848MemberState>,
    /// KIP-848 group epoch (incremented only on membership/subscription changes).
    kip848_epoch: i32,
}

fn deterministic_topic_uuid(topic: &str) -> [u8; 16] {
    let h1 = crate::table::hash_key(topic.as_bytes());
    let mut b2 = Vec::with_capacity(topic.len() + 4);
    b2.extend_from_slice(b"rud:");
    b2.extend_from_slice(topic.as_bytes());
    let h2 = crate::table::hash_key(&b2);
    let mut uuid = [0u8; 16];
    uuid[0..8].copy_from_slice(&h1.to_be_bytes());
    uuid[8..16].copy_from_slice(&h2.to_be_bytes());
    uuid
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Server-side Sticky Assignor for KIP-848: preserves existing partition ownership
/// up to each member's balanced quota, minimizing partition movement on scale-out/in.
fn recompute_kip848_targets(grp: &mut ConsumerGroupState, base_port: u16) {
    let mut member_ids: Vec<String> = grp.kip848_members.keys().cloned().collect();
    member_ids.sort();
    let mut all_topics = std::collections::BTreeSet::new();
    for m in grp.kip848_members.values() {
        for t in &m.subscribed_topics {
            all_topics.insert(t.clone());
        }
    }
    let mut new_targets: HashMap<String, TopicPartMap> = member_ids
        .iter()
        .map(|m| (m.clone(), TopicPartMap::new()))
        .collect();

    for topic in all_topics {
        let subs: Vec<String> = member_ids
            .iter()
            .filter(|m| {
                grp.kip848_members
                    .get(*m)
                    .is_some_and(|st| st.subscribed_topics.contains(&topic))
            })
            .cloned()
            .collect();
        if subs.is_empty() {
            continue;
        }
        let n_parts = get_topic_partitions(base_port, &topic).unwrap_or(1).max(1);
        let uuid = deterministic_topic_uuid(&topic);
        let base_q = (n_parts as usize) / subs.len();
        let rem_q = (n_parts as usize) % subs.len();
        let quotas: Vec<usize> = (0..subs.len())
            .map(|i| base_q + usize::from(i < rem_q))
            .collect();

        let mut assigned_parts = std::collections::BTreeSet::new();
        let mut member_counts = vec![0usize; subs.len()];

        // Pass 1 (Sticky): keep partitions each member already owns (or held in target) up to quota.
        for (i, mid) in subs.iter().enumerate() {
            let st = &grp.kip848_members[mid];
            let preferred = st
                .owned_partitions
                .get(&uuid)
                .or_else(|| st.target_assignment.get(&uuid));
            if let Some(parts) = preferred {
                for &p in parts {
                    if p >= 0
                        && p < n_parts
                        && member_counts[i] < quotas[i]
                        && assigned_parts.insert(p)
                    {
                        new_targets
                            .get_mut(mid)
                            .unwrap()
                            .entry(uuid)
                            .or_default()
                            .insert(p);
                        member_counts[i] += 1;
                    }
                }
            }
        }

        // Pass 2 (Balanced fill): assign remaining unassigned partitions to members below quota.
        let mut sub_idx = 0usize;
        for p in 0..n_parts {
            if assigned_parts.contains(&p) {
                continue;
            }
            while sub_idx < subs.len() && member_counts[sub_idx] >= quotas[sub_idx] {
                sub_idx += 1;
            }
            if sub_idx >= subs.len() {
                break;
            }
            new_targets
                .get_mut(&subs[sub_idx])
                .unwrap()
                .entry(uuid)
                .or_default()
                .insert(p);
            member_counts[sub_idx] += 1;
        }
    }

    for (mid, target) in new_targets {
        if let Some(st) = grp.kip848_members.get_mut(&mid) {
            st.target_assignment = target;
        }
    }
}

/// Two-phase KIP-848 incremental reconciliation for `mid`:
/// - Phase 1: retain `current ∩ target` (unaffected partitions never pause).
/// - Phase 2: grant partitions in `target \ current` ONLY when no other active member
///   still owns them (guarantees zero split-brain double consumption!).
fn reconcile_kip848_member(
    grp: &mut ConsumerGroupState,
    mid: &str,
) -> (i32, Vec<([u8; 16], Vec<i32>)>) {
    // Build set of (uuid, partition) currently held by any OTHER active member.
    let mut held_by_others = std::collections::BTreeSet::new();
    for (other_id, other_st) in &grp.kip848_members {
        if other_id == mid {
            continue;
        }
        for (u, ps) in &other_st.owned_partitions {
            for &p in ps {
                held_by_others.insert((*u, p));
            }
        }
        for (u, ps) in &other_st.current_assignment {
            for &p in ps {
                held_by_others.insert((*u, p));
            }
        }
    }

    let group_epoch = grp.kip848_epoch;
    let st = grp.kip848_members.get_mut(mid).unwrap();

    // Phase 1 + Phase 2: keep intersection with target, plus target partitions free from others.
    let mut next_assign = TopicPartMap::new();
    let mut fully_assigned = true;
    for (u, target_ps) in &st.target_assignment {
        for &p in target_ps {
            let already_mine = st
                .current_assignment
                .get(u)
                .is_some_and(|ps| ps.contains(&p))
                || st.owned_partitions.get(u).is_some_and(|ps| ps.contains(&p));
            if already_mine || !held_by_others.contains(&(*u, p)) {
                next_assign.entry(*u).or_default().insert(p);
            } else {
                fully_assigned = false;
            }
        }
    }

    // Check if member still owns any partition that has been revoked from target.
    let mut has_pending_revocation = false;
    for (u, owned_ps) in &st.owned_partitions {
        for &p in owned_ps {
            if !st
                .target_assignment
                .get(u)
                .is_some_and(|ps| ps.contains(&p))
            {
                has_pending_revocation = true;
                break;
            }
        }
    }

    st.current_assignment = next_assign.clone();
    if fully_assigned && !has_pending_revocation {
        st.member_epoch = group_epoch;
    } else if st.member_epoch == 0 {
        st.member_epoch = 1;
    }

    let wire: Vec<([u8; 16], Vec<i32>)> = next_assign
        .into_iter()
        .map(|(u, ps)| (u, ps.into_iter().collect()))
        .collect();
    (st.member_epoch, wire)
}

/// KIP-848 `ConsumerGroupHeartbeat` (API Key 68, v0..=v1): server-side sticky
/// incremental consumer group rebalance with two-phase revocation-before-reassignment.
fn handle_consumer_group_heartbeat(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    base_port: u16,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_CONSUMER_GROUP_HEARTBEAT, v);

    let group_id = r.read_string(flex)?;
    let req_member_id = r.read_string(flex)?;
    let req_member_epoch = r.read_i32()?;
    let instance_id = r.read_nullable_string(flex)?;
    let _rack_id = r.read_nullable_string(flex)?;
    let rebalance_timeout_ms = r.read_i32()?;
    let subscribed_topics = match r.read_array_len(flex)? {
        None => None,
        Some(n) => {
            let mut ts = Vec::with_capacity(n);
            for _ in 0..n {
                ts.push(r.read_string(flex)?);
            }
            Some(ts)
        }
    };
    if v >= 1 {
        let _subscribed_topic_regex = r.read_nullable_string(flex)?;
    }
    let server_assignor = r.read_nullable_string(flex)?;
    // Parse currently owned TopicPartitions array (critical for two-phase safe handoff!).
    let owned_topics = match r.read_array_len(flex)? {
        None => None,
        Some(tp_count) => {
            let mut map = TopicPartMap::new();
            for _ in 0..tp_count {
                let uuid_slice = r.read_bytes_exact(16)?;
                let mut uuid = [0u8; 16];
                uuid.copy_from_slice(uuid_slice);
                if let Some(p_count) = r.read_array_len(flex)? {
                    let entry = map.entry(uuid).or_default();
                    for _ in 0..p_count {
                        entry.insert(r.read_i32()?);
                    }
                }
                if flex {
                    r.skip_tagged_fields()?;
                }
            }
            Some(map)
        }
    };
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let now_ms = now_unix_ms();
    let (err_code, member_id, member_epoch, assignment) = {
        let mut reg = group_registries().write();
        let port_groups = reg.entry(base_port).or_default();
        let grp = port_groups.entry(group_id).or_default();

        // Evict timed-out KIP-848 members so dead consumers never pin partitions.
        let before_len = grp.kip848_members.len();
        grp.kip848_members.retain(|_, st| {
            let timeout = st.rebalance_timeout_ms.max(45_000);
            st.last_heartbeat_ms == 0 || now_ms.saturating_sub(st.last_heartbeat_ms) <= timeout
        });
        if grp.kip848_members.len() < before_len {
            grp.kip848_epoch += 1;
            recompute_kip848_targets(grp, base_port);
        }

        // KIP-345 + KIP-848 static membership reuse if `instance_id` is supplied.
        let mid = if !req_member_id.is_empty() {
            req_member_id
        } else if let Some(ref iid) = instance_id {
            grp.static_members
                .entry(iid.clone())
                .or_insert_with(|| {
                    format!(
                        "{}-{}",
                        iid,
                        NEXT_MEMBER_SEQ.fetch_add(1, Ordering::Relaxed)
                    )
                })
                .clone()
        } else {
            format!("k848-{}", NEXT_MEMBER_SEQ.fetch_add(1, Ordering::Relaxed))
        };

        // `member_epoch == -1` or `-2` leaves the group cleanly and frees all owned partitions immediately.
        if req_member_epoch == -1 || req_member_epoch == -2 {
            if grp.kip848_members.remove(&mid).is_some() {
                grp.kip848_epoch += 1;
                recompute_kip848_targets(grp, base_port);
            }
            (ERR_NONE, mid, req_member_epoch, None)
        } else if req_member_epoch > 0
            && !grp
                .kip848_members
                .get(&mid)
                .is_some_and(|st| st.member_epoch == req_member_epoch)
        {
            (ERR_FENCED_MEMBER_EPOCH, mid, grp.kip848_epoch, None)
        } else {
            let is_new = !grp.kip848_members.contains_key(&mid);
            let mut changed = is_new;
            {
                let st = grp.kip848_members.entry(mid.clone()).or_default();
                st.last_heartbeat_ms = now_ms;
                if rebalance_timeout_ms > 0 {
                    st.rebalance_timeout_ms = rebalance_timeout_ms as u64;
                }
                if let Some(a) = server_assignor {
                    st.assignor = a;
                }
                if let Some(ts) = subscribed_topics
                    && st.subscribed_topics != ts
                {
                    changed = true;
                    st.subscribed_topics = ts;
                }
                if let Some(owned) = owned_topics {
                    st.owned_partitions = owned;
                }
            }
            if changed || grp.kip848_epoch == 0 {
                grp.kip848_epoch += 1;
                recompute_kip848_targets(grp, base_port);
            }

            let (ep, wire) = reconcile_kip848_member(grp, &mid);
            (ERR_NONE, mid, ep, Some(wire))
        }
    };

    let mut w = KafkaWriter::new_framed(128);
    write_response_header(&mut w, API_CONSUMER_GROUP_HEARTBEAT, v, hdr.correlation_id);
    w.write_i32(0); // throttle_time_ms
    w.write_i16(err_code); // error_code
    w.write_nullable_string(None, flex); // error_message
    w.write_nullable_string(Some(&member_id), flex);
    w.write_i32(member_epoch);
    w.write_i32(5000); // heartbeat_interval_ms
    match assignment {
        None => w.write_i8(-1), // null assignment struct
        Some(tps) => {
            w.write_i8(1); // non-null assignment struct
            w.write_array_len(tps.len(), flex);
            for (uuid, parts) in tps {
                for b in uuid {
                    w.write_i8(b as i8);
                }
                w.write_array_len(parts.len(), flex);
                for p in parts {
                    w.write_i32(p);
                }
                w.write_empty_tagged_fields(flex);
            }
            w.write_empty_tagged_fields(flex);
        }
    }
    w.write_empty_tagged_fields(flex);
    Ok(w.finish_framed())
}

static GROUP_REGISTRIES: std::sync::OnceLock<
    RwLock<HashMap<u16, HashMap<String, ConsumerGroupState>>>,
> = std::sync::OnceLock::new();
static NEXT_MEMBER_SEQ: AtomicU64 = AtomicU64::new(1);

fn group_registries() -> &'static RwLock<HashMap<u16, HashMap<String, ConsumerGroupState>>> {
    GROUP_REGISTRIES.get_or_init(|| RwLock::new(HashMap::new()))
}

fn kafka_offset_key(group: &str, topic: &str, partition: i32) -> Bytes {
    Bytes::from(format!("__kafka_offset:{}:{}:{}", group, topic, partition))
}

fn handle_find_coordinator(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    advertise_host: &str,
    kafka_port: u16,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_FIND_COORDINATOR, v);
    let _key = r.read_string(flex)?;
    if v >= 1 && r.remaining() > 0 {
        let _key_type = r.read_i8()?;
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let (mut w, flex) = begin_kafka_response(API_FIND_COORDINATOR, hdr, 64, 1);
    w.write_i16(ERR_NONE);
    if v >= 1 {
        w.write_nullable_string(None, flex); // error_message
    }
    w.write_i32(0); // node_id
    w.write_string(advertise_host, flex);
    w.write_i32(kafka_port as i32);
    Ok(finish_kafka_response(w, flex))
}

fn handle_join_group(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    base_port: u16,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_JOIN_GROUP, v);

    let group_id = r.read_string(flex)?;
    let _session_timeout_ms = r.read_i32()?;
    if v >= 1 {
        let _rebalance_timeout_ms = r.read_i32()?;
    }
    let req_member_id = r.read_string(flex)?;
    let group_instance_id = if v >= 5 {
        r.read_nullable_string(flex)?
    } else {
        None
    };
    let protocol_type = r.read_string(flex)?;
    let proto_count = r.read_array_len(flex)?.unwrap_or(0);
    let mut chosen_proto = String::new();
    let mut chosen_meta = Vec::new();
    for idx in 0..proto_count {
        let name = r.read_string(flex)?;
        let meta = r.read_nullable_bytes(flex)?.unwrap_or(&[]).to_vec();
        if flex {
            r.skip_tagged_fields()?;
        }
        // Prefer cooperative-sticky incremental rebalance if advertised by client!
        if idx == 0 || name == "cooperative-sticky" {
            chosen_proto = name;
            chosen_meta = meta;
        }
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let (member_id, generation_id, leader, protocol_name, members_snapshot) = {
        let mut reg = group_registries().write();
        let port_groups = reg.entry(base_port).or_default();
        let grp = port_groups.entry(group_id).or_default();

        // KIP-345 Static Membership: if a rolling-restart consumer rejoins with the same
        // `group_instance_id`, reuse its `member_id` and keep `generation_id` unchanged
        // (zero rebalance storm, zero stop-the-world pause!).
        let (member_id, is_static_rejoin) = if let Some(ref gid) = group_instance_id {
            if let Some(existing_mid) = grp.static_members.get(gid).cloned() {
                let rejoined = grp.members.contains_key(&existing_mid);
                (existing_mid, rejoined)
            } else {
                let mid = if req_member_id.is_empty() {
                    format!(
                        "{}-{}",
                        gid,
                        NEXT_MEMBER_SEQ.fetch_add(1, Ordering::Relaxed)
                    )
                } else {
                    req_member_id
                };
                grp.static_members.insert(gid.clone(), mid.clone());
                grp.member_instances.insert(mid.clone(), gid.clone());
                (mid, false)
            }
        } else {
            let mid = if req_member_id.is_empty() {
                format!(
                    "{}-{}",
                    hdr.client_id.as_deref().unwrap_or("rudis-consumer"),
                    NEXT_MEMBER_SEQ.fetch_add(1, Ordering::Relaxed)
                )
            } else {
                req_member_id
            };
            (mid, false)
        };

        let is_new_member = !grp.members.contains_key(&member_id);
        if grp.generation_id == 0 || (is_new_member && !is_static_rejoin) {
            grp.generation_id += 1;
        }
        grp.protocol_type = protocol_type.clone();
        if !chosen_proto.is_empty() {
            grp.protocol_name = chosen_proto;
        }
        if grp.leader.is_empty() || !grp.members.contains_key(&grp.leader) {
            grp.leader = member_id.clone();
        }
        grp.members.insert(member_id.clone(), chosen_meta);
        let snap: Vec<(String, Vec<u8>)> = if grp.leader == member_id {
            grp.members
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        } else {
            Vec::new()
        };
        (
            member_id,
            grp.generation_id,
            grp.leader.clone(),
            grp.protocol_name.clone(),
            snap,
        )
    };

    let mut w = KafkaWriter::with_capacity(256);
    write_response_header(&mut w, API_JOIN_GROUP, v, hdr.correlation_id);
    if v >= 2 {
        w.write_i32(0); // throttle_time_ms
    }
    w.write_i16(ERR_NONE);
    w.write_i32(generation_id);
    if v >= 7 {
        w.write_nullable_string(Some(&protocol_type), flex);
    }
    w.write_string(&protocol_name, flex);
    w.write_string(&leader, flex);
    w.write_string(&member_id, flex);
    w.write_array_len(members_snapshot.len(), flex);
    for (mid, meta) in members_snapshot {
        w.write_string(&mid, flex);
        if v >= 5 {
            w.write_nullable_string(None, flex); // group_instance_id
        }
        w.write_nullable_bytes(Some(&meta), flex);
        w.write_empty_tagged_fields(flex);
    }
    w.write_empty_tagged_fields(flex);
    Ok(w.into_framed())
}

fn handle_sync_group(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    base_port: u16,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_SYNC_GROUP, v);

    let group_id = r.read_string(flex)?;
    let _generation_id = r.read_i32()?;
    let member_id = r.read_string(flex)?;
    if v >= 3 {
        let _group_instance_id = r.read_nullable_string(flex)?;
    }
    if v >= 5 {
        let _protocol_type = r.read_nullable_string(flex)?;
        let _protocol_name = r.read_nullable_string(flex)?;
    }
    let assign_count = r.read_array_len(flex)?.unwrap_or(0);
    let mut incoming = Vec::with_capacity(assign_count);
    for _ in 0..assign_count {
        let mid = r.read_string(flex)?;
        let bytes = r.read_nullable_bytes(flex)?.unwrap_or(&[]).to_vec();
        if flex {
            r.skip_tagged_fields()?;
        }
        incoming.push((mid, bytes));
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let (protocol_type, protocol_name, assignment) = {
        let mut reg = group_registries().write();
        let port_groups = reg.entry(base_port).or_default();
        let grp = port_groups.entry(group_id).or_default();
        for (mid, bytes) in incoming {
            grp.assignments.insert(mid, bytes);
        }
        let assigned = grp.assignments.get(&member_id).cloned().unwrap_or_default();
        (
            grp.protocol_type.clone(),
            grp.protocol_name.clone(),
            assigned,
        )
    };

    let (mut w, flex) = begin_kafka_response(API_SYNC_GROUP, hdr, 128, 1);
    w.write_i16(ERR_NONE);
    if v >= 5 {
        w.write_nullable_string(Some(&protocol_type), flex);
        w.write_nullable_string(Some(&protocol_name), flex);
    }
    w.write_nullable_bytes(Some(&assignment), flex);
    Ok(finish_kafka_response(w, flex))
}

fn handle_heartbeat(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    base_port: u16,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_HEARTBEAT, v);

    let group_id = r.read_string(flex)?;
    let generation_id = r.read_i32()?;
    let member_id = r.read_string(flex)?;
    if v >= 3 && r.remaining() > 0 {
        let _group_instance_id = r.read_nullable_string(flex)?;
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let err_code = {
        let reg = group_registries().read();
        match reg.get(&base_port).and_then(|m| m.get(&group_id)) {
            Some(grp) if !grp.members.contains_key(&member_id) => ERR_UNKNOWN_MEMBER_ID,
            Some(grp) if grp.generation_id != generation_id => ERR_ILLEGAL_GENERATION,
            Some(_) => ERR_NONE,
            None => ERR_UNKNOWN_MEMBER_ID,
        }
    };

    let (mut w, flex) = begin_kafka_response(API_HEARTBEAT, hdr, 32, 1);
    w.write_i16(err_code);
    Ok(finish_kafka_response(w, flex))
}

fn handle_leave_group(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    base_port: u16,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_LEAVE_GROUP, v);

    let group_id = r.read_string(flex)?;
    let mut member_ids = Vec::new();
    if v >= 3 {
        let n = r.read_array_len(flex)?.unwrap_or(0);
        for _ in 0..n {
            let mid = r.read_string(flex)?;
            let _inst = r.read_nullable_string(flex)?;
            if flex {
                r.skip_tagged_fields()?;
            }
            member_ids.push(mid);
        }
    } else {
        member_ids.push(r.read_string(flex)?);
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    {
        let mut reg = group_registries().write();
        if let Some(grp) = reg.get_mut(&base_port).and_then(|m| m.get_mut(&group_id)) {
            for mid in &member_ids {
                grp.members.remove(mid);
                grp.assignments.remove(mid);
                if grp.leader == *mid {
                    grp.leader = grp.members.keys().next().cloned().unwrap_or_default();
                }
            }
        }
    }

    let mut w = KafkaWriter::with_capacity(64);
    write_response_header(&mut w, API_LEAVE_GROUP, v, hdr.correlation_id);
    if v >= 1 {
        w.write_i32(0); // throttle_time_ms
    }
    w.write_i16(ERR_NONE);
    if v >= 3 {
        w.write_array_len(member_ids.len(), flex);
        for mid in member_ids {
            w.write_string(&mid, flex);
            w.write_nullable_string(None, flex); // group_instance_id
            w.write_i16(ERR_NONE);
            w.write_empty_tagged_fields(flex);
        }
    }
    w.write_empty_tagged_fields(flex);
    Ok(w.into_framed())
}

async fn handle_offset_commit(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    router: &Router,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_OFFSET_COMMIT, v);

    let group_id = r.read_string(flex)?;
    if v >= 1 {
        let _generation_id = r.read_i32()?;
        let _member_id = r.read_string(flex)?;
    }
    if v >= 7 {
        let _group_instance_id = r.read_nullable_string(flex)?;
    }
    if (2..=4).contains(&v) {
        let _retention_time_ms = r.read_i64()?;
    }

    let topic_count = r.read_array_len(flex)?.unwrap_or(0);
    let mut topic_responses = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let topic = r.read_string(flex)?;
        let part_count = r.read_array_len(flex)?.unwrap_or(0);
        let mut part_resps = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let partition = r.read_i32()?;
            let committed_offset = r.read_i64()?;
            if v >= 6 {
                let _committed_leader_epoch = r.read_i32()?;
            }
            if v == 1 {
                let _commit_ts = r.read_i64()?;
            }
            let _metadata = r.read_nullable_string(flex)?;
            if flex {
                r.skip_tagged_fields()?;
            }

            let key = kafka_offset_key(&group_id, &topic, partition);
            router
                .set(key, Bytes::from(committed_offset.to_string()), None)
                .await;
            governance::record_offset_commit(&topic, partition, committed_offset);
            part_resps.push((partition, ERR_NONE));
        }
        if flex {
            r.skip_tagged_fields()?;
        }
        topic_responses.push((topic, part_resps));
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let mut w = KafkaWriter::with_capacity(128);
    write_response_header(&mut w, API_OFFSET_COMMIT, v, hdr.correlation_id);
    if v >= 3 {
        w.write_i32(0); // throttle_time_ms
    }
    w.write_array_len(topic_responses.len(), flex);
    for (topic, parts) in topic_responses {
        w.write_string(&topic, flex);
        w.write_array_len(parts.len(), flex);
        for (partition, err) in parts {
            w.write_i32(partition);
            w.write_i16(err);
            w.write_empty_tagged_fields(flex);
        }
        w.write_empty_tagged_fields(flex);
    }
    w.write_empty_tagged_fields(flex);
    Ok(w.into_framed())
}

async fn handle_offset_fetch(
    hdr: &RequestHeader,
    r: &mut KafkaReader<'_>,
    router: &Router,
) -> Result<Vec<u8>, String> {
    let v = hdr.api_version;
    let flex = is_flexible(API_OFFSET_FETCH, v);

    let group_id = r.read_string(flex)?;
    let topic_reqs = match r.read_array_len(flex)? {
        None => Vec::new(),
        Some(n) => {
            let mut list = Vec::with_capacity(n);
            for _ in 0..n {
                let topic = r.read_string(flex)?;
                let pcount = r.read_array_len(flex)?.unwrap_or(0);
                let mut parts = Vec::with_capacity(pcount);
                for _ in 0..pcount {
                    parts.push(r.read_i32()?);
                }
                if flex {
                    r.skip_tagged_fields()?;
                }
                list.push((topic, parts));
            }
            list
        }
    };
    if v >= 7 && r.remaining() > 0 {
        let _require_stable = r.read_bool()?;
    }
    if flex && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }

    let mut topic_responses = Vec::with_capacity(topic_reqs.len());
    for (topic, parts) in topic_reqs {
        let mut part_resps = Vec::with_capacity(parts.len());
        for partition in parts {
            let key = kafka_offset_key(&group_id, &topic, partition);
            let offset = match router.get(key).await {
                Some(b) => std::str::from_utf8(&b)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(-1),
                None => -1,
            };
            part_resps.push((partition, offset));
        }
        topic_responses.push((topic, part_resps));
    }

    let mut w = KafkaWriter::with_capacity(128);
    write_response_header(&mut w, API_OFFSET_FETCH, v, hdr.correlation_id);
    if v >= 3 {
        w.write_i32(0); // throttle_time_ms
    }
    w.write_array_len(topic_responses.len(), flex);
    for (topic, parts) in topic_responses {
        w.write_string(&topic, flex);
        w.write_array_len(parts.len(), flex);
        for (partition, offset) in parts {
            w.write_i32(partition);
            w.write_i64(offset);
            if v >= 5 {
                w.write_i32(-1); // committed_leader_epoch
            }
            w.write_nullable_string(None, flex); // metadata
            w.write_i16(ERR_NONE);
            w.write_empty_tagged_fields(flex);
        }
        w.write_empty_tagged_fields(flex);
    }
    if v >= 2 {
        w.write_i16(ERR_NONE); // top-level error_code
    }
    w.write_empty_tagged_fields(flex);
    Ok(w.into_framed())
}
