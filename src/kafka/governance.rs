//! Kafka Hot Partition Governance:
//! 1. Lock-free / 64-shard striped per-`(topic, partition)` hotspot telemetry.
//! 2. Produce micro-batch coalescing for multiple RecordBatch v2 frames targeting
//!    the same `(topic, partition)`.
//! 3. Structured JSON hotspot report for Ops MCP (`rudis_inspect_hotspots` /
//!    `rudis_diagnose_all`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::{Bytes, BytesMut};
use parking_lot::RwLock;
use serde_json::{Value, json};

use crate::kafka::protocol::{
    ERR_CORRUPT_MESSAGE, ERR_INVALID_REQUEST, KafkaReader, KafkaWriter, crc32c,
};

const HOTSPOT_SHARDS: usize = 64;
/// Skew ratio (`max_partition_produce_bytes / avg_partition_produce_bytes`) at or
/// above which a partition is flagged as `HOT_PARTITION`.
pub const HOT_PARTITION_SKEW_THRESHOLD: f64 = 3.0;
/// Maximum combined byte size for merging multiple uncompressed RecordBatch v2
/// frames into a single RecordBatch v2 header (4 MiB).
const MAX_COALESCED_BATCH_BYTES: usize = 4 * 1024 * 1024;

/// Lock-free atomic telemetry counters for a single `(topic, partition)`.
#[derive(Debug, Default)]
pub struct PartitionHotspotCounters {
    pub produce_reqs: AtomicU64,
    pub produce_records: AtomicU64,
    pub produce_bytes: AtomicU64,
    pub coalesced_batches: AtomicU64,
    pub fetch_reqs: AtomicU64,
    pub fetch_bytes: AtomicU64,
    pub high_watermark: AtomicU64,
    pub max_consumer_lag: AtomicU64,
}

type ShardMap = HashMap<String, HashMap<i32, Arc<PartitionHotspotCounters>>>;

/// 64-shard striped tracker for per-`(topic, partition)` hotspot telemetry.
pub struct HotPartitionTracker {
    shards: Vec<RwLock<ShardMap>>,
}

impl HotPartitionTracker {
    pub fn new() -> Self {
        let mut shards = Vec::with_capacity(HOTSPOT_SHARDS);
        for _ in 0..HOTSPOT_SHARDS {
            shards.push(RwLock::new(HashMap::new()));
        }
        Self { shards }
    }

    #[inline]
    fn shard_idx(topic: &str, partition: i32) -> usize {
        (fxhash::hash(&(topic, partition))) & (HOTSPOT_SHARDS - 1)
    }

    #[inline]
    fn with_counters<F: FnOnce(&PartitionHotspotCounters)>(
        &self,
        topic: &str,
        partition: i32,
        f: F,
    ) {
        let shard = &self.shards[Self::shard_idx(topic, partition)];
        {
            let guard = shard.read();
            if let Some(c) = guard.get(topic).and_then(|pm| pm.get(&partition)) {
                f(c);
                return;
            }
        }
        let counter = {
            let mut guard = shard.write();
            guard
                .entry(topic.to_string())
                .or_default()
                .entry(partition)
                .or_insert_with(|| Arc::new(PartitionHotspotCounters::default()))
                .clone()
        };
        f(&counter);
    }

    #[inline]
    pub fn record_produce(
        &self,
        topic: &str,
        partition: i32,
        records: u64,
        bytes: u64,
        new_hwm: u64,
        coalesced: u64,
    ) {
        self.with_counters(topic, partition, |c| {
            c.produce_reqs.fetch_add(1, Ordering::Relaxed);
            c.produce_records.fetch_add(records, Ordering::Relaxed);
            c.produce_bytes.fetch_add(bytes, Ordering::Relaxed);
            if coalesced > 0 {
                c.coalesced_batches.fetch_add(coalesced, Ordering::Relaxed);
            }
            c.high_watermark.fetch_max(new_hwm, Ordering::Relaxed);
        });
    }

    #[inline]
    pub fn record_coalesced_batches(&self, topic: &str, partition: i32, coalesced: u64) {
        if coalesced == 0 {
            return;
        }
        self.with_counters(topic, partition, |c| {
            c.coalesced_batches.fetch_add(coalesced, Ordering::Relaxed);
        });
    }

    #[inline]
    pub fn record_fetch(
        &self,
        topic: &str,
        partition: i32,
        fetch_offset: u64,
        bytes: u64,
        hwm: u64,
    ) {
        self.with_counters(topic, partition, |c| {
            c.fetch_reqs.fetch_add(1, Ordering::Relaxed);
            c.fetch_bytes.fetch_add(bytes, Ordering::Relaxed);
            let observed_hwm = c.high_watermark.fetch_max(hwm, Ordering::Relaxed).max(hwm);
            let lag = observed_hwm.saturating_sub(fetch_offset);
            c.max_consumer_lag.fetch_max(lag, Ordering::Relaxed);
        });
    }

    #[inline]
    pub fn record_offset_commit(&self, topic: &str, partition: i32, committed_offset: i64) {
        let committed = committed_offset.max(0) as u64;
        self.with_counters(topic, partition, |c| {
            let hwm = c.high_watermark.load(Ordering::Relaxed);
            let lag = hwm.saturating_sub(committed);
            c.max_consumer_lag.fetch_max(lag, Ordering::Relaxed);
        });
    }

    /// Generates a ranked JSON hotspot report across all tracked `(topic, partition)` entries.
    pub fn report(&self, top_k: usize) -> Value {
        struct EntrySnap {
            topic: String,
            partition: i32,
            produce_reqs: u64,
            produce_records: u64,
            produce_bytes: u64,
            coalesced_batches: u64,
            fetch_reqs: u64,
            fetch_bytes: u64,
            high_watermark: u64,
            max_consumer_lag: u64,
        }

        let mut snaps: Vec<EntrySnap> = Vec::new();
        for shard in &self.shards {
            let guard = shard.read();
            for (topic, parts) in guard.iter() {
                for (&partition, c) in parts {
                    snaps.push(EntrySnap {
                        topic: topic.clone(),
                        partition,
                        produce_reqs: c.produce_reqs.load(Ordering::Relaxed),
                        produce_records: c.produce_records.load(Ordering::Relaxed),
                        produce_bytes: c.produce_bytes.load(Ordering::Relaxed),
                        coalesced_batches: c.coalesced_batches.load(Ordering::Relaxed),
                        fetch_reqs: c.fetch_reqs.load(Ordering::Relaxed),
                        fetch_bytes: c.fetch_bytes.load(Ordering::Relaxed),
                        high_watermark: c.high_watermark.load(Ordering::Relaxed),
                        max_consumer_lag: c.max_consumer_lag.load(Ordering::Relaxed),
                    });
                }
            }
        }

        let total_partitions_tracked = snaps.len();
        let total_produce_reqs: u64 = snaps.iter().map(|s| s.produce_reqs).sum();
        let total_produce_records: u64 = snaps.iter().map(|s| s.produce_records).sum();
        let total_produce_bytes: u64 = snaps.iter().map(|s| s.produce_bytes).sum();
        let total_coalesced_batches: u64 = snaps.iter().map(|s| s.coalesced_batches).sum();
        let total_fetch_reqs: u64 = snaps.iter().map(|s| s.fetch_reqs).sum();
        let total_fetch_bytes: u64 = snaps.iter().map(|s| s.fetch_bytes).sum();

        let max_produce_bytes: u64 = snaps.iter().map(|s| s.produce_bytes).max().unwrap_or(0);
        let avg_produce_bytes: f64 = if total_partitions_tracked > 0 {
            total_produce_bytes as f64 / total_partitions_tracked as f64
        } else {
            0.0
        };
        let skew_ratio: f64 = if avg_produce_bytes > 0.0 {
            max_produce_bytes as f64 / avg_produce_bytes
        } else {
            0.0
        };

        // Rank by total traffic bytes (produce + fetch) desc, then max_consumer_lag desc,
        // then total requests desc, then deterministic (topic, partition) asc.
        snaps.sort_by(|a, b| {
            let a_bytes = a.produce_bytes.saturating_add(a.fetch_bytes);
            let b_bytes = b.produce_bytes.saturating_add(b.fetch_bytes);
            b_bytes
                .cmp(&a_bytes)
                .then_with(|| b.max_consumer_lag.cmp(&a.max_consumer_lag))
                .then_with(|| {
                    let a_reqs = a.produce_reqs.saturating_add(a.fetch_reqs);
                    let b_reqs = b.produce_reqs.saturating_add(b.fetch_reqs);
                    b_reqs.cmp(&a_reqs)
                })
                .then_with(|| a.topic.cmp(&b.topic))
                .then_with(|| a.partition.cmp(&b.partition))
        });

        let mut hot_partition_count = 0usize;
        let top_hot_partitions: Vec<Value> = snaps
            .iter()
            .map(|s| {
                let part_skew = if avg_produce_bytes > 0.0 {
                    s.produce_bytes as f64 / avg_produce_bytes
                } else {
                    0.0
                };
                let is_hot = part_skew >= HOT_PARTITION_SKEW_THRESHOLD;
                if is_hot {
                    hot_partition_count += 1;
                }
                (s, part_skew, is_hot)
            })
            .take(top_k)
            .map(|(s, part_skew, is_hot)| {
                json!({
                    "topic": s.topic,
                    "partition": s.partition,
                    "status": if is_hot { "HOT_PARTITION" } else { "NORMAL" },
                    "hot": is_hot,
                    "skew_ratio": part_skew,
                    "produce_reqs": s.produce_reqs,
                    "produce_records": s.produce_records,
                    "produce_bytes": s.produce_bytes,
                    "coalesced_batches": s.coalesced_batches,
                    "fetch_reqs": s.fetch_reqs,
                    "fetch_bytes": s.fetch_bytes,
                    "high_watermark": s.high_watermark,
                    "max_consumer_lag": s.max_consumer_lag,
                })
            })
            .collect();

        json!({
            "total_partitions_tracked": total_partitions_tracked,
            "total_produce_reqs": total_produce_reqs,
            "total_produce_records": total_produce_records,
            "total_produce_bytes": total_produce_bytes,
            "total_coalesced_batches": total_coalesced_batches,
            "total_fetch_reqs": total_fetch_reqs,
            "total_fetch_bytes": total_fetch_bytes,
            "skew_ratio": skew_ratio,
            "skew_threshold": HOT_PARTITION_SKEW_THRESHOLD,
            "hot_partition_count": hot_partition_count,
            "top_hot_partitions": top_hot_partitions,
        })
    }

    #[cfg(test)]
    pub fn clear(&self) {
        for shard in &self.shards {
            shard.write().clear();
        }
    }
}

impl Default for HotPartitionTracker {
    fn default() -> Self {
        Self::new()
    }
}

static GLOBAL_HOT_PARTITIONS: OnceLock<HotPartitionTracker> = OnceLock::new();

#[inline]
fn global_tracker() -> &'static HotPartitionTracker {
    GLOBAL_HOT_PARTITIONS.get_or_init(HotPartitionTracker::new)
}

/// Parses `(topic, partition)` from a Rudis Kafka stream key `__kafka:<topic>:<partition>`.
#[inline]
pub fn parse_topic_partition_from_stream_key(key: &[u8]) -> Option<(&str, i32)> {
    let s = std::str::from_utf8(key).ok()?;
    let rest = s.strip_prefix("__kafka:")?;
    let (topic, part_str) = rest.rsplit_once(':')?;
    let partition = part_str.parse::<i32>().ok()?;
    Some((topic, partition))
}

#[inline]
pub fn record_produce(
    topic: &str,
    partition: i32,
    records: u64,
    bytes: u64,
    new_hwm: u64,
    coalesced: u64,
) {
    global_tracker().record_produce(topic, partition, records, bytes, new_hwm, coalesced);
}

#[inline]
pub fn record_produce_for_key(key: &[u8], records: u64, bytes: u64, new_hwm: u64, coalesced: u64) {
    if let Some((topic, partition)) = parse_topic_partition_from_stream_key(key) {
        global_tracker().record_produce(topic, partition, records, bytes, new_hwm, coalesced);
    }
}

#[inline]
pub fn record_coalesced_batches(topic: &str, partition: i32, coalesced: u64) {
    global_tracker().record_coalesced_batches(topic, partition, coalesced);
}

#[inline]
pub fn record_fetch(topic: &str, partition: i32, fetch_offset: u64, bytes: u64, hwm: u64) {
    global_tracker().record_fetch(topic, partition, fetch_offset, bytes, hwm);
}

#[inline]
pub fn record_offset_commit(topic: &str, partition: i32, committed_offset: i64) {
    global_tracker().record_offset_commit(topic, partition, committed_offset);
}

/// Returns a structured JSON hotspot report for all tracked Kafka `(topic, partition)` pairs.
pub fn hot_partitions_report(top_k: usize) -> Value {
    global_tracker().report(top_k)
}

// ---------------------------------------------------------------------------
// Produce Micro-Batch Coalescing
// ---------------------------------------------------------------------------

/// Result of coalescing one or more RecordBatch v2 payloads targeting the same
/// `(topic, partition)`.
#[derive(Debug, Clone)]
pub struct CoalescedProduceBatch {
    /// Single contiguous RecordBatch v2 payload ready for atomic append/WAL/replication.
    pub payload: Bytes,
    /// Total number of records across all coalesced frames.
    pub total_records: u32,
    /// Total number of RecordBatch v2 frames present in the input.
    pub input_batches: usize,
    /// True if multiple frames were merged into a single RecordBatch v2 header;
    /// false if kept as a single original frame or concatenated frame boundaries.
    pub merged_into_single_frame: bool,
    /// Relative record offset of each input slice in `batches` (so callers fanning
    /// out `ProduceResponse` base offsets assign `assigned_base + entry_record_offsets[i]`).
    pub entry_record_offsets: Vec<u64>,
}

/// O(1) check for whether a raw RecordBatch v2 buffer contains more than one
/// concatenated frame.
#[inline]
pub fn has_multiple_frames(raw: &[u8]) -> bool {
    if raw.len() < 61 {
        return false;
    }
    let batch_len = i32::from_be_bytes(raw[8..12].try_into().unwrap());
    if batch_len < 49 {
        return false;
    }
    let Some(first_end) = 12usize.checked_add(batch_len as usize) else {
        return false;
    };
    first_end < raw.len()
}

struct ParsedFrameMeta<'a> {
    attributes: i16,
    base_timestamp: i64,
    max_timestamp: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    records_count: i32,
    records_bytes: &'a [u8],
}

/// Coalesces one or more RecordBatch v2 payloads targeting the same `(topic, partition)`
/// into a single contiguous append/replication frame while preserving exact offset ordering,
/// record payloads, headers, timestamps, and `acks` / transactional / idempotent semantics.
///
/// - When `batches` contains a single slice with a single frame, returns zero-copy without
///   re-encoding.
/// - When multiple uncompressed, non-transactional, non-control frames are compatible
///   (non-idempotent `producer_id == -1`, or identical `(producer_id, producer_epoch)` with
///   strictly contiguous `base_sequence`), merges them into a single RecordBatch v2 frame
///   with one header and one CRC32C.
/// - Otherwise (e.g., compressed LZ4, transactional, control, or mixed producer IDs),
///   concatenates the validated frames into a single contiguous `Bytes` buffer so the
///   partition still performs a single append / WAL write / replication frame.
pub fn coalesce_produce_batches(batches: &[Bytes]) -> Result<CoalescedProduceBatch, i16> {
    if batches.is_empty() {
        return Err(ERR_CORRUPT_MESSAGE);
    }

    // Fast path: 1 slice containing 1 frame -> zero-copy return.
    if batches.len() == 1 && !has_multiple_frames(&batches[0]) {
        let raw = &batches[0];
        if raw.len() < 61 {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let batch_len_i32 = i32::from_be_bytes(raw[8..12].try_into().unwrap());
        if batch_len_i32 < 49 || 12usize.saturating_add(batch_len_i32 as usize) != raw.len() {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let records_count = i32::from_be_bytes(raw[57..61].try_into().unwrap());
        if records_count <= 0 {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        return Ok(CoalescedProduceBatch {
            payload: batches[0].clone(),
            total_records: records_count as u32,
            input_batches: 1,
            merged_into_single_frame: false,
            entry_record_offsets: vec![0],
        });
    }

    let mut frames: Vec<ParsedFrameMeta<'_>> = Vec::with_capacity(batches.len());
    let mut entry_record_offsets: Vec<u64> = Vec::with_capacity(batches.len());
    let mut total_records: u64 = 0;
    let mut total_bytes: usize = 0;

    for slice in batches {
        if slice.len() < 61 {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        entry_record_offsets.push(total_records);
        total_bytes = total_bytes.saturating_add(slice.len());

        let mut pos = 0usize;
        while pos < slice.len() {
            if slice.len() - pos < 61 {
                return Err(ERR_CORRUPT_MESSAGE);
            }
            let batch_len_i32 = i32::from_be_bytes(slice[pos + 8..pos + 12].try_into().unwrap());
            if batch_len_i32 < 49 {
                return Err(ERR_CORRUPT_MESSAGE);
            }
            let Some(frame_end) = pos
                .checked_add(12)
                .and_then(|v| v.checked_add(batch_len_i32 as usize))
            else {
                return Err(ERR_CORRUPT_MESSAGE);
            };
            if frame_end > slice.len() {
                return Err(ERR_CORRUPT_MESSAGE);
            }
            let magic = slice[pos + 16] as i8;
            if magic != 2 {
                return Err(ERR_INVALID_REQUEST);
            }
            let expected_crc = u32::from_be_bytes(slice[pos + 17..pos + 21].try_into().unwrap());
            let actual_crc = crc32c(&slice[pos + 21..frame_end]);
            if actual_crc != expected_crc {
                return Err(ERR_CORRUPT_MESSAGE);
            }
            let attributes = i16::from_be_bytes(slice[pos + 21..pos + 23].try_into().unwrap());
            let base_timestamp = i64::from_be_bytes(slice[pos + 27..pos + 35].try_into().unwrap());
            let max_timestamp = i64::from_be_bytes(slice[pos + 35..pos + 43].try_into().unwrap());
            let producer_id = i64::from_be_bytes(slice[pos + 43..pos + 51].try_into().unwrap());
            let producer_epoch = i16::from_be_bytes(slice[pos + 51..pos + 53].try_into().unwrap());
            let base_sequence = i32::from_be_bytes(slice[pos + 53..pos + 57].try_into().unwrap());
            let records_count = i32::from_be_bytes(slice[pos + 57..pos + 61].try_into().unwrap());
            if records_count <= 0 {
                return Err(ERR_CORRUPT_MESSAGE);
            }
            total_records = total_records.saturating_add(records_count as u64);
            frames.push(ParsedFrameMeta {
                attributes,
                base_timestamp,
                max_timestamp,
                producer_id,
                producer_epoch,
                base_sequence,
                records_count,
                records_bytes: &slice[pos + 61..frame_end],
            });
            pos = frame_end;
        }
    }

    let input_batches = frames.len();
    let total_records_u32 = u32::try_from(total_records).map_err(|_| ERR_INVALID_REQUEST)?;

    // Determine whether all frames can be safely merged into a single RecordBatch v2 header.
    let can_merge_single_frame = input_batches > 1
        && total_bytes <= MAX_COALESCED_BATCH_BYTES
        && i32::try_from(total_records).is_ok()
        && frames.iter().all(|f| f.attributes == 0)
        && {
            let first = &frames[0];
            if first.producer_id < 0 {
                frames.iter().all(|f| f.producer_id < 0)
            } else {
                let mut expected_seq = first.base_sequence;
                let mut ok = first.base_sequence >= 0;
                for f in &frames {
                    if f.producer_id != first.producer_id
                        || f.producer_epoch != first.producer_epoch
                        || f.base_sequence != expected_seq
                    {
                        ok = false;
                        break;
                    }
                    expected_seq = expected_seq.wrapping_add(f.records_count);
                }
                ok
            }
        };

    if can_merge_single_frame && let Ok(merged) = merge_uncompressed_frames(&frames, total_records)
    {
        return Ok(CoalescedProduceBatch {
            payload: merged,
            total_records: total_records_u32,
            input_batches,
            merged_into_single_frame: true,
            entry_record_offsets,
        });
    }

    // Fallback: concatenate into a single contiguous Bytes buffer (preserving exact frame
    // boundaries for compressed / transactional / mixed-producer batches).
    let payload = if batches.len() == 1 {
        batches[0].clone()
    } else {
        let mut combined = BytesMut::with_capacity(total_bytes);
        for slice in batches {
            combined.extend_from_slice(slice);
        }
        combined.freeze()
    };

    Ok(CoalescedProduceBatch {
        payload,
        total_records: total_records_u32,
        input_batches,
        merged_into_single_frame: false,
        entry_record_offsets,
    })
}

fn merge_uncompressed_frames(
    frames: &[ParsedFrameMeta<'_>],
    total_records: u64,
) -> Result<Bytes, i16> {
    let first = &frames[0];
    let merged_base_ts = first.base_timestamp;
    let merged_max_ts = frames
        .iter()
        .map(|f| f.max_timestamp)
        .max()
        .unwrap_or(merged_base_ts);
    let last_offset_delta = (total_records - 1) as i32;

    let est_body_len: usize = 40
        + frames
            .iter()
            .map(|f| f.records_bytes.len() + 8)
            .sum::<usize>();
    let mut body = KafkaWriter::with_capacity(est_body_len);
    body.write_i16(0); // attributes = 0 (uncompressed, non-transactional, non-control)
    body.write_i32(last_offset_delta);
    body.write_i64(merged_base_ts);
    body.write_i64(merged_max_ts);
    body.write_i64(first.producer_id);
    body.write_i16(first.producer_epoch);
    body.write_i32(first.base_sequence);
    body.write_i32(total_records as i32);

    let mut rec_buf = KafkaWriter::with_capacity(128);
    let mut running_offset_delta: i64 = 0;

    for frame in frames {
        let mut rec_stream = KafkaReader::new(frame.records_bytes);
        for _ in 0..frame.records_count {
            let rec_len = rec_stream.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;
            if rec_len < 0 || (rec_len as usize) > rec_stream.remaining() {
                return Err(ERR_CORRUPT_MESSAGE);
            }
            let rec_slice = rec_stream
                .read_bytes_exact(rec_len as usize)
                .map_err(|_| ERR_CORRUPT_MESSAGE)?;
            let mut rr = KafkaReader::new(rec_slice);
            let rec_attr = rr.read_i8().map_err(|_| ERR_CORRUPT_MESSAGE)?;
            let ts_delta = rr.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;
            let _old_off_delta = rr.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;
            let verbatim_tail = rr
                .read_bytes_exact(rr.remaining())
                .map_err(|_| ERR_CORRUPT_MESSAGE)?;

            let abs_ts = frame.base_timestamp.saturating_add(ts_delta);
            let new_ts_delta = abs_ts.saturating_sub(merged_base_ts);

            rec_buf.buf.clear();
            rec_buf.write_i8(rec_attr);
            rec_buf.write_varint(new_ts_delta);
            rec_buf.write_varint(running_offset_delta);
            rec_buf.buf.extend_from_slice(verbatim_tail);

            body.write_varint(rec_buf.buf.len() as i64);
            body.buf.extend_from_slice(&rec_buf.buf);
            running_offset_delta += 1;
        }
    }

    let crc = crc32c(&body.buf);
    let batch_length = (9 + body.buf.len()) as i32;
    let mut out = BytesMut::with_capacity(12 + batch_length as usize);
    out.extend_from_slice(&0i64.to_be_bytes()); // base_offset patched on append
    out.extend_from_slice(&batch_length.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes()); // partition_leader_epoch
    out.extend_from_slice(&[2u8]); // magic = 2
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&body.buf);
    Ok(out.freeze())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kafka::log::validate_and_patch_raw_batches;
    use crate::kafka::protocol::{
        KafkaRecord, decode_record_batches, encode_record_batch, encode_record_batch_with_options,
    };

    #[test]
    fn test_hot_partition_skew_ratio_and_flagging() {
        let tracker = HotPartitionTracker::new();

        // 4 partitions: partition 0 receives 90% of produce bytes (9000 vs 333/333/334).
        tracker.record_produce("orders", 0, 90, 9000, 90, 3);
        tracker.record_produce("orders", 1, 3, 333, 3, 0);
        tracker.record_produce("orders", 2, 3, 333, 3, 0);
        tracker.record_produce("orders", 3, 4, 334, 4, 0);

        // Fetch & OffsetCommit lag updates on partition 0.
        tracker.record_fetch("orders", 0, 20, 4096, 90);
        tracker.record_offset_commit("orders", 0, 10);

        let report = tracker.report(10);
        assert_eq!(report["total_partitions_tracked"], 4);
        assert_eq!(report["total_produce_reqs"], 4);
        assert_eq!(report["total_produce_bytes"], 10000);
        assert_eq!(report["total_coalesced_batches"], 3);
        assert_eq!(report["hot_partition_count"], 1);

        // avg = 2500, max = 9000 -> skew_ratio = 3.6 >= 3.0
        let skew = report["skew_ratio"].as_f64().unwrap();
        assert!(
            (skew - 3.6).abs() < 1e-6,
            "expected skew_ratio ~3.6, got {}",
            skew
        );

        let top = report["top_hot_partitions"].as_array().unwrap();
        assert_eq!(top.len(), 4);
        assert_eq!(top[0]["topic"], "orders");
        assert_eq!(top[0]["partition"], 0);
        assert_eq!(top[0]["status"], "HOT_PARTITION");
        assert_eq!(top[0]["hot"], true);
        assert_eq!(top[0]["produce_bytes"], 9000);
        assert_eq!(top[0]["coalesced_batches"], 3);
        assert_eq!(top[0]["fetch_reqs"], 1);
        assert_eq!(top[0]["fetch_bytes"], 4096);
        assert_eq!(top[0]["high_watermark"], 90);
        // OffsetCommit at 10 with HWM 90 -> max_consumer_lag = 80
        assert_eq!(top[0]["max_consumer_lag"], 80);

        // Non-hot partitions should be marked NORMAL.
        for item in &top[1..] {
            assert_eq!(item["status"], "NORMAL");
            assert_eq!(item["hot"], false);
        }
    }

    #[test]
    fn test_hot_partition_balanced_traffic_no_alert() {
        let tracker = HotPartitionTracker::new();
        for p in 0..4 {
            tracker.record_produce("events", p, 10, 1000, 10, 0);
        }
        let report = tracker.report(10);
        assert_eq!(report["total_partitions_tracked"], 4);
        assert_eq!(report["hot_partition_count"], 0);
        let skew = report["skew_ratio"].as_f64().unwrap();
        assert!((skew - 1.0).abs() < 1e-6);
        for item in report["top_hot_partitions"].as_array().unwrap() {
            assert_eq!(item["status"], "NORMAL");
        }
    }

    #[test]
    fn test_coalesce_produce_batches_merges_uncompressed_and_preserves_payload() {
        let b1 = Bytes::from(encode_record_batch(&[
            KafkaRecord {
                offset: 0,
                timestamp_ms: 1_700_000_000_000,
                key: Some(Bytes::from_static(b"k1")),
                value: Some(Bytes::from_static(b"v1")),
            },
            KafkaRecord {
                offset: 1,
                timestamp_ms: 1_700_000_000_010,
                key: Some(Bytes::from_static(b"k2")),
                value: Some(Bytes::from_static(b"v2")),
            },
        ]));
        let b2 = Bytes::from(encode_record_batch(&[KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_000_050,
            key: None,
            value: Some(Bytes::from_static(b"v3")),
        }]));
        let b3 = Bytes::from(encode_record_batch(&[KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_000_090,
            key: Some(Bytes::from_static(b"k4")),
            value: None,
        }]));

        let coalesced = coalesce_produce_batches(&[b1, b2, b3]).unwrap();
        assert!(coalesced.merged_into_single_frame);
        assert_eq!(coalesced.input_batches, 3);
        assert_eq!(coalesced.total_records, 4);
        assert_eq!(coalesced.entry_record_offsets, vec![0, 2, 3]);
        assert!(!has_multiple_frames(&coalesced.payload));

        // Patch base_offset to 100 and verify CRC + decoded records!
        let (rec_count, patched) = validate_and_patch_raw_batches(coalesced.payload, 100).unwrap();
        assert_eq!(rec_count, 4);

        let decoded = decode_record_batches(&patched).unwrap();
        assert_eq!(decoded.len(), 4);
        assert_eq!(decoded[0].offset, 100);
        assert_eq!(decoded[0].timestamp_ms, 1_700_000_000_000);
        assert_eq!(decoded[0].key.as_deref(), Some(&b"k1"[..]));
        assert_eq!(decoded[0].value.as_deref(), Some(&b"v1"[..]));

        assert_eq!(decoded[1].offset, 101);
        assert_eq!(decoded[1].timestamp_ms, 1_700_000_000_010);
        assert_eq!(decoded[1].key.as_deref(), Some(&b"k2"[..]));
        assert_eq!(decoded[1].value.as_deref(), Some(&b"v2"[..]));

        assert_eq!(decoded[2].offset, 102);
        assert_eq!(decoded[2].timestamp_ms, 1_700_000_000_050);
        assert_eq!(decoded[2].key, None);
        assert_eq!(decoded[2].value.as_deref(), Some(&b"v3"[..]));

        assert_eq!(decoded[3].offset, 103);
        assert_eq!(decoded[3].timestamp_ms, 1_700_000_000_090);
        assert_eq!(decoded[3].key.as_deref(), Some(&b"k4"[..]));
        assert_eq!(decoded[3].value, None);
    }

    #[test]
    fn test_coalesce_produce_batches_transactional_preserves_frame_boundaries() {
        // Transactional batches (attributes = 0x0010) must NOT be merged into one header,
        // but ARE concatenated into a single contiguous buffer with exact offsets.
        let t1 = Bytes::from(encode_record_batch_with_options(
            &[KafkaRecord {
                offset: 0,
                timestamp_ms: 1000,
                key: Some(Bytes::from_static(b"tk1")),
                value: Some(Bytes::from_static(b"tv1")),
            }],
            0x0010,
            42,
            0,
            0,
        ));
        let t2 = Bytes::from(encode_record_batch_with_options(
            &[KafkaRecord {
                offset: 0,
                timestamp_ms: 1005,
                key: Some(Bytes::from_static(b"tk2")),
                value: Some(Bytes::from_static(b"tv2")),
            }],
            0x0010,
            42,
            0,
            1,
        ));

        let coalesced = coalesce_produce_batches(&[t1, t2]).unwrap();
        assert!(!coalesced.merged_into_single_frame);
        assert_eq!(coalesced.input_batches, 2);
        assert_eq!(coalesced.total_records, 2);
        assert_eq!(coalesced.entry_record_offsets, vec![0, 1]);
        assert!(has_multiple_frames(&coalesced.payload));

        let (rec_count, patched) = validate_and_patch_raw_batches(coalesced.payload, 50).unwrap();
        assert_eq!(rec_count, 2);
        let decoded = decode_record_batches(&patched).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].offset, 50);
        assert_eq!(decoded[1].offset, 51);
        assert_eq!(decoded[0].value.as_deref(), Some(&b"tv1"[..]));
        assert_eq!(decoded[1].value.as_deref(), Some(&b"tv2"[..]));
    }

    #[test]
    fn test_parse_topic_partition_from_stream_key() {
        assert_eq!(
            parse_topic_partition_from_stream_key(b"__kafka:orders:0"),
            Some(("orders", 0))
        );
        assert_eq!(
            parse_topic_partition_from_stream_key(b"__kafka:ns:topic:12"),
            Some(("ns:topic", 12))
        );
        assert_eq!(parse_topic_partition_from_stream_key(b"plain:key"), None);
    }
}
