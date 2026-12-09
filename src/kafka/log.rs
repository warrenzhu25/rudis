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
use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{IoSlice, Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::{Bytes, BytesMut};
use parking_lot::RwLock;

use crate::kafka::protocol::{
    ERR_CORRUPT_MESSAGE, ERR_INVALID_REQUEST, KafkaRecord, crc32c, decode_record_batches,
};
use crate::table::{StreamId, TIER_TYPE_STREAM_CHUNK, TieredPointer};
use crate::tiering::ShardTierManager;

/// Per-shard raw segment byte cache budget (16 MiB).
const RAW_CACHE_BUDGET_BYTES: usize = 16 * 1024 * 1024;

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
// Per-shard WAL writer (thread-local, zero locks!)
// ---------------------------------------------------------------------------

struct ShardWal {
    file: File,
    write_pos: u64,
}

impl ShardWal {
    fn open(dir: &Path, port: u16, shard_id: usize) -> std::io::Result<Self> {
        let _ = std::fs::create_dir_all(dir);
        let path = dir.join(format!("rudis_kafka_wal_{}_s{}.log", port, shard_id));
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(path)?;
        let write_pos = file.metadata()?.len();
        Ok(Self { file, write_pos })
    }

    /// Appends one `KWAL` frame using a single `writev()` syscall and returns
    /// the exact byte offset of `raw_batch` inside the WAL file (enabling
    /// zero-double-write WAL-as-Segment reads via `pread`).
    fn append(
        &mut self,
        key: &[u8],
        base_offset: u64,
        raw_batch: &[u8],
        fsync: bool,
    ) -> std::io::Result<u64> {
        let mut hdr = [0u8; 20];
        hdr[0..4].copy_from_slice(b"KWAL");
        hdr[4..8].copy_from_slice(&(key.len() as u32).to_le_bytes());
        hdr[8..12].copy_from_slice(&(raw_batch.len() as u32).to_le_bytes());
        hdr[12..20].copy_from_slice(&base_offset.to_le_bytes());
        let batch_file_offset = self.write_pos + 20 + key.len() as u64;
        // Single writev() syscall instead of 3 separate write() syscalls.
        let mut slices = [
            IoSlice::new(&hdr),
            IoSlice::new(key),
            IoSlice::new(raw_batch),
        ];
        let frame_len = hdr.len() + key.len() + raw_batch.len();
        let mut total_left = frame_len;
        let mut idx = 0usize;
        while total_left > 0 {
            let n = self.file.write_vectored(&slices[idx..])?;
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
        self.write_pos += frame_len as u64;
        if fsync {
            self.file.sync_data()?;
        }
        Ok(batch_file_offset)
    }

    #[cfg(unix)]
    fn pread_into(&self, offset: u64, dst: &mut [u8]) -> std::io::Result<()> {
        self.file.read_exact_at(dst, offset)
    }

    #[cfg(not(unix))]
    fn pread_into(&mut self, offset: u64, dst: &mut [u8]) -> std::io::Result<()> {
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.read_exact(dst)
    }
}

thread_local! {
    static SHARD_WALS: RefCell<HashMap<(u16, usize), ShardWal>> = RefCell::new(HashMap::new());
}

fn append_shard_wal(
    port: u16,
    shard_id: usize,
    key: &[u8],
    base_offset: u64,
    raw_batch: &[u8],
    mode: KafkaWalSync,
) -> Result<Option<u64>, String> {
    if mode == KafkaWalSync::None {
        return Ok(None);
    }
    SHARD_WALS.with(|cell| {
        let mut map = cell.borrow_mut();
        if let std::collections::hash_map::Entry::Vacant(e) = map.entry((port, shard_id)) {
            let dir = crate::config::data_dir(port);
            let wal = ShardWal::open(&dir, port, shard_id)
                .map_err(|err| format!("open kafka wal: {}", err))?;
            e.insert(wal);
        }
        let wal = map.get_mut(&(port, shard_id)).unwrap();
        let off = wal
            .append(key, base_offset, raw_batch, mode == KafkaWalSync::Fsync)
            .map_err(|e| format!("write kafka wal: {}", e))?;
        Ok(Some(off))
    })
}

fn read_wal_batch_into(port: u16, shard_id: usize, file_offset: u64, dst: &mut [u8]) -> bool {
    SHARD_WALS.with(|cell| {
        let mut map = cell.borrow_mut();
        if let std::collections::hash_map::Entry::Vacant(e) = map.entry((port, shard_id)) {
            let dir = crate::config::data_dir(port);
            let Ok(wal) = ShardWal::open(&dir, port, shard_id) else {
                return false;
            };
            e.insert(wal);
        }
        let Some(wal) = map.get_mut(&(port, shard_id)) else {
            return false;
        };
        wal.pread_into(file_offset, dst).is_ok()
    })
}

/// Startup crash recovery: scans this shard's `rudis_kafka_wal_{port}_s{shard_id}.log`
/// (if present), validates every `KWAL` frame and its SSE4.2 CRC32C, cleanly truncates
/// any torn tail frame from an abrupt crash (`kill -9` / power loss), registers topics
/// in `TOPIC_REGISTRIES`, and indexes recovered batches as zero-RAM `WalBatchRef`s.
pub fn recover_shard_wal_on_shard(base_port: u16, shard_id: usize) -> usize {
    let dir = crate::config::data_dir(base_port);
    let path = dir.join(format!("rudis_kafka_wal_{}_s{}.log", base_port, shard_id));
    if !path.exists() {
        return 0;
    }
    let Ok(mut file) = OpenOptions::new().read(true).write(true).open(&path) else {
        return 0;
    };
    let Ok(file_len) = file.metadata().map(|m| m.len()) else {
        return 0;
    };
    if file_len == 0 {
        return 0;
    }

    let mut pos = 0u64;
    let mut recovered_batches = 0usize;
    let mut hdr = [0u8; 20];

    while pos + 20 <= file_len {
        if file.seek(SeekFrom::Start(pos)).is_err() || file.read_exact(&mut hdr).is_err() {
            break;
        }
        if &hdr[0..4] != b"KWAL" {
            break;
        }
        let key_len = u32::from_le_bytes(hdr[4..8].try_into().unwrap()) as usize;
        let batch_len = u32::from_le_bytes(hdr[8..12].try_into().unwrap()) as usize;
        let base_offset = u64::from_le_bytes(hdr[12..20].try_into().unwrap());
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
        let mut frame_valid = true;
        while bpos < batch_buf.len() {
            if batch_buf.len() - bpos < 61 {
                frame_valid = false;
                break;
            }
            let blen_i32 = i32::from_be_bytes(batch_buf[bpos + 8..bpos + 12].try_into().unwrap());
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
            let recs = i32::from_be_bytes(batch_buf[bpos + 57..bpos + 61].try_into().unwrap());
            if recs <= 0 {
                frame_valid = false;
                break;
            }
            total_records += recs as u32;
            bpos += 12 + blen;
        }
        if !frame_valid || total_records == 0 {
            break;
        }

        // Register topic/partition in metadata registry if key is `__kafka:{topic}:{part}`.
        if let Ok(key_str) = std::str::from_utf8(&key_buf)
            && let Some(rest) = key_str.strip_prefix("__kafka:")
            && let Some((topic, part_str)) = rest.rsplit_once(':')
            && let Ok(part) = part_str.parse::<i32>()
        {
            crate::kafka::get_or_create_topic(base_port, topic, part + 1);
        }

        let key_bytes = Bytes::from(key_buf);
        RAW_PARTITION_LOGS.with(|cell| {
            let mut logs = cell.borrow_mut();
            let log = logs.entry((base_port, key_bytes)).or_default();
            log.wal_batches.push(WalBatchRef {
                first_offset: base_offset,
                record_count: total_records,
                file_offset: batch_file_offset,
                byte_len: batch_len as u32,
            });
            log.next_offset = log.next_offset.max(base_offset + total_records as u64);
        });

        pos = next_pos;
        recovered_batches += 1;
    }

    // Truncate any torn tail frame left behind by a crash.
    if pos < file_len {
        let _ = file.set_len(pos);
        let _ = file.sync_data();
    }

    // Install the open WAL handle in append mode at `pos` for immediate preads & appends.
    if let Ok(append_file) = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(&path)
    {
        SHARD_WALS.with(|cell| {
            cell.borrow_mut().insert(
                (base_port, shard_id),
                ShardWal {
                    file: append_file,
                    write_pos: pos,
                },
            );
        });
    }

    if recovered_batches > 0 {
        crate::log_notice!(
            "[Shard {}] Recovered {} Kafka WAL batches ({} bytes) from {}",
            shard_id,
            recovered_batches,
            pos,
            path.display()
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
    pub raw_bytes: Bytes,
    /// Byte offset of `raw_bytes` inside the per-shard WAL when `--kafka-wal-sync` is active.
    pub wal_file_offset: Option<u64>,
}

/// Lightweight 24-byte cold index entry pointing directly into the per-shard WAL file
/// (eliminates double-writing large durable batches to a second NVMe tier file!).
#[derive(Debug, Clone, Copy)]
pub struct WalBatchRef {
    pub first_offset: u64,
    pub record_count: u32,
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

#[derive(Debug, Default)]
pub struct KafkaPartitionLog {
    pub hot_batches: VecDeque<RawBatchEntry>,
    pub hot_bytes: usize,
    pub wal_batches: Vec<WalBatchRef>,
    pub sealed_segments: Vec<SealedRawSegment>,
    pub next_offset: u64,
    pub log_start_offset: u64,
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
    let wal_mode = get_kafka_wal_sync(base_port);
    let chunk_threshold = crate::kafka::get_stream_chunk_bytes(base_port);

    RAW_PARTITION_LOGS.with(|cell| {
        let mut logs = cell.borrow_mut();
        let log = logs.entry((base_port, key.clone())).or_default();
        let base_offset = log.next_offset;

        let (rec_count, patched) = validate_and_patch_raw_batches(raw_batch, base_offset)?;

        let wal_file_offset = if wal_mode != KafkaWalSync::None {
            append_shard_wal(base_port, shard_id, key, base_offset, &patched, wal_mode)
                .map_err(|_| ERR_INVALID_REQUEST)?
        } else {
            None
        };

        let batch_len = patched.len();
        log.hot_batches.push_back(RawBatchEntry {
            first_offset: base_offset,
            record_count: rec_count,
            raw_bytes: patched,
            wal_file_offset,
        });
        log.hot_bytes += batch_len;
        log.next_offset += rec_count as u64;

        // WAL-as-Segment fast path: when WAL is enabled, data is ALREADY durably
        // on disk at `wal_file_offset`. Evict oldest hot RAM entries directly into
        // lightweight `WalBatchRef` pointers with ZERO second disk write!
        if wal_mode != KafkaWalSync::None {
            let hot_cap = chunk_threshold.max(1024 * 1024);
            if log.hot_bytes >= hot_cap && log.hot_batches.len() > 1 {
                let keep = (log.hot_batches.len() / 4).clamp(1, 4);
                let drain_n = log.hot_batches.len() - keep;
                for _ in 0..drain_n {
                    if let Some(b) = log.hot_batches.pop_front() {
                        log.hot_bytes = log.hot_bytes.saturating_sub(b.raw_bytes.len());
                        if let Some(foff) = b.wal_file_offset {
                            log.wal_batches.push(WalBatchRef {
                                first_offset: b.first_offset,
                                record_count: b.record_count,
                                file_offset: foff,
                                byte_len: b.raw_bytes.len() as u32,
                            });
                        }
                    }
                }
            }
            return Ok((base_offset as i64, log.log_start_offset as i64, None));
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

        Ok((base_offset as i64, log.log_start_offset as i64, pending))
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
                        raw_bytes: Bytes::from(pending.payload),
                        wal_file_offset: None,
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
                if !read_wal_batch_into(base_port, shard_id, wref.file_offset, &mut out[old_len..])
                {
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
                        let recs =
                            i32::from_be_bytes(raw_seg[pos + 57..pos + 61].try_into().unwrap())
                                .max(0) as u64;
                        if b_off + recs > fetch_offset {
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

pub fn list_raw_offsets_on_shard(base_port: u16, key: &Bytes) -> Option<(i64, i64)> {
    RAW_PARTITION_LOGS.with(|cell| {
        let logs = cell.borrow();
        let log = logs.get(&(base_port, key.clone()))?;
        Some((log.log_start_offset as i64, log.next_offset as i64))
    })
}

pub fn delete_raw_log_on_shard(
    base_port: u16,
    key: &[u8],
    tm: Option<&Rc<ShardTierManager>>,
) -> bool {
    RAW_PARTITION_LOGS.with(|cell| {
        let mut logs = cell.borrow_mut();
        let Some(log) = logs.remove(&(base_port, Bytes::copy_from_slice(key))) else {
            return false;
        };
        for seg in log.sealed_segments {
            if let Some(tm) = tm {
                tm.on_key_deleted(seg.ptr);
            }
            if let Some(s3k) = seg.s3_key {
                crate::s3::enqueue_chunk_delete(base_port, s3k);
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
