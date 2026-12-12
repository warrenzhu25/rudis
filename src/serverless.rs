//! Rudis Serverless Mode — Phase 1, Phase 2 & Phase 3:
//! - Multi-Tenancy (6-byte binary namespace prefix), Per-Tenant Quota & Lock-Free Metering
//! - `TENANT.*` Management Commands (`CREATE`, `QUOTA`, `METER`, `INFO`, `LIST`, `DROP`, `FREEZE`, `WAKE`, `FLUSHWAL`, `TAKEOVER`)
//! - Upstash-Compatible HTTP REST API (`POST /`, `POST /pipeline`)
//! - Scale-to-Zero (`manifest.json` + `key_index.bin` + 64 KB GZIP `data_blocks.bin`)
//! - <100ms Two-Phase Lazy Hydration (Phase A Cold-Stubs + On-Demand 64 KB Range Read + Phase B Prefetch)
//! - Single-Flight Cold-Start Hold Queue & Monotonic Fencing Epoch
//! - Shared Group-Commit WAL (`RWL1` + CRC32), Atomic `lease.json` CAS Fencing, & Sub-Second Cross-Node Takeover

use bytes::Bytes;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::{Compression, Crc};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Fixed binary length of the tenant key namespace prefix.
pub const TENANT_PREFIX_LEN: usize = 6;
/// Leading magic byte identifying a tenant-namespaced key.
pub const TENANT_PREFIX_MAGIC: u8 = 0xFE;
/// Trailing separator byte after the 4-byte big-endian `tenant_id`.
pub const TENANT_PREFIX_SEP: u8 = 0x00;

/// Upstash-style billing unit: 100 KB per Command Unit (CU).
const COMMAND_UNIT_BYTES: u64 = 102_400;
/// Approximate per-key metadata overhead accounted toward tenant memory quotas.
const PER_KEY_OVERHEAD_BYTES: u64 = 64;
/// Default idle timeout before a tenant becomes eligible for scale-to-zero (Phase 2).
const DEFAULT_IDLE_TIMEOUT_SECS: u64 = 300;
/// Timeout for local loopback RESP execution from the HTTP REST gateway.
const LOOPBACK_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum buffered loopback RESP reply size (32 MiB).
const LOOPBACK_MAX_REPLY: usize = 32 * 1024 * 1024;
/// Target uncompressed block size for `data_blocks.bin` (64 KiB) to support fast range-read lazy hydration.
const DATA_BLOCK_TARGET_BYTES: usize = 64 * 1024;
/// Binary magic header for `key_index.bin`.
const KEY_INDEX_MAGIC: &[u8; 4] = b"RKI1";
/// Binary magic header for shared group-commit WAL segments (`epoch_{E}_{seq}.wal`).
const WAL_MAGIC: &[u8; 4] = b"RWL1";
/// Group-commit micro-batch threshold: auto-flush WAL when pending records reach this count.
const WAL_GROUP_COMMIT_THRESHOLD: usize = 64;
/// Number of keys dumped/deleted per loopback pipeline batch during `TENANT.FREEZE`.
const FREEZE_CHUNK_SIZE: usize = 256;
/// Default number of elements per chunk when streaming big collection keys during `TENANT.MIGRATE`.
const DEFAULT_MIGRATE_CHUNK_SIZE: usize = 256;
/// Batch size for source-node `SCAN` during `TENANT.MIGRATE`.
const MIGRATE_SCAN_COUNT: usize = 128;
/// Target wire payload size (64 KiB) for pipelined `RESTORE` batches during `TENANT.MIGRATE`.
const MIGRATE_BATCH_TARGET_BYTES: usize = 64 * 1024;
/// Pending delta WAL threshold below which Phase 2 transitions into Phase 3 atomic cutover.
const MIGRATE_DELTA_CUTOVER_THRESHOLD: usize = 64;

// ============================================================================
// 6-Byte Binary Tenant Key Prefix Helpers
// ============================================================================

/// Builds the 6-byte binary prefix `[0xFE, tid_be[0], tid_be[1], tid_be[2], tid_be[3], 0x00]`.
#[inline]
pub fn tenant_key_prefix(tenant_id: u32) -> [u8; TENANT_PREFIX_LEN] {
    let b = tenant_id.to_be_bytes();
    [
        TENANT_PREFIX_MAGIC,
        b[0],
        b[1],
        b[2],
        b[3],
        TENANT_PREFIX_SEP,
    ]
}

/// Encodes a user key with the 6-byte binary tenant prefix.
#[inline]
pub fn encode_tenant_key(tenant_id: u32, user_key: &[u8]) -> Vec<u8> {
    let prefix = tenant_key_prefix(tenant_id);
    let mut out = Vec::with_capacity(TENANT_PREFIX_LEN + user_key.len());
    out.extend_from_slice(&prefix);
    out.extend_from_slice(user_key);
    out
}

/// Strips and validates the 6-byte binary tenant prefix from a raw internal key.
/// Returns `None` if the key does not belong to `tenant_id`.
#[inline]
pub fn decode_tenant_key(tenant_id: u32, raw_key: &[u8]) -> Option<&[u8]> {
    if raw_key.len() < TENANT_PREFIX_LEN {
        return None;
    }
    let prefix = tenant_key_prefix(tenant_id);
    if raw_key[..TENANT_PREFIX_LEN] == prefix {
        Some(&raw_key[TENANT_PREFIX_LEN..])
    } else {
        None
    }
}

/// Encodes a `KEYS` / `SCAN MATCH` glob pattern scoped strictly to `tenant_id`.
///
/// Any byte in the 6-byte prefix that coincides with a glob metacharacter
/// (`*`, `?`, `[`, `\`) is escaped with `\` so `glob_match` matches the prefix literally.
pub fn encode_tenant_glob_pattern(tenant_id: u32, pattern: &[u8]) -> Vec<u8> {
    let prefix = tenant_key_prefix(tenant_id);
    let mut out = Vec::with_capacity(TENANT_PREFIX_LEN + 4 + pattern.len());
    for &byte in &prefix {
        if matches!(byte, b'*' | b'?' | b'[' | b'\\') {
            out.push(b'\\');
        }
        out.push(byte);
    }
    out.extend_from_slice(pattern);
    out
}

// ============================================================================
// Token Hashing & Constant-Time Comparison
// ============================================================================

fn hash_token(token: &str) -> [u8; 32] {
    let digest = ring::digest::digest(&ring::digest::SHA256, token.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_ref());
    out
}

#[inline]
fn ct_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

#[inline]
fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[inline]
fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// ============================================================================
// Tenant State, Config, Lock-Free QPS Bucket & Lock-Free Metering
// ============================================================================

/// Lifecycle state of a Serverless tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantState {
    Active,
    Draining,
    Frozen,
    Hydrating,
    Migrating,
    Fenced,
}

impl TenantState {
    pub fn as_str(&self) -> &'static str {
        match self {
            TenantState::Active => "ACTIVE",
            TenantState::Draining => "DRAINING",
            TenantState::Frozen => "FROZEN",
            TenantState::Hydrating => "HYDRATING",
            TenantState::Migrating => "MIGRATING",
            TenantState::Fenced => "FENCED",
        }
    }
}

/// Static & dynamically-updatable configuration for a tenant.
#[derive(Debug, Clone)]
pub struct TenantConfig {
    pub id: u32,
    pub slug: String,
    pub token_hash: [u8; 32],
    pub readonly_token_hash: Option<[u8; 32]>,
    pub max_memory_bytes: u64,
    pub max_ops_per_sec: u64,
    pub max_egress_bytes_per_sec: u64,
    pub idle_timeout_secs: u64,
    pub state: TenantState,
    pub created_at_ms: u64,
    /// Optional custom base directory for frozen snapshots, shared WAL, and `lease.json`.
    pub snapshot_dir: Option<PathBuf>,
    /// Exact epoch directory written by the most recent `TENANT.FREEZE`.
    pub last_snapshot_dir: Option<PathBuf>,
    /// Epoch number recorded in the latest frozen `manifest.json` (used for fencing validation).
    pub frozen_epoch: u64,
    /// When `true`, every HTTP write batch flushes its WAL segment before returning HTTP 200 (RPO = 0).
    pub sync_wal: bool,
    /// Target `host:port` after a successful Phase 4 online migration (used for HTTP 307 / `-MOVED`).
    pub migrated_to: Option<String>,
}

/// Lock-free per-tenant QPS token bucket with per-second refill and 2x burst capacity.
#[derive(Debug)]
pub struct QpsTokenBucket {
    tokens: AtomicU64,
    last_refill_sec: AtomicU64,
    capacity_per_sec: AtomicU64,
}

impl QpsTokenBucket {
    pub fn new(max_ops_per_sec: u64) -> Self {
        let now = unix_now_secs();
        let initial_burst = max_ops_per_sec.saturating_mul(2);
        Self {
            tokens: AtomicU64::new(initial_burst),
            last_refill_sec: AtomicU64::new(now),
            capacity_per_sec: AtomicU64::new(max_ops_per_sec),
        }
    }

    /// Updates the configured QPS limit and resets the bucket to 2x burst.
    pub fn set_rate(&self, max_ops_per_sec: u64) {
        let now = unix_now_secs();
        self.capacity_per_sec
            .store(max_ops_per_sec, Ordering::Release);
        self.last_refill_sec.store(now, Ordering::Release);
        self.tokens
            .store(max_ops_per_sec.saturating_mul(2), Ordering::Release);
    }

    /// Attempts to consume `count` tokens. Returns `true` if allowed, `false` if rate-limited.
    pub fn try_acquire(&self, count: u64) -> bool {
        let rate = self.capacity_per_sec.load(Ordering::Acquire);
        if rate == 0 {
            return true;
        }
        let burst = rate.saturating_mul(2);
        let now = unix_now_secs();
        let last = self.last_refill_sec.load(Ordering::Acquire);
        if now > last
            && self
                .last_refill_sec
                .compare_exchange(last, now, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            let elapsed = now - last;
            let refill = elapsed.saturating_mul(rate);
            let mut cur = self.tokens.load(Ordering::Relaxed);
            loop {
                let next = cur.saturating_add(refill).min(burst);
                match self.tokens.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }
        let mut cur = self.tokens.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_sub(count) else {
                return false;
            };
            match self
                .tokens
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }
}

/// Lock-free atomic metering counters for a single tenant.
#[derive(Debug)]
pub struct TenantMeter {
    pub read_cmds: AtomicU64,
    pub write_cmds: AtomicU64,
    pub command_units: AtomicU64,
    pub storage_bytes: AtomicU64,
    pub ingress_bytes: AtomicU64,
    pub egress_bytes: AtomicU64,
    pub rate_limited_cmds: AtomicU64,
    pub oom_rejected_cmds: AtomicU64,
    pub last_active_ms: AtomicU64,
    pub freeze_count: AtomicU64,
    pub wakeup_count: AtomicU64,
    pub last_wakeup_us: AtomicU64,
    pub lazy_block_reads: AtomicU64,
    pub epoch: AtomicU64,
    pub wal_segments_written: AtomicU64,
    pub wal_records_written: AtomicU64,
    pub wal_replayed_records: AtomicU64,
    pub fenced_rejects: AtomicU64,
    pub sync_wal: AtomicBool,
    pub migrations_completed: AtomicU64,
    pub big_key_chunks_streamed: AtomicU64,
    pub last_migration_us: AtomicU64,
}

impl Default for TenantMeter {
    fn default() -> Self {
        Self {
            read_cmds: AtomicU64::new(0),
            write_cmds: AtomicU64::new(0),
            command_units: AtomicU64::new(0),
            storage_bytes: AtomicU64::new(0),
            ingress_bytes: AtomicU64::new(0),
            egress_bytes: AtomicU64::new(0),
            rate_limited_cmds: AtomicU64::new(0),
            oom_rejected_cmds: AtomicU64::new(0),
            last_active_ms: AtomicU64::new(0),
            freeze_count: AtomicU64::new(0),
            wakeup_count: AtomicU64::new(0),
            last_wakeup_us: AtomicU64::new(0),
            lazy_block_reads: AtomicU64::new(0),
            epoch: AtomicU64::new(1),
            wal_segments_written: AtomicU64::new(0),
            wal_records_written: AtomicU64::new(0),
            wal_replayed_records: AtomicU64::new(0),
            fenced_rejects: AtomicU64::new(0),
            sync_wal: AtomicBool::new(false),
            migrations_completed: AtomicU64::new(0),
            big_key_chunks_streamed: AtomicU64::new(0),
            last_migration_us: AtomicU64::new(0),
        }
    }
}

impl TenantMeter {
    pub fn record_command(&self, is_write: bool, in_bytes: u64, out_bytes: u64) {
        if is_write {
            self.write_cmds.fetch_add(1, Ordering::Relaxed);
        } else {
            self.read_cmds.fetch_add(1, Ordering::Relaxed);
        }
        let total_payload = in_bytes.saturating_add(out_bytes).max(1);
        let cu = total_payload.div_ceil(COMMAND_UNIT_BYTES);
        self.command_units.fetch_add(cu, Ordering::Relaxed);
        self.ingress_bytes.fetch_add(in_bytes, Ordering::Relaxed);
        self.egress_bytes.fetch_add(out_bytes, Ordering::Relaxed);
        self.last_active_ms.store(unix_now_ms(), Ordering::Relaxed);
    }

    pub fn snapshot_json(&self) -> Value {
        json!({
            "read_cmds": self.read_cmds.load(Ordering::Relaxed),
            "write_cmds": self.write_cmds.load(Ordering::Relaxed),
            "command_units": self.command_units.load(Ordering::Relaxed),
            "storage_bytes": self.storage_bytes.load(Ordering::Relaxed),
            "ingress_bytes": self.ingress_bytes.load(Ordering::Relaxed),
            "egress_bytes": self.egress_bytes.load(Ordering::Relaxed),
            "rate_limited_cmds": self.rate_limited_cmds.load(Ordering::Relaxed),
            "oom_rejected_cmds": self.oom_rejected_cmds.load(Ordering::Relaxed),
            "last_active_ms": self.last_active_ms.load(Ordering::Relaxed),
            "freeze_count": self.freeze_count.load(Ordering::Relaxed),
            "wakeup_count": self.wakeup_count.load(Ordering::Relaxed),
            "last_wakeup_us": self.last_wakeup_us.load(Ordering::Relaxed),
            "lazy_block_reads": self.lazy_block_reads.load(Ordering::Relaxed),
            "epoch": self.epoch.load(Ordering::Acquire),
            "wal_segments_written": self.wal_segments_written.load(Ordering::Relaxed),
            "wal_records_written": self.wal_records_written.load(Ordering::Relaxed),
            "wal_replayed_records": self.wal_replayed_records.load(Ordering::Relaxed),
            "fenced_rejects": self.fenced_rejects.load(Ordering::Relaxed),
            "sync_wal": self.sync_wal.load(Ordering::Acquire),
            "migrations_completed": self.migrations_completed.load(Ordering::Relaxed),
            "big_key_chunks_streamed": self.big_key_chunks_streamed.load(Ordering::Relaxed),
            "last_migration_us": self.last_migration_us.load(Ordering::Relaxed),
        })
    }
}

/// Compact WAL record representing a single committed mutating command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    pub seq: u64,
    pub timestamp_ms: u64,
    pub cmd_args: Vec<Vec<u8>>,
}

/// On-disk atomic fencing lease (`lease.json`) preventing split-brain across nodes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TenantLease {
    pub tenant_id: u32,
    pub slug: String,
    pub epoch: u64,
    pub owner_port: u16,
    #[serde(default)]
    pub owner_addr: Option<String>,
    pub updated_at_ms: u64,
}

#[derive(Debug)]
struct WalBufferState {
    next_seq: u64,
    pending: Vec<WalRecord>,
}

impl Default for WalBufferState {
    fn default() -> Self {
        Self {
            next_seq: 1,
            pending: Vec::new(),
        }
    }
}

/// On-disk manifest (`manifest.json`) for a frozen tenant snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotManifest {
    pub tenant_id: u32,
    pub slug: String,
    pub epoch: u64,
    pub key_count: u64,
    pub data_bytes: u64,
    pub compressed_bytes: u64,
    pub crc32: u32,
    pub frozen_at_ms: u64,
}

/// Lightweight in-memory cold-stub pointer loaded during Phase A (<5ms).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColdStub {
    pub value_type: u8,
    pub block_offset: u64,
    pub block_len: u32,
    /// `0` means no expiry; `> 0` is the absolute expiration unix timestamp in milliseconds.
    pub ttl_ms: i64,
}

#[derive(Debug, Default)]
struct WakeupCoordinator {
    in_flight: bool,
    waiters: Vec<flume::Sender<Result<(), String>>>,
}

#[derive(Debug)]
struct ColdHydrationState {
    /// Active fencing epoch that owns this cold map.
    epoch: u64,
    /// Path to `data_blocks.bin` for on-demand 64 KiB range reads.
    data_blocks_path: PathBuf,
    /// Remaining unhydrated keys (`user_key -> ColdStub`).
    stubs: HashMap<Vec<u8>, ColdStub>,
    /// Keys overwritten or deleted by foreground traffic after wakeup (never clobbered by Phase B).
    dirty_keys: HashSet<Vec<u8>>,
    /// Block offsets already read and restored into RAM.
    hydrated_blocks: HashSet<u64>,
    /// Single-flight waiters per block offset currently being hydrated.
    in_flight_blocks: HashMap<u64, Vec<flume::Sender<Result<(), String>>>>,
}

/// Runtime entry for a single registered tenant.
#[derive(Debug)]
pub struct TenantEntry {
    pub id: u32,
    pub config: RwLock<TenantConfig>,
    pub qps_bucket: QpsTokenBucket,
    pub meter: TenantMeter,
    /// Per-user-key estimated memory footprint (bytes) for accurate quota deltas.
    key_sizes: Mutex<HashMap<Vec<u8>, u64>>,
    /// Single-flight coordinator preventing thundering-herd wakeups.
    wakeup_coord: Mutex<WakeupCoordinator>,
    /// Phase A / Phase B cold-stub index for on-demand lazy hydration.
    cold_state: Mutex<Option<ColdHydrationState>>,
    /// Phase 3: Group-commit WAL pending record buffer & monotonic sequence counter.
    wal: Mutex<WalBufferState>,
    /// Phase 4: Delta WAL buffer capturing concurrent writes during online `TENANT.MIGRATE`.
    migration_delta: Mutex<Option<Vec<WalRecord>>>,
    /// Phase 4: Count of in-flight foreground HTTP write batches so cutover waits cleanly.
    in_flight_writes: AtomicU32,
}

impl TenantEntry {
    fn new(cfg: TenantConfig) -> Self {
        let id = cfg.id;
        let qps = cfg.max_ops_per_sec;
        let sync_wal = cfg.sync_wal;
        let meter = TenantMeter::default();
        meter
            .last_active_ms
            .store(cfg.created_at_ms, Ordering::Relaxed);
        meter.sync_wal.store(sync_wal, Ordering::Release);
        Self {
            id,
            config: RwLock::new(cfg),
            qps_bucket: QpsTokenBucket::new(qps),
            meter,
            key_sizes: Mutex::new(HashMap::new()),
            wakeup_coord: Mutex::new(WakeupCoordinator::default()),
            cold_state: Mutex::new(None),
            wal: Mutex::new(WalBufferState::default()),
            migration_delta: Mutex::new(None),
            in_flight_writes: AtomicU32::new(0),
        }
    }

    /// Updates `sync_wal` in both config and atomic meter.
    pub fn set_sync_wal(&self, enabled: bool) {
        self.config.write().sync_wal = enabled;
        self.meter.sync_wal.store(enabled, Ordering::Release);
    }

    /// Appends a committed mutating command to the tenant's in-memory pending WAL buffer.
    pub fn append_wal_record(&self, cmd_args: Vec<Vec<u8>>) -> u64 {
        let rec = {
            let mut wal = self.wal.lock();
            let seq = wal.next_seq;
            wal.next_seq = wal.next_seq.saturating_add(1);
            let r = WalRecord {
                seq,
                timestamp_ms: unix_now_ms(),
                cmd_args,
            };
            wal.pending.push(r.clone());
            r
        };
        let mut mig = self.migration_delta.lock();
        if let Some(buf) = mig.as_mut() {
            buf.push(rec.clone());
        }
        rec.seq
    }

    /// Returns the number of unflushed WAL records currently buffered in memory.
    pub fn wal_pending_len(&self) -> usize {
        self.wal.lock().pending.len()
    }

    /// Number of cold stubs still pending background Phase B hydration.
    pub fn hydrating_remaining(&self) -> usize {
        self.cold_state
            .lock()
            .as_ref()
            .map_or(0, |st| st.stubs.len())
    }

    /// Checks whether adding `delta_bytes` would exceed `max_memory_bytes`.
    pub fn check_memory_quota(&self, delta_bytes: u64) -> bool {
        let max_mem = self.config.read().max_memory_bytes;
        if max_mem == 0 || delta_bytes == 0 {
            return true;
        }
        let used = self.meter.storage_bytes.load(Ordering::Acquire);
        used.saturating_add(delta_bytes) <= max_mem
    }

    /// Computes estimated net memory increase (in bytes) for a write command.
    fn estimate_write_delta(&self, cmd_upper: &str, args: &[Vec<u8>]) -> u64 {
        let sizes = self.key_sizes.lock();
        match cmd_upper {
            "SET" if args.len() >= 3 => {
                let new_sz = (args[1].len() + args[2].len()) as u64 + PER_KEY_OVERHEAD_BYTES;
                let old_sz = sizes.get(&args[1]).copied().unwrap_or(0);
                new_sz.saturating_sub(old_sz)
            }
            "MSET" if args.len() >= 3 => {
                let mut delta = 0u64;
                let mut i = 1;
                while i + 1 < args.len() {
                    let new_sz =
                        (args[i].len() + args[i + 1].len()) as u64 + PER_KEY_OVERHEAD_BYTES;
                    let old_sz = sizes.get(&args[i]).copied().unwrap_or(0);
                    delta = delta.saturating_add(new_sz.saturating_sub(old_sz));
                    i += 2;
                }
                delta
            }
            "INCR" | "DECR" | "INCRBY" | "DECRBY" if args.len() >= 2 => {
                if sizes.contains_key(&args[1]) {
                    0
                } else {
                    args[1].len() as u64 + 16 + PER_KEY_OVERHEAD_BYTES
                }
            }
            "HSET" | "LPUSH" | "RPUSH" | "SADD" | "ZADD" if args.len() >= 3 => {
                let added: u64 = args[2..].iter().map(|a| a.len() as u64 + 16).sum();
                if sizes.contains_key(&args[1]) {
                    added
                } else {
                    added + args[1].len() as u64 + PER_KEY_OVERHEAD_BYTES
                }
            }
            _ => 0,
        }
    }

    /// Commits estimated memory usage change after a write/delete command succeeds.
    fn apply_memory_accounting(&self, cmd_upper: &str, args: &[Vec<u8>]) {
        let mut sizes = self.key_sizes.lock();
        let mut add_bytes = 0u64;
        let mut sub_bytes = 0u64;

        match cmd_upper {
            "SET" if args.len() >= 3 => {
                let new_sz = (args[1].len() + args[2].len()) as u64 + PER_KEY_OVERHEAD_BYTES;
                let old_sz = sizes.insert(args[1].clone(), new_sz).unwrap_or(0);
                if new_sz >= old_sz {
                    add_bytes += new_sz - old_sz;
                } else {
                    sub_bytes += old_sz - new_sz;
                }
            }
            "MSET" if args.len() >= 3 => {
                let mut i = 1;
                while i + 1 < args.len() {
                    let new_sz =
                        (args[i].len() + args[i + 1].len()) as u64 + PER_KEY_OVERHEAD_BYTES;
                    let old_sz = sizes.insert(args[i].clone(), new_sz).unwrap_or(0);
                    if new_sz >= old_sz {
                        add_bytes += new_sz - old_sz;
                    } else {
                        sub_bytes += old_sz - new_sz;
                    }
                    i += 2;
                }
            }
            "DEL" => {
                for key in args.iter().skip(1) {
                    if let Some(old_sz) = sizes.remove(key) {
                        sub_bytes += old_sz;
                    }
                }
            }
            "INCR" | "DECR" | "INCRBY" | "DECRBY" if args.len() >= 2 => {
                if !sizes.contains_key(&args[1]) {
                    let sz = args[1].len() as u64 + 16 + PER_KEY_OVERHEAD_BYTES;
                    sizes.insert(args[1].clone(), sz);
                    add_bytes += sz;
                }
            }
            "HSET" | "LPUSH" | "RPUSH" | "SADD" | "ZADD" if args.len() >= 3 => {
                let added: u64 = args[2..].iter().map(|a| a.len() as u64 + 16).sum();
                let entry = sizes.entry(args[1].clone()).or_insert_with(|| {
                    let base = args[1].len() as u64 + PER_KEY_OVERHEAD_BYTES;
                    add_bytes += base;
                    base
                });
                *entry = entry.saturating_add(added);
                add_bytes += added;
            }
            "HDEL" if args.len() >= 3 => {
                let removed: u64 = args[2..].iter().map(|a| a.len() as u64 + 16).sum();
                if let Some(entry) = sizes.get_mut(&args[1]) {
                    let dec = removed.min(*entry);
                    *entry -= dec;
                    sub_bytes += dec;
                }
            }
            _ => {}
        }

        if add_bytes > 0 {
            self.meter
                .storage_bytes
                .fetch_add(add_bytes, Ordering::Relaxed);
        }
        if sub_bytes > 0 {
            let mut cur = self.meter.storage_bytes.load(Ordering::Relaxed);
            loop {
                let next = cur.saturating_sub(sub_bytes);
                match self.meter.storage_bytes.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }
    }

    pub fn info_json(&self) -> Value {
        let cfg = self.config.read();
        let epoch = self.meter.epoch.load(Ordering::Acquire);
        json!({
            "id": cfg.id,
            "slug": cfg.slug,
            "state": cfg.state.as_str(),
            "migrated_to": cfg.migrated_to,
            "epoch": epoch,
            "frozen_epoch": cfg.frozen_epoch,
            "hydrating_remaining": self.hydrating_remaining(),
            "has_readonly_token": cfg.readonly_token_hash.is_some(),
            "max_memory_bytes": cfg.max_memory_bytes,
            "max_ops_per_sec": cfg.max_ops_per_sec,
            "max_egress_bytes_per_sec": cfg.max_egress_bytes_per_sec,
            "idle_timeout_secs": cfg.idle_timeout_secs,
            "snapshot_dir": cfg.snapshot_dir.as_ref().map(|p| p.to_string_lossy().into_owned()),
            "last_snapshot_dir": cfg.last_snapshot_dir.as_ref().map(|p| p.to_string_lossy().into_owned()),
            "sync_wal": cfg.sync_wal,
            "wal_pending_records": self.wal_pending_len(),
            "wal_segments_written": self.meter.wal_segments_written.load(Ordering::Relaxed),
            "wal_records_written": self.meter.wal_records_written.load(Ordering::Relaxed),
            "wal_replayed_records": self.meter.wal_replayed_records.load(Ordering::Relaxed),
            "fenced_rejects": self.meter.fenced_rejects.load(Ordering::Relaxed),
            "created_at_ms": cfg.created_at_ms,
            "freeze_count": self.meter.freeze_count.load(Ordering::Relaxed),
            "wakeup_count": self.meter.wakeup_count.load(Ordering::Relaxed),
            "last_wakeup_us": self.meter.last_wakeup_us.load(Ordering::Relaxed),
            "lazy_block_reads": self.meter.lazy_block_reads.load(Ordering::Relaxed),
            "migrations_completed": self.meter.migrations_completed.load(Ordering::Relaxed),
            "big_key_chunks_streamed": self.meter.big_key_chunks_streamed.load(Ordering::Relaxed),
            "last_migration_us": self.meter.last_migration_us.load(Ordering::Relaxed),
            "meter": self.meter.snapshot_json(),
        })
    }
}

// ============================================================================
// Per-Port TenantRegistry
// ============================================================================

/// Per-port registry of Serverless tenants.
pub struct TenantRegistry {
    next_id: AtomicU32,
    by_slug: RwLock<HashMap<String, Arc<TenantEntry>>>,
    by_id: RwLock<HashMap<u32, Arc<TenantEntry>>>,
    /// Maps SHA-256(token) -> (tenant_id, is_readonly).
    token_index: RwLock<HashMap<[u8; 32], (u32, bool)>>,
}

impl Default for TenantRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl TenantRegistry {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU32::new(1),
            by_slug: RwLock::new(HashMap::new()),
            by_id: RwLock::new(HashMap::new()),
            token_index: RwLock::new(HashMap::new()),
        }
    }

    /// Creates a new tenant and indexes its read-write (and optional read-only) token.
    pub fn create_tenant(
        &self,
        slug: String,
        token: &str,
        readonly_token: Option<&str>,
        max_memory_bytes: u64,
        max_ops_per_sec: u64,
        max_egress_bytes_per_sec: u64,
        idle_timeout_secs: u64,
    ) -> Result<Arc<TenantEntry>, String> {
        if slug.is_empty() {
            return Err("tenant slug cannot be empty".to_string());
        }
        if token.is_empty() {
            return Err("tenant token cannot be empty".to_string());
        }
        let token_hash = hash_token(token);
        let ro_hash = match readonly_token {
            Some(rt) => {
                if rt.is_empty() {
                    return Err("readonly token cannot be empty".to_string());
                }
                let h = hash_token(rt);
                if ct_eq_32(&h, &token_hash) {
                    return Err("readonly token must differ from primary token".to_string());
                }
                Some(h)
            }
            None => None,
        };

        let mut by_slug = self.by_slug.write();
        if by_slug.contains_key(&slug) {
            return Err(format!("tenant '{}' already exists", slug));
        }
        let mut token_idx = self.token_index.write();
        if token_idx.contains_key(&token_hash) {
            return Err("primary token is already assigned to another tenant".to_string());
        }
        if let Some(rh) = ro_hash
            && token_idx.contains_key(&rh)
        {
            return Err("readonly token is already assigned to another tenant".to_string());
        }

        let id = self.next_id.fetch_add(1, Ordering::AcqRel);
        let cfg = TenantConfig {
            id,
            slug: slug.clone(),
            token_hash,
            readonly_token_hash: ro_hash,
            max_memory_bytes,
            max_ops_per_sec,
            max_egress_bytes_per_sec,
            idle_timeout_secs,
            state: TenantState::Active,
            created_at_ms: unix_now_ms(),
            snapshot_dir: None,
            last_snapshot_dir: None,
            frozen_epoch: 0,
            sync_wal: false,
            migrated_to: None,
        };
        let entry = Arc::new(TenantEntry::new(cfg));
        by_slug.insert(slug, Arc::clone(&entry));
        self.by_id.write().insert(id, Arc::clone(&entry));
        token_idx.insert(token_hash, (id, false));
        if let Some(rh) = ro_hash {
            token_idx.insert(rh, (id, true));
        }
        Ok(entry)
    }

    /// Registers or updates a tenant during `TENANT.TAKEOVER`, preserving the exact `tenant_id`
    /// from the shared durable layer so 6-byte key prefixes and WAL/snapshot paths match.
    #[allow(clippy::too_many_arguments)]
    pub fn upsert_takeover_tenant(
        &self,
        tenant_id: u32,
        slug: String,
        token: &str,
        readonly_token: Option<&str>,
        max_memory_bytes: u64,
        max_ops_per_sec: u64,
        max_egress_bytes_per_sec: u64,
        idle_timeout_secs: u64,
        snapshot_dir: PathBuf,
        sync_wal: bool,
        new_epoch: u64,
    ) -> Result<Arc<TenantEntry>, String> {
        if slug.is_empty() {
            return Err("tenant slug cannot be empty".to_string());
        }
        if token.is_empty() {
            return Err("tenant token cannot be empty".to_string());
        }
        let token_hash = hash_token(token);
        let ro_hash = match readonly_token {
            Some(rt) => {
                if rt.is_empty() {
                    return Err("readonly token cannot be empty".to_string());
                }
                let h = hash_token(rt);
                if ct_eq_32(&h, &token_hash) {
                    return Err("readonly token must differ from primary token".to_string());
                }
                Some(h)
            }
            None => None,
        };

        let mut by_slug = self.by_slug.write();
        let mut by_id = self.by_id.write();
        let mut token_idx = self.token_index.write();

        // If the tenant already exists on this node with the same slug, replace its token mapping cleanly.
        if let Some(existing) = by_slug.get(&slug).cloned() {
            if existing.id != tenant_id {
                return Err(format!(
                    "tenant '{}' already registered locally with different id {} != {}",
                    slug, existing.id, tenant_id
                ));
            }
            let mut cfg = existing.config.write();
            token_idx.remove(&cfg.token_hash);
            if let Some(old_ro) = cfg.readonly_token_hash {
                token_idx.remove(&old_ro);
            }
            cfg.token_hash = token_hash;
            cfg.readonly_token_hash = ro_hash;
            cfg.max_memory_bytes = max_memory_bytes;
            cfg.max_ops_per_sec = max_ops_per_sec;
            cfg.max_egress_bytes_per_sec = max_egress_bytes_per_sec;
            cfg.idle_timeout_secs = idle_timeout_secs;
            cfg.snapshot_dir = Some(snapshot_dir);
            cfg.sync_wal = sync_wal;
            cfg.state = TenantState::Active;
            cfg.migrated_to = None;
            drop(cfg);
            existing.qps_bucket.set_rate(max_ops_per_sec);
            existing.meter.sync_wal.store(sync_wal, Ordering::Release);
            existing.meter.epoch.store(new_epoch, Ordering::Release);
            token_idx.insert(token_hash, (tenant_id, false));
            if let Some(rh) = ro_hash {
                token_idx.insert(rh, (tenant_id, true));
            }
            return Ok(existing);
        }

        if by_id.contains_key(&tenant_id) {
            return Err(format!(
                "tenant_id {} is already occupied by another tenant on this node",
                tenant_id
            ));
        }
        if token_idx.contains_key(&token_hash) {
            return Err("primary token is already assigned to another tenant".to_string());
        }
        if let Some(rh) = ro_hash
            && token_idx.contains_key(&rh)
        {
            return Err("readonly token is already assigned to another tenant".to_string());
        }

        self.next_id
            .fetch_max(tenant_id.saturating_add(1), Ordering::AcqRel);
        let cfg = TenantConfig {
            id: tenant_id,
            slug: slug.clone(),
            token_hash,
            readonly_token_hash: ro_hash,
            max_memory_bytes,
            max_ops_per_sec,
            max_egress_bytes_per_sec,
            idle_timeout_secs,
            state: TenantState::Active,
            created_at_ms: unix_now_ms(),
            snapshot_dir: Some(snapshot_dir),
            last_snapshot_dir: None,
            frozen_epoch: 0,
            sync_wal,
            migrated_to: None,
        };
        let entry = Arc::new(TenantEntry::new(cfg));
        entry.meter.epoch.store(new_epoch, Ordering::Release);
        by_slug.insert(slug, Arc::clone(&entry));
        by_id.insert(tenant_id, Arc::clone(&entry));
        token_idx.insert(token_hash, (tenant_id, false));
        if let Some(rh) = ro_hash {
            token_idx.insert(rh, (tenant_id, true));
        }
        Ok(entry)
    }

    /// Registers or updates a tenant arriving via Phase 4 online migration (`TENANT.MIGRATE ACCEPT`),
    /// preserving the exact `tenant_id`, pre-hashed tokens, quotas, `storage_bytes`, and `new_epoch`.
    #[allow(clippy::too_many_arguments)]
    pub fn upsert_migrated_tenant(
        &self,
        tenant_id: u32,
        slug: String,
        token_hash: [u8; 32],
        readonly_token_hash: Option<[u8; 32]>,
        max_memory_bytes: u64,
        max_ops_per_sec: u64,
        max_egress_bytes_per_sec: u64,
        idle_timeout_secs: u64,
        snapshot_dir: Option<PathBuf>,
        sync_wal: bool,
        new_epoch: u64,
        storage_bytes: u64,
    ) -> Result<Arc<TenantEntry>, String> {
        if slug.is_empty() {
            return Err("tenant slug cannot be empty".to_string());
        }
        let mut by_slug = self.by_slug.write();
        let mut by_id = self.by_id.write();
        let mut token_idx = self.token_index.write();

        if let Some(existing) = by_slug.get(&slug).cloned() {
            if existing.id != tenant_id {
                return Err(format!(
                    "tenant '{}' already registered locally with different id {} != {}",
                    slug, existing.id, tenant_id
                ));
            }
            let mut cfg = existing.config.write();
            token_idx.remove(&cfg.token_hash);
            if let Some(old_ro) = cfg.readonly_token_hash {
                token_idx.remove(&old_ro);
            }
            cfg.token_hash = token_hash;
            cfg.readonly_token_hash = readonly_token_hash;
            cfg.max_memory_bytes = max_memory_bytes;
            cfg.max_ops_per_sec = max_ops_per_sec;
            cfg.max_egress_bytes_per_sec = max_egress_bytes_per_sec;
            cfg.idle_timeout_secs = idle_timeout_secs;
            cfg.snapshot_dir = snapshot_dir;
            cfg.sync_wal = sync_wal;
            cfg.state = TenantState::Active;
            cfg.migrated_to = None;
            drop(cfg);
            existing.qps_bucket.set_rate(max_ops_per_sec);
            existing.meter.sync_wal.store(sync_wal, Ordering::Release);
            existing.meter.epoch.store(new_epoch, Ordering::Release);
            existing
                .meter
                .storage_bytes
                .store(storage_bytes, Ordering::Relaxed);
            token_idx.insert(token_hash, (tenant_id, false));
            if let Some(rh) = readonly_token_hash {
                token_idx.insert(rh, (tenant_id, true));
            }
            return Ok(existing);
        }

        if by_id.contains_key(&tenant_id) {
            return Err(format!(
                "tenant_id {} is already occupied by another tenant on this node",
                tenant_id
            ));
        }
        if token_idx.contains_key(&token_hash) {
            return Err("primary token is already assigned to another tenant".to_string());
        }
        if let Some(rh) = readonly_token_hash
            && token_idx.contains_key(&rh)
        {
            return Err("readonly token is already assigned to another tenant".to_string());
        }

        self.next_id
            .fetch_max(tenant_id.saturating_add(1), Ordering::AcqRel);
        let cfg = TenantConfig {
            id: tenant_id,
            slug: slug.clone(),
            token_hash,
            readonly_token_hash,
            max_memory_bytes,
            max_ops_per_sec,
            max_egress_bytes_per_sec,
            idle_timeout_secs,
            state: TenantState::Active,
            created_at_ms: unix_now_ms(),
            snapshot_dir,
            last_snapshot_dir: None,
            frozen_epoch: 0,
            sync_wal,
            migrated_to: None,
        };
        let entry = Arc::new(TenantEntry::new(cfg));
        entry.meter.epoch.store(new_epoch, Ordering::Release);
        entry
            .meter
            .storage_bytes
            .store(storage_bytes, Ordering::Relaxed);
        by_slug.insert(slug, Arc::clone(&entry));
        by_id.insert(tenant_id, Arc::clone(&entry));
        token_idx.insert(token_hash, (tenant_id, false));
        if let Some(rh) = readonly_token_hash {
            token_idx.insert(rh, (tenant_id, true));
        }
        Ok(entry)
    }

    /// Updates quota fields for an existing tenant.
    pub fn update_quota(
        &self,
        slug: &str,
        max_memory_bytes: Option<u64>,
        max_ops_per_sec: Option<u64>,
        max_egress_bytes_per_sec: Option<u64>,
        idle_timeout_secs: Option<u64>,
    ) -> Result<(), String> {
        let entry = self
            .get_by_slug(slug)
            .ok_or_else(|| format!("tenant '{}' not found", slug))?;
        let mut cfg = entry.config.write();
        if let Some(m) = max_memory_bytes {
            cfg.max_memory_bytes = m;
        }
        if let Some(q) = max_ops_per_sec {
            cfg.max_ops_per_sec = q;
            entry.qps_bucket.set_rate(q);
        }
        if let Some(e) = max_egress_bytes_per_sec {
            cfg.max_egress_bytes_per_sec = e;
        }
        if let Some(i) = idle_timeout_secs {
            cfg.idle_timeout_secs = i;
        }
        Ok(())
    }

    /// Drops a tenant from the registry and revokes its tokens.
    pub fn drop_tenant(&self, slug: &str) -> bool {
        let mut by_slug = self.by_slug.write();
        let Some(entry) = by_slug.remove(slug) else {
            return false;
        };
        self.by_id.write().remove(&entry.id);
        let cfg = entry.config.read();
        let mut token_idx = self.token_index.write();
        token_idx.remove(&cfg.token_hash);
        if let Some(rh) = cfg.readonly_token_hash {
            token_idx.remove(&rh);
        }
        true
    }

    pub fn get_by_slug(&self, slug: &str) -> Option<Arc<TenantEntry>> {
        self.by_slug.read().get(slug).cloned()
    }

    pub fn list_slugs(&self) -> Vec<String> {
        let mut slugs: Vec<String> = self.by_slug.read().keys().cloned().collect();
        slugs.sort();
        slugs
    }

    /// Authenticates a Bearer token and returns `(TenantEntry, is_readonly)`.
    pub fn authenticate(&self, token: &str) -> Option<(Arc<TenantEntry>, bool)> {
        if token.is_empty() {
            return None;
        }
        let hashed = hash_token(token);
        let (tenant_id, is_readonly) = *self.token_index.read().get(&hashed)?;
        let entry = self.by_id.read().get(&tenant_id).cloned()?;
        let verified = {
            let cfg = entry.config.read();
            if is_readonly {
                cfg.readonly_token_hash
                    .is_some_and(|rh| ct_eq_32(&hashed, &rh))
            } else {
                ct_eq_32(&hashed, &cfg.token_hash)
            }
        };
        if verified {
            Some((entry, is_readonly))
        } else {
            None
        }
    }

    pub fn summary_json(&self) -> Value {
        let entries: Vec<Arc<TenantEntry>> = {
            let map = self.by_slug.read();
            let mut v: Vec<(String, Arc<TenantEntry>)> = map
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect();
            v.sort_by(|a, b| a.0.cmp(&b.0));
            v.into_iter().map(|(_, e)| e).collect()
        };
        let mut total_read = 0u64;
        let mut total_write = 0u64;
        let mut total_cu = 0u64;
        let mut total_storage = 0u64;
        let mut total_rate_limited = 0u64;
        let mut total_oom = 0u64;
        let tenants: Vec<Value> = entries
            .iter()
            .map(|e| {
                total_read += e.meter.read_cmds.load(Ordering::Relaxed);
                total_write += e.meter.write_cmds.load(Ordering::Relaxed);
                total_cu += e.meter.command_units.load(Ordering::Relaxed);
                total_storage += e.meter.storage_bytes.load(Ordering::Relaxed);
                total_rate_limited += e.meter.rate_limited_cmds.load(Ordering::Relaxed);
                total_oom += e.meter.oom_rejected_cmds.load(Ordering::Relaxed);
                e.info_json()
            })
            .collect();
        json!({
            "tenant_count": tenants.len(),
            "totals": {
                "read_cmds": total_read,
                "write_cmds": total_write,
                "command_units": total_cu,
                "storage_bytes": total_storage,
                "rate_limited_cmds": total_rate_limited,
                "oom_rejected_cmds": total_oom,
            },
            "tenants": tenants,
        })
    }
}

fn global_registries() -> &'static RwLock<HashMap<u16, Arc<TenantRegistry>>> {
    static REG: OnceLock<RwLock<HashMap<u16, Arc<TenantRegistry>>>> = OnceLock::new();
    REG.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Returns the isolated [`TenantRegistry`] for `base_port`.
pub fn registry_for_port(port: u16) -> Arc<TenantRegistry> {
    if let Some(r) = global_registries().read().get(&port) {
        return Arc::clone(r);
    }
    let mut w = global_registries().write();
    Arc::clone(
        w.entry(port)
            .or_insert_with(|| Arc::new(TenantRegistry::new())),
    )
}

/// Returns a JSON summary of serverless tenants & metering for Ops MCP (`rudis_diagnose_all`).
pub fn summary_json_for_port(port: u16) -> Value {
    registry_for_port(port).summary_json()
}

// ============================================================================
// RESP Management Commands (`TENANT.*`)
// ============================================================================

fn write_simple(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(format!("+{}\r\n", s).as_bytes());
}

fn write_err(out: &mut Vec<u8>, msg: &str) {
    out.extend_from_slice(format!("-ERR {}\r\n", msg.replace(['\r', '\n'], " ")).as_bytes());
}

fn write_int(out: &mut Vec<u8>, n: i64) {
    out.extend_from_slice(format!(":{}\r\n", n).as_bytes());
}

fn write_bulk(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(format!("${}\r\n", s.len()).as_bytes());
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

fn write_array_header(out: &mut Vec<u8>, len: usize) {
    out.extend_from_slice(format!("*{}\r\n", len).as_bytes());
}

fn arg_str(args: &[Bytes], idx: usize) -> Result<&str, String> {
    let b = args
        .get(idx)
        .ok_or_else(|| format!("missing argument at position {}", idx))?;
    std::str::from_utf8(b).map_err(|_| "non-UTF8 argument".to_string())
}

fn parse_u64_arg(args: &[Bytes], idx: usize, name: &str) -> Result<u64, String> {
    let s = arg_str(args, idx)?;
    s.parse::<u64>()
        .map_err(|_| format!("invalid integer for {}: '{}'", name, s))
}

fn parse_yes_no_arg(args: &[Bytes], idx: usize, name: &str) -> Result<bool, String> {
    let s = arg_str(args, idx)?;
    match s.to_ascii_lowercase().as_str() {
        "yes" | "true" | "1" => Ok(true),
        "no" | "false" | "0" => Ok(false),
        _ => Err(format!(
            "invalid boolean for {}: '{}' (expected yes|no)",
            name, s
        )),
    }
}

/// Executes a synchronous `TENANT.*` management command for `port` and writes RESP2 bytes to `out`.
pub fn run_for_port(port: u16, cmd: &str, args: &[Bytes], out: &mut Vec<u8>) {
    let reg = registry_for_port(port);
    match cmd {
        "TENANT.CREATE" => exec_create(port, &reg, args, out),
        "TENANT.QUOTA" => exec_quota(&reg, args, out),
        "TENANT.METER" => exec_meter(&reg, args, out),
        "TENANT.INFO" => exec_info(&reg, args, out),
        "TENANT.LIST" => {
            let slugs = reg.list_slugs();
            write_array_header(out, slugs.len());
            for s in slugs {
                write_bulk(out, &s);
            }
        }
        "TENANT.DROP" => {
            let Ok(slug) = arg_str(args, 0) else {
                write_err(out, "usage: TENANT.DROP <slug>");
                return;
            };
            let removed = reg.drop_tenant(slug);
            write_int(out, if removed { 1 } else { 0 });
        }
        "TENANT.FLUSHWAL" => exec_flushwal(port, &reg, args, out),
        "TENANT.FREEZE" | "TENANT.WAKE" | "TENANT.TAKEOVER" | "TENANT.MIGRATE" => {
            write_err(out, &format!("{} requires async execution context", cmd));
        }
        other => write_err(out, &format!("unknown TENANT command '{}'", other)),
    }
}

/// Async entry point for `TENANT.*` management commands (`FREEZE`, `WAKE`, `TAKEOVER`, `MIGRATE`, etc.).
pub async fn run_for_port_async(port: u16, cmd: &str, args: &[Bytes], out: &mut Vec<u8>) {
    match cmd {
        "TENANT.FREEZE" => exec_freeze_async(port, args, out).await,
        "TENANT.WAKE" => exec_wake_async(port, args, out).await,
        "TENANT.TAKEOVER" => exec_takeover_async(port, args, out).await,
        "TENANT.MIGRATE" => exec_migrate_async(port, args, out).await,
        _ => run_for_port(port, cmd, args, out),
    }
}

fn exec_create(port: u16, reg: &TenantRegistry, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(slug) = arg_str(args, 0) else {
        write_err(
            out,
            "usage: TENANT.CREATE <slug> TOKEN <token> [READONLY_TOKEN <rtok>] [MAX_MEM <bytes>] [MAX_QPS <ops>] [MAX_EGRESS <bytes>] [IDLE_SECS <secs>] [SNAPSHOT_DIR <path>] [SYNC_WAL yes|no]",
        );
        return;
    };
    let mut token: Option<&str> = None;
    let mut readonly_token: Option<&str> = None;
    let mut max_mem: u64 = 0;
    let mut max_qps: u64 = 0;
    let mut max_egress: u64 = 0;
    let mut idle_secs: u64 = DEFAULT_IDLE_TIMEOUT_SECS;
    let mut snapshot_dir: Option<PathBuf> = None;
    let mut sync_wal = false;

    let mut i = 1;
    while i < args.len() {
        let Ok(opt) = arg_str(args, i) else {
            write_err(out, "non-UTF8 option");
            return;
        };
        let opt_up = opt.to_ascii_uppercase();
        match opt_up.as_str() {
            "TOKEN" => match arg_str(args, i + 1) {
                Ok(v) => {
                    token = Some(v);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "READONLY_TOKEN" => match arg_str(args, i + 1) {
                Ok(v) => {
                    readonly_token = Some(v);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_MEM" => match parse_u64_arg(args, i + 1, "MAX_MEM") {
                Ok(v) => {
                    max_mem = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_QPS" => match parse_u64_arg(args, i + 1, "MAX_QPS") {
                Ok(v) => {
                    max_qps = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_EGRESS" => match parse_u64_arg(args, i + 1, "MAX_EGRESS") {
                Ok(v) => {
                    max_egress = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "IDLE_SECS" => match parse_u64_arg(args, i + 1, "IDLE_SECS") {
                Ok(v) => {
                    idle_secs = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "SNAPSHOT_DIR" => match arg_str(args, i + 1) {
                Ok(v) => {
                    snapshot_dir = Some(PathBuf::from(v));
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "SYNC_WAL" => match parse_yes_no_arg(args, i + 1, "SYNC_WAL") {
                Ok(v) => {
                    sync_wal = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            _ => {
                write_err(out, &format!("unknown TENANT.CREATE option '{}'", opt));
                return;
            }
        }
    }

    let Some(tok) = token else {
        write_err(out, "TENANT.CREATE requires TOKEN <token>");
        return;
    };

    match reg.create_tenant(
        slug.to_string(),
        tok,
        readonly_token,
        max_mem,
        max_qps,
        max_egress,
        idle_secs,
    ) {
        Ok(entry) => {
            entry.set_sync_wal(sync_wal);
            if let Some(dir) = snapshot_dir {
                let lease = TenantLease {
                    tenant_id: entry.id,
                    slug: slug.to_string(),
                    epoch: entry.meter.epoch.load(Ordering::Acquire),
                    owner_port: port,
                    owner_addr: None,
                    updated_at_ms: unix_now_ms(),
                };
                if let Err(e) = write_lease_cas(&dir, &lease) {
                    reg.drop_tenant(slug);
                    write_err(out, &e);
                    return;
                }
                entry.config.write().snapshot_dir = Some(dir);
            }
            write_simple(out, "OK");
        }
        Err(e) => write_err(out, &e),
    }
}

fn exec_quota(reg: &TenantRegistry, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(slug) = arg_str(args, 0) else {
        write_err(
            out,
            "usage: TENANT.QUOTA <slug> [MAX_MEM <bytes>] [MAX_QPS <ops>] [MAX_EGRESS <bytes>] [IDLE_SECS <secs>] [SYNC_WAL yes|no]",
        );
        return;
    };
    let mut max_mem: Option<u64> = None;
    let mut max_qps: Option<u64> = None;
    let mut max_egress: Option<u64> = None;
    let mut idle_secs: Option<u64> = None;
    let mut sync_wal: Option<bool> = None;

    let mut i = 1;
    while i < args.len() {
        let Ok(opt) = arg_str(args, i) else {
            write_err(out, "non-UTF8 option");
            return;
        };
        match opt.to_ascii_uppercase().as_str() {
            "MAX_MEM" => match parse_u64_arg(args, i + 1, "MAX_MEM") {
                Ok(v) => {
                    max_mem = Some(v);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_QPS" => match parse_u64_arg(args, i + 1, "MAX_QPS") {
                Ok(v) => {
                    max_qps = Some(v);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_EGRESS" => match parse_u64_arg(args, i + 1, "MAX_EGRESS") {
                Ok(v) => {
                    max_egress = Some(v);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "IDLE_SECS" => match parse_u64_arg(args, i + 1, "IDLE_SECS") {
                Ok(v) => {
                    idle_secs = Some(v);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "SYNC_WAL" => match parse_yes_no_arg(args, i + 1, "SYNC_WAL") {
                Ok(v) => {
                    sync_wal = Some(v);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            _ => {
                write_err(out, &format!("unknown TENANT.QUOTA option '{}'", opt));
                return;
            }
        }
    }

    match reg.update_quota(slug, max_mem, max_qps, max_egress, idle_secs) {
        Ok(()) => {
            if let Some(sw) = sync_wal
                && let Some(entry) = reg.get_by_slug(slug)
            {
                entry.set_sync_wal(sw);
            }
            write_simple(out, "OK");
        }
        Err(e) => write_err(out, &e),
    }
}

fn exec_meter(reg: &TenantRegistry, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(slug) = arg_str(args, 0) else {
        write_err(out, "usage: TENANT.METER <slug>");
        return;
    };
    match reg.get_by_slug(slug) {
        Some(entry) => write_bulk(out, &entry.meter.snapshot_json().to_string()),
        None => write_err(out, &format!("tenant '{}' not found", slug)),
    }
}

fn exec_info(reg: &TenantRegistry, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(slug) = arg_str(args, 0) else {
        write_err(out, "usage: TENANT.INFO <slug>");
        return;
    };
    match reg.get_by_slug(slug) {
        Some(entry) => write_bulk(out, &entry.info_json().to_string()),
        None => write_err(out, &format!("tenant '{}' not found", slug)),
    }
}

async fn exec_freeze_async(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(slug) = arg_str(args, 0) else {
        write_err(out, "usage: TENANT.FREEZE <slug> [DIR <path>]");
        return;
    };
    let mut custom_dir: Option<PathBuf> = None;
    let mut i = 1;
    while i < args.len() {
        let Ok(opt) = arg_str(args, i) else {
            write_err(out, "non-UTF8 option");
            return;
        };
        if opt.eq_ignore_ascii_case("DIR") {
            match arg_str(args, i + 1) {
                Ok(p) => {
                    custom_dir = Some(PathBuf::from(p));
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            }
        } else {
            write_err(out, &format!("unknown TENANT.FREEZE option '{}'", opt));
            return;
        }
    }
    let reg = registry_for_port(port);
    let Some(entry) = reg.get_by_slug(slug) else {
        write_err(out, &format!("tenant '{}' not found", slug));
        return;
    };
    match freeze_tenant_async(port, &entry, custom_dir.as_deref()).await {
        Ok(json_val) => write_bulk(out, &json_val.to_string()),
        Err(e) => write_err(out, &e),
    }
}

async fn exec_wake_async(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(slug) = arg_str(args, 0) else {
        write_err(out, "usage: TENANT.WAKE <slug>");
        return;
    };
    let reg = registry_for_port(port);
    let Some(entry) = reg.get_by_slug(slug) else {
        write_err(out, &format!("tenant '{}' not found", slug));
        return;
    };
    let was_active = entry.config.read().state == TenantState::Active;
    match ensure_tenant_awake(port, &entry).await {
        Ok(wakeup_us) => {
            let epoch = entry.meter.epoch.load(Ordering::Acquire);
            let remaining = entry.hydrating_remaining();
            let resp = json!({
                "status": "ACTIVE",
                "slug": slug,
                "epoch": epoch,
                "wakeup_us": wakeup_us,
                "already_active": was_active,
                "hydrating_remaining": remaining,
            });
            write_bulk(out, &resp.to_string());
        }
        Err(e) => write_err(out, &e),
    }
}

fn exec_flushwal(port: u16, reg: &TenantRegistry, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(slug) = arg_str(args, 0) else {
        write_err(out, "usage: TENANT.FLUSHWAL <slug> [DIR <path>]");
        return;
    };
    let mut custom_dir: Option<PathBuf> = None;
    let mut i = 1;
    while i < args.len() {
        let Ok(opt) = arg_str(args, i) else {
            write_err(out, "non-UTF8 option");
            return;
        };
        if opt.eq_ignore_ascii_case("DIR") {
            match arg_str(args, i + 1) {
                Ok(p) => {
                    custom_dir = Some(PathBuf::from(p));
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            }
        } else {
            write_err(out, &format!("unknown TENANT.FLUSHWAL option '{}'", opt));
            return;
        }
    }
    let Some(entry) = reg.get_by_slug(slug) else {
        write_err(out, &format!("tenant '{}' not found", slug));
        return;
    };
    match flush_wal_segment(port, &entry, custom_dir.as_deref()) {
        Ok((flushed, wal_path)) => {
            let epoch = entry.meter.epoch.load(Ordering::Acquire);
            let resp = json!({
                "status": "OK",
                "slug": slug,
                "epoch": epoch,
                "flushed_records": flushed,
                "wal_file": wal_path.map(|p| p.to_string_lossy().into_owned()),
            });
            write_bulk(out, &resp.to_string());
        }
        Err(e) => write_err(out, &e),
    }
}

async fn exec_takeover_async(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(slug) = arg_str(args, 0) else {
        write_err(
            out,
            "usage: TENANT.TAKEOVER <slug> DIR <path> TOKEN <token> [READONLY_TOKEN <rtok>] [SYNC_WAL yes|no] [MAX_MEM <bytes>] [MAX_QPS <ops>] [MAX_EGRESS <bytes>] [IDLE_SECS <secs>]",
        );
        return;
    };
    let mut dir: Option<PathBuf> = None;
    let mut token: Option<&str> = None;
    let mut readonly_token: Option<&str> = None;
    let mut sync_wal = false;
    let mut max_mem: u64 = 0;
    let mut max_qps: u64 = 0;
    let mut max_egress: u64 = 0;
    let mut idle_secs: u64 = DEFAULT_IDLE_TIMEOUT_SECS;

    let mut i = 1;
    while i < args.len() {
        let Ok(opt) = arg_str(args, i) else {
            write_err(out, "non-UTF8 option");
            return;
        };
        match opt.to_ascii_uppercase().as_str() {
            "DIR" => match arg_str(args, i + 1) {
                Ok(v) => {
                    dir = Some(PathBuf::from(v));
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "TOKEN" => match arg_str(args, i + 1) {
                Ok(v) => {
                    token = Some(v);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "READONLY_TOKEN" => match arg_str(args, i + 1) {
                Ok(v) => {
                    readonly_token = Some(v);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "SYNC_WAL" => match parse_yes_no_arg(args, i + 1, "SYNC_WAL") {
                Ok(v) => {
                    sync_wal = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_MEM" => match parse_u64_arg(args, i + 1, "MAX_MEM") {
                Ok(v) => {
                    max_mem = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_QPS" => match parse_u64_arg(args, i + 1, "MAX_QPS") {
                Ok(v) => {
                    max_qps = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_EGRESS" => match parse_u64_arg(args, i + 1, "MAX_EGRESS") {
                Ok(v) => {
                    max_egress = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "IDLE_SECS" => match parse_u64_arg(args, i + 1, "IDLE_SECS") {
                Ok(v) => {
                    idle_secs = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            _ => {
                write_err(out, &format!("unknown TENANT.TAKEOVER option '{}'", opt));
                return;
            }
        }
    }

    let Some(shared_dir) = dir else {
        write_err(out, "TENANT.TAKEOVER requires DIR <path>");
        return;
    };
    let Some(tok) = token else {
        write_err(out, "TENANT.TAKEOVER requires TOKEN <token>");
        return;
    };

    match takeover_tenant_async(
        port,
        slug,
        &shared_dir,
        tok,
        readonly_token,
        max_mem,
        max_qps,
        max_egress,
        idle_secs,
        sync_wal,
    )
    .await
    {
        Ok(resp) => write_bulk(out, &resp.to_string()),
        Err(e) => write_err(out, &e),
    }
}

fn encode_hex_32(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(64);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

fn decode_hex_32(hex: &str) -> Result<[u8; 32], String> {
    if hex.len() != 64 {
        return Err(format!("expected 64-char hex hash, got len {}", hex.len()));
    }
    let mut out = [0u8; 32];
    let bytes = hex.as_bytes();
    for i in 0..32 {
        let hi = (bytes[i * 2] as char)
            .to_digit(16)
            .ok_or_else(|| "invalid hex character in token hash".to_string())?;
        let lo = (bytes[i * 2 + 1] as char)
            .to_digit(16)
            .ok_or_else(|| "invalid hex character in token hash".to_string())?;
        out[i] = ((hi << 4) | lo) as u8;
    }
    Ok(out)
}

fn exec_migrate_accept(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    // Internal target-side handshake:
    // TENANT.MIGRATE ACCEPT <slug> ID <id> TOKEN_HASH <hex64> [RO_TOKEN_HASH <hex64>]
    //   [MAX_MEM <n>] [MAX_QPS <n>] [MAX_EGRESS <n>] [IDLE_SECS <n>] [EPOCH <n>]
    //   [SYNC_WAL yes|no] [STORAGE_BYTES <n>] [SNAPSHOT_DIR <path>]
    let Ok(slug) = arg_str(args, 1) else {
        write_err(out, "TENANT.MIGRATE ACCEPT requires <slug>");
        return;
    };
    let mut tenant_id: Option<u32> = None;
    let mut token_hash: Option<[u8; 32]> = None;
    let mut ro_token_hash: Option<[u8; 32]> = None;
    let mut max_mem: u64 = 0;
    let mut max_qps: u64 = 0;
    let mut max_egress: u64 = 0;
    let mut idle_secs: u64 = DEFAULT_IDLE_TIMEOUT_SECS;
    let mut epoch: u64 = 2;
    let mut sync_wal = false;
    let mut storage_bytes: u64 = 0;
    let mut snapshot_dir: Option<PathBuf> = None;

    let mut i = 2;
    while i < args.len() {
        let Ok(opt) = arg_str(args, i) else {
            write_err(out, "non-UTF8 option");
            return;
        };
        match opt.to_ascii_uppercase().as_str() {
            "ID" => match parse_u64_arg(args, i + 1, "ID") {
                Ok(v) => {
                    tenant_id = Some(v as u32);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "TOKEN_HASH" => match arg_str(args, i + 1).and_then(decode_hex_32) {
                Ok(h) => {
                    token_hash = Some(h);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "RO_TOKEN_HASH" => match arg_str(args, i + 1).and_then(decode_hex_32) {
                Ok(h) => {
                    ro_token_hash = Some(h);
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_MEM" => match parse_u64_arg(args, i + 1, "MAX_MEM") {
                Ok(v) => {
                    max_mem = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_QPS" => match parse_u64_arg(args, i + 1, "MAX_QPS") {
                Ok(v) => {
                    max_qps = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "MAX_EGRESS" => match parse_u64_arg(args, i + 1, "MAX_EGRESS") {
                Ok(v) => {
                    max_egress = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "IDLE_SECS" => match parse_u64_arg(args, i + 1, "IDLE_SECS") {
                Ok(v) => {
                    idle_secs = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "EPOCH" => match parse_u64_arg(args, i + 1, "EPOCH") {
                Ok(v) => {
                    epoch = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "SYNC_WAL" => match parse_yes_no_arg(args, i + 1, "SYNC_WAL") {
                Ok(v) => {
                    sync_wal = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "STORAGE_BYTES" => match parse_u64_arg(args, i + 1, "STORAGE_BYTES") {
                Ok(v) => {
                    storage_bytes = v;
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "SNAPSHOT_DIR" => match arg_str(args, i + 1) {
                Ok(p) => {
                    snapshot_dir = Some(PathBuf::from(p));
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            _ => {
                write_err(
                    out,
                    &format!("unknown TENANT.MIGRATE ACCEPT option '{}'", opt),
                );
                return;
            }
        }
    }

    let Some(tid) = tenant_id else {
        write_err(out, "TENANT.MIGRATE ACCEPT requires ID");
        return;
    };
    let Some(th) = token_hash else {
        write_err(out, "TENANT.MIGRATE ACCEPT requires TOKEN_HASH");
        return;
    };

    let reg = registry_for_port(port);
    match reg.upsert_migrated_tenant(
        tid,
        slug.to_string(),
        th,
        ro_token_hash,
        max_mem,
        max_qps,
        max_egress,
        idle_secs,
        snapshot_dir,
        sync_wal,
        epoch,
        storage_bytes,
    ) {
        Ok(_) => write_simple(out, "OK"),
        Err(e) => write_err(out, &e),
    }
}

async fn exec_migrate_async(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() >= 6
        && arg_str(args, 0).is_ok_and(|s| s.eq_ignore_ascii_case("ACCEPT"))
        && arg_str(args, 2).is_ok_and(|s| s.eq_ignore_ascii_case("ID"))
    {
        exec_migrate_accept(port, args, out);
        return;
    }

    let Ok(slug) = arg_str(args, 0) else {
        write_err(
            out,
            "usage: TENANT.MIGRATE <slug> TO <host>:<port> [DIR <shared_dir>] [CHUNK_SIZE <n>]",
        );
        return;
    };
    let mut target_addr: Option<String> = None;
    let mut shared_dir: Option<PathBuf> = None;
    let mut chunk_size: usize = DEFAULT_MIGRATE_CHUNK_SIZE;

    let mut i = 1;
    while i < args.len() {
        let Ok(opt) = arg_str(args, i) else {
            write_err(out, "non-UTF8 option");
            return;
        };
        match opt.to_ascii_uppercase().as_str() {
            "TO" => match arg_str(args, i + 1) {
                Ok(v) => {
                    target_addr = Some(v.to_string());
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "DIR" => match arg_str(args, i + 1) {
                Ok(v) => {
                    shared_dir = Some(PathBuf::from(v));
                    i += 2;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "CHUNK_SIZE" => match parse_u64_arg(args, i + 1, "CHUNK_SIZE") {
                Ok(v) if v > 0 => {
                    chunk_size = v as usize;
                    i += 2;
                }
                Ok(_) => {
                    write_err(out, "CHUNK_SIZE must be >= 1");
                    return;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            _ => {
                write_err(out, &format!("unknown TENANT.MIGRATE option '{}'", opt));
                return;
            }
        }
    }

    let Some(target) = target_addr else {
        write_err(out, "TENANT.MIGRATE requires TO <host>:<port>");
        return;
    };

    let reg = registry_for_port(port);
    let Some(tenant) = reg.get_by_slug(slug) else {
        write_err(out, &format!("tenant '{}' not found", slug));
        return;
    };

    match migrate_tenant_async(port, &tenant, &target, shared_dir.as_deref(), chunk_size).await {
        Ok(resp) => write_bulk(out, &resp.to_string()),
        Err(e) => write_err(out, &e),
    }
}

// ============================================================================
// Phase 3: Shared Group-Commit WAL (`RWL1` + CRC32), Atomic Fencing Lease CAS & Takeover
// ============================================================================

fn resolve_base_dir(base_port: u16, custom_base: Option<&Path>) -> PathBuf {
    match custom_base {
        Some(p) => p.to_path_buf(),
        None => std::env::temp_dir().join(format!("rudis_serverless_{}", base_port)),
    }
}

fn tenant_dir_path(base_dir: &Path, tenant_id: u32) -> PathBuf {
    base_dir.join("tenants").join(tenant_id.to_string())
}

fn lease_file_path(base_dir: &Path, tenant_id: u32) -> PathBuf {
    tenant_dir_path(base_dir, tenant_id).join("lease.json")
}

/// Encodes a batch of [`WalRecord`]s into a compact binary `RWL1` segment framed with CRC32.
///
/// Format:
/// `[magic: 4B "RWL1"] [crc32: u32 LE] [epoch: u64 LE] [first_seq: u64 LE] [record_count: u32 LE]`
/// followed by `record_count` entries:
/// `[seq: u64 LE] [timestamp_ms: u64 LE] [arg_count: u32 LE] ([arg_len: u32 LE] [arg_bytes])...`
pub fn encode_wal_segment(epoch: u64, records: &[WalRecord]) -> Vec<u8> {
    let first_seq = records.first().map_or(0, |r| r.seq);
    let mut payload = Vec::with_capacity(20 + records.len() * 48);
    payload.extend_from_slice(&epoch.to_le_bytes());
    payload.extend_from_slice(&first_seq.to_le_bytes());
    payload.extend_from_slice(&(records.len() as u32).to_le_bytes());
    for rec in records {
        payload.extend_from_slice(&rec.seq.to_le_bytes());
        payload.extend_from_slice(&rec.timestamp_ms.to_le_bytes());
        payload.extend_from_slice(&(rec.cmd_args.len() as u32).to_le_bytes());
        for arg in &rec.cmd_args {
            payload.extend_from_slice(&(arg.len() as u32).to_le_bytes());
            payload.extend_from_slice(arg);
        }
    }

    let mut crc = Crc::new();
    crc.update(&payload);
    let checksum = crc.sum();

    let mut frame = Vec::with_capacity(8 + payload.len());
    frame.extend_from_slice(WAL_MAGIC);
    frame.extend_from_slice(&checksum.to_le_bytes());
    frame.extend_from_slice(&payload);
    frame
}

/// Decodes and validates an `RWL1` WAL segment, verifying magic header and CRC32 checksum.
pub fn decode_wal_segment(bytes: &[u8]) -> Result<(u64, Vec<WalRecord>), String> {
    if bytes.len() < 28 {
        return Err("corrupt WAL segment: frame too short".to_string());
    }
    if &bytes[..4] != WAL_MAGIC {
        return Err("corrupt WAL segment: invalid RWL1 magic header".to_string());
    }
    let stored_crc = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    let payload = &bytes[8..];
    let mut crc = Crc::new();
    crc.update(payload);
    let computed_crc = crc.sum();
    if stored_crc != computed_crc {
        return Err(format!(
            "corrupt WAL segment: CRC32 mismatch (stored {:#010x} != computed {:#010x})",
            stored_crc, computed_crc
        ));
    }

    let epoch = u64::from_le_bytes(payload[0..8].try_into().unwrap());
    let _first_seq = u64::from_le_bytes(payload[8..16].try_into().unwrap());
    let rec_count = u32::from_le_bytes(payload[16..20].try_into().unwrap()) as usize;
    let mut pos = 20usize;
    let mut records = Vec::with_capacity(rec_count);

    for _ in 0..rec_count {
        if pos + 20 > payload.len() {
            return Err("corrupt WAL segment: truncated record header".to_string());
        }
        let seq = u64::from_le_bytes(payload[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let timestamp_ms = u64::from_le_bytes(payload[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let arg_count = u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;

        let mut cmd_args = Vec::with_capacity(arg_count);
        for _ in 0..arg_count {
            if pos + 4 > payload.len() {
                return Err("corrupt WAL segment: truncated arg_len".to_string());
            }
            let alen = u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + alen > payload.len() {
                return Err("corrupt WAL segment: truncated arg bytes".to_string());
            }
            cmd_args.push(payload[pos..pos + alen].to_vec());
            pos += alen;
        }
        records.push(WalRecord {
            seq,
            timestamp_ms,
            cmd_args,
        });
    }
    if pos != payload.len() {
        return Err("corrupt WAL segment: trailing bytes after records".to_string());
    }
    Ok((epoch, records))
}

fn atomic_write_file(path: &Path, bytes: &[u8]) -> Result<(), String> {
    static TMP_SEQ: AtomicU64 = AtomicU64::new(1);
    let parent = path
        .parent()
        .ok_or_else(|| format!("path {:?} has no parent dir", path))?;
    fs::create_dir_all(parent).map_err(|e| format!("failed to create dir {:?}: {}", parent, e))?;

    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".{}.tmp.{}.{}.{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("file"),
        std::process::id(),
        unix_now_ms(),
        seq
    );
    let tmp_path = parent.join(tmp_name);

    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)
        .map_err(|e| format!("failed to create temp file {:?}: {}", tmp_path, e))?;
    if let Err(e) = f.write_all(bytes) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("failed to write temp file {:?}: {}", tmp_path, e));
    }
    drop(f);
    if let Err(e) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!(
            "failed to rename {:?} -> {:?}: {}",
            tmp_path, path, e
        ));
    }
    Ok(())
}

/// Reads `lease.json` from `tenant_dir` if present.
pub fn read_lease(tenant_dir: &Path) -> Result<Option<TenantLease>, String> {
    let path = tenant_dir.join("lease.json");
    if !path.exists() {
        return Ok(None);
    }
    let data = fs::read(&path).map_err(|e| format!("failed to read {:?}: {}", path, e))?;
    let lease: TenantLease =
        serde_json::from_slice(&data).map_err(|e| format!("invalid lease.json: {}", e))?;
    Ok(Some(lease))
}

/// Atomically writes `lease.json` with epoch CAS validation (rejects if disk epoch >= new epoch).
pub fn write_lease_cas(base_dir: &Path, lease: &TenantLease) -> Result<(), String> {
    let tdir = tenant_dir_path(base_dir, lease.tenant_id);
    fs::create_dir_all(&tdir)
        .map_err(|e| format!("failed to create tenant dir {:?}: {}", tdir, e))?;
    if let Some(existing) = read_lease(&tdir)?
        && existing.epoch >= lease.epoch
    {
        return Err(format!(
            "FENCED_EPOCH lease CAS rejected: disk epoch {} >= proposed epoch {}",
            existing.epoch, lease.epoch
        ));
    }
    let bytes = serde_json::to_vec_pretty(lease)
        .map_err(|e| format!("failed to serialize lease.json: {}", e))?;
    atomic_write_file(&lease_file_path(base_dir, lease.tenant_id), &bytes)
}

/// Checks whether this tenant has been fenced by a newer epoch in `lease.json`.
/// If `disk_epoch > local_epoch`, immediately self-demotes to [`TenantState::Fenced`],
/// increments `fenced_rejects`, and returns an `Err` containing `FENCED_EPOCH`.
pub fn check_fencing_lease(tenant: &TenantEntry) -> Result<(), String> {
    let (state, snap_dir) = {
        let cfg = tenant.config.read();
        (cfg.state, cfg.snapshot_dir.clone())
    };
    if state == TenantState::Fenced {
        tenant.meter.fenced_rejects.fetch_add(1, Ordering::Relaxed);
        return Err("FENCED_EPOCH tenant ownership moved to newer epoch".to_string());
    }
    let Some(base_dir) = snap_dir else {
        return Ok(());
    };
    let tdir = tenant_dir_path(&base_dir, tenant.id);
    if let Ok(Some(disk_lease)) = read_lease(&tdir) {
        let local_epoch = tenant.meter.epoch.load(Ordering::Acquire);
        if disk_lease.epoch > local_epoch {
            tenant.config.write().state = TenantState::Fenced;
            tenant.meter.fenced_rejects.fetch_add(1, Ordering::Relaxed);
            return Err("FENCED_EPOCH tenant ownership moved to newer epoch".to_string());
        }
    }
    Ok(())
}

/// Flushes all pending in-memory WAL records for `tenant` into an atomic `RWL1`+CRC32 segment file.
fn flush_wal_segment(
    base_port: u16,
    tenant: &TenantEntry,
    custom_base: Option<&Path>,
) -> Result<(usize, Option<PathBuf>), String> {
    // Always verify fencing before persisting any WAL segment!
    check_fencing_lease(tenant)?;

    let (records, epoch) = {
        let mut wal = tenant.wal.lock();
        if wal.pending.is_empty() {
            return Ok((0, None));
        }
        let recs = std::mem::take(&mut wal.pending);
        let ep = tenant.meter.epoch.load(Ordering::Acquire);
        (recs, ep)
    };

    let configured_dir = tenant.config.read().snapshot_dir.clone();
    let base_dir = resolve_base_dir(base_port, custom_base.or(configured_dir.as_deref()));

    // Ensure lease.json exists on disk for the current epoch if not already written.
    let tdir = tenant_dir_path(&base_dir, tenant.id);
    if read_lease(&tdir)?.is_none() {
        let slug = tenant.config.read().slug.clone();
        let lease = TenantLease {
            tenant_id: tenant.id,
            slug,
            epoch,
            owner_port: base_port,
            owner_addr: None,
            updated_at_ms: unix_now_ms(),
        };
        let _ = write_lease_cas(&base_dir, &lease);
    }

    let first_seq = records[0].seq;
    let count = records.len();
    let frame = encode_wal_segment(epoch, &records);

    let wal_dir = tdir.join("wal");
    let wal_path = wal_dir.join(format!("epoch_{:08}_{:012}.wal", epoch, first_seq));
    if let Err(e) = atomic_write_file(&wal_path, &frame) {
        // Restore unflushed records on I/O failure so nothing is silently dropped.
        let mut wal = tenant.wal.lock();
        let mut restored = records;
        restored.append(&mut wal.pending);
        wal.pending = restored;
        return Err(e);
    }

    tenant
        .meter
        .wal_segments_written
        .fetch_add(1, Ordering::Relaxed);
    tenant
        .meter
        .wal_records_written
        .fetch_add(count as u64, Ordering::Relaxed);

    Ok((count, Some(wal_path)))
}

fn parse_wal_filename(name: &str) -> Option<(u64, u64)> {
    let stem = name.strip_prefix("epoch_")?.strip_suffix(".wal")?;
    let (ep_s, seq_s) = stem.split_once('_')?;
    let ep = ep_s.parse::<u64>().ok()?;
    let seq = seq_s.parse::<u64>().ok()?;
    Some((ep, seq))
}

struct DiscoveredTenant {
    tenant_id: u32,
    lease_epoch: u64,
    latest_manifest: Option<(SnapshotManifest, PathBuf)>,
}

fn find_latest_manifest_in_tenant_dir(
    tenant_dir: &Path,
) -> Result<Option<(SnapshotManifest, PathBuf)>, String> {
    let Ok(entries) = fs::read_dir(tenant_dir) else {
        return Ok(None);
    };
    let mut best: Option<(SnapshotManifest, PathBuf)> = None;
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with("epoch_") {
            continue;
        }
        let manifest_path = path.join("manifest.json");
        if !manifest_path.exists() {
            continue;
        }
        let data = fs::read(&manifest_path)
            .map_err(|e| format!("failed to read {:?}: {}", manifest_path, e))?;
        let manifest: SnapshotManifest = serde_json::from_slice(&data)
            .map_err(|e| format!("invalid manifest {:?}: {}", manifest_path, e))?;
        if best.as_ref().is_none_or(|(b, _)| manifest.epoch > b.epoch) {
            best = Some((manifest, path));
        }
    }
    Ok(best)
}

fn discover_tenant_in_shared_dir(
    shared_dir: &Path,
    target_slug: &str,
) -> Result<DiscoveredTenant, String> {
    let tenants_root = shared_dir.join("tenants");
    let entries = fs::read_dir(&tenants_root)
        .map_err(|e| format!("failed to scan {:?}: {}", tenants_root, e))?;

    for entry in entries.flatten() {
        let tdir = entry.path();
        if !tdir.is_dir() {
            continue;
        }
        if let Some(lease) = read_lease(&tdir)?
            && lease.slug == target_slug
        {
            let latest_manifest = find_latest_manifest_in_tenant_dir(&tdir)?;
            return Ok(DiscoveredTenant {
                tenant_id: lease.tenant_id,
                lease_epoch: lease.epoch,
                latest_manifest,
            });
        }
        if let Some((manifest, mdir)) = find_latest_manifest_in_tenant_dir(&tdir)?
            && manifest.slug == target_slug
        {
            return Ok(DiscoveredTenant {
                tenant_id: manifest.tenant_id,
                lease_epoch: 0,
                latest_manifest: Some((manifest, mdir)),
            });
        }
    }

    Err(format!(
        "tenant '{}' not found in shared dir {:?}",
        target_slug, shared_dir
    ))
}

#[allow(clippy::too_many_arguments)]
async fn takeover_tenant_async(
    base_port: u16,
    slug: &str,
    shared_dir: &Path,
    token: &str,
    readonly_token: Option<&str>,
    max_memory_bytes: u64,
    max_ops_per_sec: u64,
    max_egress_bytes_per_sec: u64,
    idle_timeout_secs: u64,
    sync_wal: bool,
) -> Result<Value, String> {
    let t0 = Instant::now();

    // 1. Discover tenant metadata (lease.json + optional latest snapshot manifest.json)
    let discovered = discover_tenant_in_shared_dir(shared_dir, slug)?;
    let manifest_epoch = discovered
        .latest_manifest
        .as_ref()
        .map_or(0, |(m, _)| m.epoch);
    let old_epoch = discovered.lease_epoch.max(manifest_epoch);
    let new_epoch = old_epoch.saturating_add(1);

    // 2. Atomically claim new_epoch via lease.json CAS (instantly fencing Node A!)
    let new_lease = TenantLease {
        tenant_id: discovered.tenant_id,
        slug: slug.to_string(),
        epoch: new_epoch,
        owner_port: base_port,
        owner_addr: None,
        updated_at_ms: unix_now_ms(),
    };
    write_lease_cas(shared_dir, &new_lease)?;

    // 3. Register tenant locally on Node B with the exact tenant_id & new_epoch
    let reg = registry_for_port(base_port);
    let tenant = reg.upsert_takeover_tenant(
        discovered.tenant_id,
        slug.to_string(),
        token,
        readonly_token,
        max_memory_bytes,
        max_ops_per_sec,
        max_egress_bytes_per_sec,
        idle_timeout_secs,
        shared_dir.to_path_buf(),
        sync_wal,
        new_epoch,
    )?;

    // 4. If a frozen snapshot exists, trigger Phase A lazy hydration (manifest.json + key_index.bin)
    let mut hydrated_stubs = 0usize;
    if let Some((manifest, manifest_dir)) = discovered.latest_manifest {
        let (_, stubs) = read_manifest_and_index(&manifest_dir, tenant.id, manifest.epoch)?;
        hydrated_stubs = stubs.len();
        {
            let mut cfg = tenant.config.write();
            cfg.frozen_epoch = manifest.epoch;
            cfg.last_snapshot_dir = Some(manifest_dir.clone());
        }
        if !stubs.is_empty() {
            *tenant.cold_state.lock() = Some(ColdHydrationState {
                epoch: new_epoch,
                data_blocks_path: manifest_dir.join("data_blocks.bin"),
                stubs,
                dirty_keys: HashSet::new(),
                hydrated_blocks: HashSet::new(),
                in_flight_blocks: HashMap::new(),
            });
        }
    }

    // 5. Scan & replay all WAL segments with epoch <= old_epoch in (epoch, seq) order (verifying CRC32)
    let wal_dir = tenant_dir_path(shared_dir, tenant.id).join("wal");
    let mut wal_files: Vec<(u64, u64, PathBuf)> = Vec::new();
    if wal_dir.is_dir()
        && let Ok(entries) = fs::read_dir(&wal_dir)
    {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if let Some((ep, seq)) = parse_wal_filename(name)
                && ep <= old_epoch
                && (manifest_epoch == 0 || ep > manifest_epoch)
            {
                wal_files.push((ep, seq, path));
            }
        }
    }
    wal_files.sort_by_key(|(ep, seq, _)| (*ep, *seq));

    let mut all_records: Vec<WalRecord> = Vec::new();
    let replayed_segments = wal_files.len();
    for (expected_ep, _, path) in &wal_files {
        let raw =
            fs::read(path).map_err(|e| format!("failed to read WAL segment {:?}: {}", path, e))?;
        let (seg_ep, recs) = decode_wal_segment(&raw)
            .map_err(|e| format!("WAL segment {:?} validation failed: {}", path, e))?;
        if seg_ep != *expected_ep {
            return Err(format!(
                "WAL segment {:?} epoch mismatch: header {} != filename {}",
                path, seg_ep, expected_ep
            ));
        }
        all_records.extend(recs);
    }

    let mut max_seq = 0u64;
    let replayed_records = all_records.len();
    if !all_records.is_empty() {
        // Prepare cold stubs (if any) before replaying WAL mutations so Phase B never clobbers WAL writes.
        if tenant.cold_state.lock().is_some() {
            let pairs: Vec<(String, Vec<Vec<u8>>)> = all_records
                .iter()
                .filter_map(|r| {
                    let cmd = r.cmd_args.first()?;
                    Some((
                        String::from_utf8_lossy(cmd).to_ascii_uppercase(),
                        r.cmd_args.clone(),
                    ))
                })
                .collect();
            prepare_keys_before_exec(base_port, &tenant, &pairs).await?;
        }

        // Apply replayed WAL records via pipelined loopback RESP in batches of 256.
        for chunk in all_records.chunks(256) {
            let mut wire = Vec::with_capacity(chunk.len() * 64);
            let mut valid_cmds: Vec<(String, &[Vec<u8>])> = Vec::with_capacity(chunk.len());
            for rec in chunk {
                max_seq = max_seq.max(rec.seq);
                let Some(first) = rec.cmd_args.first() else {
                    continue;
                };
                let cmd_upper = String::from_utf8_lossy(first).to_ascii_uppercase();
                let (rewritten, _) =
                    rewrite_command_for_tenant(tenant.id, &cmd_upper, &rec.cmd_args);
                encode_resp_array(&rewritten, &mut wire);
                valid_cmds.push((cmd_upper, &rec.cmd_args));
            }
            if !valid_cmds.is_empty() {
                let replies =
                    exec_loopback_pipeline_async(base_port, wire, valid_cmds.len()).await?;
                for ((cmd_upper, orig_args), (reply, _)) in valid_cmds.into_iter().zip(replies) {
                    if !matches!(reply, RespVal::Error(_)) {
                        tenant.apply_memory_accounting(&cmd_upper, orig_args);
                    }
                }
            }
        }

        tenant
            .meter
            .wal_replayed_records
            .fetch_add(replayed_records as u64, Ordering::Relaxed);
        let mut wal = tenant.wal.lock();
        if max_seq >= wal.next_seq {
            wal.next_seq = max_seq.saturating_add(1);
        }
    }

    // 6. Spawn Phase B background prefetch if any cold stubs remain
    if tenant.hydrating_remaining() > 0 {
        spawn_phase_b_prefetch(base_port, Arc::clone(&tenant), new_epoch);
    }

    let takeover_us = t0.elapsed().as_micros().max(1) as u64;
    Ok(json!({
        "status": "OK",
        "slug": slug,
        "tenant_id": tenant.id,
        "epoch": new_epoch,
        "replayed_records": replayed_records,
        "replayed_segments": replayed_segments,
        "hydrated_stubs": hydrated_stubs,
        "takeover_us": takeover_us,
    }))
}

// ============================================================================
// Phase 4: Online Zero-Downtime 3-Phase Tenant Migration & Chunked Big-Key Streaming
// ============================================================================

fn parse_target_port(addr: &str) -> Result<u16, String> {
    let (_, port_s) = addr
        .rsplit_once(':')
        .ok_or_else(|| format!("invalid target address '{}' (expected host:port)", addr))?;
    port_s
        .parse::<u16>()
        .map_err(|_| format!("invalid port in target address '{}'", addr))
}

fn resp_to_string_lossy(val: &RespVal) -> Option<String> {
    match val {
        RespVal::Simple(s) => Some(s.clone()),
        RespVal::Bulk(b) => Some(String::from_utf8_lossy(b).into_owned()),
        _ => None,
    }
}

fn resp_to_bytes(val: RespVal) -> Option<Vec<u8>> {
    match val {
        RespVal::Bulk(b) => Some(b),
        RespVal::Simple(s) => Some(s.into_bytes()),
        RespVal::Integer(n) => Some(n.to_string().into_bytes()),
        _ => None,
    }
}

/// Streams a single big collection key (`hash`, `list`, `set`, `zset`) in non-blocking
/// sub-chunks of `chunk_size` elements, yielding between chunks so foreground p99 latency stays flat.
async fn stream_big_key_chunked(
    src_conn: &mut RemoteRespConn,
    dst_conn: &mut RemoteRespConn,
    raw_key: &[u8],
    key_type: &str,
    cardinality: usize,
    pttl_ms: i64,
    chunk_size: usize,
) -> Result<u64, String> {
    // Ensure a clean destination key before streaming chunks (critical for RPUSH on lists).
    let mut del_wire = Vec::with_capacity(raw_key.len() + 32);
    encode_resp_array(&[b"DEL".to_vec(), raw_key.to_vec()], &mut del_wire);
    let _ = dst_conn.pipeline(del_wire, 1).await?;

    let mut chunks_streamed: u64 = 0;

    match key_type {
        "hash" => {
            let mut cursor = b"0".to_vec();
            let count_bytes = chunk_size.to_string().into_bytes();
            loop {
                let mut wire = Vec::with_capacity(raw_key.len() + 64);
                encode_resp_array(
                    &[
                        b"HSCAN".to_vec(),
                        raw_key.to_vec(),
                        cursor,
                        b"COUNT".to_vec(),
                        count_bytes.clone(),
                    ],
                    &mut wire,
                );
                let mut replies = src_conn.pipeline(wire, 1).await?;
                let (reply, _) = replies
                    .pop()
                    .ok_or_else(|| "missing HSCAN reply".to_string())?;
                let RespVal::Array(mut pair) = reply else {
                    return Err(format!("unexpected HSCAN reply: {:?}", reply));
                };
                if pair.len() != 2 {
                    return Err("malformed HSCAN reply pair".to_string());
                }
                let items_val = pair.pop().unwrap();
                let next_cursor_val = pair.pop().unwrap();
                let next_cursor =
                    resp_to_bytes(next_cursor_val).ok_or_else(|| "bad HSCAN cursor".to_string())?;

                if let RespVal::Array(items) = items_val {
                    let mut raw_items: Vec<Vec<u8>> = Vec::with_capacity(items.len());
                    for item in items {
                        if let Some(b) = resp_to_bytes(item) {
                            raw_items.push(b);
                        }
                    }
                    // Strictly chunk by `chunk_size` field-value pairs (2 items per pair).
                    for sub in raw_items.chunks(chunk_size.saturating_mul(2)) {
                        if sub.len() < 2 {
                            continue;
                        }
                        let pair_len = sub.len() - (sub.len() % 2);
                        let mut cmd = Vec::with_capacity(2 + pair_len);
                        cmd.push(b"HSET".to_vec());
                        cmd.push(raw_key.to_vec());
                        cmd.extend_from_slice(&sub[..pair_len]);
                        let mut w = Vec::with_capacity(pair_len * 24 + raw_key.len() + 32);
                        encode_resp_array(&cmd, &mut w);
                        let dst_replies = dst_conn.pipeline(w, 1).await?;
                        if let Some((RespVal::Error(e), _)) = dst_replies.first() {
                            return Err(format!("target HSET failed: {}", e));
                        }
                        chunks_streamed += 1;
                        monoio::time::sleep(Duration::ZERO).await;
                    }
                }
                if next_cursor == b"0" {
                    break;
                }
                cursor = next_cursor;
            }
        }
        "list" => {
            let mut start = 0usize;
            while start < cardinality {
                let stop = (start + chunk_size - 1).min(cardinality - 1);
                let mut wire = Vec::with_capacity(raw_key.len() + 64);
                encode_resp_array(
                    &[
                        b"LRANGE".to_vec(),
                        raw_key.to_vec(),
                        start.to_string().into_bytes(),
                        stop.to_string().into_bytes(),
                    ],
                    &mut wire,
                );
                let mut replies = src_conn.pipeline(wire, 1).await?;
                let (reply, _) = replies
                    .pop()
                    .ok_or_else(|| "missing LRANGE reply".to_string())?;
                let RespVal::Array(elems) = reply else {
                    return Err(format!("unexpected LRANGE reply: {:?}", reply));
                };
                if elems.is_empty() {
                    break;
                }
                let got = elems.len();
                let mut cmd = Vec::with_capacity(2 + got);
                cmd.push(b"RPUSH".to_vec());
                cmd.push(raw_key.to_vec());
                for el in elems {
                    if let Some(b) = resp_to_bytes(el) {
                        cmd.push(b);
                    }
                }
                if cmd.len() > 2 {
                    let mut w = Vec::with_capacity(got * 24 + raw_key.len() + 32);
                    encode_resp_array(&cmd, &mut w);
                    let dst_replies = dst_conn.pipeline(w, 1).await?;
                    if let Some((RespVal::Error(e), _)) = dst_replies.first() {
                        return Err(format!("target RPUSH failed: {}", e));
                    }
                    chunks_streamed += 1;
                    monoio::time::sleep(Duration::ZERO).await;
                }
                start += got;
            }
        }
        "set" => {
            let mut cursor = b"0".to_vec();
            let count_bytes = chunk_size.to_string().into_bytes();
            loop {
                let mut wire = Vec::with_capacity(raw_key.len() + 64);
                encode_resp_array(
                    &[
                        b"SSCAN".to_vec(),
                        raw_key.to_vec(),
                        cursor,
                        b"COUNT".to_vec(),
                        count_bytes.clone(),
                    ],
                    &mut wire,
                );
                let mut replies = src_conn.pipeline(wire, 1).await?;
                let (reply, _) = replies
                    .pop()
                    .ok_or_else(|| "missing SSCAN reply".to_string())?;
                let RespVal::Array(mut pair) = reply else {
                    return Err(format!("unexpected SSCAN reply: {:?}", reply));
                };
                if pair.len() != 2 {
                    return Err("malformed SSCAN reply pair".to_string());
                }
                let items_val = pair.pop().unwrap();
                let next_cursor_val = pair.pop().unwrap();
                let next_cursor =
                    resp_to_bytes(next_cursor_val).ok_or_else(|| "bad SSCAN cursor".to_string())?;

                if let RespVal::Array(items) = items_val {
                    let mut raw_items: Vec<Vec<u8>> = Vec::with_capacity(items.len());
                    for item in items {
                        if let Some(b) = resp_to_bytes(item) {
                            raw_items.push(b);
                        }
                    }
                    for sub in raw_items.chunks(chunk_size) {
                        if sub.is_empty() {
                            continue;
                        }
                        let mut cmd = Vec::with_capacity(2 + sub.len());
                        cmd.push(b"SADD".to_vec());
                        cmd.push(raw_key.to_vec());
                        cmd.extend_from_slice(sub);
                        let mut w = Vec::with_capacity(sub.len() * 24 + raw_key.len() + 32);
                        encode_resp_array(&cmd, &mut w);
                        let dst_replies = dst_conn.pipeline(w, 1).await?;
                        if let Some((RespVal::Error(e), _)) = dst_replies.first() {
                            return Err(format!("target SADD failed: {}", e));
                        }
                        chunks_streamed += 1;
                        monoio::time::sleep(Duration::ZERO).await;
                    }
                }
                if next_cursor == b"0" {
                    break;
                }
                cursor = next_cursor;
            }
        }
        "zset" => {
            let mut cursor = b"0".to_vec();
            let count_bytes = chunk_size.to_string().into_bytes();
            loop {
                let mut wire = Vec::with_capacity(raw_key.len() + 64);
                encode_resp_array(
                    &[
                        b"ZSCAN".to_vec(),
                        raw_key.to_vec(),
                        cursor,
                        b"COUNT".to_vec(),
                        count_bytes.clone(),
                    ],
                    &mut wire,
                );
                let mut replies = src_conn.pipeline(wire, 1).await?;
                let (reply, _) = replies
                    .pop()
                    .ok_or_else(|| "missing ZSCAN reply".to_string())?;
                let RespVal::Array(mut pair) = reply else {
                    return Err(format!("unexpected ZSCAN reply: {:?}", reply));
                };
                if pair.len() != 2 {
                    return Err("malformed ZSCAN reply pair".to_string());
                }
                let items_val = pair.pop().unwrap();
                let next_cursor_val = pair.pop().unwrap();
                let next_cursor =
                    resp_to_bytes(next_cursor_val).ok_or_else(|| "bad ZSCAN cursor".to_string())?;

                if let RespVal::Array(items) = items_val {
                    let mut raw_items: Vec<Vec<u8>> = Vec::with_capacity(items.len());
                    for item in items {
                        if let Some(b) = resp_to_bytes(item) {
                            raw_items.push(b);
                        }
                    }
                    // ZSCAN returns [member, score, ...]; ZADD expects [score, member, ...].
                    for sub in raw_items.chunks(chunk_size.saturating_mul(2)) {
                        let pair_len = sub.len() - (sub.len() % 2);
                        if pair_len < 2 {
                            continue;
                        }
                        let mut cmd = Vec::with_capacity(2 + pair_len);
                        cmd.push(b"ZADD".to_vec());
                        cmd.push(raw_key.to_vec());
                        let mut j = 0;
                        while j + 1 < pair_len {
                            cmd.push(sub[j + 1].clone()); // score
                            cmd.push(sub[j].clone()); // member
                            j += 2;
                        }
                        let mut w = Vec::with_capacity(pair_len * 24 + raw_key.len() + 32);
                        encode_resp_array(&cmd, &mut w);
                        let dst_replies = dst_conn.pipeline(w, 1).await?;
                        if let Some((RespVal::Error(e), _)) = dst_replies.first() {
                            return Err(format!("target ZADD failed: {}", e));
                        }
                        chunks_streamed += 1;
                        monoio::time::sleep(Duration::ZERO).await;
                    }
                }
                if next_cursor == b"0" {
                    break;
                }
                cursor = next_cursor;
            }
        }
        other => {
            return Err(format!("unsupported big-key type '{}'", other));
        }
    }

    // Preserve TTL if set on the source big key.
    if pttl_ms > 0 {
        let mut wire = Vec::with_capacity(raw_key.len() + 48);
        encode_resp_array(
            &[
                b"PEXPIRE".to_vec(),
                raw_key.to_vec(),
                pttl_ms.to_string().into_bytes(),
            ],
            &mut wire,
        );
        let dst_replies = dst_conn.pipeline(wire, 1).await?;
        if let Some((RespVal::Error(e), _)) = dst_replies.first() {
            return Err(format!("target PEXPIRE failed: {}", e));
        }
    }

    Ok(chunks_streamed)
}

async fn replay_delta_records_to_dst(
    dst_conn: &mut RemoteRespConn,
    tenant_id: u32,
    records: &[WalRecord],
    evict_keys: &mut HashSet<Vec<u8>>,
) -> Result<usize, String> {
    let mut replayed = 0usize;
    for chunk in records.chunks(256) {
        let mut wire = Vec::with_capacity(chunk.len() * 64);
        let mut count = 0usize;
        for rec in chunk {
            let Some(first) = rec.cmd_args.first() else {
                continue;
            };
            let cmd_upper = String::from_utf8_lossy(first).to_ascii_uppercase();
            // Record touched user keys so Phase 3 async eviction cleans them from Node A too.
            match cmd_upper.as_str() {
                "MSET" => {
                    let mut idx = 1;
                    while idx < rec.cmd_args.len() {
                        evict_keys.insert(rec.cmd_args[idx].clone());
                        idx += 2;
                    }
                }
                "DEL" => {
                    for k in rec.cmd_args.iter().skip(1) {
                        evict_keys.insert(k.clone());
                    }
                }
                _ => {
                    if let Some(k) = rec.cmd_args.get(1) {
                        evict_keys.insert(k.clone());
                    }
                }
            }
            let (rewritten, _) = rewrite_command_for_tenant(tenant_id, &cmd_upper, &rec.cmd_args);
            encode_resp_array(&rewritten, &mut wire);
            count += 1;
        }
        if count > 0 {
            let replies = dst_conn.pipeline(wire, count).await?;
            for (reply, _) in replies {
                if let RespVal::Error(e) = reply {
                    return Err(format!("delta WAL replay on target failed: {}", e));
                }
            }
            replayed += count;
        }
    }
    Ok(replayed)
}

async fn migrate_tenant_async(
    base_port: u16,
    tenant: &Arc<TenantEntry>,
    target_addr: &str,
    custom_dir: Option<&Path>,
    chunk_size: usize,
) -> Result<Value, String> {
    let t0 = Instant::now();
    let target_port = parse_target_port(target_addr)?;

    // 0. Validate fencing & active state; drain any cold stubs before migrating.
    check_fencing_lease(tenant)?;
    if tenant.hydrating_remaining() > 0 {
        hydrate_all_remaining_blocks(base_port, tenant).await?;
    }
    let slug = {
        let cfg = tenant.config.read();
        if cfg.state != TenantState::Active {
            return Err(format!(
                "cannot migrate tenant '{}' in state {}",
                cfg.slug,
                cfg.state.as_str()
            ));
        }
        cfg.slug.clone()
    };

    // Start recording concurrent writes into `migration_delta` BEFORE Phase 1 SCAN begins.
    *tenant.migration_delta.lock() = Some(Vec::new());

    let mig_res: Result<Value, String> = async {
        let src_addr = format!("127.0.0.1:{}", base_port);
        let mut src_conn = RemoteRespConn::connect(&src_addr).await?;
        let mut dst_conn = RemoteRespConn::connect(target_addr).await?;

        // ====================================================================
        // Phase 1: Non-Blocking Chunked Snapshot Streaming
        // ====================================================================
        let glob_pat = encode_tenant_glob_pattern(tenant.id, b"*");
        let scan_count_bytes = MIGRATE_SCAN_COUNT.to_string().into_bytes();
        let mut scan_cursor = b"0".to_vec();
        let mut seen_keys: HashSet<Vec<u8>> = HashSet::new();
        let mut keys_migrated: u64 = 0;
        let mut big_keys_migrated: u64 = 0;
        let mut big_key_chunks_streamed: u64 = 0;

        loop {
            let mut scan_wire = Vec::with_capacity(128);
            encode_resp_array(
                &[
                    b"SCAN".to_vec(),
                    scan_cursor,
                    b"MATCH".to_vec(),
                    glob_pat.clone(),
                    b"COUNT".to_vec(),
                    scan_count_bytes.clone(),
                ],
                &mut scan_wire,
            );
            let mut scan_replies = src_conn.pipeline(scan_wire, 1).await?;
            let (scan_reply, _) = scan_replies
                .pop()
                .ok_or_else(|| "missing SCAN reply during migration".to_string())?;
            let RespVal::Array(mut pair) = scan_reply else {
                return Err(format!("unexpected SCAN reply: {:?}", scan_reply));
            };
            if pair.len() != 2 {
                return Err("malformed SCAN reply pair".to_string());
            }
            let keys_val = pair.pop().unwrap();
            let next_cursor_val = pair.pop().unwrap();
            let next_cursor = resp_to_bytes(next_cursor_val)
                .ok_or_else(|| "malformed SCAN cursor".to_string())?;

            let mut batch_user_keys: Vec<Vec<u8>> = Vec::new();
            if let RespVal::Array(items) = keys_val {
                for item in items {
                    if let RespVal::Bulk(raw) = item
                        && let Some(ukey) = decode_tenant_key(tenant.id, &raw)
                        && seen_keys.insert(ukey.to_vec())
                    {
                        batch_user_keys.push(ukey.to_vec());
                    }
                }
            }

            if !batch_user_keys.is_empty() {
                // 1a. Pipeline TYPE + PTTL on Node A for this batch.
                let mut meta_wire = Vec::with_capacity(batch_user_keys.len() * 64);
                let batch_raw_keys: Vec<Vec<u8>> = batch_user_keys
                    .iter()
                    .map(|uk| encode_tenant_key(tenant.id, uk))
                    .collect();
                for rk in &batch_raw_keys {
                    encode_resp_array(&[b"TYPE".to_vec(), rk.clone()], &mut meta_wire);
                    encode_resp_array(&[b"PTTL".to_vec(), rk.clone()], &mut meta_wire);
                }
                let meta_replies = src_conn
                    .pipeline(meta_wire, batch_raw_keys.len() * 2)
                    .await?;

                struct KeyMeta {
                    raw_key: Vec<u8>,
                    key_type: String,
                    pttl_ms: i64,
                }
                let mut metas: Vec<KeyMeta> = Vec::with_capacity(batch_raw_keys.len());
                let mut coll_indices: Vec<usize> = Vec::new();

                for (idx, rk) in batch_raw_keys.into_iter().enumerate() {
                    let key_type =
                        resp_to_string_lossy(&meta_replies[idx * 2].0).unwrap_or_default();
                    if key_type.is_empty() || key_type == "none" {
                        continue;
                    }
                    let pttl_ms = match meta_replies[idx * 2 + 1].0 {
                        RespVal::Integer(ms) if ms > 0 => ms,
                        _ => 0,
                    };
                    if matches!(key_type.as_str(), "hash" | "list" | "set" | "zset") {
                        coll_indices.push(metas.len());
                    }
                    metas.push(KeyMeta {
                        raw_key: rk,
                        key_type,
                        pttl_ms,
                    });
                }

                // 1b. Pipeline cardinality check for collection keys.
                let mut cardinalities: HashMap<usize, usize> =
                    HashMap::with_capacity(coll_indices.len());
                if !coll_indices.is_empty() {
                    let mut card_wire = Vec::with_capacity(coll_indices.len() * 48);
                    for &mi in &coll_indices {
                        let card_cmd: &[u8] = match metas[mi].key_type.as_str() {
                            "hash" => b"HLEN",
                            "list" => b"LLEN",
                            "set" => b"SCARD",
                            "zset" => b"ZCARD",
                            _ => unreachable!(),
                        };
                        encode_resp_array(
                            &[card_cmd.to_vec(), metas[mi].raw_key.clone()],
                            &mut card_wire,
                        );
                    }
                    let card_replies = src_conn.pipeline(card_wire, coll_indices.len()).await?;
                    for (ci, &mi) in coll_indices.iter().enumerate() {
                        if let RespVal::Integer(n) = card_replies[ci].0
                            && n > 0
                        {
                            cardinalities.insert(mi, n as usize);
                        }
                    }
                }

                // 1c. Partition into normal keys (DUMP/RESTORE in 64 KiB batches) & big keys.
                let mut normal_indices: Vec<usize> = Vec::new();
                let mut big_indices: Vec<(usize, usize)> = Vec::new();
                for (mi, _) in metas.iter().enumerate() {
                    if let Some(&card) = cardinalities.get(&mi)
                        && card > chunk_size
                    {
                        big_indices.push((mi, card));
                    } else {
                        normal_indices.push(mi);
                    }
                }

                // 1d. Stream normal keys via DUMP -> 64 KiB pipelined RESTORE REPLACE batches.
                if !normal_indices.is_empty() {
                    let mut dump_wire = Vec::with_capacity(normal_indices.len() * 48);
                    for &mi in &normal_indices {
                        encode_resp_array(
                            &[b"DUMP".to_vec(), metas[mi].raw_key.clone()],
                            &mut dump_wire,
                        );
                    }
                    let dump_replies = src_conn.pipeline(dump_wire, normal_indices.len()).await?;

                    let mut restore_wire = Vec::with_capacity(MIGRATE_BATCH_TARGET_BYTES);
                    let mut restore_count = 0usize;

                    for (di, &mi) in normal_indices.iter().enumerate() {
                        let RespVal::Bulk(ref dump_bytes) = dump_replies[di].0 else {
                            continue; // Expired or deleted between SCAN and DUMP.
                        };
                        let ttl_bytes = metas[mi].pttl_ms.max(0).to_string().into_bytes();
                        encode_resp_array(
                            &[
                                b"RESTORE".to_vec(),
                                metas[mi].raw_key.clone(),
                                ttl_bytes,
                                dump_bytes.clone(),
                                b"REPLACE".to_vec(),
                            ],
                            &mut restore_wire,
                        );
                        restore_count += 1;
                        keys_migrated += 1;

                        if restore_wire.len() >= MIGRATE_BATCH_TARGET_BYTES {
                            let replies = dst_conn
                                .pipeline(std::mem::take(&mut restore_wire), restore_count)
                                .await?;
                            for (r, _) in replies {
                                if let RespVal::Error(e) = r {
                                    return Err(format!("target RESTORE failed: {}", e));
                                }
                            }
                            restore_count = 0;
                            monoio::time::sleep(Duration::ZERO).await;
                        }
                    }

                    if restore_count > 0 {
                        let replies = dst_conn.pipeline(restore_wire, restore_count).await?;
                        for (r, _) in replies {
                            if let RespVal::Error(e) = r {
                                return Err(format!("target RESTORE failed: {}", e));
                            }
                        }
                    }
                }

                // 1e. Stream big collection keys in non-blocking sub-chunks of `chunk_size`.
                for (mi, card) in big_indices {
                    let m = &metas[mi];
                    let chunks = stream_big_key_chunked(
                        &mut src_conn,
                        &mut dst_conn,
                        &m.raw_key,
                        &m.key_type,
                        card,
                        m.pttl_ms,
                        chunk_size,
                    )
                    .await?;
                    big_key_chunks_streamed += chunks;
                    big_keys_migrated += 1;
                    keys_migrated += 1;
                }
            }

            if next_cursor == b"0" {
                break;
            }
            scan_cursor = next_cursor;
            monoio::time::sleep(Duration::ZERO).await;
        }

        // ====================================================================
        // Phase 2: Delta WAL Catch-Up (replay concurrent writes until < 64)
        // ====================================================================
        let mut delta_records_replayed: usize = 0;
        for _ in 0..16 {
            let batch = {
                let mut guard = tenant.migration_delta.lock();
                guard.as_mut().map(std::mem::take).unwrap_or_default()
            };
            if batch.is_empty() {
                break;
            }
            delta_records_replayed +=
                replay_delta_records_to_dst(&mut dst_conn, tenant.id, &batch, &mut seen_keys)
                    .await?;
            let remaining = tenant.migration_delta.lock().as_ref().map_or(0, Vec::len);
            if remaining < MIGRATE_DELTA_CUTOVER_THRESHOLD {
                break;
            }
        }

        // ====================================================================
        // Phase 3: Atomic Cutover (< 5ms)
        // ====================================================================
        let t_cutover = Instant::now();
        tenant.config.write().state = TenantState::Migrating;

        // Wait briefly (up to 5ms) for any already-dispatched foreground HTTP writes to finish.
        for _ in 0..50 {
            if tenant.in_flight_writes.load(Ordering::Acquire) == 0 {
                break;
            }
            monoio::time::sleep(Duration::from_micros(100)).await;
        }

        // Flush final delta WAL records while writes are gated.
        let final_delta = {
            let mut guard = tenant.migration_delta.lock();
            guard.as_mut().map(std::mem::take).unwrap_or_default()
        };
        if !final_delta.is_empty() {
            delta_records_replayed +=
                replay_delta_records_to_dst(&mut dst_conn, tenant.id, &final_delta, &mut seen_keys)
                    .await?;
        }

        // Snapshot tenant metadata & compute next fencing epoch.
        let old_epoch = tenant.meter.epoch.load(Ordering::Acquire);
        let new_epoch = old_epoch.saturating_add(1);
        let storage_bytes = tenant.meter.storage_bytes.load(Ordering::Relaxed);
        let (
            token_hash,
            ro_token_hash,
            max_mem,
            max_qps,
            max_egress,
            idle_secs,
            configured_dir,
            sync_wal,
        ) = {
            let cfg = tenant.config.read();
            (
                cfg.token_hash,
                cfg.readonly_token_hash,
                cfg.max_memory_bytes,
                cfg.max_ops_per_sec,
                cfg.max_egress_bytes_per_sec,
                cfg.idle_timeout_secs,
                cfg.snapshot_dir.clone(),
                cfg.sync_wal,
            )
        };
        let effective_dir = custom_dir.map(Path::to_path_buf).or(configured_dir);

        // Advance `lease.json` fencing epoch naming Node B as owner (if shared_dir is configured).
        if let Some(ref base_dir) = effective_dir {
            let lease = TenantLease {
                tenant_id: tenant.id,
                slug: slug.clone(),
                epoch: new_epoch,
                owner_port: target_port,
                owner_addr: Some(target_addr.to_string()),
                updated_at_ms: unix_now_ms(),
            };
            write_lease_cas(base_dir, &lease)?;
        }

        // Register tenant on target Node B preserving tenant_id, token_hash, quotas, and new_epoch.
        let mut accept_cmd: Vec<Vec<u8>> = vec![
            b"TENANT.MIGRATE".to_vec(),
            b"ACCEPT".to_vec(),
            slug.as_bytes().to_vec(),
            b"ID".to_vec(),
            tenant.id.to_string().into_bytes(),
            b"TOKEN_HASH".to_vec(),
            encode_hex_32(&token_hash).into_bytes(),
            b"MAX_MEM".to_vec(),
            max_mem.to_string().into_bytes(),
            b"MAX_QPS".to_vec(),
            max_qps.to_string().into_bytes(),
            b"MAX_EGRESS".to_vec(),
            max_egress.to_string().into_bytes(),
            b"IDLE_SECS".to_vec(),
            idle_secs.to_string().into_bytes(),
            b"EPOCH".to_vec(),
            new_epoch.to_string().into_bytes(),
            b"SYNC_WAL".to_vec(),
            (if sync_wal {
                b"yes".as_slice()
            } else {
                b"no".as_slice()
            })
            .to_vec(),
            b"STORAGE_BYTES".to_vec(),
            storage_bytes.to_string().into_bytes(),
        ];
        if let Some(ro_h) = ro_token_hash {
            accept_cmd.push(b"RO_TOKEN_HASH".to_vec());
            accept_cmd.push(encode_hex_32(&ro_h).into_bytes());
        }
        if let Some(ref base_dir) = effective_dir {
            accept_cmd.push(b"SNAPSHOT_DIR".to_vec());
            accept_cmd.push(base_dir.to_string_lossy().into_owned().into_bytes());
        }
        let mut accept_wire = Vec::with_capacity(512);
        encode_resp_array(&accept_cmd, &mut accept_wire);
        let accept_replies = dst_conn.pipeline(accept_wire, 1).await?;
        if let Some((RespVal::Error(e), _)) = accept_replies.first() {
            return Err(format!("target TENANT.MIGRATE ACCEPT failed: {}", e));
        }

        // Atomically fence Node A & record redirect target.
        {
            let mut cfg = tenant.config.write();
            cfg.state = TenantState::Fenced;
            cfg.migrated_to = Some(target_addr.to_string());
        }
        *tenant.migration_delta.lock() = None;

        let cutover_us = t_cutover.elapsed().as_micros().max(1) as u64;
        let migration_us = t0.elapsed().as_micros().max(1) as u64;
        tenant
            .meter
            .migrations_completed
            .fetch_add(1, Ordering::Relaxed);
        tenant
            .meter
            .big_key_chunks_streamed
            .fetch_add(big_key_chunks_streamed, Ordering::Relaxed);
        tenant
            .meter
            .last_migration_us
            .store(migration_us, Ordering::Relaxed);

        // Asynchronously evict all migrated source keys from Node A without blocking cutover return!
        let evict_keys: Vec<Vec<u8>> = seen_keys.into_iter().collect();
        let tid = tenant.id;
        monoio::spawn(async move {
            for chunk in evict_keys.chunks(256) {
                let mut del_cmd = Vec::with_capacity(1 + chunk.len());
                del_cmd.push(b"DEL".to_vec());
                for ukey in chunk {
                    del_cmd.push(encode_tenant_key(tid, ukey));
                }
                let mut wire = Vec::with_capacity(del_cmd.len() * 32);
                encode_resp_array(&del_cmd, &mut wire);
                let _ = exec_loopback_pipeline_async(base_port, wire, 1).await;
            }
        });

        Ok(json!({
            "status": "MIGRATED",
            "slug": slug,
            "tenant_id": tenant.id,
            "migrated_to": target_addr,
            "keys_migrated": keys_migrated,
            "big_keys_migrated": big_keys_migrated,
            "big_key_chunks_streamed": big_key_chunks_streamed,
            "delta_records_replayed": delta_records_replayed,
            "new_epoch": new_epoch,
            "cutover_us": cutover_us,
            "migration_us": migration_us,
        }))
    }
    .await;

    if mig_res.is_err() {
        // Roll back Node A cleanly if migration aborted before cutover completed.
        let mut cfg = tenant.config.write();
        if cfg.state == TenantState::Migrating {
            cfg.state = TenantState::Active;
        }
        *tenant.migration_delta.lock() = None;
    }

    mig_res
}

// ============================================================================
// Phase 2: Compact Segmented Freeze Format (`manifest.json` + `key_index.bin` + `data_blocks.bin`)
// ============================================================================

#[derive(Debug, Clone)]
struct FrozenKeyRecord {
    user_key: Vec<u8>,
    value_type: u8,
    expire_at_ms: i64,
    dump_bytes: Vec<u8>,
}

fn value_type_to_u8(ty: &str) -> u8 {
    match ty {
        "string" => 0,
        "hash" => 1,
        "list" => 2,
        "set" => 3,
        "zset" => 4,
        "stream" => 5,
        _ => 255,
    }
}

fn resolve_epoch_dir(
    base_port: u16,
    tenant_id: u32,
    epoch: u64,
    custom_base: Option<&Path>,
) -> PathBuf {
    let base = match custom_base {
        Some(p) => p.to_path_buf(),
        None => std::env::temp_dir().join(format!("rudis_serverless_{}", base_port)),
    };
    base.join("tenants")
        .join(tenant_id.to_string())
        .join(format!("epoch_{}", epoch))
}

fn write_segmented_snapshot(
    dir: &Path,
    tenant_id: u32,
    slug: &str,
    epoch: u64,
    mut records: Vec<FrozenKeyRecord>,
) -> Result<SnapshotManifest, String> {
    fs::create_dir_all(dir)
        .map_err(|e| format!("failed to create snapshot dir {:?}: {}", dir, e))?;

    // Sort by user_key for deterministic layout and range-read locality.
    records.sort_by(|a, b| a.user_key.cmp(&b.user_key));

    let mut data_blocks_buf: Vec<u8> = Vec::new();
    let mut index_entries: Vec<(&[u8], u8, u64, u32, i64)> = Vec::with_capacity(records.len());
    let mut total_uncompressed_bytes: u64 = 0;

    fn flush_block<'a>(
        block_recs: &[&'a FrozenKeyRecord],
        data_blocks_buf: &mut Vec<u8>,
        index_entries: &mut Vec<(&'a [u8], u8, u64, u32, i64)>,
        total_uncompressed_bytes: &mut u64,
    ) -> Result<(), String> {
        if block_recs.is_empty() {
            return Ok(());
        }
        let mut raw_block = Vec::with_capacity(DATA_BLOCK_TARGET_BYTES.min(65_536));
        raw_block.extend_from_slice(&(block_recs.len() as u32).to_le_bytes());
        for rec in block_recs {
            raw_block.extend_from_slice(&(rec.user_key.len() as u32).to_le_bytes());
            raw_block.extend_from_slice(&rec.user_key);
            raw_block.extend_from_slice(&rec.expire_at_ms.to_le_bytes());
            raw_block.extend_from_slice(&(rec.dump_bytes.len() as u32).to_le_bytes());
            raw_block.extend_from_slice(&rec.dump_bytes);
        }
        *total_uncompressed_bytes = total_uncompressed_bytes.saturating_add(raw_block.len() as u64);

        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder
            .write_all(&raw_block)
            .map_err(|e| format!("gzip compress block failed: {}", e))?;
        let compressed = encoder
            .finish()
            .map_err(|e| format!("gzip finish block failed: {}", e))?;

        let block_offset = data_blocks_buf.len() as u64;
        let block_len = compressed.len() as u32;
        data_blocks_buf.extend_from_slice(&compressed);

        for rec in block_recs {
            index_entries.push((
                &rec.user_key,
                rec.value_type,
                block_offset,
                block_len,
                rec.expire_at_ms,
            ));
        }
        Ok(())
    }

    let mut cur_block: Vec<&FrozenKeyRecord> = Vec::new();
    let mut cur_raw_bytes: usize = 4; // record_count header
    for rec in &records {
        let rec_bytes = 4 + rec.user_key.len() + 8 + 4 + rec.dump_bytes.len();
        if !cur_block.is_empty()
            && cur_raw_bytes.saturating_add(rec_bytes) > DATA_BLOCK_TARGET_BYTES
        {
            flush_block(
                &cur_block,
                &mut data_blocks_buf,
                &mut index_entries,
                &mut total_uncompressed_bytes,
            )?;
            cur_block.clear();
            cur_raw_bytes = 4;
        }
        cur_block.push(rec);
        cur_raw_bytes = cur_raw_bytes.saturating_add(rec_bytes);
    }
    flush_block(
        &cur_block,
        &mut data_blocks_buf,
        &mut index_entries,
        &mut total_uncompressed_bytes,
    )?;

    // Build compact key_index.bin:
    // [magic: 4B "RKI1"] [key_count: u32 LE]
    // repeated: [key_len: u32 LE] [user_key] [value_type: u8] [block_offset: u64 LE] [block_len: u32 LE] [ttl_ms: i64 LE]
    let mut key_index_buf = Vec::with_capacity(8 + index_entries.len() * 32);
    key_index_buf.extend_from_slice(KEY_INDEX_MAGIC);
    key_index_buf.extend_from_slice(&(index_entries.len() as u32).to_le_bytes());
    for (ukey, vtype, offset, len, ttl_ms) in &index_entries {
        key_index_buf.extend_from_slice(&(ukey.len() as u32).to_le_bytes());
        key_index_buf.extend_from_slice(ukey);
        key_index_buf.push(*vtype);
        key_index_buf.extend_from_slice(&offset.to_le_bytes());
        key_index_buf.extend_from_slice(&len.to_le_bytes());
        key_index_buf.extend_from_slice(&ttl_ms.to_le_bytes());
    }

    let mut crc = Crc::new();
    crc.update(&key_index_buf);
    crc.update(&data_blocks_buf);
    let crc32 = crc.sum();

    let manifest = SnapshotManifest {
        tenant_id,
        slug: slug.to_string(),
        epoch,
        key_count: records.len() as u64,
        data_bytes: total_uncompressed_bytes,
        compressed_bytes: data_blocks_buf.len() as u64,
        crc32,
        frozen_at_ms: unix_now_ms(),
    };

    fs::write(dir.join("data_blocks.bin"), &data_blocks_buf)
        .map_err(|e| format!("failed to write data_blocks.bin: {}", e))?;
    fs::write(dir.join("key_index.bin"), &key_index_buf)
        .map_err(|e| format!("failed to write key_index.bin: {}", e))?;
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)
        .map_err(|e| format!("failed to serialize manifest.json: {}", e))?;
    fs::write(dir.join("manifest.json"), &manifest_bytes)
        .map_err(|e| format!("failed to write manifest.json: {}", e))?;

    Ok(manifest)
}

fn read_manifest_and_index(
    dir: &Path,
    expected_tenant_id: u32,
    expected_epoch: u64,
) -> Result<(SnapshotManifest, HashMap<Vec<u8>, ColdStub>), String> {
    let manifest_bytes = fs::read(dir.join("manifest.json"))
        .map_err(|e| format!("failed to read manifest.json in {:?}: {}", dir, e))?;
    let manifest: SnapshotManifest = serde_json::from_slice(&manifest_bytes)
        .map_err(|e| format!("invalid manifest.json: {}", e))?;

    // Fencing Epoch validation: reject stale or mismatched snapshots!
    if manifest.tenant_id != expected_tenant_id {
        return Err(format!(
            "fencing mismatch: manifest tenant_id {} != expected {}",
            manifest.tenant_id, expected_tenant_id
        ));
    }
    if manifest.epoch != expected_epoch {
        return Err(format!(
            "fencing epoch mismatch: manifest epoch {} != expected {}",
            manifest.epoch, expected_epoch
        ));
    }

    let idx_bytes = fs::read(dir.join("key_index.bin"))
        .map_err(|e| format!("failed to read key_index.bin: {}", e))?;
    if idx_bytes.len() < 8 || &idx_bytes[..4] != KEY_INDEX_MAGIC {
        return Err("corrupt key_index.bin: invalid magic header".to_string());
    }
    let count = u32::from_le_bytes(idx_bytes[4..8].try_into().unwrap()) as usize;
    let mut stubs = HashMap::with_capacity(count);
    let mut pos = 8usize;
    for _ in 0..count {
        if pos + 4 > idx_bytes.len() {
            return Err("corrupt key_index.bin: truncated key_len".to_string());
        }
        let klen = u32::from_le_bytes(idx_bytes[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + klen + 1 + 8 + 4 + 8 > idx_bytes.len() {
            return Err("corrupt key_index.bin: truncated entry".to_string());
        }
        let user_key = idx_bytes[pos..pos + klen].to_vec();
        pos += klen;
        let value_type = idx_bytes[pos];
        pos += 1;
        let block_offset = u64::from_le_bytes(idx_bytes[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let block_len = u32::from_le_bytes(idx_bytes[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let ttl_ms = i64::from_le_bytes(idx_bytes[pos..pos + 8].try_into().unwrap());
        pos += 8;
        stubs.insert(
            user_key,
            ColdStub {
                value_type,
                block_offset,
                block_len,
                ttl_ms,
            },
        );
    }

    Ok((manifest, stubs))
}

/// Reads and decompresses a single 64 KiB compressed block via byte-range seek without
/// decompressing the rest of `data_blocks.bin`.
fn read_data_block_range(
    data_blocks_path: &Path,
    block_offset: u64,
    block_len: u32,
) -> Result<Vec<(Vec<u8>, i64, Vec<u8>)>, String> {
    let mut file = File::open(data_blocks_path)
        .map_err(|e| format!("failed to open {:?}: {}", data_blocks_path, e))?;
    file.seek(SeekFrom::Start(block_offset))
        .map_err(|e| format!("seek to offset {} failed: {}", block_offset, e))?;
    let mut compressed = vec![0u8; block_len as usize];
    file.read_exact(&mut compressed)
        .map_err(|e| format!("read_exact {} bytes failed: {}", block_len, e))?;

    let mut decoder = GzDecoder::new(&compressed[..]);
    let mut raw = Vec::with_capacity(DATA_BLOCK_TARGET_BYTES);
    decoder
        .read_to_end(&mut raw)
        .map_err(|e| format!("gzip decompress block failed: {}", e))?;

    if raw.len() < 4 {
        return Err("corrupt data block: missing record_count".to_string());
    }
    let rec_count = u32::from_le_bytes(raw[0..4].try_into().unwrap()) as usize;
    let mut out = Vec::with_capacity(rec_count);
    let mut pos = 4usize;
    for _ in 0..rec_count {
        if pos + 4 > raw.len() {
            return Err("corrupt data block: truncated key_len".to_string());
        }
        let klen = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + klen + 8 + 4 > raw.len() {
            return Err("corrupt data block: truncated record header".to_string());
        }
        let user_key = raw[pos..pos + klen].to_vec();
        pos += klen;
        let expire_at_ms = i64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let dlen = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + dlen > raw.len() {
            return Err("corrupt data block: truncated dump_bytes".to_string());
        }
        let dump_bytes = raw[pos..pos + dlen].to_vec();
        pos += dlen;
        out.push((user_key, expire_at_ms, dump_bytes));
    }
    Ok(out)
}

// ============================================================================
// Phase 2: Scale-to-Zero Freeze, Single-Flight Wakeup & Lazy Hydration Engine
// ============================================================================

async fn scan_all_tenant_keys_async(
    base_port: u16,
    tenant_id: u32,
) -> Result<Vec<Vec<u8>>, String> {
    let glob_pat = encode_tenant_glob_pattern(tenant_id, b"*");
    let mut cursor = b"0".to_vec();
    let mut seen: HashSet<Vec<u8>> = HashSet::new();

    loop {
        let mut wire = Vec::with_capacity(128);
        let cmd = vec![
            b"SCAN".to_vec(),
            cursor,
            b"MATCH".to_vec(),
            glob_pat.clone(),
            b"COUNT".to_vec(),
            b"1000".to_vec(),
        ];
        encode_resp_array(&cmd, &mut wire);
        let mut replies = exec_loopback_pipeline_async(base_port, wire, 1).await?;
        let (reply, _) = replies
            .pop()
            .ok_or_else(|| "missing SCAN reply".to_string())?;
        let RespVal::Array(mut pair) = reply else {
            return Err(format!("unexpected SCAN reply: {:?}", reply));
        };
        if pair.len() != 2 {
            return Err("malformed SCAN reply pair".to_string());
        }
        let keys_val = pair.pop().unwrap();
        let next_cursor_val = pair.pop().unwrap();
        let next_cursor = match next_cursor_val {
            RespVal::Bulk(b) => b,
            RespVal::Simple(s) => s.into_bytes(),
            _ => return Err("malformed SCAN cursor".to_string()),
        };
        if let RespVal::Array(items) = keys_val {
            for item in items {
                if let RespVal::Bulk(raw) = item
                    && let Some(ukey) = decode_tenant_key(tenant_id, &raw)
                {
                    seen.insert(ukey.to_vec());
                }
            }
        }
        if next_cursor == b"0" {
            break;
        }
        cursor = next_cursor;
    }

    Ok(seen.into_iter().collect())
}

async fn freeze_tenant_async(
    base_port: u16,
    tenant: &Arc<TenantEntry>,
    custom_dir: Option<&Path>,
) -> Result<Value, String> {
    // 0. Reject freeze if this node has already been fenced by a newer epoch.
    check_fencing_lease(tenant)?;

    // 1. Drain any pending Phase B cold stubs before freezing so consecutive freeze/wake cycles lose 0 keys.
    if tenant.hydrating_remaining() > 0 {
        hydrate_all_remaining_blocks(base_port, tenant).await?;
    }

    // 2. Validate Active state & transition Active -> Draining.
    let (slug, configured_dir) = {
        let mut cfg = tenant.config.write();
        if cfg.state != TenantState::Active {
            return Err(format!(
                "cannot freeze tenant '{}' in state {}",
                cfg.slug,
                cfg.state.as_str()
            ));
        }
        cfg.state = TenantState::Draining;
        (cfg.slug.clone(), cfg.snapshot_dir.clone())
    };

    let freeze_res: Result<(SnapshotManifest, PathBuf, Vec<Vec<u8>>), String> = async {
        // 2b. Flush any pending WAL records before taking the snapshot.
        let base_override = custom_dir.or(configured_dir.as_deref());
        if tenant.wal_pending_len() > 0 && base_override.is_some() {
            flush_wal_segment(base_port, tenant, base_override)?;
        }

        // 3. Discover all tenant keys in Rudis RAM via loopback SCAN.
        let user_keys = scan_all_tenant_keys_async(base_port, tenant.id).await?;
        let now_ms = unix_now_ms();
        let mut records: Vec<FrozenKeyRecord> = Vec::with_capacity(user_keys.len());

        // 4. Dump values + PTTL + TYPE in pipelined chunks.
        for chunk in user_keys.chunks(FREEZE_CHUNK_SIZE) {
            let mut wire = Vec::with_capacity(chunk.len() * 96);
            for ukey in chunk {
                let raw_key = encode_tenant_key(tenant.id, ukey);
                encode_resp_array(&[b"DUMP".to_vec(), raw_key.clone()], &mut wire);
                encode_resp_array(&[b"PTTL".to_vec(), raw_key.clone()], &mut wire);
                encode_resp_array(&[b"TYPE".to_vec(), raw_key], &mut wire);
            }
            let replies = exec_loopback_pipeline_async(base_port, wire, chunk.len() * 3).await?;
            for (idx, ukey) in chunk.iter().enumerate() {
                let dump_reply = &replies[idx * 3].0;
                let pttl_reply = &replies[idx * 3 + 1].0;
                let type_reply = &replies[idx * 3 + 2].0;

                let RespVal::Bulk(dump_bytes) = dump_reply else {
                    // Key expired or deleted between SCAN and DUMP.
                    continue;
                };
                let expire_at_ms = match pttl_reply {
                    RespVal::Integer(ms) if *ms > 0 => now_ms.saturating_add(*ms as u64) as i64,
                    _ => 0,
                };
                let value_type = match type_reply {
                    RespVal::Simple(s) => value_type_to_u8(s),
                    RespVal::Bulk(b) => value_type_to_u8(&String::from_utf8_lossy(b)),
                    _ => 255,
                };
                records.push(FrozenKeyRecord {
                    user_key: ukey.clone(),
                    value_type,
                    expire_at_ms,
                    dump_bytes: dump_bytes.clone(),
                });
            }
        }

        // 5. Increment fencing epoch & write compact segmented snapshot on disk.
        let new_epoch = tenant.meter.epoch.fetch_add(1, Ordering::AcqRel) + 1;
        let base_override = custom_dir.or(configured_dir.as_deref());
        if let Some(base_dir) = base_override {
            let lease = TenantLease {
                tenant_id: tenant.id,
                slug: slug.clone(),
                epoch: new_epoch,
                owner_port: base_port,
                owner_addr: None,
                updated_at_ms: unix_now_ms(),
            };
            write_lease_cas(base_dir, &lease)?;
        }
        let epoch_dir = resolve_epoch_dir(base_port, tenant.id, new_epoch, base_override);
        let manifest = write_segmented_snapshot(&epoch_dir, tenant.id, &slug, new_epoch, records)?;

        Ok((manifest, epoch_dir, user_keys))
    }
    .await;

    let (manifest, epoch_dir, user_keys) = match freeze_res {
        Ok(v) => v,
        Err(e) => {
            tenant.config.write().state = TenantState::Active;
            return Err(e);
        }
    };

    // 6. Evict 100% of tenant keys from Rudis RAM via pipelined DEL (preserving `storage_bytes` metadata!).
    for chunk in user_keys.chunks(512) {
        let mut del_cmd = Vec::with_capacity(1 + chunk.len());
        del_cmd.push(b"DEL".to_vec());
        for ukey in chunk {
            del_cmd.push(encode_tenant_key(tenant.id, ukey));
        }
        let mut wire = Vec::with_capacity(del_cmd.len() * 32);
        encode_resp_array(&del_cmd, &mut wire);
        let _ = exec_loopback_pipeline_async(base_port, wire, 1).await?;
    }

    // 7. Transition Draining -> Frozen.
    {
        let mut cfg = tenant.config.write();
        cfg.state = TenantState::Frozen;
        cfg.frozen_epoch = manifest.epoch;
        cfg.last_snapshot_dir = Some(epoch_dir.clone());
        if let Some(d) = custom_dir {
            cfg.snapshot_dir = Some(d.to_path_buf());
        }
    }
    *tenant.cold_state.lock() = None;
    tenant.meter.freeze_count.fetch_add(1, Ordering::Relaxed);

    Ok(json!({
        "status": "FROZEN",
        "slug": slug,
        "epoch": manifest.epoch,
        "key_count": manifest.key_count,
        "data_bytes": manifest.data_bytes,
        "compressed_bytes": manifest.compressed_bytes,
        "crc32": manifest.crc32,
        "snapshot_dir": epoch_dir.to_string_lossy(),
    }))
}

fn run_phase_a_wakeup(base_port: u16, tenant: &Arc<TenantEntry>) -> Result<(u64, u64), String> {
    let t0 = Instant::now();
    check_fencing_lease(tenant)?;
    let (frozen_epoch, snapshot_dir, configured_base, slug) = {
        let cfg = tenant.config.read();
        let Some(dir) = cfg.last_snapshot_dir.clone() else {
            return Err(format!(
                "tenant '{}' has no snapshot_dir to wake from",
                cfg.slug
            ));
        };
        (
            cfg.frozen_epoch,
            dir,
            cfg.snapshot_dir.clone(),
            cfg.slug.clone(),
        )
    };

    let (manifest, stubs) = match read_manifest_and_index(&snapshot_dir, tenant.id, frozen_epoch) {
        Ok(res) => res,
        Err(e) => {
            tenant.config.write().state = TenantState::Frozen;
            return Err(e);
        }
    };

    let active_epoch = tenant.meter.epoch.fetch_add(1, Ordering::AcqRel) + 1;
    if let Some(base_dir) = configured_base {
        let lease = TenantLease {
            tenant_id: tenant.id,
            slug,
            epoch: active_epoch,
            owner_port: base_port,
            owner_addr: None,
            updated_at_ms: unix_now_ms(),
        };
        if let Err(e) = write_lease_cas(&base_dir, &lease) {
            tenant.config.write().state = TenantState::Fenced;
            tenant.meter.fenced_rejects.fetch_add(1, Ordering::Relaxed);
            return Err(e);
        }
    }
    if !stubs.is_empty() {
        *tenant.cold_state.lock() = Some(ColdHydrationState {
            epoch: active_epoch,
            data_blocks_path: snapshot_dir.join("data_blocks.bin"),
            stubs,
            dirty_keys: HashSet::new(),
            hydrated_blocks: HashSet::new(),
            in_flight_blocks: HashMap::new(),
        });
    } else {
        *tenant.cold_state.lock() = None;
    }

    tenant.config.write().state = TenantState::Active;
    let wakeup_us = t0.elapsed().as_micros().max(1) as u64;
    tenant.meter.wakeup_count.fetch_add(1, Ordering::Relaxed);
    tenant
        .meter
        .last_wakeup_us
        .store(wakeup_us, Ordering::Relaxed);
    let _ = manifest;
    Ok((wakeup_us, active_epoch))
}

/// Ensures `tenant` is `Active`. If `Frozen` or `Hydrating`, coordinates a **Single-Flight**
/// Phase A wakeup (loading `manifest.json` + `key_index.bin` into `ColdStubMap` in <10ms) and
/// spawns Phase B background async prefetch.
async fn ensure_tenant_awake(base_port: u16, tenant: &Arc<TenantEntry>) -> Result<u64, String> {
    loop {
        let state = tenant.config.read().state;
        if state == TenantState::Active {
            return Ok(0);
        }
        if state == TenantState::Fenced {
            tenant.meter.fenced_rejects.fetch_add(1, Ordering::Relaxed);
            return Err("FENCED_EPOCH tenant ownership moved to newer epoch".to_string());
        }
        if state == TenantState::Draining || state == TenantState::Migrating {
            monoio::time::sleep(Duration::from_millis(2)).await;
            continue;
        }

        let waiter_rx = {
            let mut coord = tenant.wakeup_coord.lock();
            let cur_state = tenant.config.read().state;
            if cur_state == TenantState::Active {
                return Ok(0);
            }
            if cur_state == TenantState::Fenced {
                tenant.meter.fenced_rejects.fetch_add(1, Ordering::Relaxed);
                return Err("FENCED_EPOCH tenant ownership moved to newer epoch".to_string());
            }
            if cur_state == TenantState::Draining || cur_state == TenantState::Migrating {
                drop(coord);
                monoio::time::sleep(Duration::from_millis(2)).await;
                continue;
            }
            if coord.in_flight {
                let (tx, rx) = flume::bounded(1);
                coord.waiters.push(tx);
                Some(rx)
            } else {
                coord.in_flight = true;
                tenant.config.write().state = TenantState::Hydrating;
                None
            }
        };

        if let Some(rx) = waiter_rx {
            match rx.recv_async().await {
                Ok(Ok(())) => return Ok(0),
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err("wakeup coordinator channel closed".to_string()),
            }
        } else {
            let res = run_phase_a_wakeup(base_port, tenant);
            let waiters = {
                let mut coord = tenant.wakeup_coord.lock();
                coord.in_flight = false;
                std::mem::take(&mut coord.waiters)
            };
            let notify = res.as_ref().map(|_| ()).map_err(Clone::clone);
            for tx in waiters {
                let _ = tx.send(notify.clone());
            }
            match res {
                Ok((wakeup_us, active_epoch)) => {
                    if tenant.hydrating_remaining() > 0 {
                        spawn_phase_b_prefetch(base_port, Arc::clone(tenant), active_epoch);
                    }
                    return Ok(wakeup_us);
                }
                Err(e) => return Err(e),
            }
        }
    }
}

/// On-demand or background hydration of a single 64 KiB compressed block from `data_blocks.bin`.
async fn hydrate_block_async(
    base_port: u16,
    tenant: &Arc<TenantEntry>,
    block_offset: u64,
    block_len: u32,
    is_lazy_foreground: bool,
) -> Result<(), String> {
    enum Action {
        Done,
        Wait(flume::Receiver<Result<(), String>>),
        Load(PathBuf, u64),
    }

    let action = {
        let mut guard = tenant.cold_state.lock();
        let Some(st) = guard.as_mut() else {
            return Ok(());
        };
        if st.hydrated_blocks.contains(&block_offset) {
            Action::Done
        } else if let Some(waiters) = st.in_flight_blocks.get_mut(&block_offset) {
            let (tx, rx) = flume::bounded(1);
            waiters.push(tx);
            Action::Wait(rx)
        } else {
            st.in_flight_blocks.insert(block_offset, Vec::new());
            Action::Load(st.data_blocks_path.clone(), st.epoch)
        }
    };

    let (data_blocks_path, expected_epoch) = match action {
        Action::Done => return Ok(()),
        Action::Wait(rx) => {
            return match rx.recv_async().await {
                Ok(r) => r,
                Err(_) => Err("block hydration waiter channel closed".to_string()),
            };
        }
        Action::Load(p, ep) => (p, ep),
    };

    let load_res: Result<(), String> = async {
        let records = read_data_block_range(&data_blocks_path, block_offset, block_len)?;
        if is_lazy_foreground {
            tenant
                .meter
                .lazy_block_reads
                .fetch_add(1, Ordering::Relaxed);
        }

        // Filter out keys overwritten/deleted by foreground writes or already expired.
        let now_ms = unix_now_ms() as i64;
        let to_restore: Vec<(Vec<u8>, u64, Vec<u8>)> = {
            let guard = tenant.cold_state.lock();
            let Some(st) = guard.as_ref() else {
                return Ok(());
            };
            if st.epoch != expected_epoch {
                return Ok(());
            }
            let mut batch = Vec::with_capacity(records.len());
            for (ukey, expire_at_ms, dump_bytes) in records {
                if st.dirty_keys.contains(&ukey) || !st.stubs.contains_key(&ukey) {
                    continue;
                }
                let rem_ttl_ms = if expire_at_ms > 0 {
                    if now_ms >= expire_at_ms {
                        continue; // Expired while frozen
                    }
                    (expire_at_ms - now_ms).max(1) as u64
                } else {
                    0
                };
                batch.push((ukey, rem_ttl_ms, dump_bytes));
            }
            batch
        };

        // Pipeline RESTORE without REPLACE so any concurrent foreground write atomically wins.
        if !to_restore.is_empty() {
            let mut wire = Vec::with_capacity(to_restore.len() * 128);
            for (ukey, rem_ttl_ms, dump_bytes) in &to_restore {
                let raw_key = encode_tenant_key(tenant.id, ukey);
                encode_resp_array(
                    &[
                        b"RESTORE".to_vec(),
                        raw_key,
                        rem_ttl_ms.to_string().into_bytes(),
                        dump_bytes.clone(),
                    ],
                    &mut wire,
                );
            }
            // Ignore per-key BUSYKEY replies (a foreground write won the race).
            let _ = exec_loopback_pipeline_async(base_port, wire, to_restore.len()).await?;
        }
        Ok(())
    }
    .await;

    // Finalize block state & notify all concurrent waiters.
    let waiters = {
        let mut guard = tenant.cold_state.lock();
        if let Some(st) = guard.as_mut() {
            let w = st
                .in_flight_blocks
                .remove(&block_offset)
                .unwrap_or_default();
            if load_res.is_ok() && st.epoch == expected_epoch {
                st.stubs.retain(|_, stub| stub.block_offset != block_offset);
                st.hydrated_blocks.insert(block_offset);
                if st.stubs.is_empty() && st.in_flight_blocks.is_empty() {
                    *guard = None;
                }
            }
            w
        } else {
            Vec::new()
        }
    };
    let notify = load_res.clone();
    for tx in waiters {
        let _ = tx.send(notify.clone());
    }
    load_res
}

async fn hydrate_all_remaining_blocks(
    base_port: u16,
    tenant: &Arc<TenantEntry>,
) -> Result<(), String> {
    loop {
        let blocks: Vec<(u64, u32)> = {
            let guard = tenant.cold_state.lock();
            let Some(st) = guard.as_ref() else {
                return Ok(());
            };
            let mut unique: HashMap<u64, u32> = HashMap::new();
            for stub in st.stubs.values() {
                if !st.hydrated_blocks.contains(&stub.block_offset) {
                    unique.insert(stub.block_offset, stub.block_len);
                }
            }
            unique.into_iter().collect()
        };
        if blocks.is_empty() {
            let mut guard = tenant.cold_state.lock();
            if let Some(st) = guard.as_ref()
                && st.stubs.is_empty()
                && st.in_flight_blocks.is_empty()
            {
                *guard = None;
            }
            return Ok(());
        }
        for (offset, len) in blocks {
            hydrate_block_async(base_port, tenant, offset, len, false).await?;
        }
    }
}

fn spawn_phase_b_prefetch(base_port: u16, tenant: Arc<TenantEntry>, expected_epoch: u64) {
    monoio::spawn(async move {
        // Yield briefly so foreground Phase A requests hit on-demand lazy block reads first.
        monoio::time::sleep(Duration::from_millis(5)).await;
        loop {
            if tenant.meter.epoch.load(Ordering::Acquire) != expected_epoch
                || tenant.config.read().state != TenantState::Active
            {
                break;
            }
            let next_block = {
                let guard = tenant.cold_state.lock();
                match guard.as_ref() {
                    Some(st) if st.epoch == expected_epoch => st
                        .stubs
                        .values()
                        .find(|s| {
                            !st.hydrated_blocks.contains(&s.block_offset)
                                && !st.in_flight_blocks.contains_key(&s.block_offset)
                        })
                        .map(|s| (s.block_offset, s.block_len)),
                    _ => None,
                }
            };
            let Some((offset, len)) = next_block else {
                let done = {
                    let mut guard = tenant.cold_state.lock();
                    match guard.as_mut() {
                        Some(st) if st.epoch == expected_epoch => {
                            if st.stubs.is_empty() && st.in_flight_blocks.is_empty() {
                                *guard = None;
                                true
                            } else {
                                st.in_flight_blocks.is_empty()
                            }
                        }
                        _ => true,
                    }
                };
                if done {
                    break;
                }
                monoio::time::sleep(Duration::from_millis(2)).await;
                continue;
            };
            let _ = hydrate_block_async(base_port, &tenant, offset, len, false).await;
            monoio::time::sleep(Duration::from_millis(2)).await;
        }
    });
}

/// Returns true if a `SET` command is an unconditional full overwrite (no `NX`, `XX`, or `GET`).
fn is_unconditional_set(args: &[Vec<u8>]) -> bool {
    !args.iter().skip(3).any(|a| {
        a.eq_ignore_ascii_case(b"NX")
            || a.eq_ignore_ascii_case(b"XX")
            || a.eq_ignore_ascii_case(b"GET")
    })
}

/// Ensures all cold blocks touched by incoming foreground REST commands are lazily hydrated
/// before loopback execution, and marks unconditional overwrites/deletes as dirty so Phase B
/// background prefetch can never clobber newer foreground data.
async fn prepare_keys_before_exec(
    base_port: u16,
    tenant: &Arc<TenantEntry>,
    cmds: &[(String, Vec<Vec<u8>>)],
) -> Result<(), String> {
    // Fast path for warm tenants (0 overhead).
    if tenant.cold_state.lock().is_none() {
        return Ok(());
    }

    let mut need_full_hydrate = false;
    let mut read_or_rmw_keys: Vec<&[u8]> = Vec::new();
    let mut overwrite_or_del_keys: Vec<&[u8]> = Vec::new();

    for (cmd_upper, args) in cmds {
        match cmd_upper.as_str() {
            "PING" => {}
            "KEYS" | "SCAN" => {
                need_full_hydrate = true;
            }
            "SET" if args.len() >= 3 => {
                if is_unconditional_set(args) {
                    overwrite_or_del_keys.push(&args[1]);
                } else {
                    read_or_rmw_keys.push(&args[1]);
                }
            }
            "MSET" => {
                let mut i = 1;
                while i < args.len() {
                    overwrite_or_del_keys.push(&args[i]);
                    i += 2;
                }
            }
            "DEL" => {
                for k in args.iter().skip(1) {
                    overwrite_or_del_keys.push(k);
                }
            }
            "EXISTS" | "MGET" => {
                for k in args.iter().skip(1) {
                    read_or_rmw_keys.push(k);
                }
            }
            _ => {
                if args.len() >= 2 {
                    read_or_rmw_keys.push(&args[1]);
                }
            }
        }
    }

    if need_full_hydrate {
        hydrate_all_remaining_blocks(base_port, tenant).await?;
        return Ok(());
    }

    // 1. For overwrite/delete keys: if their block is currently mid-flight in Phase B, wait for
    //    that block to finish first so a stale RESTORE can never resurrect a DEL'd key, then mark dirty.
    if !overwrite_or_del_keys.is_empty() {
        loop {
            let wait_rx = {
                let mut guard = tenant.cold_state.lock();
                let Some(st) = guard.as_mut() else {
                    break;
                };
                let mut pending = None;
                for &k in &overwrite_or_del_keys {
                    if let Some(stub) = st.stubs.get(k)
                        && let Some(waiters) = st.in_flight_blocks.get_mut(&stub.block_offset)
                    {
                        let (tx, rx) = flume::bounded(1);
                        waiters.push(tx);
                        pending = Some(rx);
                        break;
                    }
                }
                if pending.is_none() {
                    for &k in &overwrite_or_del_keys {
                        st.stubs.remove(k);
                        st.dirty_keys.insert(k.to_vec());
                    }
                }
                pending
            };
            if let Some(rx) = wait_rx {
                let _ = rx.recv_async().await;
            } else {
                break;
            }
        }
    }

    // 2. For read / read-modify-write keys: collect distinct cold blocks and lazily hydrate ONLY them!
    if !read_or_rmw_keys.is_empty() {
        let blocks: Vec<(u64, u32)> = {
            let guard = tenant.cold_state.lock();
            let Some(st) = guard.as_ref() else {
                return Ok(());
            };
            let mut unique: HashMap<u64, u32> = HashMap::new();
            for &k in &read_or_rmw_keys {
                if let Some(stub) = st.stubs.get(k) {
                    unique.insert(stub.block_offset, stub.block_len);
                }
            }
            unique.into_iter().collect()
        };
        for (offset, len) in blocks {
            hydrate_block_async(base_port, tenant, offset, len, true).await?;
        }
    }

    Ok(())
}

// ============================================================================
// Command Classification & Tenant Key Prefix Rewriting
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommandKind {
    Read,
    Write,
    FreeingWrite,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResponseUnprefix {
    None,
    /// `KEYS`: RESP array of raw tenant-prefixed keys -> strip 6-byte prefix & filter.
    KeysArray,
    /// `SCAN`: RESP array `[cursor, [keys...]]` -> strip 6-byte prefix & filter keys.
    ScanCursorAndKeys,
}

fn classify_rest_command(cmd_upper: &str) -> Option<CommandKind> {
    match cmd_upper {
        "PING" | "GET" | "EXISTS" | "MGET" | "HGET" | "HGETALL" | "HLEN" | "LRANGE" | "LLEN"
        | "LINDEX" | "SMEMBERS" | "SCARD" | "ZRANGE" | "ZCARD" | "TTL" | "PTTL" | "KEYS"
        | "SCAN" => Some(CommandKind::Read),
        "SET" | "INCR" | "DECR" | "INCRBY" | "DECRBY" | "MSET" | "HSET" | "LPUSH" | "RPUSH"
        | "SADD" | "ZADD" | "EXPIRE" | "PEXPIRE" => Some(CommandKind::Write),
        "DEL" | "HDEL" => Some(CommandKind::FreeingWrite),
        _ => None,
    }
}

/// Rewrites command arguments in-place to apply the 6-byte tenant key prefix and
/// returns what response un-prefixing (if any) is required.
fn rewrite_command_for_tenant(
    tenant_id: u32,
    cmd_upper: &str,
    orig_args: &[Vec<u8>],
) -> (Vec<Vec<u8>>, ResponseUnprefix) {
    let mut rewritten = orig_args.to_vec();
    match cmd_upper {
        "PING" => (rewritten, ResponseUnprefix::None),
        // Single key at args[1]
        "GET" | "SET" | "INCR" | "DECR" | "INCRBY" | "DECRBY" | "HSET" | "HGET" | "HGETALL"
        | "HLEN" | "HDEL" | "LPUSH" | "RPUSH" | "LRANGE" | "LLEN" | "LINDEX" | "SADD"
        | "SMEMBERS" | "SCARD" | "ZADD" | "ZRANGE" | "ZCARD" | "TTL" | "PTTL" | "EXPIRE"
        | "PEXPIRE" => {
            if rewritten.len() >= 2 {
                rewritten[1] = encode_tenant_key(tenant_id, &rewritten[1]);
            }
            (rewritten, ResponseUnprefix::None)
        }
        // All arguments after command name are keys
        "DEL" | "EXISTS" | "MGET" => {
            for arg in rewritten.iter_mut().skip(1) {
                *arg = encode_tenant_key(tenant_id, arg);
            }
            (rewritten, ResponseUnprefix::None)
        }
        // Alternating key/value pairs at odd indices 1, 3, 5, ...
        "MSET" => {
            let mut i = 1;
            while i < rewritten.len() {
                rewritten[i] = encode_tenant_key(tenant_id, &rewritten[i]);
                i += 2;
            }
            (rewritten, ResponseUnprefix::None)
        }
        // KEYS <pattern>
        "KEYS" => {
            if rewritten.len() >= 2 {
                rewritten[1] = encode_tenant_glob_pattern(tenant_id, &rewritten[1]);
            } else {
                rewritten.push(encode_tenant_glob_pattern(tenant_id, b"*"));
            }
            (rewritten, ResponseUnprefix::KeysArray)
        }
        // SCAN <cursor> [MATCH <pattern>] [COUNT <n>] [TYPE <t>]
        "SCAN" => {
            let mut found_match = false;
            let mut i = 2;
            while i < rewritten.len() {
                if rewritten[i].eq_ignore_ascii_case(b"MATCH") && i + 1 < rewritten.len() {
                    rewritten[i + 1] = encode_tenant_glob_pattern(tenant_id, &rewritten[i + 1]);
                    found_match = true;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if !found_match {
                if rewritten.len() < 2 {
                    rewritten.push(b"0".to_vec());
                }
                rewritten.push(b"MATCH".to_vec());
                rewritten.push(encode_tenant_glob_pattern(tenant_id, b"*"));
            }
            (rewritten, ResponseUnprefix::ScanCursorAndKeys)
        }
        _ => (rewritten, ResponseUnprefix::None),
    }
}

// ============================================================================
// RESP2 Wire Encoding & Decoding for Loopback Pipeline Execution
// ============================================================================

#[derive(Debug, Clone)]
enum RespVal {
    Simple(String),
    Error(String),
    Integer(i64),
    Null,
    Bulk(Vec<u8>),
    Array(Vec<RespVal>),
}

fn encode_resp_array(args: &[Vec<u8>], out: &mut Vec<u8>) {
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
}

/// Parses one complete RESP2 frame from `buf[pos..]`. Returns `Some((val, next_pos))`
/// when a complete frame is present, or `None` if more bytes are needed.
fn parse_resp2_frame(buf: &[u8], pos: usize) -> Option<(RespVal, usize)> {
    if pos >= buf.len() {
        return None;
    }
    let find_crlf = |start: usize| -> Option<usize> {
        buf[start..]
            .windows(2)
            .position(|w| w == b"\r\n")
            .map(|p| start + p)
    };
    match buf[pos] {
        b'+' => {
            let end = find_crlf(pos + 1)?;
            let s = String::from_utf8_lossy(&buf[pos + 1..end]).into_owned();
            Some((RespVal::Simple(s), end + 2))
        }
        b'-' => {
            let end = find_crlf(pos + 1)?;
            let s = String::from_utf8_lossy(&buf[pos + 1..end]).into_owned();
            Some((RespVal::Error(s), end + 2))
        }
        b':' => {
            let end = find_crlf(pos + 1)?;
            let n = std::str::from_utf8(&buf[pos + 1..end])
                .ok()?
                .parse::<i64>()
                .ok()?;
            Some((RespVal::Integer(n), end + 2))
        }
        b'$' => {
            let end = find_crlf(pos + 1)?;
            let len = std::str::from_utf8(&buf[pos + 1..end])
                .ok()?
                .parse::<isize>()
                .ok()?;
            if len < 0 {
                return Some((RespVal::Null, end + 2));
            }
            let len = len as usize;
            let data_start = end + 2;
            let data_end = data_start + len;
            if buf.len() < data_end + 2 {
                return None;
            }
            Some((
                RespVal::Bulk(buf[data_start..data_end].to_vec()),
                data_end + 2,
            ))
        }
        b'*' => {
            let end = find_crlf(pos + 1)?;
            let count = std::str::from_utf8(&buf[pos + 1..end])
                .ok()?
                .parse::<isize>()
                .ok()?;
            if count < 0 {
                return Some((RespVal::Null, end + 2));
            }
            let mut cursor = end + 2;
            let mut items = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let (v, next) = parse_resp2_frame(buf, cursor)?;
                items.push(v);
                cursor = next;
            }
            Some((RespVal::Array(items), cursor))
        }
        _ => None,
    }
}

fn resp_val_to_json_value(val: RespVal) -> Value {
    match val {
        RespVal::Simple(s) => Value::String(s),
        RespVal::Error(e) => json!({ "error": e }),
        RespVal::Integer(n) => Value::Number(n.into()),
        RespVal::Null => Value::Null,
        RespVal::Bulk(b) => Value::String(String::from_utf8_lossy(&b).into_owned()),
        RespVal::Array(items) => {
            Value::Array(items.into_iter().map(resp_val_to_json_value).collect())
        }
    }
}

/// Converts a RESP2 reply into an Upstash JSON envelope (`{"result":...}` or `{"error":...}`),
/// applying tenant key un-prefixing for `KEYS` / `SCAN`.
fn finalize_resp_for_tenant(
    val: RespVal,
    tenant_id: u32,
    unprefix: ResponseUnprefix,
) -> (Value, bool /* is_error */) {
    if let RespVal::Error(e) = val {
        return (json!({ "error": e }), true);
    }
    let transformed = match (unprefix, val) {
        (ResponseUnprefix::KeysArray, RespVal::Array(items)) => {
            let mut keys = Vec::new();
            for item in items {
                if let RespVal::Bulk(raw) = item
                    && let Some(user_key) = decode_tenant_key(tenant_id, &raw)
                {
                    keys.push(Value::String(
                        String::from_utf8_lossy(user_key).into_owned(),
                    ));
                }
            }
            Value::Array(keys)
        }
        (ResponseUnprefix::ScanCursorAndKeys, RespVal::Array(mut pair)) if pair.len() == 2 => {
            let keys_val = pair.pop().unwrap();
            let cursor_val = pair.pop().unwrap();
            let cursor_json = resp_val_to_json_value(cursor_val);
            let mut stripped_keys = Vec::new();
            if let RespVal::Array(items) = keys_val {
                for item in items {
                    if let RespVal::Bulk(raw) = item
                        && let Some(user_key) = decode_tenant_key(tenant_id, &raw)
                    {
                        stripped_keys.push(Value::String(
                            String::from_utf8_lossy(user_key).into_owned(),
                        ));
                    }
                }
            }
            Value::Array(vec![cursor_json, Value::Array(stripped_keys)])
        }
        (_, other) => resp_val_to_json_value(other),
    };
    (json!({ "result": transformed }), false)
}

/// Persistent async RESP2 TCP connection for pipelined loopback & cross-node streaming.
struct RemoteRespConn {
    stream: monoio::net::TcpStream,
    raw: Vec<u8>,
    cursor: usize,
}

impl RemoteRespConn {
    async fn connect(addr: &str) -> Result<Self, String> {
        let addr_owned = addr.to_string();
        let fut = async move {
            let stream = monoio::net::TcpStream::connect(&addr_owned)
                .await
                .map_err(|e| format!("RESP connect to {} failed: {}", addr_owned, e))?;
            let _ = stream.set_nodelay(true);
            Ok::<_, String>(Self {
                stream,
                raw: Vec::with_capacity(8192),
                cursor: 0,
            })
        };
        match monoio::time::timeout(LOOPBACK_TIMEOUT, fut).await {
            Ok(res) => res,
            Err(_) => Err(format!("RESP connect to {} timed out", addr)),
        }
    }

    async fn pipeline(
        &mut self,
        wire_bytes: Vec<u8>,
        expected_replies: usize,
    ) -> Result<Vec<(RespVal, usize /* wire_len */)>, String> {
        use monoio::io::{AsyncReadRent, AsyncWriteRentExt};

        if expected_replies == 0 {
            return Ok(Vec::new());
        }
        let fut = async {
            let (res, _) = self.stream.write_all(wire_bytes).await;
            res.map_err(|e| format!("RESP pipeline write failed: {}", e))?;

            let mut buf = vec![0u8; 8192];
            let mut results = Vec::with_capacity(expected_replies);

            while results.len() < expected_replies {
                while results.len() < expected_replies {
                    if let Some((val, next)) = parse_resp2_frame(&self.raw, self.cursor) {
                        let frame_len = next - self.cursor;
                        results.push((val, frame_len));
                        self.cursor = next;
                    } else {
                        break;
                    }
                }
                if self.cursor == self.raw.len() {
                    self.raw.clear();
                    self.cursor = 0;
                }
                if results.len() >= expected_replies {
                    break;
                }
                let (res, b) = self.stream.read(buf).await;
                buf = b;
                match res {
                    Ok(0) => {
                        return Err(format!(
                            "RESP peer closed after {}/{} replies",
                            results.len(),
                            expected_replies
                        ));
                    }
                    Ok(n) => {
                        self.raw.extend_from_slice(&buf[..n]);
                        if self.raw.len() - self.cursor > LOOPBACK_MAX_REPLY {
                            return Err("RESP reply exceeded 32 MiB limit".to_string());
                        }
                    }
                    Err(e) => return Err(format!("RESP read failed: {}", e)),
                }
            }
            Ok(results)
        };

        match monoio::time::timeout(LOOPBACK_TIMEOUT, fut).await {
            Ok(res) => res,
            Err(_) => Err("RESP pipeline timed out after 5s".to_string()),
        }
    }
}

async fn exec_loopback_pipeline_async(
    base_port: u16,
    wire_bytes: Vec<u8>,
    expected_replies: usize,
) -> Result<Vec<(RespVal, usize /* wire_len */)>, String> {
    if base_port == 0 {
        return Err("loopback forward unavailable (base_port is 0)".to_string());
    }
    if expected_replies == 0 {
        return Ok(Vec::new());
    }
    let addr = format!("127.0.0.1:{}", base_port);
    let mut conn = RemoteRespConn::connect(&addr).await?;
    conn.pipeline(wire_bytes, expected_replies).await
}

// ============================================================================
// Upstash-Compatible HTTP REST Handler (`POST /` and `POST /pipeline`)
// ============================================================================

fn extract_bearer_token(headers_str: &str) -> Option<&str> {
    headers_str.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        if !k.trim().eq_ignore_ascii_case("authorization") {
            return None;
        }
        let val = v.trim();
        let (scheme, tok) = val.split_once(' ')?;
        if scheme.eq_ignore_ascii_case("bearer") {
            Some(tok.trim())
        } else {
            None
        }
    })
}

fn json_arg_to_bytes(v: &Value) -> Result<Vec<u8>, String> {
    match v {
        Value::String(s) => Ok(s.as_bytes().to_vec()),
        Value::Number(n) => Ok(n.to_string().into_bytes()),
        Value::Bool(b) => Ok(if *b {
            b"true".to_vec()
        } else {
            b"false".to_vec()
        }),
        Value::Null => Ok(Vec::new()),
        _ => Err("command arguments must be JSON strings, numbers, or booleans".to_string()),
    }
}

fn parse_single_command_array(val: &Value) -> Result<Vec<Vec<u8>>, String> {
    let arr = val
        .as_array()
        .ok_or_else(|| "expected JSON array of command arguments".to_string())?;
    if arr.is_empty() {
        return Err("command array cannot be empty".to_string());
    }
    let mut out = Vec::with_capacity(arr.len());
    for elem in arr {
        out.push(json_arg_to_bytes(elem)?);
    }
    Ok(out)
}

fn build_http_json_response(status: u16, extra_header: Option<&str>, body: &str) -> Vec<u8> {
    let status_line = match status {
        200 => "200 OK",
        307 => "307 Temporary Redirect",
        400 => "400 Bad Request",
        401 => "401 Unauthorized",
        403 => "403 Forbidden",
        404 => "404 Not Found",
        409 => "409 Conflict",
        429 => "429 Too Many Requests",
        502 => "502 Bad Gateway",
        503 => "503 Service Unavailable",
        507 => "507 Insufficient Storage",
        _ => "500 Internal Server Error",
    };
    let mut resp = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(h) = extra_header {
        resp.push_str(h);
        resp.push_str("\r\n");
    }
    resp.push_str("Connection: close\r\n\r\n");
    let mut bytes = resp.into_bytes();
    bytes.extend_from_slice(body.as_bytes());
    bytes
}

struct PreparedCmd {
    cmd_upper: String,
    orig_args: Vec<Vec<u8>>,
    is_write: bool,
    in_bytes: u64,
    unprefix: ResponseUnprefix,
    /// Pre-filled error (e.g. OOM in a pipeline) if this command was rejected before execution.
    pre_error: Option<Value>,
}

/// Async Upstash-compatible HTTP REST handler for `POST /` and `POST /pipeline`.
pub async fn handle_http_rest_async(
    base_port: u16,
    path_only: &str,
    headers_str: &str,
    body: &[u8],
) -> Vec<u8> {
    let is_pipeline = match path_only {
        "/" => false,
        "/pipeline" => true,
        _ => {
            return build_http_json_response(404, None, &json!({"error": "Not Found"}).to_string());
        }
    };

    // 1. Authenticate Bearer token
    let Some(token) = extract_bearer_token(headers_str) else {
        return build_http_json_response(
            401,
            None,
            &json!({"error": "Unauthorized: missing Bearer token"}).to_string(),
        );
    };
    let reg = registry_for_port(base_port);
    let Some((tenant, is_readonly)) = reg.authenticate(token) else {
        return build_http_json_response(
            401,
            None,
            &json!({"error": "Unauthorized: invalid token"}).to_string(),
        );
    };

    // 2. Parse JSON request body
    let parsed: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => {
            return build_http_json_response(
                400,
                None,
                &json!({"error": format!("Invalid JSON body: {}", e)}).to_string(),
            );
        }
    };

    let raw_cmds: Vec<Vec<Vec<u8>>> = if is_pipeline {
        let Some(arr) = parsed.as_array() else {
            return build_http_json_response(
                400,
                None,
                &json!({"error": "POST /pipeline expects a JSON array of command arrays"})
                    .to_string(),
            );
        };
        let mut cmds = Vec::with_capacity(arr.len());
        for item in arr {
            match parse_single_command_array(item) {
                Ok(c) => cmds.push(c),
                Err(e) => {
                    return build_http_json_response(400, None, &json!({"error": e}).to_string());
                }
            }
        }
        cmds
    } else {
        match parse_single_command_array(&parsed) {
            Ok(c) => vec![c],
            Err(e) => {
                return build_http_json_response(400, None, &json!({"error": e}).to_string());
            }
        }
    };

    if raw_cmds.is_empty() {
        return build_http_json_response(200, None, "[]");
    }

    // 3. Validate command allowlist & RBAC (readonly token check)
    let mut kinds = Vec::with_capacity(raw_cmds.len());
    let mut names = Vec::with_capacity(raw_cmds.len());
    for args in &raw_cmds {
        let cmd_upper = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
        let Some(kind) = classify_rest_command(&cmd_upper) else {
            return build_http_json_response(
                403,
                None,
                &json!({"error": format!("ERR command '{}' is not permitted in tenant REST API", cmd_upper)}).to_string(),
            );
        };
        if is_readonly && kind != CommandKind::Read {
            return build_http_json_response(
                403,
                None,
                &json!({"error": format!("Forbidden: read-only token cannot execute '{}'", cmd_upper)})
                    .to_string(),
            );
        }
        kinds.push(kind);
        names.push(cmd_upper);
    }

    // 4. Per-Tenant QPS Token Bucket check (lock-free)
    let cmd_count = raw_cmds.len() as u64;
    if !tenant.qps_bucket.try_acquire(cmd_count) {
        tenant
            .meter
            .rate_limited_cmds
            .fetch_add(cmd_count, Ordering::Relaxed);
        return build_http_json_response(
            429,
            Some("Retry-After: 1"),
            &json!({"error": "ERR_RATE_LIMIT tenant qps exceeded"}).to_string(),
        );
    }

    // 4.4. Phase 4: Hold Queue while tenant is in brief Phase 3 atomic cutover (`MIGRATING`).
    if tenant.config.read().state == TenantState::Migrating {
        for _ in 0..200 {
            monoio::time::sleep(Duration::from_millis(1)).await;
            if tenant.config.read().state != TenantState::Migrating {
                break;
            }
        }
    }

    // 4.5. Phase 3 / Phase 4: Fencing Epoch Lease check & Migration Redirect before serving!
    let has_writes = kinds.iter().any(|k| *k != CommandKind::Read);
    if (has_writes || tenant.config.read().state == TenantState::Fenced)
        && let Err(e) = check_fencing_lease(&tenant)
    {
        if let Some(owner) = tenant.config.read().migrated_to.clone() {
            return build_http_json_response(
                307,
                Some(&format!("X-Rudis-Owner: {}", owner)),
                &json!({
                    "error": format!("-MOVED FENCED_EPOCH tenant migrated to {}", owner),
                    "state": "FENCED",
                    "migrated_to": owner,
                })
                .to_string(),
            );
        }
        return build_http_json_response(
            409,
            None,
            &json!({"error": format!("-ERR {}", e)}).to_string(),
        );
    }

    struct InFlightWriteGuard {
        tenant: Arc<TenantEntry>,
        active: bool,
    }
    impl Drop for InFlightWriteGuard {
        fn drop(&mut self) {
            if self.active {
                self.tenant.in_flight_writes.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }
    if has_writes {
        tenant.in_flight_writes.fetch_add(1, Ordering::AcqRel);
    }
    let _write_guard = InFlightWriteGuard {
        tenant: Arc::clone(&tenant),
        active: has_writes,
    };

    // 5. Phase 2: Transparent Automatic Wakeup (Single-Flight) + On-Demand 64 KiB Lazy Hydration
    if tenant.config.read().state != TenantState::Active
        && let Err(e) = ensure_tenant_awake(base_port, &tenant).await
    {
        return build_http_json_response(
            503,
            Some("Retry-After: 1"),
            &json!({"error": format!("Service Unavailable (wakeup failed): {}", e)}).to_string(),
        );
    }

    if tenant.cold_state.lock().is_some() {
        let pairs: Vec<(String, Vec<Vec<u8>>)> = names
            .iter()
            .cloned()
            .zip(raw_cmds.iter().cloned())
            .collect();
        if let Err(e) = prepare_keys_before_exec(base_port, &tenant, &pairs).await {
            return build_http_json_response(
                502,
                None,
                &json!({"error": format!("Bad Gateway (lazy hydration failed): {}", e)})
                    .to_string(),
            );
        }
    }

    // 6. Per-Tenant Memory Quota check & 6-byte binary key prefix rewriting
    let mut prepared = Vec::with_capacity(raw_cmds.len());
    let mut wire = Vec::with_capacity(body.len() + raw_cmds.len() * 24);
    let mut forwarded_count = 0usize;
    let mut pending_mem_delta = 0u64;

    for ((orig_args, cmd_upper), kind) in raw_cmds.into_iter().zip(names).zip(kinds) {
        let in_bytes: u64 = orig_args.iter().map(|a| a.len() as u64).sum();
        let is_write = kind != CommandKind::Read;

        if kind == CommandKind::Write {
            let delta = tenant.estimate_write_delta(&cmd_upper, &orig_args);
            if !tenant.check_memory_quota(pending_mem_delta.saturating_add(delta)) {
                tenant
                    .meter
                    .oom_rejected_cmds
                    .fetch_add(1, Ordering::Relaxed);
                if !is_pipeline {
                    return build_http_json_response(
                        507,
                        None,
                        &json!({"error": "-OOM tenant memory quota exceeded"}).to_string(),
                    );
                }
                prepared.push(PreparedCmd {
                    cmd_upper,
                    orig_args,
                    is_write,
                    in_bytes,
                    unprefix: ResponseUnprefix::None,
                    pre_error: Some(json!({"error": "-OOM tenant memory quota exceeded"})),
                });
                continue;
            }
            pending_mem_delta = pending_mem_delta.saturating_add(delta);
        }

        let (rewritten, unprefix) = rewrite_command_for_tenant(tenant.id, &cmd_upper, &orig_args);
        encode_resp_array(&rewritten, &mut wire);
        forwarded_count += 1;
        prepared.push(PreparedCmd {
            cmd_upper,
            orig_args,
            is_write,
            in_bytes,
            unprefix,
            pre_error: None,
        });
    }

    // 6. Execute all forwarded commands in a single pipelined loopback RESP roundtrip
    let replies = if forwarded_count > 0 {
        match exec_loopback_pipeline_async(base_port, wire, forwarded_count).await {
            Ok(r) => r,
            Err(e) => {
                return build_http_json_response(
                    502,
                    None,
                    &json!({"error": format!("Bad Gateway: {}", e)}).to_string(),
                );
            }
        }
    } else {
        Vec::new()
    };

    // 7. Un-prefix responses, update memory accounting, append WAL & lock-free metering
    let mut reply_iter = replies.into_iter();
    let mut json_results = Vec::with_capacity(prepared.len());
    let mut all_oom = true;
    let mut wrote_any = false;

    for p in prepared {
        if let Some(err_json) = p.pre_error {
            json_results.push(err_json);
            continue;
        }
        all_oom = false;
        let Some((resp_val, out_bytes)) = reply_iter.next() else {
            json_results.push(json!({"error": "missing loopback response"}));
            continue;
        };
        let (envelope, is_err) = finalize_resp_for_tenant(resp_val, tenant.id, p.unprefix);
        if !is_err && p.is_write {
            tenant.apply_memory_accounting(&p.cmd_upper, &p.orig_args);
            tenant.append_wal_record(p.orig_args);
            wrote_any = true;
        }
        tenant
            .meter
            .record_command(p.is_write, p.in_bytes, out_bytes as u64);
        json_results.push(envelope);
    }

    // 8. Phase 3: Group-Commit or Synchronous WAL flush (RPO = 0 when SYNC_WAL yes)
    if wrote_any {
        let (sync_wal, has_snap_dir) = {
            let cfg = tenant.config.read();
            (cfg.sync_wal, cfg.snapshot_dir.is_some())
        };
        if (sync_wal || (has_snap_dir && tenant.wal_pending_len() >= WAL_GROUP_COMMIT_THRESHOLD))
            && let Err(e) = flush_wal_segment(base_port, &tenant, None)
        {
            let status = if e.contains("FENCED_EPOCH") { 409 } else { 500 };
            return build_http_json_response(
                status,
                None,
                &json!({"error": format!("-ERR {}", e)}).to_string(),
            );
        }
    }

    if is_pipeline {
        let status = if all_oom { 507 } else { 200 };
        build_http_json_response(status, None, &Value::Array(json_results).to_string())
    } else {
        let single = json_results
            .into_iter()
            .next()
            .unwrap_or_else(|| json!({"result": null}));
        build_http_json_response(200, None, &single.to_string())
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tenant_key_prefix_encode_decode_and_isolation() {
        let prefix = tenant_key_prefix(42);
        assert_eq!(prefix, [0xFE, 0x00, 0x00, 0x00, 42, 0x00]);

        let enc = encode_tenant_key(42, b"user:1");
        assert_eq!(enc.len(), 6 + 6);
        assert_eq!(decode_tenant_key(42, &enc), Some(&b"user:1"[..]));
        // Different tenant ID must never decode another tenant's key.
        assert_eq!(decode_tenant_key(43, &enc), None);
        // Unprefixed or short keys must return None.
        assert_eq!(decode_tenant_key(42, b"user:1"), None);
        assert_eq!(decode_tenant_key(42, b"short"), None);
    }

    #[test]
    fn test_tenant_glob_pattern_escapes_metacharacters() {
        // tenant_id containing b'*' (0x2A), b'?' (0x3F), b'[' (0x5B), b'\\' (0x5C)
        let tricky_tid = u32::from_be_bytes(*b"*?[\\");
        let pat = encode_tenant_glob_pattern(tricky_tid, b"user:*");
        let matching_key = encode_tenant_key(tricky_tid, b"user:123");
        let other_tid_key = encode_tenant_key(tricky_tid.wrapping_add(1), b"user:123");

        assert!(crate::pubsub::glob_match(&pat, &matching_key));
        assert!(!crate::pubsub::glob_match(&pat, &other_tid_key));
    }

    #[test]
    fn test_registry_create_auth_quota_meter_and_drop() {
        let reg = TenantRegistry::new();
        let t = reg
            .create_tenant(
                "acme".to_string(),
                "rw-secret-token",
                Some("ro-secret-token"),
                1024,
                50,
                0,
                300,
            )
            .expect("create tenant");
        assert_eq!(t.id, 1);

        // Auth RW vs RO vs invalid
        let (entry_rw, ro_rw) = reg.authenticate("rw-secret-token").expect("rw auth");
        assert_eq!(entry_rw.id, 1);
        assert!(!ro_rw);

        let (entry_ro, ro_ro) = reg.authenticate("ro-secret-token").expect("ro auth");
        assert_eq!(entry_ro.id, 1);
        assert!(ro_ro);

        assert!(reg.authenticate("wrong-token").is_none());

        // Quota update
        reg.update_quota("acme", Some(2048), Some(100), None, Some(600))
            .expect("update quota");
        assert_eq!(entry_rw.config.read().max_memory_bytes, 2048);
        assert_eq!(entry_rw.config.read().max_ops_per_sec, 100);
        assert_eq!(entry_rw.config.read().idle_timeout_secs, 600);

        // Metering command units: <=100KB -> 1 CU, 250KB -> 3 CU
        entry_rw.meter.record_command(true, 100, 50);
        entry_rw.meter.record_command(false, 50, 250_000);
        assert_eq!(entry_rw.meter.write_cmds.load(Ordering::Relaxed), 1);
        assert_eq!(entry_rw.meter.read_cmds.load(Ordering::Relaxed), 1);
        assert_eq!(entry_rw.meter.command_units.load(Ordering::Relaxed), 1 + 3);

        // Drop revokes tokens
        assert!(reg.drop_tenant("acme"));
        assert!(!reg.drop_tenant("acme"));
        assert!(reg.authenticate("rw-secret-token").is_none());
        assert!(reg.authenticate("ro-secret-token").is_none());
    }

    #[test]
    fn test_qps_token_bucket_burst_and_rejection() {
        // Rate = 10 ops/sec -> 2x burst = 20 tokens immediately available.
        let bucket = QpsTokenBucket::new(10);
        for _ in 0..20 {
            assert!(bucket.try_acquire(1));
        }
        // 21st within same second must be rejected.
        assert!(!bucket.try_acquire(1));
    }

    #[test]
    fn test_resp_tenant_commands_roundtrip() {
        let port = 59_123;
        let mut out = Vec::new();
        run_for_port(
            port,
            "TENANT.CREATE",
            &[
                Bytes::from_static(b"alpha"),
                Bytes::from_static(b"TOKEN"),
                Bytes::from_static(b"tok_a"),
                Bytes::from_static(b"MAX_MEM"),
                Bytes::from_static(b"4096"),
                Bytes::from_static(b"MAX_QPS"),
                Bytes::from_static(b"25"),
            ],
            &mut out,
        );
        assert_eq!(out, b"+OK\r\n");

        out.clear();
        run_for_port(port, "TENANT.LIST", &[], &mut out);
        assert_eq!(out, b"*1\r\n$5\r\nalpha\r\n");

        out.clear();
        run_for_port(
            port,
            "TENANT.METER",
            &[Bytes::from_static(b"alpha")],
            &mut out,
        );
        let meter_str = String::from_utf8(out.clone()).unwrap();
        assert!(meter_str.contains("\"command_units\":0"));

        out.clear();
        run_for_port(
            port,
            "TENANT.DROP",
            &[Bytes::from_static(b"alpha")],
            &mut out,
        );
        assert_eq!(out, b":1\r\n");
    }

    #[test]
    fn test_segmented_snapshot_roundtrip_range_read_and_fencing_epoch() {
        let dir =
            std::env::temp_dir().join(format!("rudis_serverless_unit_snap_{}", unix_now_ms()));
        let _ = fs::remove_dir_all(&dir);

        // Create 400 records of ~500 bytes each (~200 KB total -> multiple 64 KB compressed blocks)
        let mut records = Vec::with_capacity(400);
        for i in 0..400u32 {
            records.push(FrozenKeyRecord {
                user_key: format!("k:{:04}", i).into_bytes(),
                value_type: if i % 5 == 0 { 1 } else { 0 },
                expire_at_ms: if i % 10 == 0 { 9_999_999_999_000 } else { 0 },
                dump_bytes: format!("payload-{:04}-{}", i, "x".repeat(480)).into_bytes(),
            });
        }

        let manifest = write_segmented_snapshot(&dir, 7, "snap-org", 2, records)
            .expect("write segmented snapshot");
        assert_eq!(manifest.tenant_id, 7);
        assert_eq!(manifest.epoch, 2);
        assert_eq!(manifest.key_count, 400);
        assert!(manifest.data_bytes > DATA_BLOCK_TARGET_BYTES as u64 * 2);
        assert!(manifest.compressed_bytes < manifest.data_bytes);
        assert_ne!(manifest.crc32, 0);

        // Fencing epoch validation: stale epoch 1 or wrong tenant_id must be rejected!
        assert!(read_manifest_and_index(&dir, 7, 1).is_err());
        assert!(read_manifest_and_index(&dir, 8, 2).is_err());

        // Correct tenant_id + epoch loads ColdStubMap cleanly
        let (loaded_manifest, stubs) =
            read_manifest_and_index(&dir, 7, 2).expect("read manifest and index");
        assert_eq!(loaded_manifest.key_count, 400);
        assert_eq!(stubs.len(), 400);

        // Verify multiple distinct 64 KB blocks were produced
        let unique_offsets: HashSet<u64> = stubs.values().map(|s| s.block_offset).collect();
        assert!(
            unique_offsets.len() >= 3,
            "expected >= 3 64KB blocks, got {}",
            unique_offsets.len()
        );

        // Range-read ONLY the single block containing k:0250
        let stub = stubs.get(b"k:0250".as_slice()).expect("k:0250 stub");
        assert_eq!(stub.ttl_ms, 9_999_999_999_000);
        let block_records = read_data_block_range(
            &dir.join("data_blocks.bin"),
            stub.block_offset,
            stub.block_len,
        )
        .expect("range read single block");
        assert!(block_records.len() < 400, "should only decode one block");
        let found = block_records
            .iter()
            .find(|(k, _, _)| k == b"k:0250")
            .expect("k:0250 must be in its indexed block");
        assert_eq!(found.1, 9_999_999_999_000);
        assert!(found.2.starts_with(b"payload-0250-"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_wal_frame_crc32_roundtrip_and_corruption_detection() {
        let records = vec![
            WalRecord {
                seq: 1,
                timestamp_ms: 1_700_000_000_001,
                cmd_args: vec![b"SET".to_vec(), b"user:1".to_vec(), b"alice".to_vec()],
            },
            WalRecord {
                seq: 2,
                timestamp_ms: 1_700_000_000_002,
                cmd_args: vec![
                    b"HSET".to_vec(),
                    b"profile:1".to_vec(),
                    b"plan".to_vec(),
                    b"pro".to_vec(),
                ],
            },
            WalRecord {
                seq: 3,
                timestamp_ms: 1_700_000_000_003,
                cmd_args: vec![b"INCR".to_vec(), b"counter".to_vec()],
            },
        ];

        let encoded = encode_wal_segment(7, &records);
        assert_eq!(&encoded[..4], WAL_MAGIC);

        // Clean decode succeeds and preserves exact epoch + records.
        let (epoch, decoded) = decode_wal_segment(&encoded).expect("valid WAL decode");
        assert_eq!(epoch, 7);
        assert_eq!(decoded, records);

        // Bit-flip in payload must be rejected by CRC32!
        let mut corrupted = encoded.clone();
        let mid = corrupted.len() - 5;
        corrupted[mid] ^= 0xFF;
        let err = decode_wal_segment(&corrupted).expect_err("corrupted WAL must fail CRC32");
        assert!(
            err.contains("CRC32 mismatch"),
            "expected CRC32 mismatch error, got: {}",
            err
        );

        // Bad magic must be rejected!
        let mut bad_magic = encoded.clone();
        bad_magic[0] = b'X';
        assert!(decode_wal_segment(&bad_magic).is_err());

        // Truncated frame must be rejected!
        assert!(decode_wal_segment(&encoded[..12]).is_err());

        // WAL filename parser roundtrip
        assert_eq!(
            parse_wal_filename("epoch_00000007_000000000042.wal"),
            Some((7, 42))
        );
        assert_eq!(parse_wal_filename("not_a_wal.txt"), None);
    }

    #[test]
    fn test_fencing_epoch_lease_cas_and_self_demote() {
        let base_dir =
            std::env::temp_dir().join(format!("rudis_serverless_unit_fencing_{}", unix_now_ms()));
        let _ = fs::remove_dir_all(&base_dir);

        let reg = TenantRegistry::new();
        let tenant = reg
            .create_tenant("ha-org".to_string(), "tok-ha", None, 0, 0, 0, 300)
            .expect("create tenant");
        tenant.config.write().snapshot_dir = Some(base_dir.clone());

        // Node A writes initial lease at epoch 1.
        let lease_1 = TenantLease {
            tenant_id: tenant.id,
            slug: "ha-org".to_string(),
            epoch: 1,
            owner_port: 19901,
            owner_addr: None,
            updated_at_ms: unix_now_ms(),
        };
        write_lease_cas(&base_dir, &lease_1).expect("initial lease write");

        // Re-writing same or lower epoch must fail CAS!
        assert!(write_lease_cas(&base_dir, &lease_1).is_err());

        // Fencing check passes while disk_epoch (1) == local_epoch (1).
        assert!(check_fencing_lease(&tenant).is_ok());
        assert_eq!(tenant.config.read().state, TenantState::Active);

        // Node B takes over and atomically advances lease.json to epoch 2.
        let lease_2 = TenantLease {
            tenant_id: tenant.id,
            slug: "ha-org".to_string(),
            epoch: 2,
            owner_port: 19902,
            owner_addr: None,
            updated_at_ms: unix_now_ms(),
        };
        write_lease_cas(&base_dir, &lease_2).expect("takeover lease write");

        // Node A's next fencing check must detect epoch 2 > 1, self-demote to Fenced, and increment fenced_rejects!
        let err = check_fencing_lease(&tenant).expect_err("stale node must be fenced");
        assert!(err.contains("FENCED_EPOCH"), "unexpected error: {}", err);
        assert_eq!(tenant.config.read().state, TenantState::Fenced);
        assert_eq!(tenant.meter.fenced_rejects.load(Ordering::Relaxed), 1);

        // Subsequent check stays fenced and increments fenced_rejects again.
        assert!(check_fencing_lease(&tenant).is_err());
        assert_eq!(tenant.meter.fenced_rejects.load(Ordering::Relaxed), 2);

        let _ = fs::remove_dir_all(&base_dir);
    }
}
