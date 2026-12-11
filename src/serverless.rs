//! Rudis Serverless Mode — Phase 1: Multi-Tenancy, Per-Tenant Quota & Lock-Free
//! Metering, `TENANT.*` Management Commands, and Upstash-Compatible HTTP REST API.
//!
//! Architecture overview (see `docs/serverless-design.md`):
//! - **6-byte binary tenant namespace prefix**:
//!   `[0xFE, tenant_id_be[0..4], 0x00, user_key...]`
//!   Provides zero-collision, zero-parse-overhead key isolation across all data
//!   structures, including glob-safe `KEYS` / `SCAN` scoping and response un-prefixing.
//! - **Per-port `TenantRegistry`**:
//!   Isolated by `base_port` (matching `src/cdc.rs` and `src/lakehouse.rs`), holding
//!   per-tenant `TenantConfig`, lock-free `QpsTokenBucket` (2x burst), per-tenant
//!   memory quota accounting (`storage_bytes`), and lock-free `TenantMeter`.
//! - **Upstash-compatible HTTP REST API** (served on `--metrics-port`):
//!   - `POST /` — single command `["SET", "k", "v", "EX", "60"]` -> `{"result":"OK"}`
//!   - `POST /pipeline` — batched commands `[["INCR","pv"],["GET","pv"]]` -> `[{"result":1},{"result":"1"}]`
//!   - `Authorization: Bearer <token>` with read-write and read-only token separation.

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
}

impl TenantState {
    pub fn as_str(&self) -> &'static str {
        match self {
            TenantState::Active => "ACTIVE",
            TenantState::Draining => "DRAINING",
            TenantState::Frozen => "FROZEN",
            TenantState::Hydrating => "HYDRATING",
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
#[derive(Debug, Default)]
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
        })
    }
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
}

impl TenantEntry {
    fn new(cfg: TenantConfig) -> Self {
        let id = cfg.id;
        let qps = cfg.max_ops_per_sec;
        let meter = TenantMeter::default();
        meter
            .last_active_ms
            .store(cfg.created_at_ms, Ordering::Relaxed);
        Self {
            id,
            config: RwLock::new(cfg),
            qps_bucket: QpsTokenBucket::new(qps),
            meter,
            key_sizes: Mutex::new(HashMap::new()),
        }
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
        json!({
            "id": cfg.id,
            "slug": cfg.slug,
            "state": cfg.state.as_str(),
            "has_readonly_token": cfg.readonly_token_hash.is_some(),
            "max_memory_bytes": cfg.max_memory_bytes,
            "max_ops_per_sec": cfg.max_ops_per_sec,
            "max_egress_bytes_per_sec": cfg.max_egress_bytes_per_sec,
            "idle_timeout_secs": cfg.idle_timeout_secs,
            "created_at_ms": cfg.created_at_ms,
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

/// Executes a `TENANT.*` management command for `port` and writes RESP2 bytes to `out`.
pub fn run_for_port(port: u16, cmd: &str, args: &[Bytes], out: &mut Vec<u8>) {
    let reg = registry_for_port(port);
    match cmd {
        "TENANT.CREATE" => exec_create(&reg, args, out),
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
        other => write_err(out, &format!("unknown TENANT command '{}'", other)),
    }
}

fn exec_create(reg: &TenantRegistry, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(slug) = arg_str(args, 0) else {
        write_err(
            out,
            "usage: TENANT.CREATE <slug> TOKEN <token> [READONLY_TOKEN <rtok>] [MAX_MEM <bytes>] [MAX_QPS <ops>] [MAX_EGRESS <bytes>] [IDLE_SECS <secs>]",
        );
        return;
    };
    let mut token: Option<&str> = None;
    let mut readonly_token: Option<&str> = None;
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
        Ok(_) => write_simple(out, "OK"),
        Err(e) => write_err(out, &e),
    }
}

fn exec_quota(reg: &TenantRegistry, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(slug) = arg_str(args, 0) else {
        write_err(
            out,
            "usage: TENANT.QUOTA <slug> [MAX_MEM <bytes>] [MAX_QPS <ops>] [MAX_EGRESS <bytes>] [IDLE_SECS <secs>]",
        );
        return;
    };
    let mut max_mem: Option<u64> = None;
    let mut max_qps: Option<u64> = None;
    let mut max_egress: Option<u64> = None;
    let mut idle_secs: Option<u64> = None;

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
            _ => {
                write_err(out, &format!("unknown TENANT.QUOTA option '{}'", opt));
                return;
            }
        }
    }

    match reg.update_quota(slug, max_mem, max_qps, max_egress, idle_secs) {
        Ok(()) => write_simple(out, "OK"),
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
        "PING" | "GET" | "EXISTS" | "MGET" | "HGET" | "HGETALL" | "LRANGE" | "SMEMBERS"
        | "ZRANGE" | "TTL" | "PTTL" | "KEYS" | "SCAN" => Some(CommandKind::Read),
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
        | "HDEL" | "LPUSH" | "RPUSH" | "LRANGE" | "SADD" | "SMEMBERS" | "ZADD" | "ZRANGE"
        | "TTL" | "PTTL" | "EXPIRE" | "PEXPIRE" => {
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

async fn exec_loopback_pipeline_async(
    base_port: u16,
    wire_bytes: Vec<u8>,
    expected_replies: usize,
) -> Result<Vec<(RespVal, usize /* wire_len */)>, String> {
    use monoio::io::{AsyncReadRent, AsyncWriteRentExt};

    if base_port == 0 {
        return Err("loopback forward unavailable (base_port is 0)".to_string());
    }
    if expected_replies == 0 {
        return Ok(Vec::new());
    }
    let addr = format!("127.0.0.1:{}", base_port);
    let fut = async move {
        let mut stream = monoio::net::TcpStream::connect(addr)
            .await
            .map_err(|e| format!("loopback connect failed: {}", e))?;
        let _ = stream.set_nodelay(true);
        let (res, _) = stream.write_all(wire_bytes).await;
        res.map_err(|e| format!("loopback write failed: {}", e))?;

        let mut raw = Vec::with_capacity(4096);
        let mut buf = vec![0u8; 8192];
        let mut results = Vec::with_capacity(expected_replies);
        let mut cursor = 0usize;

        while results.len() < expected_replies {
            while results.len() < expected_replies {
                if let Some((val, next)) = parse_resp2_frame(&raw, cursor) {
                    let frame_len = next - cursor;
                    results.push((val, frame_len));
                    cursor = next;
                } else {
                    break;
                }
            }
            if results.len() >= expected_replies {
                break;
            }
            let (res, b) = stream.read(buf).await;
            buf = b;
            match res {
                Ok(0) => {
                    return Err(format!(
                        "loopback closed after {}/{} replies",
                        results.len(),
                        expected_replies
                    ));
                }
                Ok(n) => {
                    raw.extend_from_slice(&buf[..n]);
                    if raw.len() > LOOPBACK_MAX_REPLY {
                        return Err("loopback reply exceeded 32 MiB limit".to_string());
                    }
                }
                Err(e) => return Err(format!("loopback read failed: {}", e)),
            }
        }
        Ok(results)
    };

    match monoio::time::timeout(LOOPBACK_TIMEOUT, fut).await {
        Ok(res) => res,
        Err(_) => Err("loopback pipeline timed out after 5s".to_string()),
    }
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
        400 => "400 Bad Request",
        401 => "401 Unauthorized",
        403 => "403 Forbidden",
        404 => "404 Not Found",
        429 => "429 Too Many Requests",
        502 => "502 Bad Gateway",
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

    // 5. Per-Tenant Memory Quota check & 6-byte binary key prefix rewriting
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

    // 7. Un-prefix responses, update memory accounting & lock-free metering
    let mut reply_iter = replies.into_iter();
    let mut json_results = Vec::with_capacity(prepared.len());
    let mut all_oom = true;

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
        }
        tenant
            .meter
            .record_command(p.is_write, p.in_bytes, out_bytes as u64);
        json_results.push(envelope);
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
}
