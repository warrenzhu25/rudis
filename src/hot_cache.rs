//! Per-shard coherent shadow cache for single hot-key read amplification.
//!
//! When a single string key receives heavy remote `GET` traffic across multiple cores,
//! non-owner shards cache its pre-encoded RESP bulk reply in a 64-slot thread-local L1
//! table validated by a per-bucket `AtomicU64` generation counter (zero locks and zero
//! atomic RMWs on the read fast path).
//!
//! Coherence / linearizability:
//! - Every mutation (SET, DEL, EXPIRE, INCR, RENAME, FLUSH, eviction, etc.) on the
//!   key's owner shard bumps the bucket's generation (`Release`) before returning to the
//!   client. Any subsequent `GET` on any core observes the new generation (`Acquire`)
//!   and never serves stale data.
//! - When no hot keys are cached (`HOT_KEY_CACHE_ANY == false`), both lookup and
//!   invalidation compile down to a single relaxed `AtomicBool` load (~0.3 ns).

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bytes::Bytes;
use parking_lot::RwLock;

use crate::mailbox::CachePadded;

const NUM_BUCKETS: usize = 64;
const BUCKET_MASK: usize = NUM_BUCKETS - 1;
/// Max value size eligible for shadow caching (4 KiB).
const MAX_CACHED_VALUE_LEN: usize = 4096;
/// Sample 1 in every 64 remote GETs to detect hot keys with negligible overhead.
const SAMPLE_MASK: u32 = 63;
/// Promote after 16 sampled hits (~1,024 remote GETs on a shard).
const PROMOTE_THRESHOLD: u32 = 16;
/// Automatically demote a cached hot key if it receives this many writes within 1 second.
const WRITE_DEMOTE_THRESHOLD: u32 = 16;
/// Cooldown after write-heavy demotion before the bucket can re-promote (5 seconds).
const WRITE_DEMOTE_COOLDOWN_MS: u64 = 5_000;

static HOT_KEY_CACHE_ENABLED: AtomicBool = AtomicBool::new(true);
/// Set once any database other than 0 is selected or written on any shard.
/// The write path does not know which database it is writing to, so after
/// that an in-place `SET` update could land in the cache entry of the same
/// key name in another database; `SET` then invalidates instead.
static NONZERO_DB_SEEN: AtomicBool = AtomicBool::new(false);
/// First server port that promoted a key, and whether a second port (several
/// servers in one process, as in tests) has promoted one too. Same reason:
/// the write path does not know its port either.
static PROMOTE_PORT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
static MULTI_PORT_SEEN: AtomicBool = AtomicBool::new(false);

/// Called when a shard selects or writes a database other than 0.
#[inline(always)]
pub fn note_nonzero_db(db: usize) {
    if db != 0 && !NONZERO_DB_SEEN.load(Ordering::Relaxed) {
        NONZERO_DB_SEEN.store(true, Ordering::Release);
    }
}

/// Whether a `SET` may rewrite a matching cache entry in place: only when
/// every cached entry is known to be db 0 of the one server port.
#[inline(always)]
fn in_place_set_allowed(entry_db: usize, entry_port: u16) -> bool {
    #[cfg(test)]
    if let Some(forced) = tests::FORCE_IN_PLACE.with(|c| c.get()) {
        return forced && entry_db == 0;
    }
    entry_db == 0
        && !NONZERO_DB_SEEN.load(Ordering::Acquire)
        && !MULTI_PORT_SEEN.load(Ordering::Acquire)
        && PROMOTE_PORT.load(Ordering::Acquire) == u32::from(entry_port)
}
/// Fast global gate: false until at least one hot key is promoted.
static HOT_KEY_CACHE_ANY: AtomicBool = AtomicBool::new(false);

#[inline(always)]
pub fn enabled() -> bool {
    HOT_KEY_CACHE_ENABLED.load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    HOT_KEY_CACHE_ENABLED.store(on, Ordering::Relaxed);
    if !on {
        invalidate_all();
    }
}

#[derive(Clone)]
struct HotEntry {
    port: u16,
    db: usize,
    key_hash: u64,
    key: Bytes,
    /// Pre-encoded RESP bulk string (`$<len>\r\n<val>\r\n`).
    resp: Bytes,
    /// Absolute unix epoch milliseconds when this entry expires (0 = no TTL).
    expire_at_ms: u64,
    /// Start of the current 1-second write-rate window (ms).
    write_window_ms: u64,
    /// Number of mutations observed in the current 1-second window.
    writes_in_window: u32,
}

struct HotBucket {
    epoch: AtomicU64,
    occupied: AtomicBool,
    promoting: AtomicBool,
    /// Unix epoch ms until which promotion is suppressed after write-heavy demotion.
    cooldown_until_ms: AtomicU64,
    entry: RwLock<Option<HotEntry>>,
}

impl HotBucket {
    const fn new() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            occupied: AtomicBool::new(false),
            promoting: AtomicBool::new(false),
            cooldown_until_ms: AtomicU64::new(0),
            entry: RwLock::new(None),
        }
    }
}

static BUCKETS: [CachePadded<HotBucket>; NUM_BUCKETS] =
    [const { CachePadded(HotBucket::new()) }; NUM_BUCKETS];

#[derive(Clone, Default)]
struct TlsSlot {
    port: u16,
    epoch: u64,
    db: usize,
    key_hash: u64,
    /// Thread-private copy of the key (never shares an `Arc` refcount across cores).
    key: Box<[u8]>,
    /// Thread-private `Bytes` copy of the pre-encoded RESP bulk reply.
    /// Because this `Bytes` is allocated exclusively for this shard thread via
    /// `Bytes::copy_from_slice`, cloning it on a hit only touches this core's
    /// private L1 cache line (zero cross-core MESI refcount ping-pong).
    resp: Bytes,
    expire_at_ms: u64,
}

struct SampleSlot {
    key_hash: u64,
    hits: u32,
}

thread_local! {
    static TLS_CACHE: RefCell<Box<[TlsSlot; NUM_BUCKETS]>> =
        RefCell::new(Box::new(std::array::from_fn(|_| TlsSlot::default())));
    static TLS_SAMPLE_CNT: Cell<u32> = const { Cell::new(0) };
    static TLS_SAMPLES: RefCell<[SampleSlot; NUM_BUCKETS]> =
        RefCell::new(std::array::from_fn(|_| SampleSlot { key_hash: 0, hits: 0 }));
}

#[inline(always)]
fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[inline]
fn encode_bulk(val: &[u8]) -> Bytes {
    let mut buf = Vec::with_capacity(val.len() + 16);
    crate::connection::write_resp_bulk(&mut buf, val);
    Bytes::from(buf)
}

/// Fast lock-free lookup of a pre-encoded RESP bulk reply for `key`.
/// Returns `Some(resp)` if `key` is hot-cached and coherent, `None` otherwise.
#[inline(always)]
pub fn lookup_resp(port: u16, db: usize, key: &[u8], key_hash: u64) -> Option<Bytes> {
    if !HOT_KEY_CACHE_ANY.load(Ordering::Relaxed) || !HOT_KEY_CACHE_ENABLED.load(Ordering::Relaxed)
    {
        return None;
    }
    let idx = (key_hash as usize) & BUCKET_MASK;
    let bucket = &BUCKETS[idx];
    if !bucket.occupied.load(Ordering::Acquire) {
        return None;
    }
    let cur_epoch = bucket.epoch.load(Ordering::Acquire);
    // 1. Pure thread-local L1 hit (zero locks, zero atomic RMWs).
    let tls_hit = TLS_CACHE.with(|c| {
        let slot = &c.borrow()[idx];
        if slot.epoch == cur_epoch
            && slot.key_hash == key_hash
            && slot.db == db
            && slot.port == port
            && slot.key.as_ref() == key
            && (slot.expire_at_ms == 0 || now_unix_ms() < slot.expire_at_ms)
        {
            Some(slot.resp.clone())
        } else {
            None
        }
    });
    if tls_hit.is_some() {
        return tls_hit;
    }
    // 2. TLS miss while bucket is occupied: refresh TLS from shared bucket.
    let guard = bucket.entry.read();
    let entry = guard.as_ref()?;
    if entry.key_hash != key_hash
        || entry.db != db
        || entry.port != port
        || entry.key.as_ref() != key
    {
        return None;
    }
    if entry.expire_at_ms != 0 && now_unix_ms() >= entry.expire_at_ms {
        return None;
    }
    let epoch_after = bucket.epoch.load(Ordering::Acquire);
    // Deep-copy into a thread-private `Bytes` and `Box<[u8]>` so subsequent L1 hits
    // never touch the shared `HotEntry`'s `Bytes` atomic refcount across cores.
    let resp = Bytes::copy_from_slice(&entry.resp);
    let key_box: Box<[u8]> = entry.key.as_ref().into();
    let exp = entry.expire_at_ms;
    drop(guard);
    if epoch_after == cur_epoch {
        TLS_CACHE.with(|c| {
            let mut arr = c.borrow_mut();
            arr[idx] = TlsSlot {
                port,
                epoch: cur_epoch,
                db,
                key_hash,
                key: key_box,
                resp: resp.clone(),
                expire_at_ms: exp,
            };
        });
    }
    Some(resp)
}

/// Zero-allocation, zero-atomic-RMW lookup that appends the pre-encoded RESP bulk reply
/// directly into `out`. Used by the non-pipelined `Command::Get` fast path.
#[inline(always)]
pub fn lookup_resp_into(
    port: u16,
    db: usize,
    key: &[u8],
    key_hash: u64,
    out: &mut Vec<u8>,
) -> bool {
    if !HOT_KEY_CACHE_ANY.load(Ordering::Relaxed) || !HOT_KEY_CACHE_ENABLED.load(Ordering::Relaxed)
    {
        return false;
    }
    let idx = (key_hash as usize) & BUCKET_MASK;
    let bucket = &BUCKETS[idx];
    if !bucket.occupied.load(Ordering::Acquire) {
        return false;
    }
    let cur_epoch = bucket.epoch.load(Ordering::Acquire);
    let tls_hit = TLS_CACHE.with(|c| {
        let slot = &c.borrow()[idx];
        if slot.epoch == cur_epoch
            && slot.key_hash == key_hash
            && slot.db == db
            && slot.port == port
            && slot.key.as_ref() == key
            && (slot.expire_at_ms == 0 || now_unix_ms() < slot.expire_at_ms)
        {
            out.extend_from_slice(&slot.resp);
            true
        } else {
            false
        }
    });
    if tls_hit {
        return true;
    }
    if let Some(resp) = lookup_resp(port, db, key, key_hash) {
        out.extend_from_slice(&resp);
        true
    } else {
        false
    }
}

/// Samples a remote `GET` on a non-owner shard. Returns `true` when `key_hash`
/// crosses the hot-key promotion threshold and should be promoted into the cache.
#[inline(always)]
pub fn sample_remote_get(key_hash: u64) -> bool {
    if !HOT_KEY_CACHE_ENABLED.load(Ordering::Relaxed) {
        return false;
    }
    let c = TLS_SAMPLE_CNT.get().wrapping_add(1);
    TLS_SAMPLE_CNT.set(c);
    if (c & SAMPLE_MASK) != 0 {
        return false;
    }
    let idx = (key_hash as usize) & BUCKET_MASK;
    let cooldown = BUCKETS[idx].cooldown_until_ms.load(Ordering::Relaxed);
    if cooldown != 0 && now_unix_ms() < cooldown {
        return false;
    }
    TLS_SAMPLES.with(|s| {
        let mut arr = s.borrow_mut();
        let slot = &mut arr[idx];
        if slot.key_hash == key_hash {
            slot.hits = slot.hits.saturating_add(1);
            if slot.hits >= PROMOTE_THRESHOLD {
                slot.hits = 0;
                return true;
            }
        } else {
            slot.key_hash = key_hash;
            slot.hits = 1;
        }
        false
    })
}

/// Captures a bucket's current generation before dispatching a sampled remote `GET`.
/// Any concurrent mutation bumps `gen`, preventing stale promotion in [`finish_promote`].
#[inline]
pub fn begin_promote(key_hash: u64) -> u64 {
    let idx = (key_hash as usize) & BUCKET_MASK;
    let bucket = &BUCKETS[idx];
    bucket.promoting.store(true, Ordering::Release);
    HOT_KEY_CACHE_ANY.store(true, Ordering::Release);
    bucket.epoch.load(Ordering::Acquire)
}

/// Completes a linearizable promotion if no write invalidated the bucket since [`begin_promote`].
pub fn finish_promote(
    port: u16,
    db: usize,
    key: Bytes,
    key_hash: u64,
    resp: &crate::shard::CompactResp,
    before_epoch: u64,
) {
    let idx = (key_hash as usize) & BUCKET_MASK;
    let bucket = &BUCKETS[idx];
    if !HOT_KEY_CACHE_ENABLED.load(Ordering::Relaxed)
        || bucket.epoch.load(Ordering::Acquire) != before_epoch
    {
        bucket.promoting.store(false, Ordering::Release);
        return;
    }
    let encoded = match resp {
        crate::shard::CompactResp::Bulk(val) => {
            if val.len() > MAX_CACHED_VALUE_LEN {
                bucket.promoting.store(false, Ordering::Release);
                return;
            }
            encode_bulk(val)
        }
        crate::shard::CompactResp::Small { len, data } => {
            let slice = &data[..*len as usize];
            if !slice.starts_with(b"$") || slice.starts_with(b"$-1") {
                bucket.promoting.store(false, Ordering::Release);
                return;
            }
            Bytes::copy_from_slice(slice)
        }
        crate::shard::CompactResp::Big(vec) => {
            if vec.len() > MAX_CACHED_VALUE_LEN + 32
                || !vec.starts_with(b"$")
                || vec.starts_with(b"$-1")
            {
                bucket.promoting.store(false, Ordering::Release);
                return;
            }
            Bytes::copy_from_slice(vec)
        }
        crate::shard::CompactResp::RawBytes(b) => {
            if b.len() > MAX_CACHED_VALUE_LEN + 32 || !b.starts_with(b"$") || b.starts_with(b"$-1")
            {
                bucket.promoting.store(false, Ordering::Release);
                return;
            }
            b.clone()
        }
        crate::shard::CompactResp::Array1Bulk(_) => {
            bucket.promoting.store(false, Ordering::Release);
            return;
        }
    };
    if let Err(prev) =
        PROMOTE_PORT.compare_exchange(0, u32::from(port), Ordering::AcqRel, Ordering::Acquire)
        && prev != u32::from(port)
    {
        MULTI_PORT_SEEN.store(true, Ordering::Release);
    }
    let mut guard = bucket.entry.write();
    if bucket.epoch.load(Ordering::Acquire) != before_epoch {
        bucket.promoting.store(false, Ordering::Release);
        return;
    }
    *guard = Some(HotEntry {
        port,
        db,
        key_hash,
        key: key.clone(),
        resp: encoded.clone(),
        expire_at_ms: 0,
        write_window_ms: now_unix_ms(),
        writes_in_window: 0,
    });
    let new_epoch = bucket.epoch.fetch_add(1, Ordering::AcqRel).wrapping_add(1);
    bucket.occupied.store(true, Ordering::Release);
    bucket.promoting.store(false, Ordering::Release);
    HOT_KEY_CACHE_ANY.store(true, Ordering::Release);
    drop(guard);
    // Keep TLS_CACHE's `Bytes` strictly thread-private (never sharing refcount with HotEntry).
    let tls_resp = Bytes::copy_from_slice(&encoded);
    let tls_key: Box<[u8]> = key.as_ref().into();
    TLS_CACHE.with(|c| {
        c.borrow_mut()[idx] = TlsSlot {
            port,
            epoch: new_epoch,
            db,
            key_hash,
            key: tls_key,
            resp: tls_resp,
            expire_at_ms: 0,
        };
    });
}

/// Updates a cached hot key's value in-place on `SET` (if it is already promoted),
/// or bumps `epoch` if a promotion is in flight. The in-place update is only
/// taken while every cached entry is known to be in db 0 of the single server
/// port (see [`in_place_set_allowed`]); otherwise a matching entry is dropped.
#[inline(always)]
pub fn update_or_invalidate_set(key: &[u8], key_hash: u64, value: &[u8]) {
    if !HOT_KEY_CACHE_ANY.load(Ordering::Relaxed) {
        return;
    }
    let idx = (key_hash as usize) & BUCKET_MASK;
    let bucket = &BUCKETS[idx];
    if !bucket.occupied.load(Ordering::Acquire) && !bucket.promoting.load(Ordering::Acquire) {
        return;
    }
    if value.len() <= MAX_CACHED_VALUE_LEN {
        let mut guard = bucket.entry.write();
        bucket.epoch.fetch_add(1, Ordering::Release);
        let mut demote = false;
        let now = now_unix_ms();
        if let Some(ref mut e) = *guard
            && e.key_hash == key_hash
            && e.key.as_ref() == key
        {
            if now.saturating_sub(e.write_window_ms) >= 1_000 {
                e.write_window_ms = now;
                e.writes_in_window = 1;
            } else {
                e.writes_in_window = e.writes_in_window.saturating_add(1);
            }
            if e.writes_in_window >= WRITE_DEMOTE_THRESHOLD {
                demote = true;
            } else if !in_place_set_allowed(e.db, e.port) {
                // The writer's database may not be the cached entry's: drop
                // the entry rather than give it a value from another db.
                *guard = None;
                bucket.occupied.store(false, Ordering::Release);
                return;
            } else {
                e.resp = encode_bulk(value);
                e.expire_at_ms = 0;
            }
        }
        if demote {
            *guard = None;
            bucket.occupied.store(false, Ordering::Release);
            bucket.cooldown_until_ms.store(
                now.saturating_add(WRITE_DEMOTE_COOLDOWN_MS),
                Ordering::Relaxed,
            );
        }
        return;
    }
    invalidate_hash(key_hash);
}

/// Invalidates any shadow-cached entry matching `key_hash`.
/// Fast path when no hot keys are cached is a single relaxed `AtomicBool` load.
#[inline(always)]
pub fn invalidate_hash(key_hash: u64) {
    if !HOT_KEY_CACHE_ANY.load(Ordering::Relaxed) {
        return;
    }
    let idx = (key_hash as usize) & BUCKET_MASK;
    let bucket = &BUCKETS[idx];
    if !bucket.occupied.load(Ordering::Acquire) && !bucket.promoting.load(Ordering::Acquire) {
        return;
    }
    let mut guard = bucket.entry.write();
    bucket.epoch.fetch_add(1, Ordering::Release);
    if let Some(ref e) = *guard
        && e.key_hash == key_hash
    {
        *guard = None;
        bucket.occupied.store(false, Ordering::Release);
        // Put the bucket on write-heavy cooldown so non-SET mutations
        // (INCR, APPEND, DEL, EXPIRE, etc.) cannot thrash promote -> evict.
        bucket.cooldown_until_ms.store(
            now_unix_ms().saturating_add(WRITE_DEMOTE_COOLDOWN_MS),
            Ordering::Relaxed,
        );
    }
}

/// Invalidates all shadow-cached entries (e.g. on `FLUSHDB`, `FLUSHALL`, `SWAPDB`, RDB load).
pub fn invalidate_all() {
    if !HOT_KEY_CACHE_ANY.swap(false, Ordering::AcqRel) {
        return;
    }
    for bucket in &BUCKETS {
        bucket.cooldown_until_ms.store(0, Ordering::Relaxed);
        if bucket.occupied.swap(false, Ordering::AcqRel)
            || bucket.promoting.swap(false, Ordering::AcqRel)
        {
            let mut guard = bucket.entry.write();
            *guard = None;
            bucket.epoch.fetch_add(1, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::CompactResp;

    thread_local! {
        /// Lets a test pin the in-place SET policy for its own thread, since
        /// the real policy reads process-wide flags other tests may set.
        pub(super) static FORCE_IN_PLACE: Cell<Option<bool>> = const { Cell::new(None) };
    }

    #[test]
    fn hot_cache_promote_update_invalidate_and_stale_guard() {
        FORCE_IN_PLACE.with(|c| c.set(Some(true)));
        let port = 61999;
        let key = Bytes::from_static(b"hot_unit_key_1");
        let h = crate::table::hash_key(&key);
        invalidate_hash(h);
        assert!(lookup_resp(port, 0, &key, h).is_none());

        // 1. Normal promotion and hit
        let ep = begin_promote(h);
        finish_promote(
            port,
            0,
            key.clone(),
            h,
            &CompactResp::Bulk(Bytes::from_static(b"v1")),
            ep,
        );
        assert_eq!(
            lookup_resp(port, 0, &key, h),
            Some(Bytes::from_static(b"$2\r\nv1\r\n"))
        );

        // 2. In-place SET update stays coherent
        update_or_invalidate_set(&key, h, b"v22");
        assert_eq!(
            lookup_resp(port, 0, &key, h),
            Some(Bytes::from_static(b"$3\r\nv22\r\n"))
        );

        // 3. Stale promotion (concurrent write bumped epoch) must NOT overwrite
        let stale_ep = begin_promote(h);
        invalidate_hash(h);
        assert!(lookup_resp(port, 0, &key, h).is_none());
        finish_promote(
            port,
            0,
            key.clone(),
            h,
            &CompactResp::Bulk(Bytes::from_static(b"stale")),
            stale_ep,
        );
        assert!(lookup_resp(port, 0, &key, h).is_none());
    }

    #[test]
    fn test_write_heavy_hot_key_auto_demotes_and_cools_down() {
        FORCE_IN_PLACE.with(|c| c.set(Some(true)));
        let port = 61998;
        let key = Bytes::from_static(b"hot_write_heavy_key");
        let h = crate::table::hash_key(&key);
        let idx = (h as usize) & BUCKET_MASK;
        BUCKETS[idx].cooldown_until_ms.store(0, Ordering::Relaxed);
        invalidate_hash(h);

        let ep = begin_promote(h);
        finish_promote(
            port,
            0,
            key.clone(),
            h,
            &CompactResp::Bulk(Bytes::from_static(b"init")),
            ep,
        );
        assert!(lookup_resp(port, 0, &key, h).is_some());

        // Occasional writes (< WRITE_DEMOTE_THRESHOLD) stay cached and coherent.
        for i in 0..(WRITE_DEMOTE_THRESHOLD - 1) {
            let v = format!("val_{i}");
            update_or_invalidate_set(&key, h, v.as_bytes());
            assert!(
                lookup_resp(port, 0, &key, h).is_some(),
                "expected key to stay cached below write demotion threshold (i={i})"
            );
        }

        // Crossing WRITE_DEMOTE_THRESHOLD within 1s automatically demotes the key
        // out of the shadow cache and sets a 5s cooldown against re-promotion.
        update_or_invalidate_set(&key, h, b"final_write");
        assert!(
            lookup_resp(port, 0, &key, h).is_none(),
            "write-heavy hot key must auto-demote out of shadow cache"
        );
        assert!(
            BUCKETS[idx].cooldown_until_ms.load(Ordering::Relaxed) > now_unix_ms(),
            "expected active cooldown after write-heavy demotion"
        );

        // During cooldown, remote GET sampling must NOT trigger re-promotion.
        for _ in 0..(PROMOTE_THRESHOLD * (SAMPLE_MASK + 1) * 2) {
            assert!(
                !sample_remote_get(h),
                "must not re-promote hot key during write-heavy cooldown"
            );
        }

        // Clean up cooldown so other tests are unaffected.
        BUCKETS[idx].cooldown_until_ms.store(0, Ordering::Relaxed);
    }

    #[test]
    fn test_invalidate_hash_sets_cooldown_for_non_set_writes() {
        let port = 61997;
        let key = Bytes::from_static(b"hot_incr_cooldown_key");
        let h = crate::table::hash_key(&key);
        let idx = (h as usize) & BUCKET_MASK;
        BUCKETS[idx].cooldown_until_ms.store(0, Ordering::Relaxed);
        invalidate_hash(h);

        let ep = begin_promote(h);
        finish_promote(
            port,
            0,
            key.clone(),
            h,
            &CompactResp::Bulk(Bytes::from_static(b"42")),
            ep,
        );
        assert!(lookup_resp(port, 0, &key, h).is_some());

        // Non-SET mutation (e.g. INCR / DEL / APPEND) calls invalidate_hash
        invalidate_hash(h);
        assert!(lookup_resp(port, 0, &key, h).is_none());
        assert!(
            BUCKETS[idx].cooldown_until_ms.load(Ordering::Relaxed) > now_unix_ms(),
            "expected cooldown after invalidate_hash evicts a cached hot key"
        );
        for _ in 0..(PROMOTE_THRESHOLD * (SAMPLE_MASK + 1) * 2) {
            assert!(
                !sample_remote_get(h),
                "must not re-promote immediately after non-SET invalidation"
            );
        }

        // Clean up cooldown
        BUCKETS[idx].cooldown_until_ms.store(0, Ordering::Relaxed);
    }

    #[test]
    fn test_set_in_other_db_never_rewrites_cached_entry() {
        let port = 61996;
        let key = Bytes::from_static(b"hot_cross_db_key");
        let h = crate::table::hash_key(&key);
        let idx = (h as usize) & BUCKET_MASK;
        BUCKETS[idx].cooldown_until_ms.store(0, Ordering::Relaxed);
        invalidate_hash(h);
        BUCKETS[idx].cooldown_until_ms.store(0, Ordering::Relaxed);

        let ep = begin_promote(h);
        finish_promote(
            port,
            0,
            key.clone(),
            h,
            &CompactResp::Bulk(Bytes::from_static(b"db0")),
            ep,
        );
        assert!(lookup_resp(port, 0, &key, h).is_some());

        // Once a non-zero db is in use, a SET of the same key name (which may
        // be in db 1) must drop the db-0 entry, never overwrite it.
        note_nonzero_db(1);
        update_or_invalidate_set(&key, h, b"db1");
        assert!(lookup_resp(port, 0, &key, h).is_none());
        BUCKETS[idx].cooldown_until_ms.store(0, Ordering::Relaxed);
    }
}
