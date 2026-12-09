use crate::errors;
use bytes::Bytes;
use smallvec::{SmallVec, smallvec};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic;
use std::time::Duration;

use crate::resp::Command;
use crate::shard::{ShardDb, ShardMessage};

/// Sentinel value in `Router::slot_owners` marking a hot Cluster slot that has
/// been sub-sharded across all local cores via full-key hashing (`target_shard(key, num_shards)`).
pub const SUBSHARDED_SLOT: usize = usize::MAX;

static HOT_SLOT_REBALANCE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[inline]
pub fn hot_slot_rebalance_enabled() -> bool {
    HOT_SLOT_REBALANCE.load(Ordering::Relaxed)
}

pub fn set_hot_slot_rebalance(enabled: bool) {
    HOT_SLOT_REBALANCE.store(enabled, Ordering::Relaxed);
}

thread_local! {
    /// Per-shard zero-contention slot op counter (16,384 slots, flushed every 1s).
    static TLS_SLOT_OPS: RefCell<Box<[u64; NUM_SLOTS]>> = RefCell::new(Box::new([0u64; NUM_SLOTS]));
    static TLS_OWNER_OPS: RefCell<[u64; 64]> = const { RefCell::new([0u64; 64]) };
    static TLS_SLOT_OPS_DIRTY: Cell<bool> = const { Cell::new(false) };
}

#[inline(always)]
fn note_slot_op(slot: u16, owner: usize) {
    if !HOT_SLOT_REBALANCE.load(Ordering::Relaxed) {
        return;
    }
    TLS_SLOT_OPS.with(|c| {
        c.borrow_mut()[slot as usize] += 1;
    });
    if owner < 64 {
        TLS_OWNER_OPS.with(|c| {
            c.borrow_mut()[owner] += 1;
        });
    }
    TLS_SLOT_OPS_DIRTY.set(true);
}

struct HotSlotSnapshot {
    owner_ops: [u64; 64],
    top_slots: Vec<(u16, u64)>,
}

struct HotSlotAggregator {
    per_shard: parking_lot::Mutex<Vec<HotSlotSnapshot>>,
    rebalancing: std::sync::atomic::AtomicBool,
    cooldown: parking_lot::Mutex<hashbrown::HashMap<u16, std::time::Instant>>,
}

fn get_hot_slot_aggregator(base_port: u16, num_shards: usize) -> Arc<HotSlotAggregator> {
    static REG: std::sync::OnceLock<
        parking_lot::Mutex<hashbrown::HashMap<u16, Arc<HotSlotAggregator>>>,
    > = std::sync::OnceLock::new();
    let map = REG.get_or_init(|| parking_lot::Mutex::new(hashbrown::HashMap::new()));
    let mut g = map.lock();
    g.entry(base_port)
        .or_insert_with(|| {
            Arc::new(HotSlotAggregator {
                per_shard: parking_lot::Mutex::new(
                    (0..num_shards.max(1))
                        .map(|_| HotSlotSnapshot {
                            owner_ops: [0u64; 64],
                            top_slots: Vec::new(),
                        })
                        .collect(),
                ),
                rebalancing: std::sync::atomic::AtomicBool::new(false),
                cooldown: parking_lot::Mutex::new(hashbrown::HashMap::new()),
            })
        })
        .clone()
}

/// Flushes this shard's local slot op counters into the node-wide aggregator (called ~1/sec).
pub fn flush_hot_slot_stats(router: &Router) {
    if router.num_shards <= 1 || !TLS_SLOT_OPS_DIRTY.replace(false) {
        return;
    }
    let owner_ops = TLS_OWNER_OPS.with(|c| {
        let mut arr = c.borrow_mut();
        let copy = *arr;
        *arr = [0u64; 64];
        copy
    });
    let mut top_slots: Vec<(u16, u64)> = Vec::with_capacity(8);
    TLS_SLOT_OPS.with(|c| {
        let mut arr = c.borrow_mut();
        for (s, cnt) in arr.iter_mut().enumerate() {
            let v = *cnt;
            if v == 0 {
                continue;
            }
            *cnt = 0;
            if v >= 500 {
                if top_slots.len() < 8 {
                    top_slots.push((s as u16, v));
                } else if let Some((min_idx, &(_, min_v))) =
                    top_slots.iter().enumerate().min_by_key(|&(_, &(_, x))| x)
                    && v > min_v
                {
                    top_slots[min_idx] = (s as u16, v);
                }
            }
        }
    });
    let agg = get_hot_slot_aggregator(router.base_port, router.num_shards);
    let mut ps = agg.per_shard.lock();
    if router.shard_id < ps.len() {
        ps[router.shard_id] = HotSlotSnapshot {
            owner_ops,
            top_slots,
        };
    }
}

/// Runs on Shard 0 once per second when Cluster mode is active.
/// - Tier 1 (Hot-Slot Sub-Sharding): if a single concrete slot exceeds 30,000 ops/sec
///   and >= 50% of its owning shard's load, sub-shards it across all local cores.
/// - Tier 2 (Intra-Node Rebalancer): if `max_shard >= 1.5 * avg` (>= 10,000 ops/sec),
///   moves a hot/neighbor concrete slot from `max_shard` to `min_shard`.
pub fn hot_slot_rebalance_tick(router: &Rc<Router>) {
    if router.shard_id != 0
        || router.num_shards <= 1
        || !hot_slot_rebalance_enabled()
        || !(router.cluster_enabled
            || !router.slot_owners.borrow().is_empty()
            || crate::cluster::has_active_cluster(router.base_port))
        || router.is_saving.load(Ordering::Relaxed)
    {
        return;
    }
    let agg = get_hot_slot_aggregator(router.base_port, router.num_shards);
    if agg
        .rebalancing
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
        .is_err()
    {
        return;
    }
    let n = router.num_shards.min(64);
    let mut total_owner_ops = [0u64; 64];
    let mut slot_totals: hashbrown::HashMap<u16, u64> = hashbrown::HashMap::new();
    {
        let mut ps = agg.per_shard.lock();
        for snap in ps.iter_mut() {
            for (i, dst) in total_owner_ops.iter_mut().take(n).enumerate() {
                *dst += snap.owner_ops[i];
                snap.owner_ops[i] = 0;
            }
            for &(s, v) in &snap.top_slots {
                *slot_totals.entry(s).or_insert(0) += v;
            }
            snap.top_slots.clear();
        }
    }
    if slot_totals.is_empty() {
        agg.rebalancing.store(false, Ordering::Release);
        return;
    }
    let now = std::time::Instant::now();
    let cooldown = agg.cooldown.lock();
    let is_cooling = |s: u16| {
        cooldown
            .get(&s)
            .is_some_and(|t| now.duration_since(*t).as_secs() < 5)
    };

    // Tier 1: Hot-Slot Sub-Sharding (single concrete slot saturating a core;
    // cron runs every 100ms, so 5,000 ops/tick == 50,000 ops/sec).
    let mut subshard_candidate: Option<(u16, u64)> = None;
    for (&slot, &ops) in &slot_totals {
        if ops < 5_000 || is_cooling(slot) {
            continue;
        }
        let owner = router.target_shard_for_slot(slot);
        if owner == SUBSHARDED_SLOT || owner >= n {
            continue;
        }
        let shard_ops = total_owner_ops[owner].max(ops);
        if ops * 2 >= shard_ops && subshard_candidate.is_none_or(|(_, best)| ops > best) {
            subshard_candidate = Some((slot, ops));
        }
    }
    if let Some((slot, ops)) = subshard_candidate {
        drop(cooldown);
        agg.cooldown.lock().insert(slot, now);
        let r = router.clone();
        let agg_c = agg.clone();
        monoio::spawn(async move {
            match r.rebalance_slot_intra_node(slot, SUBSHARDED_SLOT).await {
                Ok(moved) => {
                    crate::log_notice!(
                        "[HotSlot] Auto-subsharded hot slot {} (~{} ops/s, {} keys) across {} cores",
                        slot,
                        ops * 10,
                        moved,
                        r.num_shards
                    );
                }
                Err(e) => {
                    crate::log_warning!("[HotSlot] Auto-subshard slot {} failed: {}", slot, e);
                }
            }
            agg_c.rebalancing.store(false, Ordering::Release);
        });
        return;
    }

    // Tier 2: Intra-Node Noisy-Neighbor Rebalancer (move slot from busiest to least-loaded core)
    let sum_ops: u64 = total_owner_ops[..n].iter().sum();
    let avg_ops = sum_ops / (n as u64);
    let (max_shard, max_ops) = total_owner_ops[..n]
        .iter()
        .enumerate()
        .max_by_key(|&(_, &v)| v)
        .map(|(i, &v)| (i, v))
        .unwrap_or((0, 0));
    let (min_shard, _min_ops) = total_owner_ops[..n]
        .iter()
        .enumerate()
        .min_by_key(|&(_, &v)| v)
        .map(|(i, &v)| (i, v))
        .unwrap_or((0, 0));

    if max_shard != min_shard && max_ops >= 1_000 && max_ops * 2 >= avg_ops.saturating_mul(3) {
        let mut on_max: Vec<(u16, u64)> = slot_totals
            .iter()
            .filter_map(|(&s, &v)| {
                if !is_cooling(s) && router.target_shard_for_slot(s) == max_shard {
                    Some((s, v))
                } else {
                    None
                }
            })
            .collect();
        on_max.sort_unstable_by_key(|a| std::cmp::Reverse(a.1));
        if let Some(&(victim_slot, v_ops)) = on_max.first() {
            drop(cooldown);
            agg.cooldown.lock().insert(victim_slot, now);
            let r = router.clone();
            let agg_c = agg.clone();
            monoio::spawn(async move {
                match r.rebalance_slot_intra_node(victim_slot, min_shard).await {
                    Ok(moved) => {
                        crate::log_notice!(
                            "[HotSlot] Rebalanced slot {} ({} ops/s, {} keys) shard {} -> {}",
                            victim_slot,
                            v_ops,
                            moved,
                            max_shard,
                            min_shard
                        );
                    }
                    Err(e) => {
                        crate::log_warning!(
                            "[HotSlot] Rebalance slot {} failed: {}",
                            victim_slot,
                            e
                        );
                    }
                }
                agg_c.rebalancing.store(false, Ordering::Release);
            });
            return;
        }
    }

    drop(cooldown);
    agg.rebalancing.store(false, Ordering::Release);
}

/// Non-blocking per-shard VLL transaction lock for atomic cross-shard Lua scripts,
/// `MULTI/EXEC` transactions, and intra-node slot rebalancing.
///
/// Uncontended acquire/release are single atomic ops (~5 ns, zero mailbox wakeups,
/// zero heap allocation). Contended acquires queue FIFO in `waiters` and yield to
/// Monoio's event loop, with cancel-safe direct ownership handoff on release.
pub struct ShardTxLock {
    /// `0` = free, non-zero = held by `owner_id` (`u64::MAX` for unnamed script/rebalance locks).
    owner: std::sync::atomic::AtomicU64,
    has_waiters: std::sync::atomic::AtomicBool,
    waiters: parking_lot::Mutex<std::collections::VecDeque<(u64, flume::Sender<()>)>>,
}

impl Default for ShardTxLock {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardTxLock {
    pub fn new() -> Self {
        Self {
            owner: std::sync::atomic::AtomicU64::new(0),
            has_waiters: std::sync::atomic::AtomicBool::new(false),
            waiters: parking_lot::Mutex::new(std::collections::VecDeque::new()),
        }
    }

    #[inline]
    pub fn try_acquire(&self) -> bool {
        self.try_acquire_with_id(u64::MAX)
    }

    #[inline]
    pub fn try_acquire_with_id(&self, owner_id: u64) -> bool {
        let id = if owner_id == 0 { u64::MAX } else { owner_id };
        self.owner
            .compare_exchange(0, id, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub async fn acquire(&self) {
        self.acquire_with_id(u64::MAX).await;
    }

    pub async fn acquire_with_id(&self, owner_id: u64) {
        let id = if owner_id == 0 { u64::MAX } else { owner_id };
        if self.try_acquire_with_id(id) {
            return;
        }
        // Dekker handoff: set `has_waiters = true` (SeqCst) before re-checking `owner`
        // under the waiter mutex so `release()` can never miss us.
        let rx = {
            let mut q = self.waiters.lock();
            self.has_waiters.store(true, Ordering::SeqCst);
            if self.try_acquire_with_id(id) {
                self.has_waiters.store(!q.is_empty(), Ordering::Release);
                return;
            }
            let (tx, rx) = flume::bounded(1);
            q.push_back((id, tx));
            rx
        };
        struct CancelGuard<'a> {
            lock: &'a ShardTxLock,
            rx: Option<flume::Receiver<()>>,
            id: u64,
            acquired: bool,
        }
        impl Drop for CancelGuard<'_> {
            fn drop(&mut self) {
                if self.acquired {
                    return;
                }
                // Drop `rx` while holding `waiters.lock()` so `release_with_id`
                // can never race between `try_recv()` and `rx` disconnecting.
                let got_ownership = {
                    let _q = self.lock.waiters.lock();
                    let rx = self.rx.take();
                    let got = rx.as_ref().is_some_and(|r| r.try_recv().is_ok());
                    drop(rx);
                    got
                };
                if got_ownership {
                    self.lock.release_with_id(self.id);
                }
            }
        }
        let mut guard = CancelGuard {
            lock: self,
            rx: Some(rx),
            id,
            acquired: false,
        };
        let _ = guard.rx.as_ref().unwrap().recv_async().await;
        guard.acquired = true;
    }

    #[inline]
    pub fn release(&self) {
        self.release_with_id(u64::MAX);
    }

    #[inline]
    pub fn release_with_id(&self, owner_id: u64) {
        let id = if owner_id == 0 { u64::MAX } else { owner_id };
        if self.owner.load(Ordering::Acquire) != id {
            return;
        }
        if !self.has_waiters.load(Ordering::Acquire) {
            if self
                .owner
                .compare_exchange(id, 0, Ordering::SeqCst, Ordering::Acquire)
                .is_err()
            {
                return;
            }
            if !self.has_waiters.load(Ordering::SeqCst) {
                return;
            }
            // A waiter raced with our fast-path release; re-acquire if still free
            // so we can hand off cleanly (if someone else already took it, they will).
            if !self.try_acquire_with_id(id) {
                return;
            }
        }
        let mut q = self.waiters.lock();
        if self.owner.load(Ordering::Acquire) != id {
            return;
        }
        while let Some((next_id, tx)) = q.pop_front() {
            self.owner.store(next_id, Ordering::Release);
            if tx.send(()).is_ok() {
                // Direct ownership handoff: `owner` now holds `next_id`.
                self.has_waiters.store(!q.is_empty(), Ordering::Release);
                return;
            }
        }
        self.has_waiters.store(false, Ordering::Release);
        self.owner.store(0, Ordering::Release);
    }
}

pub type ShardTxLocks = Arc<Vec<crate::mailbox::CachePadded<ShardTxLock>>>;

fn get_shard_tx_locks(base_port: u16, num_shards: usize) -> ShardTxLocks {
    static REGISTRY: std::sync::OnceLock<
        parking_lot::Mutex<hashbrown::HashMap<u16, ShardTxLocks>>,
    > = std::sync::OnceLock::new();
    let map = REGISTRY.get_or_init(|| parking_lot::Mutex::new(hashbrown::HashMap::new()));
    let mut guard = map.lock();
    let needed = num_shards.max(1);
    let entry = guard.entry(base_port).or_insert_with(|| {
        Arc::new(
            (0..needed)
                .map(|_| crate::mailbox::CachePadded(ShardTxLock::new()))
                .collect(),
        )
    });
    if entry.len() < needed {
        *entry = Arc::new(
            (0..needed)
                .map(|_| crate::mailbox::CachePadded(ShardTxLock::new()))
                .collect(),
        );
    }
    entry.clone()
}

/// 1,024-stripe key-level non-blocking VLL lock table for high-concurrency cross-shard
/// `MULTI/EXEC` transactions. Disjoint transactions (even on the same shards) acquire
/// different stripes in ~5 ns and execute in parallel across all cores, while overlapping
/// keys serialize strictly in ascending stripe order.
///
/// Coordinates with shard-level locks (cross-shard Lua / slot rebalance) via Dekker
/// counters `KEY_TX_ACTIVE` / `SHARD_TX_ACTIVE` so they never interleave unsafely.
static KEY_TX_ACTIVE: [crate::mailbox::CachePadded<std::sync::atomic::AtomicUsize>; 64] =
    [const { crate::mailbox::CachePadded(std::sync::atomic::AtomicUsize::new(0)) }; 64];
static SHARD_TX_ACTIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[inline]
fn any_key_tx_active() -> bool {
    KEY_TX_ACTIVE.iter().any(|c| c.load(Ordering::SeqCst) > 0)
}

fn key_tx_locks() -> &'static [ShardTxLock] {
    static LOCKS: std::sync::OnceLock<Vec<ShardTxLock>> = std::sync::OnceLock::new();
    LOCKS.get_or_init(|| (0..KEY_STRIPE_COUNT).map(|_| ShardTxLock::new()).collect())
}

/// RAII guard holding ascending key-stripe VLL locks for a cross-shard `MULTI/EXEC`.
pub struct KeyTxLocksGuard {
    shard_slot: usize,
    stripes: SmallVec<[u16; 8]>,
    tx_id: u64,
}

impl KeyTxLocksGuard {
    /// Tries to acquire key-stripe VLL locks for `keys` (strictly ascending stripe order).
    /// Returns `None` if a shard-level lock (cross-shard Lua or slot rebalance) is active,
    /// in which case the caller falls back to shard-level `acquire_tx_locks`.
    pub async fn acquire<'a>(
        shard_id: usize,
        keys: impl IntoIterator<Item = &'a [u8]>,
        tx_id: u64,
    ) -> Option<Self> {
        let shard_slot = shard_id & 63;
        KEY_TX_ACTIVE[shard_slot].fetch_add(1, Ordering::SeqCst);
        if SHARD_TX_ACTIVE.load(Ordering::SeqCst) > 0 {
            KEY_TX_ACTIVE[shard_slot].fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        let mut stripes: SmallVec<[u16; 8]> = SmallVec::new();
        for k in keys {
            stripes.push(key_stripe_idx(k) as u16);
        }
        stripes.sort_unstable();
        stripes.dedup();
        let locks = key_tx_locks();
        let mut guard = Self {
            shard_slot,
            stripes: SmallVec::with_capacity(stripes.len()),
            tx_id,
        };
        for s in stripes {
            locks[s as usize].acquire_with_id(tx_id).await;
            guard.stripes.push(s);
        }
        Some(guard)
    }
}

impl Drop for KeyTxLocksGuard {
    fn drop(&mut self) {
        let locks = key_tx_locks();
        for &s in self.stripes.iter().rev() {
            locks[s as usize].release_with_id(self.tx_id);
        }
        KEY_TX_ACTIVE[self.shard_slot].fetch_sub(1, Ordering::SeqCst);
    }
}

/// RAII guard holding non-blocking VLL locks on `s_0..s_m` (acquired strictly in
/// ascending order) for an atomic cross-shard Lua execution in standalone mode.
pub struct CrossShardScriptGuard {
    locked_shards: SmallVec<[usize; 4]>,
    remote_shards: SmallVec<[usize; 4]>,
    tx_locks: ShardTxLocks,
}

impl CrossShardScriptGuard {
    #[inline]
    pub fn remote_shards(&self) -> &[usize] {
        &self.remote_shards
    }
}

impl Drop for CrossShardScriptGuard {
    fn drop(&mut self) {
        crate::scripting::clear_cross_shard_remotes();
        for &s in self.locked_shards.iter().rev() {
            if let Some(lock) = self.tx_locks.get(s) {
                lock.release();
            }
        }
        self.locked_shards.clear();
        self.remote_shards.clear();
        SHARD_TX_ACTIVE.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Extracts the hash tag from a key if present (e.g. "{user:1}:profile" -> "user:1").
#[inline]
pub fn extract_hash_tag(key: &[u8]) -> &[u8] {
    if let Some(open) = key.iter().position(|&b| b == b'{')
        && let Some(close) = key[open + 1..].iter().position(|&b| b == b'}')
        && close > 0
    {
        return &key[open + 1..open + 1 + close];
    }
    key
}

/// Calculates the Redis Cluster 16384 slot for a given key.
/// Hash slots in a Redis cluster: every key maps to one of them.
pub const NUM_SLOTS: usize = 16384;

#[inline]
pub fn key_slot(key: &[u8]) -> u16 {
    let tag = extract_hash_tag(key);
    crc16::State::<crc16::XMODEM>::calculate(tag) % NUM_SLOTS as u16
}

pub fn pattern_hash_slot(pattern: &[u8]) -> Option<u16> {
    let mut s = None;
    for (i, &b) in pattern.iter().enumerate() {
        if b == b'*' || b == b'?' || b == b'[' || b == b'\\' {
            return None;
        } else if s.is_none() && b == b'{' {
            s = Some(i);
        } else if let Some(start) = s
            && b == b'}'
        {
            if i == start + 1 {
                s = None;
            } else {
                let tag = &pattern[start + 1..i];
                return Some(crc16::State::<crc16::XMODEM>::calculate(tag) % NUM_SLOTS as u16);
            }
        }
    }
    None
}

fn parse_resp_array_to_bytes(resp: &[u8]) -> Vec<Bytes> {
    if !resp.starts_with(b"*") {
        return Vec::new();
    }
    let mut items = Vec::new();
    let mut i = match resp.windows(2).position(|w| w == b"\r\n") {
        Some(pos) => pos + 2,
        None => return items,
    };
    while i < resp.len() {
        if resp[i] == b'$'
            && let Some(nl) = resp[i..].windows(2).position(|w| w == b"\r\n")
        {
            let len_str = &resp[i + 1..i + nl];
            if let Ok(len) = std::str::from_utf8(len_str).unwrap_or("").parse::<isize>() {
                let data_start = i + nl + 2;
                if len < 0 {
                    i = data_start;
                } else {
                    let data_end = data_start + len as usize;
                    if data_end <= resp.len() {
                        items.push(Bytes::copy_from_slice(&resp[data_start..data_end]));
                    }
                    i = data_end + 2;
                }
                continue;
            }
        }
        break;
    }
    items
}

/// Maps a slot (0..16383) to an owning shard (0..num_shards-1).
#[inline]
pub fn slot_to_shard(slot: u16, num_shards: usize) -> usize {
    if num_shards <= 1 {
        0
    } else {
        ((slot as usize) * num_shards) / NUM_SLOTS
    }
}

/// Picks the shard for a key hash. FxHash carries entropy only upward (each
/// step multiplies), so its low bits ignore the high bytes of the last
/// chunk, and `hash % n` put keys differing only there on one shard: all of
/// "sk:0".."sk:9", or fixed-width keys like "key:0001".."key:9999". The
/// splitmix64 finalizer folds every bit into the low ones; its constants
/// differ from the table's own `mix_hash`, so shard choice and bucket
/// choice stay independent.
#[inline(always)]
pub fn shard_of_hash(hash: u64, num_shards: usize) -> usize {
    let mut x = hash;
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58476d1ce4e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d049bb133111eb);
    x ^= x >> 31;
    (x % num_shards as u64) as usize
}

/// Calculates the target shard ID for a given key.
/// In Redis Cluster mode, uses CRC16 slot mapping.
/// In standalone mode, uses high-performance 64-bit hashing for optimal key distribution across cores.
#[inline(always)]
pub fn subshard_for_key(key: &[u8], num_shards: usize) -> usize {
    if num_shards <= 1 {
        0
    } else {
        shard_of_hash(crate::table::hash_key(key), num_shards)
    }
}

/// Deterministic round-robin shard placement for Kafka partition stream keys
/// (`__kafka:{topic}:{partition}`). Guarantees that a topic with `P` partitions
/// spreads evenly across all `num_shards` cores (`(hash(topic) + partition) % num_shards`),
/// avoiding birthday-paradox hotspots while keeping different single-partition topics
/// balanced across cores.
#[inline(always)]
fn kafka_partition_shard(key: &[u8], num_shards: usize) -> Option<usize> {
    if !key.starts_with(b"__kafka:") {
        return None;
    }
    let rest = &key[8..];
    let colon = rest.iter().rposition(|&b| b == b':')?;
    let topic = &rest[..colon];
    let part_bytes = &rest[colon + 1..];
    if part_bytes.is_empty() {
        return None;
    }
    let mut part: usize = 0;
    for &b in part_bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        part = part.checked_mul(10)?.checked_add((b - b'0') as usize)?;
    }
    let base = shard_of_hash(crate::table::hash_key(topic), num_shards);
    Some((base + part) % num_shards)
}

pub fn target_shard(key: &[u8], num_shards: usize) -> usize {
    if num_shards <= 1 {
        0
    } else if crate::cluster::HAS_ACTIVE_CLUSTER.load(atomic::Ordering::Relaxed) {
        let slot = key_slot(key);
        slot_to_shard(slot, num_shards)
    } else if let Some(s) = kafka_partition_shard(key, num_shards) {
        s
    } else {
        let tag = extract_hash_tag(key);
        shard_of_hash(crate::table::hash_key(tag), num_shards)
    }
}

#[inline(always)]
pub fn target_shard_and_hash(key: &[u8], num_shards: usize) -> (usize, u64) {
    let key_hash = crate::table::hash_key(key);
    if num_shards <= 1 {
        (0, key_hash)
    } else if crate::cluster::HAS_ACTIVE_CLUSTER.load(atomic::Ordering::Relaxed) {
        let slot = key_slot(key);
        (slot_to_shard(slot, num_shards), key_hash)
    } else if let Some(s) = kafka_partition_shard(key, num_shards) {
        (s, key_hash)
    } else {
        let tag = extract_hash_tag(key);
        let shard_hash = if tag.len() == key.len() {
            key_hash
        } else {
            crate::table::hash_key(tag)
        };
        (shard_of_hash(shard_hash, num_shards), key_hash)
    }
}

use std::sync::atomic::Ordering;

/// Internal `DEBUG` subcommands a connection sends to the other shards
/// (handled by `execute_local_command`, rejected from clients).
/// Replies with this shard's `DEBUG DIGEST` part.
pub const DEBUG_DIGEST_SHARD: &[u8] = b"__shard-digest";
/// Replies with this shard's `INFO keysizes` histograms (see
/// [`crate::shard::ShardDb::keysizes_part`]).
pub const DEBUG_KEYSIZES_SHARD: &[u8] = b"__shard-keysizes";
/// Replies with this shard's `CLUSTER SLOT-STATS` values (see
/// [`crate::shard::ShardDb::slot_stats_part`]).
pub const DEBUG_SLOTSTATS_SHARD: &[u8] = b"__shard-slotstats";
/// Empties this shard and replays its AOF file.
pub const DEBUG_LOADAOF_SHARD: &[u8] = b"__shard-loadaof";
/// `__shard-populate <prefix> <size|""> <n>...`: creates this shard's
/// `DEBUG POPULATE` keys.
pub const DEBUG_POPULATE_SHARD: &[u8] = b"__shard-populate";
/// `DEBUG __shard-flush`: one shard's part of FLUSHDB / FLUSHALL, logged to
/// its AOF but not replicated (the coordinating shard replicates the whole
/// command once).
pub const DEBUG_FLUSH_SHARD: &[u8] = b"__shard-flush";

/// Handle for a cross-shard MGET that has been dispatched but not yet gathered.
///
/// Created by [`Router::begin_mget_resp`] and consumed by [`Router::finish_mget_resp`].
/// Keeping the dispatch and the wait separate lets a pipelined batch start several
/// MGETs before stalling on the first one.
pub struct MgetInFlight {
    descriptor: Arc<crate::mailbox::ScatterMgetDescriptor>,
    notify_tx: flume::Sender<()>,
    notify_rx: flume::Receiver<()>,
    total_keys: usize,
}

/// Handle for a cross-shard MSET that has been dispatched but not yet acknowledged.
///
/// Created by [`Router::begin_mset`] and consumed by [`Router::finish_mset`].
pub struct MsetInFlight {
    descriptor: Arc<crate::mailbox::ScatterMsetDescriptor>,
    notify_tx: flume::Sender<()>,
    notify_rx: flume::Receiver<()>,
}

const WRONGTYPE_ERR: &str = errors::WRONGTYPE;
/// Producer-side error when the RDB writer thread hung up; its own error wins.
/// Removes a SAVE's images from every shard when the save ends early (an
/// image left installed would keep taking pre-images of every write).
struct SaveImagesGuard<'a> {
    router: &'a Router,
    armed: bool,
}

impl Drop for SaveImagesGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        crate::shard::take_image(crate::shard::ImageOwner::Save);
        crate::shard::publish_after_image_change(self.router);
        for (sid, sender) in self.router.senders.iter().enumerate() {
            if sid != self.router.shard_id {
                let _ = sender.send(ShardMessage::DropSaveImage);
            }
        }
    }
}

const WRITER_GONE: &str = "rdb writer gone";

/// Upper bound on keys one `check_auto_tier` call tries to spill; it can run
/// inline on the write path, and the 20 ms cron picks up where it stopped.
const MAX_SPILL_ATTEMPTS_PER_CALL: usize = 1024;

/// The router handles dispatching operations.
/// If the key belongs to the current shard, it directly touches `local_db` without locking.
/// If the key belongs to a peer shard, it routes the message across cores via the mesh.
/// Active handle for an incremental streaming RDB load across all shards.
pub struct StreamRdbSession {
    pub(crate) chunk_txs: Vec<flume::Sender<Vec<u8>>>,
    pub(crate) jobs: Vec<(
        flume::Receiver<Result<u64, String>>,
        flume::Sender<bool>,
        flume::Receiver<Result<(), String>>,
    )>,
}

impl StreamRdbSession {
    /// Sends one shard-owned raw RDB chunk to `shard_id` for immediate parallel
    /// decompression and insertion.
    #[inline]
    pub async fn send_chunk(&self, shard_id: usize, chunk: Vec<u8>) -> Result<(), String> {
        if chunk.is_empty() {
            return Ok(());
        }
        self.chunk_txs[shard_id]
            .send_async(chunk)
            .await
            .map_err(|_| format!("shard {shard_id} stream loader closed"))
    }
}

#[derive(Clone)]
pub struct Router {
    pub shard_id: usize,
    pub num_shards: usize,
    pub port: u16,
    pub base_port: u16,
    pub cluster_enabled: bool,
    pub local_db: Rc<RefCell<ShardDb>>,
    pub senders: Vec<crate::mailbox::ShardSender>,
    pub slot_states: Rc<RefCell<hashbrown::HashMap<u16, crate::shard::SlotState>>>,
    pub slot_owners: Rc<RefCell<Vec<usize>>>,
    /// This shard's AOF writer (see `Router::aof`).
    pub aof_slot: crate::aof::AofSlot,
    pub pubsub: Rc<RefCell<crate::pubsub::PubSubHub>>,
    pub tx_lock: Rc<RefCell<Option<u64>>>,
    pub tx_waiters: Rc<RefCell<std::collections::VecDeque<(u64, flume::Sender<()>)>>>,
    pub tx_locks: ShardTxLocks,
    pub is_saving: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub db_dir: std::path::PathBuf,
    pub is_auto_tiering: Rc<Cell<bool>>,
    /// Set after an auto-tier spill pass frees nothing; spilling is skipped
    /// until then so over-budget writes don't rescan the table each time.
    pub spill_backoff_until: Rc<Cell<Option<std::time::Instant>>>,
    /// Local `used_memory` when the spill backoff was set; growth past it
    /// (new, possibly spillable data) lifts the backoff early.
    pub spill_backoff_used: Rc<Cell<usize>>,
    /// Same as `spill_backoff_until`/`spill_backoff_used`, for asking the
    /// other shards to spill; keyed on the server-wide published total.
    pub remote_spill_backoff: Rc<Cell<Option<(std::time::Instant, usize)>>>,
    /// Same, for asking the other shards to evict.
    pub remote_evict_backoff: Rc<Cell<Option<(std::time::Instant, usize)>>>,
    /// `tiering::maxmemory_epoch()` the back-offs above were computed under;
    /// a config change or flush clears them.
    pub backoff_epoch: Rc<Cell<u64>>,
    /// Last time `refresh_published_usage` re-read the other shards' usage.
    pub last_usage_refresh: Rc<Cell<Option<std::time::Instant>>>,
    pub notify_channel_pool: Rc<RefCell<Vec<(flume::Sender<()>, flume::Receiver<()>)>>>,
    pub remote_responder_pool: Rc<RefCell<Vec<std::sync::Arc<crate::mailbox::BatchResponder>>>>,
    pub mget_batch_pool: Rc<RefCell<Vec<Vec<Vec<(usize, Bytes)>>>>>,
    /// Key lists kept by cross-shard MGETs for a retry (see
    /// [`Router::write_mget_resp`]), reused across calls.
    pub mget_keys_pool: Rc<RefCell<Vec<Vec<Bytes>>>>,
    pub mset_batch_pool: Rc<RefCell<Vec<Vec<Vec<(Bytes, Bytes)>>>>>,
    pub mget_desc_pool: Rc<RefCell<Vec<std::sync::Arc<crate::mailbox::ScatterMgetDescriptor>>>>,
    pub mset_desc_pool: Rc<RefCell<Vec<std::sync::Arc<crate::mailbox::ScatterMsetDescriptor>>>>,
    pub fast_get_desc_pool: Rc<RefCell<Vec<std::sync::Arc<crate::mailbox::FastGetDescriptor>>>>,
    pub fast_set_desc_pool: Rc<RefCell<Vec<std::sync::Arc<crate::mailbox::FastSetDescriptor>>>>,
    pub bool_responder_pool: Rc<RefCell<Vec<(flume::Sender<bool>, flume::Receiver<bool>)>>>,
    pub i64_responder_pool: Rc<RefCell<Vec<(flume::Sender<i64>, flume::Receiver<i64>)>>>,
    pub incr_responder_pool: Rc<
        RefCell<
            Vec<(
                flume::Sender<Result<i64, String>>,
                flume::Receiver<Result<i64, String>>,
            )>,
        >,
    >,
    pub pubsub_responder_pool: Rc<RefCell<Vec<(flume::Sender<usize>, flume::Receiver<usize>)>>>,
    pub presence_table: std::sync::Arc<crate::pubsub::ShardedPresenceTable>,
    pub tier_stats: std::sync::Arc<crate::tiering::TieringStats>,
}

/// Usage that maxmemory eviction brings the server down to once it is over
/// `max_mem`: a little below the limit (1/64 of it, at most 1 MiB), so a
/// steady write stream pays one eviction round (and at most one mesh round
/// trip) per few thousand writes instead of one per write.
#[inline]
fn eviction_target(max_mem: usize) -> usize {
    max_mem - (max_mem / 64).min(1 << 20)
}

/// The level `L` at which shards keeping `min(size, L)` hold `target` in
/// total (water filling): each shard's fair share when evicting. Not
/// `target / shards`, which counts empty shards too: with data on two of
/// four shards the one running the writes evicted itself to a quarter of
/// the target while the other kept three quarters. The largest size when
/// everything already fits.
pub fn water_level(sizes: &mut [usize], target: usize) -> usize {
    sizes.sort_unstable();
    let mut left = target;
    for (i, &s) in sizes.iter().enumerate() {
        let n = sizes.len() - i;
        if s.saturating_mul(n) >= left {
            return (left / n).max(1);
        }
        left -= s;
    }
    sizes.last().copied().unwrap_or(0).max(1)
}

/// `replica-lazy-flush`: a replica's full sync frees its old dataset in
/// the background instead of before the load.
pub static REPLICA_LAZY_FLUSH: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Drops a shard's dataset for a full-sync load: with `replica-lazy-flush`
/// on a background thread (counted in `lazyfreed_objects`), otherwise a
/// few table segments at a time between the shard's other work, so its
/// clients get `-LOADING` instead of waiting out a long flush (Redis
/// serves events while it empties a big dataset).
pub async fn flush_shard_for_full_sync(db: &Rc<RefCell<ShardDb>>) {
    let (tables, keys) = db.borrow_mut().take_tables_for_flush();
    if REPLICA_LAZY_FLUSH.load(Ordering::Relaxed) {
        crate::table::add_lazyfreed_objects(keys);
        let _ = std::thread::Builder::new()
            .name("lazy-flush".into())
            .spawn(move || drop(tables));
        return;
    }
    for mut table in tables {
        while table.drop_segments(32) {
            monoio::time::sleep(std::time::Duration::ZERO).await;
        }
    }
}

/// The calling shard thread's memory by the allocator's count, as the pair
/// (allocated minus freed by this thread, table arena space allocated but
/// free for reuse). Call on the shard's own thread. Without
/// `real_accounting` (routers built outside a server), the table's
/// estimate and no slack.
#[inline]
pub fn local_real_parts(
    stats: &crate::tiering::TieringStats,
    db: &crate::shard::ShardDb,
) -> (i64, usize) {
    if stats.real_accounting.load(Ordering::Relaxed) {
        (
            // Not the connection scratch this thread keeps for connections
            // to come (see `connection::pooled_scratch_bytes`).
            crate::allocator::thread_net_bytes() - crate::connection::pooled_scratch_bytes().max(0),
            db.total_free_arena_bytes(),
        )
    } else {
        (db.total_used_memory() as i64, 0)
    }
}

/// [`local_real_parts`] as one number: the shard's contribution to
/// [`crate::tiering::TieringStats::real_used_total`].
#[inline]
pub fn local_real_used(stats: &crate::tiering::TieringStats, db: &crate::shard::ShardDb) -> i64 {
    let (net, slack) = local_real_parts(stats, db);
    net - slack as i64
}

/// This shard's size for splitting eviction between shards: table
/// structure plus the per-segment dataset estimate (exact on insert and
/// remove, recounted for in-place growth by the cron). Not the incremental
/// `data_bytes` counter, which most write paths don't maintain (a shard of
/// hashes looked nearly empty and was never evicted), nor the shard thread's
/// allocator net, which memory freed on other threads skews (a shard could
/// publish 0 and be skipped).
#[inline]
pub fn shard_size_for_eviction(
    _stats: &crate::tiering::TieringStats,
    db: &crate::shard::ShardDb,
) -> usize {
    db.eviction_size()
}

/// Clears `is_saving` and records a failed save or rewrite if the task
/// doing it ends without finishing (its future dropped part-way, e.g. by a
/// panic isolated with `catch_unwind`). Otherwise one such save refuses
/// every later SAVE/BGSAVE/BGREWRITEAOF as "in progress" and shutdown waits
/// forever in `save_before_shutdown`.
/// Why a save stopped when FLUSHALL aborted it (not a failure: see
/// `SnapshotState::abandon`).
const SAVE_ABORTED: &str = "save aborted by FLUSHALL";

/// Redis's reply to `BGSAVE` (without `SCHEDULE`) while an AOF rewrite runs.
pub const BGSAVE_BUSY_ERR: &str = "Another child process is active (AOF?): can't BGSAVE right now. Use BGSAVE SCHEDULE in order to schedule a BGSAVE whenever possible.";

struct SaveFlagGuard {
    is_saving: std::sync::Arc<std::sync::atomic::AtomicBool>,
    base_port: u16,
    /// `Some(dirty_before)` for an RDB save, `None` for an AOF rewrite.
    rdb_dirty_before: Option<u64>,
    armed: bool,
}

impl SaveFlagGuard {
    fn new(router: &Router, rdb_dirty_before: Option<u64>) -> Self {
        Self {
            is_saving: router.is_saving.clone(),
            base_port: router.base_port,
            rdb_dirty_before,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for SaveFlagGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.is_saving.store(false, Ordering::SeqCst);
        match self.rdb_dirty_before {
            Some(d) => crate::snapshot::state(self.base_port).finish(d, false),
            None => crate::snapshot::aof_rewrite_state(self.base_port).finish(false),
        }
    }
}

/// Cross-shard writes in progress (MSET, EXEC and key moves that span
/// shards), and an epoch bumped as each starts and ends. Together they make
/// a seqlock for cross-shard reads: an MGET whose keys span shards reads
/// them in one hop per shard, but those hops land at different times, so a
/// concurrent cross-shard write could be half visible. The MGET notes the
/// epoch (and that no writer runs) before reading and checks it after, and
/// reads again if a writer overlapped.
///
/// EXEC and key moves hold the shards' VLL locks while they write. A
/// cross-shard MSET normally doesn't: taking the locks of every shard it
/// touches serialized all cross-shard MSETs (-98% throughput). It writes
/// "lock-free" (counted in `XSHARD_LOCKFREE_WRITERS`) unless an MGET has
/// fallen back to reading under the locks (`XSHARD_LOCKED_READERS`): that
/// reader waits for the lock-free writers to finish, and later MSETs take
/// the locks until it is done, so it can't starve. The MSET bumps its count
/// before checking for readers, and the reader its count before checking
/// for writers, so at least one of them sees the other.
///
/// Process-wide rather than per server: servers sharing a process (tests)
/// only cost each other an occasional retry.
static XSHARD_WRITERS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static XSHARD_LOCKFREE_WRITERS: [crate::mailbox::CachePadded<std::sync::atomic::AtomicUsize>; 64] =
    [const { crate::mailbox::CachePadded(std::sync::atomic::AtomicUsize::new(0)) }; 64];
static XSHARD_LOCKED_READERS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static XSHARD_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[inline]
fn any_xshard_lockfree_writers() -> bool {
    XSHARD_LOCKFREE_WRITERS
        .iter()
        .any(|c| c.0.load(Ordering::SeqCst) > 0)
}

/// Key-striped epoch seqlock array for lock-free cross-shard MGET/MSET atomicity.
/// Each 64-bit stripe stores:
///   - High 16 bits: active cross-shard MSET writers touching this stripe (`WRITER_BIT`)
///   - Low 48 bits : monotonic write epoch
///
/// With 65,536 stripes (512 KiB, indexed by `u16`), even 32 concurrent 10-key
/// MSET pipelines occupy <0.5% of stripes, keeping disjoint 10-key MGETs >95%
/// lock-free without false-conflict fallbacks.
const KEY_STRIPE_COUNT: usize = 65536;
const KEY_STRIPE_MASK: usize = KEY_STRIPE_COUNT - 1;
const KEY_STRIPE_WRITER_BIT: u64 = 1u64 << 48;
static KEY_STRIPES: [std::sync::atomic::AtomicU64; KEY_STRIPE_COUNT] =
    [const { std::sync::atomic::AtomicU64::new(0) }; KEY_STRIPE_COUNT];

#[inline(always)]
fn key_stripe_idx(key: &[u8]) -> usize {
    (crate::table::hash_key(key) as usize) & KEY_STRIPE_MASK
}

/// Lock-free cross-shard write guard scoped to the exact key stripes of an `MSET`.
/// Does NOT bump the global `XSHARD_EPOCH`, so disjoint `MGET`s never false-conflict.
pub struct XShardKeyWriteGuard {
    stripes: SmallVec<[u16; 16]>,
    lock_free: bool,
    shard_slot: usize,
}

impl XShardKeyWriteGuard {
    /// Marks the exact key stripes of a VLL-locked transaction (`MULTI/EXEC`) as active
    /// without bumping the global `XSHARD_EPOCH`, eliminating cross-core cache-line bouncing.
    pub fn locked_for_keys<'a>(keys: impl IntoIterator<Item = &'a [u8]>) -> Self {
        let mut stripes: SmallVec<[u16; 16]> = SmallVec::new();
        for k in keys {
            stripes.push(key_stripe_idx(k) as u16);
        }
        stripes.sort_unstable();
        stripes.dedup();
        for &s in &stripes {
            KEY_STRIPES[s as usize].fetch_add(KEY_STRIPE_WRITER_BIT + 1, Ordering::SeqCst);
        }
        Self {
            stripes,
            lock_free: false,
            shard_slot: 0,
        }
    }

    pub fn lock_free_for_pairs(shard_id: usize, pairs: &[(Bytes, Bytes)]) -> Option<Self> {
        let slot = shard_id & 63;
        XSHARD_LOCKFREE_WRITERS[slot]
            .0
            .fetch_add(1, Ordering::SeqCst);
        if XSHARD_LOCKED_READERS.load(Ordering::SeqCst) > 0 {
            XSHARD_LOCKFREE_WRITERS[slot]
                .0
                .fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        let mut stripes: SmallVec<[u16; 16]> = SmallVec::with_capacity(pairs.len());
        for (k, _) in pairs {
            stripes.push(key_stripe_idx(k) as u16);
        }
        stripes.sort_unstable();
        stripes.dedup();
        for (idx, &s) in stripes.iter().enumerate() {
            let prev =
                KEY_STRIPES[s as usize].fetch_add(KEY_STRIPE_WRITER_BIT + 1, Ordering::SeqCst);
            if (prev >> 48) != 0 {
                // Another cross-shard MSET is concurrently writing this exact stripe:
                // roll back and fall back to VLL locks so overlapping MSETs stay ordered.
                for &rs in &stripes[..=idx] {
                    KEY_STRIPES[rs as usize].fetch_sub(KEY_STRIPE_WRITER_BIT, Ordering::Release);
                }
                XSHARD_LOCKFREE_WRITERS[slot]
                    .0
                    .fetch_sub(1, Ordering::SeqCst);
                return None;
            }
        }
        Some(Self {
            stripes,
            lock_free: true,
            shard_slot: slot,
        })
    }
}

impl Drop for XShardKeyWriteGuard {
    fn drop(&mut self) {
        for &s in &self.stripes {
            KEY_STRIPES[s as usize].fetch_sub(KEY_STRIPE_WRITER_BIT, Ordering::Release);
        }
        if self.lock_free {
            XSHARD_LOCKFREE_WRITERS[self.shard_slot]
                .0
                .fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// Key-striped consistency snapshot for a lock-free cross-shard `MGET`.
pub struct XShardKeyReadSnap {
    global_epoch: u64,
    stripes: SmallVec<[(u16, u64); 16]>,
}

impl XShardKeyReadSnap {
    pub fn begin(keys: &[Bytes]) -> Option<Self> {
        let global_epoch = XSHARD_EPOCH.load(Ordering::Acquire);
        if XSHARD_WRITERS.load(Ordering::Acquire) != 0 {
            return None;
        }
        let mut idxs: SmallVec<[u16; 16]> = SmallVec::with_capacity(keys.len());
        for k in keys {
            idxs.push(key_stripe_idx(k) as u16);
        }
        idxs.sort_unstable();
        idxs.dedup();
        let mut stripes: SmallVec<[(u16, u64); 16]> = SmallVec::with_capacity(idxs.len());
        for s in idxs {
            let v = KEY_STRIPES[s as usize].load(Ordering::Acquire);
            if (v >> 48) != 0 {
                return None;
            }
            stripes.push((s, v));
        }
        Some(Self {
            global_epoch,
            stripes,
        })
    }

    #[inline]
    pub fn is_consistent(&self) -> bool {
        if XSHARD_WRITERS.load(Ordering::Acquire) != 0
            || XSHARD_EPOCH.load(Ordering::Acquire) != self.global_epoch
        {
            return false;
        }
        for &(s, before) in &self.stripes {
            if KEY_STRIPES[s as usize].load(Ordering::Acquire) != before {
                return false;
            }
        }
        true
    }

    /// True if any key in `pairs` maps to a stripe watched by this snapshot.
    #[inline]
    pub fn overlaps_pairs(&self, pairs: &[(Bytes, Bytes)]) -> bool {
        for (k, _) in pairs {
            let s = key_stripe_idx(k) as u16;
            if self.stripes.iter().any(|&(rs, _)| rs == s) {
                return true;
            }
        }
        false
    }
}

/// How many lock-free attempts a cross-shard MGET makes before it reads
/// under the shards' VLL locks.
const XSHARD_READ_ATTEMPTS: usize = 8;

/// Marks a cross-shard write in progress.
pub struct XShardWriteGuard {
    lock_free: bool,
}

impl XShardWriteGuard {
    /// A write holding the VLL locks of its shards, from after they are
    /// taken until before they are released.
    pub fn locked() -> Self {
        XSHARD_WRITERS.fetch_add(1, Ordering::SeqCst);
        XSHARD_EPOCH.fetch_add(1, Ordering::SeqCst);
        Self { lock_free: false }
    }

    /// A write without the VLL locks, or `None` while an MGET reads under
    /// them (the write must then take them, see `XSHARD_LOCKED_READERS`).
    pub fn lock_free() -> Option<Self> {
        XSHARD_LOCKFREE_WRITERS[0].0.fetch_add(1, Ordering::SeqCst);
        if XSHARD_LOCKED_READERS.load(Ordering::SeqCst) > 0 {
            XSHARD_LOCKFREE_WRITERS[0].0.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        XSHARD_WRITERS.fetch_add(1, Ordering::SeqCst);
        XSHARD_EPOCH.fetch_add(1, Ordering::SeqCst);
        Some(Self { lock_free: true })
    }
}

impl Drop for XShardWriteGuard {
    fn drop(&mut self) {
        XSHARD_EPOCH.fetch_add(1, Ordering::SeqCst);
        XSHARD_WRITERS.fetch_sub(1, Ordering::SeqCst);
        if self.lock_free {
            XSHARD_LOCKFREE_WRITERS[0].0.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// An MGET reading under the shards' VLL locks: lock-free MSETs drain and
/// new ones take the locks until it is dropped.
struct XShardLockedRead(());

impl XShardLockedRead {
    async fn begin() -> Self {
        XSHARD_LOCKED_READERS.fetch_add(1, Ordering::SeqCst);
        while any_xshard_lockfree_writers() {
            monoio::time::sleep(Duration::from_micros(20)).await;
        }
        Self(())
    }
}

impl Drop for XShardLockedRead {
    fn drop(&mut self) {
        XSHARD_LOCKED_READERS.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Replicated commands sent to the shards and not yet known applied (see
/// [`Router::send_replica_batch`]).
pub struct ReplicaBatchInFlight {
    rx: flume::Receiver<()>,
    pending: usize,
}

impl ReplicaBatchInFlight {
    /// A batch completing once `pending` units arrive on `rx` (for tests).
    #[cfg(test)]
    pub fn new_for_test(rx: flume::Receiver<()>, pending: usize) -> Self {
        Self { rx, pending }
    }

    /// Whether every shard applied its part (without waiting).
    pub fn is_done(&mut self) -> bool {
        while self.pending > 0 {
            match self.rx.try_recv() {
                Ok(()) => self.pending -= 1,
                Err(flume::TryRecvError::Empty) => return false,
                // A shard gone: nothing more will come.
                Err(flume::TryRecvError::Disconnected) => self.pending = 0,
            }
        }
        true
    }

    /// Waits until every shard applied its part.
    pub async fn wait(mut self) {
        while self.pending > 0 {
            if self.rx.recv_async().await.is_err() {
                break;
            }
            self.pending -= 1;
        }
    }
}

/// Every cross-shard write held back (see [`Router::pause_cross_shard_writes`])
/// until dropped.
pub struct CrossShardWritesPaused<'a> {
    _locks: TxLocksGuard<'a>,
    _locked_read: XShardLockedRead,
}

/// Starts a cross-shard read: the epoch to check with
/// [`xshard_read_is_consistent`], or `None` while a cross-shard write runs.
#[inline]
pub fn xshard_read_begin() -> Option<u64> {
    let epoch = XSHARD_EPOCH.load(Ordering::SeqCst);
    (XSHARD_WRITERS.load(Ordering::SeqCst) == 0).then_some(epoch)
}

/// Whether no cross-shard write started or ended since
/// [`xshard_read_begin`] returned `epoch`: the read saw none half done.
#[inline]
pub fn xshard_read_is_consistent(epoch: u64) -> bool {
    XSHARD_EPOCH.load(Ordering::SeqCst) == epoch
}

/// Ids for [`Router::acquire_tx_locks`], shared by every holder (EXEC,
/// cross-shard MSET / MGET / key moves) so a lock is never released by a
/// different one.
static NEXT_TX_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

pub fn next_tx_id() -> u64 {
    NEXT_TX_ID.fetch_add(1, Ordering::Relaxed)
}

/// Releases VLL locks on drop, so a task dropped while it holds them (a
/// panicking connection is isolated) doesn't leave the shards locked.
struct TxLocksGuard<'a> {
    router: &'a Router,
    shards: SmallVec<[usize; 8]>,
    tx_id: u64,
}

impl Drop for TxLocksGuard<'_> {
    fn drop(&mut self) {
        self.router.release_tx_locks_now(&self.shards, self.tx_id);
    }
}

/// Hands a released VLL lock to the next waiter still waiting. A waiter whose
/// transaction was dropped while queued (its receiver is gone) is skipped;
/// granting it would leave the lock held by nobody, forever.
pub(crate) fn grant_next_tx_lock(
    waiters: &mut std::collections::VecDeque<(u64, flume::Sender<()>)>,
) -> Option<u64> {
    while let Some((next_tx, resp)) = waiters.pop_front() {
        if resp.send(()).is_ok() {
            return Some(next_tx);
        }
    }
    None
}

impl Router {
    /// Logs a mutation applied to this shard's data to the AOF and the
    /// replication stream (see `replication::log_shard_mutation`).
    pub fn log_mutation(&self, make: impl FnOnce() -> Command) {
        crate::replication::log_shard_mutation(
            self.base_port,
            self.shard_id,
            self.aof().as_deref(),
            make,
        );
    }

    /// This shard's AOF writer now: None while AOF is off. It can change
    /// at runtime (`CONFIG SET appendonly`), so it is fetched per use.
    #[inline]
    pub fn aof(&self) -> Option<Rc<RefCell<crate::aof::AofWriter>>> {
        self.aof_slot.get()
    }

    pub fn new(
        shard_id: usize,
        num_shards: usize,
        port: u16,
        local_db: Rc<RefCell<ShardDb>>,
        senders: Vec<crate::mailbox::ShardSender>,
        aof: impl Into<crate::aof::AofSlot>,
        pubsub: Rc<RefCell<crate::pubsub::PubSubHub>>,
        db_dir: std::path::PathBuf,
    ) -> Self {
        let slot_states = hashbrown::HashMap::new();
        Self {
            shard_id,
            num_shards,
            port,
            base_port: port,
            cluster_enabled: false,
            local_db,
            senders,
            slot_states: Rc::new(RefCell::new(slot_states)),
            slot_owners: Rc::new(RefCell::new(Vec::new())),
            aof_slot: aof.into(),
            pubsub,
            tx_lock: Rc::new(RefCell::new(None)),
            tx_waiters: Rc::new(RefCell::new(std::collections::VecDeque::new())),
            tx_locks: get_shard_tx_locks(port, num_shards),
            is_saving: crate::snapshot::is_saving(port),
            db_dir,
            is_auto_tiering: Rc::new(Cell::new(false)),
            spill_backoff_until: Rc::new(Cell::new(None)),
            spill_backoff_used: Rc::new(Cell::new(0)),
            remote_spill_backoff: Rc::new(Cell::new(None)),
            remote_evict_backoff: Rc::new(Cell::new(None)),
            backoff_epoch: Rc::new(Cell::new(0)),
            last_usage_refresh: Rc::new(Cell::new(None)),
            notify_channel_pool: Rc::new(RefCell::new(Vec::new())),
            remote_responder_pool: Rc::new(RefCell::new(Vec::new())),
            mget_batch_pool: Rc::new(RefCell::new(Vec::new())),
            mget_keys_pool: Rc::new(RefCell::new(Vec::new())),
            mset_batch_pool: Rc::new(RefCell::new(Vec::new())),
            mget_desc_pool: Rc::new(RefCell::new(Vec::new())),
            mset_desc_pool: Rc::new(RefCell::new(Vec::new())),
            fast_get_desc_pool: Rc::new(RefCell::new(Vec::new())),
            fast_set_desc_pool: Rc::new(RefCell::new(Vec::new())),
            bool_responder_pool: Rc::new(RefCell::new(Vec::new())),
            i64_responder_pool: Rc::new(RefCell::new(Vec::new())),
            incr_responder_pool: Rc::new(RefCell::new(Vec::new())),
            pubsub_responder_pool: Rc::new(RefCell::new(Vec::new())),
            presence_table: crate::pubsub::get_presence_table(port),
            tier_stats: {
                let t = crate::tiering::get_tier_stats(port);
                // Sizes the published per-shard usage sum (see TieringStats::shard_used).
                t.num_shards.fetch_max(num_shards.max(1), Ordering::Relaxed);
                t
            },
        }
    }

    pub fn base_port(&self) -> u16 {
        self.base_port
    }

    pub async fn kafka_produce(
        &self,
        key: Bytes,
        records: Vec<crate::kafka::protocol::KafkaRecord>,
    ) -> Result<crate::kafka::KafkaProduceOutcome, String> {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            crate::connection::CURRENT_DB.set(0);
            crate::kafka::produce_and_seal_async(&self.local_db, &key, records, self.base_port)
                .await
        } else {
            let (tx, rx) = flume::bounded(1);
            let msg = ShardMessage::KafkaProduce {
                key,
                records,
                responder: tx,
            };
            self.senders[target]
                .send(msg)
                .map_err(|_| "shard channel closed".to_string())?;
            rx.recv_async()
                .await
                .map_err(|_| "shard response channel closed".to_string())?
        }
    }

    /// Non-blocking dispatch for parallel multi-partition Kafka `Produce`:
    /// returns `Ok(None)` if the key belongs to this shard (caller runs locally),
    /// or `Ok(Some(rx))` after enqueueing `ShardMessage::KafkaProduceRaw` to the remote shard.
    pub fn try_dispatch_kafka_produce_raw_remote(
        &self,
        key: Bytes,
        raw_batch: Bytes,
    ) -> Result<Option<flume::Receiver<Result<crate::kafka::KafkaProduceOutcome, i16>>>, i16> {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            return Ok(None);
        }
        let (tx, rx) = flume::bounded(1);
        let msg = ShardMessage::KafkaProduceRaw {
            key,
            raw_batch,
            responder: tx,
        };
        self.senders[target]
            .send(msg)
            .map_err(|_| crate::kafka::protocol::ERR_INVALID_REQUEST)?;
        Ok(Some(rx))
    }

    /// Non-blocking dispatch for parallel multi-partition Kafka `Fetch`.
    pub fn try_dispatch_kafka_fetch_raw_remote(
        &self,
        key: Bytes,
        fetch_offset: u64,
        max_bytes: usize,
    ) -> Result<Option<flume::Receiver<Result<crate::kafka::KafkaRawFetchOutcome, String>>>, String>
    {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            return Ok(None);
        }
        let (tx, rx) = flume::bounded(1);
        let msg = ShardMessage::KafkaFetchRaw {
            key,
            fetch_offset,
            max_bytes,
            responder: tx,
        };
        self.senders[target]
            .send(msg)
            .map_err(|_| "shard channel closed".to_string())?;
        Ok(Some(rx))
    }

    pub async fn kafka_produce_raw(
        &self,
        key: Bytes,
        raw_batch: Bytes,
    ) -> Result<crate::kafka::KafkaProduceOutcome, i16> {
        let target = self.target_shard(&key);
        crate::kafka::note_kafka_frame_target_shard(target);
        if target == self.shard_id {
            crate::connection::CURRENT_DB.set(0);
            crate::kafka::produce_raw_and_seal_async(
                &self.local_db,
                self.shard_id,
                &key,
                raw_batch,
                self.base_port,
            )
            .await
        } else {
            let (tx, rx) = flume::bounded(1);
            let msg = ShardMessage::KafkaProduceRaw {
                key,
                raw_batch,
                responder: tx,
            };
            self.senders[target]
                .send(msg)
                .map_err(|_| crate::kafka::protocol::ERR_INVALID_REQUEST)?;
            rx.recv_async()
                .await
                .map_err(|_| crate::kafka::protocol::ERR_INVALID_REQUEST)?
        }
    }

    pub async fn kafka_fetch_raw(
        &self,
        key: Bytes,
        fetch_offset: u64,
        max_bytes: usize,
    ) -> Result<crate::kafka::KafkaRawFetchOutcome, String> {
        let target = self.target_shard(&key);
        crate::kafka::note_kafka_frame_target_shard(target);
        if target == self.shard_id {
            crate::connection::CURRENT_DB.set(0);
            let mut db = self.local_db.borrow_mut();
            db.select_db(0);
            crate::kafka::fetch_raw_or_stream_on_shard(&mut db, &key, fetch_offset, max_bytes)
        } else {
            // Read-hotspot fanout fast path: serve already-rolled immutable WAL segments
            // directly on the reader's shard via lock-free pread (zero writer-core hop!).
            if let Some((raw_batches, high_watermark, log_start_offset)) =
                crate::kafka::log::try_fetch_cold_direct(
                    self.base_port,
                    &key,
                    fetch_offset,
                    max_bytes,
                )
            {
                return Ok(crate::kafka::KafkaRawFetchOutcome {
                    raw_batches,
                    high_watermark,
                    log_start_offset,
                });
            }
            let (tx, rx) = flume::bounded(1);
            let msg = ShardMessage::KafkaFetchRaw {
                key,
                fetch_offset,
                max_bytes,
                responder: tx,
            };
            self.senders[target]
                .send(msg)
                .map_err(|_| "shard channel closed".to_string())?;
            rx.recv_async()
                .await
                .map_err(|_| "shard response channel closed".to_string())?
        }
    }

    pub async fn kafka_fetch(
        &self,
        key: Bytes,
        fetch_offset: u64,
        max_bytes: usize,
    ) -> Result<crate::kafka::KafkaFetchOutcome, String> {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            crate::connection::CURRENT_DB.set(0);
            let mut db = self.local_db.borrow_mut();
            db.select_db(0);
            crate::kafka::fetch_on_shard(&mut db, &key, fetch_offset, max_bytes)
        } else {
            let (tx, rx) = flume::bounded(1);
            let msg = ShardMessage::KafkaFetch {
                key,
                fetch_offset,
                max_bytes,
                responder: tx,
            };
            self.senders[target]
                .send(msg)
                .map_err(|_| "shard channel closed".to_string())?;
            rx.recv_async()
                .await
                .map_err(|_| "shard response channel closed".to_string())?
        }
    }

    pub async fn kafka_list_offsets(
        &self,
        key: Bytes,
        timestamp_ms: i64,
    ) -> Result<crate::kafka::KafkaOffsetsOutcome, String> {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            crate::connection::CURRENT_DB.set(0);
            let mut db = self.local_db.borrow_mut();
            db.select_db(0);
            crate::kafka::list_offsets_on_shard(&mut db, &key, timestamp_ms)
        } else {
            let (tx, rx) = flume::bounded(1);
            let msg = ShardMessage::KafkaListOffsets {
                key,
                timestamp_ms,
                responder: tx,
            };
            self.senders[target]
                .send(msg)
                .map_err(|_| "shard channel closed".to_string())?;
            rx.recv_async()
                .await
                .map_err(|_| "shard response channel closed".to_string())?
        }
    }

    pub async fn kafka_apply_replicated_raw(
        &self,
        key: Bytes,
        base_offset: u64,
        raw_batch: Bytes,
    ) {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            crate::kafka::log::apply_replicated_raw_batch_on_shard(
                self.base_port,
                self.shard_id,
                &key,
                base_offset,
                raw_batch,
            );
        } else {
            let (tx, rx) = flume::bounded(1);
            let msg = ShardMessage::KafkaApplyReplicated {
                key,
                base_offset,
                raw_batch,
                responder: tx,
            };
            if self.senders[target].send(msg).is_ok() {
                let _ = rx.recv_async().await;
            }
        }
    }

    pub fn set_base_port(&mut self, base_port: u16) {
        self.base_port = base_port;
        self.is_saving = crate::snapshot::is_saving(base_port);
        self.tx_locks = get_shard_tx_locks(base_port, self.num_shards);
        // One node, one memory budget: in cluster mode every shard listens
        // on its own port, but maxmemory, its policy inputs and the shards'
        // published usage are the node's. Keyed by the shard port, shard 1+
        // ran with maxmemory 0 and published usage shard 0 never saw: the
        // node overshot its limit and refused writes (OOM) under an evicting
        // policy.
        let num_shards = self.tier_stats.num_shards.load(Ordering::Relaxed);
        self.tier_stats = crate::tiering::get_tier_stats(base_port);
        self.tier_stats
            .num_shards
            .fetch_max(num_shards.max(1), Ordering::Relaxed);
        // PUBLISH asks the node's presence table which shards have
        // subscribers: one table for all shard ports, or a message
        // published on one port never reached subscribers on another.
        self.presence_table = crate::pubsub::get_presence_table(base_port);
    }

    #[inline(always)]
    pub fn has_slot_states(&self) -> bool {
        !self.slot_states.borrow().is_empty()
    }

    #[inline(always)]
    pub fn get_slot_state(&self, slot: u16) -> crate::shard::SlotState {
        let state = self
            .slot_states
            .borrow()
            .get(&slot)
            .cloned()
            .unwrap_or(crate::shard::SlotState::Stable);
        match state {
            // In a cluster the node table decides where a slot is served;
            // a MOVED recorded when we gave the slot away is only a
            // fallback for an owner the table doesn't know. Once the table
            // knows the slot's owner, the record is stale if it disagrees:
            // the slot moved on, or came back to us, by a way that doesn't
            // touch these tables (a failover inheriting a master's slots,
            // gossip). Followed, it sent clients to a node that sent them
            // back, forever: the cluster soak saw MOVED loops while every
            // node's CLUSTER NODES agreed on the owner.
            crate::shard::SlotState::Moved(_)
                if (self.cluster_enabled || crate::cluster::has_active_cluster(self.base_port))
                    && crate::cluster::get_cluster_hub(self.base_port).slot_owner_known(slot) =>
            {
                crate::shard::SlotState::Stable
            }
            state => state,
        }
    }

    pub fn target_shard_for_slot(&self, slot: u16) -> usize {
        self.slot_owners
            .borrow()
            .get(slot as usize)
            .copied()
            .unwrap_or_else(|| slot_to_shard(slot, self.num_shards))
    }

    pub fn target_shard(&self, key: &[u8]) -> usize {
        if self.cluster_enabled
            || !self.slot_owners.borrow().is_empty()
            || crate::cluster::has_active_cluster(self.base_port)
        {
            let slot = key_slot(key);
            let owner = self.target_shard_for_slot(slot);
            note_slot_op(slot, owner);
            if owner == SUBSHARDED_SLOT {
                subshard_for_key(key, self.num_shards)
            } else {
                owner
            }
        } else {
            target_shard(key, self.num_shards)
        }
    }

    #[inline(always)]
    pub fn target_shard_and_hash(&self, key: &[u8]) -> (usize, u64) {
        if self.cluster_enabled
            || !self.slot_owners.borrow().is_empty()
            || crate::cluster::has_active_cluster(self.base_port)
        {
            let slot = key_slot(key);
            let owner = self.target_shard_for_slot(slot);
            note_slot_op(slot, owner);
            let key_hash = crate::table::hash_key(key);
            if owner == SUBSHARDED_SLOT {
                (shard_of_hash(key_hash, self.num_shards), key_hash)
            } else {
                (owner, key_hash)
            }
        } else {
            // One hash for both: `target_shard` would hash the key again.
            target_shard_and_hash(key, self.num_shards)
        }
    }

    pub fn check_slot_redirection(
        &self,
        slot: u16,
        key_exists: bool,
        asking: bool,
    ) -> Result<(), String> {
        let state = self.get_slot_state(slot);
        match state {
            crate::shard::SlotState::Migrating(target) => {
                if !key_exists {
                    return Err(format!("-ASK {} {}\r\n", slot, target));
                }
            }
            crate::shard::SlotState::Importing(source) => {
                if !asking {
                    return Err(format!("-MOVED {} {}\r\n", slot, source));
                }
            }
            crate::shard::SlotState::Moved(target) => {
                return Err(format!("-MOVED {} {}\r\n", slot, target));
            }
            crate::shard::SlotState::Stable => {}
        }
        Ok(())
    }

    pub fn set_slot_state(&self, slot: u16, state: crate::shard::SlotState) {
        if state == crate::shard::SlotState::Stable {
            self.slot_states.borrow_mut().remove(&slot);
        } else {
            self.slot_states.borrow_mut().insert(slot, state.clone());
        }
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let _ = sender.send(ShardMessage::SetSlotState {
                    slot,
                    state: state.clone(),
                });
            }
        }
    }

    /// This shard's MIGRATING / IMPORTING slots, from the cluster config
    /// loaded at startup (nodes.conf keeps them, as Redis's does): without
    /// them a node restarted in the middle of a reshard listed the slots as
    /// open but answered as if they were stable (no -ASK for keys already
    /// moved, -MOVED to RESTORE-ASKING / ASKING clients).
    pub fn restore_slot_states_from_cluster(&self) {
        let hub = crate::cluster::get_cluster_hub(self.base_port);
        let states = hub.slot_states.read();
        let nodes = hub.nodes.read();
        let mut mine = self.slot_states.borrow_mut();
        for (&slot, (state, node)) in states.iter() {
            let addr = nodes
                .get(node)
                .map_or_else(|| node.clone(), |n| format!("{}:{}", n.ip, n.port));
            match state.as_str() {
                "migrating" => {
                    mine.insert(slot, crate::shard::SlotState::Migrating(addr));
                }
                "importing" => {
                    mine.insert(slot, crate::shard::SlotState::Importing(addr));
                }
                _ => {}
            }
        }
    }

    pub fn set_slot_owner(&self, slot: u16, owner: usize) {
        self.slot_states.borrow_mut().remove(&slot);
        {
            let mut owners = self.slot_owners.borrow_mut();
            if owners.is_empty() {
                owners.reserve_exact(NUM_SLOTS);
                for s in 0..NUM_SLOTS {
                    owners.push(slot_to_shard(s as u16, self.num_shards));
                }
            }
            owners[slot as usize] = owner;
        }
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let _ = sender.send(ShardMessage::SetSlotOwner { slot, owner });
            }
        }
    }

    /// Atomically moves all keys in `slot` inside this node to `dst_owner` (either a
    /// concrete shard `0..num_shards` for intra-node rebalancing, or `SUBSHARDED_SLOT`
    /// to fan a hot slot out across all local cores via full-key hashing).
    /// Returns the number of keys moved.
    pub async fn rebalance_slot_intra_node(
        &self,
        slot: u16,
        dst_owner: usize,
    ) -> Result<usize, String> {
        if slot as usize >= NUM_SLOTS {
            return Err("ERR invalid slot".to_string());
        }
        if dst_owner != SUBSHARDED_SLOT && dst_owner >= self.num_shards {
            return Err(format!(
                "ERR invalid target shard {} (num_shards={})",
                dst_owner, self.num_shards
            ));
        }
        let cur_owner = self.target_shard_for_slot(slot);
        if cur_owner == dst_owner {
            return Ok(0);
        }
        // Never race with an active CLIENT PAUSE or CLUSTER FAILOVER pause.
        if crate::connection::is_client_paused().is_some() {
            return Ok(0);
        }
        // Acquire non-blocking VLL locks in strict ascending shard order.
        let lock_shards: SmallVec<[usize; 8]> =
            if cur_owner == SUBSHARDED_SLOT || dst_owner == SUBSHARDED_SLOT {
                (0..self.num_shards).collect()
            } else {
                let mut v = SmallVec::new();
                v.push(cur_owner.min(dst_owner));
                v.push(cur_owner.max(dst_owner));
                v
            };
        let _guard = self.lock_shards_for_script(&lock_shards).await;

        // Re-check under lock in case another rebalance already switched this slot.
        let cur_owner = self.target_shard_for_slot(slot);
        if cur_owner == dst_owner {
            return Ok(0);
        }

        // Briefly pause client commands across all shards while draining keys,
        // importing them into the destination shard, and syncing `slot_owners`.
        // Without this barrier, a single-key command on `src` shard between
        // `DrainSlotKeys` and `SetSlotOwner` would execute against an empty table.
        struct RebalancePauseGuard;
        impl Drop for RebalancePauseGuard {
            fn drop(&mut self) {
                let _ = crate::connection::unpause_clients();
            }
        }
        crate::connection::set_client_pause(5_000, false);
        let _pause_guard = RebalancePauseGuard;
        self.sync_slot_tables().await;

        // 1. Drain all entries for `slot` from every source shard currently holding it.
        let src_shards: SmallVec<[usize; 8]> = if cur_owner == SUBSHARDED_SLOT {
            (0..self.num_shards).collect()
        } else {
            smallvec::smallvec![cur_owner]
        };
        let mut all_entries: Vec<(usize, Bytes, Vec<u8>, u64)> = Vec::new();
        for &src in &src_shards {
            if src == self.shard_id {
                let drained = self.local_db.borrow_mut().drain_slot_keys(slot);
                all_entries.extend(drained);
            } else {
                let (tx, rx) = flume::bounded(1);
                if self.senders[src]
                    .send(ShardMessage::DrainSlotKeys {
                        slot,
                        responder: tx,
                    })
                    .is_ok()
                    && let Ok(drained) = rx.recv_async().await
                {
                    all_entries.extend(drained);
                }
            }
        }
        let moved = all_entries.len();

        // 2. Partition entries by their new shard owner and import them.
        if moved > 0 {
            let mut per_dst: Vec<Vec<(usize, Bytes, Vec<u8>, u64)>> =
                (0..self.num_shards).map(|_| Vec::new()).collect();
            for entry in all_entries {
                let target = if dst_owner == SUBSHARDED_SLOT {
                    subshard_for_key(&entry.1, self.num_shards)
                } else {
                    dst_owner
                };
                per_dst[target].push(entry);
            }
            let mut acks = Vec::new();
            for (dst, entries) in per_dst.into_iter().enumerate() {
                if entries.is_empty() {
                    continue;
                }
                if dst == self.shard_id {
                    self.local_db.borrow_mut().import_slot_keys(entries);
                } else {
                    let (tx, rx) = flume::bounded(1);
                    if self.senders[dst]
                        .send(ShardMessage::ImportSlotKeys {
                            entries,
                            responder: tx,
                        })
                        .is_ok()
                    {
                        acks.push(rx);
                    }
                }
            }
            for rx in acks {
                let _ = rx.recv_async().await;
            }
        }

        // 3. Atomically switch `slot_owners[slot]` across all shards before releasing locks.
        self.set_slot_owner(slot, dst_owner);
        self.sync_slot_tables().await;
        Ok(moved)
    }

    /// Waits until every other shard has applied the slot updates this shard
    /// sent before the call. `set_slot_state`/`set_slot_owner` only post the
    /// change, so without this a command on a connection owned by another
    /// shard can still see the old state after the caller has replied. Each
    /// ring is FIFO, so a barrier answered means everything ahead of it is
    /// applied.
    pub async fn sync_slot_tables(&self) {
        let mut waiters = Vec::with_capacity(self.senders.len());
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                if sender
                    .send(ShardMessage::SlotBarrier {
                        responder: tx.clone(),
                    })
                    .is_ok()
                {
                    waiters.push((tx, rx));
                } else {
                    self.release_notify_channel(tx, rx);
                }
            }
        }
        for (tx, rx) in waiters {
            let _ = rx.recv_async().await;
            self.release_notify_channel(tx, rx);
        }
    }

    pub async fn spill_local(&self, key: &[u8]) -> bool {
        self.spill_local_internal(key, true).await
    }

    pub async fn spill_local_internal(&self, key: &[u8], flush_bin: bool) -> bool {
        if self.local_db.borrow().is_sticky(key) {
            return false;
        }
        if self.local_db.borrow_mut().table.is_cooled(key).is_some() {
            return self.decommit_local(Some(key)) > 0;
        }

        let (entry_data, val_type) = match self.local_db.borrow_mut().table.get_value_for_spill(key)
        {
            Some(p) => p,
            None => return false,
        };

        let tm = match self.local_db.borrow().tier_manager.clone() {
            Some(tm) => tm,
            None => return false,
        };

        let key_bytes = Bytes::copy_from_slice(key);
        let ptr = match tm.stash_record(&key_bytes, &entry_data, val_type).await {
            Ok(p) => p,
            Err(_) => return false,
        };

        let updated = {
            let mut db = self.local_db.borrow_mut();
            let stats = db.tier_manager.as_ref().map(|tm| tm.stats.clone());
            if db
                .table
                .set_spilled_pointer_if_unchanged(key, &entry_data, ptr, false)
            {
                if let Some(stats) = stats {
                    stats.tiered_keys.fetch_add(1, Ordering::Relaxed);
                    stats
                        .tiered_bytes
                        .fetch_add(ptr.length as u64, Ordering::Relaxed);
                    stats
                        .ram_saved_bytes
                        .fetch_add(entry_data.len() as u64, Ordering::Relaxed);
                }
                true
            } else {
                false
            }
        };

        if updated {
            if flush_bin {
                let _ = tm.flush_active_bin().await;
            }
            true
        } else {
            // The key changed during the I/O: the stashed copy is garbage.
            tm.on_key_deleted(ptr);
            false
        }
    }

    pub async fn load_local(&self, key: &[u8]) -> bool {
        let ptr = self.local_db.borrow_mut().table.is_tiered(key);
        let ptr = match ptr {
            Some(p) => p,
            None => return false,
        };

        let tm = {
            let db = self.local_db.borrow();
            db.tier_manager.clone()
        };
        let tm = match tm {
            Some(tm) => tm,
            None => return false,
        };

        let (_record_key, val_payload) = match crate::tiering::read_tiered_record(
            &tm.file,
            &tm.op_manager,
            Some(&tm.small_bins),
            ptr,
            &tm.stats,
        )
        .await
        {
            Ok(pair) => pair,
            Err(_) => return false,
        };

        let (val, _) = match crate::table::RudisTable::deserialize_val_payload(&val_payload) {
            Ok(v) => v,
            Err(_) => return false,
        };

        let mut db = self.local_db.borrow_mut();
        if db.table.restore_tiered_value(key, val) {
            tm.stats.total_fetches.fetch_add(1, Ordering::Relaxed);
            tm.stats.tiered_keys.fetch_sub(1, Ordering::Relaxed);
            tm.stats.cooled_keys.fetch_add(1, Ordering::Relaxed);
            tm.stats
                .ram_saved_bytes
                .fetch_sub(val_payload.len() as u64, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    pub async fn cool_local(&self, key: &[u8]) -> bool {
        if self.local_db.borrow().is_sticky(key) {
            return false;
        }
        if self.local_db.borrow_mut().table.is_tiered(key).is_some()
            || self.local_db.borrow_mut().table.is_cooled(key).is_some()
        {
            return false;
        }

        let (entry_data, val_type) = match self.local_db.borrow_mut().table.get_value_for_spill(key)
        {
            Some(p) => p,
            None => return false,
        };

        let tm = match self.local_db.borrow().tier_manager.clone() {
            Some(tm) => tm,
            None => return false,
        };

        let key_bytes = Bytes::copy_from_slice(key);
        let ptr = match tm.stash_record(&key_bytes, &entry_data, val_type).await {
            Ok(p) => p,
            Err(_) => return false,
        };

        let updated = {
            let mut db = self.local_db.borrow_mut();
            let stats = db.tier_manager.as_ref().map(|tm| tm.stats.clone());
            if db
                .table
                .set_spilled_pointer_if_unchanged(key, &entry_data, ptr, true)
            {
                if let Some(stats) = stats {
                    stats.cooled_keys.fetch_add(1, Ordering::Relaxed);
                    stats
                        .tiered_bytes
                        .fetch_add(ptr.length as u64, Ordering::Relaxed);
                }
                true
            } else {
                false
            }
        };

        if updated {
            let _ = tm.flush_active_bin().await;
            true
        } else {
            tm.on_key_deleted(ptr);
            false
        }
    }

    pub async fn stream_cold_read_local(&self, key: &[u8]) -> Option<Bytes> {
        let ptr = self.local_db.borrow_mut().table.is_tiered(key)?;
        let tm = {
            let db = self.local_db.borrow();
            db.tier_manager.clone()?
        };

        let (_, val_payload) = crate::tiering::read_tiered_record(
            &tm.file,
            &tm.op_manager,
            Some(&tm.small_bins),
            ptr,
            &tm.stats,
        )
        .await
        .ok()?;
        let (val, _) = crate::table::RudisTable::deserialize_val_payload(&val_payload).ok()?;
        match val {
            crate::table::RudisValue::String(s) => Some(s.to_bytes()),
            crate::table::RudisValue::Int(n) => Some(crate::table::RudisTable::format_i64(n)),
            crate::table::RudisValue::HyperLogLog(regs) => Some(Bytes::copy_from_slice(&regs[..])),
            _ => None,
        }
    }

    pub fn decommit_local(&self, key: Option<&[u8]>) -> usize {
        let mut db = self.local_db.borrow_mut();
        let stats = match &db.tier_manager {
            Some(tm) => tm.stats.clone(),
            None => return 0,
        };

        if let Some(k) = key {
            if let Some((_, freed)) = db.table.decommit_cooled_key(k) {
                stats.cooled_keys.fetch_sub(1, atomic::Ordering::Relaxed);
                stats.tiered_keys.fetch_add(1, atomic::Ordering::Relaxed);
                stats
                    .ram_saved_bytes
                    .fetch_add(freed as u64, atomic::Ordering::Relaxed);
                stats.decommit_count.fetch_add(1, atomic::Ordering::Relaxed);
                1
            } else {
                0
            }
        } else {
            // decommit_all_cooled walks the whole table, and this runs on
            // every over-budget write; skip it when nothing is cooled. The
            // counter is per port, so it is conservative for multi-shard.
            if stats.cooled_keys.load(atomic::Ordering::Relaxed) == 0 {
                return 0;
            }
            let (count, freed) = db.table.decommit_all_cooled();
            if count > 0 {
                stats
                    .cooled_keys
                    .fetch_sub(count as u64, atomic::Ordering::Relaxed);
                stats
                    .tiered_keys
                    .fetch_add(count as u64, atomic::Ordering::Relaxed);
                stats
                    .ram_saved_bytes
                    .fetch_add(freed, atomic::Ordering::Relaxed);
                stats
                    .decommit_count
                    .fetch_add(count as u64, atomic::Ordering::Relaxed);
            }
            count
        }
    }

    pub async fn cool_key(&self, key: &[u8]) -> bool {
        let target = self.target_shard(key);
        if target == self.shard_id {
            self.cool_local(key).await
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::TierCool {
                key: Bytes::copy_from_slice(key),
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub async fn decommit(&self, key: Option<&[u8]>) -> usize {
        if let Some(k) = key {
            let target = self.target_shard(k);
            if target == self.shard_id {
                self.decommit_local(Some(k))
            } else {
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::TierDecommit {
                    key: Some(Bytes::copy_from_slice(k)),
                    responder: tx.clone(),
                };
                let res = if self.senders[target].send(msg).is_ok() {
                    rx.recv_async().await.unwrap_or(0)
                } else {
                    0
                };
                self.release_pubsub_responder(tx, rx);
                res
            }
        } else {
            let mut total = 0;
            for s in 0..self.num_shards {
                if s == self.shard_id {
                    total += self.decommit_local(None);
                } else {
                    let (tx, rx) = self.acquire_pubsub_responder();
                    let msg = ShardMessage::TierDecommit {
                        key: None,
                        responder: tx.clone(),
                    };
                    if self.senders[s].send(msg).is_ok() {
                        total += rx.recv_async().await.unwrap_or(0);
                    }
                    self.release_pubsub_responder(tx, rx);
                }
            }
            total
        }
    }

    /// Server-wide used memory by the allocator's count, after every shard
    /// republished its usage (a mesh round trip per shard; for INFO).
    pub async fn get_total_used_memory(&self) -> usize {
        for s in 0..self.num_shards {
            if s != self.shard_id {
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::GetUsedMemory {
                    responder: tx.clone(),
                };
                if self.senders[s].send(msg).is_ok()
                    && let Ok(used) = rx.recv_async().await
                {
                    self.tier_stats.publish_shard_used(s, used);
                }
                self.release_pubsub_responder(tx, rx);
            }
        }
        self.publish_memory_state();
        self.calibrate_real_memory();
        let used = self.real_used_total();
        self.tier_stats.note_used_memory(used as u64);
        used
    }

    /// Server-wide used memory by the allocator's count, from what every
    /// shard last published (see [`crate::tiering::TieringStats::real_used_total`]).
    #[inline]
    pub fn real_used_total(&self) -> usize {
        self.tier_stats.real_used_total(None).max(0) as usize
    }

    /// This shard's share of `maxmemory`, or `None` when no limit is set.
    #[inline]
    pub fn shard_memory_budget(&self) -> Option<usize> {
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed);
        (max_mem > 0).then(|| (max_mem / self.num_shards.max(1) as u64).max(1) as usize)
    }

    /// Publishes this shard's usage for the other shards (the table's
    /// estimate, for splitting eviction between shards, and the allocator's
    /// count) and returns whether the server as a whole is over `maxmemory`
    /// (Redis semantics: the limit is global, not per shard), judged by the
    /// allocator's count.
    #[inline]
    pub fn publish_memory_state(&self) -> bool {
        let (estimate, (net, slack)) = {
            let db = self.local_db.borrow();
            (
                shard_size_for_eviction(&self.tier_stats, &db),
                local_real_parts(&self.tier_stats, &db),
            )
        };
        self.tier_stats.publish_shard_used(self.shard_id, estimate);
        self.tier_stats
            .publish_shard_real(self.shard_id, net, slack);
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed) as i64;
        max_mem > 0 && self.tier_stats.real_used_total(None) > max_mem
    }

    /// Recalibrates the memory not charged to any shard thread against
    /// jemalloc's process-wide count (~15 µs; one shard calls this from its
    /// cron). Skipped when other servers share the process, whose memory
    /// the process-wide count would include.
    pub fn calibrate_real_memory(&self) {
        if crate::tiering::sole_server_in_process()
            && let Some(global) = crate::allocator::global_allocated()
        {
            self.tier_stats.calibrate_unattributed(global);
        }
    }

    /// Clears the eviction/spill back-offs if `maxmemory`, the policy or the
    /// dataset was reset since they were set.
    #[inline]
    fn sync_backoff_epoch(&self) {
        let epoch = crate::tiering::maxmemory_epoch();
        if self.backoff_epoch.get() != epoch {
            self.backoff_epoch.set(epoch);
            self.spill_backoff_until.set(None);
            self.remote_spill_backoff.set(None);
            self.remote_evict_backoff.set(None);
        }
    }

    /// Evicts local keys under `policy` while the server is over `maxmemory`,
    /// this shard holds more than `floor` bytes, and something is evictable;
    /// publishes this shard's usage and returns whether the server ended
    /// within the limit. Any key frees memory toward the global limit, so
    /// with `floor == 0` a shard evicts even when it is under its own share
    /// (otherwise writes here would be refused while the shard holding the
    /// excess sees no writes).
    pub fn evict_local_until_under(&self, policy: &str, floor: usize) -> bool {
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed) as usize;
        if max_mem == 0 {
            self.publish_memory_state();
            return true;
        }
        if policy != "noeviction" && !self.tier_stats.eviction_paused() {
            // Once over the limit, evict a little below it so the next
            // writes don't each trigger another (possibly remote) round.
            // The limit is checked by the allocator's count, which drops as
            // soon as a key is evicted (its heap memory goes back to the
            // allocator, its arena position becomes reusable slack); `floor`
            // is about this shard's fair share, by the table's estimate.
            let target = eviction_target(max_mem) as i64;
            let others = self.tier_stats.real_used_total(Some(self.shard_id));
            let mut db = self.local_db.borrow_mut();
            loop {
                let local = local_real_used(&self.tier_stats, &db);
                if others + local <= target
                    || shard_size_for_eviction(&self.tier_stats, &db) <= floor
                {
                    break;
                }
                if db
                    .try_evict_one_key(policy, self.aof().as_deref())
                    .is_none()
                {
                    break;
                }
            }
        }
        !self.publish_memory_state()
    }

    /// Whether the server is over `maxmemory`, using this shard's fresh
    /// usage (which it also publishes) and the others' published usage.
    #[inline]
    pub fn over_maxmemory(&self) -> bool {
        self.publish_memory_state()
    }

    /// Re-reads every other shard's `used_memory` over the mesh and publishes
    /// it on their behalf (each shard overwrites its slot again with fresher
    /// values). Used before acting on a published "over the limit", since a
    /// shard that shrank (DEL, FLUSH, decommit) republishes only on its cron.
    /// Rate-limited to once per millisecond per shard.
    pub async fn refresh_published_usage(&self) {
        if self.num_shards <= 1 {
            return;
        }
        let now = std::time::Instant::now();
        if self
            .last_usage_refresh
            .get()
            .is_some_and(|t| now.duration_since(t) < std::time::Duration::from_millis(1))
        {
            return;
        }
        self.last_usage_refresh.set(Some(now));
        for s in 0..self.num_shards {
            if s != self.shard_id {
                let (tx, rx) = self.acquire_pubsub_responder();
                if self.senders[s]
                    .send(ShardMessage::GetUsedMemory {
                        responder: tx.clone(),
                    })
                    .is_ok()
                    && let Ok(used) = rx.recv_async().await
                {
                    self.tier_stats.publish_shard_used(s, used);
                }
                self.release_pubsub_responder(tx, rx);
            }
        }
    }

    /// Like [`Router::over_maxmemory`], but confirms a positive answer with
    /// fresh numbers from the other shards.
    pub async fn over_maxmemory_checked(&self) -> bool {
        if !self.over_maxmemory() {
            return false;
        }
        self.refresh_published_usage().await;
        self.over_maxmemory()
    }

    /// Asks shard `s` to evict down to `floor` while the server is over the
    /// limit, appending the invalidations owed to `client_id` to `track_out`.
    async fn evict_remote(
        &self,
        s: usize,
        policy: &str,
        floor: usize,
        client_id: u64,
        track_out: &mut Vec<u8>,
    ) {
        let (tx, rx) = flume::bounded(1);
        if self.senders[s]
            .send(ShardMessage::EvictUntilUnder {
                policy: policy.to_string(),
                floor,
                client_id,
                responder: tx,
            })
            .is_ok()
            && let Ok((used, track)) = rx.recv_async().await
        {
            self.tier_stats.publish_shard_used(s, used);
            track_out.extend_from_slice(&track);
        }
    }

    /// Enforces `maxmemory` before a command runs, evicting while the server
    /// is over the limit. Other shards are judged by the usage they publish
    /// (after every write batch and every 100 ms), refreshed over the mesh
    /// when that says "over". Returns whether the server is within its limit.
    ///
    /// Shards first shed what they hold beyond their fair share
    /// (`maxmemory / shards`): this shard locally, then the others from the
    /// most loaded down, so one connection's shard is not drained while the
    /// excess sits elsewhere. Only if that is not enough (e.g. under
    /// volatile-* the keys with a TTL live on a few shards) do shards evict
    /// below their share. Tracking invalidations owed to `client_id` are
    /// appended to `track_out`, ahead of the command's reply.
    pub async fn evict_until_under_maxmemory(
        &self,
        max_mem: usize,
        policy: &str,
        client_id: u64,
        track_out: &mut Vec<u8>,
    ) -> bool {
        self.sync_backoff_epoch();
        if self.tier_stats.eviction_paused() {
            return true;
        }
        if !self.over_maxmemory_checked().await {
            return true;
        }
        let target = eviction_target(max_mem);
        // Each shard's fair share, in the units shards report their size in
        // (the table's estimate). Estimates leave out memory no shard owns
        // (connection buffers, shared structures), so `target / shards`
        // would let every shard keep more than fits together: one shard sat
        // at that share while the shard running the command evicted its own
        // keys, hot ones included, to cover the rest. Instead scale the
        // current estimates by `target / real total`, so the excess comes off
        // every shard alike, and recompute with fresh numbers if a round
        // wasn't enough. Only then may shards go below an even split (e.g.
        // volatile-* with TTL keys on a few shards).
        let fair_share = || {
            let real_total = self.real_used_total().max(1);
            let mut sizes: Vec<usize> = (0..self.num_shards.max(1))
                .map(|s| self.tier_stats.published_shard_used(s))
                .collect();
            let est_total: usize = sizes.iter().sum();
            let est_target = (est_total as u128 * target as u128 / real_total as u128) as usize;
            water_level(&mut sizes, est_target.min(target))
        };
        const FAIR_ROUNDS: usize = 3;
        let rounds = if self.num_shards <= 1 {
            1
        } else {
            FAIR_ROUNDS + 1
        };
        let regrowth = (max_mem / 1024).max(1024);
        let total = || self.real_used_total();
        for round in 0..rounds {
            let floor = if round + 1 < rounds { fair_share() } else { 0 };
            let (under, track) = crate::connection::with_evict_capture(client_id, || {
                self.evict_local_until_under(policy, floor)
            });
            track_out.extend_from_slice(&track);
            if self.num_shards <= 1 || policy == "noeviction" {
                return under;
            }
            if total() <= target {
                return true;
            }
            // A fan-out that ended over the limit backs off (like the
            // cross-shard spill), so commands don't each pay a mesh round
            // trip per shard while nothing evictable is left.
            if let Some((until, at_total)) = self.remote_evict_backoff.get()
                && total() < at_total.saturating_add(regrowth)
                && std::time::Instant::now() < until
            {
                return under;
            }
            let mut order: Vec<usize> = (0..self.num_shards)
                .filter(|&s| s != self.shard_id)
                .collect();
            order.sort_unstable_by_key(|&s| {
                std::cmp::Reverse(self.tier_stats.published_shard_used(s))
            });
            for s in order {
                if self.tier_stats.published_shard_used(s) <= floor {
                    break;
                }
                self.evict_remote(s, policy, floor, client_id, track_out)
                    .await;
                if total() <= target {
                    self.remote_evict_backoff.set(None);
                    return true;
                }
            }
            if !self.over_maxmemory() {
                self.remote_evict_backoff.set(None);
                return true;
            }
        }
        self.remote_evict_backoff.set(Some((
            std::time::Instant::now() + std::time::Duration::from_secs(1),
            total(),
        )));
        false
    }

    #[inline(always)]
    pub fn is_memory_constrained(&self) -> bool {
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed);
        if max_mem == 0 {
            return false;
        }
        let offload_pct = self
            .tier_stats
            .offload_threshold_pct
            .load(Ordering::Relaxed);
        // Server-wide, by the allocator's count as last published.
        self.real_used_total() as u64 >= max_mem / 100 * offload_pct
    }

    /// Decommit cooled keys, then spill hot keys to NVMe while the server is
    /// over `maxmemory`: this shard first, then (the limit being global) the
    /// other shards, since the excess may live where this shard cannot free
    /// it. Returns whether the server ended within the limit (also `true`
    /// when no limit is set).
    pub async fn check_auto_tier(&self) -> bool {
        if self.check_auto_tier_local().await || self.num_shards <= 1 {
            return !self.over_maxmemory();
        }
        // Fanning out costs a round trip per shard; after one that ends over
        // the limit, wait a second (or for the total to grow) before the next.
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed) as usize;
        let regrowth = (max_mem / 1024).max(1024);
        let total = || self.real_used_total();
        if let Some((until, at_total)) = self.remote_spill_backoff.get()
            && total() < at_total.saturating_add(regrowth)
            && std::time::Instant::now() < until
        {
            return false;
        }
        for s in 0..self.num_shards {
            if s == self.shard_id {
                continue;
            }
            let (tx, rx) = self.acquire_pubsub_responder();
            if self.senders[s]
                .send(ShardMessage::TierAutoSpill {
                    responder: tx.clone(),
                })
                .is_ok()
                && let Ok(used) = rx.recv_async().await
            {
                self.tier_stats.publish_shard_used(s, used);
            }
            self.release_pubsub_responder(tx, rx);
            if !self.over_maxmemory() {
                self.remote_spill_backoff.set(None);
                return true;
            }
        }
        self.remote_spill_backoff.set(Some((
            std::time::Instant::now() + std::time::Duration::from_secs(1),
            total(),
        )));
        false
    }

    /// [`Router::check_auto_tier`] restricted to this shard's own keys.
    /// Returns whether the server ended within the limit.
    pub async fn check_auto_tier_local(&self) -> bool {
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed) as usize;
        if max_mem == 0 {
            return true;
        }
        // With an eviction policy, maxmemory is enforced by evicting keys
        // before commands (Redis semantics); the tier stands in for eviction
        // only under noeviction, where data must not be dropped.
        if !crate::connection::max_memory_policy_is_noeviction() {
            return !self.over_maxmemory();
        }
        self.sync_backoff_epoch();
        if self.over_maxmemory() {
            self.refresh_published_usage().await;
        }
        let under = || !self.over_maxmemory();
        // Another task on this shard is already spilling: wait (bounded) for
        // it to finish rather than reporting "over" while it is about to
        // make room, which would fail a noeviction write with OOM.
        let mut waits = 0;
        while self.is_auto_tiering.get() && !under() && waits < 100 {
            monoio::time::sleep(std::time::Duration::from_millis(1)).await;
            waits += 1;
        }
        // Without a tier there is nothing to spill to; the scan below would
        // walk every key and fail on each one.
        if self.is_auto_tiering.get() || under() || self.local_db.borrow().tier_manager.is_none() {
            return under();
        }
        self.is_auto_tiering.set(true);
        // Cleared however this ends (also if the future is dropped part-way,
        // which would otherwise stop auto-tiering on this shard for good).
        struct ClearOnDrop<'a>(&'a std::cell::Cell<bool>);
        impl Drop for ClearOnDrop<'_> {
            fn drop(&mut self) {
                self.0.set(false);
            }
        }
        let _clear = ClearOnDrop(&self.is_auto_tiering);

        // Phase 1: Instant Zero-I/O Decommit of all Cooled keys
        let decommitted = self.decommit_local(None);
        if decommitted > 0 && under() {
            self.is_auto_tiering.set(false);
            return true;
        }

        // Phase 2: Spill Hot keys to NVMe disk in 64-key slices until under target_mem.
        // Work per call is bounded (this runs inline on the write path when
        // over budget), progress is judged by used_memory actually dropping
        // (spilling small values can grow it: the tier pointer outweighs the
        // value), and after a pass that frees nothing we back off for a
        // second instead of rescanning the table on every write.
        let regrowth = (max_mem / 1024).max(1024);
        if self.local_db.borrow().table.used_memory()
            < self.spill_backoff_used.get().saturating_add(regrowth)
            && self
                .spill_backoff_until
                .get()
                .is_some_and(|t| std::time::Instant::now() < t)
        {
            self.is_auto_tiering.set(false);
            return under();
        }
        // Spill until the table's estimate has dropped by the server's
        // excess (by the allocator's count) over a target a little below the
        // limit. The estimate, not the allocator count, measures progress:
        // spilled values sit in the tier's write buffer until it flushes.
        let target_total = max_mem.saturating_sub((max_mem / 20).max(128 * 1024));
        let excess = self.real_used_total().saturating_sub(target_total);
        let start_used = self.local_db.borrow().table.used_memory();
        let target_mem = start_used.saturating_sub(excess);
        let mut attempts = 0usize;
        let mut exhausted = false;
        while attempts < MAX_SPILL_ATTEMPTS_PER_CALL {
            if self.local_db.borrow().table.used_memory() <= target_mem {
                break;
            }
            let hot_keys = self.local_db.borrow_mut().table.get_hot_keys_for_spill(64);
            if hot_keys.is_empty() {
                exhausted = true;
                break;
            }
            for k in hot_keys {
                attempts += 1;
                self.spill_local_internal(&k, false).await;
                if self.local_db.borrow().table.used_memory() <= target_mem {
                    break;
                }
            }
        }
        let end_used = self.local_db.borrow().table.used_memory();
        let freed_nothing = end_used >= start_used;
        self.spill_backoff_used.set(end_used);
        self.spill_backoff_until.set(
            (exhausted || freed_nothing)
                .then(|| std::time::Instant::now() + std::time::Duration::from_secs(1)),
        );

        let tm = self.local_db.borrow().tier_manager.clone();
        if let Some(tm) = tm {
            let _ = tm.flush_active_bin().await;
        }

        self.is_auto_tiering.set(false);
        under()
    }

    pub async fn spill_key(&self, key: &[u8]) -> bool {
        let target = self.target_shard(key);
        if target == self.shard_id {
            self.spill_local(key).await
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::TierSpill {
                key: Bytes::copy_from_slice(key),
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub async fn ensure_loaded(&self, key: &[u8]) -> bool {
        if self.is_memory_constrained() {
            return false;
        }

        let target = self.target_shard(key);
        if target == self.shard_id {
            self.load_local(key).await
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::TierLoad {
                key: Bytes::copy_from_slice(key),
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub async fn spill_all(&self) -> usize {
        let mut count = 0;
        let keys = self.local_db.borrow_mut().table.keys(b"*");
        for k in keys {
            if self.spill_local(&k).await {
                count += 1;
            }
        }
        count
    }

    pub fn gc_local(&self) -> usize {
        let tm = self.local_db.borrow().tier_manager.clone();
        if let Some(tm) = tm { tm.run_gc() } else { 0 }
    }

    pub async fn gc_all(&self) -> usize {
        let mut total = self.gc_local();
        for s in 0..self.num_shards {
            if s != self.shard_id {
                let (tx, rx) = self.acquire_pubsub_responder();
                if self.senders[s]
                    .send(ShardMessage::TierGc {
                        responder: tx.clone(),
                    })
                    .is_ok()
                {
                    total += rx.recv_async().await.unwrap_or(0);
                }
                self.release_pubsub_responder(tx, rx);
            }
        }
        total
    }

    #[inline(always)]
    pub async fn read_cold_key_local(&self, key: &Bytes) -> Option<Bytes> {
        if self.is_memory_constrained() {
            let val = self.stream_cold_read_local(key).await;
            if val.is_some() {
                self.tier_stats
                    .streaming_reads
                    .fetch_add(1, Ordering::Relaxed);
                self.tier_stats.ram_misses.fetch_add(1, Ordering::Relaxed);
            }
            val
        } else {
            self.load_local(key).await;
            self.local_db.borrow_mut().get(key)
        }
    }

    #[inline(always)]
    pub async fn get_local_direct(&self, key: &Bytes) -> Option<Bytes> {
        let val = self.local_db.borrow_mut().get(key);
        if let Some(v) = val {
            self.tier_stats.ram_hits.fetch_add(1, Ordering::Relaxed);
            return Some(v);
        }
        if self.local_db.borrow().tier_manager.is_some()
            && self.local_db.borrow_mut().table.is_tiered(key).is_some()
        {
            return self.read_cold_key_local(key).await;
        }
        None
    }

    pub async fn get(&self, key: Bytes) -> Option<Bytes> {
        self.get_checked(key).await.unwrap_or(None)
    }

    /// Local half of [`Router::get_checked`].
    #[inline(always)]
    pub async fn get_local_checked(&self, key: &Bytes) -> Result<Option<Bytes>, &'static str> {
        let val = self.local_db.borrow_mut().get_checked(key)?;
        if let Some(v) = val {
            self.tier_stats.ram_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(Some(v));
        }
        if self.local_db.borrow().tier_manager.is_some()
            && self.local_db.borrow_mut().table.is_tiered(key).is_some()
        {
            return Ok(self.read_cold_key_local(key).await);
        }
        Ok(None)
    }

    /// GET with Redis semantics: a key holding another type is a WRONGTYPE
    /// error rather than a missing key.
    pub async fn get_checked(&self, key: Bytes) -> Result<Option<Bytes>, &'static str> {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            self.get_local_checked(&key).await
        } else {
            let desc = self.acquire_fast_get_descriptor(key);
            let msg = ShardMessage::FastGet {
                descriptor: desc.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                desc.wait_done(crate::mailbox::cross_shard_spin()).await;
                if desc.wrong_type.load(Ordering::Relaxed) {
                    Err(WRONGTYPE_ERR)
                } else {
                    // SAFETY: `wait_done` observed the remote shard's Release store of `done`,
                    // which follows its write of `val` in `finish`; it never touches `val` again
                    // and we are the only reader.
                    Ok(unsafe { (*desc.val.get()).take() })
                }
            } else {
                Ok(None)
            };
            self.release_fast_get_descriptor(desc);
            res
        }
    }

    pub async fn hget(&self, key: Bytes, field: Bytes) -> Option<Bytes> {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            self.local_db.borrow_mut().hget(&key, &field).ok().flatten()
        } else {
            let res = self
                .execute_remote(target, Command::Hget { key, field })
                .await;
            if res.starts_with(b"$")
                && !res.starts_with(b"$-1")
                && let Some(pos) = res.windows(2).position(|w| w == b"\r\n")
            {
                let len_str = &res[1..pos];
                if let Ok(len) = std::str::from_utf8(len_str).unwrap_or("").parse::<usize>() {
                    let data_start = pos + 2;
                    if data_start + len <= res.len() {
                        return Some(Bytes::copy_from_slice(&res[data_start..data_start + len]));
                    }
                }
            }
            None
        }
    }

    pub async fn rpush(&self, key: Bytes, elements: Vec<Bytes>) -> usize {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            // The remote path runs RPUSH through `execute_local_command`,
            // which logs it; log the local one the same way.
            let logged = elements.clone();
            let len = self
                .local_db
                .borrow_mut()
                .rpush(key.clone(), elements)
                .unwrap_or(0);
            if len > 0 {
                self.log_mutation(|| Command::Rpush {
                    key: key.clone(),
                    values: logged.into(),
                });
            }
            crate::connection::notify_list_or_defer(&mut self.local_db.borrow_mut(), &key);
            len
        } else {
            let res = self
                .execute_remote(
                    target,
                    Command::Rpush {
                        key,
                        values: elements.into(),
                    },
                )
                .await;
            if res.starts_with(b":")
                && let Some(pos) = res.windows(2).position(|w| w == b"\r\n")
                && let Ok(cnt) = std::str::from_utf8(&res[1..pos])
                    .unwrap_or("")
                    .parse::<usize>()
            {
                return cnt;
            }
            0
        }
    }

    pub async fn get_collection_for_sort(
        &self,
        key: &Bytes,
    ) -> Result<(String, Vec<Bytes>), &'static str> {
        let target = self.target_shard(key);
        if target == self.shard_id {
            let mut db = self.local_db.borrow_mut();
            let t = db.type_of(key);
            match t {
                "none" => Ok(("none".to_string(), Vec::new())),
                "list" => Ok((
                    "list".to_string(),
                    db.lrange(key, 0, -1).unwrap_or_default(),
                )),
                "set" => Ok(("set".to_string(), db.smembers(key).unwrap_or_default())),
                "zset" => {
                    let items = db
                        .zrange(
                            key,
                            &crate::table::ZRangeOpts {
                                start: 0,
                                stop: -1,
                                ..Default::default()
                            },
                        )
                        .map(|pairs| pairs.into_iter().map(|(m, _)| m).collect())
                        .unwrap_or_default();
                    Ok(("zset".to_string(), items))
                }
                _ => Err(errors::WRONGTYPE),
            }
        } else {
            let type_resp = self
                .execute_remote(target, Command::Type(key.clone()))
                .await;
            if type_resp == b"+none\r\n" {
                Ok(("none".to_string(), Vec::new()))
            } else if type_resp == b"+list\r\n" {
                let range_resp = self
                    .execute_remote(
                        target,
                        Command::Lrange {
                            key: key.clone(),
                            start: 0,
                            stop: -1,
                        },
                    )
                    .await;
                Ok(("list".to_string(), parse_resp_array_to_bytes(&range_resp)))
            } else if type_resp == b"+set\r\n" {
                let smembers_resp = self
                    .execute_remote(target, Command::Smembers(key.clone()))
                    .await;
                Ok(("set".to_string(), parse_resp_array_to_bytes(&smembers_resp)))
            } else if type_resp == b"+zset\r\n" {
                let zrange_resp = self
                    .execute_remote(
                        target,
                        Command::Zrange {
                            key: key.clone(),
                            opts: crate::table::ZRangeOpts {
                                start: 0,
                                stop: -1,
                                ..Default::default()
                            },
                        },
                    )
                    .await;
                Ok(("zset".to_string(), parse_resp_array_to_bytes(&zrange_resp)))
            } else {
                Err(errors::WRONGTYPE)
            }
        }
    }

    pub async fn set(&self, key: Bytes, value: Bytes, expire_in: Option<Duration>) {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            self.log_mutation(|| Command::Set {
                key: key.clone(),
                value: value.clone(),
                expire_in,
                condition: crate::resp::SetCondition::None,
                get: false,
                keepttl: false,
                past_expired: false,
            });
            let prev_kind = {
                let mut db = self.local_db.borrow_mut();
                let kind = db.type_of(&key);
                db.set(key.clone(), value, expire_in);
                crate::connection::notify_stream_or_defer(&mut db, &key);
                kind
            };
            crate::connection::notify_set_key_events(self, prev_kind, "string", &key);
            crate::connection::notify_keyspace_event_sync(
                self,
                crate::connection::NOTIFY_STRING,
                "set",
                &key,
            );
            if expire_in.is_some() {
                crate::connection::notify_keyspace_event_sync(
                    self,
                    crate::connection::NOTIFY_GENERIC,
                    "expire",
                    &key,
                );
            }
            if self.tier_stats.max_memory.load(Ordering::Relaxed) > 0 {
                self.start_auto_tier_if_over();
            }
        } else {
            let desc = self.acquire_fast_set_descriptor(key, value, expire_in);
            let msg = ShardMessage::FastSet {
                descriptor: desc.clone(),
            };
            if self.senders[target].send(msg).is_ok() {
                desc.wait_done(crate::mailbox::cross_shard_spin()).await;
            }
            self.release_fast_set_descriptor(desc);
        }
    }

    #[inline(always)]
    pub(crate) fn check_auto_tier_after_write(&self) {
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed);
        if max_mem > 0 {
            if crate::connection::max_memory_policy_is_noeviction() {
                self.start_auto_tier_if_over();
            } else {
                // Publish this shard's usage for the other shards' gates. No
                // eviction here: like Redis, keys are evicted only before a
                // command runs (the gate in `execute_command`; squashed
                // batches fall back to it when over the limit). Evicting
                // after a write would send tracking invalidations ahead of
                // that write's reply.
                self.publish_memory_state();
            }
        }
    }

    /// Publishes this shard's usage and, if the server is over
    /// `maxmemory`, decommits cooled keys and, if that is not enough,
    /// starts spilling in the background.
    #[inline]
    fn start_auto_tier_if_over(&self) {
        if self.publish_memory_state() && !self.is_auto_tiering.get() {
            let decommitted = self.decommit_local(None);
            if (decommitted == 0 || self.over_maxmemory()) && !self.is_auto_tiering.get() {
                let r = self.clone();
                monoio::spawn(async move {
                    r.check_auto_tier_local().await;
                });
            }
        }
    }

    #[inline(always)]
    pub fn acquire_fast_get_descriptor(
        &self,
        key: Bytes,
    ) -> Arc<crate::mailbox::FastGetDescriptor> {
        let mut pool = self.fast_get_desc_pool.borrow_mut();
        if let Some(idx) = pool.iter().rposition(|d| Arc::strong_count(d) == 1) {
            let mut desc = pool.swap_remove(idx);
            if let Some(inner) = Arc::get_mut(&mut desc) {
                inner.reset(key);
                return desc;
            }
        }
        Arc::new(crate::mailbox::FastGetDescriptor::new(key))
    }

    #[inline(always)]
    pub fn release_fast_get_descriptor(&self, desc: Arc<crate::mailbox::FastGetDescriptor>) {
        if self.fast_get_desc_pool.borrow().len() < 64 {
            self.fast_get_desc_pool.borrow_mut().push(desc);
        }
    }

    #[inline(always)]
    pub fn acquire_fast_set_descriptor(
        &self,
        key: Bytes,
        value: Bytes,
        expire_in: Option<Duration>,
    ) -> Arc<crate::mailbox::FastSetDescriptor> {
        let mut pool = self.fast_set_desc_pool.borrow_mut();
        if let Some(idx) = pool.iter().rposition(|d| Arc::strong_count(d) == 1) {
            let mut desc = pool.swap_remove(idx);
            if let Some(inner) = Arc::get_mut(&mut desc) {
                inner.reset(key, value, expire_in);
                return desc;
            }
        }
        Arc::new(crate::mailbox::FastSetDescriptor::new(
            key, value, expire_in,
        ))
    }

    #[inline(always)]
    pub fn release_fast_set_descriptor(&self, desc: Arc<crate::mailbox::FastSetDescriptor>) {
        if self.fast_set_desc_pool.borrow().len() < 64 {
            self.fast_set_desc_pool.borrow_mut().push(desc);
        }
    }

    #[inline(always)]
    pub fn acquire_bool_responder(&self) -> (flume::Sender<bool>, flume::Receiver<bool>) {
        self.bool_responder_pool
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| flume::bounded(1))
    }

    #[inline(always)]
    pub fn release_bool_responder(&self, tx: flume::Sender<bool>, rx: flume::Receiver<bool>) {
        if self.bool_responder_pool.borrow().len() < 64 {
            while rx.try_recv().is_ok() {}
            self.bool_responder_pool.borrow_mut().push((tx, rx));
        }
    }

    #[inline(always)]
    pub fn acquire_i64_responder(&self) -> (flume::Sender<i64>, flume::Receiver<i64>) {
        self.i64_responder_pool
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| flume::bounded(1))
    }

    #[inline(always)]
    pub fn release_i64_responder(&self, tx: flume::Sender<i64>, rx: flume::Receiver<i64>) {
        if self.i64_responder_pool.borrow().len() < 64 {
            while rx.try_recv().is_ok() {}
            self.i64_responder_pool.borrow_mut().push((tx, rx));
        }
    }

    #[inline(always)]
    pub fn acquire_incr_responder(
        &self,
    ) -> (
        flume::Sender<Result<i64, String>>,
        flume::Receiver<Result<i64, String>>,
    ) {
        self.incr_responder_pool
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| flume::bounded(1))
    }

    #[inline(always)]
    pub fn release_incr_responder(
        &self,
        tx: flume::Sender<Result<i64, String>>,
        rx: flume::Receiver<Result<i64, String>>,
    ) {
        if self.incr_responder_pool.borrow().len() < 64 {
            while rx.try_recv().is_ok() {}
            self.incr_responder_pool.borrow_mut().push((tx, rx));
        }
    }

    #[inline(always)]
    pub fn acquire_notify_channel(&self) -> (flume::Sender<()>, flume::Receiver<()>) {
        self.notify_channel_pool
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| flume::bounded(1))
    }

    #[inline(always)]
    pub fn release_notify_channel(&self, tx: flume::Sender<()>, rx: flume::Receiver<()>) {
        if self.notify_channel_pool.borrow().len() < 64 {
            while rx.try_recv().is_ok() {}
            self.notify_channel_pool.borrow_mut().push((tx, rx));
        }
    }

    #[inline(always)]
    pub fn acquire_pubsub_responder(&self) -> (flume::Sender<usize>, flume::Receiver<usize>) {
        self.pubsub_responder_pool
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| flume::bounded(1))
    }

    #[inline(always)]
    pub fn release_pubsub_responder(&self, tx: flume::Sender<usize>, rx: flume::Receiver<usize>) {
        if self.pubsub_responder_pool.borrow().len() < 64 {
            while rx.try_recv().is_ok() {}
            self.pubsub_responder_pool.borrow_mut().push((tx, rx));
        }
    }

    pub fn acquire_mget_descriptor(
        &self,
        total_keys: usize,
        pending_shards: usize,
        notify: flume::Sender<()>,
    ) -> Arc<crate::mailbox::ScatterMgetDescriptor> {
        let cur_db = crate::connection::CURRENT_DB.get();
        let mut pool = self.mget_desc_pool.borrow_mut();
        let mut kept = Vec::new();
        let mut chosen = None;
        while let Some(desc) = pool.pop() {
            if desc.results.len() >= total_keys && desc.recycled_keys.len() >= self.num_shards {
                // Reuse only if the owner shard already dropped its clone;
                // otherwise keep it pooled rather than spin waiting for it.
                if Arc::strong_count(&desc) == 1 {
                    chosen = Some(desc);
                    break;
                }
            }
            kept.push(desc);
        }
        pool.extend(kept);
        if let Some(desc) = chosen {
            desc.reset(total_keys, pending_shards, notify);
            desc.db.store(cur_db, Ordering::Relaxed);
            return desc;
        }
        let desc = Arc::new(crate::mailbox::ScatterMgetDescriptor::new(
            total_keys.max(64),
            self.num_shards,
            pending_shards,
            notify,
        ));
        desc.db.store(cur_db, Ordering::Relaxed);
        desc
    }

    #[inline(always)]
    pub fn release_mget_descriptor(&self, desc: Arc<crate::mailbox::ScatterMgetDescriptor>) {
        if self.mget_desc_pool.borrow().len() < 32 {
            self.mget_desc_pool.borrow_mut().push(desc);
        }
    }

    pub fn acquire_mset_descriptor(
        &self,
        pending_shards: usize,
        notify: flume::Sender<()>,
    ) -> Arc<crate::mailbox::ScatterMsetDescriptor> {
        let cur_db = crate::connection::CURRENT_DB.get();
        let mut pool = self.mset_desc_pool.borrow_mut();
        let mut kept = Vec::new();
        let mut chosen = None;
        while let Some(desc) = pool.pop() {
            if desc.recycled_pairs.len() >= self.num_shards {
                // Reuse only if the owner shard already dropped its clone;
                // otherwise keep it pooled rather than spin waiting for it.
                if Arc::strong_count(&desc) == 1 {
                    chosen = Some(desc);
                    break;
                }
            }
            kept.push(desc);
        }
        pool.extend(kept);
        if let Some(desc) = chosen {
            desc.reset(pending_shards, notify);
            desc.db.store(cur_db, Ordering::Relaxed);
            return desc;
        }
        let desc = Arc::new(crate::mailbox::ScatterMsetDescriptor::new(
            self.num_shards,
            pending_shards,
            notify,
        ));
        desc.db.store(cur_db, Ordering::Relaxed);
        desc
    }

    #[inline(always)]
    pub fn release_mset_descriptor(&self, desc: Arc<crate::mailbox::ScatterMsetDescriptor>) {
        if self.mset_desc_pool.borrow().len() < 32 {
            self.mset_desc_pool.borrow_mut().push(desc);
        }
    }

    pub async fn mget(&self, keys: Vec<Bytes>) -> Vec<Option<Bytes>> {
        if keys.is_empty() {
            return Vec::new();
        }

        let total_keys = keys.len();

        if self.num_shards <= 1 {
            let mut results = Vec::with_capacity(total_keys);
            for key in keys {
                results.push(self.get_local_direct(&key).await);
            }
            return results;
        }

        let mut remote_batches = self
            .mget_batch_pool
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| (0..self.num_shards).map(|_| Vec::new()).collect());
        let mut local_keys = Vec::with_capacity(keys.len().min(16));
        let mut has_remote = false;
        let mut num_remote_shards = 0;

        // Partition local keys and remote keys without holding RefCell borrow across await
        for (idx, key) in keys.into_iter().enumerate() {
            let target = self.target_shard(&key);
            if target == self.shard_id {
                local_keys.push((idx, key));
            } else {
                has_remote = true;
                if remote_batches[target].is_empty() {
                    num_remote_shards += 1;
                }
                remote_batches[target].push((idx, key));
            }
        }

        // Fast path: all keys are local - 0 channel operations
        if !has_remote {
            let mut results = Vec::with_capacity(total_keys);
            {
                let mut db = self.local_db.borrow_mut();
                for (_, key) in local_keys {
                    results.push(db.get(&key));
                }
            }
            self.mget_batch_pool.borrow_mut().push(remote_batches);
            return results;
        }

        let (notify_tx, notify_rx) = self.acquire_notify_channel();
        let descriptor =
            self.acquire_mget_descriptor(total_keys, num_remote_shards, notify_tx.clone());

        // Dispatch remote batches concurrently with direct scatter-gather shared memory
        for (target_shard, batch) in remote_batches.iter_mut().enumerate().take(self.num_shards) {
            let items = std::mem::take(batch);
            if !items.is_empty() {
                let msg = ShardMessage::ScatterMget {
                    shard_id: target_shard,
                    keys: items,
                    descriptor: descriptor.clone(),
                    no_touch: crate::connection::CLIENT_NO_TOUCH.get(),
                };
                if self.senders[target_shard].send(msg).is_err() {
                    descriptor.finish_shard();
                }
            }
        }

        // Execute local keys CONCURRENTLY while remote shards process their batches
        if !local_keys.is_empty() {
            let mut db = self.local_db.borrow_mut();
            for (idx, key) in local_keys {
                let val = db.get(&key);
                descriptor.write_result(idx, val);
            }
        }

        // Wait for all remote shards to complete their writes
        descriptor
            .wait_completed(crate::mailbox::cross_shard_spin(), &notify_rx)
            .await;

        let recycled = descriptor.take_recycled_keys();
        self.mget_batch_pool.borrow_mut().push(recycled);
        self.release_notify_channel(notify_tx, notify_rx);

        let results = descriptor.into_results_prefix(total_keys);
        self.release_mget_descriptor(descriptor);
        results
    }

    /// Dispatch phase of a cross-shard MGET.
    ///
    /// Buckets the keys per shard, fires the `ScatterMget` messages and serves the
    /// local keys, all **without awaiting** the remote shards. Returns `None` when
    /// the command was fully satisfied inline (single shard, or every key owned by
    /// this shard), in which case the RESP reply is already written into `out`.
    ///
    /// Handing back an in-flight handle instead of blocking lets a pipelined batch
    /// put several MGETs on the wire before paying a single round-trip stall.
    pub async fn begin_mget_resp(
        &self,
        keys: Vec<Bytes>,
        out: &mut Vec<u8>,
    ) -> Option<MgetInFlight> {
        if keys.is_empty() {
            crate::connection::write_resp_array_header(out, 0);
            return None;
        }

        let total_keys = keys.len();

        if self.num_shards <= 1 {
            out.reserve(total_keys * 32 + 16);
            crate::connection::write_resp_array_header(out, total_keys);
            for key in keys {
                if let Some(v) = self.get_local_direct(&key).await {
                    crate::connection::write_resp_bulk(out, &v);
                } else {
                    crate::connection::write_resp_null(out);
                }
            }
            return None;
        }

        let mut remote_batches = self
            .mget_batch_pool
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| (0..self.num_shards).map(|_| Vec::new()).collect());
        let mut local_keys = Vec::with_capacity(keys.len().min(16));
        let mut has_remote = false;
        let mut num_remote_shards = 0;

        for (idx, key) in keys.into_iter().enumerate() {
            let (target, key_hash) = self.target_shard_and_hash(key.as_ref());
            if target == self.shard_id {
                local_keys.push((idx, key, key_hash));
            } else {
                has_remote = true;
                if remote_batches[target].is_empty() {
                    num_remote_shards += 1;
                }
                remote_batches[target].push((idx, key));
            }
        }

        // Fast path: all keys are local - 0 channel operations
        if !has_remote {
            out.reserve(total_keys * 32 + 16);
            crate::connection::write_resp_array_header(out, total_keys);
            {
                let mut db = self.local_db.borrow_mut();
                for (_, key, key_hash) in local_keys {
                    if let Some(v) = db.get_with_hash(key.as_ref(), key_hash) {
                        crate::connection::write_resp_bulk(out, &v);
                    } else {
                        crate::connection::write_resp_null(out);
                    }
                }
            }
            self.mget_batch_pool.borrow_mut().push(remote_batches);
            return None;
        }

        let (notify_tx, notify_rx) = self.acquire_notify_channel();
        let descriptor =
            self.acquire_mget_descriptor(total_keys, num_remote_shards, notify_tx.clone());

        for (target_shard, batch) in remote_batches.iter_mut().enumerate().take(self.num_shards) {
            let items = std::mem::take(batch);
            if !items.is_empty() {
                let msg = ShardMessage::ScatterMget {
                    shard_id: target_shard,
                    keys: items,
                    descriptor: descriptor.clone(),
                    no_touch: crate::connection::CLIENT_NO_TOUCH.get(),
                };
                if self.senders[target_shard].send(msg).is_err() {
                    descriptor.finish_shard();
                }
            }
        }

        // Execute local keys CONCURRENTLY while remote shards process their batches
        if !local_keys.is_empty() {
            let mut db = self.local_db.borrow_mut();
            for (idx, key, key_hash) in local_keys {
                let val = db.get_with_hash(key.as_ref(), key_hash);
                descriptor.write_result(idx, val);
            }
        }

        Some(MgetInFlight {
            descriptor,
            notify_tx,
            notify_rx,
            total_keys,
        })
    }

    /// Completion phase of a cross-shard MGET: wait for every shard to publish its
    /// slots, then serialize the gathered values into `out`.
    pub async fn finish_mget_resp(&self, inflight: MgetInFlight, out: &mut Vec<u8>) {
        let MgetInFlight {
            descriptor,
            notify_tx,
            notify_rx,
            total_keys,
        } = inflight;

        // Wait for all remote shards to complete their writes
        descriptor
            .wait_completed(crate::mailbox::cross_shard_spin(), &notify_rx)
            .await;

        let recycled = descriptor.take_recycled_keys();
        self.mget_batch_pool.borrow_mut().push(recycled);
        self.release_notify_channel(notify_tx, notify_rx);

        out.reserve(total_keys * 32 + 16);
        crate::connection::write_resp_array_header(out, total_keys);
        // SAFETY: `wait_completed` observed DESC_COMPLETED (Acquire) after every
        // remote shard's `finish_shard`, so all result writes are visible and no
        // shard writes the slots anymore; `results[i]` is bounds-checked.
        unsafe {
            for i in 0..total_keys {
                let slot = (*descriptor.results[i].get()).take();
                match slot {
                    Some(ref v) => crate::connection::write_resp_bulk(out, v),
                    None => crate::connection::write_resp_null(out),
                }
            }
        }
        self.release_mget_descriptor(descriptor);
    }

    /// MGET without the cross-shard consistency check (inside EXEC, whose
    /// locks already keep cross-shard writers out, or where it doesn't
    /// matter). See [`Router::write_mget_resp_atomic`].
    pub async fn write_mget_resp(&self, keys: Vec<Bytes>, out: &mut Vec<u8>) {
        if let Some(inflight) = self.begin_mget_resp(keys, out).await {
            self.finish_mget_resp(inflight, out).await;
        }
    }

    /// MGET, atomic against cross-shard writes: keys on several shards are
    /// read again if a cross-shard write overlapped the read (see
    /// [`XShardWriteGuard`]), finally under the shards' VLL locks.
    ///
    /// Not for a command inside EXEC: the transaction holds those locks.
    pub async fn write_mget_resp_atomic(&self, keys: Vec<Bytes>, out: &mut Vec<u8>) {
        let first = keys.first().map(|k| self.target_shard(k));
        if self.num_shards <= 1
            || keys
                .iter()
                .skip(1)
                .all(|k| Some(self.target_shard(k)) == first)
        {
            // One shard: its reads all run in one step.
            if let Some(inflight) = self.begin_mget_resp(keys, out).await {
                self.finish_mget_resp(inflight, out).await;
            }
            return;
        }
        let mut retry_keys = self.mget_keys_pool.borrow_mut().pop().unwrap_or_default();
        retry_keys.clear();
        retry_keys.extend(keys.iter().cloned());
        let start = out.len();
        let mut keys = Some(keys);
        for attempt_idx in 0..XSHARD_READ_ATTEMPTS {
            let Some(snap) = XShardKeyReadSnap::begin(&retry_keys) else {
                if attempt_idx + 1 < XSHARD_READ_ATTEMPTS {
                    crate::mailbox::yield_now().await;
                    continue;
                }
                break;
            };
            let attempt = keys.take().unwrap_or_else(|| retry_keys.clone());
            if let Some(inflight) = self.begin_mget_resp(attempt, out).await {
                self.finish_mget_resp(inflight, out).await;
            }
            if snap.is_consistent() {
                self.mget_keys_pool.borrow_mut().push(retry_keys);
                return;
            }
            out.truncate(start);
        }
        // Contended: read under the shards' VLL locks, once no lock-free
        // MSET runs (later ones take the locks too while this waits).
        let mut shards: SmallVec<[usize; 8]> =
            retry_keys.iter().map(|k| self.target_shard(k)).collect();
        shards.sort_unstable();
        shards.dedup();
        let _locked_read = XShardLockedRead::begin().await;
        let tx_id = next_tx_id();
        self.acquire_tx_locks(&shards, tx_id).await;
        let _locks = TxLocksGuard {
            router: self,
            shards,
            tx_id,
        };
        let attempt = retry_keys.clone();
        self.mget_keys_pool.borrow_mut().push(retry_keys);
        if let Some(inflight) = self.begin_mget_resp(attempt, out).await {
            self.finish_mget_resp(inflight, out).await;
        }
    }

    /// Dispatch phase of a cross-shard MSET. See [`Router::begin_mget_resp`].
    ///
    /// Applies the locally-owned pairs and fires `ScatterMset` to the other shards
    /// without awaiting. Returns `None` when no remote shard is involved.
    pub fn begin_mset(&self, pairs: Vec<(Bytes, Bytes)>) -> Option<MsetInFlight> {
        if pairs.is_empty() {
            return None;
        }

        if self.num_shards <= 1 {
            {
                let mut db = self.local_db.borrow_mut();
                for (k, v) in &pairs {
                    db.set(k.clone(), v.clone(), None);
                }
            }
            self.log_mutation(|| crate::resp::Command::Mset(pairs));
            self.check_auto_tier_after_write();
            return None;
        }

        let mut remote_batches = self
            .mset_batch_pool
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| (0..self.num_shards).map(|_| Vec::new()).collect());
        let mut local_batch = Vec::with_capacity(pairs.len().min(16));
        let mut has_remote = false;
        let mut num_remote_shards = 0;

        for (k, v) in pairs {
            let target = self.target_shard(&k);
            if target == self.shard_id {
                local_batch.push((k, v));
            } else {
                has_remote = true;
                if remote_batches[target].is_empty() {
                    num_remote_shards += 1;
                }
                remote_batches[target].push((k, v));
            }
        }

        // Fast path: all pairs are local
        if !has_remote {
            if !local_batch.is_empty() {
                self.log_mutation(|| crate::resp::Command::Mset(local_batch.clone()));
                {
                    let mut db = self.local_db.borrow_mut();
                    for (k, v) in local_batch {
                        crate::shard::before_write(&db, &k);
                        db.set(k, v, None);
                    }
                }
                self.check_auto_tier_after_write();
            }
            self.mset_batch_pool.borrow_mut().push(remote_batches);
            return None;
        }

        let (notify_tx, notify_rx) = self.acquire_notify_channel();
        let descriptor = self.acquire_mset_descriptor(num_remote_shards, notify_tx.clone());

        for (target_shard, batch) in remote_batches.iter_mut().enumerate().take(self.num_shards) {
            let items = std::mem::take(batch);
            if !items.is_empty() {
                let msg = ShardMessage::ScatterMset {
                    shard_id: target_shard,
                    pairs: items,
                    descriptor: descriptor.clone(),
                };
                if self.senders[target_shard].send(msg).is_err() {
                    descriptor.finish_shard();
                }
            }
        }

        // Execute local batch CONCURRENTLY while remote shards process their batches
        if !local_batch.is_empty() {
            self.log_mutation(|| crate::resp::Command::Mset(local_batch.clone()));
            {
                let mut db = self.local_db.borrow_mut();
                for (k, v) in local_batch {
                    crate::shard::before_write(&db, &k);
                    db.set(k, v, None);
                }
            }
            self.check_auto_tier_after_write();
        }

        Some(MsetInFlight {
            descriptor,
            notify_tx,
            notify_rx,
        })
    }

    /// Completion phase of a cross-shard MSET: wait until every shard applied its slice.
    pub async fn finish_mset(&self, inflight: MsetInFlight) {
        let MsetInFlight {
            descriptor,
            notify_tx,
            notify_rx,
        } = inflight;

        descriptor
            .wait_completed(crate::mailbox::cross_shard_spin(), &notify_rx)
            .await;

        let recycled = descriptor.take_recycled_pairs();
        self.mset_batch_pool.borrow_mut().push(recycled);
        self.release_notify_channel(notify_tx, notify_rx);
        self.release_mset_descriptor(descriptor);
    }

    /// MSET without taking locks (inside EXEC, which holds them). See
    /// [`Router::mset_atomic`].
    pub async fn mset(&self, pairs: Vec<(Bytes, Bytes)>) {
        if let Some(inflight) = self.begin_mset(pairs) {
            self.finish_mset(inflight).await;
        }
    }

    /// MSET, atomic toward readers across shards: pairs on several shards
    /// are written as a cross-shard write for MGET's consistency check (see
    /// [`XShardWriteGuard`]), without locks unless an MGET reads under them.
    /// Two concurrent cross-shard MSETs of the same keys aren't ordered
    /// against each other.
    ///
    /// Not for a command inside EXEC: the transaction holds those locks.
    pub async fn mset_atomic(&self, pairs: Vec<(Bytes, Bytes)>) {
        let first = pairs.first().map(|(k, _)| self.target_shard(k));
        if self.num_shards <= 1
            || pairs
                .iter()
                .skip(1)
                .all(|(k, _)| Some(self.target_shard(k)) == first)
        {
            if let Some(inflight) = self.begin_mset(pairs) {
                self.finish_mset(inflight).await;
            }
            return;
        }
        if let Some(_write) = XShardKeyWriteGuard::lock_free_for_pairs(self.shard_id, &pairs) {
            if let Some(inflight) = self.begin_mset(pairs) {
                self.finish_mset(inflight).await;
            }
            return;
        }
        // An MGET reads under the locks: take them too.
        let mut shards: SmallVec<[usize; 8]> =
            pairs.iter().map(|(k, _)| self.target_shard(k)).collect();
        shards.sort_unstable();
        shards.dedup();
        let tx_id = next_tx_id();
        self.acquire_tx_locks(&shards, tx_id).await;
        let _locks = TxLocksGuard {
            router: self,
            shards,
            tx_id,
        };
        let _write = XShardWriteGuard::locked();
        if let Some(inflight) = self.begin_mset(pairs) {
            self.finish_mset(inflight).await;
        }
    }

    pub async fn json_mget(&self, keys: Vec<Bytes>, path: &str) -> Vec<Option<String>> {
        if keys.is_empty() {
            return Vec::new();
        }

        let total_keys = keys.len();

        if self.num_shards <= 1 {
            let db = self.local_db.borrow();
            let mut results = Vec::with_capacity(total_keys);
            for key in keys {
                results.push(db.json_store.json_get(&key, &[path]));
            }
            return results;
        }

        let mut local_keys = Vec::with_capacity(total_keys.min(16));
        let mut remote_batches: Vec<Vec<(usize, Bytes)>> =
            (0..self.num_shards).map(|_| Vec::new()).collect();
        let mut has_remote = false;

        for (idx, key) in keys.into_iter().enumerate() {
            let target = self.target_shard(&key);
            if target == self.shard_id {
                local_keys.push((idx, key));
            } else {
                has_remote = true;
                remote_batches[target].push((idx, key));
            }
        }

        let mut results: Vec<Option<String>> = (0..total_keys).map(|_| None).collect();

        // 1. Evaluate all local keys directly in-place
        {
            let db = self.local_db.borrow();
            for (idx, key) in local_keys {
                results[idx] = db.json_store.json_get(&key, &[path]);
            }
        }

        if !has_remote {
            return results;
        }

        // 2. Dispatch batched requests to remote shards concurrently
        let mut responders = Vec::new();
        for (target_shard, shard_keys) in remote_batches.into_iter().enumerate() {
            if !shard_keys.is_empty() {
                let (tx, rx) = flume::bounded(1);
                if self.senders[target_shard]
                    .send(ShardMessage::JsonMget {
                        keys: shard_keys,
                        path: path.to_string(),
                        responder: tx,
                    })
                    .is_ok()
                {
                    responders.push(rx);
                }
            }
        }

        // 3. Concurrently await all remote responses in parallel
        for rx in responders {
            if let Ok(shard_results) = rx.recv_async().await {
                for (idx, val) in shard_results {
                    results[idx] = val;
                }
            }
        }

        results
    }

    pub async fn del(&self, key: Bytes) -> bool {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            self.del_local(key)
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::Del {
                db: crate::connection::CURRENT_DB.get(),
                key,
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    /// Deletes a key owned by this shard, with the usual side effects
    /// (keyspace events, AOF/replication).
    pub fn del_local(&self, key: Bytes) -> bool {
        let mut db = self.local_db.borrow_mut();
        crate::shard::before_write(&db, &key);
        let deleted = db.del(&key);
        if deleted {
            db.delete_document_local(&String::from_utf8_lossy(&key));
            crate::connection::notify_keyspace_event_sync(
                self,
                crate::connection::NOTIFY_GENERIC,
                "del",
                &key,
            );
            crate::connection::notify_stream_or_defer(&mut db, &key);
            self.log_mutation(|| Command::Del(smallvec![key]));
        }
        deleted
    }

    /// Deletes `key` only if its DUMP is still `payload`, i.e. nothing
    /// changed it since it was dumped. The check and the delete run on the
    /// owning shard in one step.
    pub async fn del_if_unchanged(&self, key: Bytes, payload: Bytes) -> bool {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            self.del_if_unchanged_local(key, &payload)
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::DelIfUnchanged {
                db: crate::connection::CURRENT_DB.get(),
                key,
                payload,
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub fn del_if_unchanged_local(&self, key: Bytes, payload: &[u8]) -> bool {
        let unchanged = self.local_db.borrow_mut().dump(&key).as_deref() == Some(payload);
        unchanged && self.del_local(key)
    }

    pub async fn del_keys(&self, mut keys: Vec<Bytes>) -> usize {
        if keys.is_empty() {
            return 0;
        }

        if keys.len() == 1 {
            return usize::from(self.del(keys.swap_remove(0)).await);
        }

        if self.num_shards <= 1 {
            let mut count = 0;
            let mut deleted_keys = Vec::with_capacity(keys.len());
            {
                let mut db = self.local_db.borrow_mut();
                for k in keys {
                    if db.del(&k) {
                        count += 1;
                        crate::connection::notify_keyspace_event_sync(
                            self,
                            crate::connection::NOTIFY_GENERIC,
                            "del",
                            &k,
                        );
                        crate::connection::notify_stream_or_defer(&mut db, &k);
                        deleted_keys.push(k);
                    }
                }
            }
            if count > 0 {
                self.log_mutation(|| Command::Del(SmallVec::from_vec(deleted_keys)));
            }
            return count;
        }

        let mut local_keys = Vec::with_capacity(keys.len().min(16));
        let mut remote_batches: Vec<Vec<Bytes>> =
            (0..self.num_shards).map(|_| Vec::new()).collect();
        let mut has_remote = false;

        for key in keys {
            let target = self.target_shard(&key);
            if target == self.shard_id {
                local_keys.push(key);
            } else {
                has_remote = true;
                remote_batches[target].push(key);
            }
        }

        // 1. Delete all local keys directly in-place
        let mut total_deleted = 0;
        if !local_keys.is_empty() {
            let mut deleted_local = Vec::with_capacity(local_keys.len());
            {
                let mut db = self.local_db.borrow_mut();
                for k in local_keys {
                    if db.del(&k) {
                        total_deleted += 1;
                        crate::connection::notify_keyspace_event_sync(
                            self,
                            crate::connection::NOTIFY_GENERIC,
                            "del",
                            &k,
                        );
                        crate::connection::notify_stream_or_defer(&mut db, &k);
                        deleted_local.push(k);
                    }
                }
            }
            if !deleted_local.is_empty() {
                self.log_mutation(|| Command::Del(SmallVec::from_vec(deleted_local)));
            }
        }

        if !has_remote {
            return total_deleted;
        }

        // 2. Dispatch batched requests to remote shards concurrently in parallel
        let cur_db = crate::connection::CURRENT_DB.get();
        let mut responders = Vec::new();
        for (target_shard, shard_keys) in remote_batches.into_iter().enumerate() {
            if !shard_keys.is_empty() {
                let (tx, rx) = self.acquire_pubsub_responder();
                if self.senders[target_shard]
                    .send(ShardMessage::DelKeys {
                        db: cur_db,
                        keys: shard_keys,
                        responder: tx.clone(),
                    })
                    .is_ok()
                {
                    responders.push((tx, rx));
                } else {
                    self.release_pubsub_responder(tx, rx);
                }
            }
        }

        // 3. Concurrently await all remote responses in parallel
        for (tx, rx) in responders {
            if let Ok(shard_deleted) = rx.recv_async().await {
                total_deleted += shard_deleted;
            }
            self.release_pubsub_responder(tx, rx);
        }

        total_deleted
    }

    /// Every shard's [`crate::table::MemoryBreakdown`], summed (for
    /// `MEMORY STATS` / `MEMORY DOCTOR`).
    pub async fn memory_breakdown(&self) -> crate::table::MemoryBreakdown {
        let mut total = self.local_db.borrow().memory_breakdown();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid == self.shard_id {
                continue;
            }
            let (tx, rx) = flume::bounded(1);
            if sender
                .send(ShardMessage::MemoryBreakdown { responder: tx })
                .is_ok()
                && let Ok(b) = rx.recv_async().await
            {
                total += b;
            }
        }
        total
    }

    pub async fn active_defrag(&self) -> usize {
        let mut total_freed = self.local_db.borrow_mut().active_defrag();
        let mut responders = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_pubsub_responder();
                if sender
                    .send(ShardMessage::ActiveDefrag {
                        responder: tx.clone(),
                    })
                    .is_ok()
                {
                    responders.push((tx, rx));
                } else {
                    self.release_pubsub_responder(tx, rx);
                }
            }
        }
        for (tx, rx) in responders {
            if let Ok(freed) = rx.recv_async().await {
                total_freed += freed;
            }
            self.release_pubsub_responder(tx, rx);
        }
        total_freed
    }

    pub async fn exists(&self, key: Bytes) -> bool {
        let (target, hash) = self.target_shard_and_hash(&key);
        if target == self.shard_id {
            self.local_db.borrow_mut().exists_with_hash(&key, hash)
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::Exists {
                db: crate::connection::CURRENT_DB.get(),
                key,
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub async fn incr_by(
        &self,
        key: Bytes,
        delta: i64,
        name: crate::resp::IncrName,
    ) -> Result<i64, String> {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            let res = self.local_db.borrow_mut().incr_by(key.clone(), delta);
            if res.is_ok() {
                self.log_mutation(|| Command::IncrBy(key, delta, name));
            }
            res
        } else {
            let (tx, rx) = self.acquire_incr_responder();
            let msg = ShardMessage::IncrBy {
                db: crate::connection::CURRENT_DB.get(),
                key,
                delta,
                name,
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async()
                    .await
                    .unwrap_or_else(|_| Err("shard disconnected".to_string()))
            } else {
                Err("failed to route to shard".to_string())
            };
            self.release_incr_responder(tx, rx);
            res
        }
    }

    pub async fn expire(
        &self,
        key: Bytes,
        duration: Duration,
        opts: crate::resp::ExpireOptions,
    ) -> bool {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            let res = self.local_db.borrow_mut().expire(&key, duration, opts);
            if res {
                self.log_mutation(|| Command::Expire {
                    key,
                    duration,
                    opts,
                });
            }
            res
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::Expire {
                db: crate::connection::CURRENT_DB.get(),
                key,
                duration,
                opts,
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub async fn persist(&self, key: Bytes) -> bool {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            let res = self.local_db.borrow_mut().persist(&key);
            if res {
                self.log_mutation(|| Command::Persist(key));
            }
            res
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::Persist {
                db: crate::connection::CURRENT_DB.get(),
                key,
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    /// Makes every shard's AOF durable: everything appended before the call
    /// is written and fsynced when it returns (see `AofWriter::sync_durable`).
    /// Before replying to a write batch under `appendfsync everysec`/`no`:
    /// waits until every shard's AOF bytes appended so far are in the kernel.
    /// This shard's it writes itself; other shards write theirs when their
    /// mailbox runs empty, right after the requests that appended them, so
    /// usually a few yields suffice. A shard still behind after ~50 us (busy
    /// with a long command, or bytes appended by its own cron) is asked
    /// with a message. (`progress` is [`crate::aof::aof_progress_all`].)
    pub async fn write_aof_through(&self, progress: &[std::sync::Arc<crate::aof::AofProgress>]) {
        use std::sync::atomic::Ordering::Acquire;
        let mut targets: smallvec::SmallVec<[(usize, u64); 8]> = smallvec::SmallVec::new();
        for (sid, p) in progress.iter().enumerate() {
            let appended = p.appended.load(Acquire);
            if p.written.load(Acquire) < appended {
                if sid == self.shard_id {
                    if let Some(aof) = &self.aof() {
                        let _ = crate::aof::AofWriter::write_through(aof).await;
                    }
                } else {
                    targets.push((sid, appended));
                }
            }
        }
        if targets.is_empty() {
            return;
        }
        let start = std::time::Instant::now();
        loop {
            targets.retain(|&mut (sid, t)| progress[sid].written.load(Acquire) < t);
            if targets.is_empty() {
                return;
            }
            if start.elapsed() > std::time::Duration::from_micros(50) {
                break;
            }
            crate::mailbox::yield_now().await;
        }
        let mut waits: smallvec::SmallVec<[_; 8]> = smallvec::SmallVec::new();
        for &(sid, _) in &targets {
            if let Some(sender) = self.senders.get(sid) {
                let (tx, rx) = self.acquire_notify_channel();
                if sender
                    .send(ShardMessage::WriteAof {
                        responder: tx.clone(),
                    })
                    .is_ok()
                {
                    waits.push((tx, rx));
                } else {
                    self.release_notify_channel(tx, rx);
                }
            }
        }
        for (tx, rx) in waits {
            let _ = rx.recv_async().await;
            self.release_notify_channel(tx, rx);
        }
    }

    pub async fn sync_aof(&self) {
        if self.aof().is_none() {
            return;
        }
        let mut responders = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                let msg = ShardMessage::SyncAof {
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok() {
                    responders.push((tx, rx));
                } else {
                    self.release_notify_channel(tx, rx);
                }
            }
        }
        // The local fsync overlaps the remote ones.
        if let Some(aof) = &self.aof() {
            let _ = crate::aof::AofWriter::sync_durable(aof).await;
        }
        for (tx, rx) in responders {
            let _ = rx.recv_async().await;
            self.release_notify_channel(tx, rx);
        }
    }

    pub async fn ttl(&self, key: Bytes, in_millis: bool) -> i64 {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            self.local_db.borrow_mut().ttl(&key, in_millis)
        } else {
            let (tx, rx) = self.acquire_i64_responder();
            let msg = ShardMessage::Ttl {
                db: crate::connection::CURRENT_DB.get(),
                key,
                in_millis,
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(-2)
            } else {
                -2
            };
            self.release_i64_responder(tx, rx);
            res
        }
    }

    pub async fn count_keys_in_slot(&self, slot: u16) -> usize {
        if self.cluster_enabled || crate::cluster::has_active_cluster(self.base_port) {
            let target = self.target_shard_for_slot(slot);
            if target == self.shard_id {
                self.local_db.borrow_mut().count_keys_in_slot(slot)
            } else {
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::CountKeysInSlot {
                    slot,
                    responder: tx.clone(),
                };
                let res = if self.senders[target].send(msg).is_ok() {
                    rx.recv_async().await.unwrap_or(0)
                } else {
                    0
                };
                self.release_pubsub_responder(tx, rx);
                res
            }
        } else {
            let mut total = self.local_db.borrow_mut().count_keys_in_slot(slot);
            for s in 0..self.num_shards {
                if s == self.shard_id {
                    continue;
                }
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::CountKeysInSlot {
                    slot,
                    responder: tx.clone(),
                };
                if self.senders[s].send(msg).is_ok() {
                    total += rx.recv_async().await.unwrap_or(0);
                }
                self.release_pubsub_responder(tx, rx);
            }
            total
        }
    }

    pub async fn get_keys_in_slot(&self, slot: u16, count: usize) -> Vec<Bytes> {
        if self.cluster_enabled || crate::cluster::has_active_cluster(self.base_port) {
            let target = self.target_shard_for_slot(slot);
            if target == self.shard_id {
                self.local_db.borrow_mut().get_keys_in_slot(slot, count)
            } else {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::GetKeysInSlot {
                    slot,
                    count,
                    responder: tx,
                };
                if self.senders[target].send(msg).is_ok() {
                    rx.recv_async().await.unwrap_or_default()
                } else {
                    Vec::new()
                }
            }
        } else {
            let mut results = self.local_db.borrow_mut().get_keys_in_slot(slot, count);
            for s in 0..self.num_shards {
                if results.len() >= count {
                    break;
                }
                if s == self.shard_id {
                    continue;
                }
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::GetKeysInSlot {
                    slot,
                    count: count - results.len(),
                    responder: tx,
                };
                if self.senders[s].send(msg).is_ok()
                    && let Ok(batch) = rx.recv_async().await
                {
                    results.extend(batch);
                }
            }
            results
        }
    }

    pub async fn flush_slots(&self, ranges: &[(u16, u16)]) -> usize {
        let mut total = 0;
        for s in 0..self.num_shards {
            if s == self.shard_id {
                total += self.local_db.borrow_mut().flush_slots(ranges);
            } else {
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::FlushSlots {
                    ranges: ranges.to_vec(),
                    responder: tx.clone(),
                };
                if self.senders[s].send(msg).is_ok() {
                    total += rx.recv_async().await.unwrap_or(0);
                }
                self.release_pubsub_responder(tx, rx);
            }
        }
        total
    }

    pub async fn stick(&self, keys: &[Bytes]) -> usize {
        let mut count = 0;
        for key in keys {
            let target = self.target_shard(key);
            if target == self.shard_id {
                if self.local_db.borrow_mut().stick(key.clone()) {
                    count += 1;
                }
            } else {
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::Stick {
                    keys: vec![key.clone()],
                    responder: tx.clone(),
                };
                if self.senders[target].send(msg).is_ok() {
                    count += rx.recv_async().await.unwrap_or(0);
                }
                self.release_pubsub_responder(tx, rx);
            }
        }
        count
    }

    pub async fn unstick(&self, keys: &[Bytes]) -> usize {
        let mut count = 0;
        for key in keys {
            let target = self.target_shard(key);
            if target == self.shard_id {
                if self.local_db.borrow_mut().unstick(key) {
                    count += 1;
                }
            } else {
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::Unstick {
                    keys: vec![key.clone()],
                    responder: tx.clone(),
                };
                if self.senders[target].send(msg).is_ok() {
                    count += rx.recv_async().await.unwrap_or(0);
                }
                self.release_pubsub_responder(tx, rx);
            }
        }
        count
    }

    pub async fn is_sticky(&self, key: &Bytes) -> bool {
        let target = self.target_shard(key);
        if target == self.shard_id {
            self.local_db.borrow().is_sticky(key)
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::IsSticky {
                key: key.clone(),
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub async fn delex(&self, key: Bytes, condition: Option<(String, Bytes)>) -> bool {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            let mut db = self.local_db.borrow_mut();
            let should_del = match condition {
                None => db.exists(&key),
                Some((op, expected)) => {
                    if let Some(val) = db.get(&key) {
                        match op.to_uppercase().as_str() {
                            "IFEQ" => val == expected,
                            "IFNE" => val != expected,
                            "IFDEQ" => {
                                crate::table::compute_digest(&val)
                                    == String::from_utf8_lossy(&expected)
                            }
                            "IFDNE" => {
                                crate::table::compute_digest(&val)
                                    != String::from_utf8_lossy(&expected)
                            }
                            "IFGT" => val > expected,
                            "IFLT" => val < expected,
                            _ => false,
                        }
                    } else {
                        false
                    }
                }
            };
            if should_del { db.del(&key) } else { false }
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::Delex {
                db: crate::connection::CURRENT_DB.get(),
                key,
                condition: condition.map(Box::new),
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub async fn client_list(
        &self,
        local_registry: &RefCell<hashbrown::HashMap<u64, crate::connection::ClientInfo>>,
        filter_ids: &[u64],
    ) -> String {
        let mut out = self.local_client_list(local_registry, filter_ids);
        for (shard_id, sender) in self.senders.iter().enumerate() {
            if shard_id != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::ClientList {
                    filter_ids: filter_ids.to_vec(),
                    responder: tx,
                };
                if sender.send(msg).is_ok()
                    && let Ok(peer_list) = rx.recv_async().await
                {
                    out.push_str(&peer_list);
                }
            }
        }
        out
    }

    /// CLIENT LIST from a script, which cannot await: blocks this shard
    /// thread for the other shards' lists. A shard that does not answer
    /// within a second (say, one running its own script that asks this
    /// shard the same) is left out rather than deadlocking both.
    pub fn client_list_blocking(
        &self,
        local_registry: &RefCell<hashbrown::HashMap<u64, crate::connection::ClientInfo>>,
        filter_ids: &[u64],
    ) -> String {
        let mut out = self.local_client_list(local_registry, filter_ids);
        for (shard_id, sender) in self.senders.iter().enumerate() {
            if shard_id != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::ClientList {
                    filter_ids: filter_ids.to_vec(),
                    responder: tx,
                };
                if sender.send(msg).is_ok()
                    && let Ok(peer_list) = rx.recv_timeout(std::time::Duration::from_secs(1))
                {
                    out.push_str(&peer_list);
                }
            }
        }
        out
    }

    /// CLIENT LIST lines for this shard's own connections.
    fn local_client_list(
        &self,
        local_registry: &RefCell<hashbrown::HashMap<u64, crate::connection::ClientInfo>>,
        filter_ids: &[u64],
    ) -> String {
        let mut out = String::new();
        let now = std::time::Instant::now();
        for client in local_registry.borrow().values() {
            if client.stats.killed.load(atomic::Ordering::Relaxed) {
                continue;
            }
            if !filter_ids.is_empty() && !filter_ids.contains(&client.id) {
                continue;
            }
            out.push_str(&crate::connection::format_client_line(
                client,
                self.port,
                &self.pubsub.borrow(),
                now,
            ));
        }
        out
    }

    /// After ACL SETUSER / ACL LOAD: every shard disconnects its clients
    /// subscribed to a channel their user may no longer access (each shard
    /// holds its own connections' subscriptions). Returns whether
    /// `self_id`, the client that ran the ACL command, is to be closed.
    pub async fn kill_revoked_subscribers(&self, self_id: u64) -> bool {
        for (shard_id, sender) in self.senders.iter().enumerate() {
            if shard_id != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                let msg = ShardMessage::KillRevokedSubscribers {
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok() {
                    let _ = rx.recv_async().await;
                }
                self.release_notify_channel(tx, rx);
            }
        }
        crate::connection::kill_revoked_subscribers(
            self.port,
            &mut self.pubsub.borrow_mut(),
            Some((self.shard_id, &self.presence_table)),
            self_id,
        )
    }

    pub async fn reset_command_stats(&self) {
        // The other shards first: one of them flushes its buffered counts
        // into CMD_STATS when a connection closes, so clearing CMD_STATS
        // before they reset let pre-reset counts reappear after it.
        for (shard_id, sender) in self.senders.iter().enumerate() {
            if shard_id != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                let msg = ShardMessage::ResetCommandStats {
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok() {
                    let _ = rx.recv_async().await;
                }
                self.release_notify_channel(tx, rx);
            }
        }
        crate::connection::reset_local_cmd_stats();
        crate::connection::CMD_STATS.write().clear();
    }

    pub async fn flush_all_command_stats(&self) {
        crate::connection::flush_local_cmd_stats();
        for (shard_id, sender) in self.senders.iter().enumerate() {
            if shard_id != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                let msg = ShardMessage::FlushCommandStats {
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok() {
                    let _ = rx.recv_async().await;
                }
                self.release_notify_channel(tx, rx);
            }
        }
    }

    /// Runs a script command (EVAL/EVALSHA/FCALL) on shard `target`, which
    /// owns its keys, and returns the reply. Unlike [`Self::execute_remote`]
    /// the script runs in a task there, so it can yield past
    /// `busy-reply-threshold` (that shard then answers -BUSY and SCRIPT
    /// KILL instead of freezing).
    pub async fn run_script_remote(&self, target: usize, cmd: Command) -> Vec<u8> {
        let (tx, rx) = flume::bounded(1);
        let msg = ShardMessage::RunScript {
            db: crate::connection::CURRENT_DB.get(),
            cmd: Box::new(cmd),
            is_resp3: crate::connection::CURRENT_CLIENT_RESP3.get(),
            client_id: crate::connection::requesting_client_id(),
            responder: tx,
        };
        if self.senders[target].send(msg).is_err() {
            return errors::SHARD_ROUTING_REPLY.to_vec();
        }
        rx.recv_async()
            .await
            .unwrap_or_else(|_| errors::SHARD_ROUTING_REPLY.to_vec())
    }

    /// Acquires non-blocking VLL locks on all shards in `sorted_shards`.
    ///
    /// Fast path avoids 2PL lock convoys by never holding one shard lock while awaiting
    /// another: if the second shard is busy, we release tentatively held locks, await the
    /// contended shard, and immediately try-acquire the rest. After 4 retries we fall back
    /// to strict ascending order (`s_0 < s_1 < ... < s_m`) for guaranteed starvation freedom.
    pub async fn lock_shards_for_script(&self, sorted_shards: &[usize]) -> CrossShardScriptGuard {
        SHARD_TX_ACTIVE.fetch_add(1, Ordering::SeqCst);
        let mut guard = CrossShardScriptGuard {
            locked_shards: SmallVec::with_capacity(sorted_shards.len()),
            remote_shards: SmallVec::with_capacity(sorted_shards.len()),
            tx_locks: self.tx_locks.clone(),
        };
        // Drain any in-flight key-stripe MULTI/EXEC transactions before entering shard-locked mode.
        while any_key_tx_active() {
            crate::mailbox::yield_now().await;
        }
        // Fast path for the common 2-shard case (e.g. atomic cross-shard transfer).
        if sorted_shards.len() == 2 {
            let (s0, s1) = (sorted_shards[0], sorted_shards[1]);
            if s0 != s1
                && let (Some(l0), Some(l1)) = (guard.tx_locks.get(s0), guard.tx_locks.get(s1))
            {
                let mut wait_first = None;
                for _ in 0..4 {
                    if let Some(w) = wait_first.take() {
                        if w == s0 {
                            l0.acquire().await;
                            if l1.try_acquire() {
                                guard.locked_shards.push(s0);
                                guard.locked_shards.push(s1);
                                if s0 != self.shard_id {
                                    guard.remote_shards.push(s0);
                                }
                                if s1 != self.shard_id {
                                    guard.remote_shards.push(s1);
                                }
                                return guard;
                            }
                            l0.release();
                            wait_first = Some(s1);
                        } else {
                            l1.acquire().await;
                            if l0.try_acquire() {
                                guard.locked_shards.push(s0);
                                guard.locked_shards.push(s1);
                                if s0 != self.shard_id {
                                    guard.remote_shards.push(s0);
                                }
                                if s1 != self.shard_id {
                                    guard.remote_shards.push(s1);
                                }
                                return guard;
                            }
                            l1.release();
                            wait_first = Some(s0);
                        }
                    } else if l0.try_acquire() {
                        if l1.try_acquire() {
                            guard.locked_shards.push(s0);
                            guard.locked_shards.push(s1);
                            if s0 != self.shard_id {
                                guard.remote_shards.push(s0);
                            }
                            if s1 != self.shard_id {
                                guard.remote_shards.push(s1);
                            }
                            return guard;
                        }
                        l0.release();
                        wait_first = Some(s1);
                    } else {
                        wait_first = Some(s0);
                    }
                }
            }
        }
        // Fallback (and >2 shards): strict ascending ordered acquire — deadlock & starvation free.
        for &target in sorted_shards {
            if guard.locked_shards.contains(&target) {
                continue;
            }
            if let Some(lock) = guard.tx_locks.get(target) {
                lock.acquire().await;
                guard.locked_shards.push(target);
                if target != self.shard_id {
                    guard.remote_shards.push(target);
                }
            }
        }
        guard
    }

    /// Sends a single `ScriptExec` command to a locked remote shard and spin-waits for the reply.
    #[inline]
    pub fn exec_script_on_locked_remote(&self, target: usize, cmd: Command, out: &mut Vec<u8>) {
        let (reply_tx, reply_rx) = flume::bounded(1);
        let msg = ShardMessage::ScriptExec {
            db: crate::connection::CURRENT_DB.get(),
            cmd: Box::new(cmd),
            is_resp3: crate::connection::CURRENT_CLIENT_RESP3.get(),
            auth_user: crate::connection::CURRENT_AUTH_USER.with(|u| u.borrow().clone()),
            reply_tx,
        };
        if self.senders[target].send(msg).is_ok() {
            for _ in 0..8192 {
                match reply_rx.try_recv() {
                    Ok(reply) => {
                        out.extend_from_slice(&reply);
                        return;
                    }
                    Err(flume::TryRecvError::Disconnected) => {
                        crate::connection::write_resp_err(
                            out,
                            "ERR cross-shard script remote shard unavailable",
                        );
                        return;
                    }
                    Err(flume::TryRecvError::Empty) => std::hint::spin_loop(),
                }
            }
            if let Ok(reply) = reply_rx.recv() {
                out.extend_from_slice(&reply);
                return;
            }
        }
        crate::connection::write_resp_err(out, "ERR cross-shard script remote shard unavailable");
    }

    pub async fn execute_remote(&self, target: usize, cmd: Command) -> Vec<u8> {
        let is_resp3 = crate::connection::CURRENT_CLIENT_RESP3.get();
        self.execute_remote_proto(target, cmd, is_resp3).await
    }

    /// [`Self::execute_remote`] with the reply in RESP3 or RESP2 as asked,
    /// whatever the client speaks: for callers that parse the reply.
    pub async fn execute_remote_proto(
        &self,
        target: usize,
        cmd: Command,
        is_resp3: bool,
    ) -> Vec<u8> {
        let responder = self
            .remote_responder_pool
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| std::sync::Arc::new(crate::mailbox::BatchResponder::new()));
        let mut slot = crate::shard::CompactResp::empty();
        responder.prepare(&mut slot as *mut _, 1);
        responder.make_cancellable();
        struct SingleCancelGuard<'a> {
            responder: &'a crate::mailbox::BatchResponder,
            done: bool,
        }
        impl Drop for SingleCancelGuard<'_> {
            fn drop(&mut self) {
                if !self.done && !self.responder.cancel() {
                    // Remote shard already claimed this batch; wait for it to
                    // finish writing into `slot` before `slot` is popped.
                    while self.responder.try_take().is_none() {
                        std::hint::spin_loop();
                    }
                }
            }
        }
        let h = crate::connection::cmd_primary_key(&cmd)
            .map(|k| crate::table::hash_key(k))
            .unwrap_or(0);
        let msg = ShardMessage::Batch {
            db: crate::connection::CURRENT_DB.get(),
            items: vec![(0, h, cmd)],
            responder: responder.clone(),
            is_resp3,
            client_id: crate::connection::requesting_client_id(),
            no_touch: crate::connection::CLIENT_NO_TOUCH.get(),
            defer_bcast: crate::connection::DEFER_BCAST_FLUSH.get(),
            replicate_as: None,
        };
        let res = if self.senders[target].send(msg).is_ok() {
            let mut guard = SingleCancelGuard {
                responder: &responder,
                done: false,
            };
            let mut completed = false;
            for _spin in 0..crate::mailbox::cross_shard_spin() {
                if responder.try_take().is_some() {
                    completed = true;
                    break;
                }
                std::hint::spin_loop();
            }
            if !completed {
                let _ = responder.wait_take().await;
            }
            guard.done = true;
            slot.into_vec()
        } else {
            errors::SHARD_ROUTING_REPLY.to_vec()
        };
        self.remote_responder_pool.borrow_mut().push(responder);
        res
    }

    /// Runs `cmd` on shard `target` (in place if that is this shard) and
    /// returns the reply.
    pub async fn execute_on_shard(&self, target: usize, cmd: Command) -> Vec<u8> {
        if target == self.shard_id {
            let mut out = Vec::new();
            crate::connection::execute_local_command(
                &cmd,
                &mut self.local_db.borrow_mut(),
                &mut out,
                self.aof().as_deref(),
            );
            out
        } else {
            self.execute_remote(target, cmd).await
        }
    }

    /// Splits a `CRDT.MERGE` payload into one payload per shard that owns
    /// some of its keys, so that each shard merges (and logs) only its own.
    pub fn split_crdt_payload(&self, payload: &[u8]) -> Result<Vec<(usize, Bytes)>, String> {
        let mut parts = vec![Vec::new(); self.num_shards];
        for entry in crate::crdt::decode_sync_payload(payload)? {
            entry.encode(&mut parts[self.target_shard(entry.key())]);
        }
        Ok(parts
            .into_iter()
            .enumerate()
            .filter(|(_, part)| !part.is_empty())
            .map(|(sid, part)| (sid, Bytes::from(part)))
            .collect())
    }

    /// Like [`Self::execute_remote`] for several `(shard, command)` pairs, but
    /// sends them all before waiting, so K remote shards cost one round trip
    /// instead of K. Replies are returned in input order.
    pub async fn execute_remote_many(&self, cmds: Vec<(usize, Command)>) -> Vec<Vec<u8>> {
        self.execute_remote_many_with(cmds, || {}).await
    }

    /// [`Self::execute_remote_many`] that runs `between` on this thread after
    /// every command has been sent and before waiting for the replies, so
    /// local work overlaps with the remote shards'.
    pub async fn execute_remote_many_with(
        &self,
        cmds: Vec<(usize, Command)>,
        between: impl FnOnce(),
    ) -> Vec<Vec<u8>> {
        let is_resp3 = crate::connection::CURRENT_CLIENT_RESP3.get();
        let cur_db = crate::connection::CURRENT_DB.get();
        // Remote shards write into these slots through raw pointers: the
        // boxed slice is never resized and outlives every wait below.
        let mut slots: Box<[crate::shard::CompactResp]> = (0..cmds.len())
            .map(|_| crate::shard::CompactResp::empty())
            .collect();
        let mut pending = Vec::with_capacity(cmds.len());
        for (i, (target, cmd)) in cmds.into_iter().enumerate() {
            let responder = self
                .remote_responder_pool
                .borrow_mut()
                .pop()
                .unwrap_or_else(|| std::sync::Arc::new(crate::mailbox::BatchResponder::new()));
            responder.prepare(&mut slots[i] as *mut _, 1);
            responder.make_cancellable();
            let h = crate::connection::cmd_primary_key(&cmd)
                .map(|k| crate::table::hash_key(k))
                .unwrap_or(0);
            let msg = ShardMessage::Batch {
                db: cur_db,
                items: vec![(0, h, cmd)],
                responder: responder.clone(),
                is_resp3,
                client_id: crate::connection::requesting_client_id(),
                no_touch: crate::connection::CLIENT_NO_TOUCH.get(),
                defer_bcast: crate::connection::DEFER_BCAST_FLUSH.get(),
                replicate_as: None,
            };
            let sent = self.senders[target].send(msg).is_ok();
            pending.push((responder, sent));
        }
        struct ManyCancelGuard {
            pending: Vec<(std::sync::Arc<crate::mailbox::BatchResponder>, bool)>,
            awaited: usize,
        }
        impl Drop for ManyCancelGuard {
            fn drop(&mut self) {
                for (responder, sent) in &self.pending[self.awaited..] {
                    if *sent && !responder.cancel() {
                        while responder.try_take().is_none() {
                            std::hint::spin_loop();
                        }
                    }
                }
            }
        }
        let mut guard = ManyCancelGuard {
            pending,
            awaited: 0,
        };
        between();
        for idx in 0..guard.pending.len() {
            if guard.pending[idx].1 {
                let _ = guard.pending[idx].0.wait_take().await;
            }
            guard.awaited = idx + 1;
        }
        let pending = std::mem::take(&mut guard.pending);
        guard.awaited = 0;
        let out = slots
            .into_vec()
            .into_iter()
            .zip(&pending)
            .map(|(slot, (_, sent))| {
                if *sent {
                    slot.into_vec()
                } else {
                    errors::SHARD_ROUTING_REPLY.to_vec()
                }
            })
            .collect();
        let mut pool = self.remote_responder_pool.borrow_mut();
        for (responder, sent) in pending {
            if sent {
                pool.push(responder);
            }
        }
        out
    }

    /// Splits `keys` into the ones this shard owns and one batch per other
    /// shard, keeping duplicates (EXISTS counts them).
    pub fn group_keys_by_shard(&self, keys: &[Bytes]) -> (Vec<Bytes>, Vec<(usize, Vec<Bytes>)>) {
        let mut local = Vec::new();
        let mut remote: Vec<Vec<Bytes>> = (0..self.num_shards).map(|_| Vec::new()).collect();
        for key in keys {
            let target = self.target_shard(key);
            if target == self.shard_id {
                local.push(key.clone());
            } else {
                remote[target].push(key.clone());
            }
        }
        let remote = remote
            .into_iter()
            .enumerate()
            .filter(|(_, ks)| !ks.is_empty())
            .collect();
        (local, remote)
    }

    /// Commands for every shard but this one, for fan-outs that go through
    /// [`Self::execute_remote_many`] and so cost one round trip in total.
    fn to_other_shards(&self, cmd: impl Fn() -> Command) -> Vec<(usize, Command)> {
        (0..self.num_shards)
            .filter(|&sid| sid != self.shard_id)
            .map(|sid| (sid, cmd()))
            .collect()
    }

    pub async fn dbsize(&self) -> usize {
        let mut total = self.local_db.borrow_mut().visible_dbsize();
        for res in self
            .execute_remote_many(self.to_other_shards(|| Command::Dbsize))
            .await
        {
            if let Ok(s) = std::str::from_utf8(&res)
                && let Some(num_str) = s.strip_prefix(':').and_then(|x| x.split("\r\n").next())
                && let Ok(n) = num_str.parse::<usize>()
            {
                total += n;
            }
        }
        total
    }

    /// Each shard's key count in the current DB, by shard id (for the
    /// per-shard metrics: a skewed key spread shows as one shard's count).
    pub async fn shard_dbsizes(&self) -> Vec<usize> {
        let mut sizes = Vec::with_capacity(self.num_shards);
        for s in 0..self.num_shards {
            let n = if s == self.shard_id {
                self.local_db.borrow_mut().dbsize()
            } else {
                let res = self.execute_remote(s, Command::Dbsize).await;
                std::str::from_utf8(&res)
                    .ok()
                    .and_then(|r| r.strip_prefix(':'))
                    .and_then(|r| r.trim_end().parse().ok())
                    .unwrap_or(0)
            };
            sizes.push(n);
        }
        sizes
    }

    /// Server-wide `(keys, keys with a TTL)` for the current DB.
    pub async fn keyspace_stats(&self) -> (usize, usize) {
        let (mut keys, mut expires) = {
            let mut db = self.local_db.borrow_mut();
            let k = db.dbsize();
            (k, db.table.num_expires.min(k))
        };
        for res in self
            .execute_remote_many(self.to_other_shards(|| Command::KeyspaceStats))
            .await
        {
            let mut nums = res
                .split(|&b| b == b'\n')
                .filter_map(|l| l.strip_prefix(b":"))
                .filter_map(|l| {
                    std::str::from_utf8(l)
                        .ok()?
                        .trim_end()
                        .parse::<usize>()
                        .ok()
                });
            keys += nums.next().unwrap_or(0);
            expires += nums.next().unwrap_or(0);
        }
        (keys, expires)
    }

    /// Server-wide `(keys, keys with a TTL)` per non-empty database for `INFO keyspace`.
    pub async fn keyspace_stats_by_db(
        &self,
    ) -> std::collections::BTreeMap<usize, (usize, usize, usize)> {
        let mut map = std::collections::BTreeMap::new();
        {
            let db = self.local_db.borrow();
            for (db_idx, k, exp, sub) in db.keyspace_stats_by_db() {
                let entry = map.entry(db_idx).or_insert((0, 0, 0));
                entry.0 += k;
                entry.1 += exp;
                entry.2 += sub as usize;
            }
        }
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                if sender
                    .send(ShardMessage::KeyspaceStats { responder: tx })
                    .is_ok()
                {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(stats) = rx.recv_async().await {
                for (db_idx, k, exp, sub) in stats {
                    let entry = map.entry(db_idx).or_insert((0, 0, 0));
                    entry.0 += k;
                    entry.1 += exp;
                    entry.2 += sub as usize;
                }
            }
        }
        map
    }

    /// `CLUSTER SLOT-STATS` values of every slot with any, summed over the
    /// shards: slot -> `[key-count, cpu-usec, network-bytes-in,
    /// network-bytes-out, memory-bytes]`.
    pub async fn slot_stats(&self) -> std::collections::HashMap<u16, [u64; 5]> {
        let mut all = std::collections::HashMap::new();
        let mut add = |part: &[u8]| {
            for item in part.split(|&b| b == b';') {
                let f: Vec<u64> = std::str::from_utf8(item)
                    .unwrap_or("")
                    .split(',')
                    .filter_map(|v| v.parse().ok())
                    .collect();
                if let [slot, keys, mem] = f[..]
                    && slot < NUM_SLOTS as u64
                {
                    let e: &mut [u64; 5] = all.entry(slot as u16).or_default();
                    e[0] += keys;
                    e[4] += mem;
                }
            }
        };
        add(self.local_db.borrow_mut().slot_stats_part().as_bytes());
        let cmd = || Command::Debug(vec![Bytes::from_static(DEBUG_SLOTSTATS_SHARD)]);
        for res in self.execute_remote_many(self.to_other_shards(cmd)).await {
            let body = res.strip_prefix(b"$").and_then(|r| {
                let start = r.windows(2).position(|w| w == b"\r\n")? + 2;
                r.get(start..)?.strip_suffix(b"\r\n")
            });
            if let Some(body) = body {
                add(body);
            }
        }
        // CPU and network counters are global, not per shard.
        for slot in 0..NUM_SLOTS as u16 {
            let [cpu, inb, outb] = crate::slot_stats::counters(slot);
            if cpu | inb | outb != 0 {
                let e = all.entry(slot).or_default();
                e[1] = cpu;
                e[2] = inb;
                e[3] = outb;
            }
        }
        all
    }

    /// `INFO keysizes`: every shard's histograms summed, by db then type
    /// (see [`crate::table::RudisTable::keysizes_histogram`]).
    pub async fn keysizes(&self) -> crate::shard::KeysizesByDb {
        let mut all = self.local_db.borrow().keysizes_by_db();
        let cmd = || Command::Debug(vec![Bytes::from_static(DEBUG_KEYSIZES_SHARD)]);
        for res in self.execute_remote_many(self.to_other_shards(cmd)).await {
            let body = res.strip_prefix(b"$").and_then(|r| {
                let start = r.windows(2).position(|w| w == b"\r\n")? + 2;
                r.get(start..)?.strip_suffix(b"\r\n")
            });
            if let Some(body) = body {
                crate::shard::merge_keysizes_part(&mut all, body);
            }
        }
        all
    }

    /// `DEBUG DIGEST`: XOR of every shard's key digests (see
    /// [`crate::digest`]), 20 zero bytes for an empty dataset.
    pub async fn debug_digest(&self) -> crate::digest::Digest20 {
        let mut parts = vec![crate::digest::shard_digest(&self.local_db.borrow())];
        let cmd = || Command::Debug(vec![Bytes::from_static(DEBUG_DIGEST_SHARD)]);
        for res in self.execute_remote_many(self.to_other_shards(cmd)).await {
            // A bulk string `$<len>\r\n<hex>:<count>\r\n`.
            let part = res
                .strip_prefix(b"$")
                .and_then(|r| {
                    let start = r.windows(2).position(|w| w == b"\r\n")? + 2;
                    let body = r.get(start..)?;
                    body.strip_suffix(b"\r\n")
                })
                .and_then(crate::digest::decode_shard_part);
            match part {
                Some(p) => parts.push(p),
                None => {
                    // A shard that could not answer must not make the
                    // digest look like a smaller, valid dataset.
                    let mut poisoned = crate::digest::ZERO;
                    crate::digest::mix_digest(&mut poisoned, &res);
                    parts.push((poisoned, 1));
                }
            }
        }
        crate::digest::combine_shards(parts)
    }

    /// `DEBUG DIGEST-VALUE`: per-key value digests, in `keys` order.
    pub async fn debug_digest_values(&self, keys: &[Bytes]) -> Vec<crate::digest::Digest20> {
        let mut out = vec![crate::digest::ZERO; keys.len()];
        let mut remote = Vec::new();
        let mut remote_idx = Vec::new();
        {
            let db = self.local_db.borrow();
            for (i, key) in keys.iter().enumerate() {
                let target = self.target_shard(key);
                if target == self.shard_id {
                    out[i] = crate::digest::key_value_digest(&db, key);
                } else {
                    remote.push((
                        target,
                        Command::Debug(vec![Bytes::from_static(b"digest-value"), key.clone()]),
                    ));
                    remote_idx.push(i);
                }
            }
        }
        for (res, i) in self
            .execute_remote_many(remote)
            .await
            .into_iter()
            .zip(remote_idx)
        {
            // `*1\r\n+<hex>\r\n`
            out[i] = res
                .iter()
                .position(|&b| b == b'+')
                .and_then(|p| res.get(p + 1..p + 41))
                .and_then(crate::digest::from_hex)
                .unwrap_or_else(|| {
                    let mut poisoned = crate::digest::ZERO;
                    crate::digest::mix_digest(&mut poisoned, &res);
                    poisoned
                });
        }
        out
    }

    /// `DEBUG SLEEP`: stalls every shard thread for `dur` at once, as
    /// Redis' single thread does, so no shard serves anything meanwhile.
    pub async fn debug_sleep_all(&self, dur: Duration, secs_arg: Bytes) {
        let cmd = || Command::Debug(vec![Bytes::from_static(b"sleep"), secs_arg.clone()]);
        self.execute_remote_many_with(self.to_other_shards(cmd), || std::thread::sleep(dur))
            .await;
    }

    /// `DEBUG RELOAD`: saves the RDB (unless `save` is false), then replaces
    /// the dataset with the file's contents.
    pub async fn debug_reload(&self, save: bool) -> Result<(), String> {
        if save {
            // Let an in-flight BGSAVE finish rather than fail on "in progress".
            while self.is_saving.load(Ordering::SeqCst) {
                monoio::time::sleep(Duration::from_millis(10)).await;
            }
            self.save_rdb().await?;
        }
        let path = self.db_dir.join(crate::config::dbfilename(self.base_port));
        let data = std::fs::read(&path).map_err(|e| format!("{}: {}", path.display(), e))?;
        self.restore_rdb_bytes(Bytes::from(data)).await
    }

    /// `DEBUG LOADAOF`: flushes every shard's AOF buffer to disk, then each
    /// shard empties its data and replays its AOF file. Nothing replayed is
    /// propagated to replicas or appended to the AOF again.
    pub async fn debug_loadaof(&self) -> Result<(), String> {
        if self.aof().is_none() {
            // Nothing to load from; Redis would leave an empty dataset, but
            // dropping everything with no AOF to restore it is never wanted.
            return Ok(());
        }
        self.sync_aof().await;
        self.forget_global_search_indices();
        let cmd = || Command::Debug(vec![Bytes::from_static(DEBUG_LOADAOF_SHARD)]);
        let mut replies = vec![self.execute_on_shard(self.shard_id, cmd()).await];
        replies.extend(self.execute_remote_many(self.to_other_shards(cmd)).await);
        let errors: Vec<String> = replies
            .iter()
            .filter(|r| r.first() == Some(&b'-'))
            .map(|r| String::from_utf8_lossy(&r[1..]).trim_end().to_string())
            .collect();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    /// `DEBUG POPULATE count [prefix] [size]`: creates the missing string
    /// keys `prefix:0` .. `prefix:<count-1>` with values `value:<n>`
    /// (padded with zero bytes or cut to `size` when it is given). Each
    /// shard builds its own keys from their numbers, in bounded rounds, so
    /// a large count never materializes in one message.
    pub async fn debug_populate(&self, count: u64, prefix: Bytes, size: Option<u64>) {
        const ROUND: u64 = 16 * 1024;
        let size_arg = Bytes::from(size.map_or_else(String::new, |s| s.to_string()));
        let mut start = 0u64;
        while start < count {
            let end = count.min(start + ROUND);
            let mut per_shard: Vec<Vec<Bytes>> = vec![Vec::new(); self.num_shards];
            let mut key = Vec::with_capacity(prefix.len() + 21);
            for j in start..end {
                key.clear();
                key.extend_from_slice(&prefix);
                key.push(b':');
                key.extend_from_slice(j.to_string().as_bytes());
                per_shard[self.target_shard(&key)].push(Bytes::from(j.to_string()));
            }
            let mut cmds = Vec::new();
            for (sid, nums) in per_shard.into_iter().enumerate() {
                if nums.is_empty() {
                    continue;
                }
                let mut args = Vec::with_capacity(nums.len() + 3);
                args.push(Bytes::from_static(DEBUG_POPULATE_SHARD));
                args.push(prefix.clone());
                args.push(size_arg.clone());
                args.extend(nums);
                cmds.push((sid, Command::Debug(args)));
            }
            let (local, remote): (Vec<_>, Vec<_>) =
                cmds.into_iter().partition(|(sid, _)| *sid == self.shard_id);
            for (sid, cmd) in local {
                self.execute_on_shard(sid, cmd).await;
            }
            self.execute_remote_many(remote).await;
            start = end;
        }
    }

    pub async fn flushdb(&self) {
        let cur_db = crate::connection::CURRENT_DB.get();
        {
            let mut db = self.local_db.borrow_mut();
            db.select_db(cur_db);
            db.flushdb();
            crate::block::get_block_hub_for_port(self.port)
                .lock()
                .notify_all_streams(&mut db);
        }
        self.log_mutation(|| Command::Flushdb);
        self.publish_memory_state();
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                if sender
                    .send(ShardMessage::FlushDb {
                        db: cur_db,
                        responder: tx.clone(),
                    })
                    .is_ok()
                {
                    pending.push((tx, rx));
                } else {
                    self.release_notify_channel(tx, rx);
                }
            }
        }
        for (tx, rx) in pending {
            let _ = rx.recv_async().await;
            self.release_notify_channel(tx, rx);
        }
    }

    pub async fn flushall(&self) {
        {
            let mut db = self.local_db.borrow_mut();
            db.flushall();
            crate::block::get_block_hub_for_port(self.port)
                .lock()
                .notify_all_streams(&mut db);
        }
        self.log_mutation(|| Command::Flushall);
        self.publish_memory_state();
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                if sender
                    .send(ShardMessage::FlushAll {
                        responder: tx.clone(),
                    })
                    .is_ok()
                {
                    pending.push((tx, rx));
                } else {
                    self.release_notify_channel(tx, rx);
                }
            }
        }
        for (tx, rx) in pending {
            let _ = rx.recv_async().await;
            self.release_notify_channel(tx, rx);
        }
    }

    pub async fn swapdb(&self, db1: usize, db2: usize) {
        // The caller touched the watched keys it changes
        // (`connection::touch_live_watched_keys_on_swapdb`).
        self.local_db.borrow_mut().swap_dbs(db1, db2);
        self.log_mutation(|| Command::Swapdb {
            db1: db1 as i64,
            db2: db2 as i64,
        });
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                if sender
                    .send(ShardMessage::SwapDb {
                        db1,
                        db2,
                        responder: tx.clone(),
                    })
                    .is_ok()
                {
                    pending.push((tx, rx));
                } else {
                    self.release_notify_channel(tx, rx);
                }
            }
        }
        for (tx, rx) in pending {
            let _ = rx.recv_async().await;
            self.release_notify_channel(tx, rx);
        }
    }

    pub async fn publish(&self, channel: Bytes, message: Bytes) -> usize {
        if let Some(stream_key) = crate::kafka::durable_pubsub_stream_key(self.base_port, &channel)
        {
            let rec = crate::kafka::protocol::KafkaRecord {
                offset: 0,
                timestamp_ms: 0,
                key: Some(channel.clone()),
                value: Some(message.clone()),
            };
            let _ = self.kafka_produce(stream_key, vec![rec]).await;
        }
        let mut total = self.pubsub.borrow().publish(&channel, &message);
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id && self.presence_table.is_shard_interested(sid, &channel) {
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::Publish {
                    channel: channel.clone(),
                    message: message.clone(),
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok() {
                    pending.push((tx, rx));
                } else {
                    self.release_pubsub_responder(tx, rx);
                }
            }
        }
        for (tx, rx) in pending {
            if let Ok(count) = rx.recv_async().await {
                total += count;
            }
            self.release_pubsub_responder(tx, rx);
        }
        total
    }

    pub async fn pubsub_channels(&self, pattern: Option<Bytes>) -> Vec<Bytes> {
        let mut set = hashbrown::HashSet::new();
        for ch in self.pubsub.borrow().channels(pattern.as_deref()) {
            set.insert(ch);
        }
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::PubsubChannels {
                    pattern: pattern.clone(),
                    responder: tx,
                };
                if sender.send(msg).is_ok() {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(channels) = rx.recv_async().await {
                for ch in channels {
                    set.insert(ch);
                }
            }
        }
        let mut list: Vec<Bytes> = set.into_iter().collect();
        list.sort();
        list
    }

    pub async fn pubsub_numsub(&self, channels: Vec<Bytes>) -> Vec<(Bytes, usize)> {
        let mut counts: hashbrown::HashMap<Bytes, usize> = hashbrown::HashMap::new();
        {
            let hub = self.pubsub.borrow();
            for ch in &channels {
                counts.insert(ch.clone(), hub.numsub(ch));
            }
        }
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::PubsubNumsub {
                    channels: channels.clone(),
                    responder: tx,
                };
                if sender.send(msg).is_ok() {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(shard_counts) = rx.recv_async().await {
                for (ch, cnt) in shard_counts {
                    *counts.entry(ch).or_default() += cnt;
                }
            }
        }
        channels
            .into_iter()
            .map(|ch| {
                let cnt = counts.get(&ch).copied().unwrap_or(0);
                (ch, cnt)
            })
            .collect()
    }

    /// Clients subscribed to anything, on any shard (INFO clients'
    /// `pubsub_clients`). A client's subscriptions can sit on several shards
    /// (shard channels live with their slot): counted once.
    pub async fn pubsub_clients(&self) -> usize {
        let mut unique: hashbrown::HashSet<u64> = self
            .pubsub
            .borrow()
            .subscribed_client_ids()
            .into_iter()
            .collect();
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                if sender
                    .send(ShardMessage::PubsubClientIds { responder: tx })
                    .is_ok()
                {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(ids) = rx.recv_async().await {
                unique.extend(ids);
            }
        }
        unique.len()
    }

    pub async fn pubsub_numpat(&self) -> usize {
        let mut unique: hashbrown::HashSet<Bytes> =
            self.pubsub.borrow().patterns.keys().cloned().collect();
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::PubsubNumpat { responder: tx };
                if sender.send(msg).is_ok() {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(pats) = rx.recv_async().await {
                for p in pats {
                    unique.insert(p);
                }
            }
        }
        unique.len()
    }

    pub async fn spublish(&self, channel: Bytes, message: Bytes) -> usize {
        let slot = key_slot(&channel);
        let target = self.target_shard_for_slot(slot);
        if target == self.shard_id {
            self.pubsub.borrow().spublish(&channel, &message)
        } else {
            let (tx, rx) = self.acquire_pubsub_responder();
            let msg = ShardMessage::Spublish {
                channel,
                message,
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(0)
            } else {
                0
            };
            self.release_pubsub_responder(tx, rx);
            res
        }
    }

    pub async fn ssubscribe(
        &self,
        client_id: u64,
        channel: Bytes,
        tx: crate::pubsub::SubscriberTx,
        is_resp3: bool,
    ) -> usize {
        let slot = key_slot(&channel);
        let target = self.target_shard_for_slot(slot);
        if target == self.shard_id {
            self.pubsub
                .borrow_mut()
                .ssubscribe(client_id, channel, tx, is_resp3)
        } else {
            let (resp_tx, resp_rx) = self.acquire_notify_channel();
            let msg = ShardMessage::Ssubscribe {
                client_id,
                channel: channel.clone(),
                sender: tx,
                is_resp3,
                responder: resp_tx.clone(),
            };
            if self.senders[target].send(msg).is_ok() {
                let _ = resp_rx.recv_async().await;
            }
            self.release_notify_channel(resp_tx, resp_rx);
            let mut hub = self.pubsub.borrow_mut();
            hub.client_shard_channels
                .entry(client_id)
                .or_default()
                .insert(channel);
            hub.total_subscriptions(client_id)
        }
    }

    pub async fn sunsubscribe(&self, client_id: u64, channel: Bytes) -> usize {
        let slot = key_slot(&channel);
        let target = self.target_shard_for_slot(slot);
        if target == self.shard_id {
            self.pubsub.borrow_mut().sunsubscribe(client_id, &channel)
        } else {
            let (resp_tx, resp_rx) = self.acquire_notify_channel();
            let msg = ShardMessage::Sunsubscribe {
                client_id,
                channel: channel.clone(),
                responder: resp_tx.clone(),
            };
            if self.senders[target].send(msg).is_ok() {
                let _ = resp_rx.recv_async().await;
            }
            self.release_notify_channel(resp_tx, resp_rx);
            let mut hub = self.pubsub.borrow_mut();
            if let Some(ch_set) = hub.client_shard_channels.get_mut(&client_id) {
                ch_set.remove(&channel);
                if ch_set.is_empty() {
                    hub.client_shard_channels.remove(&client_id);
                }
            }
            hub.total_subscriptions(client_id)
        }
    }

    pub async fn sunsubscribe_all(&self, client_id: u64) -> Vec<(Bytes, usize)> {
        let channels: Vec<Bytes> = self
            .pubsub
            .borrow()
            .client_shard_channels
            .get(&client_id)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default();
        let mut res = Vec::new();
        for ch in channels {
            let remaining = self.sunsubscribe(client_id, ch.clone()).await;
            res.push((ch, remaining));
        }
        res
    }

    pub async fn pubsub_shardchannels(&self, pattern: Option<Bytes>) -> Vec<Bytes> {
        let mut set = hashbrown::HashSet::new();
        for ch in self.pubsub.borrow().shard_channels(pattern.as_deref()) {
            set.insert(ch);
        }
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::PubsubShardchannels {
                    pattern: pattern.clone(),
                    responder: tx,
                };
                if sender.send(msg).is_ok() {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(channels) = rx.recv_async().await {
                for ch in channels {
                    set.insert(ch);
                }
            }
        }
        let mut list: Vec<Bytes> = set.into_iter().collect();
        list.sort();
        list
    }

    pub async fn pubsub_shardnumsub(&self, channels: Vec<Bytes>) -> Vec<(Bytes, usize)> {
        let mut counts: hashbrown::HashMap<Bytes, usize> = hashbrown::HashMap::new();
        let mut shard_channels: hashbrown::HashMap<usize, Vec<Bytes>> = hashbrown::HashMap::new();
        for ch in &channels {
            let slot = key_slot(ch);
            let target = self.target_shard_for_slot(slot);
            if target == self.shard_id {
                counts.insert(ch.clone(), self.pubsub.borrow().shard_numsub(ch));
            } else {
                shard_channels.entry(target).or_default().push(ch.clone());
            }
        }
        let mut pending = Vec::new();
        for (target, chs) in shard_channels {
            let (tx, rx) = flume::bounded(1);
            let msg = ShardMessage::PubsubShardnumsub {
                channels: chs,
                responder: tx,
            };
            if self.senders[target].send(msg).is_ok() {
                pending.push(rx);
            }
        }
        for rx in pending {
            if let Ok(shard_counts) = rx.recv_async().await {
                for (ch, cnt) in shard_counts {
                    counts.insert(ch, cnt);
                }
            }
        }
        channels
            .into_iter()
            .map(|ch| {
                let cnt = counts.get(&ch).copied().unwrap_or(0);
                (ch, cnt)
            })
            .collect()
    }

    pub fn has_search_index(&self, name: &str) -> bool {
        self.local_db.borrow().search_indices.contains_key(name)
            || crate::search::get_search_index(name).is_some()
    }

    /// The RESP of `cmd` for the other shards' AOFs, if the AOF is on (all
    /// shards share the setting).
    fn search_aof_record(&self, cmd: &Command) -> Option<Bytes> {
        self.aof().as_ref()?;
        crate::aof::command_to_resp(cmd).map(Bytes::from)
    }

    /// Drops the global registry entries of this server's indexes (every
    /// shard has all of them) before the shards reload in parallel: each
    /// shard then registers the reloaded definitions and backfills its keys
    /// into a fresh entry, without stale documents.
    fn forget_global_search_indices(&self) {
        let names: Vec<String> = self
            .local_db
            .borrow()
            .search_indices
            .keys()
            .cloned()
            .collect();
        for name in names {
            let _ = crate::search::drop_search_index(&name);
        }
    }

    /// Defines `schema` on every shard (each backfills its own keys) and
    /// logs the `FT.CREATE`: to this shard's AOF and the replicas, and to
    /// every other shard's AOF, since each shard replays only its own file.
    pub async fn create_search_index(
        &self,
        schema: crate::search::IndexSchema,
    ) -> Result<(), String> {
        let name = schema.name.clone();
        if self.has_search_index(&name) {
            return Err(format!("Index already exists: {}", name));
        }
        let cmd = || Command::FtCreate {
            index: schema.name.clone(),
            on_type: schema.on_type.clone(),
            prefixes: schema.prefixes.clone(),
            fields: Box::new(schema.fields.clone()),
            schema_fields: Box::new(schema.schema_fields.clone()),
        };
        let aof_record = self.search_aof_record(&cmd());

        // Register in global search registry first so per-shard backfill also populates the mirror
        let _ = crate::search::create_search_index(schema.clone());

        // Initialize and backfill on local shard
        self.local_db.borrow_mut().init_search_index(schema.clone());
        self.log_mutation(cmd);

        // Broadcast to all other shards
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                let msg = ShardMessage::InitSearchIndex {
                    schema: Box::new(schema.clone()),
                    aof_record: aof_record.clone(),
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok() {
                    let _ = rx.recv_async().await;
                }
                self.release_notify_channel(tx, rx);
            }
        }

        Ok(())
    }

    /// Drops index `name` on every shard; logged like
    /// [`Self::create_search_index`], by the shards that had it.
    pub async fn drop_search_index(&self, name: &str, dd: bool) -> Result<(), String> {
        let cmd = || Command::FtDropIndex {
            index: name.to_string(),
            dd,
        };
        let aof_record = self.search_aof_record(&cmd());
        let mut any_dropped = self.local_db.borrow_mut().drop_search_index(name);

        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_bool_responder();
                let msg = ShardMessage::DropSearchIndex {
                    name: name.to_string(),
                    aof_record: aof_record.clone(),
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok()
                    && let Ok(dropped) = rx.recv_async().await
                {
                    any_dropped = any_dropped || dropped;
                }
                self.release_bool_responder(tx, rx);
            }
        }

        let _ = crate::search::drop_search_index(name);

        if any_dropped {
            self.log_mutation(cmd);
            Ok(())
        } else {
            Err(format!("Unknown Index name: {}", name))
        }
    }

    /// Adds fields to index `index` on every shard (each re-indexes its own
    /// keys); logged like [`Self::create_search_index`].
    pub async fn alter_search_index(
        &self,
        index: &str,
        new_fields: std::collections::HashMap<String, crate::search::FieldType>,
        new_schema_fields: Vec<crate::search::SchemaField>,
    ) -> Result<(), String> {
        let mut schema = {
            let db = self.local_db.borrow();
            if let Some(idx) = db.search_indices.get(index)
                && let Some(s) = &idx.schema
            {
                s.clone()
            } else if let Some(idx_arc) = crate::search::get_search_index(index) {
                let idx = idx_arc.read();
                idx.schema
                    .clone()
                    .ok_or_else(|| format!("Unknown Index name: {}", index))?
            } else {
                return Err(format!("Unknown Index name: {}", index));
            }
        };
        let cmd = || Command::FtAlter {
            index: index.to_string(),
            fields: new_fields.clone(),
            schema_fields: new_schema_fields.clone(),
        };
        let aof_record = self.search_aof_record(&cmd());

        crate::search::merge_schema_fields(
            &mut schema,
            new_fields.clone(),
            new_schema_fields.clone(),
        );

        crate::search::reset_search_index(schema.clone());
        self.local_db.borrow_mut().init_search_index(schema.clone());
        self.log_mutation(cmd);

        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                let msg = ShardMessage::InitSearchIndex {
                    schema: Box::new(schema.clone()),
                    aof_record: aof_record.clone(),
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok() {
                    let _ = rx.recv_async().await;
                }
                self.release_notify_channel(tx, rx);
            }
        }

        Ok(())
    }

    pub async fn ft_info(&self, index: &str) -> Option<crate::search::SearchIndexStats> {
        let mut combined: Option<crate::search::SearchIndexStats> = {
            let db = self.local_db.borrow();
            db.search_indices.get(index).map(|idx| idx.stats())
        };
        if self.num_shards > 1 {
            let mut pending = Vec::new();
            for (sid, sender) in self.senders.iter().enumerate() {
                if sid != self.shard_id {
                    let (tx, rx) = flume::bounded(1);
                    let msg = ShardMessage::SearchInfo {
                        index: index.to_string(),
                        responder: tx,
                    };
                    if sender.send(msg).is_ok() {
                        pending.push(rx);
                    }
                }
            }
            for rx in pending {
                if let Ok(Some(st)) = rx.recv_async().await {
                    match &mut combined {
                        Some(acc) => acc.merge(st),
                        None => combined = Some(st),
                    }
                }
            }
        }
        if combined.is_none()
            && let Some(idx_arc) = crate::search::get_search_index(index)
        {
            combined = Some(idx_arc.read().stats());
        }
        combined
    }

    pub async fn ft_add(
        &self,
        index: &str,
        doc_id: String,
        fields: Vec<(String, String)>,
    ) -> Result<(), String> {
        let target = self.target_shard(doc_id.as_bytes());
        if target == self.shard_id {
            let mut db = self.local_db.borrow_mut();
            if let Some(idx) = db.search_indices.get_mut(index) {
                let map: std::collections::HashMap<String, String> = fields.into_iter().collect();
                idx.add_document(&doc_id, map, None);
                Ok(())
            } else {
                Err(format!("Unknown Index name: {}", index))
            }
        } else {
            let (tx, rx) = flume::bounded(1);
            let msg = ShardMessage::SearchAddDoc {
                index: index.to_string(),
                doc_id,
                fields,
                responder: tx,
            };
            if self.senders[target].send(msg).is_err() {
                return Err("Internal shard routing error".to_string());
            }
            rx.recv_async()
                .await
                .unwrap_or_else(|_| Err("Internal shard routing error".to_string()))
        }
    }

    pub async fn ft_search(
        &self,
        index: &str,
        ast: &crate::search::QueryAst,
        opts: &crate::search::SearchOptions,
    ) -> (usize, Vec<crate::search::SearchHit>) {
        if (opts.rrf_k.is_some() || opts.linear_weights.is_some())
            && let Some((bm25_ast, knn_ast)) = ast.as_hybrid_rrf()
        {
            let knn_limit = knn_ast.knn_k(opts).unwrap_or(10);
            let sub_opts = crate::search::SearchOptions {
                offset: 0,
                limit: opts
                    .offset
                    .saturating_add(opts.limit)
                    .max(knn_limit)
                    .max(100),
                rrf_k: None,
                linear_weights: None,
                ..opts.clone()
            };
            let (_bm25_total, bm25_hits) =
                Box::pin(self.ft_search(index, &bm25_ast, &sub_opts)).await;
            let (_knn_total, vector_hits) =
                Box::pin(self.ft_search(index, &knn_ast, &sub_opts)).await;
            let fused = if let Some((alpha, beta)) = opts.linear_weights {
                crate::search::linear_score_fusion(&bm25_hits, &vector_hits, alpha, beta)
            } else {
                crate::search::reciprocal_rank_fusion(
                    &bm25_hits,
                    &vector_hits,
                    opts.rrf_k.unwrap_or(60.0),
                )
            };
            let total = fused.len();
            let paged = fused
                .into_iter()
                .skip(opts.offset)
                .take(opts.limit)
                .collect();
            return (total, paged);
        }

        let scatter_opts = crate::search::SearchOptions {
            offset: 0,
            limit: opts.offset.saturating_add(opts.limit),
            ..opts.clone()
        };

        let (local_total, local_hits) = {
            let db = self.local_db.borrow();
            if let Some(idx) = db.search_indices.get(index) {
                crate::search::execute_search(idx, ast, &scatter_opts)
            } else if let Some(idx_arc) = crate::search::get_search_index(index) {
                let idx = idx_arc.read();
                crate::search::execute_search(&idx, ast, &scatter_opts)
            } else {
                (0, Vec::new())
            }
        };

        let mut all_totals = local_total;
        let mut all_hits = local_hits;

        if self.num_shards > 1 {
            let mut pending = Vec::new();
            for (sid, sender) in self.senders.iter().enumerate() {
                if sid != self.shard_id {
                    let (tx, rx) = flume::bounded(1);
                    let msg = ShardMessage::SearchQuery {
                        index: index.to_string(),
                        ast: Box::new(ast.clone()),
                        options: Box::new(scatter_opts.clone()),
                        responder: tx,
                    };
                    if sender.send(msg).is_ok() {
                        pending.push(rx);
                    }
                }
            }

            for rx in pending {
                if let Ok((remote_total, remote_hits)) = rx.recv_async().await {
                    all_totals += remote_total;
                    all_hits.extend(remote_hits);
                }
            }
        }

        // Sort combined hits from all shards
        if let Some((_sort_field, asc)) = &opts.sortby {
            if *asc {
                all_hits.sort_by(|a, b| {
                    a.sort_val
                        .partial_cmp(&b.sort_val)
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
            } else {
                all_hits.sort_by(|a, b| {
                    b.sort_val
                        .partial_cmp(&a.sort_val)
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
            }
        } else {
            all_hits.sort_by(|a, b| {
                b.score
                    .partial_cmp(&a.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
        }

        let effective_limit = if let Some(k) = ast.knn_k(opts) {
            opts.limit.min(k)
        } else {
            opts.limit
        };

        let reported_total = if let Some(k) = ast.knn_k(opts) {
            all_totals.min(k)
        } else {
            all_totals
        };

        let paged: Vec<crate::search::SearchHit> = all_hits
            .into_iter()
            .skip(opts.offset)
            .take(effective_limit)
            .collect();

        (reported_total, paged)
    }

    pub async fn ft_aggregate(
        &self,
        index: &str,
        query: &str,
        options: crate::search::AggregateOptions,
    ) -> Vec<crate::search::AggregateRow> {
        let ast = crate::search::parse_query(query);
        let search_opts = crate::search::SearchOptions {
            limit: 100_000,
            offset: 0,
            nocontent: false,
            return_fields: if options.load_fields.is_empty() {
                None
            } else {
                Some(options.load_fields.clone())
            },
            sortby: None,
            ..Default::default()
        };
        let (_total, hits) = self.ft_search(index, &ast, &search_opts).await;
        crate::search::execute_aggregate_pipeline(hits, &options)
    }

    pub async fn keys(&self, pattern: &[u8]) -> Vec<Bytes> {
        let cur_db = crate::connection::CURRENT_DB.get();
        let mut all_keys = self.local_db.borrow_mut().keys(pattern);
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::Keys {
                    db: cur_db,
                    pattern: Bytes::copy_from_slice(pattern),
                    responder: tx,
                };
                if sender.send(msg).is_ok() {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(shard_keys) = rx.recv_async().await {
                all_keys.extend(shard_keys);
            }
        }
        // Slot by slot in cluster mode, as Redis lists them.
        if self.cluster_enabled {
            all_keys.sort_by_key(|k| key_slot(k));
        }
        all_keys
    }

    pub async fn scan(
        &self,
        cursor: u64,
        pattern: Option<&[u8]>,
        count: usize,
        key_type: Option<&[u8]>,
    ) -> (u64, Vec<Bytes>) {
        let cur_db = crate::connection::CURRENT_DB.get();
        let mut shard_id = (cursor >> 32) as usize;
        let mut slot_idx = (cursor & 0xFFFF_FFFF) as usize;
        if shard_id >= self.num_shards {
            return (0, Vec::new());
        }

        let mut all_keys = Vec::new();
        while shard_id < self.num_shards {
            let needed = count.saturating_sub(all_keys.len()).max(1);
            let (next_slot, keys) = if shard_id == self.shard_id {
                self.local_db
                    .borrow_mut()
                    .scan(slot_idx, pattern, needed, key_type)
            } else {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::Scan {
                    db: cur_db,
                    params: Box::new(crate::shard::ScanParams {
                        slot: slot_idx,
                        pattern: pattern.map(Bytes::copy_from_slice),
                        count: needed,
                        key_type: key_type.map(Bytes::copy_from_slice),
                    }),
                    responder: tx,
                };
                if self.senders[shard_id].send(msg).is_ok() {
                    rx.recv_async().await.unwrap_or((0, Vec::new()))
                } else {
                    (0, Vec::new())
                }
            };

            all_keys.extend(keys);

            if next_slot == 0 {
                shard_id += 1;
                slot_idx = 0;
                if all_keys.len() >= count || shard_id >= self.num_shards {
                    let next_cursor = if shard_id >= self.num_shards {
                        0
                    } else {
                        (shard_id as u64) << 32
                    };
                    return (next_cursor, all_keys);
                }
            } else {
                let next_cursor = ((shard_id as u64) << 32) | (next_slot as u64);
                return (next_cursor, all_keys);
            }
        }

        (0, all_keys)
    }

    pub async fn random_key(&self) -> Option<Bytes> {
        let cur_db = crate::connection::CURRENT_DB.get();
        let num_shards = self.senders.len();
        if num_shards <= 1 {
            return self.local_db.borrow_mut().random_key();
        }
        let start = self.local_db.borrow_mut().next_rand() % num_shards;
        for i in 0..num_shards {
            let sid = (start + i) % num_shards;
            if sid == self.shard_id {
                if let Some(k) = self.local_db.borrow_mut().random_key() {
                    return Some(k);
                }
            } else {
                let (tx, rx) = flume::bounded(1);
                if self.senders[sid]
                    .send(ShardMessage::RandomKey {
                        db: cur_db,
                        responder: tx,
                    })
                    .is_ok()
                    && let Ok(Some(k)) = rx.recv_async().await
                {
                    return Some(k);
                }
            }
        }
        None
    }

    pub async fn expiretime(&self, key: Bytes, in_millis: bool) -> i64 {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            self.local_db.borrow_mut().expiretime(&key, in_millis)
        } else {
            let (tx, rx) = self.acquire_i64_responder();
            let msg = ShardMessage::ExpireTime {
                db: crate::connection::CURRENT_DB.get(),
                key,
                in_millis,
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(-2)
            } else {
                -2
            };
            self.release_i64_responder(tx, rx);
            res
        }
    }

    pub async fn acquire_tx_locks(&self, shard_ids: &[usize], tx_id: u64) {
        if shard_ids.is_empty() {
            return;
        }
        // Coordinate with key-striped `MULTI/EXEC` (`KeyTxLocksGuard`) via Dekker:
        // announce shard-level lock activity first, then drain active key-txns.
        struct ShardActiveGuard(bool);
        impl Drop for ShardActiveGuard {
            fn drop(&mut self) {
                if self.0 {
                    SHARD_TX_ACTIVE.fetch_sub(1, Ordering::SeqCst);
                }
            }
        }
        SHARD_TX_ACTIVE.fetch_add(1, Ordering::SeqCst);
        let mut active_guard = ShardActiveGuard(true);
        while any_key_tx_active() {
            crate::mailbox::yield_now().await;
        }
        // Fast path for 2-shard transactions: no-convoy try-lock avoids holding s0
        // while awaiting a busy s1 (falls back to strict ascending order after 4 tries).
        if shard_ids.len() == 2 {
            let (s0, s1) = (shard_ids[0], shard_ids[1]);
            if s0 != s1
                && let (Some(l0), Some(l1)) = (self.tx_locks.get(s0), self.tx_locks.get(s1))
            {
                let mut wait_first = None;
                for _ in 0..4 {
                    if let Some(w) = wait_first.take() {
                        if w == s0 {
                            l0.acquire_with_id(tx_id).await;
                            if l1.try_acquire_with_id(tx_id) {
                                active_guard.0 = false;
                                return;
                            }
                            l0.release_with_id(tx_id);
                            wait_first = Some(s1);
                        } else {
                            l1.acquire_with_id(tx_id).await;
                            if l0.try_acquire_with_id(tx_id) {
                                active_guard.0 = false;
                                return;
                            }
                            l1.release_with_id(tx_id);
                            wait_first = Some(s0);
                        }
                    } else if l0.try_acquire_with_id(tx_id) {
                        if l1.try_acquire_with_id(tx_id) {
                            active_guard.0 = false;
                            return;
                        }
                        l0.release_with_id(tx_id);
                        wait_first = Some(s1);
                    } else {
                        wait_first = Some(s0);
                    }
                }
            }
        }
        // Strict ascending order fallback (and >2 shards): deadlock & starvation free.
        for &sid in shard_ids {
            if let Some(lock) = self.tx_locks.get(sid) {
                lock.acquire_with_id(tx_id).await;
            }
        }
        active_guard.0 = false;
    }

    /// Holds back every cross-shard write until the guard is dropped, and
    /// returns once none is half applied: lock-free MSETs drain (later ones
    /// take the locks), and every shard's VLL lock is taken, which EXEC,
    /// MSETNX and cross-shard key / element moves hold while they write.
    /// Single-key commands are not held. A full sync starts its snapshot
    /// under it: each shard is cut at its own moment, and a cross-shard write
    /// landing between two cuts would be half in the snapshot, half in the
    /// stream, and never repaired on the replica.
    pub async fn pause_cross_shard_writes(&self) -> CrossShardWritesPaused<'_> {
        let locked_read = XShardLockedRead::begin().await;
        let shards: SmallVec<[usize; 8]> = (0..self.num_shards).collect();
        let tx_id = next_tx_id();
        self.acquire_tx_locks(&shards, tx_id).await;
        CrossShardWritesPaused {
            _locks: TxLocksGuard {
                router: self,
                shards,
                tx_id,
            },
            _locked_read: locked_read,
        }
    }

    pub async fn release_tx_locks(&self, shard_ids: &[usize], tx_id: u64) {
        self.release_tx_locks_now(shard_ids, tx_id);
    }

    /// [`Router::release_tx_locks`] without the `async`; it never waits, so
    /// it can also run from a drop guard. Releasing a lock `tx_id` does not
    /// hold is a no-op.
    pub fn release_tx_locks_now(&self, shard_ids: &[usize], tx_id: u64) {
        if shard_ids.is_empty() {
            return;
        }
        for &sid in shard_ids.iter().rev() {
            if let Some(lock) = self.tx_locks.get(sid) {
                lock.release_with_id(tx_id);
            }
        }
        SHARD_TX_ACTIVE.fetch_sub(1, Ordering::SeqCst);
    }

    /// Unix time of the last successful save, shared by all shards.
    pub fn lastsave(&self) -> u64 {
        crate::snapshot::state(self.base_port).last_save_unix()
    }

    pub async fn save_rdb(&self) -> Result<(), String> {
        if self
            .is_saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err("Background save already in progress".to_string());
        }
        let dirty_before = crate::snapshot::state(self.base_port).begin();
        crate::connection::RDB_BGSAVE_ABORTED.store(false, Ordering::SeqCst);
        let guard = SaveFlagGuard::new(self, Some(dirty_before));
        self.sync_aof().await;
        let res = self.perform_save_rdb(dirty_before).await;
        guard.disarm();
        res
    }

    /// The save step of `SHUTDOWN [SAVE|NOSAVE]` and SIGTERM. Returns an
    /// error if a snapshot was required and failed; callers must then keep
    /// running rather than exit and lose the data, as Redis does.
    ///
    /// First quiesces the server (`own_batches`: command batches of the
    /// caller's own still running, 1 from the SHUTDOWN command, 0 from a
    /// signal), so the snapshot holds every acknowledged write and none is
    /// acknowledged after it; a failed save lets commands run again.
    pub async fn save_before_shutdown(
        &self,
        save: Option<bool>,
        own_batches: usize,
    ) -> Result<(), String> {
        crate::asm::cancel_on_shutdown(self.base_port);
        crate::shutdown::quiesce(own_batches, crate::shutdown::CLIENT_DRAIN_TIMEOUT).await;
        let has_points = !crate::config::save_points(self.base_port).is_empty();
        if !crate::config::should_save_on_shutdown(save, has_points) {
            return Ok(());
        }
        let res = self.save_before_shutdown_inner().await;
        if res.is_err() {
            crate::shutdown::unquiesce();
        }
        res
    }

    async fn save_before_shutdown_inner(&self) -> Result<(), String> {
        // Let an in-flight BGSAVE finish rather than fail on "in progress".
        while self.is_saving.load(Ordering::SeqCst) {
            monoio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        crate::log_notice!("Saving the final RDB snapshot before exiting.");
        // `perform_save_rdb` logs "DB saved on disk".
        self.save_rdb().await?;
        Ok(())
    }

    pub async fn bgsave(&self) -> Result<(), String> {
        if self
            .is_saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err("Background save already in progress".to_string());
        }
        self.start_bgsave_locked();
        Ok(())
    }

    /// `BGSAVE [SCHEDULE]`, with Redis's replies: an RDB save already
    /// running is an error; so is an AOF rewrite, unless `schedule`, which
    /// queues the save to start once the rewrite ends. Returns the status
    /// line to reply.
    pub async fn bgsave_command(&self, schedule: bool) -> Result<&'static str, String> {
        if self
            .is_saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.start_bgsave_locked();
            return Ok("Background saving started");
        }
        if !crate::snapshot::aof_rewrite_state(self.base_port).in_progress() {
            return Err("Background save already in progress".to_string());
        }
        if !schedule {
            return Err(BGSAVE_BUSY_ERR.to_string());
        }
        let scheduled = crate::snapshot::bgsave_scheduled(self.base_port);
        if !scheduled.swap(true, Ordering::SeqCst) {
            let router = self.clone();
            monoio::spawn(async move {
                while router
                    .is_saving
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
                {
                    if crate::shutdown::is_shutting_down() {
                        scheduled.store(false, Ordering::SeqCst);
                        return;
                    }
                    monoio::time::sleep(Duration::from_millis(10)).await;
                }
                scheduled.store(false, Ordering::SeqCst);
                router.start_bgsave_locked();
            });
        }
        Ok("Background saving scheduled")
    }

    /// Starts a background save; the caller holds `is_saving`.
    fn start_bgsave_locked(&self) {
        // Begin before replying so INFO right after +OK shows the save.
        let dirty_before = crate::snapshot::state(self.base_port).begin();
        crate::connection::RDB_BGSAVE_ABORTED.store(false, Ordering::SeqCst);
        let router_clone = self.clone();
        crate::log_notice!("Background saving started");
        monoio::spawn(async move {
            let guard = SaveFlagGuard::new(&router_clone, Some(dirty_before));
            router_clone.sync_aof().await;
            match router_clone.perform_save_rdb(dirty_before).await {
                Ok(()) => crate::log_notice!("Background saving terminated with success"),
                Err(_) => crate::log_warning!("Background saving error"),
            }
            guard.disarm();
        });
    }

    /// `BGREWRITEAOF`, with Redis's replies: a rewrite already running is
    /// an error; during a background save the rewrite is scheduled, to
    /// start once the save ends (INFO aof_rewrite_scheduled:1 meanwhile).
    /// Returns the status line to reply.
    pub async fn bgrewriteaof(&self) -> Result<&'static str, String> {
        if self
            .is_saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.start_rewrite_aof_locked();
            return Ok("Background append only file rewriting started");
        }
        if crate::snapshot::aof_rewrite_state(self.base_port).refuses_new_rewrite() {
            return Err("Background append only file rewriting already in progress".to_string());
        }
        let scheduled = crate::snapshot::aof_rewrite_scheduled(self.base_port);
        if !scheduled.swap(true, Ordering::SeqCst) {
            let router = self.clone();
            monoio::spawn(async move {
                while router
                    .is_saving
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
                {
                    if crate::shutdown::is_shutting_down() {
                        scheduled.store(false, Ordering::SeqCst);
                        return;
                    }
                    monoio::time::sleep(Duration::from_millis(10)).await;
                }
                scheduled.store(false, Ordering::SeqCst);
                router.start_rewrite_aof_locked();
            });
        }
        Ok("Background append only file rewriting scheduled")
    }

    /// Starts a background AOF rewrite; the caller holds `is_saving`.
    fn start_rewrite_aof_locked(&self) {
        // Begin before replying so INFO right after +OK shows the rewrite
        // instead of the previous one's status.
        crate::snapshot::aof_rewrite_state(self.base_port).begin();
        crate::log_notice!("Background append only file rewriting started");
        let router_clone = self.clone();
        monoio::spawn(async move {
            let guard = SaveFlagGuard::new(&router_clone, None);
            let _ = router_clone.perform_rewrite_aof().await;
            guard.disarm();
        });
    }

    /// Sends `SetAppendonly` to every shard (this one directly).
    async fn set_appendonly_everywhere(&self, on: bool) -> Result<(), String> {
        let mut errors = Vec::new();
        if let Err(e) = crate::server::set_shard_appendonly(
            &self.aof_slot,
            &self.db_dir,
            self.shard_id,
            self.base_port,
            on,
        )
        .await
        {
            errors.push(e);
        }
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid == self.shard_id {
                continue;
            }
            let (tx, rx) = flume::bounded(1);
            let sent = sender
                .send(ShardMessage::SetAppendonly {
                    on,
                    dir: self.db_dir.clone(),
                    responder: tx,
                })
                .is_ok();
            match rx.recv_async().await {
                Ok(Ok(())) if sent => {}
                Ok(Err(e)) => errors.push(e),
                _ => errors.push(format!("shard {sid}: no reply")),
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    /// `CONFIG SET appendonly yes` on a running server, as Redis does it:
    /// every shard starts logging writes at once, and a background rewrite
    /// writes the initial AOF (the dataset, then what was logged since).
    /// Until it ends INFO shows the rewrite and SHUTDOWN refuses to exit
    /// ("Writing initial AOF, can't exit."); if it fails AOF is turned off
    /// again. Waits for a save or rewrite already running to end first.
    pub async fn enable_aof(&self) -> Result<(), String> {
        if self.aof().is_some() {
            return Ok(());
        }
        if let Err(e) = self.set_appendonly_everywhere(true).await {
            let _ = self.set_appendonly_everywhere(false).await;
            return Err(e);
        }
        crate::aof::set_aof_on(self.base_port, true);
        crate::aof::set_aof_enabling(self.base_port, true);
        let router = self.clone();
        monoio::spawn(async move {
            // After a save or rewrite already running (Redis schedules it
            // the same way: INFO aof_rewrite_scheduled meanwhile).
            while router
                .is_saving
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                if !crate::aof::aof_enabling(router.base_port) {
                    return; // turned off meanwhile
                }
                monoio::time::sleep(Duration::from_millis(10)).await;
            }
            if !crate::aof::aof_enabling(router.base_port) {
                router.is_saving.store(false, Ordering::SeqCst);
                return;
            }
            let guard = SaveFlagGuard::new(&router, None);
            crate::snapshot::aof_rewrite_state(router.base_port).begin();
            crate::log_notice!("Background append only file rewriting started");
            let res = router.perform_rewrite_aof().await;
            guard.disarm();
            crate::aof::set_aof_enabling(router.base_port, false);
            if let Err(e) = res {
                crate::log_warning!(
                    "Writing the initial AOF failed ({}); turning AOF off again",
                    e
                );
                let _ = router.set_appendonly_everywhere(false).await;
                crate::aof::set_aof_on(router.base_port, false);
            }
        });
        Ok(())
    }

    /// `CONFIG SET appendonly no`: every shard makes what it logged durable
    /// and stops logging. An initial rewrite still running finishes on its
    /// own but is no longer used.
    pub async fn disable_aof(&self) -> Result<(), String> {
        if self.aof().is_none() {
            return Ok(());
        }
        crate::aof::set_aof_enabling(self.base_port, false);
        crate::aof::set_aof_on(self.base_port, false);
        // As Redis kills its rewrite child: the rewrite would only produce
        // a file nobody uses, and kept BGREWRITEAOF refused meanwhile.
        if crate::snapshot::aof_rewrite_state(self.base_port).cancel() {
            crate::log_notice!(
                "Killing running AOF rewrite child: stopping the background AOF rewrite"
            );
        }
        self.set_appendonly_everywhere(false).await
    }

    /// Rewrites every shard's AOF. Clears `is_saving` (set by
    /// `bgrewriteaof`) however it ends, and records the outcome for INFO.
    /// The flag is cleared first: once INFO shows the rewrite finished, a
    /// new BGREWRITEAOF must be accepted.
    pub async fn perform_rewrite_aof(&self) -> Result<usize, String> {
        let res = self.rewrite_all_shard_aofs().await;
        match &res {
            Ok(_) => {
                let (saved, skipped) = crate::asm::snapshot_counts(1);
                if skipped > 0 {
                    crate::log_notice!(
                        "AOF rewrite done, {} keys saved, {} keys skipped (slots being trimmed)",
                        saved,
                        skipped
                    );
                }
                crate::log_notice!("Background AOF rewrite terminated with success");
                crate::log_notice!("Background AOF rewrite finished successfully");
            }
            Err(e) => crate::log_warning!("[Shard {}] BGREWRITEAOF failed: {}", self.shard_id, e),
        }
        let state = crate::snapshot::aof_rewrite_state(self.base_port);
        if res.is_ok() {
            state.set_base_size(crate::aof::aof_files_size(&self.db_dir, self.num_shards));
        }
        self.is_saving.store(false, Ordering::SeqCst);
        state.finish(res.is_ok());
        res
    }

    async fn rewrite_all_shard_aofs(&self) -> Result<usize, String> {
        self.sync_aof().await;
        let mut total_rewritten = crate::aof::rewrite_shard_aof_live(
            &self.local_db,
            &self.db_dir,
            self.shard_id,
            self.aof().as_ref(),
            crate::aof::appendfsync_is_always(self.base_port),
        )
        .await
        .map_err(|e| format!("shard {}: {}", self.shard_id, e))?;

        // Remote shards rewritten sequentially one-by-one to eliminate concurrent 15-shard I/O and memory spikes
        let mut errors = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let sent = sender
                    .send(ShardMessage::RewriteAof {
                        dir: self.db_dir.clone(),
                        shard_id: sid,
                        responder: tx,
                    })
                    .is_ok();
                match rx.recv_async().await {
                    Ok(Ok(count)) if sent => total_rewritten += count,
                    Ok(Err(e)) => errors.push(format!("shard {}: {}", sid, e)),
                    _ => errors.push(format!("shard {}: no reply", sid)),
                }
            }
        }
        if errors.is_empty() {
            Ok(total_rewritten)
        } else {
            Err(errors.join("; "))
        }
    }

    /// Serializes every shard into one RDB. With `arm_replica`, each shard
    /// arms that replica's stream cut right after serializing (see
    /// `replication::FullSyncCut`). Fails if any shard can't serialize all
    /// its keys (a tiered value unreadable) or doesn't answer: a replica must
    /// never load a partial dataset.
    pub async fn generate_full_rdb(&self, arm_replica: Option<u64>) -> Result<Vec<u8>, String> {
        let mut full_rdb = Vec::new();
        let used_mem = self.local_db.borrow().total_used_memory() as u64;
        crate::redis_rdb::write_file_header(&mut full_rdb, used_mem);

        // Local shard chunk. Held replication bytes predate it: stream
        // them before the cut is armed, or the replica gets them twice.
        crate::replication::flush_stream_batch();
        let mut first_err = self
            .local_db
            .borrow_mut()
            .save_rdb_chunk(&mut full_rdb)
            .err()
            .map(|e| format!("shard {}: {}", self.shard_id, e));
        if let Some(id) = arm_replica
            && first_err.is_none()
        {
            crate::replication::get_replication_hub(self.base_port)
                .arm_full_sync(id, self.shard_id);
        }

        // Remote shard chunks. Every shard is waited for even after a
        // failure, so none is still serializing when the caller gives up.
        let mut responders = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                if sender
                    .send(ShardMessage::SaveRdbChunk {
                        responder: tx,
                        arm_replica,
                    })
                    .is_ok()
                {
                    responders.push((sid, rx));
                } else if first_err.is_none() {
                    first_err = Some(format!("shard {} is not reachable", sid));
                }
            }
        }
        for (sid, rx) in responders {
            let err = match rx.recv_async().await {
                Ok(Ok(chunk)) => {
                    full_rdb.extend_from_slice(&chunk);
                    continue;
                }
                Ok(Err(e)) => format!("shard {}: {}", sid, e),
                Err(_) => format!("shard {} did not return its data", sid),
            };
            first_err.get_or_insert(err);
        }
        if let Some(e) = first_err {
            return Err(e);
        }

        if let Some((replid, offset, stream_db)) =
            crate::replication::get_replication_hub(self.base_port).saved_history()
        {
            crate::redis_rdb::write_repl_aux(&mut full_rdb, &replid, offset, stream_db);
        }
        full_rdb.push(0xFF);
        let crc = crate::table::crc64(&full_rdb);
        full_rdb.extend_from_slice(&crc.to_le_bytes());
        Ok(full_rdb)
    }

    /// Replaces the whole dataset with a master's full-sync RDB. If any
    /// shard fails to load it, every shard is left empty and the error is
    /// returned, so nothing half loaded is served as in sync.
    pub async fn restore_rdb_bytes(&self, data: Bytes) -> Result<(), String> {
        self.restore_rdb_bytes_verified(data, false).await
    }

    pub async fn restore_rdb_bytes_verified(
        &self,
        data: Bytes,
        crc_verified: bool,
    ) -> Result<(), String> {
        match self
            .load_full_sync_rdb_on_all_shards(data, crc_verified)
            .await
        {
            Ok(loaded) => {
                crate::server::set_rdb_last_load_keys_loaded(self.base_port, loaded);
                Ok(())
            }
            Err(e) => {
                // Shards that did load drop their part too.
                let _ = self
                    .load_full_sync_rdb_on_all_shards(Bytes::new(), false)
                    .await;
                Err(e)
            }
        }
    }

    /// Whether [`Self::restore_rdb_bytes_async`] can load `data`: the Redis
    /// encoding every rudis and Redis master sends. A file that may be in
    /// the legacy rudis encoding takes the blocking path.
    pub fn can_load_async(data: &[u8]) -> bool {
        data.starts_with(b"REDIS")
            && matches!(
                crate::redis_rdb::classify(data),
                crate::redis_rdb::FileKind::Redis
            )
    }

    /// Like [`Self::restore_rdb_bytes`], but asynchronously (a replica's
    /// `async_loading`): every shard loads its part into a fresh dataset
    /// between serving its clients from the old one, and only once all of
    /// them have loaded are the new datasets swapped in and the RDB's
    /// function libraries installed. If any shard fails, every shard keeps
    /// its old dataset. Each shard swaps on its own thread, so for a moment
    /// some shards serve the new dataset and others the old one.
    pub async fn restore_rdb_bytes_async(&self, data: Bytes) -> Result<(), String> {
        self.restore_rdb_bytes_async_verified(data, false).await
    }

    /// Starts an incremental streaming RDB load across all shards. Each shard
    /// spawns `run_stream_load` immediately and processes shard-owned raw RDB
    /// chunks in parallel as TCP bytes arrive from the primary.
    pub fn begin_stream_rdb_load(&self) -> Result<StreamRdbSession, String> {
        let aof_dir = self.aof().as_ref().map(|_| self.db_dir.clone());
        let mut chunk_txs = Vec::with_capacity(self.num_shards);
        let mut jobs = Vec::with_capacity(self.num_shards);
        let mut local_job = None;

        for (sid, sender) in self.senders.iter().enumerate() {
            let (chunk_tx, chunk_rx) = flume::bounded::<Vec<u8>>(64);
            let (loaded_tx, loaded_rx) = flume::bounded(1);
            let (commit_tx, commit_rx) = flume::bounded(1);
            let (done_tx, done_rx) = flume::bounded(1);
            let job = crate::shard::StreamLoad {
                chunk_rx,
                aof_dir: aof_dir.clone(),
                loaded: loaded_tx,
                commit: commit_rx,
                done: done_tx,
            };
            if sid == self.shard_id {
                local_job = Some(job);
            } else {
                sender
                    .send(ShardMessage::StreamLoadRdb(Box::new(job)))
                    .map_err(|_| format!("shard {sid} is gone"))?;
            }
            chunk_txs.push(chunk_tx);
            jobs.push((loaded_rx, commit_tx, done_rx));
        }

        if let Some(job) = local_job {
            let db = self.local_db.clone();
            let slot = self.aof_slot.clone();
            let sid = self.shard_id;
            monoio::spawn(async move {
                crate::shard::run_stream_load(&db, &slot, sid, job).await;
            });
        }

        Ok(StreamRdbSession { chunk_txs, jobs })
    }

    pub async fn restore_rdb_bytes_async_verified(
        &self,
        data: Bytes,
        crc_verified: bool,
    ) -> Result<(), String> {
        let aof_dir = self.aof().as_ref().map(|_| self.db_dir.clone());
        let mut jobs = Vec::new();
        let mut local_job = None;
        for (sid, sender) in self.senders.iter().enumerate() {
            let (loaded_tx, loaded_rx) = flume::bounded(1);
            let (commit_tx, commit_rx) = flume::bounded(1);
            let (done_tx, done_rx) = flume::bounded(1);
            let job = crate::shard::AsyncLoad {
                data: data.clone(),
                aof_dir: aof_dir.clone(),
                crc_verified,
                loaded: loaded_tx,
                commit: commit_rx,
                done: done_tx,
            };
            if sid == self.shard_id {
                local_job = Some(job);
            } else {
                sender
                    .send(ShardMessage::AsyncLoadRdb(Box::new(job)))
                    .map_err(|_| format!("shard {sid} is gone"))?;
            }
            jobs.push((loaded_rx, commit_tx, done_rx));
        }
        drop(data);
        if let Some(job) = local_job {
            let db = self.local_db.clone();
            let slot = self.aof_slot.clone();
            let (sid, n) = (self.shard_id, self.num_shards);
            monoio::spawn(async move {
                crate::shard::run_async_load(&db, &slot, sid, n, job).await;
            });
        }
        let mut result: Result<(u64, Vec<String>), String> = Ok((0, Vec::new()));
        for (loaded_rx, _, _) in &jobs {
            let shard_result = loaded_rx
                .recv_async()
                .await
                .unwrap_or_else(|_| Err("shard dropped the load".to_string()));
            result = match (result, shard_result) {
                (Ok((n, mut f)), Ok((m, g))) => {
                    f.extend(g);
                    Ok((n + m, f))
                }
                (Err(e), _) | (_, Err(e)) => Err(e),
            };
        }
        let commit = result.is_ok();
        if let Ok((_, functions)) = &result {
            self.forget_global_search_indices();
            for code in functions {
                if let Err(e) = crate::scripting::load_function(code, true) {
                    tracing::warn!("RDB load: skipping function library: {e}");
                }
            }
        }
        for (_, commit_tx, _) in &jobs {
            let _ = commit_tx.send(commit);
        }
        let mut swapped = Ok(());
        for (_, _, done_rx) in &jobs {
            let r = done_rx
                .recv_async()
                .await
                .unwrap_or_else(|_| Err("shard dropped the load".to_string()));
            swapped = swapped.and(r);
        }
        let (loaded, _) = result?;
        if let Err(e) = swapped {
            // Some shards may have swapped: drop every part, as a failed
            // blocking load does.
            let _ = self
                .load_full_sync_rdb_on_all_shards(Bytes::new(), false)
                .await;
            return Err(e);
        }
        crate::server::set_rdb_last_load_keys_loaded(self.base_port, loaded);
        Ok(())
    }

    /// Commits or aborts an incremental streaming RDB load started with
    /// [`Self::begin_stream_rdb_load`].
    pub async fn finish_stream_rdb_load(
        &self,
        session: StreamRdbSession,
        commit_requested: bool,
        staged_functions: &[String],
    ) -> Result<u64, String> {
        let StreamRdbSession { chunk_txs, jobs } = session;
        // Close all chunk channels so every shard exits its `chunk_rx` loop.
        drop(chunk_txs);

        let mut result: Result<u64, String> = Ok(0);
        for (loaded_rx, _, _) in &jobs {
            let shard_result = loaded_rx
                .recv_async()
                .await
                .unwrap_or_else(|_| Err("shard dropped the stream load".to_string()));
            result = match (result, shard_result) {
                (Ok(n), Ok(m)) => Ok(n + m),
                (Err(e), _) | (_, Err(e)) => Err(e),
            };
        }
        let commit = commit_requested && result.is_ok();
        if commit {
            self.forget_global_search_indices();
            for code in staged_functions {
                if let Err(e) = crate::scripting::load_function(code, true) {
                    tracing::warn!("Streaming RDB load: skipping function library: {e}");
                }
            }
        }
        for (_, commit_tx, _) in &jobs {
            let _ = commit_tx.send(commit);
        }
        let mut swapped = Ok(());
        for (_, _, done_rx) in &jobs {
            let r = done_rx
                .recv_async()
                .await
                .unwrap_or_else(|_| Err("shard dropped the stream load".to_string()));
            swapped = swapped.and(r);
        }
        if !commit_requested {
            return Ok(0);
        }
        let loaded = result?;
        if let Err(e) = swapped {
            let _ = self
                .load_full_sync_rdb_on_all_shards(Bytes::new(), false)
                .await;
            return Err(e);
        }
        crate::server::set_rdb_last_load_keys_loaded(self.base_port, loaded);
        Ok(loaded)
    }

    /// Loads `data` on every shard; the keys loaded in all.
    /// A replica's full sync: every shard drops its dataset before the
    /// load, without blocking its clients for long (see
    /// [`flush_shard_for_full_sync`]).
    pub async fn flush_for_full_sync(&self) {
        let mut waits = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                if sender
                    .send(ShardMessage::FlushForFullSync { responder: tx })
                    .is_ok()
                {
                    waits.push(rx);
                }
            }
        }
        flush_shard_for_full_sync(&self.local_db).await;
        for rx in waits {
            let _ = rx.recv_async().await;
        }
    }

    async fn load_full_sync_rdb_on_all_shards(
        &self,
        data: Bytes,
        crc_verified: bool,
    ) -> Result<u64, String> {
        let aof_dir = self.aof().as_ref().map(|_| self.db_dir.clone());
        self.forget_global_search_indices();
        let mut responders = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                sender
                    .send(ShardMessage::RestoreRdbChunk {
                        data: data.clone(),
                        aof_dir: aof_dir.clone(),
                        crc_verified,
                        responder: tx,
                    })
                    .map_err(|_| format!("shard {sid} is gone"))?;
                responders.push(rx);
            }
        }
        let local_writer = self.aof();
        let local_aof = aof_dir.as_deref().zip(local_writer.as_ref());
        let mut result = self.local_db.borrow_mut().load_full_sync_rdb(
            &data,
            self.shard_id,
            self.num_shards,
            local_aof,
            crc_verified,
        );
        for rx in responders {
            let shard_result = rx
                .recv_async()
                .await
                .unwrap_or_else(|_| Err("shard dropped the load".to_string()));
            result = result.and_then(|n| shard_result.map(|m| n + m));
        }
        result
    }

    /// Applies a replicated command, deferring commands for other shards
    /// into `batch` (one Vec per shard) until `flush_replica_batch`. Each
    /// shard still applies its commands in stream order; commands that span
    /// shards flush the batch first, so they see every earlier change.
    pub async fn apply_replica_command_batched(&self, cmd: Command, batch: &mut [Vec<Command>]) {
        if crate::asm::trimming_any() {
            crate::asm::wait_trim_for(self, &cmd, batch).await;
        }
        match crate::connection::target_shard_of_cmd(&cmd, self.num_shards) {
            Some(target) if target == self.shard_id => {
                let mut dummy_out = Vec::new();
                crate::connection::apply_replicated_command(
                    &cmd,
                    &mut self.local_db.borrow_mut(),
                    &mut dummy_out,
                    self.aof().as_deref(),
                );
            }
            Some(target) if target < batch.len() => batch[target].push(cmd),
            _ => {
                self.flush_replica_batch(batch).await;
                self.execute_replica_command(cmd).await;
            }
        }
    }

    /// Sends each shard its deferred replicated commands in one message and
    /// waits until all of them are applied.
    pub async fn flush_replica_batch(&self, batch: &mut [Vec<Command>]) {
        self.send_replica_batch(batch).wait().await;
    }

    /// Sends each shard its deferred replicated commands in one message,
    /// without waiting: the returned batch completes once every shard
    /// applied its part. A shard applies its messages in order, so later
    /// commands for it still follow.
    pub fn send_replica_batch(&self, batch: &mut [Vec<Command>]) -> ReplicaBatchInFlight {
        let cur_db = crate::connection::CURRENT_DB.get();
        let (tx, rx) = flume::unbounded();
        let mut pending = 0;
        for (target, cmds) in batch.iter_mut().enumerate() {
            if cmds.is_empty() {
                continue;
            }
            let msg = ShardMessage::ExecuteReplicaCmds {
                db: cur_db,
                cmds: std::mem::take(cmds),
                responder: tx.clone(),
            };
            // Counted before it can be applied (see
            // `ReplicationHub::replica_batches_in_flight`).
            let hub = crate::replication::cached_hub(self.base_port);
            hub.replica_batches_in_flight
                .fetch_add(1, atomic::Ordering::AcqRel);
            if self.senders[target].send(msg).is_ok() {
                pending += 1;
            } else {
                hub.replica_batches_in_flight
                    .fetch_sub(1, atomic::Ordering::AcqRel);
            }
        }
        ReplicaBatchInFlight { rx, pending }
    }

    /// Applies a replicated command on shard `target` and waits for it.
    async fn apply_replica_on(&self, target: usize, cmd: Command) {
        if target == self.shard_id {
            let mut dummy_out = Vec::new();
            crate::connection::apply_replicated_command(
                &cmd,
                &mut self.local_db.borrow_mut(),
                &mut dummy_out,
                self.aof().as_deref(),
            );
        } else {
            let (tx, rx) = self.acquire_notify_channel();
            let msg = ShardMessage::ExecuteReplicaCmd {
                db: crate::connection::CURRENT_DB.get(),
                cmd: Box::new(cmd),
                responder: tx.clone(),
            };
            if self.senders[target].send(msg).is_ok() {
                let _ = rx.recv_async().await;
            }
            self.release_notify_channel(tx, rx);
        }
    }

    /// The shard owning every key of `cmd`, if it has keys and one shard owns
    /// them all.
    fn sole_key_owner(&self, cmd: &Command) -> Option<usize> {
        let mut owner = None;
        let mut mixed = false;
        crate::connection::for_each_cmd_key(cmd, |k| {
            let t = self.target_shard(k);
            match owner {
                None => owner = Some(t),
                Some(o) if o != t => mixed = true,
                _ => {}
            }
        });
        if mixed { None } else { owner }
    }

    pub async fn execute_replica_command(&self, cmd: Command) {
        if let Some(target) = crate::connection::target_shard_of_cmd(&cmd, self.num_shards) {
            self.apply_replica_on(target, cmd).await;
        } else {
            match cmd {
                // The master's slot import markers.
                Command::SyncSlots(args) => {
                    if args.first().is_some_and(|a| a.eq_ignore_ascii_case(b"EXT")) {
                        crate::asm::load_ext(self, &args).await;
                    } else {
                        crate::asm::apply_replicated_syncslots(self.base_port, &args);
                    }
                }
                // The master trims slots: so do we.
                Command::Trimslots(ranges) => crate::asm::trim_slots(self, &ranges),
                // Delivered to this replica's subscribers on every shard.
                Command::Publish { .. } | Command::Spublish { .. } => {
                    let mut dummy_out = Vec::new();
                    crate::connection::apply_replicated_command(
                        &cmd,
                        &mut self.local_db.borrow_mut(),
                        &mut dummy_out,
                        self.aof().as_deref(),
                    );
                }
                Command::Select(idx) => {
                    let start = std::time::Instant::now();
                    let db_idx = idx as usize;
                    crate::connection::CURRENT_DB.set(db_idx);
                    self.local_db.borrow_mut().select_db(db_idx);
                    crate::connection::record_replica_cmd_stats(
                        &Command::Select(idx),
                        start.elapsed().as_nanos() as u64,
                    );
                }
                Command::Flushdb => {
                    let start = std::time::Instant::now();
                    let cur_db = crate::connection::CURRENT_DB.get();
                    {
                        let mut db = self.local_db.borrow_mut();
                        db.select_db(cur_db);
                        db.flushdb();
                    }
                    crate::connection::touch_watched_keys_on_flushdb(self.port, cur_db);
                    for (sid, sender) in self.senders.iter().enumerate() {
                        if sid != self.shard_id {
                            let (tx, rx) = self.acquire_notify_channel();
                            if sender
                                .send(ShardMessage::FlushDb {
                                    db: cur_db,
                                    responder: tx.clone(),
                                })
                                .is_ok()
                            {
                                let _ = rx.recv_async().await;
                            }
                            self.release_notify_channel(tx, rx);
                        }
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Flushdb,
                        start.elapsed().as_nanos() as u64,
                    );
                }
                Command::Flushall => {
                    let start = std::time::Instant::now();
                    self.local_db.borrow_mut().flushall();
                    crate::connection::touch_watched_keys_on_flushall(self.port);
                    for (sid, sender) in self.senders.iter().enumerate() {
                        if sid != self.shard_id {
                            let (tx, rx) = self.acquire_notify_channel();
                            if sender
                                .send(ShardMessage::FlushAll {
                                    responder: tx.clone(),
                                })
                                .is_ok()
                            {
                                let _ = rx.recv_async().await;
                            }
                            self.release_notify_channel(tx, rx);
                        }
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Flushall,
                        start.elapsed().as_nanos() as u64,
                    );
                }
                Command::Swapdb { db1, db2 } => {
                    let start = std::time::Instant::now();
                    let (d1, d2) = (db1.max(0) as usize, db2.max(0) as usize);
                    self.local_db.borrow_mut().swap_dbs(d1, d2);
                    crate::connection::touch_watched_keys_on_swapdb(self.port, d1, d2);
                    for (sid, sender) in self.senders.iter().enumerate() {
                        if sid != self.shard_id {
                            let (tx, rx) = self.acquire_notify_channel();
                            if sender
                                .send(ShardMessage::SwapDb {
                                    db1: d1,
                                    db2: d2,
                                    responder: tx.clone(),
                                })
                                .is_ok()
                            {
                                let _ = rx.recv_async().await;
                            }
                            self.release_notify_channel(tx, rx);
                        }
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Swapdb { db1, db2 },
                        start.elapsed().as_nanos() as u64,
                    );
                }
                Command::Mset(pairs) => {
                    let start = std::time::Instant::now();
                    for (k, v) in pairs {
                        self.set(k, v, None).await;
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Mset(Vec::new()),
                        start.elapsed().as_nanos() as u64,
                    );
                }
                // Multi-key deletes route each key to its owner: the shard
                // applying the stream does not own them all (master shards
                // log `UNLINK` batches of their own keys).
                Command::Del(keys) => {
                    let start = std::time::Instant::now();
                    for k in keys {
                        self.del(k).await;
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Del(smallvec::SmallVec::new()),
                        start.elapsed().as_nanos() as u64,
                    );
                }
                Command::Unlink(keys) => {
                    let start = std::time::Instant::now();
                    for k in keys {
                        self.del(k).await;
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Unlink(smallvec::SmallVec::new()),
                        start.elapsed().as_nanos() as u64,
                    );
                }
                // The master logs CRDT changes per shard, but they arrive
                // here on one stream: hand each shard the keys it owns.
                Command::CrdtMerge(payload) => {
                    if let Ok(parts) = self.split_crdt_payload(&payload) {
                        for (sid, part) in parts {
                            self.apply_replica_on(sid, Command::CrdtMerge(part)).await;
                        }
                    }
                }
                // Every master shard logs the same absolute cutoff, so
                // applying it to every shard is exact (and idempotent).
                Command::CrdtGc(horizon) => {
                    for sid in 0..self.num_shards {
                        self.apply_replica_on(sid, Command::CrdtGc(horizon)).await;
                    }
                }
                _ => {
                    // A command whose keys one other shard owns must run
                    // there, not on the shard reading the stream.
                    if let Some(owner) = self.sole_key_owner(&cmd)
                        && owner != self.shard_id
                    {
                        self.apply_replica_on(owner, cmd).await;
                        return;
                    }
                    crate::connection::execute_cross_shard_replica_command(self, cmd).await;
                }
            }
        }
    }

    /// Writes the RDB for a save whose state the caller began with
    /// `snapshot::state(..).begin()`, which returned `dirty_before`.
    pub async fn perform_save_rdb(&self, dirty_before: u64) -> Result<(), String> {
        static TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let tmp_id = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_filename = self
            .db_dir
            .join(format!("temp-{}-{}.rdb", std::process::id(), tmp_id));
        let res = self.write_rdb_file(&tmp_filename).await;
        match res {
            Ok(()) => {
                let (saved, skipped) = crate::asm::snapshot_counts(0);
                if skipped > 0 {
                    crate::log_notice!(
                        "BGSAVE done, {} keys saved, {} keys skipped (slots being trimmed)",
                        saved,
                        skipped
                    );
                }
                crate::log_notice!("DB saved on disk")
            }
            Err(ref e) => {
                crate::log_warning!("Error saving DB on disk: {}", e);
                let _ = std::fs::remove_file(&tmp_filename);
            }
        }
        // Clear the flag on every path, or one failed save blocks all later ones.
        // Clear it before `finish` so a save seen as finished is not still
        // holding the flag.
        self.is_saving.store(false, Ordering::SeqCst);
        let state = crate::snapshot::state(self.base_port);
        match &res {
            Err(e) if e == SAVE_ABORTED => state.abandon(),
            _ => state.finish(dirty_before, res.is_ok()),
        }
        res
    }

    async fn write_rdb_file(&self, tmp_filename: &std::path::Path) -> Result<(), String> {
        let filename = self.db_dir.join(crate::config::dbfilename(self.base_port));

        // CRC64 and write/fsync of a large dump take hundreds of ms; doing them
        // here would stall every client on this shard. A writer thread does them
        // instead. Shards stream ~4 MB pieces through a rendezvous channel,
        // so only a few pieces are alive at once, however big the dataset.
        let (chunk_tx, chunk_rx) = flume::bounded::<Option<Vec<u8>>>(0);
        let (done_tx, done_rx) = flume::bounded::<Result<(), String>>(1);
        let tmp_path = tmp_filename.to_path_buf();
        let mut header = Vec::new();
        let used_mem = self.local_db.borrow().total_used_memory() as u64;
        crate::redis_rdb::write_file_header(&mut header, used_mem);
        std::thread::Builder::new()
            .name("rdb-writer".into())
            .spawn(move || {
                let _ = done_tx.send(Self::rdb_writer(&tmp_path, &filename, &header, chunk_rx));
            })
            .map_err(|e| e.to_string())?;

        let mut produced = self.produce_rdb_chunks(&chunk_tx).await;
        if let Ok(Some((replid, offset, stream_db))) = &produced {
            let (replid, offset, stream_db) = (replid.clone(), *offset, *stream_db);
            let mut aux = Vec::new();
            crate::redis_rdb::write_repl_aux(&mut aux, &replid, offset, stream_db);
            if chunk_tx.send_async(Some(aux)).await.is_err() {
                produced = Err(WRITER_GONE.to_string());
            }
        }
        if produced.is_ok() {
            // If the writer already failed it has hung up; its error is
            // reported below.
            let _ = chunk_tx.send_async(None).await;
        }
        drop(chunk_tx);
        // Always wait for the writer, so the caller's cleanup of the temp file
        // cannot race with the writer still creating or writing it.
        let written = done_rx
            .recv_async()
            .await
            .unwrap_or_else(|_| Err("rdb writer thread died".to_string()));
        match produced {
            Err(e) if e != WRITER_GONE => Err(e),
            _ => written,
        }
    }

    /// Streams every shard's keyspace, one shard after another, into
    /// `chunk_tx`, as it was at one point in time: every shard starts a
    /// copy-on-write image (see [`crate::shard::AofImage`]) with cross-shard
    /// writes held back, so a write spanning shards is in the file whole or
    /// not at all, as with Redis's forked child. Returns the replication
    /// history the file may carry (see `ReplicationHub::saved_history`):
    /// only if it matches the images, i.e. it did not move while they
    /// started (on a replica, no batch of the master's stream applies then).
    async fn produce_rdb_chunks(
        &self,
        chunk_tx: &flume::Sender<Option<Vec<u8>>>,
    ) -> Result<Option<(String, u64, usize)>, String> {
        let stats_by_db = self.keyspace_stats_by_db().await;
        if !stats_by_db.is_empty() {
            let mut resize_buf = Vec::new();
            let mut db_ids: Vec<usize> = stats_by_db.keys().copied().collect();
            db_ids.sort_unstable();
            for db_idx in db_ids {
                if let Some(&(keys, expires, _)) = stats_by_db.get(&db_idx)
                    && keys > 0
                {
                    if db_idx != 0 {
                        crate::redis_rdb::write_selectdb(&mut resize_buf, db_idx);
                    }
                    crate::redis_rdb::write_resizedb(&mut resize_buf, keys as u64, expires as u64);
                }
            }
            if stats_by_db.keys().any(|&d| d != 0) {
                crate::redis_rdb::write_selectdb(&mut resize_buf, 0);
            }
            if !resize_buf.is_empty() && chunk_tx.send_async(Some(resize_buf)).await.is_err() {
                return Err(WRITER_GONE.to_string());
            }
        }
        let history = self.start_save_images().await?;
        let mut guard = SaveImagesGuard {
            router: self,
            armed: true,
        };
        // Shards stream in turn (each finishes before the next starts), so
        // pieces from different shards never interleave.
        for sid in 0..self.num_shards {
            loop {
                if crate::connection::RDB_BGSAVE_ABORTED.load(Ordering::SeqCst) {
                    return Err(SAVE_ABORTED.to_string());
                }
                let step = if sid == self.shard_id {
                    let step = crate::shard::save_image_step(self);
                    crate::mailbox::yield_now().await;
                    step
                } else {
                    let (tx, rx) = flume::bounded(1);
                    self.senders[sid]
                        .send(ShardMessage::SaveImageStep { responder: tx })
                        .map_err(|_| format!("shard {sid} is not reachable"))?;
                    rx.recv_async()
                        .await
                        .unwrap_or_else(|_| Err(format!("shard {sid} did not return its data")))
                };
                let (piece, done) = step.map_err(|e| format!("shard {sid}: {e}"))?;
                if !piece.is_empty() && chunk_tx.send_async(Some(piece)).await.is_err() {
                    return Err(WRITER_GONE.to_string());
                }
                // `rdb-key-save-delay`: lets tests act while a save runs,
                // however fast this build walks the images.
                crate::aof::rewrite_key_save_delay().await;
                if done {
                    break;
                }
            }
        }
        // Every shard removed its image with its last piece.
        guard.armed = false;
        if crate::connection::RDB_BGSAVE_ABORTED.load(Ordering::SeqCst) {
            return Err(SAVE_ABORTED.to_string());
        }
        Ok(history)
    }

    /// Starts every shard's SAVE image at one point (see
    /// [`Self::produce_rdb_chunks`]); returns the replication history that
    /// matches them, if any. On an error no image is left installed.
    async fn start_save_images(&self) -> Result<Option<(String, u64, usize)>, String> {
        let hub = crate::replication::get_replication_hub(self.base_port);
        let apply = if hub.is_slave() {
            Some(hub.lock_apply().await)
        } else {
            None
        };
        let history_before = hub.saved_history();
        let paused = self.pause_cross_shard_writes().await;
        let mut guard = SaveImagesGuard {
            router: self,
            armed: true,
        };
        let mut first_err = crate::shard::start_save_image(&self.local_db.borrow())
            .err()
            .map(|e| format!("shard {}: {}", self.shard_id, e));
        let mut responders = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid == self.shard_id {
                continue;
            }
            let (tx, rx) = flume::bounded(1);
            if sender
                .send(ShardMessage::StartSaveImage { responder: tx })
                .is_ok()
            {
                responders.push((sid, rx));
            } else {
                first_err.get_or_insert(format!("shard {sid} is not reachable"));
            }
        }
        for (sid, rx) in responders {
            match rx.recv_async().await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    first_err.get_or_insert(format!("shard {sid}: {e}"));
                }
                Err(_) => {
                    first_err.get_or_insert(format!("shard {sid} did not start its image"));
                }
            }
        }
        drop(paused);
        let history_after = hub.saved_history();
        drop(apply);
        if let Some(e) = first_err {
            return Err(e);
        }
        guard.armed = false;
        Ok(history_before.filter(|h| Some(h) == history_after.as_ref()))
    }

    /// Body of the `rdb-writer` thread: header, chunks, EOF + CRC64, fsync,
    /// atomic rename. A channel closed without the `None` terminator aborts.
    fn rdb_writer(
        tmp_filename: &std::path::Path,
        filename: &std::path::Path,
        header: &[u8],
        chunks: flume::Receiver<Option<Vec<u8>>>,
    ) -> Result<(), String> {
        use std::io::Write;
        let file = std::fs::File::create(tmp_filename).map_err(|e| e.to_string())?;
        let mut out = std::io::BufWriter::with_capacity(1 << 20, file);

        out.write_all(header).map_err(|e| e.to_string())?;
        let mut crc = crate::table::crc64(header);
        loop {
            match chunks.recv() {
                Ok(Some(chunk)) => {
                    if !chunk.is_empty() {
                        crc = crate::table::crc64_update(crc, &chunk);
                        out.write_all(&chunk).map_err(|e| e.to_string())?;
                    }
                }
                Ok(None) => break,
                Err(_) => return Err("save aborted".to_string()),
            }
        }

        let eof = [0xFF];
        crc = crate::table::crc64_update(crc, &eof);
        out.write_all(&eof).map_err(|e| e.to_string())?;
        out.write_all(&crc.to_le_bytes())
            .map_err(|e| e.to_string())?;
        let file = out.into_inner().map_err(|e| e.error().to_string())?;
        file.sync_all().map_err(|e| e.to_string())?;
        std::fs::rename(tmp_filename, filename).map_err(|e| e.to_string())?;
        let _ = crate::aof::sync_parent_dir(filename);
        Ok(())
    }

    pub fn my_id(&self) -> String {
        crate::cluster::get_cluster_hub(self.base_port).my_id()
    }

    pub fn my_shard_id(&self) -> String {
        crate::cluster::get_cluster_hub(self.base_port).my_shard_id()
    }

    pub fn cluster_meet(&self, ip: String, port: u16) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_meet(&ip, port)
    }

    pub fn cluster_nodes(&self) -> String {
        crate::cluster::get_cluster_hub(self.base_port).cluster_nodes()
    }

    pub fn cluster_info(&self) -> String {
        crate::cluster::get_cluster_hub(self.base_port).cluster_info()
    }

    pub fn cluster_failover(&self, force: bool) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_failover(force)
    }

    pub fn cluster_reset(&self, hard: bool) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_reset(hard)
    }

    pub fn cluster_forget(&self, node_id: &str) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_forget(node_id)
    }

    pub fn cluster_replicate(&self, node_id: &str) -> Result<(String, u16), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_replicate(node_id)
    }

    pub fn cluster_slots(&self, out: &mut Vec<u8>) {
        crate::cluster::get_cluster_hub(self.base_port).cluster_slots(out, self.num_shards);
    }

    pub fn cluster_shards(&self, out: &mut Vec<u8>) {
        crate::cluster::get_cluster_hub(self.base_port).cluster_shards(out);
    }

    pub fn cluster_links(&self, out: &mut Vec<u8>) {
        crate::cluster::get_cluster_hub(self.base_port).cluster_links(out);
    }

    pub fn cluster_addslots(&self, slots: &[u16]) -> Result<(), String> {
        let res = crate::cluster::get_cluster_hub(self.base_port).cluster_addslots(slots);
        if res.is_ok() {
            for &s in slots {
                self.set_slot_state(s, crate::shard::SlotState::Stable);
                self.set_slot_owner(s, slot_to_shard(s, self.num_shards));
            }
        }
        res
    }

    pub fn cluster_delslots(&self, slots: &[u16]) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_delslots(slots)
    }

    pub fn cluster_addslotsrange(&self, ranges: &[(u16, u16)]) -> Result<(), String> {
        let res = crate::cluster::get_cluster_hub(self.base_port).cluster_addslotsrange(ranges);
        if res.is_ok() {
            for &(start, end) in ranges {
                for s in start..=end {
                    self.set_slot_state(s, crate::shard::SlotState::Stable);
                    self.set_slot_owner(s, slot_to_shard(s, self.num_shards));
                }
            }
        }
        res
    }

    pub fn cluster_delslotsrange(&self, ranges: &[(u16, u16)]) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_delslotsrange(ranges)
    }
}

#[cfg(test)]
mod tests;
