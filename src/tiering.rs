use bytes::Bytes;
use parking_lot::RwLock;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};

use crate::table::TieredPointer;

/// Magic header for tiered disk records: "TIER"
pub const TIER_MAGIC: &[u8; 4] = b"TIER";

/// Direct I/O and SmallBins page size (4 KB)
pub const PAGE_SIZE: usize = 4096;

/// Threshold below which records are packed into 4KB SmallBins
pub const SMALL_VALUE_LIMIT: usize = 2048;

/// Per-port shared statistics for tiered storage
#[derive(Debug)]
pub struct TieringStats {
    pub tiered_keys: AtomicU64,
    pub tiered_bytes: AtomicU64,
    pub ram_saved_bytes: AtomicU64,
    pub disk_reads: AtomicU64,
    pub disk_writes: AtomicU64,
    pub dead_bytes: AtomicU64,
    pub cooled_keys: AtomicU64,
    pub decommit_count: AtomicU64,
    pub max_memory: AtomicU64,
    /// INFO used_memory_peak and when it was reached (unix seconds).
    pub peak_used: AtomicU64,
    pub peak_time: AtomicU64,
    pub ram_hits: AtomicU64,
    pub ram_misses: AtomicU64,
    pub total_stashes: AtomicU64,
    pub total_fetches: AtomicU64,
    pub total_deletes: AtomicU64,
    pub coalesced_reads: AtomicU64,
    pub bin_pages: AtomicU64,
    pub streaming_reads: AtomicU64,
    pub gc_reclaimed_bytes: AtomicU64,
    pub gc_cycles: AtomicU64,
    pub offload_threshold_pct: AtomicU64, // e.g. 60 (trigger background offload when memory >= 60% maxmemory)
    pub upload_threshold_pct: AtomicU64, // e.g. 80 (stream cold reads without promotion when memory >= 80% maxmemory)
    /// `used_memory` of each shard, published by the shard itself after
    /// write batches and on its cron tick, so any shard can compare the total
    /// against `maxmemory` without messaging the others. One cache line per
    /// shard so publishing doesn't contend.
    pub shard_used: Box<[crate::mailbox::CachePadded<AtomicU64>]>,
    /// Number of shards publishing into `shard_used`.
    pub num_shards: AtomicUsize,
    /// Each shard thread's allocator-measured memory, published alongside
    /// `shard_used`. Unlike `shard_used` (the table's estimate, used to
    /// split eviction fairly between shards), this counts every byte the
    /// thread allocated, so the server-wide total can't drift from what the
    /// allocator holds. See [`TieringStats::real_used_total`].
    pub shard_real: Box<[crate::mailbox::CachePadded<ShardRealMem>]>,
    /// Allocated bytes not charged to any shard thread (other threads,
    /// allocator caches), recalibrated every 100 ms against jemalloc's
    /// process-wide `stats.allocated` while this is the only server in the
    /// process. Zero otherwise.
    pub unattributed: AtomicI64,
    /// Bytes of this server's AOF buffers (see `aof::AofWriter`): like
    /// Redis's AOF buffer they don't count toward maxmemory.
    pub aof_buffer_bytes: AtomicI64,
    /// Full-sync snapshots being built or sent to replicas. Eviction
    /// pauses meanwhile (see [`SnapshotEvictionPause`]).
    pub snapshots_in_progress: std::sync::atomic::AtomicUsize,
    /// Shards whose tier file opened at startup: tiering works only on
    /// those (TIER INFO `tier_enabled` is 1 only if it is every shard).
    pub tier_shards_open: std::sync::atomic::AtomicUsize,
    /// Whether shards publish allocator counts into `shard_real`. Set by a
    /// running server; routers built directly (unit tests) publish the
    /// table's estimate there instead, since their thread's allocator
    /// counts include whatever else the test thread allocated.
    pub real_accounting: AtomicBool,
}

/// One shard's published allocator usage.
#[derive(Debug, Default)]
pub struct ShardRealMem {
    /// The shard thread's allocated minus freed bytes since it started (see
    /// [`crate::allocator::thread_net_bytes`]). Negative when it freed more
    /// than it allocated (memory allocated elsewhere and freed here).
    pub net: AtomicI64,
    /// Bytes the shard's table holds allocated but free for reuse (arena
    /// holes and slack), which an eviction makes available without handing
    /// back to the allocator. Subtracted so evicting a key counts at once.
    pub slack: AtomicI64,
}

/// Shards beyond this share the last `shard_used` slot (sums stay correct
/// only up to this many shards; far above any realistic core count).
pub const MAX_PUBLISHED_SHARDS: usize = 1024;

impl Default for TieringStats {
    fn default() -> Self {
        Self {
            tiered_keys: AtomicU64::new(0),
            tiered_bytes: AtomicU64::new(0),
            ram_saved_bytes: AtomicU64::new(0),
            disk_reads: AtomicU64::new(0),
            disk_writes: AtomicU64::new(0),
            dead_bytes: AtomicU64::new(0),
            cooled_keys: AtomicU64::new(0),
            decommit_count: AtomicU64::new(0),
            max_memory: AtomicU64::new(0),
            peak_used: AtomicU64::new(0),
            peak_time: AtomicU64::new(0),
            ram_hits: AtomicU64::new(0),
            ram_misses: AtomicU64::new(0),
            total_stashes: AtomicU64::new(0),
            total_fetches: AtomicU64::new(0),
            total_deletes: AtomicU64::new(0),
            coalesced_reads: AtomicU64::new(0),
            bin_pages: AtomicU64::new(0),
            streaming_reads: AtomicU64::new(0),
            gc_reclaimed_bytes: AtomicU64::new(0),
            gc_cycles: AtomicU64::new(0),
            offload_threshold_pct: AtomicU64::new(60),
            upload_threshold_pct: AtomicU64::new(80),
            shard_used: (0..MAX_PUBLISHED_SHARDS)
                .map(|_| crate::mailbox::CachePadded(AtomicU64::new(0)))
                .collect(),
            num_shards: AtomicUsize::new(1),
            shard_real: (0..MAX_PUBLISHED_SHARDS)
                .map(|_| crate::mailbox::CachePadded(ShardRealMem::default()))
                .collect(),
            unattributed: AtomicI64::new(0),
            aof_buffer_bytes: AtomicI64::new(0),
            snapshots_in_progress: std::sync::atomic::AtomicUsize::new(0),
            tier_shards_open: std::sync::atomic::AtomicUsize::new(0),
            real_accounting: AtomicBool::new(false),
        }
    }
}

impl TieringStats {
    /// Raises INFO used_memory_peak to `used` if it is higher.
    pub fn note_used_memory(&self, used: u64) {
        if used > self.peak_used.load(Ordering::Relaxed) {
            let prev = self.peak_used.fetch_max(used, Ordering::Relaxed);
            if used > prev {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs());
                self.peak_time.store(now, Ordering::Relaxed);
            }
        }
    }

    /// CONFIG RESETSTAT: the peak restarts from the current usage.
    pub fn reset_peak(&self, used: u64) {
        self.peak_used.store(0, Ordering::Relaxed);
        self.note_used_memory(used);
    }

    /// Publishes `shard`'s current `used_memory`. Only writes the cache line
    /// when the value changed.
    #[inline]
    pub fn publish_shard_used(&self, shard: usize, used: usize) {
        let slot = &self.shard_used[shard.min(MAX_PUBLISHED_SHARDS - 1)];
        if slot.load(Ordering::Relaxed) != used as u64 {
            slot.store(used as u64, Ordering::Relaxed);
        }
    }

    /// The `used_memory` shard `shard` last published.
    #[inline]
    pub fn published_shard_used(&self, shard: usize) -> usize {
        self.shard_used[shard.min(MAX_PUBLISHED_SHARDS - 1)].load(Ordering::Relaxed) as usize
    }

    /// Sum of the published per-shard `used_memory`, optionally skipping one
    /// shard (whose fresh value the caller adds itself).
    #[inline]
    pub fn published_used_total(&self, skip: Option<usize>) -> usize {
        let n = self
            .num_shards
            .load(Ordering::Relaxed)
            .clamp(1, MAX_PUBLISHED_SHARDS);
        self.shard_used[..n]
            .iter()
            .enumerate()
            .filter(|(i, _)| Some(*i) != skip)
            .map(|(_, v)| v.load(Ordering::Relaxed) as usize)
            .sum()
    }

    /// Publishes `shard`'s allocator usage (see [`ShardRealMem`]).
    #[inline]
    pub fn publish_shard_real(&self, shard: usize, net: i64, slack: usize) {
        let slot = &self.shard_real[shard.min(MAX_PUBLISHED_SHARDS - 1)];
        if slot.net.load(Ordering::Relaxed) != net {
            slot.net.store(net, Ordering::Relaxed);
        }
        let slack = slack as i64;
        if slot.slack.load(Ordering::Relaxed) != slack {
            slot.slack.store(slack, Ordering::Relaxed);
        }
    }

    #[inline]
    fn published_shards(&self) -> &[crate::mailbox::CachePadded<ShardRealMem>] {
        let n = self
            .num_shards
            .load(Ordering::Relaxed)
            .clamp(1, MAX_PUBLISHED_SHARDS);
        &self.shard_real[..n]
    }

    /// Server-wide memory in use by the allocator's count: every shard's
    /// published net minus its reusable table slack, plus the unattributed
    /// remainder, optionally skipping one shard (whose fresh value the
    /// caller adds itself). Can be negative only transiently when a shard
    /// is skipped.
    #[inline]
    pub fn real_used_total(&self, skip: Option<usize>) -> i64 {
        self.published_shards()
            .iter()
            .enumerate()
            .filter(|(i, _)| Some(*i) != skip)
            .map(|(_, m)| m.net.load(Ordering::Relaxed) - m.slack.load(Ordering::Relaxed))
            .sum::<i64>()
            + self.unattributed.load(Ordering::Relaxed)
            - self.not_counted_for_evict()
    }

    /// Memory that doesn't count toward maxmemory, as in Redis: replication
    /// buffers (full-sync images, pieces in flight, replicas' output
    /// buffers) and the AOF buffers. INFO reports it as
    /// `mem_not_counted_for_evict`, and includes it in `used_memory`.
    #[inline]
    pub fn not_counted_for_evict(&self) -> i64 {
        crate::shard::SYNC_IMAGE_BYTES
            .load(Ordering::Relaxed)
            .max(0)
            + self.aof_buffer_bytes.load(Ordering::Relaxed).max(0)
    }

    /// Whether eviction is paused for a full-sync snapshot.
    #[inline]
    pub fn eviction_paused(&self) -> bool {
        self.snapshots_in_progress.load(Ordering::Relaxed) != 0
    }

    /// Sets the unattributed remainder so the shard nets plus it equal
    /// `global_allocated` (jemalloc's process-wide count).
    pub fn calibrate_unattributed(&self, global_allocated: usize) {
        let nets: i64 = self
            .published_shards()
            .iter()
            .map(|m| m.net.load(Ordering::Relaxed))
            .sum();
        self.unattributed
            .store(global_allocated as i64 - nets, Ordering::Relaxed);
    }

    /// TIER INFO's `tier_enabled` (1 only if every one of `num_shards`
    /// shards opened its tier file) and the number that did.
    pub fn tier_enabled(&self, num_shards: usize) -> (u8, usize) {
        let open = self.tier_shards_open.load(Ordering::Relaxed);
        (u8::from(open >= num_shards.max(1)), open)
    }

    pub fn reset_counters(&self) {
        self.tiered_keys.store(0, Ordering::Relaxed);
        self.tiered_bytes.store(0, Ordering::Relaxed);
        self.ram_saved_bytes.store(0, Ordering::Relaxed);
        self.disk_reads.store(0, Ordering::Relaxed);
        self.disk_writes.store(0, Ordering::Relaxed);
        self.dead_bytes.store(0, Ordering::Relaxed);
        self.cooled_keys.store(0, Ordering::Relaxed);
        self.decommit_count.store(0, Ordering::Relaxed);
        self.ram_hits.store(0, Ordering::Relaxed);
        self.ram_misses.store(0, Ordering::Relaxed);
        self.total_stashes.store(0, Ordering::Relaxed);
        self.total_fetches.store(0, Ordering::Relaxed);
        self.total_deletes.store(0, Ordering::Relaxed);
        self.coalesced_reads.store(0, Ordering::Relaxed);
        self.bin_pages.store(0, Ordering::Relaxed);
        self.streaming_reads.store(0, Ordering::Relaxed);
        self.gc_reclaimed_bytes.store(0, Ordering::Relaxed);
        self.gc_cycles.store(0, Ordering::Relaxed);
    }
}

/// Bumped whenever `maxmemory`, `maxmemory-policy` or the dataset is reset
/// (FLUSHALL/FLUSHDB), so back-offs computed under the old state (e.g.
/// "nothing evictable") are not reused.
pub static MAXMEMORY_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[inline]
pub fn bump_maxmemory_epoch() {
    MAXMEMORY_EPOCH.fetch_add(1, Ordering::Relaxed);
}

#[inline]
pub fn maxmemory_epoch() -> u64 {
    MAXMEMORY_EPOCH.load(Ordering::Relaxed)
}

#[inline]
pub fn set_max_memory(port: u16, bytes: u64) {
    with_tier_stats(port, |s| s.max_memory.store(bytes, Ordering::Relaxed));
    bump_maxmemory_epoch();
}

#[inline]
pub fn get_max_memory(port: u16) -> u64 {
    with_tier_stats(port, |s| s.max_memory.load(Ordering::Relaxed))
}

#[inline]
pub fn set_offload_threshold_pct(port: u16, pct: u64) {
    with_tier_stats(port, |s| {
        s.offload_threshold_pct
            .store(pct.min(100), Ordering::Relaxed)
    });
}

#[inline]
pub fn get_offload_threshold_pct(port: u16) -> u64 {
    with_tier_stats(port, |s| s.offload_threshold_pct.load(Ordering::Relaxed))
}

#[inline]
pub fn set_upload_threshold_pct(port: u16, pct: u64) {
    with_tier_stats(port, |s| {
        s.upload_threshold_pct
            .store(pct.min(100), Ordering::Relaxed)
    });
}

#[inline]
pub fn get_upload_threshold_pct(port: u16) -> u64 {
    with_tier_stats(port, |s| s.upload_threshold_pct.load(Ordering::Relaxed))
}

pub fn format_bytes_human(bytes: u64) -> String {
    if bytes < 1024 {
        format!("{}B", bytes)
    } else if bytes < 1024 * 1024 {
        format!("{:.2}K", bytes as f64 / 1024.0)
    } else if bytes < 1024 * 1024 * 1024 {
        format!("{:.2}M", bytes as f64 / (1024.0 * 1024.0))
    } else {
        format!("{:.2}G", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
    }
}

pub fn parse_memory_bytes(s: &str) -> Option<u64> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let lower = s.to_lowercase();
    let (num_part, multiplier) = if lower.ends_with("gb") {
        (&lower[..lower.len() - 2], 1024 * 1024 * 1024)
    } else if lower.ends_with('g') {
        (&lower[..lower.len() - 1], 1024 * 1024 * 1024)
    } else if lower.ends_with("mb") {
        (&lower[..lower.len() - 2], 1024 * 1024)
    } else if lower.ends_with('m') {
        (&lower[..lower.len() - 1], 1024 * 1024)
    } else if lower.ends_with("kb") {
        (&lower[..lower.len() - 2], 1024)
    } else if lower.ends_with('k') {
        (&lower[..lower.len() - 1], 1024)
    } else if lower.ends_with('b') {
        (&lower[..lower.len() - 1], 1)
    } else {
        (lower.as_str(), 1)
    };
    num_part.trim().parse::<u64>().ok().map(|n| n * multiplier)
}

/// Servers started in this process (tests run several in-process).
static SERVERS_IN_PROCESS: AtomicUsize = AtomicUsize::new(0);

/// Records that a server started in this process.
pub fn register_server() {
    SERVERS_IN_PROCESS.fetch_add(1, Ordering::Relaxed);
}

/// Whether exactly one server ever started in this process, so jemalloc's
/// process-wide counters describe it alone.
pub fn sole_server_in_process() -> bool {
    SERVERS_IN_PROCESS.load(Ordering::Relaxed) == 1
}

static TIER_STATS: RwLock<Option<HashMap<u16, Arc<TieringStats>>>> = RwLock::new(None);

thread_local! {
    /// Per-thread copy of `TIER_STATS` entries. A port's `Arc` is never
    /// replaced (see [`reset_tier_stats`]), so a cached entry stays valid.
    /// Saves every shard a read lock (an atomic RMW on one cache line shared
    /// by all shards) and an `Arc` clone per access on the command path.
    static TIER_STATS_TLS: std::cell::RefCell<Vec<(u16, Arc<TieringStats>)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Runs `f` on the port's stats without taking the global lock (after the
/// first access on this thread) and without cloning the `Arc`.
#[inline]
pub fn with_tier_stats<R>(port: u16, f: impl FnOnce(&TieringStats) -> R) -> R {
    TIER_STATS_TLS.with(|cache| {
        if let Some((_, s)) = cache.borrow().iter().find(|(p, _)| *p == port) {
            return f(s);
        }
        let stats = get_tier_stats_locked(port);
        let r = f(&stats);
        cache.borrow_mut().push((port, stats));
        r
    })
}

pub fn get_tier_stats(port: u16) -> Arc<TieringStats> {
    TIER_STATS_TLS.with(|cache| {
        if let Some((_, s)) = cache.borrow().iter().find(|(p, _)| *p == port) {
            return s.clone();
        }
        let stats = get_tier_stats_locked(port);
        cache.borrow_mut().push((port, stats.clone()));
        stats
    })
}

fn get_tier_stats_locked(port: u16) -> Arc<TieringStats> {
    if let Some(stats) = TIER_STATS.read().as_ref().and_then(|m| m.get(&port)) {
        return stats.clone();
    }
    let mut map = TIER_STATS.write();
    let entry = map.get_or_insert_with(HashMap::new);
    entry
        .entry(port)
        .or_insert_with(|| Arc::new(TieringStats::default()))
        .clone()
}

/// Resets tiering statistics for the specified port in-place.
///
/// CAUTION: `Router` instances hold a cached `Arc<TieringStats>` clone initialized at startup
/// for zero-lock tiering reads. This function mutates the existing `Arc<TieringStats>` counters
/// in-place rather than replacing or removing the map entry, ensuring that active `Router`
/// instances observe the reset and do not keep an orphaned, un-resettable reference.
pub fn reset_tier_stats(port: u16) {
    if let Some(stats) = TIER_STATS.read().as_ref().and_then(|m| m.get(&port)) {
        stats.reset_counters();
    }
}

/// Dragonfly-inspired OpManager: Read Coalescing and In-Flight Stash Protection
pub struct OpManager {
    /// In-flight page reads: page_start offset -> list of subscriber responder channels
    pub in_flight_reads: RefCell<HashMap<u64, Vec<flume::Sender<Result<Rc<Vec<u8>>, String>>>>>,
    /// Tracks total in-flight stash bytes for write backpressure
    pub pending_stash_bytes: AtomicUsize,
}

impl Default for OpManager {
    fn default() -> Self {
        Self::new()
    }
}

impl OpManager {
    pub fn new() -> Self {
        Self {
            in_flight_reads: RefCell::new(HashMap::new()),
            pending_stash_bytes: AtomicUsize::new(0),
        }
    }

    pub fn start_pending_stash(&self, size: usize) {
        self.pending_stash_bytes.fetch_add(size, Ordering::Relaxed);
    }

    pub fn finish_pending_stash(&self, size: usize) {
        self.pending_stash_bytes.fetch_sub(size, Ordering::Relaxed);
    }

    pub fn check_write_backpressure(&self) -> bool {
        self.pending_stash_bytes.load(Ordering::Relaxed) > 16 * 1024 * 1024
    }

    /// Read a 4KB page from disk with coalescing.
    /// If multiple reads request the same 4KB page simultaneously, they share a single
    /// disk read operation and a single DMA buffer.
    pub async fn read_page_coalesced(
        &self,
        file: &Rc<monoio::fs::File>,
        page_start: u64,
        stats: &TieringStats,
    ) -> Result<Rc<Vec<u8>>, io::Error> {
        let (rx, _is_initiator) = {
            let mut in_flight = self.in_flight_reads.borrow_mut();
            if let Some(waiters) = in_flight.get_mut(&page_start) {
                stats.coalesced_reads.fetch_add(1, Ordering::Relaxed);
                let (tx, rx) = flume::bounded(1);
                waiters.push(tx);
                (Some(rx), false)
            } else {
                in_flight.insert(page_start, Vec::new());
                (None, true)
            }
        };

        if let Some(rx) = rx {
            let res = rx
                .recv_async()
                .await
                .map_err(|e| io::Error::other(e.to_string()))?;
            return res.map_err(io::Error::other);
        }

        // Initiator executes the physical read
        let buf = vec![0u8; PAGE_SIZE];
        let (res, data) = file.read_exact_at(buf, page_start).await;
        let result = match res {
            Ok(()) => {
                stats.disk_reads.fetch_add(1, Ordering::Relaxed);
                Ok(Rc::new(data))
            }
            Err(e) => Err(e.to_string()),
        };

        let waiters = self
            .in_flight_reads
            .borrow_mut()
            .remove(&page_start)
            .unwrap_or_default();
        for tx in waiters {
            let _ = tx.send(result.clone());
        }

        result.map_err(io::Error::other)
    }
}

/// Metadata item within a SmallBin 4KB page
#[derive(Clone, Debug)]
pub struct SmallBinItem {
    pub key: Bytes,
    pub offset_in_page: u16,
    pub length: u32,
    pub value_type: u8,
}

/// An active in-memory 4096-byte SmallBin accumulator
pub struct ActiveBin {
    pub page_index: u64,
    pub buffer: Vec<u8>,
    pub items: Vec<SmallBinItem>,
}

impl ActiveBin {
    pub fn new(page_index: u64) -> Self {
        Self {
            page_index,
            buffer: Vec::with_capacity(PAGE_SIZE),
            items: Vec::new(),
        }
    }

    pub fn can_fit(&self, record_len: usize) -> bool {
        self.buffer.len() + record_len <= PAGE_SIZE
    }

    pub fn append(&mut self, key: Bytes, record: &[u8], val_type: u8) -> SmallBinItem {
        let offset = self.buffer.len() as u16;
        let length = record.len() as u32;
        self.buffer.extend_from_slice(record);
        let item = SmallBinItem {
            key,
            offset_in_page: offset,
            length,
            value_type: val_type,
        };
        self.items.push(item.clone());
        item
    }

    pub fn seal(mut self) -> (Vec<u8>, Vec<SmallBinItem>) {
        if self.buffer.len() < PAGE_SIZE {
            self.buffer.resize(PAGE_SIZE, 0);
        }
        (self.buffer, self.items)
    }
}

/// Manages active small bin aggregation and page occupancy tracking
pub struct SmallBinsManager {
    pub active_bin: Option<ActiveBin>,
    /// Live items per page, counted from the moment each is appended, so
    /// items that die before their bin is written are not lost track of.
    pub page_active_counts: HashMap<u64, usize>,
    pub dead_pages: Vec<u64>,
    /// Sealed bins whose write is in flight. Reads are served from here
    /// until the page is on disk, and the page is not retired meanwhile.
    pub flushing: HashMap<u64, Vec<u8>>,
}

impl Default for SmallBinsManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SmallBinsManager {
    pub fn new() -> Self {
        Self {
            active_bin: None,
            page_active_counts: HashMap::new(),
            dead_pages: Vec::new(),
            flushing: HashMap::new(),
        }
    }

    /// Appends to the active bin, which the caller has made fit the record.
    fn append_to_active(&mut self, key: Bytes, record: &[u8], val_type: u8) -> (u64, SmallBinItem) {
        let ab = self
            .active_bin
            .as_mut()
            .expect("caller installs an active bin that fits");
        let page_index = ab.page_index;
        let item = ab.append(key, record, val_type);
        *self.page_active_counts.entry(page_index).or_insert(0) += 1;
        (page_index, item)
    }

    pub fn decrement_page_key(&mut self, page_index: u64, stats: &TieringStats) {
        if let Some(count) = self.page_active_counts.get_mut(&page_index)
            && *count > 0
        {
            *count -= 1;
            if *count == 0 {
                self.retire_if_unused(page_index, stats);
            }
        }
    }

    /// Queues a page with no live items for GC, unless it is still the
    /// active bin or being written (then the flush retires it).
    fn retire_if_unused(&mut self, page_index: u64, stats: &TieringStats) {
        let in_memory = self
            .active_bin
            .as_ref()
            .is_some_and(|ab| ab.page_index == page_index)
            || self.flushing.contains_key(&page_index);
        if !in_memory && self.page_active_counts.get(&page_index) == Some(&0) {
            self.page_active_counts.remove(&page_index);
            stats
                .dead_bytes
                .fetch_add(PAGE_SIZE as u64, Ordering::Relaxed);
            self.dead_pages.push(page_index);
        }
    }

    /// The record's bytes if its page is not (yet) on disk.
    fn bytes_in_memory(&self, ptr: TieredPointer) -> Option<Vec<u8>> {
        let len = ptr.length as usize;
        let offset_in_page = (ptr.offset % PAGE_SIZE as u64) as usize;
        let page_index = ptr.offset / PAGE_SIZE as u64;
        let buf = match &self.active_bin {
            Some(ab) if ab.page_index == page_index => &ab.buffer,
            _ => self.flushing.get(&page_index)?,
        };
        buf.get(offset_in_page..offset_in_page + len)
            .map(|b| b.to_vec())
    }
}

/// Keeps a stash counted as pending until it ends, however it ends, so a
/// failed write cannot leave its bytes counted toward write backpressure.
struct PendingStash<'a> {
    op_manager: &'a OpManager,
    len: usize,
}

impl<'a> PendingStash<'a> {
    fn start(op_manager: &'a OpManager, len: usize) -> Self {
        op_manager.start_pending_stash(len);
        Self { op_manager, len }
    }
}

impl Drop for PendingStash<'_> {
    fn drop(&mut self) {
        self.op_manager.finish_pending_stash(self.len);
    }
}

pub struct ShardTierManager {
    pub shard_id: usize,
    pub port: u16,
    pub file: Rc<monoio::fs::File>,
    pub current_offset: Cell<u64>,
    pub preallocated_len: Cell<u64>,
    pub path: PathBuf,
    pub stats: Arc<TieringStats>,
    pub op_manager: Rc<OpManager>,
    pub small_bins: RefCell<SmallBinsManager>,
    pub is_direct_io: bool,
    pub free_pages: RefCell<Vec<u64>>,
    pub free_extents: RefCell<Vec<(u64, u64)>>,
    /// Cached read-only fd for `read_ptr_sync` (avoids per-read `open`/`close` syscalls).
    pub sync_read_file: std::fs::File,
}

/// Takes the tier file for this process and empties it. Nothing outlives
/// a run: RDB and AOF store values, not tier pointers, so whatever an earlier
/// run left is garbage and would otherwise be kept (and appended after)
/// forever. The lock keeps a second server configured with the same file
/// from truncating or overwriting the first one's live data.
fn claim_tier_file(file: &std::fs::File, path: &Path) -> io::Result<()> {
    // `try_lock` is an exclusive, non-blocking `flock` on Linux.
    if let Err(e) = file.try_lock() {
        let err = match e {
            std::fs::TryLockError::Error(err) => err,
            std::fs::TryLockError::WouldBlock => io::Error::from(io::ErrorKind::WouldBlock),
        };
        return Err(io::Error::new(
            err.kind(),
            format!(
                "tier file {} is in use by another server: {}",
                path.display(),
                err
            ),
        ));
    }
    file.set_len(0)
}

impl ShardTierManager {
    pub async fn open(shard_id: usize, port: u16, dir: &Path) -> io::Result<Self> {
        use std::os::unix::fs::OpenOptionsExt;
        let _ = std::fs::create_dir_all(dir);
        let path = dir.join(format!("tier_shard_{}.db", shard_id));

        let direct_io_enabled = std::env::var("RUDIS_DIRECT_IO")
            .map(|v| v != "0")
            .unwrap_or(false);
        // Opened with std (a one-off at startup) so the file can be locked
        // and truncated through std's safe API, then handed to monoio.
        let open_std = |direct: bool| {
            let mut opts = std::fs::OpenOptions::new();
            opts.read(true).write(true).create(true).truncate(false);
            if direct {
                opts.custom_flags(libc::O_DIRECT);
            }
            opts.open(&path)
        };
        let (std_file, is_direct) = if direct_io_enabled {
            match open_std(true) {
                Ok(f) => (f, true),
                Err(_) => (open_std(false)?, false),
            }
        } else {
            (open_std(false)?, false)
        };
        claim_tier_file(&std_file, &path)?;
        let sync_read_file = std::fs::File::open(&path)?;
        let file = monoio::fs::File::from_std(std_file)?;
        let stats = get_tier_stats(port);
        Ok(Self {
            shard_id,
            port,
            file: Rc::new(file),
            current_offset: Cell::new(0),
            preallocated_len: Cell::new(0),
            path,
            stats,
            op_manager: Rc::new(OpManager::new()),
            small_bins: RefCell::new(SmallBinsManager::new()),
            is_direct_io: is_direct,
            free_pages: RefCell::new(Vec::new()),
            free_extents: RefCell::new(Vec::new()),
            sync_read_file,
        })
    }

    /// Punches a hole in the physical NVMe storage at the given offset and length,
    /// releasing allocated physical disk blocks back to the OS via FALLOC_FL_PUNCH_HOLE.
    pub fn punch_hole(
        file: &monoio::fs::File,
        offset: u64,
        length: u64,
        stats: &TieringStats,
    ) -> bool {
        use std::os::unix::io::AsRawFd;
        let fd = file.as_raw_fd();
        // SAFETY: fallocate(2) takes no pointers; `fd` belongs to `file`, which is
        // borrowed for the call and therefore open.
        let ret = unsafe {
            libc::fallocate(
                fd,
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                offset as libc::off_t,
                length as libc::off_t,
            )
        };
        if ret == 0 {
            stats
                .gc_reclaimed_bytes
                .fetch_add(length, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Run a garbage collection cycle on completely dead SmallBins pages.
    pub fn run_gc(&self) -> usize {
        let dead = {
            let mut bins = self.small_bins.borrow_mut();
            std::mem::take(&mut bins.dead_pages)
        };
        let count = dead.len();
        for page_idx in &dead {
            let offset = page_idx * PAGE_SIZE as u64;
            Self::punch_hole(&self.file, offset, PAGE_SIZE as u64, &self.stats);
            self.free_pages.borrow_mut().push(*page_idx);
        }
        if count > 0 {
            self.stats.gc_cycles.fetch_add(1, Ordering::Relaxed);
        }
        count * PAGE_SIZE
    }

    #[inline]
    pub fn ensure_preallocated(&self, needed_end: u64) {
        if needed_end > self.preallocated_len.get() {
            use std::os::unix::io::AsRawFd;
            let chunk = 64 * 1024 * 1024u64; // 64 MB chunks
            let new_len = needed_end.div_ceil(chunk) * chunk;
            let old_len = self.preallocated_len.get();
            let fd = self.file.as_raw_fd();
            // Only the new range: allocating from 0 would fill every hole
            // that GC punched below the old end.
            // SAFETY: fallocate(2)/ftruncate(2) take no pointers; `fd` belongs to
            // `self.file`, which outlives this call.
            unsafe {
                if libc::fallocate(
                    fd,
                    0,
                    old_len as libc::off_t,
                    (new_len - old_len) as libc::off_t,
                ) != 0
                {
                    let _ = libc::ftruncate(fd, new_len as libc::off_t);
                }
            }
            self.preallocated_len.set(new_len);
        }
    }

    pub fn allocate_page(&self) -> u64 {
        if let Some(page_idx) = self.free_pages.borrow_mut().pop() {
            page_idx
        } else {
            let cur = self.current_offset.get();
            let next_page_idx = cur / PAGE_SIZE as u64;
            let new_end = cur + PAGE_SIZE as u64;
            self.current_offset.set(new_end);
            self.ensure_preallocated(new_end);
            next_page_idx
        }
    }

    pub fn allocate_extent(&self, aligned_len: usize) -> u64 {
        let req_len = aligned_len as u64;
        let mut extents = self.free_extents.borrow_mut();
        if let Some(idx) = extents.iter().position(|(_, len)| *len >= req_len) {
            let (offset, len) = extents.swap_remove(idx);
            if len > req_len {
                extents.push((offset + req_len, len - req_len));
            }
            offset
        } else {
            let offset = self.current_offset.get();
            let new_end = offset + req_len;
            self.current_offset.set(new_end);
            self.ensure_preallocated(new_end);
            offset
        }
    }

    /// Stash a single record onto disk.
    /// Values < 2048 bytes are packed into 4096-byte SmallBins with direct I/O alignment.
    /// Values >= 2048 bytes flush the active bin and write in aligned 4096-byte blocks.
    pub async fn stash_record(
        &self,
        key: &Bytes,
        val_payload: &[u8],
        val_type: u8,
    ) -> io::Result<TieredPointer> {
        if self.op_manager.check_write_backpressure() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "write backpressure: stash buffer full",
            ));
        }

        let record = encode_tiered_record(key, val_payload, val_type);
        let record_len = record.len();

        let _pending = PendingStash::start(&self.op_manager, record_len);

        if record_len < SMALL_VALUE_LIMIT {
            // Re-checked after every await: another stash may have installed
            // (and filled) a bin meanwhile, and replacing it would drop it
            // unwritten.
            loop {
                let active = self
                    .small_bins
                    .borrow()
                    .active_bin
                    .as_ref()
                    .map(|ab| ab.can_fit(record_len));
                match active {
                    Some(true) => break,
                    Some(false) => self.flush_active_bin().await?,
                    None => {
                        let next_page_idx = self.allocate_page();
                        self.small_bins.borrow_mut().active_bin =
                            Some(ActiveBin::new(next_page_idx));
                    }
                }
            }

            let (ptr, should_flush) = {
                let mut bins = self.small_bins.borrow_mut();
                let (page_idx, item) = bins.append_to_active(key.clone(), &record, val_type);
                let should_flush = !bins.active_bin.as_ref().is_some_and(|ab| ab.can_fit(64));
                let ptr = TieredPointer {
                    file_id: self.shard_id as u32,
                    offset: page_idx * PAGE_SIZE as u64 + item.offset_in_page as u64,
                    length: item.length,
                    value_type: item.value_type,
                };
                (ptr, should_flush)
            };

            if should_flush {
                self.flush_active_bin().await?;
            }

            self.stats.total_stashes.fetch_add(1, Ordering::Relaxed);
            Ok(ptr)
        } else {
            // Large record (>= 2KB)
            self.flush_active_bin().await?;

            let aligned_len = record_len.div_ceil(PAGE_SIZE) * PAGE_SIZE;
            let mut write_buf = record;
            if self.is_direct_io && write_buf.len() < aligned_len {
                write_buf.resize(aligned_len, 0);
            }
            let offset = self.allocate_extent(aligned_len);
            if let Err(e) = self.write_all_at(write_buf, offset).await {
                self.release_extent(offset, aligned_len as u64);
                return Err(e);
            }
            self.stats.disk_writes.fetch_add(1, Ordering::Relaxed);
            self.stats.total_stashes.fetch_add(1, Ordering::Relaxed);

            let ptr = TieredPointer {
                file_id: self.shard_id as u32,
                offset,
                length: record_len as u32,
                value_type: val_type,
            };
            Ok(ptr)
        }
    }

    pub async fn flush_active_bin(&self) -> io::Result<()> {
        let (page_idx, page_buf) = {
            let mut bins = self.small_bins.borrow_mut();
            let Some(ab) = bins.active_bin.take() else {
                return Ok(());
            };
            let page_idx = ab.page_index;
            let (page_buf, _) = ab.seal();
            bins.flushing.insert(page_idx, page_buf.clone());
            (page_idx, page_buf)
        };
        let page_offset = page_idx * PAGE_SIZE as u64;
        let res = self.write_all_at(page_buf, page_offset).await;
        {
            // On error the items keep their counts, so the page is still
            // reclaimed once they are deleted.
            let mut bins = self.small_bins.borrow_mut();
            bins.flushing.remove(&page_idx);
            bins.retire_if_unused(page_idx, &self.stats);
        }
        res?;
        self.stats.disk_writes.fetch_add(1, Ordering::Relaxed);
        self.stats.bin_pages.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Writes stashed data. In unit tests every write first yields once, so
    /// tests can deterministically run other work while a write is in flight
    /// (real I/O may or may not complete on the first poll).
    async fn write_all_at(&self, buf: Vec<u8>, offset: u64) -> io::Result<()> {
        #[cfg(test)]
        {
            let mut yielded = false;
            std::future::poll_fn(|cx| {
                if yielded {
                    std::task::Poll::Ready(())
                } else {
                    yielded = true;
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        self.file.write_all_at(buf, offset).await.0
    }

    /// Returns a large record's blocks to the allocator.
    fn release_extent(&self, offset: u64, aligned_len: u64) {
        if aligned_len == PAGE_SIZE as u64 {
            self.free_pages.borrow_mut().push(offset / PAGE_SIZE as u64);
        } else {
            self.free_extents.borrow_mut().push((offset, aligned_len));
        }
    }

    pub fn on_key_deleted(&self, ptr: TieredPointer) {
        if (ptr.length as usize) < SMALL_VALUE_LIMIT {
            let page_index = ptr.offset / PAGE_SIZE as u64;
            self.small_bins
                .borrow_mut()
                .decrement_page_key(page_index, &self.stats);
            self.stats
                .dead_bytes
                .fetch_add(ptr.length as u64, Ordering::Relaxed);
        } else {
            let aligned_len = (ptr.length as usize).div_ceil(PAGE_SIZE) * PAGE_SIZE;
            self.stats
                .dead_bytes
                .fetch_add(aligned_len as u64, Ordering::Relaxed);
            Self::punch_hole(&self.file, ptr.offset, aligned_len as u64, &self.stats);
            self.release_extent(ptr.offset, aligned_len as u64);
        }
    }

    /// Frees the old value's space like a delete (punching large extents,
    /// which otherwise stay allocated until reused) and fixes the counters.
    #[inline]
    pub fn on_key_overwritten(&self, ptr: TieredPointer, is_cooled: bool) {
        if is_cooled {
            self.stats.cooled_keys.fetch_sub(1, Ordering::Relaxed);
        } else {
            self.stats.tiered_keys.fetch_sub(1, Ordering::Relaxed);
        }
        self.stats.total_deletes.fetch_add(1, Ordering::Relaxed);
        self.on_key_deleted(ptr);
    }

    /// Resets the on-disk tier file and memory allocator structures back to
    /// empty (used on FLUSHDB, FLUSHALL, and master full-sync loads).
    pub fn reset(&self) {
        bump_maxmemory_epoch();
        {
            let mut bins = self.small_bins.borrow_mut();
            bins.active_bin = None;
            bins.flushing.clear();
            bins.page_active_counts.clear();
            bins.dead_pages.clear();
        }
        self.free_pages.borrow_mut().clear();
        self.free_extents.borrow_mut().clear();
        self.current_offset.set(0);
        self.preallocated_len.set(0);
        use std::os::unix::io::AsRawFd;
        // SAFETY: ftruncate(2) takes no pointers; `self.file` keeps the fd open.
        unsafe {
            libc::ftruncate(self.file.as_raw_fd(), 0);
        }
        reset_tier_stats(self.port);
    }

    pub fn read_ptr_sync(&self, ptr: TieredPointer) -> io::Result<(Bytes, Vec<u8>)> {
        use std::os::unix::fs::FileExt;
        if let Ok(sb) = self.small_bins.try_borrow()
            && let Some(data) = sb.bytes_in_memory(ptr)
        {
            return decode_tiered_record(&data, ptr.value_type);
        }

        let mut buf = vec![0u8; ptr.length as usize];
        self.sync_read_file.read_exact_at(&mut buf, ptr.offset)?;
        decode_tiered_record(&buf, ptr.value_type)
    }
}

pub fn read_tiered_record_sync(path: &Path, ptr: TieredPointer) -> io::Result<(Bytes, Vec<u8>)> {
    use std::os::unix::fs::FileExt;
    let file = std::fs::File::open(path)?;
    let mut buf = vec![0u8; ptr.length as usize];
    file.read_exact_at(&mut buf, ptr.offset)?;
    decode_tiered_record(&buf, ptr.value_type)
}

pub fn encode_tiered_record(key: &[u8], val_payload: &[u8], val_type: u8) -> Vec<u8> {
    let key_len = key.len() as u32;
    let val_len = val_payload.len() as u32;
    let total_len = 21 + key.len() + val_payload.len();
    let mut buf = Vec::with_capacity(total_len);

    // 1. Magic (4 bytes)
    buf.extend_from_slice(TIER_MAGIC);
    // 2. Value type (1 byte)
    buf.push(val_type);
    // 3. Key length (4 bytes)
    buf.extend_from_slice(&key_len.to_le_bytes());
    // 4. Value length (4 bytes)
    buf.extend_from_slice(&val_len.to_le_bytes());
    // 5. Checksum placeholder (8 bytes)
    buf.extend_from_slice(&[0u8; 8]);
    // 6. Key and Payload (zero extra Vec allocation)
    buf.extend_from_slice(key);
    buf.extend_from_slice(val_payload);

    let crc = xxhash_rust::xxh3::xxh3_64(&buf[21..]);
    buf[13..21].copy_from_slice(&crc.to_le_bytes());
    buf
}

pub fn decode_tiered_record(data: &[u8], expected_val_type: u8) -> io::Result<(Bytes, Vec<u8>)> {
    if data.len() < 21 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt tiered record header",
        ));
    }
    if &data[0..4] != TIER_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid tier magic",
        ));
    }
    let val_type = data[4];
    if val_type != expected_val_type {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "value type mismatch",
        ));
    }
    let key_len = u32::from_le_bytes(data[5..9].try_into().unwrap()) as usize;
    let val_len = u32::from_le_bytes(data[9..13].try_into().unwrap()) as usize;
    let expected_crc = u64::from_le_bytes(data[13..21].try_into().unwrap());

    if 21 + key_len + val_len > data.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt record length",
        ));
    }

    let body = &data[21..21 + key_len + val_len];
    let actual_crc = xxhash_rust::xxh3::xxh3_64(body);
    if actual_crc != expected_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "crc mismatch on tiered read",
        ));
    }

    let key = Bytes::copy_from_slice(&data[21..21 + key_len]);
    let val_payload = data[21 + key_len..21 + key_len + val_len].to_vec();
    Ok((key, val_payload))
}

pub async fn read_tiered_record(
    file: &Rc<monoio::fs::File>,
    op_manager: &OpManager,
    small_bins: Option<&RefCell<SmallBinsManager>>,
    ptr: TieredPointer,
    stats: &TieringStats,
) -> io::Result<(Bytes, Vec<u8>)> {
    let len = ptr.length as usize;
    if len < 21 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt tiered record header",
        ));
    }

    let offset_in_page = (ptr.offset % PAGE_SIZE as u64) as usize;
    let data: Vec<u8> = if offset_in_page + len <= PAGE_SIZE {
        let page_start = (ptr.offset / PAGE_SIZE as u64) * PAGE_SIZE as u64;
        let in_mem = small_bins.and_then(|sb| sb.borrow().bytes_in_memory(ptr));

        if let Some(d) = in_mem {
            d
        } else {
            let page_rc = op_manager
                .read_page_coalesced(file, page_start, stats)
                .await?;
            page_rc[offset_in_page..offset_in_page + len].to_vec()
        }
    } else {
        // Align offset and length to PAGE_SIZE so O_DIRECT reads never fail with EINVAL.
        let aligned_start = (ptr.offset / PAGE_SIZE as u64) * PAGE_SIZE as u64;
        let aligned_len = (offset_in_page + len).next_multiple_of(PAGE_SIZE);
        let buf = Vec::with_capacity(aligned_len);
        let (res, raw) = file.read_exact_at(buf, aligned_start).await;
        res?;
        stats.disk_reads.fetch_add(1, Ordering::Relaxed);
        raw[offset_in_page..offset_in_page + len].to_vec()
    };

    decode_tiered_record(&data, ptr.value_type)
}

#[cfg(test)]
/// Polls `a` once, then runs `b` to completion, then finishes `a`: `b`
/// runs while `a` waits on its first write (which always yields in unit
/// tests, see `ShardTierManager::write_all_at`).
pub(crate) async fn run_during_first_wait<A: std::future::Future, B: std::future::Future>(
    a: A,
    b: B,
) -> (A::Output, B::Output) {
    let mut a = std::pin::pin!(a);
    let mut first = None;
    std::future::poll_fn(|cx| {
        if let std::task::Poll::Ready(v) = a.as_mut().poll(cx) {
            first = Some(v);
        }
        std::task::Poll::Ready(())
    })
    .await;
    assert!(first.is_none(), "`a` finished without waiting on a write");
    let b_out = b.await;
    (a.await, b_out)
}

/// Pauses maxmemory eviction while a full-sync snapshot for a replica is
/// built and sent, like Redis, where the snapshot (a forked child's
/// copy-on-write pages) never counts toward `maxmemory`. Here it is built
/// in-process: the shards' chunks and the whole snapshot (about the
/// dataset's size, held more than once), with chunks allocated on one
/// thread and freed on another until the 100 ms recalibration. Counting
/// that, a replica attaching to a master at its limit made it evict all of
/// its keys. Dropping recalibrates the count first, so eviction resumes on
/// real numbers.
pub struct SnapshotEvictionPause {
    stats: std::sync::Arc<TieringStats>,
}

impl SnapshotEvictionPause {
    pub fn new(stats: std::sync::Arc<TieringStats>) -> Self {
        stats.snapshots_in_progress.fetch_add(1, Ordering::SeqCst);
        SnapshotEvictionPause { stats }
    }
}

impl Drop for SnapshotEvictionPause {
    fn drop(&mut self) {
        if sole_server_in_process()
            && let Some(global) = crate::allocator::global_allocated()
        {
            self.stats.calibrate_unattributed(global);
        }
        self.stats
            .snapshots_in_progress
            .fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_tier_enabled_only_when_every_shard_opened_its_file() {
        let stats = TieringStats::default();
        assert_eq!(stats.tier_enabled(2), (0, 0));
        stats.tier_shards_open.store(1, Ordering::Relaxed);
        assert_eq!(stats.tier_enabled(2), (0, 1));
        stats.tier_shards_open.store(2, Ordering::Relaxed);
        assert_eq!(stats.tier_enabled(2), (1, 2));
        // Counters reset (CONFIG RESETSTAT) keeps it.
        stats.reset_counters();
        assert_eq!(stats.tier_enabled(2), (1, 2));
    }

    use super::*;

    #[test]
    fn test_snapshot_pause_stops_eviction_until_dropped() {
        let stats = get_tier_stats(65_005);
        assert!(!stats.eviction_paused());
        let a = SnapshotEvictionPause::new(stats.clone());
        let b = SnapshotEvictionPause::new(stats.clone());
        assert!(stats.eviction_paused());
        drop(a);
        assert!(stats.eviction_paused(), "another snapshot is still running");
        drop(b);
        assert!(!stats.eviction_paused());
    }

    #[test]
    fn test_encode_decode_record_integrity() {
        let key = b"user:profile:1000";
        let val = b"{\"name\":\"alice\",\"score\":9999,\"metadata\":[1,2,3,4]}";
        let val_type = 0u8;

        let record = encode_tiered_record(key, val, val_type);
        assert!(record.len() > 21);
        assert_eq!(&record[0..4], TIER_MAGIC);
        assert_eq!(record[4], val_type);

        let (decoded_key, decoded_val) = decode_tiered_record(&record, val_type).unwrap();
        assert_eq!(decoded_key, Bytes::copy_from_slice(key));
        assert_eq!(decoded_val, val);
    }

    #[test]
    fn test_max_memory_parsing_and_formatting() {
        assert_eq!(parse_memory_bytes("1024"), Some(1024));
        assert_eq!(parse_memory_bytes("64k"), Some(64 * 1024));
        assert_eq!(parse_memory_bytes("128KB"), Some(128 * 1024));
        assert_eq!(parse_memory_bytes("16m"), Some(16 * 1024 * 1024));
        assert_eq!(parse_memory_bytes("2MB"), Some(2 * 1024 * 1024));
        assert_eq!(parse_memory_bytes("1g"), Some(1024 * 1024 * 1024));
        assert_eq!(parse_memory_bytes("4GB"), Some(4 * 1024 * 1024 * 1024));
        assert_eq!(parse_memory_bytes("invalid"), None);

        assert_eq!(format_bytes_human(500), "500B");
        assert_eq!(format_bytes_human(2048), "2.00K");
        assert_eq!(format_bytes_human(10 * 1024 * 1024), "10.00M");
        assert_eq!(format_bytes_human(2 * 1024 * 1024 * 1024), "2.00G");

        set_max_memory(0, 50 * 1024 * 1024);
        assert_eq!(get_max_memory(0), 50 * 1024 * 1024);
        set_max_memory(0, 0);
        assert_eq!(get_max_memory(0), 0);
    }

    #[test]
    fn test_small_bins_active_bin_packing() {
        let mut ab = ActiveBin::new(0);
        let rec1 = encode_tiered_record(b"k1", b"val1", 0);
        let rec2 = encode_tiered_record(b"k2", b"val2", 0);

        assert!(ab.can_fit(rec1.len()));
        let item1 = ab.append(Bytes::from("k1"), &rec1, 0);
        assert_eq!(item1.offset_in_page, 0);
        assert_eq!(item1.length as usize, rec1.len());

        assert!(ab.can_fit(rec2.len()));
        let item2 = ab.append(Bytes::from("k2"), &rec2, 0);
        assert_eq!(item2.offset_in_page as usize, rec1.len());

        let (page_buf, items) = ab.seal();
        assert_eq!(page_buf.len(), PAGE_SIZE);
        assert_eq!(items.len(), 2);
    }

    #[test]
    fn test_op_manager_in_flight_and_backpressure() {
        let op_mgr = OpManager::new();
        assert!(!op_mgr.check_write_backpressure());

        op_mgr.start_pending_stash(100);
        assert_eq!(op_mgr.pending_stash_bytes.load(Ordering::Relaxed), 100);
        op_mgr.finish_pending_stash(100);

        // Start pending stash up to backpressure limit (> 16MB)
        op_mgr.start_pending_stash(17 * 1024 * 1024);
        assert!(op_mgr.check_write_backpressure());

        // Finish pending stash relieves backpressure
        op_mgr.finish_pending_stash(17 * 1024 * 1024);
        assert!(!op_mgr.check_write_backpressure());
    }

    #[test]
    fn test_reset_tier_stats_in_place() {
        let port = 64999;
        let stats = get_tier_stats(port);
        stats.disk_reads.fetch_add(42, Ordering::Relaxed);
        stats.ram_hits.fetch_add(10, Ordering::Relaxed);
        assert_eq!(stats.disk_reads.load(Ordering::Relaxed), 42);

        reset_tier_stats(port);

        assert_eq!(stats.disk_reads.load(Ordering::Relaxed), 0);
        assert_eq!(stats.ram_hits.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_open_discards_stale_data_and_refuses_a_file_in_use() {
        let dir = std::env::temp_dir().join(format!("rudis_tier_claim_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tier_shard_0.db");
        // Left by an earlier run: nothing can reference it any more.
        std::fs::write(&path, vec![7u8; 3 * PAGE_SIZE + 5]).unwrap();
        let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let first = ShardTierManager::open(0, 55559, &dir).await.unwrap();
            assert_eq!(first.current_offset.get(), 0);
            assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);

            let ptr = first
                .stash_record(&Bytes::from_static(b"k"), b"live", 0)
                .await
                .unwrap();
            first.flush_active_bin().await.unwrap();
            // A second server on the same file must not wipe live data.
            let err = ShardTierManager::open(0, 55559, &dir).await.err().unwrap();
            assert!(err.to_string().contains("in use"), "{err}");
            assert_eq!(first.read_ptr_sync(ptr).unwrap().1, b"live");

            drop(first);
            // io_uring closes the dropped fd as an async op: let the ring run
            // until the flock is released. A fixed 5 ms wasn't always enough
            // with the whole suite running (the reopen found the file still
            // "in use").
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let again = loop {
                monoio::time::sleep(std::time::Duration::from_millis(5)).await;
                match ShardTierManager::open(0, 55559, &dir).await {
                    Err(e)
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            && std::time::Instant::now() < deadline => {}
                    r => break r.unwrap(),
                }
            };
            assert_eq!(again.current_offset.get(), 0);
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn tier_test_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("rudis_tier_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
            .enable_all()
            .build()
            .unwrap()
            .block_on(f)
    }

    #[test]
    fn test_concurrent_small_stashes_keep_every_record() {
        let dir = tier_test_dir("race");
        block_on(async {
            let m = ShardTierManager::open(0, 55560, &dir).await.unwrap();
            // Nearly fill the active bin so the next record does not fit.
            for k in ["f0", "f1"] {
                m.stash_record(&Bytes::from(k), &[b'f'; 1900], 0)
                    .await
                    .unwrap();
            }
            let (ka, kb) = (Bytes::from_static(b"a"), Bytes::from_static(b"b"));
            // `a` must flush the full bin first; `b` stashes meanwhile.
            let (pa, pb) = run_during_first_wait(
                m.stash_record(&ka, &[b'a'; 500], 0),
                m.stash_record(&kb, &[b'b'; 500], 0),
            )
            .await;
            m.flush_active_bin().await.unwrap();
            assert_eq!(m.read_ptr_sync(pa.unwrap()).unwrap().1, vec![b'a'; 500]);
            assert_eq!(m.read_ptr_sync(pb.unwrap()).unwrap().1, vec![b'b'; 500]);
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_record_readable_while_its_bin_is_written() {
        let dir = tier_test_dir("flushread");
        block_on(async {
            let m = ShardTierManager::open(0, 55561, &dir).await.unwrap();
            let ptr = m
                .stash_record(&Bytes::from_static(b"k"), b"v1", 0)
                .await
                .unwrap();
            let (flushed, read) = run_during_first_wait(
                m.flush_active_bin(),
                read_tiered_record(&m.file, &m.op_manager, Some(&m.small_bins), ptr, &m.stats),
            )
            .await;
            flushed.unwrap();
            assert_eq!(read.unwrap().1, b"v1");
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_page_reclaimed_when_items_die_before_their_bin_is_written() {
        let dir = tier_test_dir("activedel");
        block_on(async {
            let m = ShardTierManager::open(0, 55562, &dir).await.unwrap();
            let mut ptrs = Vec::new();
            for k in ["x", "y"] {
                ptrs.push(m.stash_record(&Bytes::from(k), b"val", 0).await.unwrap());
            }
            // Deleted while their page is still the active bin.
            for p in ptrs {
                m.on_key_deleted(p);
            }
            assert_eq!(m.run_gc(), 0, "the active page must not be reclaimed");
            m.flush_active_bin().await.unwrap();
            assert_eq!(m.run_gc(), PAGE_SIZE);
            assert_eq!(m.allocate_page(), 0, "the page is reused");
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_overwritten_large_value_is_punched() {
        let dir = tier_test_dir("overwrite");
        block_on(async {
            let m = ShardTierManager::open(0, 55563, &dir).await.unwrap();
            let ptr = m
                .stash_record(&Bytes::from_static(b"big"), &[b'z'; 5000], 0)
                .await
                .unwrap();
            m.stats.tiered_keys.fetch_add(1, Ordering::Relaxed);
            let before = m.stats.gc_reclaimed_bytes.load(Ordering::Relaxed);
            m.on_key_overwritten(ptr, false);
            assert_eq!(
                m.stats.gc_reclaimed_bytes.load(Ordering::Relaxed) - before,
                2 * PAGE_SIZE as u64
            );
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_growing_the_file_keeps_punched_holes() {
        use std::os::unix::fs::MetadataExt;
        let dir = tier_test_dir("prealloc");
        block_on(async {
            let m = ShardTierManager::open(0, 55564, &dir).await.unwrap();
            let allocated = || std::fs::metadata(&m.path).unwrap().blocks() * 512;
            m.ensure_preallocated(PAGE_SIZE as u64);
            let chunk = m.preallocated_len.get();
            if allocated() < chunk {
                return; // The filesystem does not preallocate; nothing to keep.
            }
            let hole = 1 << 20;
            assert!(ShardTierManager::punch_hole(&m.file, 0, hole, &m.stats));
            m.ensure_preallocated(chunk + 1);
            assert!(
                allocated() <= 2 * chunk - hole,
                "growth refilled the hole: {} allocated",
                allocated()
            );
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_free_extent_and_page_reuse() {
        let temp_dir = std::env::temp_dir().join(format!("rudis_tier_test_{}", std::process::id()));
        let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let manager = ShardTierManager::open(0, 55555, &temp_dir).await.unwrap();
            assert_eq!(manager.current_offset.get(), 0);

            // 1. Allocate page
            let p0 = manager.allocate_page();
            assert_eq!(p0, 0);
            assert_eq!(manager.current_offset.get(), PAGE_SIZE as u64);

            // 2. Free page and allocate again: should reuse p0 without advancing current_offset
            manager.free_pages.borrow_mut().push(p0);
            let p0_reused = manager.allocate_page();
            assert_eq!(p0_reused, 0);
            assert_eq!(manager.current_offset.get(), PAGE_SIZE as u64);

            // 3. Allocate extent
            let ext0 = manager.allocate_extent(PAGE_SIZE * 2);
            assert_eq!(ext0, PAGE_SIZE as u64);
            assert_eq!(manager.current_offset.get(), PAGE_SIZE as u64 * 3);

            // 4. Free extent and allocate again: should reuse ext0 without advancing current_offset
            manager
                .free_extents
                .borrow_mut()
                .push((ext0, PAGE_SIZE as u64 * 2));
            let ext0_reused = manager.allocate_extent(PAGE_SIZE * 2);
            assert_eq!(ext0_reused, ext0);
            assert_eq!(manager.current_offset.get(), PAGE_SIZE as u64 * 3);
        });

        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
