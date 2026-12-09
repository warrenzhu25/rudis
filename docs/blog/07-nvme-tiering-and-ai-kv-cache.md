> **Language:** **English** | [中文](zh-CN/07-nvme-tiering-and-ai-kv-cache.md)

# Part 7: Beyond RAM — Per-Shard NVMe Tiered Storage and AI KV-Cache Offloading

*Part 7 of [How Rudis Works Internally](README.md).*

For most of Redis's history, workloads were predictable: millions of small keys (sessions, rate-limit counters, leaderboards) that fit comfortably inside DRAM. Modern AI inference infrastructure breaks that assumption. A cluster running **vLLM + LMCache** generates gigabytes of **1–4 MiB KV-cache tensor blocks** — the cached Key-Value attention tensors computed during LLM prompt processing, shared across workers so long prompts do not have to be recomputed — that rapidly exhaust GPU HBM and host DRAM. Meanwhile, large feature stores and session caches carry massive cold tails where keeping every byte pinned in RAM burns 10–20× more money than necessary.

Rudis solves this without asking operators to deploy a second storage system. By extending its shared-nothing, thread-per-core **`io_uring`** architecture (Linux's asynchronous I/O ring interface, which submits and completes disk operations without blocking the worker thread) straight down to NVMe SSDs (`src/tiering.rs`), each shard spills cold values asynchronously over **`O_DIRECT`** (a Linux file flag that bypasses the OS page cache so reads and writes go straight between user-space buffers and the SSD) without stalling hot DRAM traffic, without 4 KiB write amplification, and without promotion thrashing.

---

## 1. Background: Why DRAM Alone Fails — And Why OS Swap Is Worse

Look at the hardware economics of any modern cloud VM or bare-metal node: **DRAM costs roughly 10–20× more per gigabyte than enterprise NVMe SSDs**, and capacity per socket is tightly bounded. Meanwhile, a single Gen4 or Gen5 NVMe drive delivers **5–14 GB/s** of sequential bandwidth and hundreds of thousands of random IOPS at microsecond latency.

So why not let Linux swap cold pages to NVMe? Because **OS swap is catastrophic for a thread-per-core database**:

1. **Synchronous page-fault stalls:** Touching a swapped-out page blocks the entire OS thread inside the kernel until the SSD responds. In a thread-per-core engine, blocking one worker thread stalls *thousands* of unrelated hot-RAM connections multiplexed onto that same core.
2. **Page-cache double-accounting:** Spilling cold values through buffered file I/O instead of `O_DIRECT` lets Linux cache those "cold" blocks right back inside the OS page cache — silently consuming the very DRAM you tried to free.
3. **4 KiB write amplification:** `O_DIRECT` bypasses the page cache, but every read and write must be aligned to `PAGE_SIZE = 4,096` bytes. Writing a 400-byte cold value into its own 4 KiB disk block wastes 90% of SSD capacity and write endurance.

Rudis replaces OS swap with **application-managed, per-shard asynchronous `io_uring` NVMe tiering**.

---

## 2. Architecture: Per-Shard NVMe Tiering (`src/tiering.rs`)

When Rudis starts with `--maxmemory` and `--tier-path /mnt/nvme/rudis`, each shard opens its own private NVMe backing file and owns two thread-local components: a **`ShardTierManager`** (which manages spilled files, packing bins, and disk extents for that shard) and an **`OpManager`** (which tracks and deduplicates in-flight asynchronous disk operations). Just like the RAM path, there is no shared disk queue and no cross-core lock anywhere on the NVMe path.

```text
  Shard Worker (1 Physical Core, 1 Private io_uring Ring)
  ──────────────────────────────────────────────────────────────────────────
  Hot Key GET  ──► RudisFlatTable (RAM) ──► CompactStr ──► Reply immediately
                                                           (never waits on NVMe!)

  Cold Key GET ──► RudisFlatTable (RAM) ──► TieredPointer (offset, len)
                         │
                         ▼ OpManager::read_page_coalesced (single-flight 4 KiB dedup)
                   non-blocking io_uring SQE (O_DIRECT)
                         │
                         ▼ Private NVMe File
                     ├── SmallBins (4 KiB packed pages, <= 2 KiB values, "TIER" hdr)
                     └── Direct Extents (multi-page aligned, > 2 KiB / 1–4 MiB KV blocks)
                         │
                         ▼ io_uring CQE arrives (other connections never stalled)
                   RAM < 80%?  ──► Promote to RAM + Reply
                   RAM >= 80%? ──► streaming_reads: stream straight to socket (no promotion!)
```

### 2.1 `SmallBins` vs. Direct Extents

Rudis splits cold records at `2,048` bytes (`SMALL_VALUE_LIMIT` in `src/tiering.rs`):

- **Small cold values (`<= 2 KiB`):** Accumulated into an in-memory 4 KiB staging buffer (**`ActiveBin`** inside the shard's `SmallBins` packer), framed with a 4-byte `TIER` magic header and flushed in a single aligned `O_DIRECT` write. Packing multiple small values per page preserves SSD space efficiency and amortizes IOPS.
- **Large cold values (`> 2 KiB`, such as 1–4 MiB KV-cache tensors):** Written directly as aligned multi-page extents with zero extra packing copy.

Once spilled, the key itself remains in RAM inside the shard's hash table (`RudisFlatTable`), while its 16-byte value slot (`RudisValue`) transitions from an in-memory string (`CompactStr`) to a compact disk pointer (`TieredPointer`, storing the file offset and byte length). Metadata commands (`EXISTS`, `TTL`, `EXPIRE`, `SCAN`) remain 100% pure RAM operations. Only a value read (`GET`) submits an asynchronous `O_DIRECT` read on the shard's `io_uring` ring while the core keeps serving hot DRAM traffic for every other connection. `DEL`/`UNLINK` marks dead extents for background hole-punching GC, and `BGSAVE` transparently hydrates tiered values into standard RDB records so backups stay portable.

### 2.2 `OpManager`: Single-Flight Read Coalescing & Write Backpressure

When hundreds of concurrent clients request cold keys that happen to live inside the same 4 KiB `SmallBins` page (or the exact same cold key), naive async tiering fires duplicate `O_DIRECT` reads for the same page, burning IOPS and DMA buffers.

Each shard's `OpManager` (`src/tiering.rs`) solves both read storms and write floods:

- **Single-flight 4 KiB read coalescing (`read_page_coalesced`):** Maintains an in-flight map keyed by aligned page offset (`page_start`). Only the first coroutine submits the `io_uring` DMA read (`read_exact_at`); concurrent waiters subscribe to that page's waiter list and receive a reference-counted shared buffer (`Rc<Vec<u8>>`) the instant the single completion event (CQE) arrives — zero duplicate IOPS, zero duplicate DMA allocations.
- **In-flight stash backpressure (`pending_stash_bytes`):** Tracks total bytes currently queued to NVMe and engages backpressure once pending writes exceed `16 MiB` per shard, preventing background cooling from flooding the `io_uring` submission queue (SQ) or spiking DMA buffer memory.

### 2.3 Two-Watermark Hysteresis & `streaming_reads`

Naive tiered stores suffer from **promotion thrashing**: when RAM sits at 99% of `maxmemory`, promoting one cold key on `GET` pushes RAM over 100% and immediately forces another key to spill — turning every read into a read+write storm.

Rudis decouples spilling from promotion with two watermarks:

1. **`offload_threshold_pct` (default `60%`):** Background cooling begins spilling cold values to NVMe proactively once global memory crosses 60%, keeping headroom ready before bursts hit.
2. **`upload_threshold_pct` (default `80%`):** Above 80% of `maxmemory`, cold `GET`s automatically switch to **`streaming_reads`** — reading the value from NVMe and streaming it straight to the client socket **without promoting it back into RAM**. Hot working sets stay pinned in DRAM and cold scans never trigger eviction storms.

### 2.4 Zero-Copy Large-Value Sharing for 1–4 MiB vLLM / LMCache KV-Cache

In LLM serving, computing Key-Value (KV) attention tensors for long prompts ("prefill") is compute-bound. **LMCache** offloads prefix KV-cache chunks (**1–4 MiB** each) over standard Redis `SET`/`GET` so multiple vLLM workers share prefilled prompt states instead of recomputing attention.

Two Rudis design choices make 1–4 MiB payloads fast end-to-end:

1. **Zero-copy large values (`CompactStr::Shared(Box<Bytes>)`):** Values above the large-value sharing threshold (`SHARE_MIN`) are stored in reference-counted byte buffers rather than cloned on `GET`, `BGSAVE`, or replication, eliminating multi-megabyte `memcpy` spikes on the hot path.
2. **Direct aligned extents on NVMe:** When L2 DRAM fills up, 1–4 MiB KV-cache blocks spill cleanly to L3 NVMe as multi-page aligned extents without touching `SmallBins` packing.

---

## 3. Engineering Challenge: Lock-Free Global `maxmemory` Across Shards

In a shared-nothing engine, `maxmemory` is a *global* server ceiling, yet checking memory on every `SET` cannot afford cross-core RPCs. Worse, because an ingress core may allocate a request's `Bytes` buffer while the owning core frees it, an individual shard's net allocator delta can legitimately go **negative**.

Rudis solves this with a cache-line-padded array of per-shard atomic counters (`CachePadded<ShardRealMem>` in `src/tiering.rs`):

```rust
pub struct ShardRealMem {
    /// This shard thread's allocated minus freed bytes (`allocator::thread_net_bytes`).
    /// Can be negative when memory allocated on an ingress thread is freed here.
    pub net: AtomicI64,
    /// Bytes held allocated inside this shard's table but reusable right now
    /// (arena holes and slack); subtracted so an eviction or offload counts
    /// immediately without waiting for jemalloc page decay.
    pub slack: AtomicI64,
}
```

Each shard updates only its own 64-byte-aligned slot (zero false sharing) after write batches and periodic maintenance ticks. Summing `net - slack` across shards, adding an `unattributed` residual (recalibrated every `100 ms` against jemalloc's process-wide `stats.allocated`), and subtracting pending AOF buffer bytes (`aof_buffer_bytes`) gives every core an **O(1), lock-free, drift-free** view of global memory — and ensures that spilling a cold value to NVMe frees `maxmemory` headroom *immediately* without waiting for jemalloc's asynchronous dirty-page decay.

---

## 4. Deep Lessons & Trade-Offs

1. **Keep keys in RAM, spill only values.** Pinning keys and metadata in `RudisFlatTable` means `EXISTS`, `TTL`, `EXPIRE`, and `SCAN` never touch disk, and every cold `GET` knows the exact `(offset, len)` in a single RAM lookup. The trade-off is that NVMe tiering scales best when average value sizes exceed ~256 B; for billion-key metadata-only datasets with 8-byte values, key overhead still bounds RAM capacity.
2. **Coalescing and hysteresis matter as much as raw SSD bandwidth.** On a fast NVMe drive, raw sequential throughput is rarely the bottleneck — promotion thrashing and duplicate 4 KiB page reads are. `OpManager` read coalescing and the 60%/80% hysteresis gap keep tail latency flat under mixed `SET`/`GET` pressure.
3. **Subtracting allocator slack prevents false eviction storms.** Without tracking reusable arena holes (`slack`), jemalloc's lazy decay lags behind rapid spills, tricking the tiering engine into over-evicting hot keys.

---

## 5. Benchmarks & Reproduction

### 5.1 NVMe Tiered Storage Under Memory Pressure: Rudis vs. Dragonfly `v2.1`

Measured on a 32-physical-core Linux VM with server threads pinned to **4 physical cores**, `1,024 MB` `maxmemory`, and **350K × 4 KB keys (`1.43 GB` dataset)** forcing continuous NVMe offload and tiered reads (`docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json`):

| Workload (`350K × 4 KB`, 4 Cores) | Rudis Ops (K/s) | Dragonfly Ops (K/s) | Rudis BW (GB/s) | Dragonfly BW (GB/s) | Rudis P99 (ms) | Dragonfly P99 (ms) | Gain |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`SET` (Active NVMe Offload)** | **352** | 217 | **1.39** | 0.856 | — | — | **1.63×** |
| **`GET` (Tiered Read)** | **354** | 158 | **1.40** | 0.625 | **5.54** | 12.9 | **2.24×** |
| **`MIX 1:1` (`SET`/`GET`)** | **414** | 146 | **1.63** | 0.578 | **7.81** | 14.3 | **2.83×** |

Under mixed read/write memory pressure, Rudis sustains **`414K ops/s` (`2.83×` Dragonfly v2.1)** while cutting `GET` p99 latency by more than half (`5.54 ms` vs. `12.9 ms`).

### 5.2 vLLM / LMCache KV-Cache Throughput

- **4 MiB `SET` bandwidth:** Rudis reaches **`5.26 GB/s`** vs. Valkey's **`5.03 GB/s` (`1.05×`)**.
- **1 MiB KV-cache benchmark (`examples/lmcache_bench/kv_cache_bench.py`, 8 client threads):** **`2.77 GB/s` `SET`** (p50 `1.80 ms`) and **`2.31 GB/s` `GET`** (p50 `2.39 ms`).

For production L2 (RAM) + L3 (NVMe) capacity sizing and Kubernetes deployment, see [`docs/vllm-kv-cache.md`](../vllm-kv-cache.md).

### Reproducing Locally

```bash
cargo build --release
# Start Rudis with 1 GB RAM cap + NVMe tiering
./target/release/rudis --threads 4 --maxmemory 1024mb --tier-path /mnt/nvme/rudis
# Run the zero-dependency 1 MiB vLLM/LMCache KV-cache benchmark
python3 examples/lmcache_bench/kv_cache_bench.py --host 127.0.0.1 --port 6379
```

---

[← Part 6: Taming Skew, Transactions & Lua Sandbox](06-taming-skew-transactions-and-lua-sandbox.md) | [Series Index](README.md) | [Part 8: Search & HNSW Vector Engine →](08-search-and-hnsw-vector-engine.md)
