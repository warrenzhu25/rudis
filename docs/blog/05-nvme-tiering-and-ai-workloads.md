> **Language:** **English** | [中文](zh-CN/05-nvme-tiering-and-ai-workloads.md)

# Part 5: Beyond RAM — NVMe Tiered Storage, HNSW Vector Search, and AI / vLLM Workloads

*Part 5 of [How Rudis Works Internally](README.md).*

Classic Redis/Valkey workloads are small keys (sessions, counters, rate limiters) that fit in RAM.
Modern AI inference infrastructure is the opposite: **1–4 MiB vLLM / LMCache KV-cache tensor
blocks** that quickly outgrow host DRAM, alongside **sub-millisecond vector similarity lookups**
for LLM semantic caching and agent memory.

This post digs into the internals of `src/tiering.rs` (per-shard `io_uring` NVMe tiering, 4 KB
`SmallBins`, dual memory thresholds, and `CachePadded<ShardRealMem>` allocator accounting) and
`src/search.rs` (multi-shard HNSW fan-out + RRF hybrid search).

---

## 1. Per-Shard NVMe Tiered Storage (`src/tiering.rs`)

When `--maxmemory` and `--tier-path /mnt/nvme/rudis` are set, each shard opens its own NVMe
backing file and runs an independent `TierManager` — preserving Rudis's shared-nothing architecture
all the way down to NVMe queues.

### Avoiding 4 KB Write Amplification with `SmallBins`
NVMe `O_DIRECT` requires 4 KB-aligned I/O (`PAGE_SIZE = 4096`). Writing a 500-byte cold value into
its own 4 KB disk block would waste 87% of SSD space and bandwidth. Rudis splits tiered records at
`SMALL_VALUE_LIMIT = 2048`:
- **Small values (`<= 2 KiB`):** packed together into 4 KB **`SmallBins`** pages (`TIER` magic
  header) and flushed in batches.
- **Large values (`> 2 KiB`, e.g. 1–4 MiB KV-cache chunks):** written directly as aligned extents
  with zero extra packing overhead.

### Two-Threshold Hysteresis: Offload vs. Streaming Cold Reads
A naive tiering engine thrashes when RAM is near `maxmemory`: reading a cold key promotes it back
into RAM, which immediately forces another key to spill to NVMe. Rudis avoids thrashing with two
watermarks (`src/tiering.rs:47-48`):
- **`offload_threshold_pct` (default `60%`):** background cooling begins spilling cold keys to NVMe
  and decommitting their RAM.
- **`upload_threshold_pct` (default `80%`):** when RAM is above 80% of `maxmemory`, cold `GET`s
  switch to **streaming reads** (`streaming_reads`) — serving the value directly from NVMe without
  re-promoting it into RAM!

### Exact Cross-Shard `maxmemory` Without Cross-Shard Locking (`ShardRealMem`)
How does Shard 0 know total server memory across 8 shards without sending 7 RPCs on every `SET`?
Each shard publishes its own memory into a **`CachePadded<ShardRealMem>`** slot (one 64-byte cache
line per shard, zero false sharing):

```rust
pub struct ShardRealMem {
    /// Thread's allocated minus freed bytes (`allocator::thread_net_bytes`).
    /// May be negative when memory allocated on an ingress thread is freed here!
    pub net: AtomicI64,
    /// Reusable arena holes/slack inside this shard's table; subtracted so
    /// evicting a key counts immediately without waiting for jemalloc decay.
    pub slack: AtomicI64,
}
```

Every 100 ms, Rudis recalibrates `unattributed` against jemalloc's process-wide `stats.allocated`
and subtracts `aof_buffer_bytes` (like Redis, AOF buffers don't trigger eviction). Result: O(1)
lock-free `maxmemory` checks that never drift from real allocator RSS.

---

## 2. vLLM / LMCache KV-Cache Offloading

LMCache offloads prefix KV-cache blocks (1–4 MiB chunks) over Redis `SET`/`GET` so multiple vLLM
workers share prefilled prompts. Rudis's `CompactStr::Shared(Box<Bytes>)` (`>= SHARE_MIN`) avoids
copying megabyte payloads on `GET` and replication.

- **4 MiB `SET` throughput:** **5.26 GB/s** on Rudis vs. **5.03 GB/s** on Valkey (**1.05×**).
- **Runnable benchmark (`examples/lmcache_bench/kv_cache_bench.py`):** Even from single-process
  zero-dependency Python (8 threads), Rudis sustains **2.77 GB/s `SET` (p50 = 1.80 ms)** and
  **2.31 GB/s `GET` (p50 = 2.39 ms)** on 1 MiB blocks.
- **Production guide:** [`docs/vllm-kv-cache.md`](../vllm-kv-cache.md) covers RAM + NVMe L2/L3
  sizing, Kubernetes HA, and zero-downtime `SIGHUP` TLS certificate rotation (`3631ea2`).

---

## 3. Multi-Shard HNSW Vector Search & LLM Semantic Cache (`src/search.rs`)

Behind `--enable-experimental-commands yes`, Rudis implements `FT.CREATE`, `FT.SEARCH`, HNSW
vector indexing (`FLOAT32`, `COSINE` / `L2` / `IP`), `TAG` pre-filtering, and hybrid BM25 + KNN
Reciprocal Rank Fusion (`RRF`):
- Every shard indexes its own local keys (`Hash` / `JSON`), so index updates stay lock-free on the
  owning shard.
- A query like `FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]"` fans out to all
  shards in parallel, runs pre-filtered HNSW on each shard, and merges the top-`k` scores on the
  coordinating shard.
- **Measured (`examples/semantic_cache/semantic_cache.py`, 503 64-dim vectors, 4 shards):**
  **p50 = 0.71 ms**, **p99 = 1.77 ms**.

---

## 4. Multi-Tenant & Adversarial OOM Hardening

1. **Bounded global `SCRIPT_CACHE` (`74ff0d9`):** capped at 10,000 scripts / 64 MiB.
2. **Lua VM hard memory limit (`set_memory_limit` in `src/scripting.rs`):** runaway Lua scripts
   return a clean error instead of triggering the kernel OOM killer.
3. **Bounded `FT.SEARCH` KNN `K` (`e2e_commands.rs`):** fuzzing caught `KNN 9223372036854775807`
   attempting a multi-exabyte allocation; `K` is now strictly capped at parse time.

---

*Next up: [Part 6: Testing a Database Like It Owes You Money](06-testing-and-engineering-discipline.md).*
