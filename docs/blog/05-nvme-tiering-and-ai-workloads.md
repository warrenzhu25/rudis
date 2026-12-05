> **Language:** **English** | [中文](zh-CN/05-nvme-tiering-and-ai-workloads.md)

# Part 5: Beyond RAM — NVMe Tiered Storage, HNSW Vector Search, and AI / vLLM Workloads

*Part 5 of [How Rudis Works Internally](README.md).*

For most of Redis's history, workloads were predictable: millions of tiny keys (user sessions,
rate-limit counters, leaderboards) that fit comfortably inside DRAM. Modern AI inference
infrastructure turns that assumption upside down. An LLM serving cluster running **vLLM +
LMCache** generates gigabytes of **1–4 MiB KV-cache tensor chunks** that rapidly exhaust GPU HBM
and host DRAM, while agentic pipelines need **sub-millisecond vector similarity lookups** with
metadata pre-filtering to avoid paying an LLM round trip for semantically identical prompts.

Rather than forcing teams to stitch together a separate cache, a separate NVMe spill store, and a
separate vector database, Rudis builds per-shard NVMe tiering and multi-shard HNSW vector search
directly into the same thread-per-core engine. This fifth part opens up `src/tiering.rs` and
`src/search.rs` to show how Rudis spills cold values to NVMe without 4 KiB write amplification or
RAM thrashing, how it tracks global `maxmemory` across 16 cores with zero locking, and how it
performs on real vLLM KV-cache and semantic-cache benchmarks.

---

## Per-Shard NVMe Tiered Storage (`src/tiering.rs`)

When Rudis starts with `--maxmemory` and `--tier-path /mnt/nvme/rudis`, each shard opens its own
private NVMe backing file and owns an independent `TierManager`. Just like the RAM path, there is
no shared disk queue and no cross-core lock anywhere on the NVMe path.

### Solving 4 KiB Write Amplification with `SmallBins`
High-performance NVMe tiering requires `O_DIRECT` I/O (bypassing the OS page cache so cold values
don't silently double-consume RAM as page cache!). The catch with `O_DIRECT` is that every read and
write must be aligned to `PAGE_SIZE = 4096` bytes. If you spill a 400-byte cold value into its own
4 KiB disk block, you throw away 90% of your SSD capacity and write bandwidth.

Rudis splits cold records at `SMALL_VALUE_LIMIT = 2048` (`src/tiering.rs:20`):
- **Small cold values (`<= 2 KiB`):** packed together into 4 KiB **`SmallBins`** pages (framed with
  the 4-byte `TIER` magic header) and flushed in batches, keeping SSD space utilization high and
  amortizing IOPS.
- **Large cold values (`> 2 KiB`, such as 1–4 MiB KV-cache blocks):** written directly as aligned
  multi-page extents with zero extra packing copy.

When a value is spilled to NVMe, the key stays in RAM inside `RudisFlatTable` and its 16-byte
`RudisValue` swaps from `CompactStr` to a compact `TieredPointer` (file offset + byte length).
Because keys stay in RAM, `EXISTS`, `TTL`, `EXPIRE`, and `SCAN` remain pure RAM operations; only a
value read (`GET`) touches NVMe asynchronously over `io_uring`, without stalling other connections
on the same core. `DEL`/`UNLINK` reclaims dead slab bytes for background GC, and `BGSAVE`
transparently hydrates tiered values into standard RDB records so backups stay 100% portable.

### Two-Watermark Hysteresis: Stopping RAM Thrashing Dead in Its Tracks
A classic trap in naive tiered stores is **promotion thrashing**. Suppose `maxmemory` is 64 GiB and
RAM is sitting at 99% full. A client reads a cold key from NVMe, the server promotes it back into
RAM, which pushes RAM over 100% and immediately forces *another* key to spill to NVMe — turning
every read into a read + write storm.

Rudis prevents thrashing with two distinct watermarks (`src/tiering.rs:47-48`):
1. **`offload_threshold_pct` (default `60%`):** Once RAM passes 60% of `maxmemory`, background
   cooling begins spilling cold values to NVMe and decommitting their RAM pages proactively.
2. **`upload_threshold_pct` (default `80%`):** Once RAM exceeds 80% of `maxmemory`, cold `GET`s
   automatically switch to **streaming reads** (`streaming_reads`) — reading the value from NVMe
   and streaming it straight to the client socket **without re-promoting it into RAM**. Hot keys
   stay hot, cold scans never evict your working set, and SSD write amplification stays flat.

### Lock-Free Global `maxmemory` Across 16 Cores (`CachePadded<ShardRealMem>`)
In a shared-nothing engine, `maxmemory` is a *global* server limit, yet checking memory on every
`SET` cannot afford 7–15 cross-core RPCs. Even trickier: because ingress core 0 allocates a
request's `Bytes` buffer and owning core 5 frees it, individual shards can have *negative* net
allocator deltas!

Rudis solves this with a cache-line-padded array of per-shard atomic counters (`src/tiering.rs:61-94`):

```rust
pub struct ShardRealMem {
    /// This shard thread's allocated minus freed bytes (`allocator::thread_net_bytes`).
    /// Can be negative when memory allocated on an ingress thread is freed here!
    pub net: AtomicI64,
    /// Bytes held allocated inside this shard's table but reusable right now
    /// (arena holes and slack); subtracted so an eviction counts immediately
    /// without waiting for jemalloc decay.
    pub slack: AtomicI64,
}
```

Each shard updates its own `CachePadded<ShardRealMem>` slot (64-byte aligned, zero false sharing)
after write batches and cron ticks. Summing `net - slack` across `N` cache lines plus
`unattributed` (recalibrated every 100 ms against jemalloc's process-wide `stats.allocated`) minus
`aof_buffer_bytes` (like Redis, AOF buffers don't trigger eviction) gives every shard an **O(1),
lock-free, drift-free** view of global memory — and ensures that evicting a key immediately frees
headroom even before jemalloc returns dirty pages to the OS.

---

## vLLM / LMCache KV-Cache Offloading in Practice

LMCache offloads prefix KV-cache blocks (typically 1–4 MiB per chunk) over standard Redis
`SET`/`GET` so multiple vLLM workers can share prefilled prompt states instead of recomputing
attention.

Two Rudis properties make it a natural fit for this workload:
1. **Zero-copy large values (`CompactStr::Shared(Box<Bytes>)`):** Values `>= SHARE_MIN` are
   reference-counted rather than cloned on `GET`, `BGSAVE`, or replication.
2. **Thread-per-core bandwidth scaling:** On 4 MiB `SET`s, Rudis reaches **5.26 GB/s** vs. Valkey's
   **5.03 GB/s (1.05×)**. Even from our zero-dependency single-process Python benchmark
   (`examples/lmcache_bench/kv_cache_bench.py`, 8 client threads, 1 MiB KV blocks), Rudis sustains
   **2.77 GB/s `SET` (p50 = 1.80 ms)** and **2.31 GB/s `GET` (p50 = 2.39 ms)**.

For production L2 (RAM) + L3 (NVMe) capacity sizing, Kubernetes HA, and zero-downtime `SIGHUP` TLS
certificate rotation (`3631ea2`), see [`docs/vllm-kv-cache.md`](../vllm-kv-cache.md).

---

## Multi-Shard HNSW Vector Search & LLM Semantic Caching (`src/search.rs`)

Enabled via `--enable-experimental-commands yes`, Rudis includes `FT.CREATE`, `FT.SEARCH`, HNSW
vector indexing (`FLOAT32`, `COSINE` / `L2` / `IP`), `TAG` pre-filtering, and hybrid BM25 + KNN
Reciprocal Rank Fusion (`RRF`).

Keeping with the shared-nothing architecture, each shard maintains its own HNSW graph over its
local keys (`Hash` / `JSON`). Index inserts on `HSET` stay completely lock-free on the owning
shard. When a client runs a filtered semantic lookup such as:

```redis
FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]" PARAMS 2 vec <f32-bytes> WITHSCORES NOCONTENT
```

the coordinating shard fans the query out across all shards in parallel, each shard runs
pre-filtered HNSW over its local graph, and the coordinator merges the per-shard top-`k` heaps.
Running our zero-dependency example (`examples/semantic_cache/semantic_cache.py`, 503 indexed
64-dim vectors across 4 shards) delivers **p50 = 0.71 ms** and **p99 = 1.77 ms** end-to-end.

---

## Hardening Against Multi-Tenant OOMs & Lua Sandbox Escapes

Before and right after tagging `v0.1.0`, our production security and fuzzing audits closed four
real-world multi-tenant vectors:

### Bug 1: Unbounded Global `SCRIPT_CACHE` Memory Growth (`74ff0d9`)

- **Background:** Rudis caches `EVAL` script source strings by SHA-1 in a process-wide
  `SCRIPT_CACHE` so subsequent `EVALSHA` calls avoid resending source code.
- **Problem:** Applications that accidentally interpolate dynamic IDs into `EVAL` source text
  (instead of passing them in `ARGV`) generated millions of unique SHA-1s, growing `SCRIPT_CACHE`
  without bound until the server OOM'd.
- **Fix:** Bounded `SCRIPT_CACHE` with FIFO eviction at **10,000 entries / 64 MiB**.
- **Outcome:** Pathological dynamic-`EVAL` traffic stays strictly capped under 64 MiB while hot
  `EVALSHA` scripts remain cached.

### Bug 2: Runaway Lua Heap Allocation & Sandbox Escape (`src/scripting.rs`)

- **Background:** `EVAL` and `FCALL` run embedded Lua 5.4 via `mlua`. Earlier builds initialized
  VMs with `Lua::new()` (`StdLib::ALL_SAFE`) and only stripped `dofile`, `loadfile`, `print`, and
  `os.*` (except `os.clock`).
- **Problem:** Two gaps existed: (1) `lua-time-limit` alone cannot stop a script that concatenates
  gigabytes of strings inside 200 ms before the timeout fires; and (2) `mlua`'s `StdLib::ALL_SAFE`
  still exposed `io` (`io.open`/`io.popen`), `package` (`package.loadlib`/`require`), and raw
  binary `load()` (allowing precompiled Lua 5.4 bytecode).
- **Fix:** Switched VM creation to `new_sandboxed_lua()` using `Lua::new_with(TABLE | STRING | UTF8
  | MATH | COROUTINE | OS)` so `IO`, `PACKAGE`, and `DEBUG` are never loaded into the C Lua state,
  wrapped `load` to enforce text-only `"t"` mode, and set a hard 256 MiB `set_memory_limit` cap.
- **Outcome:** Runaway scripts return a clean Lua OOM error instead of triggering the Linux OOM
  killer, and `test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` verifies that `io`,
  `package`, `require`, `debug`, `os.execute`, binary `load`, and `_G` mutations are all blocked in
  both `EVAL` and `FCALL`.

### Bug 3: `FT.SEARCH KNN 9223372036854775807` Fuzz-Discovered OOM (`e2e_commands.rs`)

- **Background:** `FT.SEARCH` parses `[KNN <K> @vec $param]` and pre-allocates a top-`K` result
  heap before scanning the HNSW graph.
- **Problem:** Fuzzing sent `KNN 9223372036854775807` (`i64::MAX`), causing the parser to attempt
  an unbounded heap allocation and crash the process.
- **Fix:** Strictly capped `K` at parse time before any allocation occurs.
- **Outcome:** Malformed or adversarial `KNN` queries are rejected immediately with a clean RESP
  error and zero excess allocation.

---

## Takeaways

Shared-nothing doesn't stop at DRAM. Extending the same per-shard isolation down to `io_uring` NVMe
files (with `SmallBins` packing, 60%/80% hysteresis watermarks, and cache-padded global memory
accounting) and up to multi-shard HNSW graphs lets one Rudis cluster serve classic caching, 1–4 MiB
vLLM KV-cache offloading, and sub-millisecond semantic caching side by side.

In [Part 6](06-testing-and-engineering-discipline.md), we pull back the curtain on the 5-layer
verification pyramid that keeps all of this trustworthy: 89 official Redis TCL suites, 7 SDKs,
24/7 chaos soak, 16-minute parallel CI, and 6-minute native multi-arch releases.
