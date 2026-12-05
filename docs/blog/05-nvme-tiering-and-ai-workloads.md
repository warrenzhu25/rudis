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
directly into the same thread-per-core engine. This fifth part starts with the economics of DRAM
versus NVMe SSDs and opens up `src/tiering.rs` to show how Rudis spills cold values over `io_uring`
without blocking hot DRAM traffic, without 4 KiB write amplification, and without RAM thrashing.
We then cover lock-free global `maxmemory` accounting across 16 cores, real vLLM KV-cache
benchmarks, a first-principles walkthrough of RediSearch (inverted indexes + BM25) and HNSW vector
search + quantization inside `src/search.rs`, and three multi-tenant security/OOM bugs we closed
around `v0.1.0`.

---

## Why DRAM Alone Isn't Enough — And Why OS Swap Fails

Look at the economics of any modern cloud VM or bare-metal server: **DRAM costs roughly 10–20×
more per gigabyte than enterprise NVMe SSDs**, and its capacity per socket is tightly bounded.
Meanwhile, a single Gen4 or Gen5 NVMe drive delivers **5–14 GB/s** of throughput and hundreds of
thousands of random IOPS at microsecond-scale latency. For workloads with a hot working set and a
huge cold tail — session caches, feature stores, or LLM prefix KV-caches — keeping every single
cold value pinned in DRAM is pure waste.

So why not just let Linux swap cold memory to NVMe? Because **OS swap is catastrophic for an
in-memory database**:
1. **Thread stalls on page faults:** When a thread touches a swapped-out page, the entire OS thread
   blocks synchronously inside the kernel while the SSD fetches the page. In a thread-per-core
   engine, blocking one worker thread stalls *thousands* of unrelated hot-RAM connections multiplexed
   onto that core!
2. **Double-consuming RAM via page cache:** If you spill cold values using regular buffered file
   I/O instead of `O_DIRECT`, the Linux kernel caches those "cold" file blocks right back in DRAM
   inside the OS page cache — defeating the whole point of spilling them out of RAM.

Rudis's answer is **application-managed, asynchronous `io_uring` NVMe tiering** inside
`src/tiering.rs`.

---

## Per-Shard NVMe Tiered Storage (`src/tiering.rs`)

When Rudis starts with `--maxmemory` and `--tier-path /mnt/nvme/rudis`, each shard opens its own
private NVMe backing file and owns an independent `TierManager`. Just like the RAM path, there is
no shared disk queue and no cross-core lock anywhere on the NVMe path.

```text
  Shard Worker (1 Core, 1 io_uring Ring)
  ──────────────────────────────────────────────────────────────────────────
  Hot Key GET  ──► RudisFlatTable (RAM) ──► CompactStr ──► Reply immediately
                                                           (never waits on NVMe!)

  Cold Key GET ──► RudisFlatTable (RAM) ──► TieredPointer (offset, len)
                         │
                         ▼ (non-blocking io_uring SQE, O_DIRECT)
                   Private NVMe File:
                     ├── SmallBins (4 KiB packed pages, <= 2 KiB values, "TIER" hdr)
                     └── Direct Extents (multi-page aligned, > 2 KiB / 1–4 MiB KV blocks)
                         │
                         ▼ (io_uring CQE arrives; other connections never stalled)
                   RAM < 80%?  ──► Promote to RAM + Reply
                   RAM >= 80%? ──► streaming_reads: stream straight to socket (no promotion!)
```

### Solving 4 KiB Write Amplification with `SmallBins`

High-performance NVMe tiering requires **`O_DIRECT` I/O**, bypassing the OS page cache so cold
values never silently double-consume RAM as page cache. The catch with `O_DIRECT` is that every
read and write must be aligned to `PAGE_SIZE = 4096` bytes. If you spill a 400-byte cold value into
its own 4 KiB disk block, you throw away 90% of your SSD capacity and write bandwidth.

Rudis splits cold records at `SMALL_VALUE_LIMIT = 2048` (`src/tiering.rs:20`):
- **Small cold values (`<= 2 KiB`):** packed together into 4 KiB **`SmallBins`** pages (framed with
  the 4-byte `TIER` magic header) and flushed in batches, keeping SSD space utilization high and
  amortizing IOPS.
- **Large cold values (`> 2 KiB`, such as 1–4 MiB KV-cache blocks):** written directly as aligned
  multi-page extents with zero extra packing copy.

When a value is spilled to NVMe, the key itself stays in RAM inside `RudisFlatTable` and its
16-byte `RudisValue` swaps from `CompactStr` to a compact `TieredPointer` (file offset + byte
length). Because keys stay in RAM, metadata commands (`EXISTS`, `TTL`, `EXPIRE`, `SCAN`) remain
pure RAM operations. Only an actual value read (`GET`) submits an asynchronous `O_DIRECT` read to
the shard's `io_uring` ring, while the core keeps serving hot DRAM requests for every other
connection without missing a beat. `DEL`/`UNLINK` marks dead slab bytes for background GC, and
`BGSAVE` transparently hydrates tiered values into standard RDB records so backups stay 100%
portable.

### Two-Watermark Hysteresis: Stopping RAM Thrashing Dead in Its Tracks

A classic trap in naive tiered stores is **promotion thrashing**. Suppose `maxmemory` is 64 GiB
and RAM is sitting at 99% full. A client reads a cold key from NVMe, the server promotes it back
into RAM, which pushes RAM over 100% and immediately forces *another* key to spill to NVMe —
turning every single read into a read + write storm that burns SSD endurance and tanks throughput.

Rudis prevents thrashing with two distinct watermarks (`src/tiering.rs:47-48`):
1. **`offload_threshold_pct` (default `60%`):** Once RAM passes 60% of `maxmemory`, background
   cooling begins spilling cold values to NVMe and decommitting their RAM pages proactively, well
   before RAM hits the ceiling.
2. **`upload_threshold_pct` (default `80%`):** Once RAM exceeds 80% of `maxmemory`, cold `GET`s
   automatically switch to **streaming reads** (`streaming_reads`) — reading the value from NVMe
   and streaming it straight to the client socket **without re-promoting it into RAM**. Hot keys
   stay hot, cold scans never evict your working set, and SSD write amplification stays flat.

### Lock-Free Global `maxmemory` Across 16 Cores (`CachePadded<ShardRealMem>`)

In a shared-nothing engine, `maxmemory` is a *global* server limit, yet checking memory on every
`SET` cannot afford 7–15 cross-core RPCs. Even trickier: because ingress core 0 allocates a
request's `Bytes` buffer and owning core 5 frees it, individual shards can have **negative** net
allocator deltas!

Rudis solves this with a cache-line-padded array of per-shard atomic counters
(`src/tiering.rs:61-94`):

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

Each shard updates only its own `CachePadded<ShardRealMem>` slot (64-byte aligned, zero false
sharing) after write batches and cron ticks. Summing `net - slack` across `N` cache lines plus
`unattributed` (recalibrated every 100 ms against jemalloc's process-wide `stats.allocated`) minus
`aof_buffer_bytes` (matching Redis, where AOF buffers don't trigger eviction) gives every shard an
**O(1), lock-free, drift-free** view of global memory — and ensures that evicting or spilling a key
immediately frees headroom even before jemalloc returns dirty pages to the OS.

---

## vLLM / LMCache KV-Cache Offloading in Practice

In LLM inference, computing the Key-Value (KV) attention tensors for a long prompt ("prefill") is
compute-heavy and expensive. **LMCache** offloads prefix KV-cache blocks (typically **1–4 MiB** per
chunk) over standard Redis `SET`/`GET` so multiple vLLM workers can share prefilled prompt states
across requests instead of recomputing attention from scratch.

Two Rudis properties make it a natural fit for this workload:
1. **Zero-copy large values (`CompactStr::Shared(Box<Bytes>)`):** Values `>= SHARE_MIN` are
   reference-counted rather than cloned on `GET`, `BGSAVE`, or replication, avoiding multi-megabyte
   `memcpy` spikes on the hot path.
2. **Thread-per-core bandwidth scaling:** On 4 MiB `SET`s, Rudis reaches **5.26 GB/s** vs. Valkey's
   **5.03 GB/s (1.05×)**. Even from our zero-dependency single-process Python benchmark
   (`examples/lmcache_bench/kv_cache_bench.py`, 8 client threads, 1 MiB KV blocks), Rudis sustains
   **2.77 GB/s `SET` (p50 = 1.80 ms)** and **2.31 GB/s `GET` (p50 = 2.39 ms)**.

For production L2 (RAM) + L3 (NVMe) capacity sizing, Kubernetes HA, and zero-downtime `SIGHUP` TLS
certificate rotation (`3631ea2`), see [`docs/vllm-kv-cache.md`](../vllm-kv-cache.md).

---

## Full-Text Search, HNSW Vector Graphs, and Semantic Caching (`src/search.rs`)

Before looking at how Rudis runs search across shared-nothing shards, let's build a clear mental
model of the two search engines living inside `src/search.rs` — **RediSearch full-text search** and
**HNSW vector search** — and how modern vector databases compress embeddings with quantization.

### 1. RediSearch: Inverted Indexes and BM25
Suppose you have a million product descriptions or agent documents stored in Redis Hashes or JSON.
Scanning every document with a substring match on every query is O(N) — way too slow.

Full-text search solves this with an **inverted index**: instead of mapping `document -> words`,
you tokenize every document at write time and maintain a map from `word -> sorted posting list of
DocIds` (along with term frequencies and field weights). Finding all documents containing both
`"rust"` and `"uring"` becomes a fast intersection of two posting lists.

To rank matching documents by relevance, search engines use **BM25** (Best Matching 25), which
combines three intuitive signals:
- **Term Frequency (TF) with saturation:** A document mentioning `"uring"` 5 times is more relevant
  than one mentioning it once, but mentioning it 500 times shouldn't score 100× higher — BM25
  flattens out diminishing returns.
- **Inverse Document Frequency (IDF):** Rare words (`"memfd_create"`) carry far more weight than
  common words (`"the"`).
- **Document length normalization:** Matching a term in a concise 20-word title scores higher than
  matching it once inside a 10,000-word essay.

Metadata fields (`TAG` for exact-match categories like `@model:{gpt4o}` and `NUMERIC` for range
filters like `@timestamp:[1700000000 +inf]`) build compact lookup sets so queries can pre-filter
candidates before scoring.

### 2. HNSW Vector Graphs and Quantization
Keyword search fails when two prompts mean the same thing using different words (*"reset my
password"* vs. *"I forgot my login credentials"*). Modern AI pipelines convert text into dense
**embedding vectors** (e.g., 64 to 1,536 floating-point numbers) where semantic similarity equals
geometric closeness (`COSINE`, `L2` Euclidean distance, or `IP` inner product).

Finding the exact $k$ nearest neighbors (KNN) by comparing a query vector against every stored
vector takes $O(N \cdot d)$ math — fine for 1,000 vectors, far too slow for 10 million.
**HNSW (Hierarchical Navigable Small World)** solves this by building a multi-layer proximity graph
that behaves like a **skip list / express highway system in high-dimensional space**:
- **Top layers** are sparse long-range highways: search starts at the top and takes huge greedy
  hops straight into the right neighborhood of vector space.
- **Bottom layer (Layer 0)** contains every vector with dense local links: once you drop down to
  Layer 0, a bounded beam search explores the closest neighbors to find the top-$k$ matches in
  roughly $O(\log N)$ distance evaluations.
- Three knobs control the speed/accuracy/memory trade-off: **`M`** (max neighbors per node,
  default `16`), **`EF_CONSTRUCTION`** (search beam width while building the graph, default `200`),
  and **`EF_RUNTIME`** (search beam width at query time, default `10`).

**Why quantization matters for vector memory:** A single 1,536-dimensional `FLOAT32` vector takes
$1536 \times 4 = 6,144$ bytes (6 KiB) *before* graph links — meaning 10 million vectors need
~60 GiB of raw vector memory alone. Vector engines shrink that footprint using **quantization**:
- **Half-precision (`FLOAT16` / `BFLOAT16`):** 2 bytes per dimension (**2× smaller**), virtually
  lossless for modern neural embeddings.
- **Scalar Quantization (`SQ8` / `INT8` / `UINT8`):** maps each float into an 8-bit integer (**4×
  smaller**) with tiny recall impact.
- **Product Quantization (`PQ`) & Binary Quantization (`BQ`):** split vectors into sub-vectors
  mapped to codebook centroids (`PQ`, 8×–32× smaller) or compress each dimension to a single sign bit
  (`BQ`, 32× smaller), trading recall for extreme memory compression (often paired with re-ranking
  the top candidates).

### 3. How Rudis Runs Multi-Shard HNSW & Hybrid Search (`src/search.rs`)

Enabled via `--enable-experimental-commands yes`, Rudis implements `FT.CREATE`, `FT.SEARCH`, full
`TEXT` (BM25) / `NUMERIC` / `TAG` indexing, HNSW vector indexing (`COSINE` / `L2` / `IP`) with
native support for **`FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16`, `INT8`, and `UINT8`** vector
element types, `TAG` pre-filtering, and hybrid BM25 + KNN **Reciprocal Rank Fusion (`RRF`)**.

Keeping strictly with the shared-nothing architecture, **each shard maintains its own local HNSW
graph and inverted index over its own keys** (`Hash` / `JSON`). Index inserts on `HSET` stay
completely lock-free on the owning shard — zero global index locks!

```text
  Client ──► FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]"
                    │
                    ▼ Coordinating Shard (parallel fan-out)
        ┌───────────┼───────────┬───────────┐
        ▼           ▼           ▼           ▼
    [Shard 0]   [Shard 1]   [Shard 2]   [Shard 3]
    TAG filter  TAG filter  TAG filter  TAG filter
    + Local     + Local     + Local     + Local
    HNSW KNN    HNSW KNN    HNSW KNN    HNSW KNN
        │           │           │           │
        └───────────┴─────┬─────┴───────────┘
                          ▼
               Merge Per-Shard Top-K Heaps ──► Reply (p50 = 0.71 ms)
```

When a client runs a filtered semantic lookup such as:

```redis
FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]" PARAMS 2 vec <f32-bytes> WITHSCORES NOCONTENT
```

the coordinating shard fans the query out across all shards in parallel, each shard applies the
`TAG` pre-filter and runs HNSW over its local graph, and the coordinator merges the per-shard
top-`k` heaps. Running our zero-dependency example (`examples/semantic_cache/semantic_cache.py`,
503 indexed 64-dim vectors across 4 shards) delivers **p50 = 0.71 ms** and **p99 = 1.77 ms**
end-to-end.

---

## Hardening Against Multi-Tenant OOMs & Lua Sandbox Escapes

When a single cluster serves caching, KV-cache offloading, and search for multiple teams,
untrusted or buggy client inputs become a first-class reliability threat. Before and right after
tagging `v0.1.0`, our production security and fuzzing audits closed three real-world multi-tenant
vulnerabilities:

### Bug 1: Unbounded Global `SCRIPT_CACHE` Memory Growth (`74ff0d9`)

Rudis caches `EVAL` script source strings by SHA-1 in a process-wide `SCRIPT_CACHE` so subsequent
`EVALSHA` calls avoid resending source code. In production, however, applications sometimes
accidentally interpolate dynamic user IDs or timestamps directly into `EVAL` source text instead of
passing them in `ARGV`. That antipattern generated millions of unique SHA-1 hashes, growing
`SCRIPT_CACHE` without bound until the server OOM'd.

Bounding `SCRIPT_CACHE` with FIFO eviction at **10,000 entries / 64 MiB** fixed it cleanly:
pathological dynamic-`EVAL` traffic stays strictly capped under 64 MiB while hot `EVALSHA` scripts
remain cached.

### Bug 2: Runaway Lua Heap Allocation & Sandbox Escape (`src/scripting.rs`)

`EVAL` and `FCALL` execute embedded Lua 5.4 via `mlua`. Earlier builds initialized VMs with
`Lua::new()` (`StdLib::ALL_SAFE`) and manually stripped `dofile`, `loadfile`, `print`, and `os.*`
(except `os.clock`). Our security audit uncovered two serious gaps:
1. `lua-time-limit` alone cannot stop a script that concatenates gigabytes of strings inside 200 ms
   before the timeout fires.
2. `mlua`'s `StdLib::ALL_SAFE` still exposed `io` (`io.open`/`io.popen`), `package`
   (`package.loadlib`/`require`), and raw binary `load()` (allowing precompiled Lua 5.4 bytecode,
   which can bypass VM safety invariants).

We switched VM creation to `new_sandboxed_lua()` using `Lua::new_with(TABLE | STRING | UTF8 | MATH
| COROUTINE | OS)` so `IO`, `PACKAGE`, and `DEBUG` are **never loaded into the C Lua state at
all**, wrapped `load` to enforce text-only `"t"` mode, and set a hard **256 MiB**
`set_memory_limit` cap. Runaway scripts now return a clean Lua OOM error instead of triggering the
Linux OOM killer, and `test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` verifies that `io`,
`package`, `require`, `debug`, `os.execute`, binary `load`, and `_G` mutations are all blocked in
both `EVAL` and `FCALL`.

### Bug 3: `FT.SEARCH KNN 9223372036854775807` Fuzz-Discovered OOM (`e2e_commands.rs`)

`FT.SEARCH` parses `[KNN <K> @vec $param]` and pre-allocates a top-`K` result heap before scanning
the HNSW graph. Our fuzzer immediately sent `KNN 9223372036854775807` (`i64::MAX`), causing the
parser to attempt an unbounded heap allocation and crash the process. Strictly capping `K` at parse
time before any allocation occurs ensures malformed or adversarial `KNN` queries are rejected
immediately with a clean RESP error and zero excess allocation.

---

## Takeaways

Shared-nothing doesn't stop at DRAM. Extending the same per-shard isolation down to `io_uring` NVMe
files (with `SmallBins` packing, 60%/80% hysteresis watermarks, and cache-padded global memory
accounting) and up to multi-shard inverted indexes and HNSW vector graphs lets one Rudis cluster
serve classic caching, 1–4 MiB vLLM KV-cache offloading, and sub-millisecond semantic caching side
by side.

In [Part 6](06-testing-and-engineering-discipline.md), we pull back the curtain on the 5-layer
verification pyramid that keeps all of this trustworthy: 89 official Redis TCL suites, 7 SDKs,
24/7 chaos soak, 16-minute parallel CI, and 6-minute native multi-arch releases.
