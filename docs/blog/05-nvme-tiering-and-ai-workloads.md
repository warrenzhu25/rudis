> **Language:** **English** | [中文](zh-CN/05-nvme-tiering-and-ai-workloads.md)

# Part 5: Beyond RAM — NVMe Tiered Storage, HNSW Vector Search, and AI / vLLM Workloads

*Part 5 of [How Rudis Works Internally](README.md).*

Classic Redis/Valkey workloads are small keys (sessions, counters, rate limiters) that fit in RAM.
Modern AI inference infrastructure looks completely different: **1–4 MiB vLLM / LMCache KV-cache
tensor blocks** that exhaust GPU HBM and host DRAM, alongside **sub-millisecond vector similarity
lookups** for LLM semantic caching and agent memory.

Rudis builds both into the same thread-per-core engine.

---

## 1. Per-Shard NVMe Tiered Storage (`TierManager`)

When `maxmemory` and `--tier-path /mnt/nvme/rudis` are configured, Rudis automatically spills cold
values to NVMe while keeping keys and compact metadata in RAM:

- **Per-shard slab files on `io_uring`:** Each shard owns its own NVMe backing file (`O_DIRECT`
  aligned writes/reads), avoiding cross-core locking on the disk path just like on the RAM path.
- **Transparent hydration:** A `GET` on a spilled key reads the cold value asynchronously over
  `io_uring` without blocking other clients on the same shard; `DEL`/`UNLINK` reclaims the NVMe
  slab slot; `BGSAVE` transparently hydrates tiered values into standard RDB records so backups
  stay portable.
- **Comparison:**
  - **Valkey** core is RAM-only (cold data is evicted and recomputed).
  - **Dragonfly** implements tiered storage in C++ on top of DashTable.
  - **Rudis** pairs per-shard NVMe tiering with lazy zero-copy `Bytes` sharing for large values
    (`>= SHARE_MIN`) so 1–4 MiB KV blocks avoid extra copies across reads and replication.

---

## 2. vLLM / LMCache KV-Cache Offloading

LMCache offloads prefix KV-cache blocks (typically 1 MiB–4 MiB per chunk) over the Redis protocol
so multiple vLLM workers can share prefilled prompt states.

- **4 MiB `SET` throughput:** **5.26 GB/s** on Rudis vs. **5.03 GB/s** on Valkey (**1.05×**).
- **Runnable benchmark (`examples/lmcache_bench/kv_cache_bench.py`):** Even from a single-process
  zero-dependency Python script (8 threads), Rudis sustains **2.77 GB/s `SET` (p50 = 1.80 ms)**
  and **2.31 GB/s `GET` (p50 = 2.39 ms)** on 1 MiB KV blocks.
- **Operational guide:** [`docs/vllm-kv-cache.md`](../vllm-kv-cache.md) covers RAM + NVMe L2/L3
  sizing, Kubernetes HA, and zero-downtime `SIGHUP` TLS certificate rotation (`3631ea2`).

---

## 3. Multi-Shard HNSW Vector Search & LLM Semantic Cache

Behind `--enable-experimental-commands yes`, Rudis implements `FT.CREATE`, `FT.SEARCH`, HNSW
vector indexing (`FLOAT32`, `COSINE` / `L2` / `IP`), `TAG` pre-filtering, and hybrid BM25 + KNN
Reciprocal Rank Fusion (`RRF`).

Because each shard indexes its own local keys, a `FT.SEARCH *=>[KNN k @embedding $vec]` fans out
across all shards in parallel and merges the top-`k` results.

In our zero-dependency runnable example (`examples/semantic_cache/semantic_cache.py`, 503 indexed
64-dim vectors, `KNN 1` + `@model:{gpt4o}` TAG pre-filter across 4 shards):
- **p50 latency:** **0.71 ms**
- **p99 latency:** **1.77 ms**

---

## 4. Guardrails We Added for Untrusted / Multi-Tenant Workloads

Production AI and multi-tenant workloads love throwing huge scripts and malformed payloads at
servers. During our production readiness audit, we closed three OOM vectors:
1. **Bounded global `SCRIPT_CACHE`** (`74ff0d9`): capped at 10,000 cached scripts / 64 MiB so
   unique `EVAL` strings cannot leak memory indefinitely.
2. **Lua VM hard memory limit** (`set_memory_limit` in `src/scripting.rs`): a runaway Lua script
   concatenating 1 MB strings in a loop now errors cleanly instead of triggering the kernel OOM
   killer.
3. **Hardened `FT.SEARCH` KNN parser** (`e2e_commands.rs`): fuzzing caught `KNN 9223372036854775807`
   trying to allocate an unbounded result vector; `K` is now strictly bounded at parse time.

---

*Next up: [Part 6: Testing a Database Like It Owes You Money](06-testing-and-engineering-discipline.md).*
