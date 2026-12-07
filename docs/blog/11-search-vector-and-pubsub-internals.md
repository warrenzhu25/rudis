> **Language:** **English** | [中文](zh-CN/11-search-vector-and-pubsub-internals.md)

# Part 11: Inside Search, Vector/Semantic Cache, Pub/Sub, and Self-Driving Auto-Tune

*Part 11 of [How Rudis Works Internally](README.md).*

Parts 1–10 covered Rudis's core engine: `io_uring`, the 40-byte `RudisFlatTable`, fork-less snapshots,
cluster autoscaling, NVMe tiering, and striped transactions. Real production workloads, however,
rely on three subsystems whose architectures diverge sharply between single-threaded Redis/Valkey,
Dragonfly, and a thread-per-core Rust engine:

1. **Full-Text & Vector Search (`FT.*` / HNSW / Product Quantization / Semantic Cache)** (`src/search.rs`, `src/vector.rs`)
2. **Pub/Sub & Redis 7 Sharded Messaging (`PUBLISH` / `PSUBSCRIBE` / `SPUBLISH`)** (`src/pubsub.rs`, `src/router.rs`)
3. **Self-Driving Operations (`Auto-Configure`, `AUTOTUNE`, `TS.*` Self-Metrics, and `AUTOTUNE DIAGNOSE`)** (`src/autoconfig.rs`, `src/autotune.rs`, `src/timeseries.rs`)

Below we break down how each subsystem works internally, how it differs from Redis/Valkey and
Dragonfly, and the explicit engineering trade-offs we chose.

---

## 1. Search & Vector Engine (`src/search.rs`, `src/vector.rs`)

### How Rudis Differs from RediSearch, Valkey-Search, and Dragonfly

| Design Axis | RediSearch (C Module) | Dragonfly Search | Rudis (`src/search.rs` + `src/vector.rs`) |
|---|---|---|---|
| **Integration** | External C module (`RM_*` API + global GIL-like locks) | Native C++ per-shard index | **Native Rust**, compiled directly into the engine (zero FFI/module boundary) |
| **Index Partitioning** | Single global inverted + HNSW index (mutex-guarded) | Shard-local inverted + HNSW, scatter-gather query | **Shard-local** inverted + HNSW/Flat/PQ indexes; parallel scatter-gather + top-K merge |
| **Vector Data Types** | `FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16` | `FLOAT32` | **`FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16`, `INT8`, `UINT8`** |
| **Memory Compression** | Raw float vectors (high RAM) | Raw float vectors | Built-in **Scalar Quantization (`INT8`) + Product Quantization (`PQVector`, 8×–32× RAM reduction)** |
| **LLM Semantic Cache** | External app logic / LangChain wrapper | External | **First-class `SEMANTIC.*` command family** (`SemanticCache` with TTL & scope isolation) |

### How a Hybrid `FT.SEARCH` Executes

When a key matching an index's `PREFIX` is written (`HSET` or `JSON.SET`), the **owning shard**
updates its local inverted index (`Text` with BM25 term frequencies, `Numeric` sorted range map,
`Tag` set index) and its local vector index (`HnswIndex` / `FlatIndex` / `ProductQuantizer`) **on the
same core, with zero cross-shard locking**:

```text
FT.SEARCH idx "(@region:{us-west} @price:[10 50])=>[KNN 10 @vec $BLOB]"
   │
   ├──► Shard 0: filter local Tag/Numeric -> HNSW local top-10
   ├──► Shard 1: filter local Tag/Numeric -> HNSW local top-10
   │      ... (all N shards execute in parallel on N physical cores)
   └──► Shard N-1: filter local Tag/Numeric -> HNSW local top-10
           │
           ▼
   Coordinator merges N × 10 candidates -> global exact top-10
```

### Trade-Offs

- **Why shard-local indexes instead of one global HNSW graph?**
  - **Pro**: Indexing writes scale linearly with CPU cores (zero global write lock), and every
    `FT.SEARCH` automatically parallelizes across all cores (giving near-linear speedup on large
    vector scans).
  - **Trade-off**: Each shard must return `K` local candidates (not `K/N`) to guarantee exact global
    top-K recall, so very small datasets (`< 1,000` docs) pay a small scatter-gather overhead
    (~15–30 µs) compared to a single-thread lookup.
- **Why Product Quantization (`ProductQuantizer` + k-means codebooks)?**
  - A 1,536-dimensional `FLOAT32` embedding takes **6,144 bytes** raw. At 10M vectors, that is
    **61.4 GiB** of RAM. Splitting into sub-vectors quantized to 8-bit centroids (`PQVector`) cuts
    vector RAM by **8×–32×** while keeping recall >90% via fast asymmetric distance lookup tables
    (ADC) — making million-scale vector search practical on a single box.

---

## 2. Thread-per-Core Pub/Sub (`src/pubsub.rs`, `src/router.rs`)

### The Core Problem

In single-threaded Redis/Valkey, `PUBLISH` simply looks up one global hash table `pubsub_channels`
and writes frames to every subscribed client socket on that same thread.

In a **shared-nothing thread-per-core** server, a publisher may land on Shard 0 while subscribers
sit on Shards 3 and 7. Two naive designs fail:
1. **Unconditional broadcast to all shards**: every `PUBLISH` wakes all $N$ cores even when only 1
   shard has a subscriber — throughput collapses as core count grows.
2. **One global `RwLock<HashMap<Channel, Subscribers>>`**: reintroduces cross-core cache-line
   bouncing on every `SUBSCRIBE`/`UNSUBSCRIBE`/`PUBLISH`.

### Rudis's Solution: Striped Lock-Free Presence Bitmask + Shard-Local Registries

Each shard keeps its subscriber map (`PubSubHub.channels`, `.patterns`, `.shard_channels`) **100%
thread-local (`RefCell`, zero locks)**. To let any publisher skip shards with zero matching
subscribers, Rudis maintains a tiny **striped atomic presence bitmask**:

```text
PUBLISH "orders:us" payload   (arrives on Shard 0)
   │
   ├── 1. Hash channel -> stripe = hash("orders:us") & (STRIPES - 1)
   ├── 2. Load 1 atomic u64: mask = CHANNEL_PRESENCE[stripe] | PATTERN_PRESENCE
   │      Suppose mask = 0b0000_1000_0001  (only Shards 0 and 7 have subscribers!)
   ├── 3. Deliver locally on Shard 0 (zero-copy Bytes refcount clone)
   └── 4. Send SPSC mailbox message ONLY to Shard 7!
          (Shards 1, 2, 3, 4, 5, 6 are NEVER woken!)
```

And for **Redis 7 Sharded Pub/Sub (`SPUBLISH` / `SSUBSCRIBE`)**:
- Channels are bound to a single hash slot (`CRC16(channel) % 16384`) → **exact point-to-point
  routing to 1 shard**, zero bitmask scan, zero fan-out, and zero interference with `PSUBSCRIBE`
  patterns.

### Trade-Offs

- **False positives vs. zero locks**: Because the presence bitmask hashes channels into fixed
  stripes, two unrelated channels can occasionally share a stripe bit — causing at most one extra
  no-op shard check, **never** a dropped message (zero false negatives).
- **Pattern subscriptions (`PSUBSCRIBE`)**: Glob patterns cannot be hashed by exact channel name, so
  `PATTERN_PRESENCE` tracks per-shard pattern presence as a single unstriped bitmask. Shards with
  zero `PSUBSCRIBE` clients are still skipped in 1 atomic read.

---

## 3. Self-Driving Operations: Auto-Configure, `AUTOTUNE`, `TS.*`, and `AUTOTUNE DIAGNOSE`

Classic Redis and Valkey ship with conservative single-core defaults (`maxmemory 0`, no CPU
pinning, no NUMA awareness, no built-in time-series self-observability) — requiring operators to
manually calculate core counts, avoid SMT hyper-threads, reserve NIC IRQ cores, tune `somaxconn`
and `RLIMIT_NOFILE`, and deploy external Prometheus + Grafana stacks just to diagnose a latency
spike.

Rudis embeds a self-driving operational layer directly into the binary:

| Capability | Module | What It Does Automatically |
|---|---|---|
| **Hardware Auto-Configure** (default ON) | `src/autoconfig.rs` | Probes physical cores vs. SMT siblings, NUMA nodes, `/proc/interrupts` IRQ-heavy cores, `sched_getaffinity`, and cgroup v1/v2 CPU & RAM limits. Pins shards strictly to distinct physical cores, stays NUMA-local, reserves the busiest IRQ cores for OS/NIC, applies `MPOL_PREFERRED` NUMA memory policy per shard, sets Linux `SO_INCOMING_CPU` + `somaxconn` backlog + `RLIMIT_NOFILE`, and warns/overrides unsafe `--threads`/`--maxmemory`. |
| **Built-In `TS.*` Self-Metrics** | `src/timeseries.rs` | Feeds 10 live 1-second server metrics (`rudis:metrics:ops_per_sec`, `mem_pressure_pct`, `evicted_per_sec`, `hit_ratio_pct`, `connected_clients`, `slowlog_delta`, etc.) into standard RedisTimeSeries keys (`TS.GET`, `TS.RANGE`, `TS.MGET`, `TS.MRANGE`, `TS.QUERYINDEX source=rudis`) AND exports them to Prometheus `/metrics`. |
| **Closed-Loop Auto-Tuning** | `src/autotune.rs` | 4 safety levels (`off \| observe \| suggest \| auto`) with hysteresis + 30s cooldown + audit log (`AUTOTUNE HISTORY`). Emits 6 `WARNING` anomaly alerts and safely auto-tunes `hot-key-cache`, `hot-slot-rebalance`, `cross-shard-spin`, `string-compression` (adaptive LZF at `>=80%` RAM), and `tiered-offload-threshold`. |
| **Zero-Overhead Slow Diagnosis** | `src/slowlog.rs` + `src/autotune.rs` | Runs **strictly on the slow-only path** (`duration_us >= slowlog-log-slower-than`, **0 ns overhead** on fast commands). Classifies every slow command into concrete root causes (`O_N_FULL_SCAN`, `LARGE_BATCH_OR_PAYLOAD`, `LUA_SCRIPT_EXECUTION`, `MULTI_KEY_CROSS_SHARD`, `MEMORY_PRESSURE_EVICTION`, `HIGH_CONCURRENCY_CONTENTION`, `EVENT_LOOP_OR_OS_STALL`) via `AUTOTUNE DIAGNOSE` and structured `AUTOTUNE REPORT` JSON. |

The `AUTOTUNE REPORT` JSON snapshot is intentionally shaped so that either a human operator, an
external dashboard, or a future local small language model (SLM) can inspect hardware topology,
60-second trends, alerts, tuning history, and slow-query root-cause breakdowns in a single call.

### Verified Release Benchmarks (Adaptive LZF & Live Valkey Migration)

- **Adaptive LZF String Compression (`100,000 × ~1 KiB` realistic JSON, 4 threads, release build):**

| Mode | `used_memory` | Process RSS | `SET 100K` | `GET 10K` |
|---|---:|---:|---:|---:|
| `string-compression no` (default) | 105.97 MiB | 134.32 MiB | 0.721 s | 46.2 ms |
| `string-compression yes` (or auto at `>=80%` RAM) | **20.34 MiB (−80.8%)** | **47.77 MiB (−64.4%)** | 0.810 s | **49.9 ms** |

- **Live Zero-Downtime Migration from Valkey (`201,208` keys / `132.58 MB`, 8 threads, release build, streaming incremental RDB, `scripts/test_valkey_migration.py`):**
  - **Valkey → Rudis:** **`0.201 s` full sync (658.9 MB/s, 1.06× faster than Dragonfly)**, **`0.39 ms` cutover** (**75× faster** than Dragonfly's `29.20 ms`), **0 lost live writes**, reverse-replication rollback verified.
  - **Valkey → Dragonfly:** `0.214 s` full sync (`620.7 MB/s`), `29.20 ms` cutover, 0 lost live writes.
  - At **501,344 keys / 332.91 MB**: Rudis **0.536 s (620.6 MB/s)**, `0.23 ms` cutover vs. Dragonfly **`0.528 s` (`630.9 MB/s`)**, `20.53 ms` cutover (Dragonfly is ~1.5% faster on raw bulk load at 501K keys; Rudis's cutover pause is 89× shorter).

### How to Reproduce & Trade-Offs

- **Trade-offs to keep in mind:** Enabling `string-compression yes` adds ~8–12% CPU overhead on `SET`/`GET` of compressible payloads (worth it under memory pressure, unnecessary when RAM is plentiful). Full-text and HNSW indices are compiled into the core binary and gated behind `--enable-experimental-commands` when a strict vanilla-Redis surface is desired.
- **Reproduce these benchmarks:**
  ```bash
  cargo build --release
  # Search / HNSW / BM25 benchmark (recorded report: docs/benchmarks/search_hnsw.md)
  python3 scripts/benchmark_search_hnsw.py
  # Pub/Sub & Sharded Pub/Sub fanout benchmark
  python3 scripts/benchmark_pubsub.py
  # Live Valkey -> Rudis zero-downtime migration & Dragonfly comparison (docs/migration-from-redis.md)
  python3 scripts/test_valkey_migration.py \
    --rudis-bin target/release/rudis \
    --valkey-bin /path/to/valkey-server \
    --dragonfly-bin /path/to/dragonfly
  ```
