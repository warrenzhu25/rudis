> **Language:** **English** | [中文](zh-CN/09-pubsub-streams-and-kafka-gateway.md)

# Part 9: Messaging & Streaming — Thread-per-Core Pub/Sub, Streams, and Native Kafka `9092` with Chunked NVMe/S3 Tiering

*Part 9 of [How Rudis Works Internally](README.md).*

Modern backends routinely deploy two separate stateful clusters for real-time messaging: Redis or Valkey for sub-millisecond Pub/Sub and Streams, and Kafka, Redpanda, or Apache Iggy for durable partitioned logs. Yet underneath, **Rudis already runs the exact same shared-nothing, thread-per-core `monoio` (`io_uring`) runtime** — complete with `SO_REUSEPORT` ingress, a full `RudisStream` engine, zero-spin `BlockHub` wakeups, and `O_DIRECT` NVMe tiered storage.

This part shows how Rudis unifies **in-memory Pub/Sub (`9.27M deliv/s` 1→100 fan-out, `1.88M ops/s` on 4 cores)**, **Durable Pub/Sub (`645K ops/s` at `20.2 MB` ΔRSS)**, **Redis Streams (`1.41M ops/s` `XADD`)**, and a **native Kafka `9092` gateway** with Apache Iggy-style immutable chunked NVMe/S3 tiering — outperforming official Apache Iggy `v0.10.0` on **both Produce (`1.33M msgs/s`, `1.14×`) and Fetch (`1.55M msgs/s`, `1.63×`)** with **`5.1×–8.4×` less RSS**.

---

## 1. Background: Why Thread-per-Core Messaging & Durable Logs Are Hard

Moving messaging onto a shared-nothing, multi-core engine introduces two classic problems:

1. **Cross-shard Pub/Sub fan-out:** In single-threaded Redis, `PUBLISH` scans one global channel table on the main thread. Across $N$ shared-nothing cores, a publisher on Shard 0 may target subscribers on Shards 3 and 7. Broadcasting unconditionally to all $N$ cores collapses throughput as core count grows, while a global `RwLock<HashMap>` reintroduces cross-core cache-line bouncing on every command.
2. **Whole-key tiering breaks append-only streams:** Standard key-value NVMe tiering evicts an entire key as one blob. For an append-only stream or Kafka partition, either the entire log stays pinned in RAM until OOM, or evicting the key forces a full-blob reload on the very next `XADD` or `Produce`.

Rudis solves the first with **striped lock-free presence bitmasks + pipeline squashing**, and the second with **immutable chunked NVMe/S3 log tiering**.

---

## 2. Architecture: Pub/Sub, Streams, Kafka `9092` & Immutable Chunked Tiering

### 2.1 Thread-per-Core Pub/Sub & Sharded Pub/Sub (`src/pubsub.rs`, `src/router.rs`)

Each shard keeps its subscriber registries (`PubSubHub.channels`, `.patterns`, `.shard_channels`) **100% thread-local (`RefCell`, zero locks)**. To skip shards that hold zero matching subscribers, Rudis maintains a tiny **striped atomic presence bitmask**:

```text
PUBLISH "orders:us" payload   (arrives on Shard 0)
   │
   ├── 1. Hash channel -> stripe = hash("orders:us") & (STRIPES - 1)
   ├── 2. Load 1 atomic u64: mask = CHANNEL_PRESENCE[stripe] | PATTERN_PRESENCE
   │      Suppose mask = 0b0000_1000_0001  (only Shards 0 and 7 have subscribers!)
   ├── 3. Deliver locally on Shard 0 (zero-copy Bytes refcount clone)
   └── 4. Send SPSC mailbox message ONLY to Shard 7!
          (Shards 1–6 are NEVER woken!)
```

For **Redis 7 Sharded Pub/Sub (`SPUBLISH` / `SSUBSCRIBE`)**, channels bind to a single hash slot (`CRC16(channel) % 16384`), routing point-to-point to **1 owning shard** with zero bitmask scan and zero `PSUBSCRIBE` interference.

### 2.2 Redis Streams on `io_uring` (`src/table.rs`, `src/block.rs`)

Each stream key lives on its owning shard (`target_shard(key)`), so non-blocking `XADD`, `XRANGE`, `XACK`, and `XCLAIM` run lock-free on one core. For blocking `XREAD BLOCK` and `XREADGROUP BLOCK`, waiters register lightweight async notification handles on `BlockHub` and suspend as Monoio coroutines on their own `io_uring` ring (**zero OS thread-per-waiter**). The instant `XADD` appends an entry, the owning shard wakes only the waiting coroutines for that key in microseconds.

### 2.3 Native Kafka `9092` Gateway & Live Redis Stream Interop (`src/kafka/`)

```mermaid
flowchart LR
    KC["Kafka Clients (9092)<br/>Produce / Fetch / Consumer Groups"] --> KGW["Kafka Binary Gateway<br/>SO_REUSEPORT per Shard"]
    RC["Redis Clients (6379)<br/>XADD / XREAD / XRANGE / XLEN"] --> RGW["RESP2/3 Gateway<br/>SO_REUSEPORT per Shard"]
    KGW -->|"__kafka:{topic}:{partition}"| SHARD["Owning Rudis Shard (1 Core, Lock-Free)"]
    RGW --> SHARD
    SHARD --> TAIL["Active RAM Tail (RudisStream)"]
    SHARD -->|"Seal >= 256 KB"| NVME["O_DIRECT NVMe Tier (ShardTierManager)"]
    NVME -->|"Async PutObject"| S3["S3 / MinIO / R2 Archive"]
    SHARD <-->|"max_wait_ms / XREAD BLOCK"| HUB["BlockHub (Zero-Spin Wakeup)"]
```

- **Partition-to-shard pinning:** Each Kafka `(topic, partition)` maps deterministically to `__kafka:{topic}:{partition}`, pinning all `Produce`, `Fetch`, and `ListOffsets` traffic for that partition to a single shard core with zero cross-core locks.
- **$O(1)$ offset mapping:** Kafka integer offsets (`0, 1, 2, ...`) map directly to valid Redis `StreamId { ms: 0, seq: offset + 1 }` (`0-1`, `0-2`, ...), turning range fetches into direct `BTreeMap::range` lookups.
- **Zero-spin long-polling:** Kafka `Fetch` with `max_wait_ms > 0` suspends on the exact same `BlockHub` table as `XREAD BLOCK`, waking immediately when a Kafka `Produce` or Redis `XADD` appends new records.
- **Live interop & Consumer Groups:** Messages written on port `9092` are immediately readable via `XLEN`/`XRANGE` on port `6379`. Consumer Group state (`FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetCommit`, `OffsetFetch`) stores offsets as standard KV keys (`__kafka_offset:{group}:{topic}:{partition}`), inheriting RDB, AOF, and replication automatically. All RecordBatch v2 framing and Castagnoli CRC32C live natively in Rust with zero external Kafka crates.

### 2.4 Immutable Chunked NVMe & S3 Tiering (Streams, Kafka & Durable Pub/Sub)

Borrowing Apache Iggy's segmented log design, `RudisStream` splits every log into:

- **Hot RAM Tail (`entries`):** Only the newest writes live in DRAM.
- **Sealed Cold Chunks (`sealed_chunks: Vec<SealedStreamChunk>`):** Once the active tail reaches `stream_chunk_bytes` (default `256 KB`), Rudis drains the oldest entries into a compact immutable chunk (`TIER_TYPE_STREAM_CHUNK`) and offloads it asynchronously via `ShardTierManager::stash_record` (`io_uring` `O_DIRECT`, 4 KB-aligned extents with XXH3-64 checksums).
- **Transparent Cold Reads & GC:** Kafka `Fetch` (binary-searching `first_offset`) and Redis `XRANGE`/`XLEN` transparently stitch cold NVMe chunks with the hot RAM tail. Retention GC calls `fallocate(FALLOC_FL_PUNCH_HOLE)` on local NVMe extents and enqueues async S3 `DELETE` when `--s3-snapshot-uri` archival is enabled. **Durable Pub/Sub** reuses the exact same chunked NVMe engine so published messages persist durably without ballooning RAM.

---

## 3. Optimization Journey: `perf` & Hot-Path Engineering

### 3.1 Pub/Sub Pipeline Squashing (`6740198`)

Before optimization, Rudis led on no-subscriber `PUBLISH` (`3.38M ops/s`) thanks to the presence bitmask, yet trailed Dragonfly on **1→100 fan-out** (`2.66M` vs. `6.14M deliv/s`) and **64ch/64sub `PUBLISH`** (`394K` vs. `511K ops/s`).

`perf record -e task-clock:u` revealed **over 22% of total CPU** burned inside `flume` responder channels and `IoUringDriver::inner_park`. `Command::Publish` and `Command::Spublish` had not been wired into `src/connection/squash.rs`, so every pipelined `PUBLISH` executed a sequential cross-shard `flume` round trip instead of coalescing into a single `ShardMessage::Batch` — preventing subscriber sockets from coalescing writes into one `io_uring` submit.

```text
BEFORE (un-squashed P8/P16 PUBLISH pipeline):
  Publisher conn ──► cmd 1 ──► Router::publish ──► flume send/await (1 msg/wakeup)
                 ──► cmd 2 ──► Router::publish ──► flume send/await (22% CPU in flume!)

AFTER (squashed into remote_batches + BatchResponder):
  Publisher conn ──► [cmd 1..16] ──► squash.rs groups by target shard via presence_table
                                 ──► 1 ShardMessage::Batch per active shard
                                 ──► Lock-free BatchResponder + coalesced io_uring socket write!
```

Wiring `Publish`/`Spublish` into `squash.rs` + `BatchResponder` and hoisting `self_cid` / `has_resp3` out of the subscriber loop jumped **1→100 fan-out `3.48×` to `9.27M deliv/s`** (cutting p99.9 latency `−37.5%` to **`564 µs`**), **64ch/64sub `PUBLISH` `2.56×` to `1.01M ops/s`**, and **`SPUBLISH` `2.15×` to `1.06M ops/s`**.

### 3.2 Kafka `9092`, Durable Pub/Sub & S3 Hot-Path Optimizations

Benchmarking the Kafka gateway and Durable Pub/Sub head-to-head against Apache Iggy `v0.10.0` surfaced four concrete hot-path bottlenecks (plus an S3 archival memory spike):

| Optimization | Before | After | Gain |
|---|---:|---:|---:|
| **1. Batch timestamp caching** (`src/kafka/mod.rs`) — Kafka Produce | `662K msgs/s` (p99 `3.69 ms`) | **`967K msgs/s`** (p99 **`0.91 ms`**) | **`+46.0%` / `−75.4%` p99** |
| **2. Cached `pread` fd + 4-slot chunk LRU** (`tiering.rs`, `kafka/mod.rs`) — Cold Fetch | `604K msgs/s` (p50 `5.51 ms`) | **`773K msgs/s`** (p50 **`4.55 ms`**) | **`+28.0%` / `−17.4%` p50** |
| **3. HW SSE4.2 CRC32C + zero-copy `Bytes::slice_ref` + in-place framing** (`protocol.rs`, `kafka/mod.rs`) — Produce / Fetch | `966K` / `956K msgs/s` | **`1.33M`** / **`1.55M msgs/s`** | **`+37.6%` Produce / `+61.9%` Fetch** |
| **4. Parallel cross-shard fanout** (`squash.rs`) — Durable `PUBLISH` | `435K ops/s` (p99 `8.38 ms`) | **`645K ops/s`** (p99 **`4.51 ms`**) | **`+48.2%` / `−46.2%` p99** |
| **5. 4-worker parallel S3 uploader pool** (`s3.rs`) — NVMe + S3 (424 chunks / `62.4 MB`) | `ΔRSS 26.3 MB` (p99 `2.92 ms`) | **`ΔRSS 8.91 MB`** (p99 **`2.27 ms`**) | **`−66.1%` RAM / `−22.4%` p99** |
| **6. Raw RecordBatch v2 pass-through + WAL-as-Segment (`writev()` + direct `pread` + crash recovery)** (`src/kafka/log.rs`) — Matching WAL Produce / Fetch | `1.33M` / `1.55M msgs/s` (`wal=none`) | **`3.00M`** / **`3.63M msgs/s`** (`wal=write`) | **`2.26×` Produce / `2.34×` Fetch (with WAL on!)** |

Replacing per-record system-clock calls with batch timestamp caching, eliminating repeated `open()`/`close()` syscalls with a per-shard `pread` fd cache, switching RecordBatch v2 checksums to hardware SSE4.2 `_mm_crc32_u64`, and finally unifying **zero-deserialization raw RecordBatch v2 pass-through with WAL-as-Segment** (`src/kafka/log.rs` — validate CRC32C once, patch `base_offset` at `[0..8]` outside the CRC-covered `[21..]` range, persist via single-syscall `writev()` per-shard WAL, evict cold RAM entries into 24-byte `WalBatchRef` pointers with **zero second disk write**, serve cold reads via direct `pread`, and auto-recover with torn-tail truncation on restart) pushed Rudis cleanly past Apache Iggy `v0.10.0` across both small and large workloads. Real third-party SDK verification with out-of-the-box `franz-go v1.22.4` (including KIP-511 `ApiVersions` downgrade, `InitProducerId`, LZ4 compression, and full `ConsumerGroup` lifecycle) passes end-to-end with zero client workarounds.

---

## 4. Deep Lessons & Trade-Offs

1. **Striped presence bitmasks trade rare false positives for zero locks.** Two unrelated channels can occasionally hash to the same stripe bit, causing at most one no-op shard check — **never** a dropped message (zero false negatives).
2. **Coalescing beats raw per-message speed.** Both Pub/Sub squashing (`3.48×` fan-out) and Kafka in-place batch framing (`+61.9%` Fetch) won by amortizing syscalls, wakeups, and allocations across batches.
3. **Kafka gateway scope & WAL-as-Segment lesson:** Rudis's native Kafka `9092` gateway delivers single-node and replicated Redis+Kafka streaming without a Raft/KRaft cluster coordinator. Our first WAL implementation suffered a `1.47×` deficit on 4 KB durable `Produce` (`196K` vs. Iggy's `288K msgs/s`) because it wrote large durable batches twice (once to the WAL, once to the `O_DIRECT` NVMe tier file). Unifying the per-shard WAL directly as the cold segment (`WalBatchRef` pointers + direct `pread`, zero second write) jumped 4 KB durable `Produce` by **`+85.6%`** (`364K msgs/s`, tying Iggy) while cutting server RSS to **`28.0 MB`** (`9.20×` less than Iggy). Teams requiring multi-broker ISR consensus with hundreds of terabytes of distributed partitions should still use a dedicated Kafka/Redpanda cluster; teams running edge/service-level event buses alongside Redis can collapse two clusters into one binary.
4. **Multi-stream `XREAD BLOCK` bookkeeping:** Blocking across streams owned by different shards registers a lightweight waiter handle per touched shard and cancels sibling handles on first wakeup — minor extra bookkeeping in exchange for full multi-core scaling on independent streams.

---

## 5. Benchmarks & Reproduction

All 4-core Kafka, Pub/Sub, and Streams numbers come from `docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json` (32-physical-core Linux VM, server pinned to 4 physical cores, clients on disjoint cores); 8-core fan-out numbers come from `docs/benchmarks/pubsub.md`.

### 5.1 Rudis Kafka (`9092`) vs. Official Apache Iggy `v0.10.0` (Strict Apples-to-Apples Durability, 4 Cores, 4 Partitions)

**Suite A — Small Payloads (`200K × 256 B`, 100 msgs/batch, matching WAL durability):**

| Engine & Durability Mode | Produce Throughput | Fetch / Consume Throughput | Server RSS |
|---|---:|---:|---:|
| **Rudis 0.2.0 (`--kafka-wal-sync none`)** | **1.93M msgs/s** (`471 MB/s`, p50 `0.078 ms`) | **2.22M msgs/s** (`543 MB/s`, p50 `0.099 ms`) | **`56.1 MB`** |
| **Rudis 0.2.0 (`--kafka-wal-sync write`, matches Iggy default)** | **3.00M msgs/s** (`732 MB/s`, p50 `0.114 ms`) | **3.63M msgs/s** (`886 MB/s`, p50 `0.072 ms`) | **`26.8 MB`** |
| **Rudis 0.2.0 (`--kafka-wal-sync fsync`, per-batch `fdatasync`)** | **2.58M msgs/s** (`631 MB/s`, p50 `0.115 ms`) | **2.91M msgs/s** (`710 MB/s`, p50 `0.110 ms`) | **`26.6 MB`** |
| **Apache Iggy `v0.10.0` (default OS-cached WAL)** | 1.41M msgs/s (`360 MB/s`) | 1.00M msgs/s (`256 MB/s`) | `250 MB` |

Under matching OS-cached WAL durability (`--kafka-wal-sync write`), Rudis leads Apache Iggy `v0.10.0` by **`2.13×` on Produce** and **`3.63×` on Fetch** at **`9.33×` less RSS**. Even with per-batch `fdatasync()` + crash recovery enabled (`--kafka-wal-sync fsync`), Rudis beats Iggy's default OS-cached WAL by **`1.84×` Produce / `2.90×` Fetch**.

**Suite B — Large Payloads & Cold NVMe Replay (`60K × 4 KB` ≈ `245 MB` raw, 50 msgs/batch):**

| Engine & Durability Mode | Produce Throughput | Cold Fetch Throughput | Server RSS |
|---|---:|---:|---:|
| **Rudis 0.2.0 (`--kafka-wal-sync none`)** | 257K msgs/s (`1.00 GB/s`, p50 `0.290 ms`) | 399K msgs/s (`1.56 GB/s`, p50 `0.266 ms`) | **`68.2 MB`** |
| **Rudis 0.2.0 (`--kafka-wal-sync write`, WAL-as-Segment)** | **364K msgs/s** (`1.42 GB/s`, p50 `0.460 ms`) | **586K msgs/s** (**`2.29 GB/s`**, p50 `0.318 ms`) | **`28.0 MB`** |
| **Apache Iggy `v0.10.0` (default OS-cached WAL)** | **364K msgs/s** (`1.49 GB/s`) | 319K msgs/s (`1.31 GB/s`) | `258 MB` |

With WAL-as-Segment eliminating double writes, Rudis **ties Apache Iggy `v0.10.0` on 4 KB durable Produce (`364K` vs. `364K msgs/s`)**, leads cold Fetch by **`1.84×` (`2.29` vs. `1.31 GB/s`)**, and holds the entire 245 MB dataset in **`28.0 MB` RSS (`9.20×` less RAM)**!

With S3 archival enabled (`nvme_plus_s3_4_workers`), Rudis sustains **`439K msgs/s`** (p50 `0.66 ms`, p99 `2.27 ms`) while uploading 424 chunks (`62.4 MB`) at **`8.91 MB` ΔRSS**.

### 5.2 In-Memory Pub/Sub, Durable Pub/Sub & Streams (4 Cores, 64 Channels/Streams, 128 B)

| Workload (`memtier` `-t 4 -c 16 -P 16`) | **Rudis 0.1.0** | **Valkey 9.2** | **Dragonfly v2.1** |
|---|---:|---:|---:|
| **In-Memory `PUBLISH`** | **1.88M ops/s** (p99 **`1.15 ms`**) | 1.20M ops/s (`2.13 ms`) | 1.72M ops/s (`1.34 ms`) |
| **Durable `PUBLISH` (Chunked NVMe)** | **645K ops/s** (p99 `4.51 ms`, **`20.2 MB` ΔRSS**) | N/A | N/A |
| **Stream `XADD`** | **983K ops/s** | 488K ops/s (`434 MB` ΔRSS) | 943K ops/s (`830 MB` ΔRSS) |

Durable `PUBLISH` persists **3.87M messages** to NVMe in 6 seconds using only **`20.2 MB` ΔRSS** — **`21.5×` less RAM** than Valkey `XADD` and **`41.2×` less RAM** than Dragonfly `XADD`.

### 5.3 8-Core Pub/Sub Fan-Out & Streams (`docs/benchmarks/pubsub.md`, `subsystems.md`)

| Workload (8 Physical Cores) | **Rudis 0.1.0** | **Valkey 8.1.9** | **Dragonfly v1.39** |
|---|---:|---:|---:|
| **No-Sub `PUBLISH` (P16)** | **3.55M ops/s** | 854K ops/s | 1.82M ops/s |
| **1→100 Fan-Out (P8)** | **104K ops/s (`9.27M deliv/s`)** | 34.9K ops/s (`3.10M deliv/s`) | 63.1K ops/s (`6.25M deliv/s`) |
| **1→100 E2E p99.9 Latency** | **`564 µs`** | `961 µs` | `1.07 ms` |
| **64ch/64sub `PUBLISH` / `SPUBLISH` (P16)** | **1.01M / 1.06M ops/s** | 558K / 567K ops/s | 481K / 513K ops/s |
| **Streams `XADD` / `XREAD` (P16)** | **1.41M / 894K ops/s** | 322K / 189K ops/s | 1.13M / 250K ops/s |

### Reproducing Locally

```bash
cargo build --release --example kafka_bench
# Start Rudis with Redis (6379) + Kafka (9092) + matching WAL durability + NVMe tiering
./target/release/rudis --threads 4 --kafka-port 9092 --kafka-wal-sync write --dir /mnt/nvme/rudis --aof false
# Run native Rust Kafka Produce + Fetch benchmark (4 partitions x 500 batches x 100 msgs x 256 B)
./target/release/examples/kafka_bench 127.0.0.1:9092 4 500 100 256
# Run 4 KB cold NVMe replay benchmark (~245 MB raw)
./target/release/examples/kafka_bench 127.0.0.1:9092 4 300 50 4096
# Run Pub/Sub fan-out benchmark
python3 scripts/benchmark_pubsub.py
```

---

[← Part 8: Search & HNSW Vector Engine](08-search-and-hnsw-vector-engine.md) | [Series Index](README.md) | [Part 10: Auto-Tune & Gray-Failure Self-Healing →](10-autotune-and-gray-failure-self-healing.md)
