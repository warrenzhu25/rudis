> **Language:** **English** | [中文](zh-CN/09-pubsub-streams-and-kafka-gateway.md)

# Part 9: Messaging & Streaming — Thread-per-Core Pub/Sub, Streams, and Native Kafka `9092` with Chunked NVMe/S3 Tiering

*Part 9 of [How Rudis Works Internally](README.md).*

Modern backends routinely deploy two separate stateful clusters for real-time messaging: Redis or Valkey for sub-millisecond Pub/Sub and Streams, and Kafka, Redpanda, or Apache Iggy for durable partitioned logs. Yet underneath, **Rudis already runs the exact same shared-nothing, thread-per-core `monoio` (`io_uring`) runtime** (a Rust async runtime built on Linux's asynchronous I/O ring interface) — complete with **`SO_REUSEPORT`** ingress (allowing every core to accept sockets directly on the same port without a central acceptor bottleneck), a native stream engine (`RudisStream`), zero-spin **`BlockHub`** long-poll wakeups (a per-shard async waiter registry that parks blocking readers as coroutines instead of OS threads), and **`O_DIRECT`** NVMe tiered storage (direct disk I/O that bypasses the OS page cache).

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

Each shard keeps its subscriber registries (the thread-local `PubSubHub` storing exact channels, glob patterns, and sharded channels) **100% thread-local (`RefCell`, zero locks)**. To skip shards that hold zero matching subscribers, Rudis maintains a tiny **striped atomic presence bitmask** — an array of 64-bit integers where bit `i` is `1` if shard `i` has at least one subscriber hashed to that stripe, letting publishers skip idle shards with a single atomic read:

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

(Each cross-shard hop uses a lock-free single-producer, single-consumer **SPSC mailbox** ring.) For **Redis 7 Sharded Pub/Sub (`SPUBLISH` / `SSUBSCRIBE`)** — which binds each channel to a single cluster hash slot (`CRC16(channel) % 16384`) rather than broadcasting globally — messages route point-to-point to **1 owning shard** with zero bitmask scan and zero `PSUBSCRIBE` interference.

### 2.2 Redis Streams on `io_uring` (`src/table.rs`, `src/block.rs`)

Each stream key lives on its owning shard (`target_shard(key)`), so non-blocking `XADD`, `XRANGE`, `XACK`, and `XCLAIM` run lock-free on one core. For blocking `XREAD BLOCK` and `XREADGROUP BLOCK`, waiters register lightweight async notification handles on **`BlockHub`** (Rudis's per-shard long-poll waiter table) and suspend as Monoio coroutines on their own `io_uring` ring (**zero OS thread-per-waiter**). The instant `XADD` appends an entry, the owning shard wakes only the waiting coroutines for that key in microseconds.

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
- **Zero-spin long-polling:** Kafka `Fetch` with `max_wait_ms > 0` (the Kafka protocol's long-poll timeout for waiting until new records arrive) suspends on the exact same `BlockHub` table as `XREAD BLOCK`, waking immediately when a Kafka `Produce` or Redis `XADD` appends new records.
- **Live interop & `ConsumerGroup` support:** Messages written on port `9092` are immediately readable via `XLEN`/`XRANGE` on port `6379`. Kafka **`ConsumerGroup`** coordination — the protocol that assigns partitions across consumers and tracks each group's committed progress (`FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetCommit`, `OffsetFetch`) — stores offsets as standard KV keys (`__kafka_offset:{group}:{topic}:{partition}`), inheriting RDB, AOF, and replication automatically. All **Kafka `RecordBatch v2`** framing (Kafka's standard binary wire and on-disk container that packs multiple records with a header, starting `base_offset`, and checksum) and **Castagnoli `CRC32C`** checksums live natively in Rust with zero external Kafka crates.

### 2.4 Immutable Chunked NVMe & S3 Tiering (Streams, Kafka & Durable Pub/Sub)

Borrowing Apache Iggy's segmented log design, Rudis's stream engine (`RudisStream`) splits every log into:

- **Hot RAM Tail (`entries`):** Only the newest writes live in DRAM.
- **Sealed Cold Chunks (`sealed_chunks`):** Once the active tail reaches `stream_chunk_bytes` (default `256 KB`), Rudis drains the oldest entries into a compact immutable chunk and offloads it asynchronously via the per-shard NVMe tier manager (`ShardTierManager::stash_record`, using `io_uring` `O_DIRECT` 4 KB-aligned extents with XXH3-64 checksums).
- **Transparent Cold Reads & GC:** Kafka `Fetch` (binary-searching each chunk's `first_offset`) and Redis `XRANGE`/`XLEN` transparently stitch cold NVMe chunks with the hot RAM tail. Retention GC reclaims expired disk blocks in place via Linux's hole-punching syscall (`fallocate(FALLOC_FL_PUNCH_HOLE)`) and enqueues async S3 `DELETE` when `--s3-snapshot-uri` archival is enabled. **Durable Pub/Sub** reuses the exact same chunked NVMe engine so published messages persist durably without ballooning RAM.

---

## 3. Optimization Journey: `perf` & Hot-Path Engineering

### 3.1 Pub/Sub Pipeline Squashing (`6740198`)

Before optimization, Rudis led on no-subscriber `PUBLISH` (`3.38M ops/s`) thanks to the presence bitmask, yet trailed Dragonfly on **1→100 fan-out** (`2.66M` vs. `6.14M deliv/s`) and **64ch/64sub `PUBLISH`** (`394K` vs. `511K ops/s`).

`perf record -e task-clock:u` revealed **over 22% of total CPU** burned inside `flume` cross-thread responder channels and `io_uring` event-loop parking (`IoUringDriver::inner_park`). `PUBLISH` and `SPUBLISH` had not been wired into Rudis's pipeline-batching layer (`src/connection/squash.rs`, which groups pipelined commands by target shard), so every pipelined `PUBLISH` executed a sequential cross-shard `flume` round trip instead of coalescing into a single cross-shard batch (`ShardMessage::Batch`) — preventing subscriber sockets from coalescing writes into one `io_uring` submit.

```text
BEFORE (un-squashed P8/P16 PUBLISH pipeline):
  Publisher conn ──► cmd 1 ──► Router::publish ──► flume send/await (1 msg/wakeup)
                 ──► cmd 2 ──► Router::publish ──► flume send/await (22% CPU in flume!)

AFTER (squashed into remote_batches + BatchResponder):
  Publisher conn ──► [cmd 1..16] ──► squash.rs groups by target shard via presence_table
                                 ──► 1 ShardMessage::Batch per active shard
                                 ──► Lock-free BatchResponder + coalesced io_uring socket write!
```

Wiring `Publish` and `Spublish` into `squash.rs` and its lock-free `BatchResponder` (and hoisting connection-ID and RESP3 protocol checks out of the subscriber loop) jumped **1→100 fan-out `3.48×` to `9.27M deliv/s`** (cutting p99.9 latency `−37.5%` to **`564 µs`**), **64ch/64sub `PUBLISH` `2.56×` to `1.01M ops/s`**, and **`SPUBLISH` `2.15×` to `1.06M ops/s`**.

### 3.2 Kafka `9092`, Durable Pub/Sub & S3 Hot-Path Optimizations

Benchmarking the Kafka gateway and Durable Pub/Sub head-to-head against Apache Iggy `v0.10.0` surfaced six concrete hot-path optimizations (covering Kafka framing, cold reads, S3 archival memory, and Write-Ahead Log durability):

| Optimization | Metric | Before | After | Gain |
|---|---|---:|---:|---:|
| **1. Batch timestamp caching** (`src/kafka/mod.rs`) | Produce (K msgs/s) | 662 | **967** | **+46.0%** |
| | Produce P99 (ms) | 3.69 | **0.91** | **−75.4%** |
| **2. Cached `pread` fd + 4-slot chunk LRU** (`tiering.rs`) | Cold Fetch (K msgs/s) | 604 | **773** | **+28.0%** |
| | Cold Fetch P50 (ms) | 5.51 | **4.55** | **−17.4%** |
| **3. HW SSE4.2 CRC32C + zero-copy framing** (`protocol.rs`) | Produce (M msgs/s) | 0.966 | **1.33** | **+37.6%** |
| | Fetch (M msgs/s) | 0.956 | **1.55** | **+61.9%** |
| **4. Parallel cross-shard fan-out** (`squash.rs`) | Durable `PUBLISH` (K ops/s) | 435 | **645** | **+48.2%** |
| | Durable `PUBLISH` P99 (ms) | 8.38 | **4.51** | **−46.2%** |
| **5. 4-worker parallel S3 uploader pool** (`s3.rs`) | NVMe + S3 ΔRSS (MB) | 26.3 | **8.91** | **−66.1%** |
| | NVMe + S3 P99 (ms) | 2.92 | **2.27** | **−22.4%** |
| **6. Raw RecordBatch v2 + WAL-as-Segment** (`log.rs`, `wal=none → write`) | Produce (M msgs/s) | 1.33 | **3.00** | **2.26×** |
| | Fetch (M msgs/s) | 1.55 | **3.63** | **2.34×** |

Here is how those pieces fit together on the Kafka hot path:

- **Zero-copy parsing & hardware checksums:** Batch timestamp caching removed per-record system-clock calls; a per-shard `pread()` file-descriptor cache (`pread` is the POSIX syscall that reads from an explicit file offset without moving a shared file cursor or taking a lock) eliminated repeated `open()`/`close()` calls; zero-copy buffer slicing (`Bytes::slice_ref`, referencing slices of the incoming network buffer without allocating) and hardware **SSE4.2 `CRC32C`** (`_mm_crc32_u64` CPU instructions) eliminated per-message copies and software checksum overhead.
- **Raw `RecordBatch v2` pass-through + WAL-as-Segment (`src/kafka/log.rs`):** A **WAL (Write-Ahead Log)** is an append-only durability file on disk — in `write` mode, batches are flushed to the OS page cache via `writev()` (a single vectored syscall that writes header + payload together, surviving process crashes and matching Apache Iggy's default); in `fdatasync` mode, each batch also calls `fdatasync()` to force data onto the physical SSD before replying (surviving power loss). Rather than deserializing each Kafka message and re-encoding it into a second tier file, Rudis validates `CRC32C` once, patches the 8-byte **`base_offset`** (the batch's starting partition offset at bytes `[0..8]`, which sits *outside* the CRC-covered `[21..]` range so the checksum remains valid), persists the raw batch with one `writev()`, and when RAM fills, replaces the in-memory bytes with a compact 24-byte WAL pointer (**`WalBatchRef`**, storing file offset + length) — **zero second disk write**. Cold reads stream straight from the WAL via `pread()`, and restart automatically recovers the log while truncating any torn tail frame.
- **Real-world SDK & operational compatibility:** Out-of-the-box `franz-go v1.22.4` passes end-to-end with zero client workarounds, including **KIP-511** `ApiVersions` negotiation, **`InitProducerId`**, LZ4 compression, **KIP-345** static membership (`group.instance.id` zero-rebalance rolling restarts) + `cooperative-sticky` preference, and **KIP-848** server-side `ConsumerGroupHeartbeat` (API Key 68) with **two-phase incremental sticky rebalancing** and strict epoch fencing (**`ERR_FENCED_MEMBER_EPOCH = 110`**). Rolling WAL segments (`64 MiB` default) automatically archive to S3 with a cold-segment manifest, reclaim unreferenced segments on `retention_bytes` GC, write `KDEL` tombstones so deleted topics never resurrect on restart, fan out multi-partition requests in parallel ($O(1)$ cross-shard RTT), and serve immutable rolled cold segments via lock-free cross-shard `pread` so read-hotspot fanout scales across all cores.
- **Exactly-Once Semantics (EOS) transactions & `READ_COMMITTED` isolation (`src/kafka/log.rs`, `src/kafka/mod.rs`):** Supports transactional writes via `AddPartitionsToTxn`, `AddOffsetsToTxn`, `EndTxn`, and `TxnOffsetCommit`, with producer zombie fencing on `(producer_id, producer_epoch)`. Transaction control markers persist as **`KTXN` WAL frames** so transaction state survives restarts, and `Fetch` enforces real **`READ_COMMITTED`** isolation using the **Last Stable Offset (LSO) barrier** to hold back uncommitted records while returning `aborted_transactions` ranges so consumers skip aborted batches.
- **3-phase background async log compaction (`cleanup.policy=compact`):** When a compacted partition's dirty batches cross the threshold, Rudis offloads compaction off the shard hot loop onto a dedicated **`rudis-kafka-compact`** background thread (phase 1: snapshot, phase 2: key deduplication on the background thread, phase 3: atomic swap back onto the shard). Compacted state is persisted via atomic **`KCMP` WAL frames** (preventing data loss or `next_offset` regression on crash), while tombstones (`value == None`) honor **`delete.retention.ms`** (default 24 hours) so downstream consumers observe deletes before keys are purged.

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

| Engine & Mode | Produce (M msgs/s) | Produce BW (MB/s) | Produce P50 (ms) | Fetch (M msgs/s) | Fetch BW (MB/s) | Fetch P50 (ms) | RSS (MB) | Fetch Gain |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Rudis 0.2.0 (`wal=none`)** | 1.93 | 471 | **0.078** | 2.22 | 543 | 0.099 | 56.1 | **2.22×** |
| **Rudis 0.2.0 (`wal=write`, matches Iggy)** | **3.00** | **732** | 0.114 | **3.63** | **886** | **0.072** | 26.8 | **3.63×** |
| **Rudis 0.2.0 (`wal=fsync`, per-batch)** | 2.58 | 631 | 0.115 | 2.91 | 710 | 0.110 | **26.6** | **2.90×** |
| **Apache Iggy `v0.10.0` (default WAL)** | 1.41 | 360 | — | 1.00 | 256 | — | 250 | 1.00× |

Under matching OS-cached WAL durability (`--kafka-wal-sync write`), Rudis leads Apache Iggy `v0.10.0` by **`2.13×` on Produce** and **`3.63×` on Fetch** at **`9.33×` less RSS**. Even with per-batch `fdatasync()` + crash recovery enabled (`--kafka-wal-sync fsync`), Rudis beats Iggy's default OS-cached WAL by **`1.84×` Produce / `2.90×` Fetch**.

**Suite B — Large Payloads & Cold NVMe Replay (`60K × 4 KB` ≈ `245 MB` raw, 50 msgs/batch):**

| Engine & Mode | Produce (K msgs/s) | Produce BW (GB/s) | Produce P50 (ms) | Cold Fetch (K msgs/s) | Fetch BW (GB/s) | Fetch P50 (ms) | RSS (MB) | Fetch Gain |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Rudis 0.2.0 (`wal=none`)** | 275 | 1.07 | **0.287** | 367 | 1.43 | 0.268 | 67.7 | **1.29×** |
| **Rudis 0.2.0 (`wal=write`, zero-copy WAL-as-Segment)** | **398** | **1.55** | 0.417 | **601** | **2.35** | **0.255** | **30.8** | **2.11×** |
| **Apache Iggy `v0.10.0` (default WAL)** | 343 | 1.40 | — | 285 | 1.17 | — | 209 | 1.00× |

With zero-copy `Bytes::try_into_mut()` in-place offset patching + WAL-as-Segment eliminating double writes, Rudis **beats Apache Iggy `v0.10.0` on 4 KB durable Produce by `1.16×` (`398K` vs. `343K msgs/s`)**, leads cold Fetch by **`2.11×` (`2.35` vs. `1.17 GB/s`)**, and holds the entire 245 MB dataset in **`30.8 MB` RSS (`6.79×` less RAM)**!

With S3 archival enabled (`nvme_plus_s3_4_workers`), Rudis sustains **`439K msgs/s`** (p50 `0.66 ms`, p99 `2.27 ms`) while uploading 424 chunks (`62.4 MB`) at **`8.91 MB` ΔRSS**.

**Official Go `franz-go v1.18.1` verification (8 cores, 8 workers, 256 B, 200K messages, after eliminating per-Produce `publish_cold_wal_snapshot` cloning):**

| WAL Mode | Produce Throughput | Produce Bandwidth | Fetch Throughput | Fetch Bandwidth |
|---|---:|---:|---:|---:|
| `wal=none` (in-memory) | **881K msg/s** | 215 MB/s | **1.84M msg/s** | 450 MB/s |
| **`wal=os-cache` (write-through WAL)** | **917K msg/s** | **224 MB/s** | **2.00M msg/s** | **489 MB/s** |

*The same `franz-go` client also passed live EOS `BeginTransaction`/`EndTransaction` (`Commit` + `Abort`) and `ReadCommitted` filtering verification.*

### 5.2 In-Memory Pub/Sub, Durable Pub/Sub & Streams (4 Cores, 64 Channels/Streams, 128 B)

| Workload & Metric (`memtier` `-t 4 -c 16 -P 16`) | Rudis 0.1.0 | Valkey 9.2 | Dragonfly v2.1 | Gain (vs. Valkey) |
|---|---:|---:|---:|---:|
| **In-Memory `PUBLISH` (M ops/s)** | **1.88** | 1.20 | 1.72 | **1.57×** |
| **In-Memory `PUBLISH` P99 (ms)** | **1.15** | 2.13 | 1.34 | **−46.0%** |
| **Durable `PUBLISH` (K ops/s)** | **645** | N/A | N/A | — |
| **Durable `PUBLISH` P99 (ms)** | **4.51** | N/A | N/A | — |
| **Durable `PUBLISH` ΔRSS (MB)** | **20.2** | N/A | N/A | — |
| **Stream `XADD` (K ops/s)** | **983** | 488 | 943 | **2.01×** |
| **Stream `XADD` ΔRSS (MB)** | — | 434 | 830 | — |

Durable `PUBLISH` persists **3.87M messages** to NVMe in 6 seconds using only **`20.2 MB` ΔRSS** — **`21.5×` less RAM** than Valkey `XADD` and **`41.2×` less RAM** than Dragonfly `XADD`.

### 5.3 8-Core Pub/Sub Fan-Out & Streams (`docs/benchmarks/pubsub.md`, `subsystems.md`)

| Workload (8 Physical Cores) | Rudis 0.1.0 | Valkey 8.1.9 | Dragonfly v1.39 | Gain (vs. Valkey) |
|---|---:|---:|---:|---:|
| **No-Sub `PUBLISH`, P16 (M ops/s)** | **3.55** | 0.854 | 1.82 | **4.16×** |
| **1→100 Fan-Out, P8 (K ops/s)** | **104** | 34.9 | 63.1 | **2.98×** |
| **1→100 Fan-Out Deliveries, P8 (M deliv/s)** | **9.27** | 3.10 | 6.25 | **2.99×** |
| **1→100 E2E P99.9 Latency (ms)** | **0.564** | 0.961 | 1.07 | **−41.3%** |
| **64ch/64sub `PUBLISH`, P16 (M ops/s)** | **1.01** | 0.558 | 0.481 | **1.81×** |
| **64ch/64sub `SPUBLISH`, P16 (M ops/s)** | **1.06** | 0.567 | 0.513 | **1.87×** |
| **Streams `XADD`, P16 (M ops/s)** | **1.41** | 0.322 | 1.13 | **4.38×** |
| **Streams `XREAD`, P16 (M ops/s)** | **0.894** | 0.189 | 0.250 | **4.73×** |

### 5.4 Kafka Hot Partition Governance, Micro-Batch Coalescing & Ops MCP Alerts (`src/kafka/governance.rs`, `src/mcp.rs`)

Skewed traffic to a single Kafka partition can saturate a single core with small-frame WAL amplification and runaway consumer lag. Rudis builds lightweight governance directly into the Kafka gateway:

- **64-shard lock-free `HotPartitionTracker`:** Tracks per-`(topic, partition)` atomic counters (`produce_reqs`, `produce_records`, `produce_bytes`, `coalesced_batches`, `fetch_reqs`, `fetch_bytes`, `high_watermark`, `max_consumer_lag`). Any partition whose produce-byte skew hits **`skew_ratio >= 3.0`** against the topic average is automatically flagged as **`HOT_PARTITION`**.
- **Produce micro-batch coalescing (`coalesce_produce_batches`):** Merges multiple uncompressed RecordBatch v2 frames targeting the same `(topic, partition)` (up to 4 MiB) into a single valid RecordBatch v2 frame with recomputed **CRC32C**, preserving frame boundaries for transactional or compressed batches while cutting per-frame WAL overhead.
- **Ops MCP integration:** `rudis_inspect_hotspots` surfaces per-partition skew telemetry and `rudis_diagnose_all` automatically emits **`WARN`** alerts whenever `HOT_PARTITION` skew is detected.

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
