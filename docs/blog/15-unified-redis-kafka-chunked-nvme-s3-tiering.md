> **Language:** **English** | [中文](zh-CN/15-unified-redis-kafka-chunked-nvme-s3-tiering.md)

# Part 15: Unified Redis + Kafka on One `io_uring` Engine — Chunked NVMe/S3 Tiering, Zero-Dependency S3, and a Minimalist K8s Operator

Modern backends routinely deploy two separate stateful clusters for hot data and event streaming: Redis/Valkey for sub-millisecond KV/Streams/PubSub, and Kafka/Redpanda/Apache Iggy for partitioned append-only logs. Yet underneath, **Rudis already runs the exact same shared-nothing, thread-per-core `monoio` (`io_uring`) runtime** popularized by Apache Iggy and Redpanda — with `SO_REUSEPORT` ingress, a full `RudisStream` engine, `BlockHub` long-poll wakeups, and `O_DIRECT` NVMe tiered storage.

In this part, we show how Rudis bridges both worlds without reimplementing a sprawling Raft/KRaft broker:

1. A native **Kafka wire-protocol gateway (`--kafka-port 9092`)** with partition-to-shard pinning, Consumer Groups, and **live Redis Stream interop**.
2. **Apache Iggy-style immutable chunked NVMe tiering** for Streams and Kafka logs — storing **48.83 MB** of raw Kafka payloads in just **6.99 MB ΔRSS (−85.7% RAM)** while sustaining **661.9K msgs/s Produce** and **640.1K msgs/s Fetch** on 4 shards.
3. A **zero-dependency AWS SigV4 S3 client** (`--s3-snapshot-uri`) unifying RDB cold-start restore/backup with cold Kafka/Stream chunk archival and retention GC.
4. One-command DX (`rudis doctor`, `rudis support-bundle`, `docker-compose.dev.yml`, Homebrew) and a minimalist **Rudis Kubernetes Operator** modeled on the Dragonfly Operator's single-CRD ergonomics.

---

## 1. Architecture: Partition-to-Shard Pinning & Unified Redis + Kafka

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

### Why Partition-to-Shard Pinning Works Naturally
Each Kafka `(topic, partition)` maps deterministically to a Rudis Stream key `__kafka:{topic}:{partition}`. Hashing that key pins the partition to a single Rudis shard thread:
- All `Produce`, `Fetch`, and `ListOffsets` operations for a partition execute on its owning core with **zero cross-core locks**.
- Kafka integer offsets (`0, 1, 2, ...`) map in $O(1)$ to Redis `StreamId { ms: 0, seq: offset + 1 }` (`0-1`, `0-2`, ...), making range queries a direct `BTreeMap::range` lookup while remaining 100% valid Redis Stream IDs.
- **Zero-spin long-polling**: When a Kafka `Fetch` arrives with `max_wait_ms > 0` and no new records are available, Rudis registers the connection on its existing `BlockHub` stream waiter table (`src/block.rs`). The instant a `Produce` (or Redis `XADD`) appends to that partition on any shard, `notify_stream` wakes the waiting `Fetch` coroutine immediately.
- **Unified Redis + Kafka interop**: Messages written by a Kafka producer on port `9092` are immediately readable by `redis-cli` on port `6379` via `XLEN __kafka:orders:0` and `XRANGE __kafka:orders:0 - +`, and Consumer Group offsets (`OffsetCommit` / `OffsetFetch`) are stored as standard Rudis KV keys (`__kafka_offset:{group}:{topic}:{partition}`), inheriting AOF, RDB, and replication for free.

### Supported Kafka Wire Protocol Surface (`src/kafka/`)
- **Core Data Plane**: `ApiVersions (18)` v0–v3, `Metadata (3)` v0–v9, `Produce (0)` v0–v9 (including `acks=0` fire-and-forget), `Fetch (1)` v4–v12, `ListOffsets (2)` v1–v7, `CreateTopics (19)` v0–v5, `DeleteTopics (20)` v0–v4.
- **Consumer Groups**: `FindCoordinator (10)` v0–v3, `JoinGroup (11)` v0–v7, `SyncGroup (14)` v0–v5, `Heartbeat (12)` v0–v4, `LeaveGroup (13)` v0–v4, `OffsetCommit (8)` v0–v8, `OffsetFetch (9)` v0–v7.
- **Record Format**: Native **RecordBatch v2** (magic = 2) with table-driven Castagnoli **CRC32C** (`0x82F63B78`) and zigzag varints — zero external Kafka crates.

---

## 2. Immutable Chunked NVMe Tiering for Streams & Kafka

Standard whole-key tiering works poorly for append-only streams: either the entire stream stays in RAM forever, or evicting the key stalls the next append. Borrowing Apache Iggy's segmented log model, `RudisStream` now tracks:
- **`entries` (Hot RAM Tail)**: Only the most recent writes remain in memory.
- **`sealed_chunks: Vec<SealedStreamChunk>` (Cold Index)**: Once the active tail crosses `stream_chunk_bytes` (default **256 KB**), Rudis drains the oldest entries, encodes them into a compact immutable chunk (`TIER_TYPE_STREAM_CHUNK`), and offloads it asynchronously via `ShardTierManager::stash_record` (`io_uring` `O_DIRECT`, 4 KB-aligned extents with XXH3-64 checksums).
- **Transparent Cold Reads**: Both Kafka `Fetch` (via binary search on `first_offset`) and Redis `XRANGE` / `XLEN` transparently stitch cold NVMe chunks with the hot RAM tail.
- **Instant Reclamation & Retention GC**: Deleting a topic or crossing `stream_retention_bytes` calls `fallocate(FALLOC_FL_PUNCH_HOLE)` on local NVMe extents and enqueues async `DELETE` for S3-archived chunks.

---

## 3. Benchmarks: Rudis vs. Apache Iggy `v0.10.0`, Valkey `9.2`, and Dragonfly `v2.1`

All numbers below were measured on the same 32-physical-core Linux VM with server threads pinned to 4 physical cores and clients on disjoint cores (`docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json`).

### 3.1 Rudis Kafka (`9092`) vs. Official Apache Iggy `v0.10.0` (4 Cores, 4 Partitions, 200K × 256 B, 100 msgs/batch, Native Rust Clients)

| Metric | **Rudis 0.1.0** (Kafka `9092` + Chunked NVMe) | **Apache Iggy `v0.10.0`** (Native Rust SDK) | Advantage |
|---|---:|---:|---:|
| **Produce Throughput** | **1,330,146 msgs/s** (**324.7 MB/s**) | 1,168,772 msgs/s (299.2 MB/s) | **1.14× (+13.8%)** |
| **Produce Batch P50 / P99** | **0.142 ms** / **0.592 ms** | 0.260 ms / 0.750 ms | **−45.4% P50 / −21.1% P99** |
| **Fetch / Consume Throughput** | **1,548,257 msgs/s** (**378.0 MB/s**) | 949,298 msgs/s (243.0 MB/s) | **1.63× (+63.1%)** |
| **Fetch / Consume P50 / P99** | **0.166 ms** / **0.879 ms** | 0.390 ms / 0.920 ms | **−57.4% P50 / −4.5% P99** |
| **Server RSS (Idle → Active)** | **22.0 MB → 29.5 MB** (**ΔRSS = 6.5 MB**) | 137.8 MB → 149.5 MB (**247.5 MB** after consume) | **5.1×–8.4× less RSS** |

Using a native Rust Kafka client (`examples/kafka_bench.rs`) matching `iggy-bench`, with **SSE4.2 hardware CRC32C**, **zero-copy `Bytes::slice_ref` record decoding**, and **in-place `KafkaWriter::finish_framed`**, Rudis outperforms dedicated Apache Iggy `v0.10.0` on **both Produce (+13.8%, −45.4% P50) and Fetch (+63.1%, −57.4% P50)** while consuming **5.1×–8.4× less RAM** and speaking standard Kafka + Redis protocols.

### 3.2 In-Memory Pub/Sub & Durable Streams: Rudis vs. Valkey `9.2` vs. Dragonfly `v2.1` (4 Cores, 64 Channels/Streams, 128 B)

| Workload (`memtier` `-t 4 -c 16 -P 16`) | **Rudis 0.1.0** | **Valkey 9.2** | **Dragonfly v2.1** |
|---|---:|---:|---:|
| **In-Memory `PUBLISH`** | **1,879,279 ops/s** (p99 `1.15 ms`) | 1,201,845 ops/s (`2.13 ms`) | 1,724,393 ops/s (`1.34 ms`) |
| **Durable `PUBLISH` (Chunked NVMe)** | **644,979 ops/s** (p99 `4.51 ms`, **ΔRSS 20.15 MB**) | N/A | N/A |
| **Stream `XADD`** | **983,177 ops/s** | 487,962 ops/s (`ΔRSS 433.7 MB`) | 943,443 ops/s (`ΔRSS 830.1 MB`) |

Rudis Durable `PUBLISH` persists **3.87 million messages** to NVMe in 6 seconds using **only 20.15 MB ΔRSS** — **21.5× less RAM than Valkey `XADD`** and **41.2× less RAM than Dragonfly `XADD`**, while still outperforming Valkey `XADD` by **+32.2%**.

### 3.3 NVMe Tiered Storage Under Memory Pressure: Rudis vs. Dragonfly `v2.1` (4 Cores, 1.43 GB / 1024 MB Cap)

| Workload (350K × 4 KB) | **Rudis 0.1.0** | **Dragonfly v2.1** | Speedup |
|---|---:|---:|---:|
| **SET (Active NVMe Offload)** | **352,335 ops/s** (`1,392.3 MB/s`) | 216,510 ops/s (`855.6 MB/s`) | **1.63× (+62.7%)** |
| **GET (Tiered Read)** | **354,298 ops/s** (`1,398.4 MB/s`, p99 `5.54 ms`) | 158,331 ops/s (`624.9 MB/s`, p99 `12.93 ms`) | **2.24× (+123.8%)** |
| **MIX 1:1 (SET/GET)** | **413,549 ops/s** (`1,633.2 MB/s`, p99 `7.81 ms`) | 146,227 ops/s (`577.5 MB/s`, p99 `14.34 ms`) | **2.83× (+182.8%)** |

### 3.4 Benchmark-Driven Optimizations (Before vs. After)

Benchmarking immediately caught one real bug (pipelined `PUBLISH` in `src/connection/squash.rs` initially bypassed durable persistence) and four concrete bottlenecks we fixed before shipping:

| Optimization | Before | After | Gain |
|---|---:|---:|---:|
| **Batch timestamp caching** (`src/kafka/mod.rs`) — Kafka Produce | `661.9K msgs/s` (p99 `3.69 ms`) | **`966.6K msgs/s`** (p99 **`0.91 ms`**) | **+46.0% / −75.4% p99** |
| **Cached `pread` fd + 4-entry chunk LRU** (`tiering.rs`, `kafka/mod.rs`) — Cold Fetch | `604.1K msgs/s` (p50 `5.51 ms`) | **`772.9K msgs/s`** (p50 **`4.55 ms`**) | **+28.0% / −17.4% p50** |
| **Hardware SSE4.2 CRC32C + zero-copy `Bytes::slice_ref` + in-place framing** (`protocol.rs`, `kafka/mod.rs`) — Produce / Fetch | `966.4K` / `956.1K msgs/s` | **`1,330.1K`** / **`1,548.3K msgs/s`** | **+37.6% Produce / +61.9% Fetch** |
| **Parallel cross-shard fanout** (`squash.rs`) — Durable `PUBLISH` | `435.3K ops/s` (p99 `8.38 ms`) | **`645.0K ops/s`** (p99 **`4.51 ms`**) | **+48.2% / −46.2% p99** |
| **4-worker parallel S3 uploader pool** (`s3.rs`) — NVMe + S3 Archival (424 chunks / 62.4 MB) | `ΔRSS 26.32 MB` (p99 `2.92 ms`) | **`ΔRSS 8.91 MB`** (p99 **`2.27 ms`**) | **−66.1% RAM / −22.4% p99** |

---

## 4. Zero-Dependency S3 Storage, DX Tooling, and the Rudis K8s Operator

- **S3 Object Storage (`src/s3.rs`)**: Pure Rust **AWS SigV4** built on `ring` + `rustls` (loading system root CAs from `/etc/ssl/certs/ca-certificates.crt` for AWS S3 / Cloudflare R2 HTTPS, plus plain HTTP for MinIO). One flag — `--s3-snapshot-uri s3://bucket/prefix` — enables:
  - Cold-start RDB restore on empty pods before serving traffic;
  - Async background RDB upload after `SAVE` / `BGSAVE`;
  - Non-blocking background archival of sealed Kafka/Stream chunks (`kafka/{stream}/{offset:020}.seg`) with transparent S3 fallback on cold reads.
- **Developer Experience (`src/doctor.rs`, `docker-compose.dev.yml`, `deploy/homebrew/rudis.rb`)**:
  - `rudis doctor`: Checks `io_uring`/seccomp, `RLIMIT_NOFILE`, `vm.overcommit_memory`, THP, and live server health (`INFO`, `SLOWLOG`).
  - `rudis support-bundle`: Exports redacted `INFO ALL`, `SLOWLOG`, `LATENCY`, and `CONFIG GET *` into one file.
  - `docker compose -f docker-compose.dev.yml up`: Spins up Rudis (`6379` + `9092` + `9121` with `deploy/seccomp/rudis-io-uring.json`), MinIO S3, Prometheus, and Grafana in one command.
- **Rudis Kubernetes Operator (`deploy/k8s/operator/`)**: Adopts the Dragonfly Operator's single-CRD simplicity (`kind: Rudis`, `rudis.io/v1alpha1`) while speaking standard Redis/Rudis `INFO replication` and `REPLICAOF` (highest-offset primary election, pod `role=master|replica` labeling, `--kafka-port`, `--s3-snapshot-uri`, and `io_uring` seccomp).

---

[← Part 14: Collection Data Structures & Memory Packing](14-collection-data-structures-and-memory-packing.md) | [Back to Series Index](README.md)
