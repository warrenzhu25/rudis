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

## 3. Benchmark: 4-Shard Kafka Produce/Fetch + Chunked NVMe Tiering

Measured on a 32-physical-core Linux VM (`taskset -c 0-23`, release build, `--threads 4 --kafka-port 19099 --aof false`, `scripts/benchmark_kafka.py` driving 4 concurrent pure-Python Kafka clients across 4 partitions, 200,000 × 256 B messages = **48.83 MB** raw payload, 100 msgs/batch):

| Metric | Rudis (4 Shards, Chunked NVMe Tiering ON) |
|---|---:|
| **Produce Throughput** | **661,924.5 msgs/sec** (**161.60 MB/s**) |
| **Produce Batch Latency (P50 / P99)** | **0.349 ms** / **3.690 ms** |
| **Fetch Throughput (Cold NVMe + Hot RAM)** | **640,059.5 msgs/sec** (**156.26 MB/s**) |
| **Fetch Batch Latency (P50 / P99)** | **5.792 ms** / **8.612 ms** |
| **Raw Payload Stored** | **48.83 MB** |
| **Process RSS Before / After** | `20.56 MB` → `27.55 MB` (**ΔRSS = 6.99 MB**) |
| **Effective RAM Savings vs. Raw Payload** | **−85.7%** |

Even driven by single-process Python clients with full RecordBatch v2 CRC32C verification on every batch, 4 shards sustain **>660K msgs/s Produce** and **>640K msgs/s Fetch** while keeping **85.7% of historical message bytes off RAM** on NVMe.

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
