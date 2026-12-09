> **Language:** **English** | [中文](zh-CN/README.md)

# How Rudis Works Internally — Engineering Blog Series

Rudis's low-level reference docs in [`docs/internal/`](../internal/) cover all 21 subsystems in
source-file detail (~1.3 MB of specs). This **13-part single-topic series** tells the complete
engineering story from first principles — one coherent subsystem per post, following a consistent
arc (**Background → Architecture → Bottlenecks & Optimizations → Deep Engineering Lessons →
Benchmarks & Reproduction**), grounded in measured numbers and real commits from the repository.

- **Kindle / E-Reader Edition (Embedded Monospace + CJK Fonts):**
  - [English EPUB (`rudis-blog-en.epub`)](rudis-blog-en.epub)
  - [中文 EPUB (`rudis-blog-zh-CN.epub`)](rudis-blog-zh-CN.epub)
- **Launch Essay (Show HN):** [Testing a Redis-Compatible Database Like It Owes You Money](testing-a-database.md)

---

## Series Index

1. **[Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh](01-thread-per-core-and-io-uring.md)**
   How Rudis partitions keys across cores without global locks, how pipeline squashing and
   lock-free cross-shard `MGET`/`MSET` work, 16-core benchmarks vs. Dragonfly v2.1 & Valkey 9.2,
   and why taking locks on cross-shard `MSET` initially collapsed throughput by 98%.
2. **[Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte](02-storage-engine-and-memory.md)**
   Extendible hashing without stop-the-world resizes, `CompactKey` (24 B) + `CompactStr` (16 B)
   memory layout, jemalloc size-class snapping, 94.1 B/key (32 B values) and 1.14 KiB/key (−15% vs.
   Valkey 9.2 on 1 KiB values), and how a 30% `unit/lazyfree` CI flake exposed a 3.5 MiB/entry
   `slowlog` leak.
3. **[Part 3: Collection Data Structures, Bit-Packed Strings, and Native Extensions](03-collection-data-structures-and-memory-packing.md)**
   Multi-alphabet `CompactStr` bit-packing (64 B hex at 102.5 B/key, beating Valkey 9.2 by
   14.2 B/key), `SmallHash`/`PackedHash` (zero-alloc `HGETALL`, `HEXPIRE`), `PackedList` (−7.0% vs.
   Dragonfly v2.1), `PackedSet`, `PackedZSet` (−28.5%) + single-copy `ZIndex`, plus native Rust
   JSON and Bloom/Cuckoo/CMS/Top-K probabilistic structures.
4. **[Part 4: Forkless Persistence, Dual-Channel Replication, and Zero-Downtime Migration](04-persistence-replication-and-zero-downtime-migration.md)**
   Point-in-time RDB snapshots without `fork()`, parallel shard full sync (3.05 s → 0.97 s,
   594 MB/s), why `memfd_create` beat `Vec<u8>` by 35% on diskless loads, 14.2× cold AOF replay,
   and shard-to-shard `DFLY FLOW` live Valkey migration (659 MB/s, 1.06× Dragonfly v2.1).
5. **[Part 5: Built-in Sentinel HA, Atomic Slot Migration, and 250 ms Live Cluster Autoscaling](05-cluster-ha-and-live-autoscaling.md)**
   Zero-Sentinel 1M+2R HA (`cluster-replica-votes yes`, Sentinel discovery API, `/readyz/master`),
   3.42 s failover RTO with 0 lost `WAIT 1` writes, stepped CoW `CLUSTER MIGRATION`, and online
   Cluster Autoscaling (**0.237 s** Scale-Out / **0.225 s** Scale-In, 3.66× Dragonfly v2.1 /
   107× Valkey 9.2; **0.166 s / 0.159 s** on 4T nodes).
6. **[Part 6: Taming Skew, 1.19M tx/s Striped Transactions, and Per-Core Lock-Free Lua](06-taming-skew-transactions-and-lua-sandbox.md)**
   2-tier automatic hot-slot sub-sharding (**371K ops/s**, +4.82×), per-shard coherent single-hot-key
   shadow cache (**4.17M ops/s**, 4.58× Dragonfly v2.1), 1,024-stripe key seqlocks for mixed
   `MGET`/`MSET` (**377K ops/s**, +7.40×), pipelined cross-shard `MULTI/EXEC` (**696K–1.19M tx/s**,
   3.22×–4.61× Dragonfly v2.1), per-shard Lua VMs with no-convoy VLL (**89.0K ops/s**, +7.00×),
   and root-causing a cross-shard pipelined `MSET` torn-read bug.
7. **[Part 7: Beyond RAM — Per-Shard NVMe Tiered Storage and AI KV-Cache Offloading](07-nvme-tiering-and-ai-kv-cache.md)**
   Per-shard `io_uring` `O_DIRECT` NVMe tiering (**1.63×–2.83×** vs. Dragonfly v2.1 on tiered KV),
   immutable chunked NVMe offloading, and zero-copy large-value sharing for 1–4 MiB vLLM / LMCache
   KV-cache chunks (**5.26 GB/s** on 4 MiB `SET`).
8. **[Part 8: Full-Text Search, HNSW Vector Graphs, Quantization, and the `perf` Optimization Journey](08-search-and-hnsw-vector-engine.md)**
   Native Rust `FT.*` BM25 full-text search (**18.5K QPS**, +8.86× via `perf`, beating Dragonfly),
   multi-shard HNSW vector graphs (**4.1×–5.4×** KNN speedup at 99.1% Recall@10, p50 = 0.71 ms),
   Product Quantization (PQ), and `SEMANTIC.*` LLM semantic caching.
9. **[Part 9: Messaging & Streaming — Thread-per-Core Pub/Sub, Streams, and Native Kafka `9092` with Chunked NVMe/S3 Tiering](09-pubsub-streams-and-kafka-gateway.md)**
   Striped lock-free presence-bitmask Pub/Sub (**9.27M deliv/s**, +248%) & Durable `PUBLISH`
   (**645K ops/s** at 20.2 MB ΔRSS), `io_uring` blocking Streams, and the native Kafka wire-protocol
   gateway (`--kafka-port 9092`, hardware SSE4.2 CRC32C, zero-copy RecordBatch v2, Consumer Groups,
   and apples-to-apples benchmarks vs. official Apache Iggy `v0.10.0`).
10. **[Part 10: Self-Driving Operations — Hardware Auto-Configure, `AUTOTUNE`, and Cloud Gray-Failure Self-Healing](10-autotune-and-gray-failure-self-healing.md)**
    Default-on hardware Auto-Configure, `AUTOTUNE` + `TS.*` self-metrics + zero-overhead
    `AUTOTUNE DIAGNOSE`, and three zero-config cloud gray-failure safeguards (slow-replica
    protect-master, per-core CPU steal avoidance, slow-disk AOF `fsync`/IO PSI degradation).
11. **[Part 11: Cloud-Native Rudis — Zero-Dependency S3, Kubernetes Operator, and One-Command DX](11-cloud-native-s3-k8s-operator-and-dx.md)**
    Zero-dependency AWS SigV4 S3 backup & cold-chunk archival (4-worker parallel uploader cutting
    ΔRSS by 66.1%), minimalist Go Kubernetes Operator (`deploy/k8s/operator/`), `rudis doctor` &
    `rudis support-bundle`, Docker Compose dev stack, and Homebrew formula.
12. **[Part 12: Testing, Chaos Engineering, and Engineering Discipline](12-testing-chaos-and-engineering-discipline.md)**
    89 unmodified Redis/Valkey TCL suites, 7-SDK compatibility matrix (`valkey-glide`, `redis-py`,
    `go-redis`, `ioredis`, `Jedis`, `Lettuce`, `fred`), 8-scenario live Cluster Chaos suite (0 lost
    `WAIT 1` writes), 24/7 chaos soak, upstream Valkey/Dragonfly bug mining, and cutting CI from
    85 min to 16 min & multi-arch releases from 87 min to 6 min.
13. **[Part 13: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants](13-contributing-guide-and-codebase-map.md)**
    File-by-file `src/` map, step-by-step checklist for adding a Redis command (parser → ACL →
    routing → AOF/replication → RESP3 → tests), the 5 engineering invariants, and local test
    commands for first-time contributors.
