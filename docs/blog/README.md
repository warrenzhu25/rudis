> **Language:** **English** | [中文](zh-CN/README.md)

# How Rudis Works Internally — Engineering Blog Series

Rudis's low-level reference docs in [`docs/internal/`](../internal/) cover all 21 subsystems in
source-file detail (~1.3 MB of specs). That's useful when modifying a specific module, but hard to
read end-to-end if you just want to understand **how Rudis actually works**, **how it differs from
Valkey and Dragonfly**, **what the real benchmark numbers look like**, and **what bugs and
bottlenecks we hit along the way**.

This 15-part series tells the full engineering story in plain English, grounded in measured numbers
and real commits from the repository.

---

## Series Index

- **Read as one single page (all 10 parts merged): [How Rudis Works Internally (Complete Edition)](how-rudis-works-internally-full.md)**
- **Launch Essay (Show HN): [Testing a Redis-Compatible Database Like It Owes You Money](testing-a-database.md)**
1. **[Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh](01-thread-per-core-and-io-uring.md)**
   How Rudis partitions keys across cores without global locks, how pipeline squashing and
   lock-free cross-shard `MGET`/`MSET` work, 16-core benchmarks vs. Dragonfly v2.1 & Valkey 9.2,
   and why taking locks on cross-shard `MSET` initially killed throughput by 98%.
2. **[Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte](02-storage-engine-and-memory.md)**
   Extendible hashing without stop-the-world resizes, `CompactKey` (24 B) + `CompactStr` (16 B)
   memory layout, 94.1 B/key (32 B values) and 1,142 B/key (−15% vs. Valkey on 1 KiB values), and
   how a 30% `unit/lazyfree` CI flake exposed a 3.5 MiB/entry `slowlog` leak.
3. **[Part 3: Fork-less Snapshots, 3× Faster Full Sync, and Why `Vec<u8>` Lost to `memfd_create`](03-forkless-persistence-and-3x-full-sync.md)**
   Point-in-time RDB snapshots without `fork()`, parallel shard full sync (3.05 s → 0.97 s,
   594 MB/s), dual-channel replication, and why a naive in-memory `Vec<u8>` diskless spool was
   35% slower than temp-file `mmap` until we switched to Linux `memfd_create`.
4. **[Part 4: Built-in Sentinel HA, Redis Cluster, and Atomic Slot Migration](04-cluster-ha-and-atomic-slot-migration.md)**
   Zero-Sentinel 1M+2R HA (`cluster-replica-votes yes`, Sentinel discovery API, `+switch-master`,
   `/readyz/master`), 3.42 s failover RTO with 0 lost `WAIT 1` writes, stepped copy-on-write
   `CLUSTER MIGRATION`, and the RESP3/Docker bugs caught by real SDK & `kind` tests.
5. **[Part 5: Beyond RAM — NVMe Tiered Storage, HNSW Vector Search, and AI / vLLM Workloads](05-nvme-tiering-and-ai-workloads.md)**
   Spilling cold values to NVMe over `io_uring`, zero-copy large-value sharing for 1–4 MiB vLLM /
   LMCache KV-cache chunks (5.26 GB/s on 4 MiB SET), and sub-millisecond multi-shard HNSW
   semantic caching (p50 = 0.71 ms).
6. **[Part 6: Testing a Database Like It Owes You Money](06-testing-and-engineering-discipline.md)**
   89 unmodified Redis/Valkey TCL suites, a 7-SDK compatibility matrix (including `valkey-glide`),
   24/7 6-node cluster chaos soak, fuzzing, `memtier` A/B regression gates, cutting local CI from
   85 min to 16 min, and cutting multi-arch releases from 87 min (QEMU) to 6 min (native ARM64).
7. **[Part 7: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants](07-contributing-guide-and-codebase-map.md)**
   File-by-file `src/` map, step-by-step checklist for adding a Redis command (parser → ACL →
   routing → AOF/replication → RESP3 → tests), the 5 engineering invariants, and local test
   commands for first-time contributors.
8. **[Part 8: Profiling & Optimizing Every Subsystem with Linux `perf`](08-profiling-and-optimizing-subsystems.md)**
   Full-subsystem benchmarks vs. Valkey 8.1.9 & Dragonfly v1.39 (RDB vs. 8-process Valkey, AOF
   14.2× cold replay, Lua, Streams, JSON, Probabilistic, ACL/TLS 1.3), plus three `perf`-driven
   optimization cycles: Pub/Sub +248% (9.27M deliv/s), HNSW KNN 4.1–5.4× (99.1% Recall@10),
   Full-Text BM25 8.86× (18.5K QPS, beating Dragonfly), and Lua sandbox hardening.
9. **[Part 9: Taming Skew — Hot Slots, Single Hot Keys, Cross-Shard Lua, and Mixed `MGET`/`MSET`](09-taming-skew-hot-slots-hot-keys-and-cross-shard-atomicity.md)**
   Solving real-world skew and cross-shard concurrency bottlenecks on 8 cores: lock-free no-convoy
   VLL cross-shard Lua (**89K/s**, +7.00×, beating Dragonfly), 2-tier auto hot-slot sub-sharding &
   rebalancing (**371K/s** `HOT-LUA-1K` +4.82×, **−40.5%** noisy-neighbor p99), per-shard coherent
   hot-key shadow cache (**4.17M/s**, p99 0.455 ms, 4.58× Dragonfly), and 1,024-stripe key seqlocks
   for mixed 80/20 `MGET`/`MSET` (**377K/s**, +7.40×, 1.56× Dragonfly).
10. **[Part 10: 250ms Live Cluster Autoscaling, 1,024-Stripe VLL Transactions, and Catching a Real Torn-Read Bug](10-250ms-live-cluster-autoscaling-and-striped-transactions.md)**
   3-way online Cluster Autoscaling (`3M→4M→3M`, HA `3M+3R→4M+4R`, and 16-core `3M×4T→4M×4T`):
   **0.237 s** Scale-Out (**102.9 MB/s**, 3.66× Dragonfly / 106.5× Valkey), **0.225 s** Scale-In
   (**108.1 MB/s**, 1.36× Dragonfly / 359.5× Valkey), **0.166 s / 0.159 s** (`152.7 MB/s`) on 4T
   nodes, pipelined cross-shard `MULTI/EXEC` at **696K–1.19M tx/s** (3.22×–4.61× Dragonfly), and
   root-causing a pipelined cross-shard `MSET` torn-read bug before promotion.
11. **[Part 11: Inside Search, Vector/Semantic Cache, Pub/Sub, and Self-Driving Auto-Tune](11-search-vector-and-pubsub-internals.md)**
   How Rudis's native Rust `FT.*` / HNSW / Product Quantization / `SEMANTIC.*` engine, striped
   lock-free presence-bitmask Pub/Sub & Redis 7 `SPUBLISH`, and default-on hardware Auto-Configure
   + `AUTOTUNE` + `TS.*` self-metrics + zero-overhead `AUTOTUNE DIAGNOSE` differ from Redis,
   Valkey, and Dragonfly, with explicit trade-offs.
12. **[Part 12: Lua Without Global Locks, Streams, Native JSON, Probabilistic Structures, and Streaming RDB](12-lua-streams-json-and-probabilistic-internals.md)**
   Per-shard Lua VMs with no-convoy VLL cross-shard atomicity & sandbox hardening, `io_uring`
   blocking Streams, native Rust JSON & Bloom/Cuckoo/CMS/Top-K, and zero-disk streaming
   incremental RDB + shard-to-shard `DFLY FLOW` replication (658.9 MB/s live Valkey migration,
   1.06× Dragonfly).

13. **[Part 13: Chaos Engineering, Cloud Gray-Failure Self-Healing, and Mining Upstream Production Bugs](13-chaos-engineering-gray-failures-and-upstream-bug-mining.md)**
    8-scenario live Cluster Chaos suite (36 s, 0 lost `WAIT 1` writes, high-RTT WAN proxy),
    zero-config gray-failure safeguards (slow-replica protect-master, per-core CPU steal core
    avoidance, slow-disk AOF `fsync`/IO PSI degradation), and real bugs caught via Valkey/Dragonfly
    commit mining and CI.
14. **[Part 14: Collection Data Structures, Bit-Packed Strings, and Memory Packing](14-collection-data-structures-and-memory-packing.md)**
    Multi-alphabet `CompactStr` bit-packing (inline up to 30 B hex, 64 B ASCII 117.9 B/k tying
    Valkey 9.2, 64 B hex 102.5 B/k beating Valkey by 14.2 B/k), `RawSegment::grow_arena` jemalloc
    size-class snapping, `SmallHash`/`PackedHash` (zero-alloc `HGETALL`, `HEXPIRE`), `PackedList`
    (−7.0% vs. Dragonfly v2.1), `PackedSet`, `PackedZSet` (−28.5%) / single-copy `ZIndex`,
    cross-shard `BlockHub` & `SORT`, plus full ΔPSS comparison vs. Valkey 9.2 & Dragonfly v2.1.
15. **[Part 15: Unified Redis + Kafka on One `io_uring` Engine — Chunked NVMe/S3 Tiering & K8s Operator](15-unified-redis-kafka-chunked-nvme-s3-tiering.md)**
    Native Kafka wire-protocol gateway (`--kafka-port 9092`, RecordBatch v2 + CRC32C + LZ4, Consumer
    Groups, zero-spin `BlockHub` long-poll, live Redis Stream & Durable Pub/Sub interop), Apache
    Iggy-style immutable chunked NVMe tiering (**966.6K msgs/s Produce**, **772.9K msgs/s Fetch** —
    **82.7%** of official Apache Iggy `v0.10.0` at **5.1×–8.4× less RSS**; **1.63×–2.83×** vs.
    Dragonfly `v2.1` on NVMe tiered KV; Durable `PUBLISH` **645.0K ops/s** at **20.2 MB ΔRSS**),
    zero-dependency AWS SigV4 S3 backup/archival, `rudis doctor` / `support-bundle` / Docker dev
    stack, and a minimalist Rudis K8s Operator.
