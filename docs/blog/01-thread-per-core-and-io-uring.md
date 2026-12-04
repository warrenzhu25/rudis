> **Language:** **English** | [中文](zh-CN/01-thread-per-core-and-io-uring.md)

# Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh

*Part 1 of [How Rudis Works Internally](README.md).*

Every Redis-compatible server eventually runs into the same question: **how do you use 16 or 64 CPU
cores without drowning in lock contention?**

The three engines in this space give three very different answers:

| Engine | Concurrency Model | Strengths | Trade-offs |
|---|---|---|---|
| **Valkey 9.2** | Single command execution thread + N I/O threads (`--io-threads`) | Zero cross-core coordination on multi-key commands; simple, battle-tested | Write-heavy workloads (`SET`, `MSET`, `HSET`) hit the single main thread ceiling |
| **Dragonfly v2.1** | Shared-nothing C++ fibers (Helio) on `io_uring` + DashTable + VLL locking | Scales well across cores; compact memory | C++ memory management; custom `DFLY FLOW` replication |
| **Rudis** | Shared-nothing Rust async tasks (Monoio) on `io_uring` + lock-free per-core-pair mesh | Rust memory safety; Redis-native `PSYNC` & Cluster; aggressive cross-shard pipeline squashing | 7/8 of single-key requests on 8 cores still cross a core boundary unless pipelined or cluster-routed |

This post explains how Rudis's execution engine works, what numbers it actually achieves, and the
hardest cross-shard problems we had to solve.

---

## 1. One Core, One Reactor, One Shard

At startup, Rudis spawns `N` worker threads (default `min(cores, 8)`, configurable via `--threads`)
and pins each thread to a dedicated physical CPU core. Each thread runs:

1. **Its own `io_uring` event loop** (via [Monoio](https://github.com/bytedance/monoio)). If
   `io_uring` is unavailable — for example inside Docker's default seccomp profile or an older
   kernel — Rudis automatically falls back to `epoll` and logs the fallback at startup.
2. **Its own `SO_REUSEPORT` listener socket** on port `6379` (or `--unixsocket`). The Linux kernel
   hashes the client's 4-tuple and distributes incoming TCP connections across cores without any
   central accept thread.
3. **Its own disjoint slice of the keyspace (`RudisTable`)**. No `Arc<RwLock<HashMap>>`, no global
   dictionary lock, no mutex on the hot path.

```text
   Client TCP / Unix Socket
              │
    Kernel SO_REUSEPORT
      ┌───────┴───────┐
      ▼               ▼
 ┌─────────┐     ┌─────────┐
 │ Core 0  │     │ Core 1  │
 │ Monoio  │◄───►│ Monoio  │   ← Lock-free per-core-pair SPSC ring mesh
 │ Shard 0 │     │ Shard 1 │
 └─────────┘     └─────────┘
```

When a command arrives on Core 0, Rudis hashes the key (`hash(key) % N`):
- **Local hit (1/N of requests):** executes synchronously on Core 0's `RudisTable` with zero
  context switches and zero atomic synchronization.
- **Remote hit ((N-1)/N of requests):** crosses a lock-free ring buffer to the owning shard core,
  executes there, and returns a compact 64-byte `CompactResp` directly to Core 0's reply buffer.

---

## 2. How Rudis Handles the Cross-Shard Cost

On a 16-core server, **15 out of 16** single-key requests arrive on the "wrong" core. If you pay
one channel round-trip per command, cross-core latency dominates. Rudis attacks this in three
layers:

### Layer 1: Pipeline Squashing (`src/connection/squash.rs`)
When a client pipelines 16 commands (or sends a 10-key `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS`,
or `TOUCH`), Rudis does **not** send 16 separate messages across the mesh. Instead:
1. It parses the entire read batch in one pass.
2. Local-shard commands execute immediately on the current thread.
3. Remote-shard commands are **grouped by target shard** (`remote_batches[target_shard]`) and
   flushed as **one message per touched shard** in parallel.

A 16-command pipeline across 8 shards becomes at most 7 batched hops instead of 14 serial hops —
and a 10-key `MGET` or `DEL` fans out to all touched shards in a single parallel round trip.

### Layer 2: In-Place Overwrites & Zero-Copy Reply Framing
Hot-path `SET` overwrites same-length `CompactStr` values in place without reallocating, and
single-key replies are framed into a stack-sized `CompactResp` (64 B) instead of heap-allocating a
`Vec<u8>` per reply.

### Layer 3: Lock-Free Cross-Shard `MGET` / `MSET` (`XShardWriteGuard`)
This was one of the biggest design surprises in Rudis.

---

## 3. Real Benchmarks (16 Cores, AMD EPYC 7B13)

Measured with `scripts/benchmark_multicore_suite.py` (16 physical cores for server, 16 for
`memtier_benchmark`, 64 connections, 1 KB values, 3 interleaved rounds of 5 s, medians):

| Workload (16 cores) | Rudis | Dragonfly v2.1 | Valkey 9.2.0 (`--io-threads 16`) | Rudis vs. Dragonfly |
|---|---:|---:|---:|---:|
| `SET`, pipeline 16 | **2,614,721 ops/s** | 2,380,912 ops/s | 563,486 ops/s | +9.8% |
| `GET`, pipeline 16 | **2,394,607 ops/s** | 1,626,119 ops/s | 1,315,410 ops/s | +47.3% |
| `SET`, no pipeline | **543,710 ops/s** | 462,336 ops/s | 323,410 ops/s | +17.6% |
| `GET`, no pipeline | **597,478 ops/s** | 471,751 ops/s | 507,509 ops/s | +26.7% |
| `MGET` 10 random keys, pipeline 8 | **1,021,404 ops/s** | 423,544 ops/s | 352,942 ops/s | **+141.2%** |
| `DEL` 10 random keys, pipeline 8 | **851,234 ops/s** | 403,231 ops/s | 651,653 ops/s | **+111.1%** |

**The honest nuance:**
- At **8 cores**, the race is much tighter: Rudis still beats Dragonfly (+1% to +121%), while
  Valkey beats Rudis on unpipelined `SET` and 10-key `DEL` (where Valkey pays zero cross-core hops).
- **Large-value `SET` (64 KB–256 KB)** on 8 cores sits at ~0.82×–0.88× Valkey because 7/8 of
  incoming `Bytes` buffers are allocated on the ingress core's jemalloc arena and freed on the
  owning shard core. At 4 MB (`vLLM` KV-cache block size), Rudis pulls ahead of Valkey (**5.26 vs.
  5.03 GB/s, 1.05×**).

---

## 4. Challenges We Hit & How We Fixed Them

### Challenge 1: VLL Locking on Cross-Shard `MSET` Tanked Throughput by −98%
**Problem:** To make cross-shard `MGET` atomic against concurrent `MSET` (so a reader never sees
half of an `MSET`), our first implementation acquired VLL (Very Lightweight Locking) locks on every
touched shard for both `MGET` and `MSET`. Under concurrent `MSET` load, every `MSET` serialized
behind every other `MSET`, **crashing throughput by 98%**.

**Fix:** We switched `MSET` to an optimistic lock-free seqlock (`XShardWriteGuard` in
`src/router.rs`). Normal `MSET`s bump an atomic counter (`XSHARD_LOCKFREE_WRITERS`) and write
without taking any shard locks. A cross-shard `MGET` checks the sequence counter before and after
reading; if a write raced with it, it retries up to a small bound and only *then* asks writers to
drain and take VLL locks for that one read. Result: linear scaling on `MSET` AND linearizable
`MGET` isolation.

### Challenge 2: Split 2 MiB Client Query Buffers Staying Pinned
**Problem:** Under bursty large-command traffic (like a 1.04 MiB `SADD`), `BytesMut` allocated a
2 MiB buffer, split off 1.04 MiB, and left 984 KiB behind. Because our shrink threshold
`QUERY_BUF_KEEP_BYTES` was 1 MiB, the 984 KiB tail stayed pinned on idle connections.

**Fix:** Lowered `QUERY_BUF_KEEP_BYTES` to **512 KiB** and added a jemalloc thread-cache flush when
large query buffers are released (`5db23c2`, `df147da`).

---

*Next up: [Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte](02-storage-engine-and-memory.md).*
