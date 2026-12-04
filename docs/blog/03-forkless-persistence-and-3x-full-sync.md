> **Language:** **English** | [中文](zh-CN/03-forkless-persistence-and-3x-full-sync.md)

# Part 3: Fork-less Snapshots, 3× Faster Full Sync, and Why `Vec<u8>` Lost to `memfd_create`

*Part 3 of [How Rudis Works Internally](README.md).*

Redis and Valkey rely on Unix `fork()` for `BGSAVE`, `BGREWRITEAOF`, and full-sync replication.
`fork()` is magical on a single-threaded C process, but **dangerous on a multi-threaded
thread-per-core engine** (forking a process with active `io_uring` rings and worker threads is a
minefield, and kernel copy-on-write page faults can double memory usage during heavy writes).

Rudis implements **point-in-time RDB snapshots and full-sync replication with zero `fork()` calls**
while staying 100% wire-compatible with standard Redis/Valkey `PSYNC` and RDB v11.

---

## 1. Point-in-Time Snapshots Without `fork()`

When a `BGSAVE` or `+FULLRESYNC` starts:
1. Rudis coordinates a brief cut across all shards (`AofImage` / copy-on-write snapshot epoch) so
   cross-shard `MSET` and `MULTI/EXEC` blocks are either completely inside the snapshot or
   completely after it.
2. Each shard walks its own `RawSegment`s incrementally between normal client requests.
3. If a client mutates or deletes a key that hasn't been serialized yet, **the shard serializes the
   key's pre-mutation value first** into the snapshot buffer before applying the write.

The result is identical to `fork()` semantics — an exact point-in-time RDB — with **no child
process, no page-table copy spike, and no 2× CoW memory explosion**.

---

## 2. Making Full Sync 3.14× Faster (3.05 s → 0.97 s)

Our first full-sync implementation worked and passed Redis's replication TCL tests, but syncing
**1M × 512 B (524 MB RDB / 577 MB RAM)** took **3.05 seconds**. Profiling revealed three textbook
bottlenecks:

1. **Serial shard snapshots on the master:** The master asked Shard 0 for a chunk, awaited TCP
   `write_all`, then asked Shard 1. Seven cores sat idle while one core serialized.
2. **Naive `$EOF:` mark scanning on the replica:** In diskless `$EOF:<40-hex>` framing, the replica
   scanned incoming bytes for the 40-byte EOF marker with `buf.windows(40).position(...)`. On a
   524 MB RDB, that's **524 million `memcmp` calls ≈ 1.5 seconds of pure CPU**!
3. **8× redundant CRC64 verification:** After receiving the RDB, all 8 shards loaded their keys in
   parallel — and every shard independently computed CRC64 over the entire 524 MB file.

### The Fix (`9825e1c`)
- **Parallel shard snapshots:** All shards serialize into ~2 MB chunks in parallel (each chunk
  prefixed with a 2-byte `SELECTDB` so interleaved chunks remain valid RDB), streamed over TCP as
  chunks complete.
- **SIMD EOF scan:** Replaced `windows(40).position()` with `memchr::memmem::find` (SIMD
  substring search).
- **Streaming CRC64:** `RdbSpool` updates CRC64 incrementally as bytes arrive from the socket, so
  all 8 shards skip per-shard CRC64 once the streaming checksum matches.

### Measured Results (8-Thread Master → 8-Thread Replica)

| Dataset | Before | After (`9825e1c`) | Speedup | Throughput |
|---|---:|---:|---:|---:|
| **1M × 512 B** (524 MB RDB) | 3.049 s | **0.970 s** | **3.14×** | **594.3 MB/s** |
| **2M × 64 B** (153 MB RDB) | 1.047 s | **0.466 s** | **2.25×** | **527.9 MB/s (4.29M keys/s)** |

---

## 3. Dual-Channel Replication (`dual-channel-replication-enabled` / `repl-rdb-channel`)

Under heavy write load during a full sync (~60 MB/s writes with a 32 MB replica output buffer
limit), a single-connection `PSYNC` buffers all writes on the master while the RDB transfers —
repeatedly tripping `client-output-buffer-limit replica` and looping forever.

Like Valkey 8 / Redis 8, Rudis supports **dual-channel replication**: the replica opens a dedicated
RDB channel for the snapshot while a second main connection immediately streams live writes into
the replica's own buffer. In our 60 MB/s write-storm test, single-channel full sync looped 13–18
times without ever linking; dual-channel linked on the **first attempt in ~2.3 s**.

---

## 4. War Stories: Two Bugs Our Tests & Benchmarks Caught

### Story 1: Why In-Memory `Vec<u8>` Was 35% SLOWER Than Writing to Disk
When we implemented true diskless loading (`repl-diskless-load=on-empty-db`), our first version
buffered the incoming RDB into a `Vec<u8>` instead of a temp file. Every unit and TCL test passed.
Then we ran an A/B benchmark on 545 MiB:
- Temp file + `mmap`: **1.13 s**
- In-memory `Vec<u8>`: **1.52 s (35% slower!)**

**Why?** `$EOF:` transfers don't declare their total size up front. `Vec<u8>` doubled capacity at
1, 2, 4, …, 512, 1024 MiB — copying **~1.5 GB of RAM** and churning jemalloc huge extents.

**Fix (`2e65902`):** On Linux, `RdbSpool::in_memory` now creates an anonymous RAM-backed file via
`libc::memfd_create("rudis-rdb-spool", MFD_CLOEXEC)` and maps it in O(1) with
`MappedFile::from_file`. Result: **1.25 s** — matching temp-file `mmap` with **zero disk I/O**,
zero temp files, and instant page reclamation on drop.

### Story 2: Stray `SELECTDB` Bytes Breaking Atomic Slot Migration
Right after shipping parallel shard full sync, nightly CI failed in
`unit/cluster/atomic-slot-migration`. Why? `AofImage::start_migration` reused the same chunked
snapshot code, and our new 2-byte binary RDB `SELECTDB` (`0xFE 0x00`) got injected straight into
ASM's RESP `RESTORE` stream! Guarding `SELECTDB` emission with `self.migration.is_none()`
(`2249e22`) fixed it cleanly.

---

*Next up: [Part 4: Built-in Sentinel HA, Redis Cluster, and Atomic Slot Migration](04-cluster-ha-and-atomic-slot-migration.md).*
