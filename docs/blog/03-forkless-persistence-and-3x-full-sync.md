> **Language:** **English** | [中文](zh-CN/03-forkless-persistence-and-3x-full-sync.md)

# Part 3: Fork-less Snapshots, 3× Faster Full Sync, and Why `Vec<u8>` Lost to `memfd_create`

*Part 3 of [How Rudis Works Internally](README.md).*

Redis and Valkey rely on Unix `fork()` for `BGSAVE`, `BGREWRITEAOF`, and `+FULLRESYNC`. On a
single-threaded C process, `fork()` is a superpower. On a multi-threaded `io_uring` engine, `fork()`
is a liability: active `io_uring` file descriptors and worker threads cannot be safely inherited,
and heavy write traffic during a snapshot triggers kernel copy-on-write page faults that can
**double RSS**.

This post walks through Rudis's fork-less snapshot engine, how we cut full sync by **3.14×** down
to **594 MB/s**, the exact sliding-window streaming CRC64 & `$EOF:` state machine in `RdbSpool`,
and why a naive `Vec<u8>` diskless buffer lost to disk by 35% until we switched to Linux
`memfd_create`.

---

## 1. Fork-less Point-in-Time Snapshots (`AofImage` Copy-on-Write)

How do you produce an exact point-in-time RDB across `N` independent shards without `fork()`?

1. **Coordinated Snapshot Cut (`ReplicationHub::apply_token`):** Before starting the snapshot,
   Rudis briefly holds back cross-shard writes so every shard records its snapshot epoch at a
   consistent cut — a cross-shard `MSET` or `MULTI/EXEC` block is either completely inside the RDB
   or completely after it in the replication stream.
2. **Per-Shard Incremental Walk:** Each shard iterates its `RawSegment`s in small steps between
   client requests, emitting ~2 MiB chunks of RDB v11 records.
3. **Key-Level Pre-Image Hook (Copy-on-Write in Userspace):** Whenever a client mutates, overwrites,
   expires, or deletes a key whose segment hasn't been dumped yet, **the shard serializes the key's
   pre-mutation value into the snapshot buffer first**, marks it dumped, and only then applies the
   client write.

You get **100% `fork()` point-in-time semantics** with zero child processes, zero page-table copy
latency, and memory overhead bounded only by the keys actually mutated while the snapshot runs.

---

## 2. Profiling & Fixing Full Sync: 3.049 s → 0.970 s (3.14×, 594 MB/s)

Our first full-sync implementation passed Redis's replication TCL suites, but syncing **1M × 512 B
(524 MB RDB / 577 MB RAM)** took **3.049 s**. Profiling exposed three massive bottlenecks:

1. **Master serialized 1 shard at a time:** `stream_full_sync` asked Shard 0 for a chunk, awaited
   TCP `write_all`, then asked Shard 1 — leaving 7 cores idle.
2. **Replica burned ~1.5 s on naive `$EOF:` scanning:** In diskless `$EOF:<40-hex-mark>` framing,
   finding the 40-byte EOF marker with `buf.windows(40).position(...)` executed **524 million
   `memcmp` calls** on a 524 MB RDB!
3. **8× redundant CRC64 passes on load:** After receiving the RDB, all 8 shards loaded their own
   keys in parallel — and every shard independently computed CRC64 over the entire 524 MB file.

### The Three-Part Fix (`9825e1c`)

1. **Parallel Shard Snapshot Pipeline:** The master starts all `N` shard `AofImage` iterators in
   parallel. Because chunks from different shards arrive interleaved, each ~2 MiB chunk is prefixed
   with a 2-byte RDB `SELECTDB` opcode (`0xFE <db>`), keeping the merged stream a valid RDB v11
   file while saturating all cores + TCP simultaneously.
2. **SIMD EOF Detection (`memchr::memmem::find`):** Replaced `windows(40).position()` with SIMD
   `memmem` across the incoming slice plus a 39-byte `carry` boundary buffer (handling markers
   split across two TCP `read()`s).
3. **Incremental Streaming CRC64 (`RdbSpool::write_rdb_bytes`):** As bytes arrive from the socket,
   `RdbSpool` holds back the trailing 8 bytes in `tail: [u8; 8]` (which contain the little-endian
   RDB v5+ CRC64 footer) and feeds every preceding byte into `crc64_update(self.crc, ...)` in real
   time:

```rust
// Inside RdbSpool::finish() (src/replication.rs:5013)
if bytes.len() >= 18
    && bytes.starts_with(b"REDIS")
    && crate::redis_rdb::header_version(&bytes).is_ok_and(|v| v >= 5)
    && self.tail_len == 8
{
    let expected = u64::from_le_bytes(self.tail);
    if expected == 0 || expected == self.crc {
        crc_verified = true; // All 8 shards skip per-shard CRC64 during load!
    }
}
```

### Measured Results (8-Thread Master → 8-Thread Replica)

| Dataset | Before | After (`9825e1c`) | Speedup | Throughput |
|---|---:|---:|---:|---:|
| **1M × 512 B** (524 MB RDB) | 3.049 s | **0.970 s** | **3.14×** | **594.3 MB/s** |
| **2M × 64 B** (153 MB RDB) | 1.047 s | **0.466 s** | **2.25×** | **527.9 MB/s (4.29M keys/s)** |

---

## 3. Why `Vec<u8>` Lost to Disk by 35% — And How Linux `memfd_create` Won (`2e65902`)

Next, we implemented true in-memory diskless loading (`repl-diskless-load=on-empty-db` / `swapdb`
when `maxmemory == 0`). Our first version simply wrote incoming bytes into `SpoolSink::Memory(Vec<u8>)`.
Every test passed — and then we ran an A/B benchmark on 545 MiB:

| Mode (1M × 512 B, 545 MiB RAM) | Median Time | Throughput | Disk I/O |
|---|---:|---:|---|
| `disabled` (temp file + `mmap`) | 1.127 s | 483.7 MiB/s | Writes 524 MB temp file |
| `on-empty-db` (`Vec<u8>`) | **1.516 s (−35%!)** | 359.5 MiB/s | Zero |
| **`on-empty-db` (`memfd_create` + `mmap`)** | **1.248 s (+21% vs `Vec`)** | **436.9 MiB/s** | **Zero** |

**Why did `Vec<u8>` lose so badly?**
In `$EOF:` framing, the replica doesn't know the RDB's final size up front. `Vec::with_capacity(1 MiB)`
doubled at 2, 4, 8, 16, 32, 64, 128, 256, 512, and **1,024 MiB** — reallocating and `memcpy`-ing
**~1.5 GB of RAM** and churning jemalloc huge extents.

**The Linux `memfd_create` solution (`src/replication.rs:4800`, `src/aof.rs:1553`):**
1. Create an anonymous RAM-backed descriptor via `libc::memfd_create(c"rudis-rdb-spool".as_ptr(), libc::MFD_CLOEXEC)`.
2. Stream incoming chunks via `file.write_all(slice)` — kernel `tmpfs`/shmem pages grow in 4 KiB
   pages with **zero reallocations and zero `memcpy`**.
3. On `finish()`, map the fd directly in O(1) via `MappedFile::from_file(&file)` (`mmap(PROT_READ,
   MAP_PRIVATE)` + `madvise(MADV_SEQUENTIAL)`), wrap in `Bytes::from_owner(map)`, and close the fd.
   The instant all 8 shards finish loading and drop `Bytes`, `munmap` reclaims 100% of the RAM
   immediately — **zero disk I/O, zero temp files, zero jemalloc fragmentation**.

---

## 4. Dual-Channel Replication & The ASM `SELECTDB` Bug

- **Dual-channel (`dual-channel-replication-enabled` / `repl-rdb-channel`):** Under ~60 MB/s write
  load with a 32 MB `client-output-buffer-limit replica`, single-channel `PSYNC` retried 13–18
  times without linking; dual-channel separates the RDB transfer from the live write stream and
  linked on the **first attempt in ~2.3 s**.
- **The ASM `SELECTDB` regression (`2249e22`):** Right after shipping parallel shard full sync,
  `unit/cluster/atomic-slot-migration` failed because `AofImage::start_migration` shared the
  chunked snapshot path and injected binary RDB `SELECTDB` (`0xFE 0x00`) into ASM's RESP `RESTORE`
  stream. Guarding `SELECTDB` emission with `self.migration.is_none()` fixed it immediately.

---

*Next up: [Part 4: Built-in Sentinel HA, Redis Cluster, and Atomic Slot Migration](04-cluster-ha-and-atomic-slot-migration.md).*
