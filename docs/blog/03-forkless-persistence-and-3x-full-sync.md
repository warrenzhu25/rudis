> **Language:** **English** | [中文](zh-CN/03-forkless-persistence-and-3x-full-sync.md)

# Part 3: Fork-less Snapshots, 3× Faster Full Sync, and Why `Vec<u8>` Lost to `memfd_create`

*Part 3 of [How Rudis Works Internally](README.md).*

For fifteen years, Redis's secret weapon for persistence and replication has been a single Unix
system call: `fork()`. Need an RDB snapshot (`BGSAVE`) or a full sync for a new replica? Call
`fork()`, let the Linux virtual-memory subsystem freeze a point-in-time view of the heap via
copy-on-write page tables, and stream the snapshot from the child while the parent keeps serving
clients.

On a single-threaded C process, `fork()` is brilliant. On a multi-threaded `io_uring` engine,
`fork()` is a non-starter. You cannot safely inherit live `io_uring` rings or 16 running worker
threads across `fork()`, and even in Redis itself, heavy write traffic during a `fork()` snapshot
triggers thousands of kernel 4 KiB page-copy faults that can **double RSS** and spike tail latency.

This third part of the series explains how Rudis builds exact point-in-time RDB snapshots and
full-sync streams with **zero `fork()` calls** while remaining 100% wire-compatible with standard
Redis/Valkey `PSYNC2`, how profiling cut full-sync wall-clock time by **3.14×** (3.049 s → 0.970 s,
**594 MB/s**), and why our first "zero-disk-I/O" `Vec<u8>` diskless buffer turned out to be **35%
slower than writing a temp file** — until we replaced it with Linux `memfd_create`.

---

## Point-in-Time Snapshots Without `fork()` (`AofImage` Userspace CoW)

How do you freeze a consistent point in time across 8 or 16 shared-nothing shards without `fork()`
and without pausing the server for seconds?

Rudis solves this with a three-step **userspace copy-on-write snapshot** (`AofImage` in
`src/aof.rs` and `src/replication.rs`):

1. **A brief coordinated cut (`ReplicationHub::apply_token`):** Before any shard starts dumping
   keys, Rudis holds back cross-shard writes for a fraction of a millisecond so every shard stamps
   its snapshot epoch at the exact same logical cut. A cross-shard `MSET` or `MULTI/EXEC` block is
   guaranteed to land either completely inside the RDB or completely after it in the replication
   stream — never torn in half.
2. **Incremental per-shard iteration:** Each shard walks its own `RawSegment`s in small slices
   interleaved with normal client requests, serializing keys into ~2 MiB RDB v11 chunks.
3. **Key-level pre-image hook:** Whenever a client overwrites, expires, or deletes a key whose
   segment has not yet been visited by the active snapshot, **the shard serializes the key's old
   (pre-mutation) value into the snapshot buffer first**, marks that key dumped, and only then
   applies the new write.

Notice the trade-off versus `fork()`: you pay a tiny branch check on writes while a snapshot is
active, and in return you get **zero child processes, zero page-table duplication stalls, and memory
overhead proportional only to the keys actually mutated during the save** — not every 4 KiB page
that happened to share a cache line with a mutated key.

### Measured `BGSAVE` & Cold-Load Benchmark (1M × 1 KB Random Data, 8 Cores)

To verify that trade-off against real production deployments, we benchmarked **1,000,000 × 1 KB
random incompressible keys (~1 GB on real NVMe disk)** across 8 physical cores (`scripts/benchmark_rdb.py`,
full report in [`docs/benchmarks/rdb_snapshot.md`](../benchmarks/rdb_snapshot.md)), comparing Rudis
against single-process **Valkey 8.1.9 (1×8)**, **8-process Valkey (8×1 on one VM)**, and
**Dragonfly v1.39** (both standard `.rdb` and native `.dfs`):

| Engine (8 physical cores) | Idle `BGSAVE` | Active `SET` (Retention) | Active p99 / p99.9 | Active CoW `+PSS` | Cold Load |
|---|---:|---:|---:|---:|---:|
| **Rudis 0.1.0 (RDB)** | **1.97 s** (503.5 MB/s) | **1,311,704 /s (90.5%)** | **1.01 / 2.72 ms** | **+52.5 MB (+4.8%)** | **1.04 s** |
| **Valkey 8.1.9 (1×8 RDB)** | 7.88 s (126.2 MB/s) | 194,114 /s (45.4%) | 7.78 / 16.89 ms | +224.1 MB (+17.1%) | 2.97 s |
| **Valkey 8.1.9 (8×1 Multi-Proc)** | 1.25 s (791.8 MB/s) | 1,642,152 /s (87.0%) | 0.75 / 3.71 ms | **+941.4 MB (+70.6%!)** | 0.40 s |
| **Dragonfly v1.39 (RDB)** | 17.40 s (57.1 MB/s) | 728,005 /s (80.2%) | 1.18 / 4.00 ms | +729.1 MB (+67.0%) | 2.78 s |
| **Dragonfly v1.39 (Native DFS)** | 4.52 s (196.6 MB/s) | 624,114 /s (72.0%) | 1.65 / 5.38 ms | +29.0 MB (+2.7%) | 0.38 s |

The **Valkey 8×1 multi-process** row is the most revealing: splitting Valkey into 8 processes lets
idle save (1.25 s) and cold load (0.40 s) run 8-way parallel, but under active write traffic all 8
processes `fork()` simultaneously and dirty nearly the entire dataset — blowing total VM memory
from **1,332.5 MB → 2,273.9 MB (+941.4 MB, nearly 2× RAM)**. Rudis keeps a single endpoint and a
single standard `dump.rdb`, retains **90.5%** write throughput at **2.72 ms p99.9**, finishes
active `BGSAVE` in **2.02 s**, and uses **half the peak RAM** (**+52.5 MB**, an **18× smaller**
memory spike than Valkey 8×1 and **13.9× smaller** than Dragonfly RDB).

---

## Profiling Full Sync: From 3.049 Seconds to 0.970 Seconds (3.14×)

Our initial full-sync implementation passed Redis's replication TCL suites and bidirectional Valkey
RDB compatibility tests, so we knew it was correct. Then we timed a realistic dataset: **1 million
keys × 512 B (524 MB RDB / 577 MB RAM)** between an 8-thread master and an 8-thread replica over
loopback.

It took **3.049 seconds** (~189 MB/s) — far too slow for an 8-core Rust server on loopback.
Profiling both master and replica exposed three glaring bottlenecks, each eating roughly a third of
the wall-clock time:

1. **Serial shard serialization on the master:** `stream_full_sync` asked Shard 0 for a chunk,
   awaited TCP `write_all` to finish, and only then asked Shard 1. Seven cores sat completely idle
   while one core serialized, and serialization never overlapped with socket I/O.
2. **524 million `memcmp` calls on the replica:** In diskless `$EOF:<40-hex-mark>` framing, the
   master streams the RDB followed immediately by a 40-byte random EOF marker and then the live
   RESP replication stream. Our replica searched every incoming buffer for that 40-byte marker
   using Rust's naive `buf.windows(40).position(|w| w == mark)` — burning **~1.5 seconds of pure
   CPU** scanning 524 MB!
3. **8× redundant full-file CRC64 on load:** Once the RDB arrived, all 8 shards mapped the file
   and loaded their owned keys in parallel — and every single shard independently ran a full
   524 MB CRC64 pass over the file before loading!

### The Three-Part Fix (`9825e1c`)

First, we parallelized the master snapshot pipeline: all `N` shards serialize ~2 MiB chunks
concurrently and feed a single TCP writer task. Because chunks from different shards arrive
interleaved, each chunk is prefixed with a 2-byte RDB `SELECTDB` opcode (`0xFE <db>`), keeping
the merged byte stream 100% valid RDB v11 for both Rudis and Valkey/Redis replicas.

Second, we replaced `windows(40).position(...)` with **SIMD `memchr::memmem::find`**, paired with
a 39-byte `carry` boundary buffer inside `RdbSpool::feed_slice` so a 40-byte EOF marker split
across two TCP `read()` boundaries is always caught with zero false negatives and zero full-buffer
rescans.

Third, we moved CRC64 verification **into the network receive loop** (`RdbSpool::write_rdb_bytes`).
An RDB v5+ file ends with an 8-byte little-endian CRC64 checksum covering every preceding byte.
While streaming bytes from the socket, `RdbSpool` holds back the trailing 8 bytes in a tiny
sliding `tail: [u8; 8]` array and feeds every byte pushed out of `tail` into
`crc64_update(self.crc, ...)`:

```rust
// Inside RdbSpool::finish() (src/replication.rs:5013)
if bytes.len() >= 18
    && bytes.starts_with(b"REDIS")
    && crate::redis_rdb::header_version(&bytes).is_ok_and(|v| v >= 5)
    && self.tail_len == 8
{
    let expected = u64::from_le_bytes(self.tail);
    if expected == 0 || expected == self.crc {
        crc_verified = true; // All 8 shards skip redundant CRC64 during parallel load!
    }
}
```

If the checksum mismatches, `crc_verified` stays `false` and the normal load path reports the exact
Redis CRC error. When it matches (99.9999% of syncs), all 8 shards skip per-shard CRC64 completely.

| Dataset (8-thread master → 8-thread replica) | Before | After (`9825e1c`) | Speedup | Throughput |
|---|---:|---:|---:|---:|
| **1M × 512 B** (524 MB RDB / 577 MB RAM) | 3.049 s | **0.970 s** | **3.14×** | **594.3 MB/s** |
| **2M × 64 B** (153 MB RDB / 246 MB RAM) | 1.047 s | **0.466 s** | **2.25×** | **527.9 MB/s (4.29M keys/s)** |

---

## Why In-Memory `Vec<u8>` Lost to Disk by 35% — And How `memfd_create` Won

Right after that speedup, we tackled true diskless loading (`repl-diskless-load=on-empty-db` and
`swapdb` when `maxmemory == 0`). Previously, Rudis always spooled the incoming RDB into a temp file
in `dir` and `mmap`ed it. Surely keeping it in RAM in a `Vec<u8>` would be even faster — zero
filesystem metadata, zero disk writes!

We implemented `SpoolSink::Memory(Vec<u8>)`, watched every unit and TCL test pass, and ran a
3-round A/B benchmark on 545 MiB. The result was a humbling slap in the face:

| Mode (1M × 512 B, 545 MiB RAM) | Median Time | Throughput | Disk I/O |
|---|---:|---:|---|
| `disabled` (temp file + `mmap`) | 1.127 s | 483.7 MiB/s | Writes 524 MB temp file |
| `on-empty-db` (`Vec<u8>`) | **1.516 s (−35% slower!)** | 359.5 MiB/s | Zero |
| **`on-empty-db` (`memfd_create` + `mmap`)** | **1.248 s (+21% vs `Vec`)** | **436.9 MiB/s** | **Zero** |

Why on earth was RAM 35% slower than writing to a temp file?!

The answer is `$EOF:` framing. Because a diskless master streams the RDB *as it generates it*, it
does not know the total byte length in advance and sends `$EOF:<mark>` instead of `$<len>`. That
meant `Vec::with_capacity(1 MiB)` had to grow geometrically — doubling at 2, 4, 8, 16, 32, 64, 128,
256, 512, and **1,024 MiB**. To receive 524 MB, `Vec<u8>` allocated over 1 GiB and `memcpy`'d
**~1.5 GB of RAM** across jemalloc huge extents! Meanwhile, writing to a temp file landed straight
in the Linux page cache (zero reallocations, zero copies) and `mmap` mapped those exact pages in
O(1).

Once we saw the root cause, the Linux fix was crystal clear (`2e65902`, `src/replication.rs:4800`,
`src/aof.rs:1553`): **`libc::memfd_create`**.

1. `RdbSpool::in_memory` creates an anonymous RAM-backed file descriptor via
   `libc::memfd_create(c"rudis-rdb-spool".as_ptr(), libc::MFD_CLOEXEC)`. It never touches any
   mounted filesystem, works even on read-only containers, and performs **zero disk I/O**.
2. Incoming socket chunks write directly to the fd (`file.write_all(slice)`). The kernel grows
   anonymous shmem pages in 4 KiB increments with **zero reallocations and zero `memcpy`**.
3. On `finish()`, `MappedFile::from_file(&file)` maps the fd in O(1) (`mmap(PROT_READ,
   MAP_PRIVATE)` + `madvise(MADV_SEQUENTIAL)`), wraps it in `Bytes::from_owner(map)`, and closes
   the fd. The instant all 8 shards finish loading and drop `Bytes`, `munmap` returns 100% of the
   memory to the kernel immediately.

On 1M × 512 B, `memfd_create` dropped diskless sync from **1.516 s → 1.248 s** — matching
temp-file `mmap` with **zero disk I/O and zero jemalloc fragmentation**.

---

## Two Real-World Replication Bugs

### Bug 1: Single-Connection `PSYNC` Disconnect Storm Under 60 MB/s Write Load

- **Background:** During an initial full sync, the master must send both the point-in-time RDB
  snapshot and every new write that arrives while the replica is loading that RDB. In traditional
  single-connection `PSYNC`, those live writes sit in the master's replica output buffer until the
  entire RDB finishes transferring, bounded by `client-output-buffer-limit replica`.
- **Problem:** Under a realistic 60 MB/s write stream with a 32 MB `client-output-buffer-limit
  replica`, the master's output buffer overflowed before the RDB finished transferring. The master
  killed the replica connection, the replica reconnected and restarted `PSYNC` from scratch, and
  the cycle repeated **13–18 times in a row** without the replica ever linking.
- **Fix:** Implemented Valkey 8 / Redis 8-compatible dual-channel replication
  (`dual-channel-replication-enabled` / `repl-rdb-channel`): the replica opens a second TCP
  connection dedicated to the RDB bulk stream so the primary replication socket can immediately
  drain live writes into the replica's own buffer.
- **Outcome:** Under the exact same 60 MB/s write storm and 32 MB limit, the replica now links on
  the **first attempt in ~2.3 seconds** with zero output-buffer disconnects.

### Bug 2: The ASM `SELECTDB` Stream Corruption Regression (`2249e22`)

- **Background:** `AofImage` (`src/shard.rs`) is Rudis's shared userspace copy-on-write snapshot
  cursor. It powers three subsystems: `BGSAVE` (binary RDB), replica full sync (binary RDB), and
  Redis 8.4 Atomic Slot Migration (`AofImage::start_migration`, which emits text RESP `RESTORE`
  commands).
- **Problem:** The night we landed parallel shard full sync — which prepends a 2-byte binary RDB
  `SELECTDB` opcode (`0xFE 0x00`) to each shard chunk so interleaved RDB chunks stay valid — CI
  immediately failed in `unit/cluster/atomic-slot-migration`. Because `AofImage::start_migration`
  reused the exact same chunked snapshot iterator, those 2 binary bytes were injected straight into
  ASM's text RESP stream, corrupting framing on the destination node.
- **Fix:** Guarded `SELECTDB` emission with `self.migration.is_none()` so binary RDB opcodes are
  only emitted for RDB snapshots and never for RESP migration streams.
- **Outcome:** `unit/cluster/atomic-slot-migration` returned to 100% green on the very next run,
  proving the value of gating every refactor on Redis's full cluster TCL suite.

---

## Takeaways

Never assume "in-memory" beats "page cache + `mmap`" without benchmarking — `Vec<u8>` doubling on
an unknown-length stream will quietly copy 3× your dataset while `memfd_create` gives you true
zero-disk-I/O with kernel page-cache ergonomics. And when optimizing full sync, profile *both*
sides of the wire: half of our 3.14× speedup came from the replica's SIMD EOF scan and streaming
CRC64, not just master-side parallelism.

In [Part 4](04-cluster-ha-and-atomic-slot-migration.md), we move up to cluster topology and high
availability: how Rudis delivers zero-Sentinel 1M+2R failover in **3.42 s** with zero lost writes,
and the three real bugs caught by `redis-py 8` and live `kind` Kubernetes testing.
