> **Language:** **English** | [中文](zh-CN/03-forkless-persistence-and-3x-full-sync.md)

# Part 3: Fork-less Snapshots, 3× Faster Full Sync, and Why `Vec<u8>` Lost to `memfd_create`

*Part 3 of [How Rudis Works Internally](README.md).*

For fifteen years, Redis's secret weapon for persistence and replication has been a single Unix
system call: `fork()`. Whenever Redis needs to write a point-in-time RDB snapshot (`BGSAVE`),
compact its Append-Only File (AOF), or stream a full copy of the database to a brand-new replica,
it calls `fork()`. The Linux virtual-memory subsystem freezes a point-in-time view of the heap
using copy-on-write (CoW) page tables, and the newly spawned child process streams that snapshot to
disk or over the network while the parent process continues serving clients.

On a single-threaded C process, `fork()` is an extraordinarily clever trick — you get consistent
snapshots almost "for free" from the operating system kernel. On a modern multi-threaded `io_uring`
engine, however, `fork()` is a non-starter. You cannot safely inherit live `io_uring` submission
and completion rings or 16 running worker threads across `fork()`. Even in single-threaded Redis
and Valkey, `fork()` carries a hidden tax that every production operator eventually hits at 3 a.m.:
page-table duplication stalls and 4 KiB copy-on-write memory spikes that can **double RSS** and
shatter tail latency right when traffic is heaviest.

This third part of the series starts from first principles — unpacking *why* `fork()` hurts under
write load and how Redis's `PSYNC2` replication protocol actually works — before walking through
how Rudis builds exact point-in-time RDB snapshots and full-sync streams with **zero `fork()`
calls**. We then follow a real profiling session that cut full-sync wall-clock time by **3.14×**
(3.049 s → 0.970 s, **594 MB/s**), unpack the surprising benchmark where our first "zero-disk-I/O"
`Vec<u8>` diskless buffer turned out to be **35% slower than writing a temp file** until we
replaced it with Linux `memfd_create`, and finish with two real-world replication bugs that only
surfaced under heavy load and cluster CI.

---

## Why `fork()` Copy-on-Write Hurts Under Write Load

To appreciate why giving up `fork()` is actually a blessing in disguise, it helps to trace what the
Linux kernel really does the instant a database process calls `fork()`.

Every process on Linux owns a hierarchy of **page tables** that map virtual addresses (the pointers
inside your hash tables and strings) to physical 4 KiB frames in DRAM. When a 64 GiB Redis instance
calls `fork()`, the kernel does *not* copy 64 GiB of data — that would freeze the server for
seconds. Instead, it copies the parent's page-table entries into the child and marks every writable
page as **read-only** in both processes.

That sounds cheap, until two things happen:

1. **The `fork()` stall itself.** A 64 GiB heap backed by standard 4 KiB pages requires roughly
   16 million page-table entries (~128 MiB of page tables). Walking and duplicating those page
   tables happens synchronously inside the `fork()` syscall while the Redis event loop is completely
   frozen. On large instances, that pause alone can stall client requests for tens or hundreds of
   milliseconds.
2. **4 KiB page faults on every mutation.** The moment `fork()` returns and the parent resumes
   serving writes, every `SET`, `INCR`, `EXPIRE`, or LRU metadata update touches a page marked
   read-only. The CPU raises a **page fault** into the kernel. The kernel allocates a fresh 4 KiB
   physical page, copies all 4,096 bytes of the old page into it, updates the parent's page table,
   and resumes the thread.

Notice the granularity mismatch. Suppose your client increments an 8-byte integer counter or updates
a 16-byte key. Because the hardware MMU only tracks permissions at **4 KiB page granularity**,
mutating 16 bytes forces the kernel to allocate and copy an entire **4,096-byte page** — a **256×
memory amplification**! Worse, in a hash table where keys are scattered randomly across the heap,
mutating just 5–10% of your keys during a 5-second `BGSAVE` is often enough to dirty *almost every
4 KiB page in the entire process*. That is why Redis production runbooks famously warn you to keep
50% of your machine's RAM empty just to survive a `BGSAVE` without triggering the Linux OOM killer.

And for a shared-nothing, thread-per-core engine like Rudis, there is a third blocker: POSIX
`fork()` in a multi-threaded process only clones the *calling* thread. Any mutex, allocator arena,
or kernel `io_uring` ring held by the other 15 threads is left in an inconsistent or unusable state
in the child. We needed a persistence architecture that never calls `fork()` at all.

---

## Point-in-Time Snapshots Without `fork()` (`AofImage` Userspace CoW)

How do you freeze an exact, consistent point in time across 8 or 16 shared-nothing shards without
`fork()` and without pausing the server for seconds?

Think about what a point-in-time snapshot actually promises. Suppose a snapshot starts at logical
time $T$. Every key in the database must appear in the snapshot with the value it held at time $T$
— not a half-written value, and not a value written at $T + 1$. If a key is never modified while the
snapshot runs, the background iterator can simply read it whenever it gets around to it. The *only*
danger is a **race between the background iterator and a live client write**: if a client overwrites
or deletes a key *before* the iterator reaches it, the old value from time $T$ would be lost.

Rudis solves this entirely in userspace with a three-step **key-level copy-on-write snapshot**
(`AofImage` in `src/aof.rs` and `src/replication.rs`):

```text
  Traditional Redis/Valkey: fork() Page-Level CoW
  ─────────────────────────────────────────────────────────────────────
  Client mutates 16 B key ──► Hardware page fault ──► Kernel copies
  entire 4,096 B page (up to 256× amplification; RSS can nearly double)

  Rudis: Userspace Key-Level CoW (AofImage)
  ─────────────────────────────────────────────────────────────────────
  1. Coordinated Cut (ReplicationHub::apply_token, <1 ms)
     Shard 0..N stamp the exact same snapshot epoch T.
     (Cross-shard MSET / MULTI-EXEC lands cleanly before or after T.)

  2. Incremental Per-Shard Scan (interleaved with client requests)
     [RawSegment 0] [RawSegment 1] ... [RawSegment k] ──► ~2 MiB RDB v11 chunks
          ▲
          └── cursor walks forward in small slices

  3. Pre-Image Hook on Live Writes (only if key's segment is ahead of cursor)
     Client SET k "new_val"
       ├─► Serialize k's OLD value ("old_val") into snapshot buffer first
       ├─► Mark k as already dumped for epoch T
       └─► Apply SET k "new_val" to DashTable
```

Let's walk through each of the three steps in detail:

1. **A brief coordinated cut (`ReplicationHub::apply_token`):** Before any shard starts dumping
   keys, Rudis briefly holds back cross-shard writes for a fraction of a millisecond so every shard
   stamps its snapshot epoch at the exact same logical cut. Because of this barrier, a cross-shard
   `MSET` or `MULTI/EXEC` transaction is guaranteed to land either completely inside the RDB
   snapshot or completely after it in the AOF / replication stream — never torn in half across two
   shards.
2. **Incremental per-shard iteration:** Once the epoch is stamped, normal traffic resumes at full
   speed. Each shard walks its own `RawSegment`s (the DashTable storage segments from Part 2) in
   small slices interleaved with normal client commands, serializing keys into ~2 MiB standard RDB
   v11 chunks. Because each shard only touches its own memory, there is zero locking between cores.
3. **Key-level pre-image hook:** Whenever a client overwrites, expires, or deletes a key whose
   segment has *not yet been visited* by the active snapshot cursor, **the shard serializes that
   key's old (pre-mutation) value into the snapshot buffer first**, marks the key as already dumped
   for the current epoch, and only then applies the new write. Later, when the background scan
   reaches that key, it sees the dumped marker and skips it.

The same forkless design also powers Rudis's **multipart AOF** rewrites (`AofImage` in
`src/aof.rs`): instead of forking a child process to compact the AOF log, Rudis generates a fresh
base snapshot via the exact same userspace CoW iterator while new writes append cleanly to an
incremental AOF part file.

Compare the trade-off against `fork()`: during a snapshot, writes pay a tiny branch check ("is a
snapshot active, and is this key still ahead of the cursor?"). In return, you get **zero child
processes, zero page-table duplication stalls, zero kernel page faults, and memory overhead
proportional strictly to the keys actually mutated during the save** — never to every 4 KiB page
that happened to share a cache line with a mutated key.

### Measured `BGSAVE` & Cold-Load Benchmark (1M × 1 KB Random Data, 8 Cores)

Theory is nice, but persistence claims live or die on real NVMe hardware under active write traffic.
We benchmarked **1,000,000 × 1 KB random incompressible keys (~1 GB on real NVMe disk)** across 8
physical cores (`scripts/benchmark_rdb.py`, full report in
[`docs/benchmarks/rdb_snapshot.md`](../benchmarks/rdb_snapshot.md)), comparing Rudis against
single-process **Valkey 8.1.9 (1×8)**, **8-process Valkey (8×1 on one VM)**, and **Dragonfly
v1.39** (both standard `.rdb` and native `.dfs`):

| Engine (8 physical cores) | Idle `BGSAVE` | Active `SET` (Retention) | Active p99 / p99.9 | Active CoW `+PSS` | Cold Load |
|---|---:|---:|---:|---:|---:|
| **Rudis 0.1.0 (RDB)** | **1.97 s** (503.5 MB/s) | **1,311,704 /s (90.5%)** | **1.01 / 2.72 ms** | **+52.5 MB (+4.8%)** | **1.04 s** |
| **Valkey 8.1.9 (1×8 RDB)** | 7.88 s (126.2 MB/s) | 194,114 /s (45.4%) | 7.78 / 16.89 ms | +224.1 MB (+17.1%) | 2.97 s |
| **Valkey 8.1.9 (8×1 Multi-Proc)** | 1.25 s (791.8 MB/s) | 1,642,152 /s (87.0%) | 0.75 / 3.71 ms | **+941.4 MB (+70.6%!)** | 0.40 s |
| **Dragonfly v1.39 (RDB)** | 17.40 s (57.1 MB/s) | 728,005 /s (80.2%) | 1.18 / 4.00 ms | +729.1 MB (+67.0%) | 2.78 s |
| **Dragonfly v1.39 (Native DFS)** | 4.52 s (196.6 MB/s) | 624,114 /s (72.0%) | 1.65 / 5.38 ms | +29.0 MB (+2.7%) | 0.38 s |

The **Valkey 8×1 multi-process** row is the most revealing comparison in the table. Running 8
independent Valkey processes on one VM lets idle save (1.25 s) and cold load (0.40 s) run 8-way
parallel, at the cost of losing a single endpoint and cross-key atomic commands. Yet the moment
active write traffic runs during `BGSAVE`, all 8 processes `fork()` simultaneously and dirty nearly
the entire dataset — blowing total VM memory from **1,332.5 MB → 2,273.9 MB (+941.4 MB, nearly 2×
RAM)**!

Rudis keeps a single endpoint and a single standard `dump.rdb`, retains **90.5%** write throughput
at **2.72 ms p99.9**, finishes active `BGSAVE` in **2.02 s**, and uses **half the peak RAM**
(**+52.5 MB**, an **18× smaller** memory spike than Valkey 8×1 and **13.9× smaller** than Dragonfly
RDB).

---

## How Replication & `PSYNC2` Work — And Cutting Full Sync by 3.14×

Before we dive into how we made Rudis's full sync 3.14× faster, let's briefly review how Redis and
Valkey replication (`PSYNC2`) works on the wire, since Rudis is 100% wire-compatible with it in
both directions.

When a replica connects to a master, it sends `PSYNC <replid> <offset>`:

- **Partial resync (`+CONTINUE`):** Every master maintains a fixed-size circular **replication
  backlog** in memory containing recent write commands tagged with monotonically increasing byte
  offsets. If a replica merely blipped off the network for a few seconds and its `<offset>` is still
  inside the master's backlog, the master simply streams the missed bytes — no snapshot needed.
- **Full sync (`+FULLRESYNC <replid> <offset>`):** If the replica is brand new (or fell behind the
  backlog), the master must send a complete point-in-time RDB snapshot *plus* every live write
  command that arrives while the snapshot is being transferred. In **diskless replication**, the
  master does not even write the RDB to disk first; it streams the RDB bytes straight onto the TCP
  socket framed as `$EOF:<40-hex-mark>\r\n<rdb bytes><40-hex-mark>`, followed immediately by the
  live RESP command stream.

### The Initial Profile: 3.049 Seconds on Loopback

Our initial full-sync implementation passed Redis's replication TCL suites and bidirectional Valkey
RDB compatibility tests, so we knew it was rock-solid on correctness. Then we timed a realistic
dataset: **1 million keys × 512 B (524 MB RDB / 577 MB RAM)** between an 8-thread master and an
8-thread replica over loopback.

It took **3.049 seconds** (~189 MB/s) — far too slow for an 8-core Rust server talking to itself
over loopback. Rather than guessing, we profiled both the master and the replica. Three glaring
bottlenecks popped out immediately, each eating roughly a third of the wall-clock time:

1. **Serial shard serialization on the master:** `stream_full_sync` asked Shard 0 for a chunk,
   awaited TCP `write_all` to finish, and only then asked Shard 1. Seven CPU cores sat completely
   idle while one core serialized keys, and serialization never overlapped with socket I/O.
2. **524 million `memcmp` calls on the replica:** Remember that diskless `$EOF:<40-hex-mark>`
   framing? The replica does not know the RDB length up front, so it has to scan every incoming byte
   looking for that 40-byte random EOF marker. Our replica was calling Rust's naive
   `buf.windows(40).position(|w| w == mark)` on every incoming TCP buffer — burning **~1.5 seconds
   of pure CPU** scanning 524 MB byte-by-byte!
3. **8× redundant full-file CRC64 on load:** Once the RDB arrived, all 8 shards mapped the file
   and loaded their owned keys in parallel — which was great — except every single shard
   independently ran a full 524 MB CRC64 verification pass over the entire file before parsing its
   keys!

### The Three-Part Fix (`9825e1c`)

Once the profiler handed us the receipts, the fix was clean and surgical:

```text
  Master (8 Shards, Parallel)                      Replica (Streaming Receive → Parallel Load)
  ───────────────────────────                      ───────────────────────────────────────────
  Shard 0 ─► [0xFE 0x00 | ~2 MiB RDB] ─┐           ┌─► SIMD memchr::memmem::find (39 B carry)
  Shard 1 ─► [0xFE 0x00 | ~2 MiB RDB] ─┼─► TCP ────┤
  ...                                  │  Writer   ├─► Sliding 8 B tail ──► live CRC64 update
  Shard 7 ─► [0xFE 0x00 | ~2 MiB RDB] ─┘           │
                                                   └─► memfd_create + mmap ──► 8 Shards Load
                                                       (crc_verified = true; 0 redundant CRC!)
```

First, we **parallelized the master snapshot pipeline**: all `N` shards serialize ~2 MiB chunks
concurrently and feed a single TCP writer task, overlapping CPU serialization across all cores with
network transmission. Because chunks from different shards now arrive interleaved in whatever order
shards finish them, each chunk is prefixed with a 2-byte RDB `SELECTDB` opcode (`0xFE <db>`). That
2-byte prefix guarantees the merged byte stream stays 100% valid RDB v11 — not just for Rudis
replicas, but for standard Redis and Valkey replicas too.

Second, we replaced `windows(40).position(...)` with **SIMD `memchr::memmem::find`**, paired with
a 39-byte `carry` boundary buffer inside `RdbSpool::feed_slice`. Why 39 bytes? Because a 40-byte EOF
marker can be split across two consecutive TCP `read()` calls (say, 17 bytes at the end of read #1
and 23 bytes at the start of read #2). Keeping the last 39 bytes of the previous slice lets SIMD
`memmem` catch any split boundary with zero false negatives and zero full-buffer rescans.

Third, we **moved CRC64 verification into the network receive loop** (`RdbSpool::write_rdb_bytes`).
An RDB v5+ file ends with an 8-byte little-endian CRC64 checksum covering every preceding byte.
While streaming bytes off the socket, `RdbSpool` holds back the trailing 8 bytes in a tiny sliding
`tail: [u8; 8]` array and feeds every byte pushed out of `tail` into `crc64_update(self.crc, ...)`:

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

Here is what happened to wall-clock full-sync time after commit `9825e1c`:

| Dataset (8-thread master → 8-thread replica) | Before | After (`9825e1c`) | Speedup | Throughput |
|---|---:|---:|---:|---:|
| **1M × 512 B** (524 MB RDB / 577 MB RAM) | 3.049 s | **0.970 s** | **3.14×** | **594.3 MB/s** |
| **2M × 64 B** (153 MB RDB / 246 MB RAM) | 1.047 s | **0.466 s** | **2.25×** | **527.9 MB/s (4.29M keys/s)** |

Notice that roughly half of that 3.14× speedup came from the *replica* side (SIMD EOF scanning and
streaming CRC64), not just master-side parallelism.

---

## Why In-Memory `Vec<u8>` Lost to Disk by 35% — And How `memfd_create` Won

Right after landing that speedup, we tackled true diskless loading (`repl-diskless-load=on-empty-db`
and `swapdb` when `maxmemory == 0`). Previously, Rudis always spooled the incoming RDB into a
temporary file inside `dir` and `mmap`ed it for the 8 shards to parse. Our intuition was obvious:
surely keeping the RDB purely in RAM inside a `Vec<u8>` would be even faster — zero filesystem
metadata, zero temp files, zero disk writes!

We implemented `SpoolSink::Memory(Vec<u8>)`, watched every unit and TCL test pass, and ran a
3-round A/B benchmark on 545 MiB. The result was a humbling slap in the face:

| Mode (1M × 512 B, 545 MiB RAM) | Median Time | Throughput | Disk I/O |
|---|---:|---:|---|
| `disabled` (temp file + `mmap`) | 1.127 s | 483.7 MiB/s | Writes 524 MB temp file |
| `on-empty-db` (`Vec<u8>`) | **1.516 s (−35% slower!)** | 359.5 MiB/s | Zero |
| **`on-empty-db` (`memfd_create` + `mmap`)** | **1.248 s (+21% vs `Vec`)** | **436.9 MiB/s** | **Zero** |

How on earth could keeping bytes in RAM be **35% slower** than writing them to a temp file?!

The culprit, once again, was `$EOF:` framing. Because a diskless master streams the RDB *as it
generates it*, it does not know the total byte length in advance and sends `$EOF:<mark>` instead of
`$<len>`. That meant our `Vec::with_capacity(1 MiB)` had no way to pre-allocate the final size.
Instead, it grew geometrically — doubling at 2, 4, 8, 16, 32, 64, 128, 256, 512, and **1,024 MiB**.
Every time `Vec` doubled, jemalloc had to allocate a brand-new huge contiguous extent and `memcpy`
the entire buffer over. To receive 524 MB of RDB data, `Vec<u8>` allocated over 1 GiB of virtual
memory and `memcpy`'d **~1.5 GB of RAM** across jemalloc huge extents!

Meanwhile, why was writing to a temp file so fast? Because on Linux, `write()` to a temp file
doesn't actually wait for NVMe — it lands straight in the **Linux page cache** in 4 KiB pages with
zero reallocations and zero copies, and then `mmap()` maps those exact physical pages into our
address space in O(1).

Once we saw the root cause, the Linux-native solution was crystal clear (`2e65902`,
`src/replication.rs:4800`, `src/aof.rs:1553`): **`libc::memfd_create`**.

1. `RdbSpool::in_memory` creates an anonymous RAM-backed file descriptor via
   `libc::memfd_create(c"rudis-rdb-spool".as_ptr(), libc::MFD_CLOEXEC)`. It never touches any
   mounted filesystem, works even inside read-only containers, and performs **zero disk I/O**.
2. Incoming socket chunks write directly to the fd (`file.write_all(slice)`). The kernel grows
   anonymous `shmem` pages in 4 KiB increments — **zero geometric reallocations and zero
   `memcpy`**.
3. On `finish()`, `MappedFile::from_file(&file)` maps the fd in O(1) (`mmap(PROT_READ,
   MAP_PRIVATE)` + `madvise(MADV_SEQUENTIAL)`), wraps it in `Bytes::from_owner(map)`, and closes
   the fd. The instant all 8 shards finish loading and drop their `Bytes` handle, `munmap` returns
   100% of the memory directly to the kernel immediately.

On 1M × 512 B, `memfd_create` dropped diskless sync from **1.516 s → 1.248 s** — matching
temp-file `mmap` with **zero disk I/O, zero temp files, and zero jemalloc fragmentation**.

---

## Two Real-World Replication Bugs

### Bug 1: Single-Connection `PSYNC` Disconnect Storm Under 60 MB/s Write Load

During an initial full sync, the master has to juggle two jobs at once: streaming the point-in-time
RDB snapshot to the new replica, and buffering every live write command that arrives while that
transfer is in flight. In traditional single-connection `PSYNC`, those live writes cannot be sent
until the RDB finishes transferring, so they pile up inside the master's per-replica output buffer,
bounded by `client-output-buffer-limit replica`.

When we stress-tested full sync under a realistic **60 MB/s** continuous write stream with a 32 MB
`client-output-buffer-limit replica`, the failure mode was brutal. Before the RDB finished
transferring, the master's output buffer overflowed the 32 MB cap. The master killed the replica
connection to protect itself from OOM; the replica immediately reconnected and started `PSYNC` from
scratch — and hit the exact same wall again. Under load, the cycle repeated **13–18 times in a
row** without the replica ever linking.

The fix was to implement Valkey 8 / Redis 8-compatible **dual-channel replication**
(`dual-channel-replication-enabled` / `repl-rdb-channel`): the replica opens a second TCP
connection dedicated strictly to the bulk RDB stream, freeing the primary replication socket to
immediately drain live writes into the replica's own buffer as they happen. Under the exact same
60 MB/s write storm and 32 MB output-buffer limit, the replica now links on the **first attempt in
~2.3 seconds** with zero output-buffer disconnects.

### Bug 2: The ASM `SELECTDB` Stream Corruption Regression (`2249e22`)

Shared abstractions save code — until two callers expect different wire formats. `AofImage`
(`src/shard.rs`) is Rudis's unified userspace copy-on-write snapshot cursor, and it powers three
distinct subsystems: `BGSAVE` (binary RDB), replica full sync (binary RDB), and Redis 8.4 Atomic
Slot Migration (`AofImage::start_migration`, which emits text RESP `RESTORE` commands).

The night we landed parallel shard full sync — which prepends that 2-byte binary RDB `SELECTDB`
opcode (`0xFE 0x00`) to every shard chunk so interleaved RDB chunks stay valid — CI immediately
failed in `unit/cluster/atomic-slot-migration`. Because `AofImage::start_migration` reused the
exact same chunked snapshot iterator, those 2 raw binary bytes (`0xFE 0x00`) were injected straight
into ASM's text RESP stream, instantly corrupting protocol framing on the destination node.

Guarding `SELECTDB` emission with `self.migration.is_none()` ensured binary RDB opcodes are only
emitted for RDB snapshots and never for RESP migration streams. `unit/cluster/atomic-slot-migration`
returned to 100% green on the very next run — a great reminder of why every storage or replication
refactor in Rudis is gated on Redis's full cluster TCL suite.

---

## Takeaways

Never assume "in-memory" beats "page cache + `mmap`" without benchmarking — `Vec<u8>` doubling on
an unknown-length stream will quietly copy 3× your dataset while `memfd_create` gives you true
zero-disk-I/O with kernel page-cache ergonomics. And when optimizing full sync, profile *both*
sides of the wire: half of our 3.14× speedup came from the replica's SIMD EOF scan and streaming
CRC64, not just master-side parallelism.

In [Part 4](04-cluster-ha-and-atomic-slot-migration.md), we move up to cluster topology and high
availability: how Redis Cluster's 16,384 hash slots and gossip protocol work, how Rudis delivers
zero-Sentinel 1M+2R failover in **3.42 s** with zero lost writes, how stepped copy-on-write makes
Atomic Slot Migration non-blocking, and the three real bugs caught by `redis-py 8` and live `kind`
Kubernetes testing.
